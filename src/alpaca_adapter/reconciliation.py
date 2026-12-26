"""Nautilus report hooks, restart reconciliation and missed fills."""

import logging
from decimal import Decimal
from types import SimpleNamespace
from urllib.error import HTTPError

from nautilus_trader.model import VenueOrderId

from .linked import match_group
from .ownership import AllocationFill, managed_positions, verify_identity
from .ports import ReconciliationPorts
from .primitives import iid, stamp
from .recovery import rebuild
from .reports import fill_report, iso, order_report, position_report, reportable

log = logging.getLogger(__name__)

# Alpaca may acknowledge a new order before routing it. Held exits require
# separate validation through their nested parent.
_REGISTERABLE = frozenset(
    {
        "new",
        "pending_new",
        "partially_filled",
        "accepted",
        "accepted_for_bidding",
        "done_for_day",
    }
)

# The most orders Alpaca returns at once.
ORDER_PAGE = 500

# Requests time out after 10 seconds. Leave ample room for a slow broker.
LOST_AFTER_NS = 5 * 60 * 1_000_000_000


class Reconciliation:
    def __init__(self, deps: ReconciliationPorts):
        self.deps = deps

    async def resume_group(self, rows):
        client = self.deps
        parent = rows[0]["client_order_id"]
        root = await client.api.request(
            "/orders:by_client_order_id", client_order_id=parent
        )
        verify_identity(rows[0], root)
        if not root.get("id"):
            raise RuntimeError("Missing parent identity")
        nested = await client.api.request(f"/orders/{root['id']}", nested="true")
        if nested["id"] != root["id"]:
            raise RuntimeError("Changed parent identity")
        pairs = list(zip(rows, match_group(rows, nested), strict=True))
        state = client.orders
        owners = set()
        for body, raw in pairs:
            key, alias = body["client_order_id"], raw["client_order_id"]
            owner = await client.persist(client.journal.owner, key)
            if not owner:
                raise RuntimeError("Missing linked order owner")
            owners.add(
                (
                    owner.trader_id,
                    owner.strategy_id,
                    owner.position_id,
                    (owner.initial or {}).get("order_list_id"),
                )
            )
            if (
                len(owners) != 1
                or state.venue_ids.get(key, raw["id"]) != raw["id"]
                or state.bindings.get(key, alias) != alias
                or state.reverse.get(alias, key) != key
                or (alias != key and (alias in state.inherited or alias in state.local))
                or raw["status"] == "replaced"
            ):
                raise RuntimeError("Changed linked order identity")
        # Binding is idempotent. An interrupted write is verified on the next restart.
        await client.pin(parent, root["id"])
        for body, raw in pairs[1:]:
            key = body["client_order_id"]
            if key in state.inherited and key not in state.bindings:
                await client.bind(body, raw)
        for body, raw in pairs:
            key = body["client_order_id"]
            if key in state.inherited:
                await self.recover(key, body, nested=raw)

    async def never_arrived(self, cid):
        """A request cannot still be in flight long after its timeout.

        Only applies to an order that Alpaca has never confirmed in any form.
        """
        state = self.deps.orders
        if cid in state.venue_ids or cid in state.bindings:
            return False
        owner = await self.deps.persist(self.deps.journal.owner, cid)
        created = (owner.initial or {}).get("ts_init") if owner else None
        return created is not None and self.deps.now() - int(created) > LOST_AFTER_NS

    async def resume_pending(self):
        if not self.deps.orders.inherited:
            return
        groups = await self.deps.persist(self.deps.journal.linked_groups)
        grouped = {row["client_order_id"] for group in groups for row in group}
        for group in groups:
            try:
                await self.resume_group(group)
            except HTTPError as exc:
                if exc.code != 404:
                    raise
                exc.close()
        for cid, body in list(self.deps.orders.inherited.items()):
            if cid in grouped:
                continue
            try:
                await self.recover(cid, body)
            except HTTPError as exc:
                if exc.code != 404:
                    raise
                exc.close()
                if await self.never_arrived(cid):
                    log.warning("Order %s never reached Alpaca. Closing it", cid)
                    order = self.deps.orders.local.get(cid)
                    if order is not None:
                        self.deps.events.rejected(
                            order, "Never reached Alpaca", self.deps.now(), False
                        )
                    await self.deps.finish(cid, "rejected")
                    continue
                # Unknown POST outcome. Keep the reservation and block new orders.
                log.error("Alpaca does not know order %s. New orders are blocked", cid)

    async def _generate_order_status_report(self, c):
        try:
            if c.venue_order_id:
                row = await self.deps.api.request("/orders/" + str(c.venue_order_id))
            else:
                row = await self.deps.api.request(
                    "/orders:by_client_order_id",
                    client_order_id=self.deps.orders.broker_id(str(c.client_order_id)),
                )
        except HTTPError as exc:
            if exc.code == 404:
                exc.close()
                return None
            raise
        return (
            order_report(
                self.deps.orders.logical(row),
                self.deps.account_id,
                self.deps.now(),
            )
            if self.deps.orders.owned_row(row) and reportable(row)
            else None
        )

    async def _query_order(self, c):
        report = await self._generate_order_status_report(c)
        if report:
            self.deps.events.report(report)

    async def orders(self, status, symbols, after=None, until=None):
        """Read every matching order, newest first."""
        result: dict[str, dict] = {}
        window = {"after": after, "until": until}
        while True:
            page = await self.deps.api.request(
                "/orders",
                status=status,
                symbols=symbols,
                limit=ORDER_PAGE,
                direction="desc",
                **window,
            )
            fresh = [r for r in page if r["id"] not in result]
            if page and not fresh:
                raise RuntimeError("Repeated order page")
            # The cursor cannot be combined with a window. Apply the start here.
            recent = [
                r
                for r in fresh
                if after is None
                or stamp(r["submitted_at"] or r["created_at"]) > stamp(after)
            ]
            result.update((r["id"], r) for r in recent)
            if len(page) < ORDER_PAGE or len(recent) < len(fresh):
                return list(result.values())
            window = {"before_order_id": page[-1]["id"]}

    async def _generate_order_status_reports(self, c):
        symbols = str(c.instrument_id.symbol) if c.instrument_id else None
        rows = await self.orders(
            "open" if c.open_only else "all", symbols, iso(c.start), iso(c.end)
        )
        if c.start is not None and c.end is None and not c.open_only:
            # A GTC order may predate the lookback. Reconcile every open order.
            opened = await self.orders("open", symbols)
            rows = list({r["id"]: r for r in rows + opened}.values())

        return [
            order_report(
                self.deps.orders.logical(r),
                self.deps.account_id,
                self.deps.now(),
            )
            for r in rows
            if self.deps.orders.owned_row(r) and reportable(r)
        ]

    async def positions(self):
        rows = await self.deps.api.request("/positions")
        allocations = await self.deps.persist(self.deps.journal.allocations)
        return managed_positions(allocations, rows)

    async def _generate_position_status_reports(self, c):
        return [
            position_report(r, self.deps.account_id, self.deps.now())
            for r in await self.positions()
            if not c.instrument_id or iid(r["symbol"]) == c.instrument_id
        ]

    async def _generate_fill_reports(self, c):
        result: list = []
        venues = set(self.deps.orders.venue_ids.values())
        token = None
        seen = set()
        while True:
            rows = await self.deps.api.request(
                "/account/activities/FILL",
                after=iso(c.start),
                until=iso(c.end),
                page_size=100,
                page_token=token,
            )
            result.extend(
                fill_report(r, self.deps.account_id, self.deps.now())
                for r in rows
                if r["order_id"] in venues
                and (not c.instrument_id or iid(r["symbol"]) == c.instrument_id)
                and (not c.venue_order_id or str(c.venue_order_id) == r["order_id"])
            )
            if len(rows) < 100:
                return result
            token = rows[-1]["id"]
            if token in seen:
                raise RuntimeError("Repeated fill page")
            seen.add(token)

    async def follow_replacement(self, key, body, old):
        # The broker may have committed PATCH before the process saved its alias.
        if not old.get("replaced_by") or Decimal(old["filled_qty"]) != 0:
            return None
        new = await self.deps.api.request("/orders/" + old["replaced_by"])
        if new["id"] != old["replaced_by"] or new.get("replaces") != old["id"]:
            raise RuntimeError("Broken replacement chain")
        patch = await self.deps.persist(
            self.deps.journal.replacement, key, old["id"], new["client_order_id"]
        )
        if not patch or new["status"] not in _REGISTERABLE | {
            "filled",
            "canceled",
            "expired",
        }:
            return None
        updated = {**body, **patch, "client_order_id": key}
        await self.deps.bind(updated, new)
        self.deps.orders.inherited[key] = updated
        return self.deps.orders.logical(new), updated

    async def register(self, key, body, row, *, linked=False):
        client = self.deps
        if not client.strategies or key in client.orders.local or not body:
            return False
        owner = await client.persist(client.journal.owner, key)
        if not owner or owner.trader_id != str(client.trader_id):
            return False
        matches = [
            s
            for s in client.strategies
            if str(s.strategy_id) == owner.strategy_id
            and str(s.trader_id) == owner.trader_id
        ]
        if len(matches) != 1:
            return False
        if await client.persist(client.journal.filled_quantity, key) != Decimal(
            row["filled_qty"]
        ):
            raise RuntimeError("Recovered fill quantity differs from journal")
        order = rebuild(owner, body, linked=linked)
        if order is None or client.cache.order(order.client_order_id) is not None:
            return False
        client.orders.local[key] = order
        # The v2 Python cache has no add_order hook. This registers the original
        # initialization before mass reconciliation. The recovery tag blocks
        # broker dispatch even if the native submit reaches the command queue.
        matches[0].submit_order(order, client_id=client.client_id)
        cached = client.cache.order(order.client_order_id)
        if (
            cached is None
            or cached.init_id != order.init_id
            or cached.strategy_id != order.strategy_id
            or cached.is_closed
        ):
            raise RuntimeError("Native order registration failed")
        client.orders.venue_ids[key] = row["id"]
        client.events.submitted(order)
        client.events.accepted(order, VenueOrderId(row["id"]), client.now())
        return True

    async def recover(self, key, body=None, *, nested=None):
        broker_id = self.deps.orders.broker_id(key)
        raw = nested or await self.deps.api.request(
            "/orders:by_client_order_id", client_order_id=broker_id
        )
        if raw["client_order_id"] != broker_id:
            raise RuntimeError("Incorrect broker order alias")
        row = self.deps.orders.logical(raw)
        await self.deps.persist(self.deps.journal.record, key, row)
        if body is None:
            body = self.deps.orders.inherited.get(key)
        if body is not None:
            verify_identity(body, row)
        if row["client_order_id"] != key:
            raise RuntimeError("Recovered wrong client order")
        async with self.deps.orders.lock:
            if key in self.deps.orders.closed:
                return
            await self.deps.pin(key, row["id"])
            reported = Decimal(row["filled_qty"])
            known = self.deps.orders.executed.get(key, Decimal(0))
            if row["status"] == "replaced":
                body = body or (await self.deps.persist(self.deps.journal.pending))[key]
                self.deps.orders.inherited[key] = body
                if self.deps.api.health:
                    self.deps.api.health.pending = True
                pair = await self.follow_replacement(key, body, row)
                if not pair:
                    return
                row, body = pair
                reported = Decimal(row["filled_qty"])
            if reported < known:
                return
            report = order_report(row, self.deps.account_id, self.deps.now())
            if reported > known:
                request = SimpleNamespace(
                    start=row["submitted_at"] or row["created_at"],
                    end=None,
                    instrument_id=report.instrument_id,
                    venue_order_id=report.venue_order_id,
                )
                fills = await self._generate_fill_reports(request)
                missing = []
                total = Decimal(0)
                seen = set()
                for fill in fills:
                    tid = str(fill.trade_id)
                    if tid in seen:
                        raise ConnectionError("Duplicate execution in broker history")
                    seen.add(tid)
                    total += Decimal(str(fill.last_qty))
                    if tid not in self.deps.orders.trades:
                        missing.append(fill)
                missing.sort(key=lambda f: f.ts_event)
                if (
                    total != reported
                    or sum(Decimal(str(f.last_qty)) for f in missing)
                    != reported - known
                ):
                    self.deps.disconnect()
                    raise ConnectionError(
                        "Alpaca fills have not caught up with order state"
                    )
                records = [
                    AllocationFill(
                        str(f.trade_id),
                        str(f.venue_order_id),
                        str(f.instrument_id.symbol),
                        f.order_side.name.lower(),
                        Decimal(str(f.last_qty)),
                        Decimal(str(f.last_px)),
                        f.ts_event,
                    )
                    for f in missing
                ]
                await self.deps.persist(self.deps.journal.apply_fills, key, records)
            registered = False
            if key in self.deps.orders.inherited and (
                (nested is not None and row["status"] == "held")
                or row["status"] in _REGISTERABLE
            ):
                registered = await self.register(
                    key, body, row, linked=nested is not None
                )
            if reported > known:
                self.deps.events.report(report, missing)
                self.deps.orders.trades.update(seen)
                self.deps.orders.executed[key] = reported
            elif not registered:
                self.deps.events.report(report)
            if registered:
                self.deps.orders.inherited.pop(key)
                if self.deps.api.health:
                    self.deps.api.health.pending = bool(self.deps.orders.inherited)
            if row["status"] != "rejected":
                self.deps.orders.accepted.add(key)
            if row["status"] in ("filled", "canceled", "expired", "rejected"):
                await self.deps.finish(key, row["status"])

    async def restore(self):
        await self.deps.account()
        await self.resume_pending()
        for key in (
            set(self.deps.orders.local)
            - self.deps.orders.closed
            - self.deps.orders.inherited.keys()
        ):
            await self.recover(key)
        for row in await self.positions():
            self.deps.events.report(
                position_report(row, self.deps.account_id, self.deps.now())
            )
