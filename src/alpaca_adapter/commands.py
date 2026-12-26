"""Outbound commands. Serialize submissions and broker identity changes."""

import asyncio
import logging
import time
from decimal import Decimal
from http.client import HTTPException
from json import JSONDecodeError
from types import SimpleNamespace
from urllib.error import HTTPError

from nautilus_trader.model import (
    ClientOrderId,
    OrderSide,
    VenueOrderId,
)

from .order_payload import payload
from .ownership import OrderOwner, verify_identity
from .ports import CommandPorts, SubmissionPaused
from .precision import validate_prices
from .primitives import VENUE, describe, price, qty, stamp
from .recovery import RECOVERY_TAG

log = logging.getLogger(__name__)


def denial(exc):
    """Our own checks explain themselves. Broker failures need their cause."""
    if type(exc) is ValueError:
        return str(exc)
    return f"Cannot verify broker state: {describe(exc)}"


class OrderCommands:
    def __init__(self, deps: CommandPorts):
        self.deps = deps

    def submission_paused(self):
        # Recheck after yielding to disk, the command lock or a broker request.
        return bool(
            self.deps.orders.inherited
            or self.deps.journal.stop.exists()
            or not self.deps.connected()
            or (self.deps.api.health and not self.deps.api.health.status()["ready"])
        )

    async def _submit_order(self, command):
        async with self.deps.orders.submit_lock:
            await self.submit_checked(command)

    async def submit_checked(self, command):
        order = command.order
        if RECOVERY_TAG in (getattr(order, "tags", None) or ()):
            # Registration passes through the native command queue. This branch
            # is independent of journal contents, readiness and order lifetime.
            original = self.deps.orders.local.get(str(order.client_order_id))
            if (
                original is None
                or original.init_id != order.init_id
                or original.strategy_id != order.strategy_id
            ):
                self.deps.events.denied(order, "Invalid recovery command")
            return
        try:
            body = payload(order)
            if Decimal(body["qty"]) % 1:
                raise ValueError("Managed equity orders require whole shares")
            owner = OrderOwner.from_order(order, getattr(command, "position_id", None))
            if getattr(order, "linked_order_ids", None) or getattr(
                order, "parent_order_id", None
            ):
                raise ValueError("Submit contingent orders as an order list")
            if "limit_price" in body or "stop_price" in body:
                instrument = self.deps.cache.instrument(order.instrument_id)
                if instrument is None:
                    raise ValueError("Missing instrument metadata")
                validate_prices(body, instrument.price_increment)
        except ValueError as exc:
            self.deps.events.denied(order, str(exc))
            return
        cid = body["client_order_id"]
        if cid in self.deps.orders.local:
            if self.deps.orders.local[cid].strategy_id != order.strategy_id:
                self.deps.events.denied(
                    order, "Client order ID belongs to another strategy"
                )
                return
            # Redelivery must never cause another broker POST.
            await self.deps.recover(cid)
            return
        if not self.deps.connected():
            self.deps.events.denied(order, "Account stream is not synchronized")
            return
        if self.deps.orders.inherited or self.deps.journal.stop.exists():
            self.deps.events.denied(order, "Unresolved prior orders or STOP active")
            return
        try:
            await self.deps.preflight(body, owner=owner)
        except (ValueError, OSError, HTTPException, KeyError) as exc:
            self.deps.events.denied(
                order,
                denial(exc),
            )
            return
        if (
            self.deps.journal.stop.exists()
            or self.deps.orders.inherited
            or not self.deps.connected()
        ):
            self.deps.events.denied(order, "Execution paused during validation")
            return
        if not await self.deps.persist(self.deps.journal.reserve, body, owner):
            self.deps.events.denied(order, "Client order ID already reserved")
            return
        if self.submission_paused():
            await self.deps.finish(cid, "denied")
            self.deps.events.denied(order, "Execution paused during reservation")
            return
        self.deps.orders.local[cid] = order
        try:
            # A stream event with the same client ID cannot establish ownership
            # ahead of the response to our POST.
            async with self.deps.orders.control:
                await self.post_reserved(order, body, cid)
        except (Exception, asyncio.CancelledError) as exc:
            if cid not in self.deps.orders.closed:
                log.error(
                    "Order %s is unresolved (%s). New orders are blocked",
                    cid,
                    describe(exc),
                )
                self.deps.orders.inherited[cid] = body
                if self.deps.api.health:
                    self.deps.api.health.pending = True
            raise

    async def post_reserved(self, order, body, cid):
        self.deps.orders.submitted_at[cid] = time.monotonic()
        self.deps.events.submitted(order)
        try:
            result = await self.deps.api.request("/orders", "POST", body)
        except SubmissionPaused:
            self.deps.events.rejected(
                order, "Paused before dispatch", self.deps.now(), False
            )
            await self.deps.finish(cid, "rejected")
            return
        except (OSError, TimeoutError, HTTPException, JSONDecodeError) as exc:
            if isinstance(exc, HTTPError):
                exc.close()
            # Never retry a POST. Resolve ambiguous transport failures by client ID.
            log.warning(
                "Order %s was not confirmed (%s). Looking it up", cid, describe(exc)
            )
            try:
                result = await self.deps.api.request(
                    "/orders:by_client_order_id",
                    client_order_id=self.deps.orders.broker_id(cid),
                )
            except HTTPError as check:
                if (
                    check.code == 404
                    and isinstance(exc, HTTPError)
                    and exc.code in (400, 401, 403, 422, 429)
                ):
                    check.close()
                    self.deps.events.rejected(
                        order,
                        f"Alpaca {exc}",
                        self.deps.now(),
                        False,
                    )
                    await self.deps.finish(cid, "rejected")
                    return
                raise
            if isinstance(exc, HTTPError) and exc.code in (400, 401, 403, 422, 429):
                # An existing broker order with this ID could be unrelated.
                self.deps.events.rejected(
                    order,
                    "Client ID already in use or rejected",
                    self.deps.now(),
                    False,
                )
                await self.deps.finish(cid, "rejected")
                return
            log.info("Order %s found at Alpaca as %s", cid, result.get("status"))
        verify_identity(body, result)
        await self.deps.update(result)

    async def _cancel_order(self, c):
        async with self.deps.orders.control:
            cid = str(c.client_order_id)
            if cid in self.deps.orders.closed or cid in self.deps.orders.canceling:
                return
            try:
                await self.cancel_current(c)
            except Exception as exc:
                # Without an outcome the strategy would wait on it forever.
                order = self.deps.orders.local.get(cid)
                if order is not None and cid not in self.deps.orders.closed:
                    known = self.deps.orders.venue_ids.get(cid)
                    self.deps.events.cancel_rejected(
                        order,
                        VenueOrderId(known) if known else None,
                        f"Cannot verify cancellation: {describe(exc)}",
                        self.deps.now(),
                        getattr(c, "command_id", None),
                    )
                raise

    async def cancel_current(self, c):
        cid = str(c.client_order_id)
        order = self.deps.orders.local.get(cid)
        # Nautilus resolves a pending command only when its ID matches.
        command_id = getattr(c, "command_id", None)

        def deny(target, reason):
            self.deps.events.cancel_denied(target, reason, self.deps.now(), command_id)

        if order is None:
            cached = self.deps.cache.order(ClientOrderId(cid))
            if cached is None:
                raise ValueError("Cannot cancel an unknown order")
            deny(cached, "Cannot cancel an unmanaged order")
            return
        if getattr(c, "strategy_id", order.strategy_id) != order.strategy_id:
            deny(order, "Cannot cancel another strategy's order")
            return
        known = self.deps.orders.venue_ids.get(cid)
        if not known:
            deny(order, "Cannot cancel before broker identity is confirmed")
            return
        if (
            c.venue_order_id
            and str(c.venue_order_id) != known
            and cid not in self.deps.orders.bindings
        ):
            deny(order, "Cancellation venue ID mismatch")
            return
        vid = VenueOrderId(known)
        path = "/orders/" + str(vid)
        try:
            await self.deps.api.request(path, "DELETE")
        except HTTPError as exc:
            exc.close()
            if exc.code in (404, 422):
                try:
                    await self.deps.recover(cid)
                except (OSError, HTTPException) as check:
                    log.warning("Cannot check order %s: %s", cid, describe(check))
                if cid in self.deps.orders.closed:
                    return
            self.deps.events.cancel_rejected(
                order, vid, f"Alpaca {exc}", self.deps.now(), command_id
            )
            return
        except (OSError, HTTPException) as exc:
            log.warning(
                "Cancellation of %s got no confirmation (%s). Looking it up",
                cid,
                describe(exc),
            )
            try:
                await self.deps.recover(cid)
            except (OSError, HTTPException) as check:
                # The request may have worked. Keep checking in the background.
                log.warning("Cannot check order %s: %s", cid, describe(check))
            if cid in self.deps.orders.closed:
                return
        self.deps.orders.canceling.add(cid)
        self.deps.create_task(
            self.confirm_cancel(cid, path, command_id), "alpaca-cancel-check"
        )

    async def confirm_cancel(self, cid, path, command_id=None):
        for delay in (0.5, 1, 2, 4):
            await asyncio.sleep(delay)
            if cid in self.deps.orders.closed:
                return
            try:
                row = await self.deps.api.request(path)
                await self.deps.update(self.deps.orders.logical(row))
            except Exception as exc:  # noqa: BLE001 - A result must still follow.
                log.warning("Cannot check canceled order %s: %s", cid, describe(exc))
            if cid in self.deps.orders.closed:
                return

        try:
            await self.deps.recover(cid)
        except Exception as exc:  # noqa: BLE001 - A result must still follow.
            log.warning("Cannot check canceled order %s: %s", cid, describe(exc))
        if cid not in self.deps.orders.closed:
            # Forget the attempt, or a later cancellation would be ignored.
            self.deps.orders.canceling.discard(cid)
            self.deps.events.cancel_rejected(
                self.deps.orders.local.get(cid)
                or self.deps.cache.order(ClientOrderId(cid)),
                VenueOrderId(path.split("/")[-1]),
                "Alpaca cancellation not confirmed",
                self.deps.now(),
                command_id,
            )

    async def _cancel_all_orders(self, c):
        for o in self.deps.cache.orders_open(
            venue=VENUE, instrument_id=c.instrument_id, strategy_id=c.strategy_id
        ):
            key = str(o.client_order_id)
            if (
                key not in self.deps.orders.local
                or key in self.deps.orders.closed
                or o.instrument_id != c.instrument_id
                or o.strategy_id != c.strategy_id
            ):
                continue
            if (
                c.order_side in (OrderSide.BUY, OrderSide.SELL)
                and c.order_side != o.side
            ):
                continue
            try:
                await self._cancel_order(
                    SimpleNamespace(
                        client_order_id=o.client_order_id,
                        venue_order_id=o.venue_order_id,
                        strategy_id=o.strategy_id,
                        command_id=getattr(c, "command_id", None),
                    )
                )
            except Exception:
                # One failure must not leave the remaining orders working.
                log.exception("Cancellation of %s failed", key)

    async def _submit_order_list(self, command):
        from .linked import linked_payload, match_group

        orders = [
            self.deps.cache.order(k) for k in command.order_list.client_order_ids()
        ]
        if any(o is None for o in orders):
            raise ValueError("Missing cached order")
        async with self.deps.orders.submit_lock:
            try:
                if any(RECOVERY_TAG in (order.tags or ()) for order in orders):
                    raise ValueError("Recovery orders cannot be submitted as a list")
                if any(order.strategy_id != orders[0].strategy_id for order in orders):
                    raise ValueError("Cannot mix strategies in a linked order")
                request, rows = linked_payload(orders, payload)
                owners = [
                    OrderOwner.from_order(o, getattr(command, "position_id", None))
                    for o in orders
                ]
                for o, row in zip(orders, rows, strict=True):
                    validate_prices(
                        row,
                        self.deps.cache.instrument(o.instrument_id).price_increment,
                    )
                if (
                    not self.deps.connected()
                    or self.deps.orders.inherited
                    or self.deps.journal.stop.exists()
                ):
                    raise ValueError("Account not ready")
                await self.deps.preflight(rows[0], owner=owners[0])
                if (
                    self.deps.orders.inherited
                    or self.deps.journal.stop.exists()
                    or not self.deps.connected()
                    or not await self.deps.persist(
                        self.deps.journal.reserve_many, rows, owners, True
                    )
                ):
                    raise ValueError("Blocked or duplicate order list")
            except (ValueError, OSError, HTTPException, KeyError) as exc:
                for order in orders:
                    self.deps.events.denied(order, denial(exc))
                return
            async with self.deps.orders.control:
                if self.submission_paused():
                    for order, row in zip(orders, rows, strict=True):
                        await self.deps.finish(row["client_order_id"], "denied")
                        self.deps.events.denied(
                            order, "Execution paused during reservation"
                        )
                    return
                for order, row in zip(orders, rows, strict=True):
                    self.deps.orders.local[row["client_order_id"]] = order
                    self.deps.events.submitted(order)
                try:
                    result = await self.deps.api.request("/orders", "POST", request)
                    responses = match_group(rows, result)
                    for body, leg in zip(rows[1:], responses[1:], strict=True):
                        await self.deps.bind(body, leg)
                    for response in responses:
                        await self.deps.update(self.deps.orders.logical(response))
                except SubmissionPaused:
                    for order, row in zip(orders, rows, strict=True):
                        self.deps.events.rejected(
                            order,
                            "Paused before dispatch",
                            self.deps.now(),
                            False,
                        )
                        await self.deps.finish(row["client_order_id"], "rejected")
                    return
                except BaseException:
                    self.deps.orders.inherited.update(
                        await self.deps.persist(self.deps.journal.pending)
                    )
                    if self.deps.api.health:
                        self.deps.api.health.pending = True
                    raise

    async def _modify_order(self, c):
        key = str(c.client_order_id)
        order = self.deps.orders.local.get(key)
        command_id = getattr(c, "command_id", None)

        def deny(target, reason):
            # Only for requests that never left this process.
            self.deps.events.modify_denied(target, reason, self.deps.now(), command_id)

        if order is None:
            cached = self.deps.cache.order(ClientOrderId(key))
            if cached is None:
                raise ValueError("Cannot modify an unknown order")
            deny(cached, "Cannot modify an unmanaged order")
            return
        vid = c.venue_order_id or self.deps.cache.venue_order_id(c.client_order_id)

        if getattr(c, "strategy_id", order.strategy_id) != order.strategy_id:
            deny(order, "Cannot modify another strategy's order")
            return

        def reject(reason):
            self.deps.events.modify_rejected(
                order, vid, reason, self.deps.now(), command_id
            )

        def unresolved(check=True):
            self.deps.orders.inherited[key] = body
            if self.deps.api.health:
                self.deps.api.health.pending = True
            if check:
                self.deps.create_task(self.check_modified(key), "alpaca-modify-check")

        async with self.deps.orders.submit_lock:
            if (
                not self.deps.connected()
                or self.deps.orders.inherited
                or self.deps.journal.stop.exists()
                or not vid
                or key not in self.deps.orders.local
                or key in self.deps.orders.closed
            ):
                deny(order, "Order unavailable or execution paused")
                return
            body = (await self.deps.persist(self.deps.journal.pending)).get(key)
            if (
                not body
                or body["type"] != "limit"
                or c.trigger_price is not None
                or order.order_list_id
                or self.deps.orders.executed.get(key)
            ):
                deny(order, "Only unfilled standalone limits can be modified")
                return
            from uuid import uuid4

            alias = "nt-" + uuid4().hex
            patch = {"client_order_id": alias}
            if c.quantity is not None:
                patch["qty"] = str(c.quantity)
            if c.price is not None:
                patch["limit_price"] = str(c.price)
            if len(patch) == 1 or Decimal(patch.get("qty", body["qty"])) % 1:
                deny(order, "Supply a limit or whole share quantity")
                return
            updated = {**body, **patch, "client_order_id": key}
            try:
                validate_prices(
                    updated,
                    self.deps.cache.instrument(order.instrument_id).price_increment,
                )
                await self.deps.preflight(
                    updated, exclude=str(vid), owner=OrderOwner.from_order(order)
                )
            except (ValueError, OSError, HTTPException, KeyError) as exc:
                deny(order, denial(exc))
                return
            async with self.deps.orders.control:
                if (
                    self.deps.orders.executed.get(key)
                    or key in self.deps.orders.canceling
                    or key in self.deps.orders.closed
                    or self.deps.journal.stop.exists()
                    or not self.deps.connected()
                ):
                    deny(order, "Order changed before replacement")
                    return
                await self.deps.persist(
                    self.deps.journal.record,
                    key,
                    {"replace": patch, "venue": str(vid)},
                )
                if (
                    self.submission_paused()
                    or key in self.deps.orders.closed
                    or self.deps.orders.executed.get(key)
                ):
                    deny(order, "Execution paused during replacement")
                    return
                try:
                    result = await self.deps.api.request(
                        "/orders/" + str(vid), "PATCH", patch
                    )
                except SubmissionPaused:
                    deny(order, "Paused before dispatch")
                    return
                except HTTPError as exc:
                    if exc.code in (400, 403, 404, 422):
                        exc.close()
                        reject(f"Replacement rejected: {exc}")
                        return
                    unresolved()
                    raise
                except BaseException as exc:
                    # A cancelled command means the client is shutting down.
                    unresolved(check=isinstance(exc, Exception))
                    raise
                if (
                    result.get("replaces") != str(vid)
                    or result["client_order_id"] != alias
                ):
                    unresolved()
                    raise RuntimeError("Unknown replacement identity")
                try:
                    result = await self.confirm_replacement(result, vid, alias)
                    if result["status"] == "rejected":
                        reject("Alpaca rejected replacement")
                        await self.deps.recover(key, body)
                        return
                    await self.deps.bind(updated, result)
                except Exception:
                    unresolved()
                    raise
                await self.deps.persist(self.deps.journal.record, key, result)
                self.deps.events.updated(
                    order,
                    VenueOrderId(result["id"]),
                    qty(updated["qty"]),
                    price(updated["limit_price"]),
                    None,
                    None,
                    stamp(result["updated_at"]),
                )
                await self.deps.update(self.deps.orders.logical(result))

    async def check_modified(self, key):
        """Report the order as Alpaca has it after an unconfirmed change.

        A late change can still land, so keep looking after the first answer.
        """
        for delay in (1, 2, 4):
            await asyncio.sleep(delay)
            async with self.deps.orders.control:
                if key in self.deps.orders.closed:
                    return
                try:
                    await self.deps.recover(key)
                except (OSError, HTTPException) as exc:
                    log.warning(
                        "Cannot check modified order %s: %s", key, describe(exc)
                    )

    async def confirm_replacement(self, result, vid, alias):
        # PATCH can acknowledge a request that loses a race with the old fill.
        for delay in (0, 0.1, 0.25, 0.5, 1, 2):
            if delay:
                await asyncio.sleep(delay)
                result = await self.deps.api.request("/orders/" + result["id"])
            if result.get("replaces") != str(vid) or result["client_order_id"] != alias:
                raise RuntimeError("Replacement identity changed")
            if result["status"] == "rejected":
                return result
            if result["status"] in (
                "new",
                "partially_filled",
                "filled",
                "canceled",
                "expired",
            ):
                original = await self.deps.api.request("/orders/" + str(vid))
                if (
                    original["status"] == "replaced"
                    and original.get("replaced_by") == result["id"]
                    and Decimal(original["filled_qty"]) == 0
                ):
                    return result
        raise RuntimeError("Ambiguous replacement, reconcile before resuming")
