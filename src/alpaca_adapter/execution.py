"""One execution client owns state shared by commands, updates and reports."""

import asyncio
import json
import logging
import sqlite3
from decimal import Decimal
from http.client import HTTPException
from pathlib import Path

from nautilus_trader.live.clients import ExecutionClient, ExecutionClientFactory
from nautilus_trader.model import (
    AccountBalance,
    AccountId,
    AccountType,
    Money,
    OmsType,
)

from .checkpoints import Checkpoint
from .commands import OrderCommands
from .guards import PortfolioLimits, RiskLimit, check_funding
from .journal import Journal
from .order_payload import payload
from .ownership import (
    check_sale,
    managed_positions,
    reconcile_allocations,
    verify_identity,
)
from .ports import (
    BrokerPort,
    CommandPorts,
    EventPort,
    JournalPort,
    ReconciliationPorts,
    UpdatePorts,
)
from .primitives import USD, VENUE, describe, stamp
from .reconciliation import Reconciliation
from .state import OrderState
from .transport import Streaming, Transport
from .updates import OrderUpdates

log = logging.getLogger(__name__)

__all__ = ["AlpacaExecution", "AlpacaExecutionFactory", "payload"]


class AlpacaExecution(Streaming, ExecutionClient):
    api: BrokerPort
    _journal: JournalPort | None = None
    journal_factory = Journal
    limits: PortfolioLimits

    @property
    def journal(self) -> JournalPort:
        if self._journal is None:
            raise RuntimeError("Account journal unavailable before connection")
        return self._journal

    @journal.setter
    def journal(self, value: JournalPort):
        self._journal = value

    strategies: tuple = ()
    actions_file: str | None = None

    def initialize_session(self):
        self.orders = OrderState()
        self._journal = None

    def _session_ports(self):
        # Bind callbacks to the current session, never pass the client to a service.
        return {
            "orders": self.orders,
            "api": self.api,
            "journal": self.journal,
            "now": self.clock.timestamp_ns,
            "persist": self.persist,
            "finish": self.finish,
            "events": EventPort(
                submitted=self.generate_order_submitted,
                accepted=self.generate_order_accepted,
                rejected=self.generate_order_rejected,
                denied=self.generate_order_denied,
                cancel_denied=self.generate_order_cancel_denied,
                cancel_rejected=self.generate_order_cancel_rejected,
                modify_denied=self.generate_order_modify_denied,
                modify_rejected=self.generate_order_modify_rejected,
                canceled=self.generate_order_canceled,
                expired=self.generate_order_expired,
                filled=self.generate_order_filled,
                updated=self.generate_order_updated,
                report=self._handle_report,
            ),
        }

    def _mark_unsynchronized(self):
        self.ready = False
        # Reconnecting is what restores a consistent state. Without it, trading
        # would stay blocked for as long as the current connection lasts.
        if getattr(self, "ws", None):
            log.warning("Order state is inconsistent. Reconnecting to restore it")
            self.create_task(self.ws.close(), "alpaca-resync")

    @property
    def commands(self):
        return OrderCommands(
            CommandPorts(
                **self._session_ports(),
                cache=self.cache,
                connected=lambda: self.ready and not self.reader.done(),
                create_task=self.create_task,
                preflight=self.preflight,
                recover=self.recover,
                update=self.update,
                bind=self.bind,
            )
        )

    @property
    def updates(self):
        return OrderUpdates(
            UpdatePorts(
                **self._session_ports(),
                disconnect=self._mark_unsynchronized,
                pin=self.pin,
                recover=self.recover,
                account=self.account,
            )
        )

    @property
    def reconciliation(self):
        return Reconciliation(
            ReconciliationPorts(
                **self._session_ports(),
                cache=self.cache,
                disconnect=self._mark_unsynchronized,
                pin=self.pin,
                bind=self.bind,
                account=self.account,
                strategies=self.strategies,
                account_id=self.account_id,
                trader_id=self.trader_id,
                client_id=self.client_id,
            )
        )

    async def persist(self, operation, *args):
        # A cancelled coroutine cannot cancel an in-flight SQLite transaction.
        # Drain it before releasing the writer fence or admitting another write.
        async with self.orders.storage_lock:
            task = asyncio.create_task(asyncio.to_thread(operation, *args))
            try:
                return await asyncio.shield(task)
            except asyncio.CancelledError:
                await task
                raise
            except sqlite3.Error as exc:
                log.error("Journal write failed, trading is blocked: %s", exc)
                self.ready = False
                if self.api.health:
                    self.api.health.pending = True
                raise

    async def _connect(self):
        self.initialize_session()
        await self.account()
        self.api.write_guard = self.commands.submission_paused
        self.api.stop_file = self.journal.stop
        self.owner = self.journal.claim()
        try:
            self.orders.inherited = await self.persist(self.journal.pending)
            self.orders.venue_ids = await self.persist(self.journal.venues)
            self.orders.bindings = await self.persist(self.journal.bindings)
            self.orders.reverse = {v: k for k, v in self.orders.bindings.items()}
            if self.api.health:
                self.api.health.pending = bool(self.orders.inherited)
                self.api.health.paused = self.journal.stop
            for strategy in self.strategies:
                bind = getattr(strategy, "bind_checkpoint", None)
                if callable(bind):
                    checkpoint = Checkpoint(
                        self.journal, str(self.trader_id), str(strategy.strategy_id)
                    )
                    bind(checkpoint)
            # Buffer stream messages until replacement aliases and ownership are known.
            async with self.orders.control:
                await self.start_stream(False)
                await self.resume_pending()
                if self.actions_file:
                    await self.sync_actions(await self.api.request("/positions"))
            if self.api.health:
                self.audit_task = self.create_task(
                    self.watch_exposure(), "alpaca-exposure"
                )
        except BaseException:
            await self._disconnect()
            raise

    async def _disconnect(self):
        try:
            if hasattr(self, "audit_task"):
                self.audit_task.cancel()
                await asyncio.gather(self.audit_task, return_exceptions=True)
            if hasattr(self, "reader"):
                await super()._disconnect()
        finally:
            if getattr(self, "owner", None):
                async with self.orders.storage_lock:
                    self.owner.close()

    async def finish(self, cid, status):
        await self.persist(self.journal.finish, cid, status)
        self.orders.finish(cid)
        if self.api.health:
            self.api.health.pending = bool(self.orders.inherited)

    async def account(self):
        snapshot = await self.api.request("/account")
        if (
            snapshot["status"] != "ACTIVE"
            or snapshot["currency"] != "USD"
            or snapshot["trading_blocked"]
        ):
            raise RuntimeError("Alpaca account unavailable")
        if self._journal is None:
            self.journal = await self.persist(
                self.journal_factory, self.api.mode, snapshot["id"]
            )
        elif self.journal.scope != f"{self.api.mode}:{snapshot['id']}":
            self.ready = False
            raise RuntimeError("Broker account changed")
        cash = Decimal(snapshot["cash"])
        if cash < 0:
            raise RuntimeError("Margin balances unsupported")
        free = max(Decimal(0), min(cash, Decimal(snapshot["buying_power"])))
        self.generate_account_state(
            [
                AccountBalance(
                    Money.from_decimal(cash, USD),
                    Money.from_decimal(cash - free, USD),
                    Money.from_decimal(free, USD),
                )
            ],
            [],
            True,
            self.clock.timestamp_ns(),
        )

    async def _query_account(self, command):
        await self.account()

    def positions_differ(self, positions):
        native: dict[str, Decimal] = {}
        for position in self.cache.positions_open(venue=VENUE):
            symbol = str(position.instrument_id.symbol)
            # Shares held before a restart sit in an external position. Selling
            # some of them opens a negative one beside it. Only the net matters.
            quantity = Decimal(str(position.signed_qty))
            native[symbol] = native.get(symbol, 0) + quantity
        native = {symbol: net for symbol, net in native.items() if net}
        broker = {p["symbol"]: Decimal(p["qty"]) for p in positions}
        return len(broker) != len(positions) or native != broker

    async def sync_actions(self, positions):
        path = self.actions_file
        if path:

            def load():
                events = json.loads(Path(path).read_text())
                if not isinstance(events, list):
                    raise TypeError("Expected corporate actions array")
                self.journal.import_actions(events, positions)

            try:
                await self.persist(load)
            except (ArithmeticError, KeyError, TypeError, ValueError, OSError) as exc:
                if self.api.health:
                    self.api.health.exposure_mismatch = True
                raise ValueError("Corporate action reconciliation failed") from exc

    async def audit_exposure(self):
        positions, orders = await asyncio.gather(
            self.api.request("/positions"),
            self.api.request("/orders", status="open", limit=500),
        )
        if len(orders) >= 500:
            raise ValueError("Incomplete order list")
        await self.sync_actions(positions)
        allocations = await self.persist(self.journal.allocations)
        try:
            managed = managed_positions(allocations, positions)
        except ValueError:
            return {"allocation_mismatches_total": True}
        active = (
            self.orders.local.keys() & self.orders.venue_ids.keys()
        ) - self.orders.closed
        pending = await self.persist(self.journal.pending)
        try:
            self.orders.validate_snapshot(orders, active, pending)
        except ValueError:
            mismatch = True
        else:
            mismatch = False
        return {
            "allocation_mismatches_total": False,
            "position_mismatches_total": self.positions_differ(managed),
            "order_mismatches_total": mismatch,
        }

    async def watch_exposure(self):
        health = self.api.health
        if health is None:
            return
        previous: dict[str, bool] = {}
        while True:
            await asyncio.sleep(15)
            if not self.ready:
                previous = {}
                continue
            try:
                if self.orders.inherited.keys() - self.orders.venue_ids.keys():
                    async with self.orders.control:
                        await self.resume_pending()
                findings = await self.audit_exposure()
            except (
                OSError,
                HTTPException,
                ValueError,
                KeyError,
                ArithmeticError,
            ) as exc:
                log.warning("Account check failed: %s", describe(exc))
                health.exposure_mismatch = True
                health.counts["audit_failures_total"] += 1
                previous = {}
                continue
            for key, active in findings.items():
                if active and (
                    key == "allocation_mismatches_total" or previous.get(key)
                ):
                    health.counts[key] += 1
                    log.error("Account check found %s", key.removesuffix("_total"))
            health.exposure_mismatch = findings["allocation_mismatches_total"] or any(
                value and previous.get(key) for key, value in findings.items()
            )
            previous = findings

    async def preflight(self, body, exclude=None, owner=None):
        # A native fill/cancel callback may immediately submit another order.
        # Wait for its journal transition before taking the reservation snapshot.
        async with self.orders.lock:
            active = self.orders.local.keys() - self.orders.closed
        account, positions, orders = await asyncio.gather(
            self.api.request("/account"),
            self.api.request("/positions"),
            self.api.request("/orders", status="open", limit=500),
        )
        if self.journal.scope != f"{self.api.mode}:{account['id']}":
            raise ValueError("Account identity changed")
        if len(orders) >= 500:
            raise ValueError("Cannot verify complete open orders")
        await self.sync_actions(positions)
        pending = await self.persist(self.journal.pending)
        self.orders.validate_snapshot(orders, active, pending, body)
        orders = [self.orders.logical(row) for row in orders]
        if exclude is not None and not any(
            row["id"] == exclude and row["client_order_id"] == body["client_order_id"]
            for row in orders
        ):
            raise ValueError("Replacement target changed")
        orders = [row for row in orders if row["id"] != exclude]
        if body["side"] == "sell":
            if owner is None:
                raise ValueError("A sale requires an identified strategy")
            allocations, owners = await self.persist(self.journal.sale_snapshot, orders)
            check_sale(owner, body, orders, positions, allocations, owners)
        else:
            allocations = await self.persist(self.journal.allocations)
        try:
            managed = managed_positions(allocations, positions)
        except ValueError:
            if self.api.health:
                self.api.health.exposure_mismatch = True
                self.api.health.counts["allocation_mismatches_total"] += 1
            raise
        if body["symbol"] in reconcile_allocations(allocations, positions):
            raise ValueError("External holdings on target symbol")
        if self.positions_differ(managed):
            if self.api.health:
                self.api.health.counts["position_mismatches_total"] += 1
            raise ValueError("Reconcile broker and Nautilus positions before trading")
        ask = None
        if body["side"] == "buy" and "limit_price" not in body:
            row = await self.api.request(
                f"/stocks/{body['symbol']}/quotes/latest", data=True, feed=self.api.feed
            )
            quote = row["quote"]
            age = (self.clock.timestamp_ns() - stamp(quote["t"])) / 1e9
            if (
                not -2
                <= age
                <= (self.api.health.stale_seconds if self.api.health else 120)
                or quote["ap"] <= 0
            ):
                raise ValueError("Stale or missing ask")
            ask = quote["ap"]
        if (
            active != self.orders.local.keys() - self.orders.closed
            or self.positions_differ(managed)
        ):
            raise ValueError("Exposure changed during validation")
        try:
            check_funding(body, account, positions, orders, ask, self.limits)
        except RiskLimit as exc:
            if self.api.health:
                self.api.health.counts["risk_denials_total"] += 1
            raise ValueError(str(exc)) from exc
        if self.api.health and not self.api.health.status()["ready"]:
            raise ValueError("Unhealthy account or data stream")

    async def pin(self, key, venue):
        known = self.orders.venue_ids.get(key)
        if not venue or (known and venue != known):
            self.ready = False
            raise RuntimeError("Inconsistent venue order identity")
        if not known:
            await self.persist(self.journal.pin, key, venue)
            self.orders.venue_ids[key] = venue

    async def bind(self, body, actual):
        cid = body["client_order_id"]
        alias = actual["client_order_id"]
        verify_identity({**body, "client_order_id": alias}, actual)
        await self.persist(self.journal.bind, cid, alias, body, actual["id"])
        self.orders.bind(cid, alias, actual["id"])

    async def _submit_order(self, command):
        return await self.commands._submit_order(command)

    async def post_reserved(self, order, body, cid):
        return await self.commands.post_reserved(order, body, cid)

    async def _cancel_order(self, c):
        return await self.commands._cancel_order(c)

    async def confirm_cancel(self, cid, path, command_id=None):
        return await self.commands.confirm_cancel(cid, path, command_id)

    async def _cancel_all_orders(self, c):
        return await self.commands._cancel_all_orders(c)

    async def _submit_order_list(self, command):
        return await self.commands._submit_order_list(command)

    async def _modify_order(self, c):
        return await self.commands._modify_order(c)

    async def confirm_replacement(self, result, vid, alias):
        return await self.commands.confirm_replacement(result, vid, alias)

    async def consume(self, message):
        return await self.updates.consume(message)

    async def update(self, row, event=None):
        return await self.updates.update(row, event)

    async def resume_pending(self):
        return await self.reconciliation.resume_pending()

    async def _generate_order_status_report(self, c):
        return await self.reconciliation._generate_order_status_report(c)

    async def _query_order(self, c):
        return await self.reconciliation._query_order(c)

    async def _generate_order_status_reports(self, c):
        return await self.reconciliation._generate_order_status_reports(c)

    async def _generate_position_status_reports(self, c):
        return await self.reconciliation._generate_position_status_reports(c)

    async def _generate_fill_reports(self, c):
        return await self.reconciliation._generate_fill_reports(c)

    async def recover(self, key, body=None):
        if key in self.orders.inherited:
            for group in await self.persist(self.journal.linked_groups):
                if any(row["client_order_id"] == key for row in group):
                    return await self.reconciliation.resume_group(group)
        return await self.reconciliation.recover(key, body)

    async def restore(self):
        return await self.reconciliation.restore()


class AlpacaExecutionFactory(ExecutionClientFactory):
    def __init__(
        self,
        mode="paper",
        *,
        allow_live=False,
        health=None,
        feed="iex",
        limits=None,
        actions_file=None,
        broker_factory=Transport,
        journal_factory=Journal,
        strategies=(),
    ):
        if mode == "live" and allow_live is not True:
            raise ValueError("Live trading disabled")
        self.actions_file = actions_file
        self.broker_factory = broker_factory
        self.journal_factory = journal_factory
        self.strategies = tuple(strategies)
        self.mode = mode
        self.health = health
        self.feed = feed
        self.limits = limits if limits is not None else PortfolioLimits()

    # rc11 checks the factory base at runtime but declares create as static.
    def create(self, *, name, config, cache, clock, trader_id) -> AlpacaExecution:  # type: ignore[override]
        client = AlpacaExecution(
            name=name,
            config=config,
            cache=cache,
            clock=clock,
            trader_id=trader_id,
            venue=VENUE,
            account_id=AccountId("ALPACA-" + self.mode.upper()),
            account_type=AccountType.CASH,
            oms_type=OmsType.NETTING,
            base_currency=USD,
        )
        client.actions_file = self.actions_file
        client.strategies = self.strategies
        client.journal_factory = self.journal_factory
        client.api = self.broker_factory(
            self.mode, feed=self.feed, allow_live=self.mode == "live"
        )
        client.api.health = self.health
        client.limits = self.limits
        return client
