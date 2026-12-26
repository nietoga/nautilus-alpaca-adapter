"""Modification outcomes, overnight recovery and historical request contracts."""

import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace as NS
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch
from urllib.error import HTTPError

import pandas as pd
from nautilus_trader.core import UUID4
from nautilus_trader.model import (
    BarType,
    ClientOrderId,
    LimitOrder,
    OrderSide,
    OrderStatus,
    QuoteTick,
    TimeInForce,
)

from alpaca_adapter.catalog import AlpacaSource, Catalog
from alpaca_adapter.journal import Journal
from alpaca_adapter.order_payload import payload
from alpaca_adapter.ownership import OrderOwner
from alpaca_adapter.ports import SubmissionPaused
from alpaca_adapter.primitives import iid, price, qty, stamp
from tests.fixtures import ROW, data_client, equity, execution, market

OLD = "2025-10-31T14:30:00Z"
NEW = "2025-11-03T14:30:00Z"


def quote(time, bid_size=3):
    return {"t": time, "bp": 10, "ap": 11, "bs": bid_size, "as": 1}


def limit_order():
    base = market()
    return LimitOrder(
        base.trader_id,
        base.strategy_id,
        base.instrument_id,
        ClientOrderId("order-1"),
        OrderSide.BUY,
        qty(2),
        price("100.00"),
        TimeInForce.GTC,
        False,
        False,
        False,
        UUID4(),
        1,
    )


class Modification(IsolatedAsyncioTestCase):
    def setUp(self):
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        c = self.c = execution()
        c.generate_order_modify_denied = Mock()
        c.journal = Journal("paper", "account", Path(root.name))
        self.order = limit_order()
        body = payload(self.order)
        c.journal.reserve(body, OrderOwner.from_order(self.order))
        c.orders.local = {"order-1": self.order}
        c.orders.venue_ids = {"order-1": "venue-1"}
        c.cache.instrument.return_value = equity()
        c.cache.order.return_value = self.order
        self.row = {**ROW, **body}
        self.tasks = []
        c.create_task = lambda coro, name: self.tasks.append(coro)
        self.command = NS(
            client_order_id="order-1",
            venue_order_id="venue-1",
            command_id=UUID4(),
            price=price("101.00"),
            quantity=None,
            trigger_price=None,
        )

    def assert_denied(self):
        self.c.generate_order_modify_denied.assert_called_once()
        args = self.c.generate_order_modify_denied.call_args.args
        self.assertEqual(args[0].client_order_id, self.order.client_order_id)
        self.assertEqual(args[3], self.command.command_id)
        self.c.generate_order_modify_rejected.assert_not_called()
        self.c.api.request.assert_not_awaited()

    async def test_requests_never_sent_are_denied(self):
        def paused(c, command):
            c.journal.stop.touch()

        def other_strategy(c, command):
            command.strategy_id = "OTHER-001"

        def unmanaged(c, command):
            c.orders.local.clear()

        def unaligned(c, command):
            command.price = price("101.001")

        def failed_check(c, command):
            c.preflight.side_effect = ValueError("risk")

        def partly_filled(c, command):
            c.orders.executed["order-1"] = 1

        for prepare in (
            paused,
            other_strategy,
            unmanaged,
            unaligned,
            failed_check,
            partly_filled,
        ):
            with self.subTest(prepare.__name__):
                self.setUp()
                prepare(self.c, self.command)
                await self.c._modify_order(self.command)
                self.assert_denied()

    async def test_pause_before_dispatch_is_denied(self):
        self.c.api.request.side_effect = SubmissionPaused()
        await self.c._modify_order(self.command)
        self.c.generate_order_modify_denied.assert_called_once()
        self.c.generate_order_modify_rejected.assert_not_called()

    async def test_broker_refusal_names_its_command(self):
        self.c.api.request.side_effect = HTTPError("", 422, "no", {}, None)
        await self.c._modify_order(self.command)
        self.c.generate_order_modify_denied.assert_not_called()
        args = self.c.generate_order_modify_rejected.call_args.args
        self.assertEqual(args[4], self.command.command_id)

    async def run_checks(self):
        with patch("alpaca_adapter.commands.asyncio.sleep", new_callable=AsyncMock):
            for task in self.tasks:
                await task

    async def test_uncertain_change_reports_the_unchanged_order(self):
        c = self.c
        c.api.request.side_effect = TimeoutError()
        with self.assertRaises(TimeoutError):
            await c._modify_order(self.command)
        # Neither outcome is proven, so no refusal may be claimed.
        c.generate_order_modify_denied.assert_not_called()
        c.generate_order_modify_rejected.assert_not_called()
        c.api.request.side_effect = [TimeoutError(), self.row, self.row]
        await self.run_checks()
        report = c._handle_report.call_args.args[0]
        self.assertEqual(report.order_status, OrderStatus.ACCEPTED)
        self.assertEqual(str(report.price), "100.00")
        # A late change is still possible. New orders stay blocked.
        self.assertTrue(c.api.health.pending)

    async def test_shutdown_during_a_change_starts_no_work(self):
        self.c.api.request.side_effect = asyncio.CancelledError()
        with self.assertRaises(asyncio.CancelledError):
            await self.c._modify_order(self.command)
        self.assertTrue(self.c.api.health.pending)
        self.assertFalse(self.tasks)

    async def test_uncertain_change_reports_the_replacement(self):
        c = self.c
        sent = {}

        async def request(path, method="GET", body=None, **query):
            if method == "PATCH":
                sent.update(body)
                raise TimeoutError
            new = dict(self.row, **sent, id="venue-2", replaces="venue-1")
            if path == "/orders/venue-2" or query["client_order_id"] != "order-1":
                return new
            return dict(self.row, status="replaced", replaced_by="venue-2")

        c.api.request = request
        with self.assertRaises(TimeoutError):
            await c._modify_order(self.command)
        await self.run_checks()
        report = c._handle_report.call_args.args[0]
        self.assertEqual(str(report.venue_order_id), "venue-2")
        self.assertEqual(str(report.price), "101.00")


class CancelAll(IsolatedAsyncioTestCase):
    async def test_denial_names_the_original_command(self):
        c = execution()
        order = c.orders.local["order-1"]
        c.cache.orders_open.return_value = [
            NS(
                client_order_id="order-1",
                venue_order_id=None,
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                side=OrderSide.BUY,
            )
        ]
        command = NS(
            command_id=UUID4(),
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            order_side=OrderSide.BUY,
        )
        await c._cancel_all_orders(command)
        args = c.generate_order_cancel_denied.call_args.args
        self.assertEqual(args[3], command.command_id)

    async def test_broker_refusal_names_its_command(self):
        c = execution()
        c.orders.venue_ids["order-1"] = "venue-1"
        c.api.request.side_effect = HTTPError("", 403, "no", {}, None)
        command = NS(
            client_order_id="order-1", venue_order_id="venue-1", command_id=UUID4()
        )
        await c._cancel_order(command)
        args = c.generate_order_cancel_rejected.call_args.args
        self.assertEqual(args[4], command.command_id)

    async def test_unconfirmed_cancel_names_its_command(self):
        c = execution()
        c.orders.venue_ids["order-1"] = "venue-1"
        c.api.request.side_effect = TimeoutError()
        tasks = []
        c.create_task = lambda coro, name: tasks.append(coro)
        command = NS(
            client_order_id="order-1", venue_order_id="venue-1", command_id=UUID4()
        )
        with patch("alpaca_adapter.commands.asyncio.sleep", new_callable=AsyncMock):
            await c._cancel_order(command)
            await tasks[0]
        args = c.generate_order_cancel_rejected.call_args.args
        self.assertEqual(args[4], command.command_id)


class OvernightRestart(IsolatedAsyncioTestCase):
    async def test_done_for_day_order_returns_to_its_strategy(self):
        with TemporaryDirectory() as root:
            c = execution()
            order = limit_order()
            c.journal = Journal("paper", "account", Path(root))
            c.journal.reserve(payload(order), OrderOwner.from_order(order))
            c.orders.local.clear()
            c.orders.inherited = c.journal.pending()
            c.api.health.pending = True
            c.trader_id, c.client_id = order.trader_id, "ALPACA"
            c.strategies = (
                Mock(strategy_id=order.strategy_id, trader_id=order.trader_id),
            )
            cached = {}
            c.strategies[0].submit_order.side_effect = lambda order, client_id: (
                cached.update({order.client_order_id: order})
            )
            c.cache.order.side_effect = cached.get
            c.api.request.return_value = dict(
                ROW, **payload(order), status="done_for_day"
            )
            await c.resume_pending()
            self.assertIn("order-1", c.orders.local)
            self.assertFalse(c.orders.inherited)
            self.assertFalse(c.api.health.pending)
            self.assertTrue(c.journal.pending())


class History(IsolatedAsyncioTestCase):
    def request(self, **changes):
        return NS(
            **{
                "start": pd.Timestamp(OLD).to_pydatetime(),
                "end": pd.Timestamp(NEW).to_pydatetime(),
                "start_ns": stamp(OLD),
                "end_ns": stamp(NEW),
                "params": {"source": "test"},
                "limit": None,
                "request_id": UUID4(),
                **changes,
            }
        )

    async def test_multiple_instruments_share_one_ordered_response(self):
        c = data_client(symbols=("MU", "AMD"))
        ids = [iid("MU"), iid("AMD")]
        times = [f"2025-11-04T14:30:0{n}Z" for n in range(4)]
        for kind, rows in (
            ("quotes", [quote(t) for t in times]),
            ("trades", [{"t": t, "p": 10, "s": 1, "i": 1} for t in times]),
        ):
            with self.subTest(kind):
                c.api.request.side_effect = [
                    {kind: [rows[0], rows[2]]},
                    {kind: [rows[1], rows[3]]},
                ]
                await getattr(c, "_request_" + kind)(self.request(instrument_ids=ids))
                response = c._handle_response.call_args.args[0]
                self.assertEqual(response.instrument_ids, ids)
                self.assertEqual(
                    [str(t.instrument_id.symbol) for t in response.data],
                    ["MU", "AMD", "MU", "AMD"],
                )

    async def test_responses_keep_bounds_and_params(self):
        c = data_client()
        bar_type = BarType.from_str("MU.ALPACA-1-MINUTE-LAST-EXTERNAL")
        for kind in ("quotes", "trades", "bars"):
            with self.subTest(kind):
                c.api.request.side_effect = [{kind: []}]
                request = self.request(instrument_ids=[iid("MU")], bar_type=bar_type)
                await getattr(c, "_request_" + kind)(request)
                response = c._handle_response.call_args.args[0]
                self.assertEqual(
                    (response.start, response.end, response.params),
                    (request.start_ns, request.end_ns, request.params),
                )

    async def test_round_lot_quotes_become_shares(self):
        c = data_client()
        c.api.request.side_effect = [{"quotes": [quote(OLD), quote(NEW, 300)]}]
        await c._request_quotes(self.request(instrument_ids=[iid("MU")]))
        data = c._handle_response.call_args.args[0].data
        self.assertEqual([str(q.bid_size) for q in data], ["300", "300"])
        self.assertEqual([str(q.ask_size) for q in data], ["100", "1"])

    async def test_catalog_stores_round_lot_quotes_as_shares(self):
        api = Mock(feed="iex", request=AsyncMock(return_value={"quotes": [quote(OLD)]}))
        time = pd.Timestamp(OLD)
        (tick,) = await AlpacaSource(api).ticks("MU", "quotes", time, time)
        self.assertEqual((str(tick.bid_size), str(tick.ask_size)), ("300", "100"))

    async def test_sync_replaces_partitions_stored_in_round_lots(self):
        time = pd.Timestamp(OLD)
        tick = QuoteTick(
            iid("MU"),
            price("10.000000"),
            price("11.000000"),
            qty(300),
            qty(100),
            time.value,
            time.value,
        )
        source = Mock(
            sessions=AsyncMock(return_value=[("2025-10-31", time, time)]),
            ticks=AsyncMock(return_value=[tick]),
        )
        day = "2025-10-31"
        with TemporaryDirectory() as root:
            catalog = Catalog(root, "iex")
            (meta,) = await catalog.sync(source, ["MU"], day, day, ["quotes"])
            await catalog.sync(source, ["MU"], day, day, ["quotes"])
            self.assertEqual(source.ticks.await_count, 1)
            # Partitions written by earlier versions carry no unit.
            legacy = {k: v for k, v in meta.items() if k != "sizes"}
            folder = Path(root).resolve() / "iex/MU" / day / "quotes"
            await asyncio.to_thread(
                (folder / "current.json").write_text, json.dumps(legacy)
            )
            with self.assertLogs("alpaca_adapter.catalog", "WARNING"):
                catalog.read("MU", day, "quotes")
            with self.assertLogs("alpaca_adapter.catalog", "WARNING"):
                await catalog.sync(source, ["MU"], day, day, ["quotes"])
            self.assertEqual(source.ticks.await_count, 2)
            # A pinned replay must keep reproducing its original input.
            self.assertEqual(catalog.read("MU", day, "quotes", legacy)[0], [tick])
