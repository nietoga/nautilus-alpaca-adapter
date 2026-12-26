import asyncio
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, Mock, patch
from urllib.error import HTTPError

from nautilus_trader.core import UUID4
from nautilus_trader.model import (
    ClientOrderId,
    LimitOrder,
    OrderSide,
    StrategyId,
    TimeInForce,
    TraderId,
)

from alpaca_adapter.config import Settings
from alpaca_adapter.guards import PortfolioLimits, RiskLimit, check_funding
from alpaca_adapter.health import Health
from alpaca_adapter.journal import Journal
from alpaca_adapter.ownership import AllocationFill, OrderOwner
from alpaca_adapter.primitives import iid, price, qty, stamp
from tests.fixtures import ROW, TIME, execution

ACCOUNT = {
    "id": "a",
    "status": "ACTIVE",
    "currency": "USD",
    "cash": "1000",
    "buying_power": "1000",
    "equity": "950",
    "last_equity": "1000",
}
BUY = dict(ROW, limit_price="100", type="limit")
POSITION = {"symbol": "MU", "qty": "3", "market_value": "300"}


class Limits(TestCase):
    def test_config(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "limits.toml"
            path.write_text(
                'mode="paper"\nsymbols=["MU"]\n[limits]\nmax_gross_usd=450.25\nmax_symbol_usd=300\nmax_daily_loss_usd=15'
            )
            self.assertEqual(
                Settings.read(path).limits, PortfolioLimits(450.25, 300, 15)
            )
        for value in (-1, 0, True, float("inf"), float("nan"), "500"):
            with self.assertRaises(ValueError):
                PortfolioLimits(max_symbol_usd=value)
        with self.assertRaises(ValueError):
            Settings(mode="backtest", limits=PortfolioLimits(100))

    def test_gross_and_symbol_include_unfilled_balance(self):
        orders = [dict(BUY, filled_qty="1"), dict(BUY, symbol="AMD")]
        check_funding(
            BUY, ACCOUNT, [POSITION], orders, limits=PortfolioLimits(800, 600)
        )
        for limits in [PortfolioLimits(799.99), PortfolioLimits(max_symbol_usd=599.99)]:
            with self.assertRaises(RiskLimit):
                check_funding(BUY, ACCOUNT, [POSITION], orders, limits=limits)
        with self.assertRaises(RiskLimit):
            check_funding(
                ROW, ACCOUNT, [POSITION], [], ask=101, limits=PortfolioLimits(500)
            )
        with self.assertRaises(ValueError):
            check_funding(
                BUY,
                ACCOUNT,
                [dict(POSITION, market_value=None)],
                [],
                limits=PortfolioLimits(500),
            )

    def test_adjusted_loss_and_exits(self):
        limits = PortfolioLimits(max_daily_loss_usd=50)
        for account in (
            ACCOUNT,
            dict(ACCOUNT, equity="1050", intraday_adjustments="100"),
        ):
            with self.assertRaises(RiskLimit):
                check_funding(BUY, account, [], [], limits=limits)
        check_funding(
            BUY, dict(ACCOUNT, intraday_adjustments="-50"), [], [], limits=limits
        )
        check_funding(
            dict(BUY, side="sell"),
            ACCOUNT,
            [POSITION],
            [],
            limits=PortfolioLimits(1, 1, 1),
        )
        with self.assertRaises(ValueError):
            check_funding(BUY, dict(ACCOUNT, last_equity=None), [], [], limits=limits)

    def test_inconsistent_reservations(self):
        for row in (
            dict(BUY, filled_qty="3"),
            dict(BUY, qty=None),
            dict(BUY, limit_price="-1"),
            ROW,
        ):
            with self.assertRaises(ValueError):
                check_funding(BUY, ACCOUNT, [], [row])


def order(n, side):
    return LimitOrder(
        TraderId("TEST-001"),
        StrategyId(f"ALGO-00{n}"),
        iid("MU"),
        ClientOrderId(f"order-{n}"),
        side,
        qty(2),
        price("100.00"),
        TimeInForce.DAY,
        False,
        False,
        False,
        UUID4(),
        1,
    )


class SharedAccount(IsolatedAsyncioTestCase):
    def setUp(self):
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        c = self.c = execution()
        del c.preflight
        c.orders.local.clear()
        c.api.mode = "paper"
        c.api.health = Health(True, 60, data=True, orders=True)
        c.journal = Journal("paper", "a", Path(root.name))
        c.limits = PortfolioLimits()
        c.cache = Mock()
        c.cache.instrument.return_value.price_increment = price("0.01")
        c.cache.positions_open.return_value = []
        c.generate_order_denied = Mock()
        self.orders = []
        self.positions = []
        self.account = ACCOUNT
        self.posts = []

        async def request(path, method="GET", body=None, **params):
            await asyncio.sleep(0)
            if method == "POST":
                self.posts.append(body)
                row = dict(
                    body,
                    id="broker-" + body["client_order_id"],
                    status="new",
                    filled_qty="0",
                    updated_at=TIME,
                )
                self.orders.append(row)
                return row
            return {
                "/account": self.account,
                "/orders": list(self.orders),
                "/positions": self.positions,
            }[path]

        c.api.request.side_effect = request

    def seed_positions(self):
        self.positions = [POSITION]
        self.c.cache.positions_open.return_value = [
            SimpleNamespace(instrument_id=iid("MU"), signed_qty=n) for n in (1, 2)
        ]

    async def submit(self, n, side=OrderSide.BUY):
        await self.c._submit_order(SimpleNamespace(order=order(n, side)))

    async def test_shared_shares(self):
        self.seed_positions()
        for n, shares in ((0, 1), (1, 2)):
            owner = OrderOwner.from_order(order(n, OrderSide.BUY))
            key = f"seed-{n}"
            self.c.journal.reserve(
                dict(BUY, client_order_id=key, qty=str(shares)), owner
            )
            self.c.journal.apply_fills(
                key,
                [
                    AllocationFill(
                        key, key, "MU", "buy", Decimal(shares), Decimal(100), 1
                    )
                ],
            )
            self.c.journal.finish(key, "filled")
        await asyncio.gather(*(self.submit(n, OrderSide.SELL) for n in range(3)))
        self.assertEqual(len(self.posts), 1)
        self.assertEqual(self.posts[0]["client_order_id"], "order-1")
        self.assertEqual(self.c.generate_order_denied.call_count, 2)
        self.assertEqual(len(self.c.journal.pending()), 1)

    async def test_shared_cash(self):
        self.account = dict(ACCOUNT, cash="400")
        await asyncio.gather(*(self.submit(n) for n in range(3)))
        self.assertEqual(len(self.posts), 2)
        self.c.generate_order_denied.assert_called_once()
        self.assertEqual(len(self.c.journal.pending()), 2)

    async def test_stale_broker_snapshot(self):
        await self.submit(1)
        self.orders.clear()
        await self.submit(2)
        self.assertEqual(len(self.posts), 1)
        self.assertIn("reconciled", self.c.generate_order_denied.call_args.args[1])

    async def test_replacement_reserves_once(self):
        await self.submit(1)
        self.c.limits = PortfolioLimits(200)
        await self.c.preflight(BUY, exclude=self.orders[0]["id"])
        with self.assertRaises(ValueError):
            await self.c.preflight(
                dict(BUY, limit_price="101"), exclude=self.orders[0]["id"]
            )
        with self.assertRaises(ValueError):
            await self.c.preflight(BUY, exclude="wrong")
        self.assertEqual(self.c.api.health.counts["risk_denials_total"], 1)

    async def test_owner_isolation(self):
        await self.submit(1)
        cmd = SimpleNamespace(
            client_order_id="order-1",
            venue_order_id="broker-order-1",
            strategy_id=StrategyId("ALGO-002"),
        )
        requests = self.c.api.request.await_count
        self.c.generate_order_modify_denied = Mock()
        await self.c._modify_order(cmd)
        self.c.generate_order_modify_denied.assert_called_once()
        self.c.generate_order_cancel_denied = Mock()
        await self.c._cancel_order(cmd)
        self.c.generate_order_cancel_denied.assert_called_once()
        self.assertEqual(self.c.api.request.await_count, requests)
        self.c.orders.local["order-2"] = order(2, OrderSide.BUY)
        handler = self.c.commands
        handler._cancel_order = AsyncMock()
        self.c.cache.orders_open.return_value = [
            order(1, OrderSide.BUY),
            order(2, OrderSide.BUY),
            order(2, OrderSide.SELL),
        ]
        await handler._cancel_all_orders(
            SimpleNamespace(
                strategy_id=cmd.strategy_id,
                instrument_id=iid("MU"),
                order_side=OrderSide.BUY,
            )
        )
        handler._cancel_order.assert_awaited_once()
        self.assertEqual(
            str(handler._cancel_order.await_args.args[0].client_order_id), "order-2"
        )

    async def test_definitive_reject(self):
        c = self.c
        c.preflight = AsyncMock()
        c.api.request.side_effect = [
            HTTPError("", 422, "invalid", {}, None),
            HTTPError("", 404, "absent", {}, None),
        ]
        c.generate_order_rejected = Mock()
        await self.submit(1)
        c.generate_order_rejected.assert_called_once()
        self.assertFalse(c.journal.pending())
        self.assertEqual(c.api.request.await_count, 2)

    async def test_failed_cancel_keeps_reservation(self):
        await self.submit(1)
        c = self.c
        c.generate_order_cancel_rejected = Mock()
        c.api.request.side_effect = HTTPError("", 403, "forbidden", {}, None)
        await c._cancel_order(
            SimpleNamespace(client_order_id="order-1", venue_order_id="broker-order-1")
        )
        c.generate_order_cancel_rejected.assert_called_once()
        self.assertFalse(c.orders.canceling)
        self.assertTrue(c.journal.pending())

    def modify(self):
        return SimpleNamespace(
            client_order_id="order-1",
            venue_order_id="broker-order-1",
            trigger_price=None,
            quantity=None,
            price=price("101.00"),
        )

    async def test_lost_patch_fences_later_strategies(self):
        await self.submit(1)
        c = self.c
        c.api.request.side_effect = [ACCOUNT, [], self.orders, TimeoutError()]
        with self.assertRaises(TimeoutError):
            await c._modify_order(self.modify())
        self.assertTrue(c.api.health.pending)
        self.assertEqual(c.orders.inherited, c.journal.pending())
        await self.submit(2)
        c.generate_order_denied.assert_called_once()
        self.assertEqual(len(self.posts), 1)

    async def test_patch_refusal_retains_old_limit(self):
        await self.submit(1)
        c = self.c
        c.generate_order_modify_rejected = Mock()
        c.api.request.side_effect = [
            ACCOUNT,
            [],
            self.orders,
            HTTPError("", 422, "rejected", {}, None),
        ]
        await c._modify_order(self.modify())
        c.generate_order_modify_rejected.assert_called_once()
        self.assertFalse(c.api.health.pending)
        self.assertEqual(c.journal.pending()["order-1"]["limit_price"], "100.00")

    async def test_unrelated_patch_response(self):
        await self.submit(1)
        c = self.c
        c.api.request.side_effect = [ACCOUNT, [], self.orders, {"replaces": "other"}]
        with self.assertRaises(RuntimeError):
            await c._modify_order(self.modify())
        self.assertTrue(c.api.health.pending)
        self.assertFalse(c.journal.bindings())

    async def test_cancel_after_broker_expiration(self):
        await self.submit(1)
        c = self.c
        c._handle_report = Mock()
        c.api.request.side_effect = [
            HTTPError("", 404, "absent", {}, None),
            dict(self.orders[0], status="expired", submitted_at=TIME),
        ]
        await c._cancel_order(self.modify())
        c._handle_report.assert_called_once()
        self.assertFalse(c.journal.pending())

    async def test_unconfirmed_cancel_recovers(self):
        await self.submit(1)
        c = self.c
        c.orders.canceling.add("order-1")
        c.generate_order_cancel_rejected = Mock()
        c._handle_report = Mock()
        c.api.request.side_effect = [dict(self.orders[0], submitted_at=TIME)] * 5
        with patch("alpaca_adapter.commands.asyncio.sleep", new_callable=AsyncMock):
            await c.confirm_cancel("order-1", "/orders/broker-order-1")
        c.generate_order_cancel_rejected.assert_called_once()
        self.assertTrue(c.journal.pending())
        self.assertFalse(c.orders.canceling)

    async def test_account_or_positions_diverge(self):
        self.account = dict(ACCOUNT, id="wrong")
        await self.submit(1)
        self.account = ACCOUNT
        self.positions = [POSITION]
        await self.submit(2)
        self.positions = []
        self.orders = [BUY]
        await self.submit(3)
        self.assertEqual(self.c.generate_order_denied.call_count, 3)
        self.assertFalse(self.posts)
        self.assertFalse(self.c.journal.pending())

    async def test_order_query_missing_and_found(self):
        await self.submit(1)
        c = self.c
        c._handle_report = Mock()
        c.api.request.side_effect = [
            HTTPError("", 404, "absent", {}, None),
            dict(self.orders[0], submitted_at=TIME),
        ]
        command = self.modify()
        await c._query_order(command)
        c._handle_report.assert_not_called()
        command.venue_order_id = None
        await c._query_order(command)
        c._handle_report.assert_called_once()

    async def test_quote_age_and_price(self):
        c = self.c
        c.api.feed = "iex"
        c.clock.timestamp_ns.return_value = stamp(TIME)
        for quote in ({"t": "2025-12-01T00:00:00Z", "ap": 1}, {"t": TIME, "ap": 0}):
            c.api.request.side_effect = [ACCOUNT, [], [], {"quote": quote}]
            with self.assertRaises(ValueError):
                await c.preflight(ROW)
        c.api.request.side_effect = [ACCOUNT, [], [], {"quote": {"t": TIME, "ap": 100}}]
        await c.preflight(ROW)

    async def increase_order(self, side):
        await self.submit(1, side)
        old = self.orders[0]
        original = self.c.api.request.side_effect

        async def request(path, method="GET", body=None, **params):
            if method == "PATCH":
                return {**old, **body, "id": "replacement", "replaces": old["id"]}
            if path == "/orders/" + old["id"]:
                return dict(old, status="replaced", replaced_by="replacement")
            return await original(path, method, body, **params)

        self.c.api.request.side_effect = request
        self.c.generate_order_updated = Mock()
        cmd = self.modify()
        cmd.price = None
        cmd.quantity = qty(4)
        await self.c._modify_order(cmd)
        self.c.generate_order_updated.assert_called_once()
        self.assertEqual(self.c.journal.venues(), {"order-1": "replacement"})
        return dict(
            old,
            id="replacement",
            client_order_id=self.c.orders.broker_id("order-1"),
            qty="4",
        )

    async def test_stale_buy_cannot_bypass_gross_limit(self):
        self.c.limits = PortfolioLimits(max_gross_usd=400)
        latest = await self.increase_order(OrderSide.BUY)
        for snapshot in (self.orders[0], dict(latest, qty="2"), latest):
            self.orders[:] = [snapshot]
            await self.submit(2)
            self.assertEqual(len(self.posts), 1)
        self.assertEqual(self.c.generate_order_denied.call_count, 3)
        self.assertEqual(self.c.api.health.counts["risk_denials_total"], 1)

    async def test_stale_sell_cannot_spend_other_strategy_inventory(self):
        self.positions = [dict(POSITION, qty="6", market_value="600")]
        self.c.cache.positions_open.return_value = [
            SimpleNamespace(instrument_id=iid("MU"), signed_qty=n) for n in (4, 2)
        ]
        for n, shares in ((1, 4), (2, 2)):
            cid = f"seed-{n}"
            self.c.journal.reserve(
                dict(BUY, client_order_id=cid, qty=str(shares)),
                OrderOwner.from_order(order(n, OrderSide.BUY)),
            )
            self.c.journal.apply_fills(
                cid,
                [
                    AllocationFill(
                        cid, cid, "MU", "buy", Decimal(shares), Decimal(100), 1
                    )
                ],
            )
            self.c.journal.finish(cid, "filled")
        latest = await self.increase_order(OrderSide.SELL)
        init = order(1, OrderSide.SELL).init_event
        second = LimitOrder.create(
            init.from_dict(dict(init.to_dict(), client_order_id="another"))
        )
        for snapshot in (self.orders[0], latest):
            self.orders[:] = [snapshot]
            await self.c._submit_order(SimpleNamespace(order=second))
            self.assertEqual(len(self.posts), 1)
        await self.submit(2, OrderSide.SELL)
        self.assertEqual(len(self.posts), 2)

    async def test_manual_inventory_and_orders_are_read_only(self):
        self.orders = [dict(BUY, client_order_id="outside", id="other", symbol="AMD")]
        self.positions = [dict(POSITION, symbol="AMD")]
        self.c.limits = PortfolioLimits(max_gross_usd=699)
        await self.submit(1)
        self.assertFalse(self.posts)
        self.assertEqual(self.c.api.health.counts["risk_denials_total"], 1)
        self.c.limits = PortfolioLimits(max_gross_usd=700)
        await self.submit(1)
        self.assertEqual(len(self.posts), 1)
        self.assertFalse(any((await self.c.audit_exposure()).values()))

    async def test_audit_checks_missing_duplicate_and_changed_orders(self):
        await self.submit(1)
        row = self.orders[0]
        for snapshot in (
            [],
            [row, row],
            [dict(row, qty="3")],
            [dict(row, filled_qty="1")],
        ):
            self.orders[:] = snapshot
            self.assertTrue((await self.c.audit_exposure())["order_mismatches_total"])
        self.orders[:] = [row]
        self.assertFalse((await self.c.audit_exposure())["order_mismatches_total"])

    async def test_manual_symbol_blocked_before_first_audit(self):
        self.positions = [POSITION]
        await self.submit(1)
        self.assertFalse(self.posts)
        self.positions = []
        self.orders = [dict(BUY, client_order_id="outside")]
        await self.submit(2)
        self.assertFalse(self.posts)

    async def test_cache_only_order_cannot_be_managed(self):
        c = self.c
        cached = order(1, OrderSide.BUY)
        c.cache.order.return_value = cached
        c.cache.orders_open.return_value = [cached]
        cmd = self.modify()
        cmd.strategy_id = cached.strategy_id
        cmd.instrument_id = cached.instrument_id
        cmd.order_side = OrderSide.BUY
        c.generate_order_modify_denied = Mock()
        await c._modify_order(cmd)
        self.assertIn("unmanaged", c.generate_order_modify_denied.call_args.args[1])
        c.generate_order_cancel_denied = Mock()
        await c._cancel_order(cmd)
        self.assertIn("unmanaged", c.generate_order_cancel_denied.call_args.args[1])
        await c._cancel_all_orders(cmd)
        c.api.request.assert_not_awaited()

    async def test_manual_events_never_enter_native_reports(self):
        c = self.c
        c._handle_report = Mock()
        manual = dict(ROW, client_order_id="outside")
        await c.consume(
            {"stream": "trade_updates", "data": {"event": "new", "order": manual}}
        )
        command = SimpleNamespace(
            venue_order_id=None,
            client_order_id="outside",
            instrument_id=None,
            start=None,
            end=None,
        )
        c.api.request.side_effect = [
            manual,
            [dict(manual, order_id=manual["id"])],
            [POSITION],
        ]
        await c._query_order(command)
        self.assertFalse(await c._generate_fill_reports(command))
        self.assertFalse(await c._generate_position_status_reports(command))
        c._handle_report.assert_not_called()
        self.assertFalse(c.journal.pending())

    async def test_rejected_post_never_claims_same_client_id(self):
        c = self.c
        c.preflight = AsyncMock()
        c.generate_order_rejected = Mock()
        c.api.request.side_effect = [
            HTTPError("", 422, "duplicate", {}, None),
            dict(BUY, id="manual"),
        ]
        await self.submit(1)
        c.generate_order_rejected.assert_called_once()
        c.generate_order_accepted.assert_not_called()
        self.assertFalse(c.journal.venues())
        self.assertFalse(c.journal.pending())

    async def test_emergency_cancel_requires_confirmed_venue(self):
        from alpaca_adapter.operations import emergency_cancel

        await self.submit(1)
        c = self.c
        broker = self.orders[0]
        manual = dict(broker, id="manual", client_order_id="other")
        collision = dict(broker, id="reused")
        c.api.request.reset_mock()
        with patch("alpaca_adapter.operations.Journal", return_value=c.journal):
            c.api.request.side_effect = [ACCOUNT, [manual, collision], collision]
            with self.assertRaisesRegex(RuntimeError, "identity mismatch"):
                await emergency_cancel(c.api)
            self.assertFalse(
                any("DELETE" in call.args for call in c.api.request.await_args_list)
            )
            c.api.request.side_effect = [
                ACCOUNT,
                [manual, broker],
                None,
                dict(broker, status="canceled"),
            ]
            await emergency_cancel(c.api)
            deletes = [
                call.args
                for call in c.api.request.await_args_list
                if "DELETE" in call.args
            ]
            self.assertEqual(deletes, [("/orders/broker-order-1", "DELETE")])
            self.assertTrue(c.journal.stop.exists())

    async def test_mixed_position_exposes_only_ledger_shares(self):
        c = self.c
        self.positions = [dict(POSITION, side="long", avg_entry_price="86.50")]
        owner = OrderOwner.from_order(order(1, OrderSide.BUY))
        c.journal.reserve(BUY, owner)
        c.journal.apply_fills(
            "order-1",
            [
                AllocationFill(
                    "trade", "venue-1", "MU", "buy", Decimal(2), Decimal(100), 1
                )
            ],
        )
        c.journal.finish("order-1", "filled")
        reports = await c._generate_position_status_reports(
            SimpleNamespace(instrument_id=None)
        )
        self.assertEqual(len(reports), 1)
        self.assertEqual(str(reports[0].quantity), "2")
        self.assertIsNone(reports[0].avg_px_open)
        await self.submit(2)
        self.assertFalse(self.posts)
