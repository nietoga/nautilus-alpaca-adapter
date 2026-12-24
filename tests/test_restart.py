"""Negative controls for restoring orders in a shared brokerage account."""

from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import Mock

from alpaca_adapter.journal import Journal
from alpaca_adapter.order_payload import payload
from alpaca_adapter.ownership import AllocationFill, OrderOwner
from alpaca_adapter.recovery import rebuild
from tests.fixtures import ROW, execution, market


class Registration(IsolatedAsyncioTestCase):
    def setUp(self):
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        c = self.client = execution()
        c.journal = Journal("paper", "account", Path(root.name))
        c.orders.local.clear()
        c.api.health.pending = True
        c._handle_report = Mock()
        c.cache = Mock()
        c.cache.order.return_value = None
        order = market()
        c.trader_id = order.trader_id
        c.client_id = "ALPACA"
        self.strategy = Mock(strategy_id=order.strategy_id, trader_id=order.trader_id)
        c.strategies = (self.strategy,)
        self.owner = OrderOwner.from_order(order)
        self.body = payload(order)
        c.api.request.return_value = ROW

    def reserve(self, owner):
        self.assertTrue(self.client.journal.reserve(self.body, owner))
        self.client.orders.inherited = self.client.journal.pending()

    def assert_blocked(self):
        self.assertTrue(self.client.api.health.pending)
        self.assertFalse(self.client.orders.local)
        self.assertTrue(self.client.orders.inherited)
        self.strategy.submit_order.assert_not_called()
        self.assertTrue(
            all(len(call.args) == 1 for call in self.client.api.request.await_args_list)
        )

    async def test_no_legacy_adoption(self):
        self.reserve(replace(self.owner, initial=None))
        await self.client.resume_pending()
        self.assert_blocked()

    async def test_foreign_trader_and_missing_strategy(self):
        self.reserve(self.owner)
        self.client.trader_id = "OTHER-123"
        await self.client.resume_pending()
        self.client.trader_id = self.owner.trader_id
        self.strategy.strategy_id = "OTHER-001"
        await self.client.resume_pending()
        self.assert_blocked()

    async def test_duplicate_registration(self):
        self.reserve(self.owner)
        self.client.strategies = (self.strategy, self.strategy)
        await self.client.resume_pending()
        self.assert_blocked()

    async def test_other_owner_in_snapshot(self):
        self.reserve(
            replace(
                self.owner, initial=dict(self.owner.initial, strategy_id="OTHER-001")
            )
        )
        with self.assertRaisesRegex(ValueError, "owner mismatch"):
            await self.client.resume_pending()
        self.assert_blocked()

    async def test_recovery_command_cannot_post_even_without_reservation(self):
        c = self.client
        c.api.health.pending = False
        c.generate_order_denied = Mock()
        order = rebuild(self.owner, self.body)
        await c._submit_order(SimpleNamespace(order=order))
        c.generate_order_denied.assert_called_once()
        c.orders.local["order-1"] = order
        await c._submit_order(SimpleNamespace(order=order))
        c.api.request.assert_not_awaited()
        self.assertFalse(c.journal.pending())

    async def test_unrecognized_replacement_stays_blocked(self):
        self.reserve(self.owner)
        self.client.api.request.side_effect = [
            dict(ROW, status="replaced", replaced_by="venue-2"),
            dict(ROW, id="venue-2", replaces="venue-1", client_order_id="foreign"),
        ]
        await self.client.resume_pending()
        self.assertEqual(self.client.journal.bindings(), {})
        self.assert_blocked()

    async def test_mismatched_replacement_price(self):
        self.body.update(type="limit", limit_price="10")
        self.reserve(self.owner)
        self.client.journal.record(
            "order-1",
            {
                "venue": "venue-1",
                "replace": {"client_order_id": "alias", "limit_price": "11"},
            },
        )
        self.client.api.request.side_effect = [
            dict(
                ROW,
                type="limit",
                limit_price="10",
                status="replaced",
                replaced_by="venue-2",
            ),
            dict(
                ROW,
                type="limit",
                limit_price="12",
                id="venue-2",
                replaces="venue-1",
                client_order_id="alias",
            ),
        ]
        with self.assertRaisesRegex(RuntimeError, "limit_price"):
            await self.client.resume_pending()
        self.assertFalse(self.client.journal.bindings())
        self.assert_blocked()

    async def test_stale_broker_quantity_after_durable_fill(self):
        self.reserve(self.owner)
        self.client.journal.apply_fills(
            "order-1",
            [
                AllocationFill(
                    "trade", "venue-1", "MU", "buy", Decimal(1), Decimal(90), 1
                )
            ],
        )
        with self.assertRaisesRegex(RuntimeError, "fill quantity"):
            await self.client.resume_pending()
        self.assert_blocked()
