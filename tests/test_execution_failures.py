"""Exercise order boundaries with the actual journal and injected broker faults."""

import asyncio
from http.client import IncompleteRead
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace as NS
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, patch
from urllib.error import HTTPError

from nautilus_trader.model import OrderSide, OrderType, TimeInForce

from alpaca_adapter.commands import OrderCommands
from alpaca_adapter.journal import Journal
from alpaca_adapter.order_payload import payload
from alpaca_adapter.ports import SubmissionPaused
from alpaca_adapter.primitives import iid, price, qty
from tests.fixtures import ROW, TIME, execution


def limit(cid="entry", sell=False):
    return NS(
        instrument_id=iid("MU"),
        order_type=OrderType.LIMIT,
        time_in_force=TimeInForce.DAY,
        quantity=qty(2),
        side=OrderSide.SELL if sell else OrderSide.BUY,
        price=price(110 if sell else 100),
        is_quote_quantity=False,
        is_reduce_only=False,
        client_order_id=cid,
        trader_id="T-01",
        strategy_id="S-01",
        tags=[],
        order_list_id=None,
        parent_order_id="entry" if sell else None,
    )


class ExecutionFailures(IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        c = self.c = execution()
        c.orders.local.clear()
        c.journal = Journal("paper", "A", Path(tmp.name))
        self.entry = limit()
        self.exit = limit("exit", True)
        self.cmd = NS(order_list=NS(client_order_ids=lambda: ["entry", "exit"]))
        c.cache.order.side_effect = {"entry": self.entry, "exit": self.exit}.get
        c.cache.instrument.return_value.price_increment = price("0.01")
        self.leg = dict(
            payload(self.exit),
            id="leg",
            client_order_id="broker-exit",
            status="held",
            filled_qty="0",
            updated_at=TIME,
        )
        self.response = dict(
            payload(self.entry),
            id="parent",
            order_class="oto",
            status="new",
            filled_qty="0",
            updated_at=TIME,
            legs=[self.leg],
        )
        c.api.request.return_value = self.response

    async def test_linked_identity_and_reservations(self):
        c = self.c
        service = OrderCommands(c.commands.deps)
        await service._submit_order_list(self.cmd)
        self.assertEqual(c.api.request.await_args.args[2]["order_class"], "oto")
        self.assertEqual(c.journal.venues(), {"exit": "leg", "entry": "parent"})
        self.assertEqual(c.journal.bindings(), {"exit": "broker-exit"})
        self.assertEqual(c.generate_order_accepted.call_count, 2)
        await service._submit_order_list(self.cmd)
        c.api.request.assert_awaited_once()
        self.assertEqual(c.generate_order_denied.call_count, 2)

    async def test_incomplete_linked_ack_blocks_trading(self):
        self.response["legs"] = []
        with self.assertRaisesRegex(RuntimeError, "leg count"):
            await self.c._submit_order_list(self.cmd)
        self.assertTrue(self.c.api.health.pending)
        self.assertEqual(set(self.c.orders.inherited), {"entry", "exit"})

    async def test_linked_mismatched_leg(self):
        self.leg["type"] = "stop"
        with self.assertRaisesRegex(RuntimeError, "broker leg"):
            await self.c._submit_order_list(self.cmd)
        self.assertTrue(self.c.api.health.pending)
        self.assertFalse(self.c.journal.bindings())

    async def test_restart_refuses_changed_linked_identity(self):
        c = self.c
        await c._submit_order_list(self.cmd)
        c.orders.local.clear()
        c.orders.inherited = c.journal.pending()
        self.leg["client_order_id"] = "manual"
        with self.assertRaisesRegex(RuntimeError, "Changed linked"):
            await c.resume_pending()
        self.assertEqual(c.journal.bindings(), {"exit": "broker-exit"})
        self.assertFalse(c.orders.local)

    async def test_missing_linked_parent_cannot_adopt_similar_exit(self):
        c = self.c
        c.api.request.side_effect = TimeoutError()
        with self.assertRaises(TimeoutError):
            await c._submit_order_list(self.cmd)
        c.orders.local.clear()
        c.api.request.reset_mock()
        c.api.request.side_effect = HTTPError("", 404, "unknown", {}, None)
        await c.resume_pending()
        c.api.request.assert_awaited_once_with(
            "/orders:by_client_order_id", client_order_id="entry"
        )
        self.assertEqual(set(c.orders.inherited), {"entry", "exit"})
        self.assertFalse(c.journal.bindings())

    async def test_terminal_parent_is_retained_for_exit_validation(self):
        c = self.c
        await c._submit_order_list(self.cmd)
        await c.finish("entry", "filled")
        c.orders.inherited = c.journal.pending()
        self.assertEqual(list(c.orders.inherited), ["exit"])
        self.assertEqual(len(c.journal.linked_groups()[0]), 2)
        self.leg["limit_price"] = "99"
        with self.assertRaisesRegex(RuntimeError, "limit_price"):
            await c.recover("exit")
        await c.finish("exit", "canceled")
        self.assertFalse(c.journal.linked_groups())

    async def test_linked_dispatch_interrupted(self):
        self.c.api.request.side_effect = SubmissionPaused()
        await self.c._submit_order_list(self.cmd)
        self.assertEqual(self.c.generate_order_rejected.call_count, 2)
        self.assertFalse(self.c.journal.pending())

    async def test_linked_paused_before_dispatch(self):
        self.c.api.health.halted.add("MU")
        await self.c._submit_order_list(self.cmd)
        self.assertEqual(self.c.generate_order_denied.call_count, 2)
        self.c.api.request.assert_not_awaited()
        self.assertFalse(self.c.journal.pending())

    async def test_unverifiable_broker_state_denies_linked_orders(self):
        for error in (IncompleteRead(b""), KeyError("cash")):
            self.c.generate_order_denied.reset_mock()
            self.c.preflight.side_effect = error
            await self.c._submit_order_list(self.cmd)
            self.assertEqual(self.c.generate_order_denied.call_count, 2)
        self.c.api.request.assert_not_awaited()
        self.assertFalse(self.c.journal.pending())

    async def test_linked_owner_validation(self):
        self.exit.strategy_id = "S-02"
        await self.c._submit_order_list(self.cmd)
        self.exit.strategy_id = "S-01"
        self.c.ready = False
        await self.c._submit_order_list(self.cmd)
        self.assertEqual(self.c.generate_order_denied.call_count, 4)
        self.c.api.request.assert_not_awaited()

    async def test_standalone_guardrails(self):
        for field, value in (
            ("quantity", qty("0.5")),
            ("parent_order_id", "other"),
            ("is_reduce_only", True),
            ("time_in_force", TimeInForce.IOC),
            ("client_order_id", "x" * 49),
            ("order_type", OrderType.MARKET_TO_LIMIT),
        ):
            order = limit()
            setattr(order, field, value)
            await self.c._submit_order(NS(order=order))
        self.c.cache.instrument.return_value = None
        await self.c._submit_order(NS(order=limit()))
        self.assertEqual(self.c.generate_order_denied.call_count, 7)
        self.c.api.request.assert_not_awaited()

    async def test_unavailable_modification(self):
        c = self.c
        await c._submit_order(NS(order=self.entry))
        cmd = NS(
            client_order_id="entry",
            venue_order_id="parent",
            order_class="oto",
            price=None,
            quantity=None,
            trigger_price=None,
        )
        await c._modify_order(cmd)
        cmd.quantity = qty("1.5")
        await c._modify_order(cmd)
        cmd.quantity = qty("3")
        c.orders.canceling.add("entry")
        await c._modify_order(cmd)
        c.orders.canceling.clear()
        for error in (ValueError("risk"), IncompleteRead(b""), KeyError("cash")):
            c.preflight.side_effect = error
            await c._modify_order(cmd)
        c.orders.executed["entry"] = 1
        await c._modify_order(cmd)
        c.ready = False
        await c._modify_order(cmd)
        self.assertEqual(c.generate_order_modify_denied.call_count, 8)
        c.generate_order_modify_rejected.assert_not_called()
        c.api.request.assert_awaited_once()

    async def test_uncertain_patch_and_stop(self):
        c = self.c
        await c._submit_order(NS(order=self.entry))
        cmd = NS(
            client_order_id="entry",
            venue_order_id="parent",
            order_class="oto",
            price=price(101),
            quantity=None,
            trigger_price=None,
        )
        c.api.request.side_effect = SubmissionPaused()
        await c._modify_order(cmd)
        c.generate_order_modify_denied.assert_called_once()
        error = HTTPError("", 503, "timeout", {}, None)
        self.addCleanup(error.close)
        c.api.request.side_effect = error
        with self.assertRaises(HTTPError):
            await c._modify_order(cmd)
        self.assertTrue(c.api.health.pending)

    async def test_cancel_rejection_and_expiry(self):
        c = execution()
        c.orders.canceling.add("order-1")
        await c.update(ROW, {"event": "order_cancel_rejected"})
        c.generate_order_cancel_rejected.assert_called_once()
        self.assertFalse(c.orders.canceling)
        await c.update(dict(ROW, status="expired"))
        c.generate_order_expired.assert_called_once()
        await c.update(dict(ROW, status="rejected"))
        c.generate_order_rejected.assert_not_called()

    async def test_rejection_and_invalid_symbol(self):
        c = execution()
        await c.update(dict(ROW, status="rejected"))
        c.generate_order_rejected.assert_called_once()
        with self.assertRaises(RuntimeError):
            await c.update(dict(ROW, symbol="AMD"))
        self.assertFalse(c.ready)

    async def test_old_alias_and_replace_rejection(self):
        c = execution()
        c.recover = AsyncMock()
        c.orders.bind("order-1", "alias", "venue-2")
        for row, event in [
            (dict(ROW, status="replaced", replaced_by="venue-2"), "replaced"),
            (dict(ROW, filled_qty="1"), "partial_fill"),
            (dict(ROW, client_order_id="alias"), "order_replace_rejected"),
        ]:
            await c.consume(
                {"stream": "trade_updates", "data": {"event": event, "order": row}}
            )
        self.assertEqual(c.recover.await_count, 2)
        c.generate_order_filled.assert_not_called()

    async def test_first_inventory_deficit_disables_readiness(self):
        c = self.c
        c.audit_exposure = AsyncMock(return_value={"allocation_mismatches_total": True})
        with (
            patch(
                "alpaca_adapter.execution.asyncio.sleep",
                AsyncMock(side_effect=[None, asyncio.CancelledError()]),
            ),
            self.assertRaises(asyncio.CancelledError),
        ):
            await c.watch_exposure()
        self.assertTrue(c.api.health.exposure_mismatch)
        self.assertEqual(c.api.health.counts["allocation_mismatches_total"], 1)
