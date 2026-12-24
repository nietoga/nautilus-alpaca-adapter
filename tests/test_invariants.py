"""Order safety invariants across generated inputs and journal interleavings."""

import asyncio
import sqlite3
import threading
from decimal import Decimal
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import Mock

from hypothesis import given, settings
from hypothesis import strategies as st

from alpaca_adapter.guards import check_funding
from alpaca_adapter.precision import tick_price, validate_prices
from tests.fixtures import ROW, TIME, execution, market


class Properties(TestCase):
    @given(
        st.integers(1, 1000000), st.sampled_from(["0.0001", "0.01", "0.05", "0.125"])
    )
    def test_price_grid(self, units, tick):
        raw = Decimal(units) * Decimal(tick) + Decimal(tick) / 3
        rounded = str(tick_price(raw, tick))
        self.assertEqual(Decimal(rounded), units * Decimal(tick))
        validate_prices({"limit_price": rounded}, tick)
        with self.assertRaises(ValueError):
            validate_prices({"stop_price": str(raw)}, tick)

    @given(st.integers(0, 500), st.integers(0, 500), st.integers(1, 500))
    def test_sell_reservations(self, held, reserved, requested):
        body = dict(ROW, side="sell", qty=str(requested))
        account = {"status": "ACTIVE", "currency": "USD"}
        positions = [{"symbol": "MU", "qty": str(held)}]
        orders = [dict(body, qty=str(reserved + 2), filled_qty="2")]
        if requested + reserved <= held:
            check_funding(body, account, positions, orders)
        else:
            with self.assertRaises(ValueError):
                check_funding(body, account, positions, orders)

    @settings(max_examples=20, deadline=None)
    @given(st.lists(st.sampled_from([1, 2]), max_size=10))
    def test_duplicate_fills(self, replays):
        async def scenario():
            client = execution()
            for n in [1, *replays, 2]:
                row = dict(
                    ROW,
                    filled_qty=str(n),
                    status="partially_filled" if n == 1 else "filled",
                )
                await client.update(
                    row,
                    {
                        "event": "partial_fill" if n == 1 else "fill",
                        "execution_id": str(n),
                        "qty": "1",
                        "price": "10",
                        "timestamp": TIME,
                    },
                )
            self.assertEqual(client.generate_order_filled.call_count, 2)
            self.assertEqual(client.orders.executed["order-1"], 2)
            client.journal.finish.assert_called_once_with("order-1", "filled")

        asyncio.run(scenario())


class Persistence(IsolatedAsyncioTestCase):
    async def test_contradictory_trade_updates_block_execution(self):
        for overrides in (
            {"side": "sell"},
            {"filled_qty": "3"},
            {"status": "filled"},
            {"duplicate": True},
        ):
            c = execution()
            if overrides.pop("duplicate", False):
                c.orders.trades.add("known")
            row = {**ROW, "status": "partially_filled", "filled_qty": "1", **overrides}
            with self.assertRaises(ConnectionError):
                await c.update(
                    row,
                    {
                        "event": "partial_fill",
                        "execution_id": "known",
                        "qty": row["filled_qty"],
                        "price": "10",
                        "timestamp": TIME,
                    },
                )
            self.assertFalse(c.ready)
            c.generate_order_filled.assert_not_called()

    async def test_stop_during_reservation(self):
        c = execution()
        c.orders.local.clear()
        c.generate_order_denied = Mock()

        def reserve(body, owner):
            c.journal.stop.exists.return_value = True
            return True

        c.journal.reserve.side_effect = reserve
        await c._submit_order(SimpleNamespace(order=market()))
        c.api.request.assert_not_awaited()
        c.generate_order_denied.assert_called_once()
        c.journal.finish.assert_called_once_with("order-1", "denied")

    async def test_cancellation_drains_writer(self):
        c = execution()
        started = asyncio.Event()
        release = threading.Event()
        loop = asyncio.get_running_loop()

        def transaction():
            loop.call_soon_threadsafe(started.set)
            if not release.wait(3):
                raise RuntimeError("Event loop blocked")

        writer = asyncio.create_task(c.persist(transaction))
        try:
            await asyncio.wait_for(started.wait(), 1)
            writer.cancel()
            await asyncio.sleep(0)
            self.assertTrue(c.orders.storage_lock.locked())
        finally:
            release.set()
        with self.assertRaises(asyncio.CancelledError):
            await writer
        self.assertFalse(c.orders.storage_lock.locked())

    async def test_disk_failure_blocks_execution(self):
        c = execution()
        with self.assertRaises(sqlite3.OperationalError):
            await c.persist(Mock(side_effect=sqlite3.OperationalError("disk full")))
        self.assertFalse(c.ready)
        self.assertTrue(c.api.health.pending)
