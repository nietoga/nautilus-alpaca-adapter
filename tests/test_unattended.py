"""Faults that would leave an unattended node stuck."""

from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.error import HTTPError

import websockets

from alpaca_adapter.data import AlpacaData
from alpaca_adapter.health import Health
from alpaca_adapter.journal import Journal
from alpaca_adapter.operations import emergency_cancel
from alpaca_adapter.order_payload import payload
from alpaca_adapter.ownership import OrderOwner
from alpaca_adapter.primitives import iid
from alpaca_adapter.reconciliation import LOST_AFTER_NS
from alpaca_adapter.reports import order_report
from alpaca_adapter.transport import Streaming
from tests.fixtures import ROW, execution, market


def absent():
    return HTTPError("", 404, "absent", {}, None)


class Unattended(IsolatedAsyncioTestCase):
    def reserved(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        c = execution()
        c.journal = Journal("paper", "a", Path(tmp.name))
        order = market()
        c.journal.reserve(payload(order), OrderOwner.from_order(order))
        c.orders.inherited = c.journal.pending()
        c.api.request.side_effect = absent()
        self.created = asdict(c.journal.owner("order-1"))["initial"]["ts_init"]
        return c

    async def test_order_that_never_arrived_is_released_after_a_wait(self):
        c = self.reserved()
        c.clock.timestamp_ns.return_value = int(self.created) + LOST_AFTER_NS
        await c.resume_pending()
        self.assertTrue(c.journal.pending())
        c.clock.timestamp_ns.return_value += 1
        await c.resume_pending()
        self.assertFalse(c.journal.pending())
        self.assertFalse(c.orders.inherited)
        c.generate_order_rejected.assert_called_once()

    async def test_order_alpaca_once_confirmed_is_never_released(self):
        c = self.reserved()
        c.clock.timestamp_ns.return_value = int(self.created) + 10 * LOST_AFTER_NS
        c.orders.venue_ids["order-1"] = "venue-1"
        await c.resume_pending()
        self.assertTrue(c.journal.pending())

    async def test_audit_looks_up_unconfirmed_orders(self):
        c = execution()
        c.orders.inherited = {"order-1": {}}
        c.resume_pending = AsyncMock()
        c.audit_exposure = AsyncMock(side_effect=RuntimeError("stop"))
        with (
            patch("alpaca_adapter.execution.asyncio.sleep", new_callable=AsyncMock),
            self.assertRaises(RuntimeError),
        ):
            await c.watch_exposure()
        c.resume_pending.assert_awaited_once()

    async def test_inconsistent_state_forces_a_reconnect(self):
        c = execution()
        c.ws = MagicMock(close=AsyncMock())
        tasks = []
        c.create_task = lambda coro, name: tasks.append(coro)
        c._mark_unsynchronized()
        self.assertFalse(c.ready)
        await tasks[0]
        c.ws.close.assert_awaited_once()

    async def test_failed_cancel_check_can_be_repeated(self):
        c = execution()
        c.orders.canceling.add("order-1")
        c.api.request.side_effect = TimeoutError()
        with patch("alpaca_adapter.commands.asyncio.sleep", new_callable=AsyncMock):
            await c.confirm_cancel("order-1", "/orders/venue-1")
        self.assertFalse(c.orders.canceling)
        c.generate_order_cancel_rejected.assert_called_once()

    async def test_subscription_survives_a_closed_stream(self):
        d = AlpacaData.__new__(AlpacaData)
        d.channels = {"quotes": set()}
        d.api = SimpleNamespace(health=Health(True, 60))
        closed = websockets.ConnectionClosedError(None, None)
        d.ws = MagicMock(send=AsyncMock(side_effect=closed))
        await d.change("quotes", iid("MU"), True)
        self.assertEqual(d.channels, {"quotes": {"MU"}})

    async def test_failed_restore_is_logged(self):
        s = Streaming()
        s.is_data, s.ws = False, MagicMock(close=AsyncMock())
        fresh = MagicMock(close=AsyncMock())
        s.api = SimpleNamespace(
            health=Health(True, 60), stream=AsyncMock(return_value=fresh)
        )
        s.restore = AsyncMock(side_effect=RuntimeError("Account unavailable"))
        with (
            patch("alpaca_adapter.transport.asyncio.sleep", new_callable=AsyncMock),
            self.assertLogs("alpaca_adapter.transport", "ERROR") as logs,
            self.assertRaises(RuntimeError),
        ):
            await s.read_loop()
        self.assertIn("could not be restored", logs.output[0])
        fresh.close.assert_awaited_once()

    def test_rare_statuses(self):
        for status in ("stopped", "suspended", "calculated"):
            order_report(dict(ROW, status=status), execution().account_id, 1)

    async def test_emergency_cancel_waits_for_confirmation(self):
        with TemporaryDirectory() as root:
            journal = Journal("paper", "a", Path(root))
            body = payload(market())
            journal.reserve(body, OrderOwner.from_order(market()))
            journal.pin("order-1", "venue-1")
            row = {**ROW, **body}
            api = SimpleNamespace(
                mode="paper",
                request=AsyncMock(
                    side_effect=[
                        {"id": "a"},
                        [row],
                        None,
                        dict(row, status="pending_cancel"),
                        dict(row, status="canceled"),
                    ]
                ),
            )
            with (
                patch("alpaca_adapter.operations.Journal", return_value=journal),
                patch("alpaca_adapter.operations.asyncio.sleep", AsyncMock()),
            ):
                result = await emergency_cancel(api)
        self.assertEqual(result, {"checked": 1})
