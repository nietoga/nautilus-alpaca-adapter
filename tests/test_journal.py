from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import Mock
from urllib.error import HTTPError

from alpaca_adapter.journal import Journal
from alpaca_adapter.order_payload import payload
from tests.fixtures import ROW, TIME, execution, market


class Restart(IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.body = payload(market())
        self.first = Journal("paper", "a", self.root)
        self.assertTrue(self.first.reserve(self.body))
        c = self.client = execution()
        c.orders.local.clear()
        c.generate_order_denied = Mock()
        c._handle_report = Mock()
        c.journal = Journal("paper", "a", self.root)
        c.orders.inherited = c.journal.pending()
        self.command = SimpleNamespace(order=market())

    async def test_closed_id_never_reposted(self):
        c = self.client
        c.api.request.return_value = dict(ROW, status="canceled")
        await c.resume_pending()
        self.assertFalse(self.first.pending())
        await c._submit_order(self.command)
        c.generate_order_denied.assert_called_once()
        c.api.request.assert_awaited_once_with(
            "/orders:by_client_order_id", client_order_id="order-1"
        )

    async def test_unknown_blocks_new_orders(self):
        c = self.client
        c.api.request.side_effect = HTTPError("", 404, "unknown", {}, None)
        await c.resume_pending()
        await c._submit_order(self.command)
        self.assertTrue(c.orders.inherited)
        c.generate_order_denied.assert_called_once()
        self.assertEqual(c.api.request.await_count, 1)

    async def test_missed_fill(self):
        c = self.client
        c.api.request.side_effect = [
            dict(ROW, status="filled", filled_qty="2", filled_avg_price="12.15"),
            [dict(ROW, order_id="venue-1", price="12.15", transaction_time=TIME)],
        ]
        await c.resume_pending()
        self.assertFalse(self.first.pending())
        self.assertEqual(len(c._handle_report.call_args.args[1]), 1)

    async def test_mismatch(self):
        c = self.client
        c.api.request.return_value = dict(ROW, symbol="TSLA")
        with self.assertRaises(RuntimeError):
            await c.resume_pending()
        self.assertTrue(self.first.pending())

    async def test_stop(self):
        c = self.client
        c.journal = Journal("paper", "b", self.root)
        c.orders.inherited = c.journal.pending()
        c.journal.stop.touch()
        await c._submit_order(self.command)
        c.generate_order_denied.assert_called_once()
        c.api.request.assert_not_awaited()
        self.assertFalse(c.journal.pending())

    def test_scope(self):
        self.assertFalse(self.client.journal.reserve(self.body))
        for mode, account in [("live", "a"), ("paper", "b")]:
            self.assertTrue(Journal(mode, account, self.root).reserve(self.body))

    async def test_ambiguous_post_blocks_until_terminal(self):
        c = self.client
        c.journal = Journal("paper", "b", self.root)
        c.orders.inherited = c.journal.pending()
        c.api.request.side_effect = [
            TimeoutError(),
            TimeoutError(),
            dict(ROW, status="canceled"),
        ]
        with self.assertRaises(TimeoutError):
            await c._submit_order(self.command)
        self.assertEqual(c.orders.inherited, c.journal.pending())
        self.assertIn("order-1", c.orders.inherited)
        await c.resume_pending()
        self.assertFalse(c.orders.inherited)
        self.assertFalse(c.journal.pending())
