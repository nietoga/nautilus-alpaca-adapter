import asyncio
import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

from alpaca_adapter.alerts import Alerts
from alpaca_adapter.health import Health
from alpaca_adapter.journal import Journal
from alpaca_adapter.operations import activities
from tests.fixtures import ROW, TIME, execution


class Resilience(IsolatedAsyncioTestCase):
    async def test_cancel_queued_during_replace(self):
        c = execution()
        command = SimpleNamespace(client_order_id="order-1", venue_order_id="venue-1")
        c.create_task = lambda coro, name: coro.close()
        c.api.request.return_value = None
        async with c.orders.control:
            cancel = asyncio.create_task(c._cancel_order(command))
            await asyncio.sleep(0)
            c.api.request.assert_not_awaited()
            c.orders.bind("order-1", "alias", "new")
        await cancel
        await c._cancel_order(command)
        self.assertEqual(c.api.request.await_count, 1)
        c.api.request.assert_awaited_with("/orders/new", "DELETE")

    async def test_replacement_loses_to_fill(self):
        c = execution()
        result = dict(
            ROW,
            id="new",
            client_order_id="alias",
            replaces="venue-1",
            status="pending_new",
        )
        c.api.request.return_value = dict(result, status="rejected")
        row = await c.confirm_replacement(result, "venue-1", "alias")
        self.assertEqual(row["status"], "rejected")
        self.assertFalse(c.orders.closed)
        await c.update(
            dict(ROW, status="filled", filled_qty="2"),
            {
                "event": "fill",
                "execution_id": "original",
                "price": "10",
                "qty": "2",
                "timestamp": TIME,
            },
        )
        c.generate_order_filled.assert_called_once()
        self.assertIn("order-1", c.orders.closed)

    async def test_ambiguous_replacement(self):
        c = execution()
        result = dict(ROW, id="new", client_order_id="alias", replaces="venue-1")
        c.api.request.side_effect = [
            dict(ROW, status="replaced", replaced_by="new", filled_qty="1"),
            dict(result, client_order_id="unknown"),
        ]
        with self.assertRaises(RuntimeError):
            await c.confirm_replacement(result, "venue-1", "alias")
        self.assertFalse(c.orders.bindings)

    async def test_partial_cancel_redelivery(self):
        c = execution()
        partial = dict(ROW, status="partially_filled", filled_qty="1")
        event = {
            "event": "partial_fill",
            "execution_id": "a",
            "price": "10",
            "qty": "1",
            "timestamp": TIME,
        }
        await c.update(partial, event)
        await c.update(dict(partial, status="canceled"))
        await c.update(partial, event)
        c.generate_order_filled.assert_called_once()
        c.generate_order_canceled.assert_called_once()
        self.assertEqual(c.orders.executed["order-1"], 1)

    async def test_duplicate_fill_history(self):
        c = execution()
        c._handle_report = Mock()
        fill = dict(
            ROW,
            id="date::a",
            order_id="venue-1",
            qty="1",
            price="10",
            transaction_time=TIME,
        )
        c.api.request.side_effect = [
            dict(ROW, status="filled", filled_qty="2", filled_avg_price="10"),
            [fill, fill],
        ]
        with self.assertRaises(ConnectionError):
            await c.recover("order-1")
        c._handle_report.assert_not_called()

    async def test_audit_exposure(self):
        c = execution()
        c.cache = Mock()
        c.cache.positions_open.return_value = []
        c.api.request.side_effect = [
            [{"symbol": "MU", "qty": "2"}],
            [dict(ROW, client_order_id="unknown")],
        ]
        findings = await c.audit_exposure()
        self.assertFalse(any(findings.values()))
        c.journal.allocations.return_value = [{"symbol": "MU", "shares": 3}]
        c.api.request.side_effect = [[{"symbol": "MU", "qty": "2"}], []]
        self.assertTrue((await c.audit_exposure())["allocation_mismatches_total"])

    async def test_fees(self):
        with TemporaryDirectory() as directory:
            journal = Journal("paper", "test", Path(directory))
            account = {"id": "test", "currency": "USD", "cash": "89.97"}
            rows = [
                {
                    "id": "a",
                    "activity_type": "FILL",
                    "price": "10",
                    "qty": "1",
                    "side": "buy",
                },
                {"id": "b", "activity_type": "FEE", "net_amount": "-0.03"},
            ]
            api = Mock(
                mode="paper",
                request=AsyncMock(side_effect=[account, rows, account] * 3),
            )
            with patch("alpaca_adapter.operations.Journal", return_value=journal):
                for opening in ("100", "100", "101"):
                    result = await activities(api, "2026-01-01", opening)
                    self.assertEqual(result["matched"], opening == "100")
                    self.assertEqual(result["net_amounts"], {"FEE": "-0.03"})
            with closing(sqlite3.connect(journal.path)) as db:
                self.assertEqual(
                    db.execute("SELECT count(*) FROM activities").fetchone()[0], 2
                )
            with self.assertRaises(ValueError):
                journal.statement_entry(dict(rows[1], net_amount="-1"))

    async def test_alerts(self):
        with (
            patch.dict(
                os.environ,
                {"ALPACA_ALERT_WEBHOOK": "https://example.invalid/private"},
                clear=True,
            ),
            patch("alpaca_adapter.alerts.build_opener") as build,
        ):
            alerts = Alerts("paper")
            opener = build.return_value
            opener.open.return_value.__enter__.return_value.status = 204
            health = Health(True, 10, data=True, orders=True)
            await alerts.poll(health, 0)
            health.orders = False
            health.counts["position_mismatches_total"] += 1
            health.counts["secret"] = 99
            await alerts.poll(health, 1)
            await alerts.poll(health, 2)
            opener.open.assert_called_once()
            self.assertEqual(
                json.loads(opener.open.call_args.args[0].data),
                {"mode": "paper", "events": ["position_mismatches", "unready"]},
            )
            health.orders = True
            await alerts.poll(health, 3)
            self.assertEqual(health.counts["alerts_sent_total"], 2)
        with (
            patch.dict(
                os.environ,
                {"ALPACA_ALERT_WEBHOOK": "http://example.invalid"},
                clear=True,
            ),
            self.assertRaises(ValueError),
        ):
            Alerts("paper")
