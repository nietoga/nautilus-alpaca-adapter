import json
import sqlite3
import subprocess
import sys
from contextlib import closing
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import Mock, patch

from alpaca_adapter.journal import Journal, backup_database
from alpaca_adapter.order_payload import payload
from alpaca_adapter.ownership import (
    AllocationFill,
    OrderOwner,
    check_sale,
    reconcile_allocations,
)
from alpaca_adapter.ports import SubmissionPaused
from alpaca_adapter.transport import Transport
from tests.fixtures import ROW, TIME, execution, market


class Ownership(IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.journal = Journal("paper", "test", self.root)

    def validate_sale(self, owner, body, orders, positions):
        check_sale(owner, body, orders, positions, *self.journal.sale_snapshot(orders))

    def seed(self, cid, owner, shares, side="buy"):
        body = dict(ROW, client_order_id=cid, qty=str(shares), side=side)
        self.assertTrue(
            self.journal.reserve(
                body,
                OrderOwner(
                    "T-001", owner, "MU.ALPACA-" + owner, ("entry",), {"signal": cid}
                ),
            )
        )
        fill = AllocationFill(
            "fill-" + cid, "venue-" + cid, "MU", side, Decimal(shares), Decimal(100), 1
        )
        self.journal.apply_fills(cid, [fill])
        self.journal.finish(cid, "filled")
        return fill

    def test_two_process_overlapping_positions(self):
        fill = self.seed("a", "Momentum-001", 10)
        self.seed("b", "Rotation-002", 5)
        self.seed("c", "Events-003", 3)
        self.seed("d", "Momentum-001", 4, "sell")
        self.journal.apply_fills("a", [fill])
        command = """import json,sys
from pathlib import Path
from alpaca_adapter.journal import Journal
j=Journal('paper','test',Path(sys.argv[1]))
print(json.dumps([j.allocations(),j.owner('a').metadata]))"""
        data = subprocess.check_output(
            [sys.executable, "-I", "-c", command, str(self.root)],
            cwd=self.root,
            text=True,
        )
        rows, meta = json.loads(data)
        self.assertEqual(meta, {"signal": "a"})
        self.assertEqual(
            {r["strategy_id"]: r["shares"] for r in rows},
            {"Momentum-001": 6, "Rotation-002": 5, "Events-003": 3},
        )
        self.assertEqual(
            reconcile_allocations(rows, [{"symbol": "MU", "qty": "14"}]), {}
        )
        self.assertEqual(
            reconcile_allocations(rows, [{"symbol": "MU", "qty": "15"}]), {"MU": "1"}
        )
        self.assertEqual(Journal("live", "test", self.root).allocations(), [])
        owner = self.journal.owner("a")
        with self.assertRaises(ValueError):
            self.validate_sale(
                owner,
                dict(ROW, qty="7", side="sell"),
                [],
                [{"symbol": "MU", "qty": "14"}],
            )
        self.validate_sale(
            owner, dict(ROW, qty="6", side="sell"), [], [{"symbol": "MU", "qty": "14"}]
        )

    def test_alias_and_conflicting_fill(self):
        owner = OrderOwner.from_order(market())
        self.journal.reserve(payload(market()), owner)
        self.journal.bind("order-1", "alias", ROW)
        self.assertEqual(self.journal.owner("order-1"), owner)
        first = AllocationFill("t", "v", "MU", "buy", Decimal(1), Decimal(100), 1)
        other = AllocationFill("t", "v", "MU", "buy", Decimal(1), Decimal(101), 1)
        with self.assertRaises(ValueError):
            self.journal.apply_fills("order-1", [first, other])
        self.assertFalse(self.journal.allocations())

    def test_upgrade_v3_preserves_unattributed_orders(self):
        self.journal.reserve(ROW)
        with closing(sqlite3.connect(self.journal.path)) as db:
            db.execute("DROP TABLE owners")
            db.execute("DROP TABLE executions")
            db.execute("PRAGMA user_version=3")
        backup = self.root / "before.sqlite3"
        backup_database(self.journal.path, backup)
        for path in (self.journal.path, backup):
            with closing(sqlite3.connect(path)) as db:
                self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], 3)
                self.assertEqual(
                    db.execute("SELECT cid FROM orders").fetchone()[0], "order-1"
                )
        reopened = Journal("paper", "test", self.root)
        self.assertIn("order-1", reopened.pending())
        self.assertIsNone(reopened.owner("order-1"))
        with self.assertRaises(ValueError):
            self.validate_sale(
                OrderOwner.from_order(market()),
                dict(ROW, side="sell"),
                [],
                [{"symbol": "MU", "qty": "2"}],
            )

    async def test_recovered_partial_fill_persists_once(self):
        owner = OrderOwner.from_order(market())
        self.journal.reserve(payload(market()), owner)
        for total in (1, 1, 2):
            c = execution()
            c.orders.local.clear()
            c.journal = Journal("paper", "test", self.root)
            c.orders.inherited = c.journal.pending()
            c._handle_report = Mock()
            row = dict(
                ROW,
                status="filled" if total == 2 else "partially_filled",
                filled_avg_price="100",
                filled_qty=str(total),
            )
            c.api.request.side_effect = [
                row,
                [
                    dict(
                        ROW,
                        id=f"date::trade-{i}",
                        qty="1",
                        price="100.00",
                        transaction_time=TIME,
                        order_id="venue-1",
                    )
                    for i in range(total)
                ],
            ]
            await c.resume_pending()
            self.assertEqual(self.journal.allocations()[0]["shares"], total)
        self.assertFalse(self.journal.pending())

    async def test_wrong_venue_is_never_canceled(self):
        c = execution()
        c.orders.venue_ids["order-1"] = "venue-1"
        await c._cancel_order(
            SimpleNamespace(client_order_id="order-1", venue_order_id="wrong")
        )
        c.generate_order_cancel_denied.assert_called_once()
        c.api.request.assert_not_called()

    async def test_paused_while_throttled(self):
        c = execution()
        c.orders.local.clear()
        c.journal = self.journal
        c.generate_order_rejected = Mock()

        async def pause(host, limit):
            self.journal.stop.touch()

        with (
            patch(
                "alpaca_adapter.transport.credentials",
                return_value=("offline", "offline"),
            ),
            patch("alpaca_adapter.transport.throttle", pause),
        ):
            c.api = Transport()
            c.api.write_guard = c.commands.submission_paused
            c.api.stop_file = self.journal.stop
            c.api._request = Mock()
            await c._submit_order(SimpleNamespace(order=market()))
            c.generate_order_rejected.assert_called_once()
            self.assertFalse(self.journal.pending())
            with self.assertRaises(SubmissionPaused):
                await c.api.request("/orders/1", "PATCH", {})
            c.api._request.assert_not_called()
            await c.api.request("/orders/1", "DELETE")
            c.api._request.assert_called_once()

    def test_upgrade_v4_restores_confirmed_venue_from_fills(self):
        self.seed("seed", "TEST-001", 2)
        with closing(sqlite3.connect(self.journal.path)) as db:
            db.execute("DROP TABLE venues")
            db.execute("PRAGMA user_version=4")
        reopened = Journal("paper", "test", self.root)
        self.assertEqual(reopened.venues(), {"seed": "venue-seed"})
        with self.assertRaisesRegex(RuntimeError, "identity changed"):
            reopened.pin("seed", "other")
        self.assertEqual(reopened.venues(), {"seed": "venue-seed"})
        self.assertFalse(Journal("live", "test", self.root).venues())
