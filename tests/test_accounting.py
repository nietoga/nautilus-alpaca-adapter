import json
from datetime import date
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import IsolatedAsyncioTestCase

from alpaca_adapter.accounting import normalize
from alpaca_adapter.checkpoints import Checkpoint
from alpaca_adapter.journal import Journal
from alpaca_adapter.ownership import AllocationFill, OrderOwner
from alpaca_adapter.primitives import stamp
from tests.fixtures import execution

SPLIT = {
    "kind": "forward_splits",
    "id": "s",
    "symbol": "MU",
    "old_rate": 1,
    "new_rate": 2,
    "ex_date": "2025-04-02",
}
DIV = {
    "kind": "cash_dividends",
    "id": "d",
    "symbol": "MU",
    "rate": "0.25",
    "payable_date": "2025-04-12",
    "ex_date": "2025-04-03",
}


class Accounting(IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.j = Journal("paper", "a", self.root)

    def fill(self, key, strategy, n, price, day):
        side = "buy" if n > 0 else "sell"
        owner = OrderOwner("A", strategy, "MU-" + strategy, (), {})
        self.j.reserve(
            {"client_order_id": key, "symbol": "MU", "qty": str(abs(n)), "side": side},
            owner,
        )
        self.j.apply_fills(
            key,
            [
                AllocationFill(
                    key,
                    key,
                    "MU",
                    side,
                    Decimal(abs(n)),
                    Decimal(price),
                    stamp(f"2025-04-{day:02}T14:30:00Z"),
                )
            ],
        )
        self.j.finish(key, "filled")

    async def test_replay_after_restart(self):
        self.fill("1", "A", 2, 90, 1)
        self.fill("2", "A", 2, 110, 1)
        self.fill("3", "B", 1, 50, 2)
        c = execution()
        c.journal = self.j
        c.actions_file = str(self.root / "events.json")
        Path(c.actions_file).write_text(
            json.dumps([DIV, SPLIT, dict(SPLIT, symbol="OTHER")])
        )
        for _ in range(2):
            await c.sync_actions([{"symbol": "MU", "qty": "9"}])
        self.assertEqual([a["shares"] for a in self.j.allocations()], [8, 1])
        self.fill("4", "A", -3, 60, 3)
        self.fill("5", "B", -1, 40, 4)
        j = Journal("paper", "a", self.root)
        a, b = j.performance(date(2025, 4, 5))
        self.assertEqual(Decimal(a["realized_gross_usd"]), 30)
        self.assertEqual(Decimal(a["cost_basis_usd"]), 250)
        self.assertEqual(Decimal(a["dividends_receivable_usd"]), 2)
        self.assertEqual(Decimal(b["realized_gross_usd"]), -10)
        self.assertEqual(len(j.allocations()), 1)
        self.assertEqual(
            Decimal(j.performance()[1]["dividends_due_usd"]), Decimal("0.25")
        )
        self.assertEqual(j.performance(date(2025, 4, 1))[0]["shares"], 4)
        with self.assertRaisesRegex(ValueError, "Conflicting"):
            j.import_actions([dict(DIV, rate="1")], [])

    def test_splits_fail_closed(self):
        self.fill("1", "A", 3, 100, 1)
        with self.assertRaisesRegex(ValueError, "differs"):
            self.j.import_actions([SPLIT], [{"symbol": "MU", "qty": "7"}])
        with self.assertRaisesRegex(ValueError, "Fractional"):
            self.j.import_actions(
                [dict(SPLIT, kind="reverse_splits", old_rate=2, new_rate=1)], []
            )
        self.assertEqual(self.j.allocations()[0]["shares"], 3)
        self.j.import_actions(
            [dict(SPLIT, kind="reverse_splits", old_rate=3, new_rate=1)],
            [{"symbol": "MU", "qty": "1"}],
        )
        self.assertEqual(self.j.allocations()[0]["shares"], 1)
        for invalid in [
            dict(SPLIT, old_rate=0),
            dict(DIV, rate="-1"),
            dict(DIV, kind="merger"),
        ]:
            with self.assertRaises(ValueError):
                normalize(invalid)

    def test_stale_checkpoint_cannot_overwrite_new_revision(self):
        a = Checkpoint(self.j, "trader", "one")
        stale = Checkpoint(self.j, "trader", "one")
        self.assertIsNone(stale.load())
        a.save({"target": 3})
        with self.assertRaises(RuntimeError):
            stale.save({"target": 2})
        self.assertEqual(stale.load(), {"target": 3})
        self.assertIsNone(Checkpoint(self.j, "trader", "two").load())
        self.assertIsNone(
            Checkpoint(Journal("live", "a", self.root), "trader", "one").load()
        )
        with self.assertRaises(TypeError):
            a.save([])
        with self.assertRaises(ValueError):
            a.save({"bad": float("nan")})

    async def test_invalid_snapshot_disables_readiness(self):
        c = execution()
        c.actions_file = str(self.root / "actions.json")
        c.journal = self.j
        for value in ("{}", "corrupt", '[{"kind":"merger"}]'):
            Path(c.actions_file).write_text(value)
            with self.assertRaisesRegex(ValueError, "Corporate action"):
                await c.sync_actions([])
            self.assertFalse(c.api.health.status()["ready"])
