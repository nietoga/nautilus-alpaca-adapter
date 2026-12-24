from types import SimpleNamespace
from unittest import TestCase

from alpaca_adapter.primitives import iid
from tests.fixtures import execution


class RestartedPositions(TestCase):
    def differ(self, native, broker):
        c = execution()
        c.cache.positions_open.return_value = [
            SimpleNamespace(instrument_id=iid(s), signed_qty=n) for s, n in native
        ]
        return c.positions_differ([{"symbol": s, "qty": str(n)} for s, n in broker])

    def test_sale_after_restart_is_compared_by_net_quantity(self):
        # 60 shares held before the restart, then 25 sold by the strategy.
        self.assertFalse(self.differ([("MU", 60), ("MU", -25)], [("MU", 35)]))
        self.assertFalse(self.differ([("MU", 60), ("MU", -60)], []))

    def test_real_differences_are_still_found(self):
        self.assertTrue(self.differ([("MU", 60), ("MU", -25)], [("MU", 60)]))
        self.assertTrue(self.differ([("MU", -25)], []))
        self.assertTrue(self.differ([], [("MU", 1)]))
