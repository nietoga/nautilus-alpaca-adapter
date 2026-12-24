"""Broker identity checks runnable without Nautilus, sockets or SQLite."""

from unittest import TestCase

from alpaca_adapter.state import OrderState


class OrderIdentity(TestCase):
    def setUp(self):
        self.state = OrderState()
        self.state.bind("original", "replacement", "current")
        self.body = {"client_order_id": "original", "symbol": "MU", "qty": "2"}
        self.current = dict(
            self.body, client_order_id="replacement", id="current", filled_qty="0"
        )

    def check(self, *rows):
        self.state.validate_snapshot(
            rows, {"original"}, {"original": self.body}, self.body
        )

    def test_normalization_preserves_raw_identity(self):
        self.check(self.current)
        self.assertTrue(self.state.owned_row(self.current))
        self.assertEqual(
            self.state.logical(self.current)["client_order_id"], "original"
        )
        self.assertEqual(self.current["client_order_id"], "replacement")

    def test_replacement_requires_both_ids(self):
        for row in (
            dict(self.current, id="old"),
            dict(self.current, client_order_id="original"),
        ):
            with self.subTest(row=row):
                self.assertFalse(self.state.owned_row(row))
                with self.assertRaisesRegex(ValueError, "identity"):
                    self.check(row)

    def test_other_symbols_are_read_only(self):
        manual = dict(self.current, id="foreign", client_order_id="other", symbol="AMD")
        self.check(self.current, manual)
        self.assertFalse(self.state.owned_row(manual))
        with self.assertRaisesRegex(ValueError, "Unmanaged"):
            self.check(self.current, dict(manual, symbol="MU"))
        self.assertEqual(self.state.bindings, {"original": "replacement"})
