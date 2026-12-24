from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

from alpaca_adapter.costs import execution_costs
from alpaca_adapter.journal import Journal
from alpaca_adapter.operations import activities

TIME = "2026-12-23T15:30:00Z"
BUY = {
    "symbol": "MU",
    "order_id": "b",
    "side": "buy",
    "activity_type": "FILL",
    "qty": "1",
    "price": "99",
}
SELL = dict(BUY, order_id="s", side="sell", price="104")
ORDER = {
    "symbol": "MU",
    "id": "b",
    "side": "buy",
    "submitted_at": TIME,
    "filled_qty": "2",
    "filled_avg_price": "100",
}
QUOTE = {"t": TIME, "bp": 98, "ap": 99, "bs": 10, "as": 10}


class ExecutionCosts(IsolatedAsyncioTestCase):
    async def test_round_trip_with_fee_and_split_fill(self):
        before = {"id": "a", "currency": "USD", "cash": "903.90"}
        rows = [
            dict(BUY, id="1"),
            dict(BUY, id="2", price="101"),
            dict(SELL, id="3"),
            {"id": "4", "activity_type": "FEE", "net_amount": "-0.10"},
        ]
        api = Mock(
            mode="paper",
            request=AsyncMock(
                side_effect=[
                    before,
                    rows,
                    ORDER,
                    {"symbol": "MU", "quotes": [QUOTE]},
                    dict(
                        ORDER,
                        id="s",
                        side="sell",
                        filled_qty="1",
                        filled_avg_price="104",
                    ),
                    {"symbol": "MU", "quotes": [dict(QUOTE, bp=105, ap=106)]},
                    before,
                ]
            ),
        )
        with (
            TemporaryDirectory() as tmp,
            patch(
                "alpaca_adapter.operations.Journal",
                return_value=Journal("paper", "a", Path(tmp)),
            ),
        ):
            result = await activities(api, "2026-01-01", "1000", benchmark_feed="iex")
        self.assertTrue(result["matched"])
        self.assertEqual(result["fee_net_usd"], "-0.10")
        self.assertEqual(result["orders_checked"], 2)
        self.assertEqual(result["slippage_usd"], "3")
        self.assertEqual(result["slippage_bps"], "99.0099")
        self.assertEqual(result["orders_without_quote"], 0)

    async def test_missing_or_invalid_quote(self):
        for quotes in (
            [],
            [dict(QUOTE, t="2026-12-23T15:30:01Z")],
            [dict(QUOTE, bp=101)],
            [dict(QUOTE, t="2026-12-23T15:00:00Z")],
        ):
            api = Mock(
                mode="paper",
                request=AsyncMock(
                    side_effect=[ORDER, {"symbol": "MU", "quotes": quotes}]
                ),
            )
            result = await execution_costs(api, [BUY], "iex", 30)
            self.assertEqual(result["order_mismatches"], 1)
            self.assertEqual(result["orders_without_quote"], 1)
            self.assertIsNone(result["slippage_bps"])

    async def test_wrong_order_identity(self):
        api = Mock(request=AsyncMock(return_value=dict(ORDER, symbol="AMD")))
        with self.assertRaises(ValueError):
            await execution_costs(api, [BUY], "iex", 30)

    async def test_repeated_activity_fails(self):
        api = Mock(
            mode="paper",
            request=AsyncMock(side_effect=[{"id": "a"}, [dict(BUY, id="1")] * 2]),
        )
        with patch("alpaca_adapter.operations.Journal"), self.assertRaises(ValueError):
            await activities(api, TIME, "1000", benchmark_feed="iex")
