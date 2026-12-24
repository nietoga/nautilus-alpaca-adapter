import os
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

import pandas as pd

from alpaca_adapter import alpaca_node
from alpaca_adapter.execution import AlpacaExecutionFactory
from alpaca_adapter.history import daily_history, history
from alpaca_adapter.transport import ORDERS_WS, PAPER, Transport
from tests.fixtures import ROW, execution, market


class Modes(IsolatedAsyncioTestCase):
    def test_live_is_explicit(self):
        with self.assertRaises(ValueError):
            alpaca_node(["MU"], mode="live")
        with self.assertRaises(ValueError):
            AlpacaExecutionFactory("live")
        with self.assertRaises(ValueError):
            alpaca_node(["MU"], mode="real")
        with patch.dict(
            os.environ,
            {"ALPACA_PAPER_API_KEY": "p", "ALPACA_PAPER_API_SECRET": "ps"},
            clear=True,
        ):
            with self.assertRaises(KeyError):
                Transport("live")
            paper = Transport()
            self.assertEqual(
                (paper.base, paper.orders_ws, paper.key), (PAPER, ORDERS_WS, "p")
            )
            with patch.dict(
                os.environ, {"ALPACA_LIVE_API_KEY": "l", "ALPACA_LIVE_API_SECRET": "ls"}
            ):
                live = Transport("live")
                self.assertEqual(
                    (live.base, live.orders_ws, live.key),
                    (
                        "https://api.alpaca.markets/v2",
                        "wss://api.alpaca.markets/stream",
                        "l",
                    ),
                )
                self.assertEqual(Transport().key, "p")

    async def test_no_duplicate_submission(self):
        c = execution()
        c.api.request.return_value = ROW
        c._handle_report = Mock()
        await c._submit_order(SimpleNamespace(order=market()))
        c.api.request.assert_awaited_once_with(
            "/orders:by_client_order_id", client_order_id="order-1"
        )
        c._handle_report.assert_called_once()

    async def test_disconnected_denies_new_order(self):
        c = execution()
        c.orders.local.clear()
        c.ready = False
        c.generate_order_denied = Mock()
        await c._submit_order(SimpleNamespace(order=market()))
        c.api.request.assert_not_called()
        c.generate_order_denied.assert_called_once()

    async def test_history_paging(self):
        api = Mock(
            request=AsyncMock(
                side_effect=[
                    {"quotes": [1], "next_page_token": "2"},
                    {"quotes": [2, 3]},
                ]
            )
        )
        self.assertEqual(
            await history(api, "MU", "quotes", None, None, limit=2), [1, 2]
        )

    async def test_early_close_and_offline_replay(self):
        days = ["2026-11-24", "2026-11-25", "2026-11-27", "2026-11-30"]
        calendar = [
            {"date": day, "close": "13:00" if day == days[2] else "16:00"}
            for day in days
        ]
        rows = [
            {"t": d + "T05:00:00Z", "o": 100, "h": 101, "l": 99, "c": 100, "v": 100000}
            for d in days
        ]
        with (
            TemporaryDirectory() as tmp,
            patch("alpaca_adapter.transport.Transport") as api,
        ):
            api.return_value.request = AsyncMock(side_effect=[calendar, {"bars": rows}])
            await daily_history(["MU"], days[0], days[-1], tmp)
            series = await daily_history(["MU"], days[0], days[-1], tmp, offline=True)
            self.assertEqual(api.call_count, 1)
            self.assertEqual(
                series["MU"][2].ts_init, pd.Timestamp("2026-11-27T18:00Z").value
            )

    def test_stop_round_trip(self):
        from nautilus_trader.core import UUID4
        from nautilus_trader.model import (
            AccountId,
            OrderSide,
            Price,
            StopMarketOrder,
            TimeInForce,
            TriggerType,
        )

        from alpaca_adapter.order_payload import payload
        from alpaca_adapter.reports import order_report

        base = market()
        order = StopMarketOrder(
            base.trader_id,
            base.strategy_id,
            base.instrument_id,
            base.client_order_id,
            OrderSide.SELL,
            base.quantity,
            Price.from_str("10.00"),
            TriggerType.DEFAULT,
            TimeInForce.DAY,
            False,
            False,
            UUID4(),
            1,
        )
        data = payload(order)
        self.assertEqual(data["type"], "stop")
        report = order_report({**ROW, **data}, AccountId("ALPACA-PAPER"), 10)
        self.assertEqual(report.trigger_price, order.trigger_price)
        self.assertEqual(report.order_type, order.order_type)
