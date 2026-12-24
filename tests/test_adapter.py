import asyncio
import json
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock

from nautilus_trader.model import (
    AccountId,
    Bar,
    BarType,
    OrderStatus,
    PositionSide,
    QuoteTick,
    TradeTick,
)

from alpaca_adapter.data import AlpacaData
from alpaca_adapter.order_payload import payload
from alpaca_adapter.reports import fill_report, order_report, position_report
from tests.fixtures import ROW, TIME, execution, market


class Adapter(IsolatedAsyncioTestCase):
    async def test_lost_response_does_not_repeat_post(self):
        c = execution()
        c.orders.local.clear()
        c.api.request.side_effect = [TimeoutError(), ROW]
        order = market()
        self.assertEqual(payload(order)["type"], "market")
        await c._submit_order(SimpleNamespace(order=order))
        self.assertEqual(c.api.request.await_count, 2)
        c.api.request.assert_awaited_with(
            "/orders:by_client_order_id", client_order_id="order-1"
        )
        c.generate_order_accepted.assert_called_once()

    async def test_partial_fills_and_redelivery(self):
        c = execution()
        await c.update(ROW)
        for count, event in enumerate(["partial_fill", "fill"], 1):
            message = {
                "stream": "trade_updates",
                "data": {
                    "order": {
                        **ROW,
                        "filled_qty": str(count),
                        "status": "filled" if count == 2 else "partially_filled",
                    },
                    "event": event,
                    "execution_id": str(count),
                    "price": "120.25",
                    "qty": "1",
                    "timestamp": TIME,
                },
            }
            await c.consume(message)
            await c.consume(message)
        c.generate_order_accepted.assert_called_once()
        self.assertEqual(c.generate_order_filled.call_count, 2)
        self.assertIn("order-1", c.orders.closed)

    async def test_cancel_race(self):
        c = execution()
        await asyncio.gather(c.update({**ROW, "status": "canceled"}), c.update(ROW))
        c.generate_order_accepted.assert_called_once()
        c.generate_order_canceled.assert_called_once()

    async def test_reconnect_reconciliation(self):
        c = execution()
        c.api.request.side_effect = [
            ROW,
            [{"symbol": "MU", "side": "long", "qty": "2", "avg_entry_price": "10.50"}],
        ]
        c._handle_report = Mock()
        c.journal.allocations.return_value = [{"symbol": "MU", "shares": 2}]
        await c.restore()
        self.assertEqual(c._handle_report.call_count, 2)
        c.account.assert_awaited_once()

    def test_reports(self):
        a = AccountId("ALPACA-PAPER")
        r = order_report(
            {**ROW, "filled_avg_price": "12.15", "filled_qty": "2", "status": "filled"},
            a,
            10,
        )
        self.assertEqual(r.order_status, OrderStatus.FILLED)
        pos = position_report(
            {"symbol": "MU", "qty": "-2", "side": "short", "avg_entry_price": "12.15"},
            a,
            10,
        )
        self.assertEqual(pos.position_side, PositionSide.SHORT)
        f = fill_report(
            {**ROW, "order_id": "venue-1", "price": "12.15", "transaction_time": TIME},
            a,
            10,
        )
        self.assertEqual(str(f.last_qty), "2")

    async def test_iex_events_and_resubscription(self):
        c = object.__new__(AlpacaData)
        c.clock = Mock(timestamp_ns=Mock(return_value=1))
        c.ws = Mock(send=AsyncMock())
        c.channels = {"bars": {"MU"}, "quotes": {"MU"}, "trades": {"MU"}}
        c.bars = {"MU": BarType.from_str("MU.ALPACA-1-MINUTE-LAST-EXTERNAL")}
        c._handle_data = Mock()
        await c.restore()
        self.assertEqual(json.loads(c.ws.send.call_args.args[0])["quotes"], ["MU"])
        await c.consume(
            [
                {"S": "MU", "t": TIME, **row}
                for row in [
                    {"T": "q", "bp": 10, "ap": 11, "bs": 1, "as": 2},
                    {"T": "t", "p": 10.5, "s": 1, "i": 32},
                    {"T": "b", "o": 10, "h": 11, "l": 9, "c": 10.5, "v": 200},
                ]
            ]
        )
        self.assertEqual(
            [type(call.args[0]) for call in c._handle_data.call_args_list],
            [QuoteTick, TradeTick, Bar],
        )

    async def test_startup_includes_older_open_orders(self):
        c = execution()
        c.orders.venue_ids = {"order-1": "venue-1", "older": "venue-2"}
        c.api.request.side_effect = [
            [ROW, dict(ROW, id="other", client_order_id="manual")],
            [ROW, {**ROW, "id": "venue-2", "client_order_id": "older"}],
        ]
        cmd = SimpleNamespace(
            start=1_700_000_000_000_000_000,
            end=None,
            open_only=False,
            instrument_id=None,
        )
        reports = await c._generate_order_status_reports(cmd)
        self.assertEqual(
            {str(r.client_order_id) for r in reports}, {"order-1", "older"}
        )
