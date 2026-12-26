"""Values and events that Nautilus engines depend on."""

import json
from types import SimpleNamespace as NS
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch
from urllib.error import HTTPError

import websockets
from nautilus_trader.backtest import BacktestEngine, BacktestEngineConfig
from nautilus_trader.core import UUID4
from nautilus_trader.model import BarType, OrderStatus, StrategyId

from alpaca_adapter import Settings
from alpaca_adapter.primitives import iid, stamp
from alpaca_adapter.reports import order_report
from tests.fixtures import ROW, data_client, equity, execution

MINUTE = BarType.from_str("MU.ALPACA-1-MINUTE-LAST-EXTERNAL")
OPEN = "2026-12-01T14:30:00Z"
CLOSE = stamp("2026-12-01T14:31:00Z")
# Alpaca sends JSON numbers, which drop trailing zeros and can be sub-penny.
QUOTE = {"T": "q", "S": "MU", "t": OPEN, "bp": 100, "ap": 100.137, "bs": 1, "as": 2}
TRADE = {"T": "t", "S": "MU", "t": OPEN, "p": 100.1, "s": 1, "i": 1}
BAR = {"T": "b", "S": "MU", "t": OPEN, "o": 100, "h": 100.5, "l": 99.875, "c": 100.25}
BAR["v"] = 10


def bars_request(spec, limit=None):
    return NS(
        bar_type=BarType.from_str(f"MU.ALPACA-{spec}-EXTERNAL"),
        start=None,
        end=None,
        start_ns=None,
        end_ns=None,
        params=None,
        limit=limit,
        request_id=UUID4(),
    )


class MarketData(IsolatedAsyncioTestCase):
    async def stream(self, *rows):
        c = data_client(now=CLOSE)
        c.bars = {"MU": MINUTE}
        await c.consume(list(rows))
        return [call.args[0] for call in c._handle_data.call_args_list]

    async def test_streamed_prices_use_instrument_precision(self):
        quote, trade, bar = await self.stream(QUOTE, TRADE, BAR)
        self.assertEqual(
            [str(p) for p in (quote.bid_price, quote.ask_price, trade.price)],
            ["100.00", "100.14", "100.10"],
        )
        self.assertEqual(
            [str(p) for p in (bar.open, bar.high, bar.low, bar.close)],
            ["100.00", "100.50", "99.88", "100.25"],
        )

    async def test_matching_engine_accepts_every_streamed_type(self):
        for tick in await self.stream(QUOTE, TRADE, BAR):
            with self.subTest(type=type(tick).__name__):
                engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
                engine.add_venue(
                    **Settings(mode="backtest").simulation(), bar_execution=True
                )
                engine.add_instrument(equity())
                engine.add_data([tick])
                engine.run()
                summary = engine.get_result().summary
                self.assertFalse(
                    int(summary.get("execution.skipped_precision_mismatch", 0))
                )

    async def test_historical_ticks_use_instrument_precision(self):
        c = data_client()
        request = NS(
            instrument_ids=[iid("MU")],
            start=None,
            end=None,
            start_ns=None,
            end_ns=None,
            params=None,
            limit=None,
            request_id=UUID4(),
        )
        c.api.request.side_effect = [{"quotes": [QUOTE]}, {"trades": [TRADE]}]
        await c._request_quotes(request)
        await c._request_trades(request)
        quotes, trades = (r.args[0].data for r in c._handle_response.call_args_list)
        self.assertEqual(str(quotes[0].ask_price), "100.14")
        self.assertEqual(str(trades[0].price), "100.10")

    async def test_subscription_defines_an_unconfigured_instrument_first(self):
        c = data_client(symbols=())
        known = {}
        c.instrument_provider = Mock(
            find=known.get,
            load_async=AsyncMock(
                side_effect=lambda key: known.update({key: equity(str(key.symbol))})
            ),
        )
        await c._subscribe_trades(NS(instrument_ids=[iid("AMD")]))
        c._handle_instrument.assert_called_once_with(known[iid("AMD")])
        await c.consume([dict(TRADE, S="AMD")])
        self.assertEqual(str(c._handle_data.call_args.args[0].price), "100.10")

    async def test_streamed_bar_is_stamped_at_its_close(self):
        (bar,) = await self.stream(BAR)
        self.assertEqual(bar.ts_event, CLOSE)

    async def historical_bars(self, spec, now, *responses):
        c = data_client(now=stamp(now))
        c.api.request.side_effect = responses
        await c._request_bars(bars_request(spec))
        return c._handle_response.call_args.args[0].data

    async def test_historical_bars_are_stamped_at_their_close(self):
        for spec, close in (
            ("1-MINUTE-LAST", "2026-12-01T14:31:00Z"),
            ("1-HOUR-LAST", "2026-12-01T15:30:00Z"),
        ):
            with self.subTest(spec=spec):
                bars = await self.historical_bars(
                    spec, "2026-12-02T00:00:00Z", {"bars": [BAR]}
                )
                self.assertEqual([b.ts_event for b in bars], [stamp(close)])

    async def test_daily_bars_use_the_session_close(self):
        bars = await self.historical_bars(
            "1-DAY-LAST",
            "2026-12-01T00:00:00Z",
            {
                "bars": [
                    dict(BAR, t="2026-11-25T05:00:00Z"),
                    dict(BAR, t="2026-11-27T05:00:00Z"),
                ]
            },
            [
                {"date": "2026-11-25", "close": "16:00"},
                {"date": "2026-11-27", "close": "13:00"},
            ],
        )
        self.assertEqual(
            [b.ts_event for b in bars],
            [stamp("2026-11-25T21:00:00Z"), stamp("2026-11-27T18:00:00Z")],
        )

    async def test_unfinished_historical_bar_is_omitted(self):
        bars = await self.historical_bars(
            "1-MINUTE-LAST",
            "2026-12-01T14:31:30Z",
            {"bars": [BAR, dict(BAR, t="2026-12-01T14:31:00Z")]},
        )
        self.assertEqual([b.ts_event for b in bars], [CLOSE])


class StreamErrors(IsolatedAsyncioTestCase):
    async def test_rejected_subscription_keeps_other_data_flowing(self):
        c = data_client(symbols=("MU", "AMD"))
        await c._subscribe_trades(NS(instrument_ids=[iid("MU"), iid("AMD")]))
        with self.assertLogs("alpaca_adapter.data", "ERROR") as logs:
            await c.consume(
                [
                    {"T": "subscription", "trades": ["MU"]},
                    {"T": "error", "code": 405, "msg": "symbol limit exceeded"},
                    TRADE,
                ]
            )
        self.assertIn("symbol limit exceeded", logs.output[0])
        c._handle_data.assert_called_once()
        # The next connection must not repeat the request that was refused.
        await c.restore()
        self.assertEqual(json.loads(c.ws.send.await_args.args[0])["trades"], ["MU"])
        # Readiness keeps failing for data the strategy asked for and lacks.
        self.assertNotEqual(c.api.health.subscriptions, c.api.health.confirmed)

    async def test_unsent_subscription_is_not_blamed_for_a_later_error(self):
        c = data_client(symbols=("MU", "AMD"))
        c.ws.send.side_effect = websockets.ConnectionClosedError(None, None)
        await c._subscribe_trades(NS(instrument_ids=[iid("MU")]))
        c.ws.send.side_effect = None
        await c.restore()
        await c._subscribe_trades(NS(instrument_ids=[iid("AMD")]))
        with self.assertLogs("alpaca_adapter.data", "ERROR"):
            await c.consume(
                [
                    {"T": "subscription", "trades": ["MU"]},
                    {"T": "error", "code": 405, "msg": "symbol limit exceeded"},
                ]
            )
        self.assertEqual(c.channels["trades"], {"MU"})

    async def test_other_stream_errors_reconnect(self):
        with self.assertRaises(ConnectionError):
            await data_client().consume([{"T": "error", "code": 406, "msg": "limit"}])


class Cancellation(IsolatedAsyncioTestCase):
    def setUp(self):
        self.c = execution()
        self.c.orders.venue_ids["order-1"] = "venue-1"
        self.command_id = UUID4()

    def command(self, **changes):
        return NS(
            **{
                "client_order_id": "order-1",
                "venue_order_id": "venue-1",
                "command_id": self.command_id,
                **changes,
            }
        )

    async def test_lost_confirmation_and_failed_lookup_are_still_checked(self):
        c = self.c
        tasks = []
        c.create_task = lambda coro, name: tasks.append(coro)
        c.api.request.side_effect = TimeoutError()
        await c._cancel_order(self.command())
        with patch("alpaca_adapter.commands.asyncio.sleep", new_callable=AsyncMock):
            await tasks[0]
        c.generate_order_cancel_rejected.assert_called_once()
        self.assertFalse(c.orders.canceling)

    async def test_refused_cancel_reports_when_lookup_fails(self):
        c = self.c
        c.api.request.side_effect = [
            HTTPError("", 422, "not cancelable", {}, None),
            TimeoutError(),
        ]
        await c._cancel_order(self.command())
        c.generate_order_cancel_rejected.assert_called_once()

    async def test_inconsistent_lookup_reports_and_raises(self):
        c = self.c
        c.api.request.side_effect = [TimeoutError(), {"client_order_id": "other"}]
        with self.assertRaises(RuntimeError):
            await c._cancel_order(self.command())
        c.generate_order_cancel_rejected.assert_called_once()

    async def test_unexpected_check_failure_still_reports(self):
        c = self.c
        c.orders.canceling.add("order-1")
        c.api.request.return_value = {"client_order_id": "other"}
        with patch("alpaca_adapter.commands.asyncio.sleep", new_callable=AsyncMock):
            await c.confirm_cancel("order-1", "/orders/venue-1")
        c.generate_order_cancel_rejected.assert_called_once()
        self.assertFalse(c.orders.canceling)

    async def test_local_refusals_are_denied(self):
        cached = self.c.orders.local["order-1"]
        for name, change, prepare in (
            ("other strategy", {"strategy_id": StrategyId("ALGO-002")}, None),
            ("venue mismatch", {"venue_order_id": "wrong"}, None),
            ("no broker ID", {}, lambda c: c.orders.venue_ids.clear()),
            ("unmanaged", {}, lambda c: c.orders.local.clear()),
        ):
            with self.subTest(name):
                self.setUp()
                self.c.cache.order.return_value = cached
                if prepare:
                    prepare(self.c)
                await self.c._cancel_order(self.command(**change))
                self.c.generate_order_cancel_denied.assert_called_once()
                args = self.c.generate_order_cancel_denied.call_args.args
                self.assertEqual(args[0].client_order_id, cached.client_order_id)
                self.assertEqual(args[3], self.command_id)
                self.c.api.request.assert_not_awaited()

    async def test_cancel_all_continues_after_a_failure(self):
        c = self.c
        first = c.orders.local["order-1"]
        orders = [
            NS(
                client_order_id=f"order-{n}",
                venue_order_id=f"venue-{n}",
                strategy_id=first.strategy_id,
                instrument_id=first.instrument_id,
            )
            for n in (1, 2, 3)
        ]
        c.orders.local = {o.client_order_id: o for o in orders}
        c.orders.venue_ids = {o.client_order_id: o.venue_order_id for o in orders}
        c.cache.orders_open.return_value = orders
        deleted = []

        async def request(path, method="GET", **query):
            if method == "DELETE":
                deleted.append(path)
                if path == "/orders/venue-1":
                    raise TimeoutError
                return None
            return {"client_order_id": "other"}

        c.api.request = request
        c.create_task = lambda coro, name: coro.close()
        with self.assertLogs("alpaca_adapter.commands", "ERROR"):
            await c._cancel_all_orders(
                NS(
                    instrument_id=first.instrument_id,
                    strategy_id=first.strategy_id,
                    order_side=None,
                )
            )
        self.assertEqual(deleted, [f"/orders/venue-{n}" for n in (1, 2, 3)])
        c.generate_order_cancel_rejected.assert_called_once()


class Reports(IsolatedAsyncioTestCase):
    def test_done_for_day_order_stays_open(self):
        account = execution().account_id
        for filled, status in (
            ("0", OrderStatus.ACCEPTED),
            ("1", OrderStatus.PARTIALLY_FILLED),
        ):
            row = dict(
                ROW, status="done_for_day", time_in_force="gtc", filled_qty=filled
            )
            self.assertEqual(order_report(row, account, 1).order_status, status)

    @staticmethod
    def command(**changes):
        return NS(
            **{
                "start": None,
                "end": None,
                "open_only": False,
                "instrument_id": None,
                **changes,
            }
        )

    def broker(self, total):
        """Serve newest first, all submitted at the same instant."""
        c = execution()
        rows = [dict(ROW, id=f"v{n}", client_order_id=f"o{n}") for n in range(total)]
        c.orders.venue_ids = {r["client_order_id"]: r["id"] for r in rows}
        self.queries = []

        async def request(path, **query):
            self.queries.append(query)
            cursor = query.get("before_order_id")
            begin = int(cursor[1:]) + 1 if cursor else 0
            return rows[begin : begin + query["limit"]]

        c.api.request = request
        return c, rows

    async def test_order_reports_cover_every_page(self):
        for total in (499, 500, 1201):
            for changes in ({}, {"open_only": True}, {"start": 1_700_000_000 * 10**9}):
                with self.subTest(total=total, **changes):
                    c, _ = self.broker(total)
                    reports = await c._generate_order_status_reports(
                        self.command(**changes)
                    )
                    self.assertEqual(
                        {str(r.venue_order_id) for r in reports},
                        {f"v{n}" for n in range(total)},
                    )
        # Alpaca forbids combining the cursor with a time window.
        for query in self.queries:
            if query.get("before_order_id"):
                self.assertFalse(query.keys() & {"after", "until"})

    async def test_order_reports_stop_at_the_window_start(self):
        c, rows = self.broker(1600)
        for row in rows[600:]:
            row["submitted_at"] = "2026-11-01T14:30:00Z"
        reports = await c._generate_order_status_reports(
            self.command(start=stamp("2026-11-30T00:00:00Z"), end=CLOSE)
        )
        self.assertEqual(len(reports), 600)
        self.assertEqual(len(self.queries), 2)

    async def test_repeated_order_page_fails(self):
        c, rows = self.broker(500)
        c.api.request = AsyncMock(return_value=rows)
        with self.assertRaisesRegex(RuntimeError, "Repeated order page"):
            await c._generate_order_status_reports(self.command())
