"""Offline compatibility gate for the pinned NautilusTrader wheel."""

import inspect
import tomllib
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

import nautilus_trader
from nautilus_trader.live import LiveNodeBuilder
from nautilus_trader.live.clients import (
    DataClient,
    DataClientFactory,
    ExecutionClient,
    ExecutionClientFactory,
)
from nautilus_trader.persistence import ParquetDataCatalog

from alpaca_adapter.data import AlpacaData, AlpacaDataFactory
from alpaca_adapter.execution import AlpacaExecution, AlpacaExecutionFactory
from alpaca_adapter.history import daily_history
from alpaca_adapter.precision import tick_price, validate_prices
from tests.fixtures import ROW, execution


class Compatibility(IsolatedAsyncioTestCase):
    def test_pinned_native_contract(self):
        project = tomllib.loads(
            (Path(__file__).resolve().parents[1] / "pyproject.toml").read_text()
        )
        self.assertIn(
            "nautilus-trader==" + nautilus_trader.__version__,
            project["project"]["dependencies"],
        )
        self.assertTrue(issubclass(AlpacaData, DataClient))
        self.assertTrue(issubclass(AlpacaExecution, ExecutionClient))
        for cls, methods in [
            (LiveNodeBuilder, ["add_data_client", "add_exec_client"]),
            (ParquetDataCatalog, ["write_bars", "query_bars"]),
            (ExecutionClient, ["generate_order_filled", "_handle_report"]),
        ]:
            for name in methods:
                self.assertTrue(callable(getattr(cls, name)))

    def test_factory_signatures_match_native_callbacks(self):
        for factory, base in (
            (AlpacaDataFactory(), DataClientFactory),
            (AlpacaExecutionFactory(), ExecutionClientFactory),
        ):
            self.assertIsInstance(factory, base)

            def arguments(fn):
                return [
                    (p.name, p.kind, p.default)
                    for p in inspect.signature(fn).parameters.values()
                ]

            self.assertEqual(arguments(factory.create), arguments(base.create))

    def test_session_reset_clears_account_identity(self):
        client = execution()
        client.initialize_session()
        with self.assertRaisesRegex(RuntimeError, "before connection"):
            _ = client.journal
        self.assertFalse(client.orders.local)

    async def test_catalog_without_json_prices(self):
        with (
            TemporaryDirectory() as d,
            patch("alpaca_adapter.transport.Transport") as api,
        ):
            dates = ["2026-10-01", "2026-10-02"]
            api.return_value.request = AsyncMock(
                side_effect=[
                    [{"date": day, "close": "16:00"} for day in dates],
                    {
                        "bars": [
                            {
                                "t": day + "T04:00:00Z",
                                "v": 30,
                                **dict.fromkeys("ohlc", v),
                            }
                            for day, v in zip(dates, [10.5, 10.125], strict=True)
                        ]
                    },
                ]
            )
            kwargs = {
                "symbols": ["MU"],
                "start": dates[0],
                "end": dates[-1],
                "cache": d,
                "tick_sizes": {"MU": "0.005"},
            }
            original = await daily_history(**kwargs)
            next(Path(d).glob("*_MU.json")).unlink()
            loaded = await daily_history(**kwargs, offline=True)
            self.assertEqual(loaded, original)
            self.assertEqual(str(loaded["MU"][0].close), "10.500")
            self.assertEqual(api.call_count, 1)

    def test_invalid_order_precision(self):
        self.assertEqual(str(tick_price("10.027", "0.05")), "10.05")
        with self.assertRaises(ValueError):
            validate_prices({"limit_price": "10.03"}, "0.05")
        validate_prices({"stop_price": "10.125"}, "0.005")

    async def test_recovery_after_partial_fill(self):
        c = execution()
        c._handle_report = Mock()
        c.orders.executed["order-1"] = 1
        c.orders.trades.add("1")
        fills = [
            {
                "order_id": "venue-1",
                "symbol": "MU",
                "qty": "1",
                "side": "buy",
                "id": str(n),
                "price": "20.00",
                "transaction_time": f"2026-12-01T14:30:0{n}Z",
            }
            for n in [2, 1]
        ]
        c.api.request.side_effect = [
            {**ROW, "status": "filled", "filled_qty": "2", "filled_avg_price": "20.00"},
            fills,
        ]
        await c.recover("order-1")
        self.assertEqual(
            [str(f.trade_id) for f in c._handle_report.call_args.args[1]], ["2"]
        )
        self.assertIn("order-1", c.orders.closed)

    async def test_incomplete_recovery_blocks_submission(self):
        c = execution()
        c.ready = True
        c.api.request.side_effect = [
            {**ROW, "status": "filled", "filled_qty": "2", "filled_avg_price": "20.00"},
            [],
        ]
        with self.assertRaises(ConnectionError):
            await c.recover("order-1")
        self.assertFalse(c.ready)
        self.assertNotIn("order-1", c.orders.closed)

    async def test_subscription_ack(self):
        c = object.__new__(AlpacaData)
        c.channels = {"bars": set(), "quotes": {"MU"}, "trades": set()}
        await c.consume([{"T": "subscription", "quotes": ["MU"]}])
        self.assertEqual(c.confirmed, c.channels)

    async def test_gap_requires_reconciliation(self):
        c = execution()
        c.ready = True
        with self.assertRaises(ConnectionError):
            await c.update(
                {**ROW, "filled_qty": "2", "status": "filled"},
                {"event": "fill", "execution_id": "e2", "qty": "1"},
            )
        c.generate_order_filled.assert_not_called()
        self.assertFalse(c.ready)

    async def test_provider_uses_override(self):
        from alpaca_adapter.data import AlpacaInstruments, iid

        api = Mock(
            request=AsyncMock(
                return_value={"symbol": "MU", "class": "us_equity", "tradable": True}
            )
        )
        provider = AlpacaInstruments(
            None, api, Mock(timestamp_ns=Mock(return_value=1)), {"MU": "0.005"}
        )
        await provider.load_async(iid("MU"))
        self.assertEqual(str(provider.find(iid("MU")).price_increment), "0.005")
