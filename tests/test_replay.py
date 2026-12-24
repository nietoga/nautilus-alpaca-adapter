"""Equity history, execution snapshots and offline multi-symbol replay."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, patch

import pandas as pd
from nautilus_trader.model import BarType, OrderSide
from nautilus_trader.trading import Strategy, StrategyConfig

from alpaca_adapter.cli import dispatch
from alpaca_adapter.primitives import qty
from alpaca_adapter.snapshots import snapshots


class BarProbe(Strategy):
    def on_start(self):
        for symbol in ("MU", "DELL"):
            self.subscribe_bars(
                BarType.from_str(f"{symbol}.ALPACA-2-TICK-LAST-EXTERNAL")
            )

    def on_bar(self, bar):
        instrument = bar.bar_type.instrument_id
        if instrument not in self.observed:
            self.submit_order(
                self.order_factory.market(instrument, OrderSide.BUY, qty(1))
            )
        self.observed.append(instrument)


class EquityReplay(IsolatedAsyncioTestCase):
    async def test_iex_mark_with_sip_execution_quotes(self):
        day = pd.Timestamp("2026-07-02")
        schedule = {("MU", day): pd.Timestamp("2026-07-02T20:00:00Z")}
        with (
            TemporaryDirectory() as tmp,
            patch("alpaca_adapter.snapshots.Transport") as transport,
        ):
            request = transport.return_value.request = AsyncMock(
                side_effect=[
                    {"bars": [{"c": 100}]},
                    {"symbol": "MU", "quotes": [{"ap": 101}]},
                    {"symbol": "MU", "quotes": [{"ap": 102}]},
                ]
            )
            result = await snapshots(schedule, tmp, feed="sip")
            self.assertEqual(
                [c.kwargs["feed"] for c in request.await_args_list],
                ["iex", "sip", "sip"],
            )
            self.assertEqual(
                result, await snapshots(schedule, tmp, feed="sip", offline=True)
            )
            with self.assertRaises(FileNotFoundError):
                await snapshots(schedule, tmp, feed="iex", offline=True)
            self.assertEqual(request.await_count, 3)

    async def test_multi_symbol_replay(self):
        day = "2026-10-01"
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            config = root / "test.toml"
            config.write_text('mode="backtest"\nsymbols=["MU","DELL"]\n')
            args = SimpleNamespace(
                config=config,
                profiles=None,
                command="sync",
                root=root / "catalog",
                start=day,
                end=day,
                days=[day],
                kinds=["quotes", "trades"],
                refresh=False,
                bars="2-TICK",
                factory=None,
                manifest=None,
                output=root / "first",
            )

            async def request(path, **kwargs):
                if path == "/calendar":
                    return [{"date": day, "open": "09:30", "close": "16:00"}]
                kind = path.split("/")[-1]
                return {
                    kind: [
                        {
                            "t": f"{day}T13:30:0{n}Z",
                            "x": "Q",
                            "i": n,
                            "p": 10,
                            "s": 1,
                            "bp": 9.99,
                            "ap": 10,
                            "bs": 2,
                            "as": 2,
                        }
                        for n in range(4)
                    ]
                }

            with patch("alpaca_adapter.cli.Transport") as transport:
                transport.return_value.feed = "iex"
                transport.return_value.request = AsyncMock(side_effect=request)
                self.assertEqual((await dispatch(args))["partitions"], 4)
            args.command = "replay"
            await dispatch(args)
            args.manifest = args.output / "manifest.json"
            self.assertEqual(len(json.loads(args.manifest.read_text())["inputs"]), 4)
            args.output = root / "second"
            await dispatch(args)
            self.assertEqual(
                args.manifest.read_bytes(), (args.output / "manifest.json").read_bytes()
            )
            self.assertTrue((args.output / "account.csv").exists())
            args.manifest = None
            observed = []

            def probe(settings, factory):
                strategy = BarProbe(StrategyConfig())
                strategy.observed = observed
                return strategy

            args.output = root / "threshold"
            with patch("alpaca_adapter.cli.component", probe):
                await dispatch(args)
            self.assertEqual(len(observed), 4)
            self.assertEqual(len(pd.read_csv(args.output / "fills.csv")), 2)
            for bars in ("2-VOLUME", "20-VALUE", "1-MINUTE"):
                args.bars = bars
                args.output = root / bars
                await dispatch(args)
                self.assertTrue((args.output / "manifest.json").exists())
            args.manifest = root / "first" / "manifest.json"
            args.bars = "4-TICK"
            args.output = root / "changed"
            with self.assertRaisesRegex(ValueError, "Snapshot configuration"):
                await dispatch(args)
