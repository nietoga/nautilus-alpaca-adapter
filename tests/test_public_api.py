"""Exercise the documented entry points without opening a broker connection."""

import os
from tempfile import TemporaryDirectory
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, patch

from alpaca_adapter import Settings, alpaca_node, paper_node
from alpaca_adapter.history import daily_history
from alpaca_adapter.transport import credentials


class PublicAPI(IsolatedAsyncioTestCase):
    def test_paper_helper_forwards_strategy_and_ticks(self):
        strategy = object()
        with patch("alpaca_adapter.bootstrap.build_node") as build:
            node = paper_node(
                ["MU"], strategies=(strategy,), feed="sip", tick_sizes={"MU": "0.005"}
            )
        self.assertIs(node, build.return_value)
        args = build.call_args.kwargs
        self.assertEqual(
            args["settings"], Settings(mode="paper", symbols=("MU",), feed="sip")
        )
        self.assertEqual(args["strategies"], (strategy,))
        self.assertEqual(args["tick_sizes"], {"MU": "0.005"})
        self.assertFalse(args["allow_live"])

    def test_ambiguous_settings_fail_before_connection(self):
        with self.assertRaises(TypeError):
            alpaca_node("MU")
        with self.assertRaises(ValueError):
            alpaca_node(["MU"], settings=Settings(mode="paper"), feed="sip")
        with self.assertRaises(ValueError):
            alpaca_node(["MU"], settings=Settings(mode="live"))
        with self.assertRaises(ValueError):
            Settings(mode="paper").build(tick_sizes={"AMD": "0.01"})
        with self.assertRaises(ValueError):
            Settings(mode="backtest").build(allow_live=True)

    def test_credential_scope(self):
        with patch.dict(
            os.environ,
            {"ALPACA_API_KEY": "fixture", "ALPACA_API_SECRET": "fixture"},
            clear=True,
        ):
            for mode in ("paper", "live"):
                with self.assertRaises(KeyError):
                    credentials(mode)

    async def test_separate_daily_feeds(self):
        day = "2025-01-03"
        calendar = [{"date": day, "close": "16:00"}]
        bar = {"t": day + "T05:00:00Z", "o": 100, "h": 101, "l": 99, "c": 100, "v": 50}
        with (
            TemporaryDirectory() as tmp,
            patch("alpaca_adapter.transport.Transport") as client,
        ):
            request = client.return_value.request = AsyncMock(
                side_effect=[
                    calendar,
                    {"bars": [bar]},
                    calendar,
                    {"bars": [dict(bar, c=101)]},
                ]
            )
            iex = await daily_history(["MU"], day, day, tmp)
            with self.assertRaises(FileNotFoundError):
                await daily_history(["MU"], day, day, tmp, feed="sip", offline=True)
            sip = await daily_history(["MU"], day, day, tmp, feed="sip")
            self.assertNotEqual(iex["MU"][0].close, sip["MU"][0].close)
            self.assertEqual(request.await_args.kwargs["feed"], "sip")
            self.assertEqual(
                iex, await daily_history(["MU"], day, day, tmp, offline=True)
            )
            self.assertEqual(
                sip,
                await daily_history(["MU"], day, day, tmp, feed="sip", offline=True),
            )
