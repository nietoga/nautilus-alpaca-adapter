"""Offline administration using a temporary state directory."""

import json
import sys
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, Mock, patch

from alpaca_adapter import cli
from alpaca_adapter.config import Settings
from alpaca_adapter.journal import Journal
from alpaca_adapter.operations import actions, inspect_account


class Admin(IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.config = self.root / "account.toml"
        self.config.write_text('mode="paper"\nsymbols=["MU"]')
        self.args = SimpleNamespace(
            command="inspect",
            config=self.config,
            start="2025-01-01",
            end="2025-01-02",
            profiles=None,
            output=self.root / "out",
            allow_live=False,
            confirm_cancel=False,
            opening_cash=None,
            max_age_seconds=120,
            root=self.root,
            kinds=["trades"],
            refresh=False,
        )
        self.api = Mock(mode="paper", request=AsyncMock())
        self.account = {
            "id": "account",
            "status": "ACTIVE",
            "currency": "USD",
            "cash": "100",
            "trading_blocked": False,
        }
        j = Journal("paper", "account", self.root)
        for name, value in (
            ("cli.Transport", Mock(return_value=self.api)),
            ("cli.STATE", self.root),
            ("operations.Journal", Mock(return_value=j)),
        ):
            self.enterContext(patch("alpaca_adapter." + name, value))

    async def command(self, name, *responses):
        self.args.command = name
        self.api.request.side_effect = responses
        return await cli.dispatch(self.args)

    async def test_inspection_and_journal(self):
        clock = {"timestamp": datetime.now(UTC).isoformat(), "is_open": True}
        report = await self.command("inspect", self.account, clock, [], [])
        self.assertTrue(report["open"])
        self.api.request.side_effect = [
            self.account,
            dict(clock, timestamp="2020-01-01"),
            [],
            [],
        ]
        with self.assertRaises(RuntimeError):
            await inspect_account(self.api)
        self.assertTrue(
            (await self.command("allocations", self.account, []))["matched"]
        )
        self.assertEqual(await self.command("activities", self.account, []), {})
        self.args.opening_cash = "100"
        self.assertTrue(
            (await self.command("audit", self.account, [], self.account))["matched"]
        )
        self.assertTrue((await self.command("pause"))["paused"])
        self.assertEqual(
            (await self.command("backup"))["backup"], str(self.args.output)
        )
        self.assertTrue(self.args.output.exists())
        self.args.start = None
        for name in ("audit", "sync"):
            with self.assertRaises(ValueError):
                await self.command(name)

    async def test_order_write_guards(self):
        self.config.write_text('mode="live"\nsymbols=["MU"]')
        for confirm, live in ((False, False), (True, False), (False, True)):
            self.args.confirm_cancel = confirm
            self.args.allow_live = live
            with self.assertRaises(ValueError):
                await self.command("cancel")
        self.api.request.assert_not_awaited()
        self.config.write_text('mode="paper"\nsymbols=["MU"]')
        self.args.confirm_cancel = True
        self.assertEqual(await self.command("cancel", self.account, []), {"checked": 0})
        self.config.write_text('mode="sandbox"\nsymbols=["MU"]')
        with self.assertRaises(ValueError):
            await self.command("inspect")
        self.args.profiles = [self.config]
        with self.assertRaises(ValueError):
            await self.command("run")
        with self.assertRaises(ValueError):
            await self.command("replay")

    async def test_download_actions_and_pagination(self):
        first = {
            "corporate_actions": {"cash_dividends": [{"id": "a", "symbol": "MU"}]},
            "next_page_token": "next",
        }
        result = await self.command("actions", first, {"corporate_actions": {}})
        self.assertEqual(result["events"], 1)
        self.assertEqual(
            json.loads(self.args.output.read_text())[0]["kind"], "cash_dividends"
        )
        self.api.request.side_effect = [first, first]
        with self.assertRaises(RuntimeError):
            await actions(self.api, ["MU"], "a", "b", self.args.output)
        with patch(
            "alpaca_adapter.cli.Catalog.sync", AsyncMock(return_value=[{"rows": 3}])
        ):
            self.assertEqual((await self.command("sync"))["rows"], 3)

    async def test_runner_cleanup(self):
        node = Mock(run_async=AsyncMock())
        loop = Mock()
        args = SimpleNamespace(factory=None, port=0, allow_live=False)
        with (
            patch.object(Settings, "build", return_value=node),
            patch("alpaca_adapter.cli.component"),
            patch("alpaca_adapter.cli.asyncio.get_running_loop", return_value=loop),
            patch(
                "alpaca_adapter.cli.Health.serve", AsyncMock(return_value=AsyncMock())
            ),
            patch("alpaca_adapter.cli.Alerts"),
        ):
            await cli.run(Settings(), args)
            node.run_async.assert_awaited_once()
            self.assertEqual(loop.remove_signal_handler.call_count, 2)
        with self.assertRaises(ValueError):
            await cli.run(Settings(mode="backtest"), args)


class Entrypoint(TestCase):
    def test_result_and_exit_code(self):
        with (
            patch("alpaca_adapter.cli.logging.basicConfig"),
            patch.object(sys, "argv", ["adapter", "inspect"]),
            patch(
                "alpaca_adapter.cli.dispatch",
                AsyncMock(return_value={"matched": False}),
            ),
            patch("builtins.print") as output,
            self.assertRaises(SystemExit) as error,
        ):
            cli.main()
        self.assertEqual(error.exception.code, 1)
        output.assert_called_once_with('{"matched": false}')
