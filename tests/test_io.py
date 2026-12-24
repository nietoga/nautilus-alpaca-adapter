"""Protocol failure and reconnect cases without broker credentials."""

import asyncio
import json
import os
from http.client import IncompleteRead
from types import SimpleNamespace as NS
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, MagicMock, Mock, patch
from urllib.error import HTTPError

from nautilus_trader.core import UUID4
from nautilus_trader.model import BarType, ClientId

from alpaca_adapter.data import AlpacaData, iid
from alpaca_adapter.health import Health
from alpaca_adapter.transport import (
    Streaming,
    SubmissionPaused,
    Transport,
    throttle,
)
from tests.fixtures import TIME


class Connections(IsolatedAsyncioTestCase):
    def setUp(self):
        with patch.dict(
            os.environ,
            {"ALPACA_PAPER_API_KEY": "fixture", "ALPACA_PAPER_API_SECRET": "fixture"},
            clear=True,
        ):
            self.api = Transport()
        self.api.health = Health(True, 60)

    async def test_only_reads_retry(self):
        a = self.api
        with (
            patch(
                "alpaca_adapter.transport.asyncio.sleep", new_callable=AsyncMock
            ) as delay,
            patch("alpaca_adapter.transport.throttle", new_callable=AsyncMock),
        ):
            a._request = Mock(
                side_effect=[
                    HTTPError("", 429, "limit", {"Retry-After": "4"}, None),
                    TimeoutError(),
                    {"ok": 1},
                ]
            )
            self.assertEqual(await a.request("/orders", limit=1), {"ok": 1})
            self.assertEqual([c.args[0] for c in delay.await_args_list], [4, 2])
            for method in ("POST", "PATCH", "DELETE"):
                for error in (TimeoutError(), HTTPError("", 503, "error", {}, None)):
                    a._request = Mock(side_effect=error)
                    with self.assertRaises(OSError):
                        await a.request("/orders", method)
                    a._request.assert_called_once()
                    if isinstance(error, HTTPError):
                        error.close()
            a.read_only = True
            with self.assertRaises(PermissionError):
                await a.request("/orders", "DELETE")

    async def test_worker_stop_guard_and_endpoint(self):
        self.api.stop_file = Mock()
        self.api.stop_file.exists.return_value = True
        with patch("alpaca_adapter.transport.build_opener") as opener:
            for method in ("POST", "PATCH"):
                with self.assertRaises(SubmissionPaused):
                    self.api._request("/orders", method, {}, False)
            opener.assert_not_called()
            response = opener.return_value.open.return_value.__enter__.return_value
            response.read.return_value = b""
            self.assertIsNone(self.api._request("/orders/1", "DELETE", None, False))
            response.read.return_value = b'{"corporate_actions":{}}'
            self.api._request("/corporate-actions?symbols=MU", "GET", None, True)
            self.assertIn(
                "/v1/corporate-actions?",
                opener.return_value.open.call_args.args[0].full_url,
            )

    async def test_authentication_failures_close_stream(self):
        for data, responses in (
            (True, ["[]", '[{"msg":"error"}]']),
            (False, ["{}"]),
            (False, ['{"data":{"status":"authorized"}}', '{"data":{"streams":[]}}']),
        ):
            ws = AsyncMock()
            ws.recv.side_effect = responses
            with (
                patch(
                    "alpaca_adapter.transport.websockets.connect",
                    AsyncMock(return_value=ws),
                ),
                self.assertRaises((RuntimeError, PermissionError)),
            ):
                await self.api.stream(data)
            ws.close.assert_awaited_once()

    async def test_reconnect_before_ready_and_fail_closed(self):
        s = Streaming()
        s.api = self.api
        s.is_data = True
        s.ready = True
        s.ws = MagicMock(close=AsyncMock())
        other = MagicMock(close=AsyncMock())
        other.__aiter__.return_value = ['{"event":"bad"}']
        s.api.stream = AsyncMock(side_effect=[TimeoutError(), other])
        s.consume = AsyncMock(side_effect=ValueError("malformed"))
        s.restore = AsyncMock()
        with (
            patch(
                "alpaca_adapter.transport.asyncio.sleep", new_callable=AsyncMock
            ) as delay,
            self.assertLogs("alpaca_adapter.transport"),
            self.assertRaises(ValueError),
        ):
            await s.read_loop()
        self.assertEqual([c.args[0] for c in delay.await_args_list], [1, 2])
        s.restore.assert_awaited_once()
        self.assertFalse(s.ready)
        self.assertEqual(s.api.health.counts["stream_errors_total"], 1)
        other.close.assert_awaited_once()

    async def test_damaged_responses_are_connection_errors(self):
        with (
            patch("alpaca_adapter.transport.asyncio.sleep", new_callable=AsyncMock),
            patch("alpaca_adapter.transport.throttle", new_callable=AsyncMock),
            patch("alpaca_adapter.transport.build_opener") as opener,
        ):
            read = opener.return_value.open.return_value.__enter__.return_value.read
            for damaged in (
                {"side_effect": IncompleteRead(b"")},
                {"return_value": b"{"},
            ):
                for method, attempts in (("GET", 3), ("POST", 1), ("DELETE", 1)):
                    with self.subTest(damaged=damaged, method=method):
                        read.reset_mock(side_effect=True, return_value=True)
                        read.configure_mock(**damaged)
                        with self.assertRaises(ConnectionError):
                            await self.api.request("/orders", method)
                        self.assertEqual(read.call_count, attempts)

    async def test_reconnect_survives_damaged_response(self):
        s = Streaming()
        s.api = self.api
        s.is_data = False
        s.ws = MagicMock(close=AsyncMock())
        s.api.stream = AsyncMock(return_value=MagicMock(close=AsyncMock()))
        restored = asyncio.Event()

        async def restore():
            await s.api.request("/account")
            restored.set()
            await asyncio.Event().wait()

        s.restore = restore
        sleep = asyncio.sleep
        with (
            patch("alpaca_adapter.transport.asyncio.sleep", lambda _: sleep(0)),
            patch("alpaca_adapter.transport.throttle", new_callable=AsyncMock),
            patch("alpaca_adapter.transport.build_opener") as opener,
            self.assertLogs("alpaca_adapter.transport"),
        ):
            read = opener.return_value.open.return_value.__enter__.return_value.read
            read.side_effect = [IncompleteRead(b"")] * 3 + [b"{}"]
            reader = asyncio.create_task(s.read_loop())
            waiter = asyncio.create_task(restored.wait())
            try:
                await asyncio.wait(
                    (reader, waiter), timeout=5, return_when=asyncio.FIRST_COMPLETED
                )
                self.assertTrue(restored.is_set())
                self.assertFalse(reader.done())
            finally:
                reader.cancel()
                waiter.cancel()
                await asyncio.gather(reader, waiter, return_exceptions=True)

    async def test_order_writes_bypass_exhausted_read_capacity(self):
        self.api._request = Mock(return_value={})
        for _ in range(180):
            await throttle(self.api.base)
        for _ in range(6):
            await self.api.pool.acquire()
        for method in ("DELETE", "POST", "PATCH"):
            async with asyncio.timeout(1):
                await self.api.request("/orders/1", method)
        self.assertEqual(self.api._request.call_count, 3)
        for _ in range(6):
            self.api.pool.release()
        with self.assertRaises(TimeoutError):
            async with asyncio.timeout(0.05):
                await self.api.request("/orders")
        # The reserve is bounded below the broker's own limit.
        for _ in range(12):
            await self.api.request("/orders/1", "DELETE")
        with self.assertRaises(TimeoutError):
            async with asyncio.timeout(0.05):
                await self.api.request("/orders/1", "DELETE")

    async def test_native_data_requests_and_subscriptions(self):
        c = object.__new__(AlpacaData)
        c.api = self.api
        c.client_id = ClientId("ALPACA")
        c.clock = Mock(timestamp_ns=Mock(return_value=10))
        c._handle_response = Mock()
        c.ws = AsyncMock()
        c.channels = {k: set() for k in ("quotes", "trades", "bars", "statuses")}
        c.bars = {}
        bt = BarType.from_str("MU.ALPACA-1-MINUTE-LAST-EXTERNAL")
        cmd = NS(
            instrument_ids=[iid("MU")],
            bar_types=[bt],
            instrument_id=iid("MU"),
            bar_type=bt,
            start=None,
            end=None,
            limit=1,
            request_id=UUID4(),
        )
        for kind in ("quotes", "trades", "bars"):
            await getattr(c, "_subscribe_" + kind)(cmd)
        await c.restore()
        self.assertEqual(json.loads(c.ws.send.await_args.args[0])["quotes"], ["MU"])
        for kind in ("quotes", "trades", "bars"):
            await getattr(c, "_unsubscribe_" + kind)(cmd)
        self.assertFalse(c.api.health.subscriptions)
        await c.consume([{"T": "s", "S": "MU", "sc": "H"}])
        self.assertIn("MU", self.api.health.halted)
        await c.consume([{"T": "s", "S": "MU", "sc": "T"}, {"T": "unknown"}])
        self.assertFalse(self.api.health.halted)
        with self.assertRaises(RuntimeError):
            await c.consume([{"T": "error", "msg": "limit"}])
        with self.assertRaises(ValueError):
            await c._subscribe_bars(
                NS(bar_types=[BarType.from_str("MU.ALPACA-1-DAY-LAST-EXTERNAL")])
            )
        c.api.request = AsyncMock(
            side_effect=[
                {"quotes": [{"t": TIME, "bp": 10, "ap": 11, "bs": 2, "as": 1}]},
                {"trades": [{"t": TIME, "p": 10, "s": 1, "i": 3}]},
                {"bars": [{"t": TIME, "o": 10, "h": 11, "l": 9, "c": 10, "v": 3}]},
            ]
        )
        for kind in ("quotes", "trades", "bars"):
            await getattr(c, "_request_" + kind)(cmd)
        self.assertEqual(c._handle_response.call_count, 3)

    async def test_operational_endpoints(self):
        h = self.api.health
        server = await h.serve(0)
        async with server:
            for route, status, token in (
                ("/ready", 503, "ready"),
                ("/metrics", 200, "alpaca_ready"),
                ("/", 200, "Trading infrastructure"),
                ("/unknown", 404, "{}"),
                ("/health", 200, "orders_connected"),
                ("/ready", 200, "ready"),
            ):
                if route == "/health":
                    h.data = h.orders = True
                reader, writer = await asyncio.open_connection(
                    "127.0.0.1", server.sockets[0].getsockname()[1]
                )
                writer.write(f"GET {route} HTTP/1.1\r\n\r\n".encode())
                response = (await reader.read()).decode()
                writer.close()
                await writer.wait_closed()
                self.assertIn(str(status), response.splitlines()[0])
                self.assertIn(token, response)
        alerts = AsyncMock()
        alerts.poll.side_effect = asyncio.CancelledError
        with self.assertRaises(asyncio.CancelledError):
            await h.monitor(alerts)
        alerts.poll.assert_awaited_once()
