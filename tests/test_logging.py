"""Failures must explain themselves, and keys must never reach a log."""

import asyncio
import io
import json
import logging
import os
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.error import HTTPError

import websockets

from alpaca_adapter.health import Health
from alpaca_adapter.transport import Streaming, Transport
from tests.fixtures import ROW, execution, market

REFUSAL = b'{"code":40310000,"message":"insufficient\\nbuying power"}'


def refused(body=REFUSAL):
    return HTTPError("", 403, "Forbidden", {}, io.BytesIO(body))


class Logging(IsolatedAsyncioTestCase):
    def setUp(self):
        keys = {"ALPACA_PAPER_API_KEY": "k-1234", "ALPACA_PAPER_API_SECRET": "s-5678"}
        with patch.dict(os.environ, keys, clear=True):
            self.api = Transport()
        self.api.health = Health(True, 60)

    async def test_keys_stay_out_of_debug_logs(self):
        async def broker(ws):
            await ws.recv()
            await ws.send(json.dumps({"data": {"status": "authorized"}}))
            await ws.recv()
            await ws.send(json.dumps({"data": {"streams": ["trade_updates"]}}))
            await ws.wait_closed()

        with self.assertLogs(level="DEBUG") as logs:
            logging.getLogger("application").debug("DEBUG is on")
            async with websockets.serve(
                broker, "127.0.0.1", 0, logger=logging.getLogger("fake")
            ) as server:
                logging.getLogger("fake").setLevel(logging.ERROR)
                port = server.sockets[0].getsockname()[1]
                self.api.orders_ws = f"ws://127.0.0.1:{port}"
                ws = await self.api.stream(False)
                await ws.close()
        text = "\n".join(logs.output)
        self.assertNotIn("k-1234", text)
        self.assertNotIn("s-5678", text)

    async def test_refused_login_is_an_error_and_keeps_retrying(self):
        s = Streaming()
        s.api, s.is_data = self.api, False
        s.ws = MagicMock(close=AsyncMock())
        s.api.stream = AsyncMock(
            side_effect=[PermissionError("Broker authentication failed")] * 2
            + [asyncio.CancelledError()]
        )
        with (
            patch("alpaca_adapter.transport.asyncio.sleep", new_callable=AsyncMock),
            self.assertLogs("alpaca_adapter.transport") as logs,
            self.assertRaises(asyncio.CancelledError),
        ):
            await s.read_loop()
        errors = [r for r in logs.records if r.levelno == logging.ERROR]
        self.assertEqual(len(errors), 2)
        self.assertIn("authentication failed", errors[0].getMessage())
        self.assertEqual(s.api.health.counts["reconnect_failures_total"], 2)

    async def test_broker_explanation_survives(self):
        with (
            patch("alpaca_adapter.transport.throttle", new_callable=AsyncMock),
            patch("alpaca_adapter.transport.build_opener") as opener,
        ):
            for body, expected in (
                (REFUSAL, "insufficient buying power"),
                (b"<html>oops</html>", "<html>oops</html>"),
                (b"[]", "[]"),
                (b"", "Forbidden"),
            ):
                opener.return_value.open.side_effect = refused(body)
                with self.assertRaises(HTTPError) as caught:
                    await self.api.request("/orders", "POST", {})
                self.assertEqual(caught.exception.msg, expected)

    async def test_read_retries_are_logged_without_query(self):
        with (
            patch("alpaca_adapter.transport.throttle", new_callable=AsyncMock),
            patch("alpaca_adapter.transport.asyncio.sleep", new_callable=AsyncMock),
            patch.object(self.api, "_request", side_effect=TimeoutError()),
            self.assertLogs("alpaca_adapter.transport") as logs,
            self.assertRaises(TimeoutError),
        ):
            await self.api.request("/account", after="x")
        self.assertEqual(len(logs.output), 2)
        self.assertIn("GET /account failed: TimeoutError", logs.output[0])

    async def test_uncertain_order_is_logged(self):
        c = execution()
        c.orders.local = {}
        body = {"client_order_id": "order-1", "symbol": "MU", "qty": "2"}
        c.api.request.side_effect = [TimeoutError(), ROW]
        c.update = AsyncMock()
        with self.assertLogs("alpaca_adapter.commands") as logs:
            await c.post_reserved(market(), body, "order-1")
        self.assertIn("not confirmed (TimeoutError)", logs.output[0])
        self.assertIn("found at Alpaca as new", logs.output[1])

    async def test_unresolved_order_and_denial_cause(self):
        c = execution()
        c.orders.local = {}
        c.preflight.side_effect = TimeoutError()
        command = MagicMock(order=market(), position_id=None)
        await c._submit_order(command)
        reason = c.generate_order_denied.call_args.args[1]
        self.assertEqual(reason, "Cannot verify broker state: TimeoutError")

        c.preflight.side_effect = None
        c.api.request.side_effect = [TimeoutError(), ConnectionError("reset")]
        with (
            self.assertLogs("alpaca_adapter.commands", "ERROR") as logs,
            self.assertRaises(ConnectionError),
        ):
            await c._submit_order(command)
        self.assertIn("unresolved (ConnectionError: reset)", logs.output[0])
        self.assertIn("order-1", c.orders.inherited)
