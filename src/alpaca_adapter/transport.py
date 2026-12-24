"""Explicit account routing and IEX data. Credentials never enter Nautilus configs."""

import asyncio
import json
import logging
import os
import time
from collections import deque
from collections.abc import Coroutine
from contextlib import nullcontext
from http.client import HTTPException
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener
from weakref import WeakKeyDictionary

import websockets

from .ports import BrokerPort, SubmissionPaused
from .primitives import describe

PAPER = "https://paper-api.alpaca.markets/v2"
DATA = "https://data.alpaca.markets/v2"
ORDERS_WS = "wss://paper-api.alpaca.markets/stream"
DATA_WS = "wss://stream.data.alpaca.markets/v2/iex"


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def endpoints(mode):
    if mode == "paper":
        return PAPER, ORDERS_WS
    if mode == "live":
        return "https://api.alpaca.markets/v2", "wss://api.alpaca.markets/stream"
    raise ValueError("Choose paper or live")


def credentials(mode="paper"):
    endpoints(mode)
    prefix = f"ALPACA_{mode.upper()}_API_"
    files = [os.environ.get(prefix + suffix + "_FILE") for suffix in ("KEY", "SECRET")]
    if any(files):
        if not all(files):
            raise ValueError("Both credential files required")
        return tuple(Path(file).read_text().strip() for file in files if file)
    return os.environ[prefix + "KEY"], os.environ[prefix + "SECRET"]


_windows: WeakKeyDictionary[asyncio.AbstractEventLoop, dict[str, deque[float]]] = (
    WeakKeyDictionary()
)
log = logging.getLogger(__name__)
# The websockets library logs whole messages at DEBUG, including the login with
# both keys. This logger never goes below INFO, whatever the application sets.
socket_log = logging.getLogger(__name__ + ".socket")
socket_log.setLevel(logging.INFO)


def broker_message(exc):
    """Read Alpaca's explanation for a refused request, on one bounded line."""
    try:
        text = exc.read().decode("utf-8", "replace")
    except AttributeError, KeyError, OSError, HTTPException, ValueError:
        return exc.msg
    try:
        text = json.loads(text)["message"]
    except KeyError, TypeError, ValueError:
        pass
    return " ".join(str(text).split())[:200] or exc.msg


# Alpaca allows 200 trading requests per minute. Reads stop at READ_LIMIT so an
# order write, which can hold the lock that cancellations need, never waits for
# capacity spent on reads.
READ_LIMIT = 180
WRITE_LIMIT = 195


async def throttle(host, limit=READ_LIMIT):
    """Share a conservative rolling REST budget per event loop and endpoint."""
    loop = asyncio.get_running_loop()
    times = _windows.setdefault(loop, {}).setdefault(host, deque())
    while True:
        now = loop.time()
        while times and times[0] <= now - 60:
            times.popleft()
        if len(times) < limit:
            times.append(now)
            return
        await asyncio.sleep(max(0, times[0] + 60 - now))


class Transport:
    def __init__(self, mode="paper", *, feed="iex", read_only=False, allow_live=False):
        if feed not in ("iex", "sip"):
            raise ValueError("Invalid feed")
        self.feed = feed
        self.read_only = read_only or (mode == "live" and allow_live is not True)
        self.pool = asyncio.Semaphore(6)
        self.health = None
        self.write_guard = None
        self.stop_file = None
        self.mode = mode
        self.base, self.orders_ws = endpoints(mode)
        self.key, self.secret = credentials(mode)
        if not self.key or not self.secret:
            raise ValueError("Missing Alpaca credentials")

    def _request(self, path, method, body, data):
        headers = {
            "APCA-API-KEY-ID": self.key,
            "APCA-API-SECRET-KEY": self.secret,
            "Content-Type": "application/json",
        }
        request = Request(
            (
                DATA[:-2] + "v1"
                if data and path.startswith("/corporate-actions?")
                else DATA
                if data
                else self.base
            )
            + path,
            method=method,
            headers=headers,
            data=None if body is None else json.dumps(body).encode(),
        )
        if method in ("POST", "PATCH") and self.stop_file and self.stop_file.exists():
            raise SubmissionPaused
        try:
            with build_opener(NoRedirect()).open(request, timeout=10) as response:
                return json.loads(response.read() or b"null")
        except HTTPError as exc:
            exc.msg = broker_message(exc)
            raise
        except (HTTPException, ValueError) as exc:
            # A truncated or malformed reply leaves the outcome unknown, exactly
            # like a dropped connection. Callers already recover from those.
            raise ConnectionError("Damaged Alpaca response") from exc

    async def request(self, path, method="GET", body=None, *, data=False, **query):
        if (self.read_only or data) and method != "GET":
            raise PermissionError("Read-only client")
        route = path.partition("?")[0]
        if query:
            path += "?" + urlencode({k: v for k, v in query.items() if v is not None})
        for attempt in range(3):
            await throttle(
                DATA if data else self.base,
                READ_LIMIT if method == "GET" else WRITE_LIMIT,
            )
            try:
                async with self.pool if method == "GET" else nullcontext():
                    if (
                        method in ("POST", "PATCH")
                        and self.write_guard
                        and self.write_guard()
                    ):
                        raise SubmissionPaused
                    started = time.monotonic()
                    result = await asyncio.to_thread(
                        self._request, path, method, body, data
                    )
                    if self.health:
                        self.health.counts["requests_total"] += 1
                        self.health.counts["last_request_ms"] = round(
                            1000 * (time.monotonic() - started)
                        )
                    return result
            except HTTPError as exc:
                if (
                    method != "GET"
                    or attempt == 2
                    or exc.code not in (429, 500, 502, 503, 504)
                ):
                    raise
                exc.close()
                retry = exc.headers.get("Retry-After", "") if exc.headers else ""
                delay = max(2**attempt, int(retry) if retry.isdecimal() else 0)
                log.warning(
                    "Alpaca GET %s failed: %s. Retrying in %ss", route, exc, delay
                )
                await asyncio.sleep(delay)
            except (OSError, TimeoutError) as exc:
                if method != "GET" or attempt == 2:
                    raise
                log.warning(
                    "Alpaca GET %s failed: %s. Retrying in %ss",
                    route,
                    describe(exc),
                    2**attempt,
                )
                await asyncio.sleep(2**attempt)

    async def stream(self, data):
        ws = await websockets.connect(
            DATA_WS.removesuffix("iex") + self.feed if data else self.orders_ws,
            open_timeout=8,
            close_timeout=2,
            logger=socket_log,
        )
        try:
            async with asyncio.timeout(10):
                if data:
                    await ws.recv()
                await ws.send(
                    json.dumps(
                        {"action": "auth", "key": self.key, "secret": self.secret}
                    )
                )
                auth = json.loads(await ws.recv())
                if data:
                    if auth[0].get("msg") != "authenticated":
                        raise PermissionError("Data authentication failed")
                else:
                    if auth.get("data", {}).get("status") != "authorized":
                        raise PermissionError("Broker authentication failed")
                    await ws.send(
                        json.dumps(
                            {"action": "listen", "data": {"streams": ["trade_updates"]}}
                        )
                    )
                    if (
                        "trade_updates"
                        not in json.loads(await ws.recv())["data"]["streams"]
                    ):
                        raise RuntimeError("Missing trade_updates subscription")
            return ws
        except BaseException:
            await ws.close()
            raise


class Streaming:
    api: BrokerPort

    if TYPE_CHECKING:
        # Provided by the owning Nautilus client and the concrete adapter.
        def create_task(
            self, coroutine: Coroutine[object, object, object], name: str = "background"
        ) -> asyncio.Task[object]: ...
        async def consume(self, message) -> None: ...
        async def restore(self) -> None: ...

    def connected(self, value):
        health = getattr(self.api, "health", None)
        if health:
            if self.is_data:
                health.data = value
                if not value:
                    health.last.clear()
                    health.confirmed.clear()
            else:
                health.orders = value

    async def start_stream(self, data):
        self.is_data = data
        self.ws = await self.api.stream(data)
        self.ready = True
        self.connected(True)
        self.reader = self.create_task(self.read_loop(), "alpaca-stream")

    async def read_loop(self):
        name = "data" if self.is_data else "orders"
        while True:
            cause = "closed by Alpaca"
            try:
                async for message in self.ws:
                    await self.consume(json.loads(message))
            except (websockets.WebSocketException, OSError, TimeoutError) as exc:
                cause = describe(exc)
            except Exception:
                if self.api.health:
                    self.api.health.counts["stream_errors_total"] += 1
                log.exception("Alpaca %s stream stopped after processing error", name)
                raise
            finally:
                self.connected(False)
                self.ready = False
                await self.ws.close()
            if self.api.health:
                self.api.health.counts["disconnects_total"] += 1
            log.warning("Alpaca %s stream disconnected: %s", name, cause)
            delay = 1
            while True:
                await asyncio.sleep(delay)
                try:
                    self.ws = await self.api.stream(self.is_data)
                    await self.restore()
                    self.ready = True
                    self.connected(True)
                    if self.api.health:
                        self.api.health.counts["reconnects_total"] += 1
                    log.info("Alpaca %s stream restored", name)
                    break
                except (websockets.WebSocketException, OSError, TimeoutError) as exc:
                    await self.ws.close()
                    delay = min(30, delay * 2)
                    if self.api.health:
                        self.api.health.counts["reconnect_failures_total"] += 1
                    # A refused login needs a person. Waiting will not fix it.
                    log.log(
                        logging.ERROR
                        if isinstance(exc, PermissionError)
                        else logging.WARNING,
                        "Alpaca %s stream reconnect failed: %s. Retrying in %ss",
                        name,
                        describe(exc),
                        delay,
                    )
                except Exception:
                    await self.ws.close()
                    if self.api.health:
                        self.api.health.counts["stream_errors_total"] += 1
                    log.exception("Alpaca %s stream could not be restored", name)
                    raise

    async def _disconnect(self):
        self.connected(False)
        self.reader.cancel()
        await asyncio.gather(self.reader, return_exceptions=True)
        await self.ws.close()
