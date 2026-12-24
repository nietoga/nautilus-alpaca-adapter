"""Local operational status. Never expose account data, symbols or credentials."""

import asyncio
import json
import logging
import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class Health:
    broker: bool
    stale_seconds: int
    data: bool = False
    orders: bool = False
    pending: bool = False
    subscriptions: set = field(default_factory=set)
    confirmed: set = field(default_factory=set)
    last: dict = field(default_factory=dict)
    halted: set = field(default_factory=set)
    counts: Counter = field(default_factory=Counter)
    paused: Path | None = None
    exposure_mismatch: bool = False

    def stale(self):
        now = time.time()
        return {
            key
            for key in self.subscriptions
            if key[0] != "statuses"
            and not -2 <= now - self.last.get(key, 0) <= self.stale_seconds
        }

    def status(self):
        stale = self.stale()
        ready = (
            self.data
            and (self.orders or not self.broker)
            and not self.pending
            and not self.exposure_mismatch
            and self.confirmed == self.subscriptions
            and not stale
            and not self.halted
            and not (self.paused and self.paused.exists())
        )
        return {
            "ready": bool(ready),
            "data_connected": self.data,
            "orders_connected": self.orders,
            "stale": len(stale),
            "halted": len(self.halted),
            "unresolved": self.pending,
            "exposure_mismatch": self.exposure_mismatch,
            "paused": bool(self.paused and self.paused.exists()),
            **self.counts,
        }

    async def serve(self, port):
        async def respond(reader, writer):
            try:
                line = await asyncio.wait_for(reader.readline(), 3)
                route = line.split()[1] if len(line.split()) == 3 else b""
                status = self.status()
                code = "200 OK"
                kind = "application/json"
                body = json.dumps(status)
                if route == b"/ready" and not status["ready"]:
                    code = "503 Service Unavailable"
                elif route == b"/metrics":
                    kind = "text/plain"
                    body = "".join(
                        f"alpaca_{key} {int(value)}\n" for key, value in status.items()
                    )
                elif route == b"/":
                    kind = "text/html"
                    body = (
                        '<meta http-equiv="refresh" content="5"><title>Trading infrastructure</title><h1>Trading infrastructure</h1><pre>'
                        + json.dumps(status, indent=2)
                        + "</pre>"
                    )
                elif route not in (b"/health", b"/ready"):
                    code = "404 Not Found"
                    body = "{}"
                writer.write(
                    f"HTTP/1.1 {code}\r\nConnection: close\r\nContent-Type: {kind}\r\nContent-Length: {len(body)}\r\n\r\n{body}".encode()
                )
                await writer.drain()
            except TimeoutError, ConnectionError, ValueError:
                pass
            finally:
                writer.close()

        return await asyncio.start_server(respond, "127.0.0.1", port)

    async def monitor(self, alerts=None):
        previous = None
        while True:
            status = self.status()
            if status["ready"] != previous:
                previous = status["ready"]
                logging.getLogger(__name__).log(
                    logging.INFO if previous else logging.WARNING,
                    json.dumps({"event": "readiness", **status}),
                )
            if alerts:
                await alerts.poll(self, time.monotonic())
            await asyncio.sleep(1)
