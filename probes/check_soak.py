"""Bounded, read-only Alpaca paper and IEX connectivity soak."""

import argparse
import asyncio
import json
import time

from alpaca_adapter.transport import Transport

from .check_streams import Check


class Monitor(Check):
    def __init__(self):
        super().__init__()
        self.api = Transport("paper", read_only=True)
        self.reconnects = self.quotes = 0

    async def consume(self, message):
        await super().consume(message)
        if self.is_data:
            self.quotes += sum(row.get("T") == "q" for row in message)

    async def restore(self):
        self.reconnects += 1
        await super().restore()

    async def interrupt(self):
        self.restored.clear()
        self.ws.transport.abort()
        await asyncio.wait_for(self.restored.wait(), 20)


async def soak(seconds, require_open):
    data, orders = Monitor(), Monitor()
    started = []
    samples = opened = 0
    interrupted = False
    before = 0
    try:
        for stream in (data, orders):
            await stream.start_stream(stream is data)
            started.append(stream)
        await data.restore()
        data.reconnects = 0
        await asyncio.wait_for(data.restored.wait(), 20)
        start = time.monotonic()
        while True:
            clock, account = await asyncio.gather(
                orders.api.request("/clock"), orders.api.request("/account")
            )
            if account["status"] != "ACTIVE" or any(
                s.reader.done() or not s.ready for s in started
            ):
                raise RuntimeError("Paper account or stream unavailable")
            samples += 1
            opened += int(clock["is_open"])
            elapsed = time.monotonic() - start
            if not interrupted and elapsed >= seconds / 2:
                before = data.quotes
                await asyncio.gather(*(s.interrupt() for s in started))
                interrupted = True
                continue
            if elapsed >= seconds:
                break
            await asyncio.sleep(min(10, seconds - elapsed))
        print(
            json.dumps(
                {
                    "timestamp": clock["timestamp"],
                    "elapsed_seconds": round(elapsed, 2),
                    "samples": samples,
                    "open_samples": opened,
                    "quotes_before": before,
                    "quotes_after": data.quotes - before,
                    "data_reconnects": data.reconnects,
                    "paper_reconnects": orders.reconnects,
                }
            )
        )
        if any(s.reconnects != 1 for s in started):
            raise RuntimeError("Unexpected stream reconnect count")
        if require_open and (opened != samples or not before or data.quotes == before):
            raise RuntimeError("Regular session with quote traffic required")
    finally:
        await asyncio.gather(*(s._disconnect() for s in started))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=300)
    parser.add_argument("--require-open", action="store_true")
    args = parser.parse_args()
    if args.seconds < 30:
        parser.error("Use at least 30 seconds")
    asyncio.run(soak(args.seconds, args.require_open))
