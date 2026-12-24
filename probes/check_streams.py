"""Opt-in paper connectivity check. Drop both sockets without touching orders."""

import asyncio

from alpaca_adapter.history import history
from alpaca_adapter.transport import Streaming, Transport


class Check(Streaming):
    def __init__(self):
        self.api = Transport()
        self.restored = asyncio.Event()

    def create_task(self, coro, name):
        return asyncio.create_task(coro, name=name)

    async def consume(self, message):
        if self.is_data:
            for row in message:
                if row.get("T") == "subscription" and "MU" in row.get("quotes", []):
                    self.restored.set()

    async def restore(self):
        if self.is_data:
            await self.ws.send('{"action":"subscribe","quotes":["MU"]}')
        else:
            self.restored.set()

    async def run(self, data):
        await self.start_stream(data)
        try:
            old = self.ws
            old.transport.abort()
            await asyncio.wait_for(self.restored.wait(), 20)
            if self.ws is old or not self.ready:
                raise RuntimeError("Stream not restored")
            print("Recovered", "IEX subscription" if data else "paper trade updates")
        finally:
            await self._disconnect()


async def main():
    await asyncio.gather(Check().run(True), Check().run(False))
    api = Transport()
    for kind in ("quotes", "trades", "bars"):
        rows = await history(
            api, "MU", kind, "2026-10-01", "2026-10-02", limit=5, frame="1Min"
        )
        if len(rows) != 5:
            raise RuntimeError(kind)
        print("Fetched", len(rows), kind)


if __name__ == "__main__":
    asyncio.run(main())
