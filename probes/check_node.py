"""Read-only paper node check for candidate NautilusTrader releases."""

import asyncio
from datetime import UTC, datetime, timedelta

from nautilus_trader.model import BarType
from nautilus_trader.trading import Strategy, StrategyConfig

from alpaca_adapter import paper_node
from alpaca_adapter.primitives import iid


class CheckNode(Strategy):
    def on_start(self):
        if self.cache.instrument(iid("MU")) is None:
            raise RuntimeError("Instrument missing from native cache")
        self.request_bars(
            BarType.from_str("MU.ALPACA-1-DAY-LAST-EXTERNAL"),
            start=datetime.now(UTC) - timedelta(days=12),
        )

    def on_historical_bars(self, bars):
        self.received.extend(bars)
        self.shutdown.stop()


async def main():
    node = paper_node(["MU", "DELL", "TSLA", "NVDA"], trader_id="CHECK-001")
    check = CheckNode(StrategyConfig())
    received = []
    handle = node.handle()
    check.received = received
    check.shutdown = handle
    node.add_strategy(check)
    deadline = asyncio.get_running_loop().call_later(30, handle.stop)
    try:
        await node.run_async()
    finally:
        deadline.cancel()
    if not received:
        raise RuntimeError("No historical bars received")
    print("Read-only paper check passed:", len(received), "bars")


if __name__ == "__main__":
    asyncio.run(main())
