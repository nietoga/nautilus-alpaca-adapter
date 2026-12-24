"""Exercise a simulated order with a read-only paper data connection."""

import asyncio

from nautilus_trader.model import OrderSide
from nautilus_trader.trading import Strategy, StrategyConfig

from alpaca_adapter.config import Settings
from alpaca_adapter.primitives import iid, price, qty


class Probe(Strategy):
    def on_start(self):
        self.subscribe_quotes(iid("MU"))
        self.submit_order(
            self.order_factory.limit(iid("MU"), OrderSide.BUY, qty(1), price("1.00"))
        )

    def on_order_accepted(self, event):
        self.events.append("accepted")
        self.cancel_order(event.client_order_id)

    def on_order_canceled(self, event):
        self.events.append("canceled")
        self.stop_handle.stop()


async def main():
    node = Settings().build()
    probe = Probe(StrategyConfig())
    probe.stop_handle = node.handle()
    events = []
    probe.events = events
    node.add_strategy(probe)
    timer = asyncio.get_running_loop().call_later(25, probe.stop_handle.stop)
    try:
        await node.run_async()
    finally:
        timer.cancel()
    if events != ["accepted", "canceled"]:
        raise RuntimeError(f"Sandbox order lifecycle failed {events}")
    print("Sandbox accepted and canceled one simulated limit order")


if __name__ == "__main__":
    asyncio.run(main())
