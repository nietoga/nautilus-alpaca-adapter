"""Paper-only native replacement and bracket integration test."""

import argparse
import asyncio
from uuid import uuid4

from nautilus_trader.model import ClientOrderId, OrderSide, OrderType, TimeInForce
from nautilus_trader.trading import Strategy, StrategyConfig

from alpaca_adapter.config import Settings
from alpaca_adapter.health import Health
from alpaca_adapter.journal import Journal
from alpaca_adapter.operations import inspect_account
from alpaca_adapter.primitives import iid, price, qty
from alpaca_adapter.transport import Transport


class Check(Strategy):
    def on_start(self):
        self.subscribe_quotes(iid("AAPL"))

    def on_quote(self, quote):
        if (
            self.state_data
            or not self.health.status()["ready"]
            or float(str(quote.bid_price)) < 100
        ):
            return
        self.state_data.append("submitted")
        if self.kind == "bracket":
            orders = self.order_factory.bracket(
                iid("AAPL"),
                OrderSide.BUY,
                qty(1),
                entry_order_type=OrderType.LIMIT,
                entry_price=price("1.00"),
                entry_client_order_id=self.cid,
                tp_price=price("2.00"),
                sl_trigger_price=price("0.50"),
                tp_post_only=False,
                tp_reduce_only=False,
                sl_reduce_only=False,
            )
            self.submit_order_list(orders)
        else:
            self.submit_order(
                self.order_factory.limit(
                    iid("AAPL"),
                    OrderSide.BUY,
                    qty(1),
                    price("1.00"),
                    time_in_force=TimeInForce.DAY,
                    client_order_id=self.cid,
                )
            )

    def on_order_accepted(self, event):
        if event.client_order_id == self.cid:
            self.state_data.append("accepted")
            if self.kind != "replace":
                self.cancel_order(self.cid)
            else:
                self.modify_order(self.cid, price=price("1.01"))

    def on_order_updated(self, event):
        if event.client_order_id == self.cid and str(event.price) == "1.01":
            self.state_data.append("updated")
            self.cancel_order(self.cid)

    def on_order_canceled(self, event):
        self.state_data.append("canceled")
        if self.state_data.count("canceled") == (3 if self.kind == "bracket" else 1):
            self.shutdown.stop()

    def on_order_denied(self, event):
        self.shutdown.stop()

    def on_order_modify_rejected(self, event):
        self.shutdown.stop()


async def main(kind):
    api = Transport()
    state = await inspect_account(api)
    if not state["open"] or state["orders"] or state["positions"]:
        raise RuntimeError("Requires flat paper account during regular hours")
    journal = Journal("paper", (await api.request("/account"))["id"])
    if journal.pending() or journal.stop.exists():
        raise RuntimeError("Resolve outstanding orders first")
    cid = "native-" + uuid4().hex
    health = Health(True, 30)
    node = Settings(mode="paper", symbols=("AAPL",)).build(health=health)
    handle = node.handle()
    probe = Check(StrategyConfig())
    events = []
    probe.shutdown, probe.kind, probe.state_data, probe.cid, probe.health = (
        handle,
        kind,
        events,
        ClientOrderId(cid),
        health,
    )
    node.add_strategy(probe)
    timer = asyncio.get_running_loop().call_later(40, handle.stop)
    try:
        await node.run_async()
    finally:
        timer.cancel()
        ids = {cid, journal.bindings().get(cid, cid)}
        for row in await api.request("/orders", status="open", limit=500):
            if (
                row["client_order_id"] in ids
                or row.get("replaces")
                and row["replaces"]
                in [
                    e["id"]
                    for e in await api.request("/orders", status="all", limit=30)
                    if e["client_order_id"] == cid
                ]
            ):
                await api.request("/orders/" + row["id"], "DELETE")
        final = await inspect_account(api)
        if final["positions"] or final["orders"]:
            raise RuntimeError("Check broker account")
    expected = ["submitted", "accepted"] + (
        ["updated", "canceled"]
        if kind == "replace"
        else ["canceled"] * (3 if kind == "bracket" else 1)
    )
    if events != expected or journal.pending():
        raise RuntimeError(f"Native lifecycle mismatch {events}")
    print(kind, events, "flat paper account")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("kind", choices=["replace", "bracket"])
    asyncio.run(main(p.parse_args().kind))
