"""Restart a native paper node with a resting limit or bracket. No live mode."""

import argparse
import asyncio
import subprocess
import sys
from uuid import uuid4

from nautilus_trader.model import ClientOrderId, OrderSide, OrderType, TimeInForce
from nautilus_trader.trading import Strategy, StrategyConfig

from alpaca_adapter.config import Settings
from alpaca_adapter.health import Health
from alpaca_adapter.journal import Journal
from alpaca_adapter.linked import match_group
from alpaca_adapter.operations import inspect_account
from alpaca_adapter.primitives import iid, price, qty
from alpaca_adapter.transport import Transport


class Restart(Strategy):
    def on_start(self):
        if self.recover:
            order = self.cache.order(self.cid)
            if (
                order is None
                or not order.is_open
                or self.health.pending
                or order.strategy_id != self.strategy_id
            ):
                self.shutdown.stop()
                return
            if self.bracket:
                group = self.cache.orders_open()
                if (
                    len(group) != 3
                    or not order.order_list_id
                    or any(
                        o.order_list_id != order.order_list_id
                        or o.strategy_id != self.strategy_id
                        for o in group
                    )
                ):
                    self.shutdown.stop()
                    return
                self.expected.update(str(o.client_order_id) for o in group)
            self.subscribe_quotes(iid("AAPL"))
            self.cancel_order(self.cid)
        else:
            self.subscribe_quotes(iid("AAPL"))

    def on_quote(self, quote):
        if self.recover:
            return
        if (
            self.sent
            or not self.health.status()["ready"]
            or float(str(quote.bid_price)) < 100
        ):
            return
        self.sent = True
        if self.bracket:
            self.submit_order_list(
                self.order_factory.bracket(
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
            )
            return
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
        if self.recover:
            return
        self.accepted.add(str(event.client_order_id))
        if str(self.cid) in self.accepted and len(self.accepted) == (
            3 if self.bracket else 1
        ):
            self.ok.append(True)
            self.shutdown.stop()

    def on_order_canceled(self, event):
        if self.recover and event.strategy_id == self.strategy_id:
            self.canceled.add(str(event.client_order_id))
        if self.recover and self.canceled == self.expected:
            self.ok.append(True)
            self.shutdown.stop()


async def child(cid, recover):
    api = Transport("paper", read_only=True)
    state = await inspect_account(api)
    if not state["open"] or state["positions"] or (not recover and state["orders"]):
        raise RuntimeError("Paper probe conditions changed")
    health = Health(True, 30)
    probe = Restart(StrategyConfig(order_id_tag="001"))
    node = Settings(mode="paper", symbols=("AAPL",)).build(
        health=health, strategies=(probe,)
    )
    handle = node.handle()
    ok = []
    probe.shutdown, probe.cid, probe.health = handle, ClientOrderId(cid), health
    probe.recover, probe.sent, probe.ok = recover, False, ok
    probe.bracket = cid.startswith("restart-bracket-")
    probe.accepted, probe.canceled, probe.expected = set(), set(), {cid}
    timer = asyncio.get_running_loop().call_later(30, handle.stop)
    try:
        await node.run_async()
    finally:
        timer.cancel()
    if not ok:
        raise RuntimeError(
            "Missing native callback after restart" if recover else "Order not accepted"
        )


async def main(bracket):
    api = Transport()
    state = await inspect_account(api)
    if not state["open"]:
        raise RuntimeError("Requires regular paper market hours")
    journal = Journal("paper", (await api.request("/account"))["id"])
    if (
        state["orders"]
        or state["positions"]
        or journal.pending()
        or journal.stop.exists()
    ):
        raise RuntimeError("Requires flat paper account during regular hours")
    cid = ("restart-bracket-" if bracket else "restart-") + uuid4().hex
    group = None
    try:
        for phase in ("place", "recover"):
            await asyncio.to_thread(
                subprocess.run,
                [sys.executable, "-m", "probes.check_restart", phase, cid],
                check=True,
                timeout=65,
            )
            for attempt in range(10):
                row = await api.request(
                    "/orders:by_client_order_id", client_order_id=cid
                )
                if row["status"] == ("new" if phase == "place" else "canceled"):
                    break
                if (
                    row["status"] not in ("pending_new", "accepted", "pending_cancel")
                    or attempt == 9
                ):
                    raise RuntimeError("Unexpected paper order transition")
                await asyncio.sleep(0.5)
            if (
                row["client_order_id"] != cid
                or row["symbol"] != "AAPL"
                or row["filled_qty"] != "0"
            ):
                raise RuntimeError("Unexpected paper order")
            if bracket:
                if phase == "place":
                    [group] = journal.linked_groups()
                    if len(group) != 3 or set(journal.pending()) != {
                        r["client_order_id"] for r in group
                    }:
                        raise RuntimeError("Incomplete bracket reservation")
                nested = await api.request("/orders/" + row["id"], nested="true")
                responses = match_group(group, nested)
                venues, bindings = journal.venues(), journal.bindings()
                for body, actual in zip(group, responses, strict=True):
                    key = body["client_order_id"]
                    if (
                        actual["id"] != venues[key]
                        or actual["client_order_id"] != bindings.get(key, key)
                        or actual["filled_qty"] != "0"
                        or (phase == "recover" and actual["status"] != "canceled")
                    ):
                        raise RuntimeError("Unexpected bracket identity or status")
            if phase == "place" and (
                cid not in journal.pending() or row["status"] != "new"
            ):
                raise RuntimeError("Order not resting across exit")
            if phase == "recover" and (
                journal.pending() or row["status"] != "canceled"
            ):
                raise RuntimeError("Order not recovered")
    finally:
        for order in await api.request("/orders", status="open", limit=500):
            if (
                order["client_order_id"] == cid
                and order["symbol"] == "AAPL"
                and journal.venues().get(cid) == order["id"]
            ):
                await api.request("/orders/" + order["id"], "DELETE")
        state = await inspect_account(api)
        if state["orders"] or state["positions"]:
            raise RuntimeError("Review paper account")
    print("Two-process recovery and cancellation verified")


if __name__ == "__main__":
    if (
        len(sys.argv) == 3
        and sys.argv[1] in ("place", "recover")
        and sys.argv[2].startswith("restart-")
    ):
        asyncio.run(child(sys.argv[2], sys.argv[1] == "recover"))
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--bracket", action="store_true")
        asyncio.run(main(parser.parse_args().bracket))
