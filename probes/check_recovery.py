"""One-share Alpaca Paper fault injection across two native processes."""

import asyncio
import subprocess
import sys
from datetime import datetime
from decimal import Decimal
from unittest.mock import patch
from uuid import uuid4

from nautilus_trader.model import ClientOrderId, OrderSide, TimeInForce
from nautilus_trader.trading import Strategy, StrategyConfig

from alpaca_adapter.config import Settings
from alpaca_adapter.execution import AlpacaExecution
from alpaca_adapter.health import Health
from alpaca_adapter.journal import Journal
from alpaca_adapter.operations import inspect_account
from alpaca_adapter.primitives import iid, qty
from alpaca_adapter.transport import Transport


class Recovery(Strategy):
    def on_start(self):
        self.subscribe_quotes(iid("AAPL"))

    def on_quote(self, quote):
        if not self.health.status()["ready"]:
            return
        positions = self.cache.positions_open(instrument_id=iid("AAPL"))
        held = sum(Decimal(str(p.signed_qty)) for p in positions)
        if self.sent:
            order = self.cache.order(self.cid)
            if (
                order
                and order.status.name == "FILLED"
                and held == int(self.buy)
                and (not self.buy or self.health.counts["execution_restores"])
            ):
                self.ok.append(True)
                self.shutdown.stop()
            return
        if held != int(not self.buy) or not 0 < Decimal(str(quote.ask_price)) <= 1000:
            return
        self.sent = True
        args = {"time_in_force": TimeInForce.DAY, "client_order_id": self.cid}
        order = (
            self.order_factory.limit(
                iid("AAPL"), OrderSide.BUY, qty(1), quote.ask_price, **args
            )
            if self.buy
            else self.order_factory.market(iid("AAPL"), OrderSide.SELL, qty(1), **args)
        )
        self.submit_order(order)


async def child(side, cid):
    health = Health(True, 10)
    node = Settings(mode="paper", symbols=("AAPL",), stale_seconds=10).build(
        health=health
    )
    probe = Recovery(StrategyConfig())
    handle = node.handle()
    ok = []
    probe.health, probe.shutdown, probe.ok = health, handle, ok
    probe.cid, probe.sent, probe.buy = ClientOrderId(cid), False, side == "buy"
    node.add_strategy(probe)
    original = AlpacaExecution.post_reserved
    restore = AlpacaExecution.restore

    async def interrupt(client, order, body, key):
        if client.api.mode != "paper" or key != cid:
            raise RuntimeError("Unexpected probe submission")
        if side == "buy":
            # Drop the order stream while the single submission is outstanding.
            request = client.api.request

            async def fault(path, method="GET", *args, **kwargs):
                if path == "/orders" and method == "POST":
                    client.ws.transport.abort()
                return await request(path, method, *args, **kwargs)

            with patch.object(client.api, "request", fault):
                return await original(client, order, body, key)
        return await original(client, order, body, key)

    async def restored(client):
        await restore(client)
        health.counts["execution_restores"] += 1

    timer = asyncio.get_running_loop().call_later(40, handle.stop)
    try:
        with (
            patch.object(AlpacaExecution, "post_reserved", interrupt),
            patch.object(AlpacaExecution, "restore", restored),
        ):
            await node.run_async()
    finally:
        timer.cancel()
    if not ok:
        raise RuntimeError(f"Native {side} recovery failed")


async def main():
    api = Transport("paper")
    state = await inspect_account(api)
    clock = await api.request("/clock")
    remaining = datetime.fromisoformat(clock["next_close"]) - datetime.fromisoformat(
        clock["timestamp"]
    )
    journal = Journal("paper", (await api.request("/account"))["id"])
    if (
        not state["open"]
        or remaining.total_seconds() < 600
        or state["orders"]
        or state["positions"]
        or journal.pending()
        or journal.stop.exists()
    ):
        raise RuntimeError("Requires flat, unpaused paper account during regular hours")
    prefix = "fault-" + uuid4().hex
    try:
        for side in ("buy", "sell"):
            cid = prefix + side
            await asyncio.to_thread(
                subprocess.run,
                [sys.executable, "-m", "probes.check_recovery", side, cid],
                check=True,
                timeout=75,
            )
            row = await api.request("/orders:by_client_order_id", client_order_id=cid)
            positions = await api.request("/positions")
            if (
                row["client_order_id"] != cid
                or row["symbol"] != "AAPL"
                or row["side"] != side
                or row["status"] != "filled"
                or Decimal(row["filled_qty"]) != 1
                or journal.pending()
                or [(p["symbol"], Decimal(p["qty"])) for p in positions]
                != ([("AAPL", 1)] if side == "buy" else [])
            ):
                raise RuntimeError("Unexpected paper exposure")
    finally:
        for row in await api.request("/orders", status="open", limit=500):
            if (
                row["client_order_id"] in (prefix + "buy", prefix + "sell")
                and row["symbol"] == "AAPL"
            ):
                await api.request("/orders/" + row["id"], "DELETE")
        state = await inspect_account(api)
        if state["orders"] or state["positions"]:
            raise RuntimeError(f"Review residual paper exposure for {prefix}")
    print("Execution reconnect, process restart with one share and flat exit verified")


if __name__ == "__main__":
    if len(sys.argv) == 1:
        asyncio.run(main())
    elif (
        len(sys.argv) == 3
        and sys.argv[1] in ("buy", "sell")
        and sys.argv[2].startswith("fault-")
        and sys.argv[2].endswith(sys.argv[1])
    ):
        asyncio.run(child(*sys.argv[1:]))
    else:
        raise ValueError("Invalid probe")
