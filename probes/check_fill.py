"""Explicit one-share paper-only round trip, with independent REST audit."""

import asyncio
from datetime import datetime
from decimal import Decimal
from uuid import uuid4

from nautilus_trader.model import ClientOrderId, OrderSide, TimeInForce
from nautilus_trader.trading import Strategy, StrategyConfig

from alpaca_adapter.config import Settings
from alpaca_adapter.health import Health
from alpaca_adapter.operations import inspect_account
from alpaca_adapter.primitives import iid, qty
from alpaca_adapter.transport import Transport


class FillProbe(Strategy):
    def on_start(self):
        self.subscribe_quotes(iid("AAPL"))

    def on_quote(self, quote):
        if self.sent or not self.health.status()["ready"]:
            return
        if not 0 < Decimal(str(quote.ask_price)) <= 1000:
            return
        self.send(OrderSide.BUY, quote.ask_price)

    def send(self, side, limit=None):
        cid = "paper-test-" + uuid4().hex
        self.sent.append(cid)
        args = (iid("AAPL"), side, qty(1))
        order = (
            self.order_factory.limit(
                *args,
                limit,
                client_order_id=ClientOrderId(cid),
                time_in_force=TimeInForce.DAY,
            )
            if limit
            else self.order_factory.market(
                *args, client_order_id=ClientOrderId(cid), time_in_force=TimeInForce.DAY
            )
        )
        self.submit_order(order)

    def on_order_denied(self, event):
        self.shutdown.stop()

    def on_order_rejected(self, event):
        self.shutdown.stop()

    def on_order_filled(self, event):
        key = str(event.client_order_id)
        if not self.sent or key != self.sent[-1] or key in self.completed:
            return
        if Decimal(str(event.last_qty)) != 1:
            self.shutdown.stop()
            return
        self.completed.add(key)
        if event.order_side == OrderSide.BUY:
            self.send(OrderSide.SELL)
        else:
            self.shutdown.stop()


async def main():
    api = Transport("paper")
    status = await inspect_account(api)
    clock = await api.request("/clock")
    remaining = datetime.fromisoformat(clock["next_close"]) - datetime.fromisoformat(
        clock["timestamp"]
    )
    if (
        not status["open"]
        or not clock["is_open"]
        or remaining.total_seconds() < 600
        or status["orders"]
        or status["positions"]
    ):
        raise RuntimeError(
            "Requires a flat paper account in regular hours with 10 minutes left"
        )
    health = Health(True, 10)
    node = Settings(mode="paper", symbols=("AAPL",), stale_seconds=10).build(
        health=health
    )
    probe = FillProbe(StrategyConfig())
    sent, completed = [], set()
    handle = node.handle()
    probe.sent, probe.completed, probe.shutdown, probe.health = (
        sent,
        completed,
        handle,
        health,
    )
    node.add_strategy(probe)
    timer = asyncio.get_running_loop().call_later(60, handle.stop)
    try:
        await node.run_async()
    finally:
        timer.cancel()
        verified = []
        for cid in sent:
            from urllib.error import HTTPError

            try:
                row = await api.request(
                    "/orders:by_client_order_id", client_order_id=cid
                )
            except HTTPError as exc:
                if exc.code != 404:
                    raise
                exc.close()
                continue
            if row["client_order_id"] != cid or row["symbol"] != "AAPL":
                raise RuntimeError("Unexpected order identity")
            if row["status"] == "filled" and Decimal(row["filled_qty"]) == 1:
                verified.append(row["side"])
            elif row["status"] not in ("expired", "rejected", "canceled"):
                await api.request("/orders/" + row["id"], "DELETE")
        final = await inspect_account(api)
        if final["orders"] or final["positions"]:
            raise RuntimeError("Review residual paper exposure before retrying")
    if verified != ["buy", "sell"] or completed != set(sent):
        raise RuntimeError("Incomplete round trip")
    print("Verified two paper fills and flat account")


if __name__ == "__main__":
    asyncio.run(main())
