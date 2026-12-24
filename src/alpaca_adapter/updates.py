"""Inbound order events and native order transitions."""

import time
from decimal import Decimal

from nautilus_trader.model import (
    LiquiditySide,
    Money,
    TradeId,
    VenueOrderId,
)

from .ownership import AllocationFill
from .ports import UpdatePorts
from .primitives import USD, price, qty, stamp


class OrderUpdates:
    def __init__(self, deps: UpdatePorts):
        self.deps = deps

    async def consume(self, message):
        if message.get("stream") == "trade_updates":
            data = message["data"]
            async with self.deps.orders.control:
                row = data["order"]
                logical = self.deps.orders.logical(row)
                key = logical["client_order_id"]
                if (
                    key not in self.deps.orders.local
                    and key not in self.deps.orders.inherited
                ):
                    return
                if row["status"] == "replaced" and row.get("replaced_by"):
                    await self.deps.persist(
                        self.deps.journal.record, row["client_order_id"], data
                    )
                    return
                if self.deps.orders.broker_id(key) != row["client_order_id"]:
                    await self.deps.persist(self.deps.journal.record, key, data)
                    if Decimal(row["filled_qty"]) > self.deps.orders.executed.get(
                        key, 0
                    ):
                        await self.deps.recover(key)
                    return
                if data["event"] == "order_replace_rejected":
                    await self.deps.persist(self.deps.journal.record, key, data)
                    await self.deps.recover(key)
                    return
                await self.update(logical, data)

    async def update(self, row, event=None):
        key = row["client_order_id"]
        if key not in self.deps.orders.local and key not in self.deps.orders.inherited:
            return
        await self.deps.persist(self.deps.journal.record, key, event or row)
        if key in self.deps.orders.local and row["symbol"] != str(
            self.deps.orders.local[key].instrument_id.symbol
        ):
            self.deps.disconnect()
            raise RuntimeError("Unexpected broker order symbol")
        if key in self.deps.orders.inherited or (
            key in self.deps.orders.local
            and key not in self.deps.orders.closed
            and row["status"] in ("filled", "expired", "canceled")
            and Decimal(row["filled_qty"]) > self.deps.orders.executed.get(key, 0)
            and not (event and event["event"] in ("fill", "partial_fill"))
        ):
            await self.deps.recover(key, self.deps.orders.inherited.get(key))
            return
        async with self.deps.orders.lock:
            cid = row["client_order_id"]
            if cid in self.deps.orders.closed:
                return
            order = self.deps.orders.local[cid]
            await self.deps.pin(cid, row["id"])
            vid = VenueOrderId(row["id"])
            ts = stamp(row["updated_at"])
            state = row["status"]
            if event and event["event"] == "order_cancel_rejected":
                self.deps.orders.canceling.discard(cid)
                self.deps.events.cancel_rejected(
                    order, vid, "Alpaca rejected cancellation", ts
                )
                return
            if state == "rejected":
                self.deps.events.rejected(
                    order, row.get("reject_reason") or "Alpaca rejected", ts, False
                )
                await self.deps.finish(cid, state)
                return
            if cid not in self.deps.orders.accepted:
                if cid in self.deps.orders.submitted_at and self.deps.api.health:
                    metrics = self.deps.api.health.counts
                    metrics["accepted_total"] += 1
                    metrics["last_ack_ms"] = round(
                        1000 * (time.monotonic() - self.deps.orders.submitted_at[cid])
                    )
                self.deps.events.accepted(order, vid, ts)
                self.deps.orders.accepted.add(cid)
            if event and event["event"] in ("fill", "partial_fill"):
                tid = event["execution_id"]
                cumulative = Decimal(row["filled_qty"])
                if cumulative <= self.deps.orders.executed.get(cid, Decimal(0)):
                    return
                if (
                    tid in self.deps.orders.trades
                    or cumulative - self.deps.orders.executed.get(cid, Decimal(0))
                    != Decimal(event["qty"])
                    or cumulative > Decimal(row["qty"])
                    or (state == "filled" and cumulative != Decimal(row["qty"]))
                    or row["side"] != order.side.name.lower()
                ):
                    self.deps.disconnect()
                    raise ConnectionError(
                        "Inconsistent execution, reconcile before resuming"
                    )
                fill = AllocationFill(
                    tid,
                    row["id"],
                    row["symbol"],
                    row["side"],
                    Decimal(event["qty"]),
                    Decimal(event["price"]),
                    stamp(event["timestamp"]),
                )
                await self.deps.persist(self.deps.journal.apply_fills, cid, [fill])
                self.deps.events.filled(
                    order,
                    vid,
                    None,
                    TradeId(tid),
                    qty(event["qty"]),
                    price(event["price"]),
                    USD,
                    Money(0, USD),
                    LiquiditySide.NO_LIQUIDITY_SIDE,
                    stamp(event["timestamp"]),
                )
                if cid in self.deps.orders.submitted_at and self.deps.api.health:
                    metrics = self.deps.api.health.counts
                    metrics["fills_total"] += 1
                    metrics["last_fill_ms"] = round(
                        1000 * (time.monotonic() - self.deps.orders.submitted_at[cid])
                    )
                self.deps.orders.trades.add(tid)
                self.deps.orders.executed[cid] = cumulative
                if state == "filled":
                    await self.deps.finish(cid, state)
                await self.deps.account()
            if state in ("canceled", "expired"):
                fn = (
                    self.deps.events.canceled
                    if state == "canceled"
                    else self.deps.events.expired
                )
                fn(order, vid, ts)
                await self.deps.finish(cid, state)
