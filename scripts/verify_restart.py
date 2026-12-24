"""Hard-stop native nodes at broker and SQLite boundaries using only loopback I/O."""

import asyncio
import json
import os
import subprocess
import sys
import threading
from contextlib import suppress
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import parse_qs, urlsplit

from nautilus_trader.model import (
    ClientOrderId,
    OrderSide,
    OrderType,
    Price,
    TimeInForce,
)
from nautilus_trader.trading import Strategy, StrategyConfig
from verify_adapter import Broker, stream, timestamp
from websockets.exceptions import ConnectionClosed
from websockets.sync.server import serve

CID = ClientOrderId("restart-001")
CRASH = 71


class CrashBroker(Broker):
    def do_GET(self):
        path = urlsplit(self.path)
        if self.server.stage == "recover_group":
            root = dict(self.server.resting, status="pending_new")
            legs = [
                dict(
                    root,
                    id="tp",
                    client_order_id="take-profit",
                    side="sell",
                    status="held",
                    limit_price="110.00",
                ),
                dict(
                    root,
                    id="sl",
                    client_order_id="stop-loss",
                    side="sell",
                    status="held",
                    type="stop",
                    stop_price="80.00",
                ),
            ]
            legs[1].pop("limit_price")
            self.server.group = [root, *legs]
            if path.path == "/orders/resting" and parse_qs(path.query).get(
                "nested"
            ) == ["true"]:
                return self.reply(dict(root, legs=legs))
            if path.path == "/orders":
                return self.reply([root, *legs])
        if path.path == "/positions" and self.server.filled:
            return self.reply(
                [
                    {
                        "symbol": "MU",
                        "side": "long",
                        "qty": "1",
                        "avg_entry_price": "91.00",
                    }
                ]
            )
        if path.path == "/orders:by_client_order_id":
            cid = parse_qs(path.query)["client_order_id"][0]
            for row in (
                self.server.resting,
                self.server.original,
                self.server.canceled,
            ):
                if row and cid == row["client_order_id"]:
                    return self.reply(row)
            return self.reply({}, 404)
        if path.path == "/orders/replacement":
            return self.reply(self.server.resting)
        if path.path == "/account/activities/FILL":
            return self.reply(self.server.activities)
        return super().do_GET()

    def do_PATCH(self):
        self.server.patches += 1
        super().do_PATCH()
        if self.server.stage == "replace":
            self.server.resting["status"] = "pending_new"

    def do_DELETE(self):
        self.server.deletes += 1
        if self.server.stage == "recover_group":
            if self.path != "/orders/resting":
                return self.reply({}, 404)
            self.reply(None)
            for row in reversed(self.server.group):
                row.update(status="canceled", updated_at=timestamp())
                self.server.orders.send(
                    json.dumps(
                        {
                            "stream": "trade_updates",
                            "data": {"event": "canceled", "order": row},
                        }
                    ).encode()
                )
            return
        if self.server.stage == "delete":
            if self.path != "/orders/replacement":
                return self.reply({}, 404)
            self.server.canceled = dict(self.server.resting, status="canceled")
            self.server.resting = None
            return self.reply(None)
        super().do_DELETE()


class Restart(Strategy):
    def bind_checkpoint(self, checkpoint):
        self.checkpoint = checkpoint
        self.previous = checkpoint.load()

    def on_start(self):
        self.subscribe_quotes(self.instrument)

    def on_quote(self, quote):
        if self.sent or self.observer:
            return
        self.sent = True
        state = {
            "pending": str(CID),
            "targets": {"MU": 2},
            "indicators": {"last_ask": "100.00"},
        }
        if self.stage == "bracket":
            self.checkpoint.save(state)
            self.submit_order_list(
                self.order_factory.bracket(
                    self.instrument,
                    OrderSide.BUY,
                    self.amount,
                    entry_order_type=OrderType.LIMIT,
                    entry_price=Price.from_str("90.00"),
                    entry_client_order_id=CID,
                    tp_price=Price.from_str("110.00"),
                    sl_trigger_price=Price.from_str("80.00"),
                    tp_post_only=False,
                    tp_reduce_only=False,
                    sl_reduce_only=False,
                )
            )
            return
        if self.stage == "submit":
            if self.previous is not None:
                raise RuntimeError("Unexpected prior decision")
            self.checkpoint.save(state)
            self.submit_order(
                self.order_factory.limit(
                    self.instrument,
                    OrderSide.BUY,
                    self.amount,
                    Price.from_str("90.00"),
                    time_in_force=TimeInForce.DAY,
                    client_order_id=CID,
                    tags=["entry"],
                )
            )
            return
        if self.previous != state:
            raise RuntimeError("Lost decision checkpoint")
        if self.stage == "recover_group":
            group = self.cache.orders_open()
            if (
                not self.health.pending
                and len(group) == 3
                and all(
                    o.strategy_id == self.strategy_id and o.order_list_id for o in group
                )
                and {str(o.venue_order_id) for o in group} == {"resting", "tp", "sl"}
            ):
                self.cancel_order(CID)
            else:
                self.shutdown.stop()
            return
        if self.stage == "closed":
            if not self.health.pending and not self.cache.orders_open():
                self.ok.append("closed")
            self.shutdown.stop()
            return
        order = self.cache.order(CID)
        if (
            order is None
            or not order.is_open
            or order.strategy_id != self.strategy_id
            or "entry" not in order.tags
            or self.health.pending
        ):
            self.shutdown.stop()
            return
        if self.stage in ("manage", "replace"):
            self.modify_order(CID, price=Price.from_str("91.00"))
        elif self.stage == "partial":
            # The server sends an execution once the node has subscribed.
            return
        elif str(order.price) == "91.00":
            if self.stage == "finish" and (
                str(order.filled_qty) != "1"
                or sum(float(p.signed_qty) for p in self.cache.positions_open()) != 1
            ):
                self.shutdown.stop()
                return
            self.cancel_order(CID)

    def on_order_updated(self, event):
        if self.stage == "manage" and str(event.price) == "91.00":
            self.cancel_order(event.client_order_id)

    def on_order_canceled(self, event):
        if self.stage == "recover_group":
            if self.observer or event.strategy_id != self.strategy_id:
                raise RuntimeError("Wrong cancellation owner")
            self.ok.append(str(event.venue_order_id))
            if len(self.ok) < 3:
                return
        else:
            self.ok.append((self.observer, str(event.strategy_id)))
        self.shutdown.stop()


def child(stage, root, http, ws):
    os.environ.update(
        ALPACA_STATE_DIR=root,
        ALPACA_PAPER_API_KEY="offline",
        ALPACA_PAPER_API_SECRET="fixture",
        NO_PROXY="127.0.0.1",
        no_proxy="127.0.0.1",
    )
    for key in ("ALPACA_PAPER_API_KEY_FILE", "ALPACA_PAPER_API_SECRET_FILE"):
        os.environ.pop(key, None)
    from alpaca_adapter import Settings, transport
    from alpaca_adapter.health import Health
    from alpaca_adapter.journal import Journal
    from alpaca_adapter.primitives import iid, qty

    transport.PAPER = transport.DATA = f"http://127.0.0.1:{int(http)}"
    transport.DATA_WS = f"ws://127.0.0.1:{int(ws)}/iex"
    transport.ORDERS_WS = f"ws://127.0.0.1:{int(ws)}/orders"

    request = transport.Transport._request

    def crash_after_commit(self, path, method, body, data):
        response = request(self, path, method, body, data)
        if method == {
            "bracket": "POST",
            "submit": "POST",
            "replace": "PATCH",
            "delete": "DELETE",
        }.get(stage):
            os._exit(CRASH)
        return response

    transport.Transport._request = crash_after_commit
    apply = Journal.apply_fills

    def crash_after_fill(self, cid, fills):
        apply(self, cid, fills)
        if stage == "partial":
            os._exit(CRASH)

    Journal.apply_fills = crash_after_fill

    health = Health(True, 60)
    strategies = [
        Restart(StrategyConfig(order_id_tag=tag)) for tag in ("001", "002", "003")
    ]
    ok = []
    for index, probe in enumerate(strategies):
        probe.ok = ok
        probe.stage, probe.sent, probe.health = stage, False, health
        probe.observer = index != 1
        probe.instrument, probe.amount = iid("MU"), qty(2)
    node = Settings(mode="paper").build(health=health, strategies=strategies)
    for probe in strategies:
        probe.shutdown = node.handle()

    async def hosted():
        await node.run_async()

    if stage == "manage":
        node.run()
    else:
        asyncio.run(hosted())
    expected = (
        ["closed"] if stage == "closed" else [(False, str(strategies[1].strategy_id))]
    )
    if stage == "recover_group":
        expected = ["resting", "sl", "tp"]
        ok.sort()
    if ok != expected:
        raise RuntimeError(f"Missing native callback {ok}")


def send_partial(broker):
    now = timestamp()
    broker.filled = 1
    row = broker.resting = dict(
        broker.resting,
        status="partially_filled",
        filled_qty="1",
        filled_avg_price="91.00",
        updated_at=now,
    )
    broker.activities = [
        {
            "symbol": "MU",
            "side": "buy",
            "qty": "1",
            "price": "91.00",
            "transaction_time": now,
            "order_id": row["id"],
            "id": "date::trade-1",
        }
    ]
    broker.orders.send(
        json.dumps(
            {
                "stream": "trade_updates",
                "data": {
                    "event": "partial_fill",
                    "order": row,
                    "execution_id": "trade-1",
                    "qty": "1",
                    "price": "91.00",
                    "timestamp": now,
                },
            }
        ).encode()
    )


def verify(root, broker, ws, stages):
    from alpaca_adapter.journal import Journal

    broker.multi = False
    broker.posts = []
    broker.resting = broker.original = broker.canceled = None
    broker.routes = set()
    broker.activities = []
    broker.filled = broker.patches = broker.deletes = 0
    for stage in stages:
        broker.stage = stage
        args = [
            sys.executable,
            "-s",
            __file__,
            stage,
            root,
            str(broker.server_port),
            str(ws.socket.getsockname()[1]),
        ]
        result = subprocess.run(args, timeout=22, check=False)
        expected = (
            CRASH
            if stage in ("bracket", "submit", "replace", "delete", "partial")
            else 0
        )
        if result.returncode != expected:
            raise RuntimeError(f"{stage} failed {result.returncode}")
        journal = Journal("paper", "fixture", Path(root))
        if bool(journal.pending()) != (expected == CRASH):
            raise RuntimeError(f"Unexpected reservation after {stage}")
        if stage in ("partial", "finish") and [
            r["shares"] for r in journal.allocations()
        ] != [1]:
            raise RuntimeError("Lost or duplicated execution")
    if stage == "recover_group":
        if (len(broker.posts), broker.patches, broker.deletes) != (1, 0, 1) or len(
            journal.bindings()
        ) != 2:
            raise RuntimeError("Lost legs or duplicate bracket write")
        print("Verified", *stages, flush=True)
        return
    if (len(broker.posts), broker.patches, broker.deletes) != (
        1,
        1,
        1,
    ) or broker.resting:
        raise RuntimeError("Unresolved or duplicate broker write")
    print("Verified", *stages, flush=True)


def main():
    def serve_stream(ws):
        with suppress(ConnectionClosed):
            stream(ws, broker)

    with (
        ThreadingHTTPServer(("127.0.0.1", 0), CrashBroker) as broker,
        serve(serve_stream, "127.0.0.1", 0) as ws,
    ):
        for server in (broker, ws):
            threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            for stages in (
                ("bracket", "recover_group"),
                ("submit", "manage"),
                ("submit", "replace", "delete", "closed"),
                ("submit", "replace", "partial", "finish"),
            ):
                with TemporaryDirectory() as root:
                    broker.on_subscription = lambda: (
                        send_partial(broker)
                        if broker.stage == "partial" and not broker.filled
                        else None
                    )
                    verify(root, broker, ws, stages)
        finally:
            ws.shutdown()
            broker.shutdown()


if __name__ == "__main__":
    if len(sys.argv) > 1:
        child(*sys.argv[1:])
    else:
        main()
