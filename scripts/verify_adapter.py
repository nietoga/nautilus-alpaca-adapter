"""Run one installed-wheel conformance scenario with loopback-only endpoints."""

import asyncio
import json
import os
import sys
import threading
from datetime import UTC, datetime
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import parse_qs, urlsplit

import nautilus_trader
from nautilus_trader.model import OrderSide, Price, TimeInForce
from nautilus_trader.trading import Strategy, StrategyConfig
from websockets.sync.server import serve


def timestamp():
    return datetime.now(UTC).isoformat()


class Broker(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, value, code=200):
        raw = json.dumps(value).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        route = urlsplit(self.path).path
        self.server.routes.add(route)
        if self.headers.get("APCA-API-KEY-ID") != "offline":
            return self.reply({}, 403)
        if route == "/assets/MU":
            return self.reply({"symbol": "MU", "class": "us_equity", "tradable": True})
        if route == "/account":
            cash = str(10000 - 100 * self.server.filled)
            return self.reply(
                {
                    "id": "fixture",
                    "cash": cash,
                    "buying_power": cash,
                    "currency": "USD",
                    "status": "ACTIVE",
                    "trading_blocked": False,
                }
            )
        if route == "/positions" and self.server.filled:
            return self.reply(
                [
                    {
                        "symbol": "MU",
                        "side": "long",
                        "qty": str(self.server.filled),
                        "avg_entry_price": "100.00",
                    }
                ]
            )
        if self.server.multi and route == "/positions":
            return self.reply(
                [
                    {
                        "symbol": "AMD",
                        "side": "long",
                        "qty": "1",
                        "market_value": "100",
                        "avg_entry_price": "100",
                    }
                ]
            )
        if route == "/orders" and self.server.multi:
            manual = {
                "id": "manual",
                "client_order_id": "manual",
                "symbol": "AMD",
                "qty": "1",
                "side": "buy",
                "type": "limit",
                "limit_price": "100",
                "filled_qty": "0",
                "status": "new",
                "time_in_force": "day",
                "submitted_at": timestamp(),
                "updated_at": timestamp(),
            }
            return self.reply([manual, *self.server.active])
        if route == "/orders" and self.server.resting:
            return self.reply([self.server.resting])
        if route == "/orders/resting":
            return self.reply(self.server.original)
        if route == "/orders:by_client_order_id" and parse_qs(
            urlsplit(self.path).query
        )["client_order_id"] == [self.server.resting["client_order_id"]]:
            return self.reply(self.server.resting)
        if route in ("/orders", "/positions", "/account/activities/FILL"):
            return self.reply([])
        self.reply({}, 404)

    def do_PATCH(self):
        if self.path != "/orders/resting":
            return self.reply({}, 404)
        patch = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.original = dict(
            self.server.resting, status="replaced", replaced_by="replacement"
        )
        self.server.resting = dict(
            self.server.resting,
            id="replacement",
            replaces="resting",
            updated_at=timestamp(),
        )
        self.server.resting.update(patch)
        self.reply(self.server.resting)

    def do_DELETE(self):
        if self.path != "/orders/replacement":
            return self.reply({}, 404)
        order = dict(self.server.resting, status="canceled", updated_at=timestamp())
        self.server.resting = None
        self.reply(None)
        self.server.orders.send(
            json.dumps(
                {
                    "stream": "trade_updates",
                    "data": {"event": "canceled", "order": order},
                }
            ).encode()
        )

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.posts.append(body)
        if (
            self.path != "/orders"
            or body["symbol"] != "MU"
            or body["side"] != "buy"
            or body["qty"] != "2"
            or Decimal(body["limit_price"])
            != (90 if not self.server.multi and len(self.server.posts) == 1 else 100)
        ):
            return self.reply({}, 422)
        now = timestamp()
        order = dict(
            body,
            status="new",
            id="broker-1",
            submitted_at=now,
            updated_at=now,
            filled_qty="0",
        )
        if self.server.multi:
            order["id"] = f"active-{len(self.server.posts)}"
            self.server.active.append(order)
            return self.reply(order)
        if len(self.server.posts) == 1:
            self.server.resting = dict(order, id="resting")
            return self.reply(self.server.resting)
        self.reply(order)
        for n, event in enumerate(("partial_fill", "fill"), 1):
            self.server.filled = n
            row = dict(
                order,
                status="partially_filled" if n == 1 else "filled",
                filled_qty=str(n),
                filled_avg_price="100.00",
                updated_at=timestamp(),
            )
            data = {
                "event": event,
                "order": row,
                "timestamp": timestamp(),
                "execution_id": f"fill-{n}",
                "qty": "1",
                "price": "100.00",
            }
            packet = json.dumps({"stream": "trade_updates", "data": data}).encode()
            self.server.orders.send(packet)
            if n == 1:
                self.server.orders.send(packet)


def stream(ws, broker):
    data = ws.request.path == "/iex"
    if data:
        ws.send('[{"T":"success","msg":"connected"}]')
    if json.loads(ws.recv()) != {
        "action": "auth",
        "key": "offline",
        "secret": "fixture",
    }:
        raise ValueError("Unexpected authentication")
    if data:
        ws.send('[{"T":"success","msg":"authenticated"}]')
        channels = {"T": "subscription"}
        for raw in ws:
            request = json.loads(raw)
            if request.pop("action") != "subscribe":
                continue
            channels.update(request)
            ws.send(json.dumps([channels]))
            if "quotes" in request:
                ws.send(
                    json.dumps(
                        [
                            {
                                "T": "q",
                                "S": "MU",
                                "bp": 99.99,
                                "ap": 100.00,
                                "bs": 10,
                                "as": 10,
                                "t": timestamp(),
                            }
                        ]
                    )
                )
                if hasattr(broker, "on_subscription"):
                    broker.on_subscription()
    else:
        ws.send(b'{"stream":"authorization","data":{"status":"authorized"}}')
        if json.loads(ws.recv()) != {
            "action": "listen",
            "data": {"streams": ["trade_updates"]},
        }:
            raise ValueError("Missing trade_updates")
        broker.orders = ws
        ws.send(b'{"stream":"listening","data":{"streams":["trade_updates"]}}')
        for _ in ws:
            pass


class Probe(Strategy):
    def on_start(self):
        self.subscribe_quotes(self.instrument)

    def on_quote(self, quote):
        if self.result.get("cid"):
            return
        self.result["cached"] = self.cache.quote(self.instrument) == quote
        order = self.order_factory.limit(
            self.instrument,
            OrderSide.BUY,
            self.amount,
            Price.from_str("90.00"),
            time_in_force=TimeInForce.DAY,
        )
        self.result["cid"] = order.client_order_id
        self.submit_order(order)

    def on_order_accepted(self, event):
        if event.client_order_id == self.result["cid"]:
            self.modify_order(event.client_order_id, price=Price.from_str("91.00"))

    def on_order_updated(self, event):
        if str(event.price) == "91.00":
            self.cancel_order(event.client_order_id)

    def on_order_canceled(self, event):
        self.result["canceled"] = self.cache.order(self.result["cid"]).status.name
        self.submit_order(
            self.order_factory.limit(
                self.instrument,
                OrderSide.BUY,
                self.amount,
                self.cache.quote(self.instrument).ask_price,
                time_in_force=TimeInForce.DAY,
                tags=['META:{"signal_id":"test-001","confidence":0.85}'],
            )
        )

    def on_order_filled(self, event):
        fills = self.result["fills"]
        fills.append(
            (
                str(event.trade_id),
                Decimal(str(event.last_qty)),
                Decimal(str(event.last_px)),
                str(event.commission),
            )
        )
        if len(fills) == 2:
            self.result["status"] = self.cache.order(event.client_order_id).status.name
            self.shutdown.stop()


class SharedCapital(Strategy):
    def on_start(self):
        if self.cache.orders_open() or self.cache.positions_open():
            raise RuntimeError("Manual exposure leaked into native strategy state")
        self.subscribe_quotes(self.instrument)

    def on_quote(self, quote):
        if self.sent:
            return
        self.sent = True
        order = self.order_factory.limit(
            self.instrument,
            OrderSide.BUY,
            self.amount,
            quote.ask_price,
            time_in_force=TimeInForce.DAY,
        )
        self.result["owners"][str(order.client_order_id)] = self.owner_tag
        self.submit_order(order)

    def record(self, event, decision):
        key = str(event.client_order_id)
        if self.result["owners"][key] != self.owner_tag:
            raise RuntimeError("Order delivered to wrong strategy")
        self.result["decisions"][key] = decision
        if len(self.result["decisions"]) == 3:
            self.shutdown.stop()

    def on_order_accepted(self, event):
        self.record(event, "accepted")

    def on_order_denied(self, event):
        self.record(event, event.reason)


def run(mode, root, broker, socket):
    os.environ.update(
        ALPACA_STATE_DIR=root,
        ALPACA_PAPER_API_KEY="offline",
        ALPACA_PAPER_API_SECRET="fixture",
        NO_PROXY="127.0.0.1",
        no_proxy="127.0.0.1",
    )
    for key in ("ALPACA_PAPER_API_KEY_FILE", "ALPACA_PAPER_API_SECRET_FILE"):
        os.environ.pop(key, None)
    import alpaca_adapter
    from alpaca_adapter import transport
    from alpaca_adapter.journal import Journal
    from alpaca_adapter.primitives import iid, qty

    for module in (
        (alpaca_adapter, nautilus_trader) if "--source" not in sys.argv else ()
    ):
        if (
            not Path(module.__file__)
            .resolve()
            .is_relative_to(Path(sys.prefix).resolve())
        ):
            raise RuntimeError(f"Expected isolated wheel for {module.__name__}")
    if "--source" not in sys.argv:
        folder = Path(alpaca_adapter.__file__).parent
        if any(folder.glob("test_*.py")) or any(folder.glob("check_*.py")):
            raise RuntimeError("Development modules leaked into installed adapter")
    transport.PAPER = transport.DATA = f"http://127.0.0.1:{broker.server_port}"
    base = f"ws://127.0.0.1:{socket.socket.getsockname()[1]}"
    transport.DATA_WS = base + "/iex"
    transport.ORDERS_WS = base + "/orders"
    from alpaca_adapter.guards import PortfolioLimits

    node = alpaca_adapter.Settings(
        mode="paper",
        symbols=("MU",),
        limits=PortfolioLimits(max_gross_usd=600 if broker.multi else 400),
    ).build()
    result = {"fills": [], "owners": {}, "decisions": {}}
    handle = node.handle()
    for index in range(3 if broker.multi else 1):
        probe = (
            SharedCapital(StrategyConfig(order_id_tag=f"{index:03}"))
            if broker.multi
            else Probe(StrategyConfig())
        )
        probe.sent = False
        probe.owner_tag = index
        probe.result = result
        probe.instrument = iid("MU")
        probe.amount = qty(2)
        probe.shutdown = handle
        node.add_strategy(probe)
    timeout = threading.Timer(15, handle.stop)
    timeout.start()
    try:
        if mode == "sync":
            node.run()
        else:

            async def hosted():
                await node.run_async()

            asyncio.run(hosted())
    finally:
        timeout.cancel()
    if broker.multi:
        accepted = {
            key for key, status in result["decisions"].items() if status == "accepted"
        }
        if (
            len(accepted) != 2
            or len(set(result["owners"].values())) != 3
            or len(broker.posts) != 2
            or "Portfolio gross exposure limit exceeded"
            not in result["decisions"].values()
            or accepted != {r["client_order_id"] for r in broker.posts}
            or accepted != set(Journal("paper", "fixture").pending())
        ):
            raise RuntimeError(f"Shared capital failure {result}")
        print("Verified three strategies sharing one account with manual exposure")
        return
    ledger = Journal("paper", "fixture")
    owner = ledger.owner(broker.posts[-1]["client_order_id"]) if broker.posts else None
    if (
        not owner
        or owner.metadata != {"signal_id": "test-001", "confidence": 0.85}
        or "tags" in broker.posts[-1]
        or "metadata" in broker.posts[-1]
        or len(ledger.allocations()) != 1
        or ledger.allocations()[0]["shares"] != 2
        or ledger.allocations()[0]["strategy_id"] != owner.strategy_id
        or not result.get("cached")
        or result.get("status") != "FILLED"
        or result["fills"] != [(f"fill-{n}", 1, 100, "0.00 USD") for n in (1, 2)]
        or result.get("canceled") != "CANCELED"
        or len(broker.posts) != 2
        or Journal("paper", "fixture").pending()
        or not {"/orders", "/positions", "/account/activities/FILL"} <= broker.routes
    ):
        raise RuntimeError(f"Conformance failure {result}, {broker.routes}")
    print("Verified adapter", mode)


if __name__ == "__main__":
    with (
        TemporaryDirectory() as directory,
        ThreadingHTTPServer(("127.0.0.1", 0), Broker) as http,
        serve(lambda ws: stream(ws, http), "127.0.0.1", 0) as websocket,
    ):
        http.multi = "--multi" in sys.argv
        http.active = []
        http.posts = []
        http.resting = None
        http.filled = 0
        http.routes = set()
        for server in (http, websocket):
            threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            run(sys.argv[1], directory, http, websocket)
        finally:
            websocket.shutdown()
            http.shutdown()
