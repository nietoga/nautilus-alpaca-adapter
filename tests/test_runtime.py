import asyncio
import os
import sqlite3
import time
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, patch

import pandas as pd
from nautilus_trader.core import UUID4
from nautilus_trader.model import (
    AggressorSide,
    LimitOrder,
    OrderSide,
    TimeInForce,
    TradeId,
    TradeTick,
    TrailingOffsetType,
    TrailingStopMarketOrder,
    TriggerType,
)

from alpaca_adapter.catalog import Catalog, aggregate
from alpaca_adapter.config import Settings
from alpaca_adapter.guards import check_funding
from alpaca_adapter.health import Health
from alpaca_adapter.journal import Journal
from alpaca_adapter.operations import apply_actions
from alpaca_adapter.order_payload import payload
from alpaca_adapter.primitives import iid, price, qty
from alpaca_adapter.reports import order_report
from alpaca_adapter.transport import Transport
from tests.fixtures import ROW, execution, market


class Runtime(IsolatedAsyncioTestCase):
    def test_modes(self):
        for kwargs in [
            {"feed": "bad"},
            {"mode": "test"},
            {"capital": -1},
            {"fee_bps": -1},
            {"symbols": ("MU", "MU")},
            {"mode": "paper", "latency_ms": 2},
        ]:
            with self.assertRaises(ValueError):
                Settings(**kwargs)
        with self.assertRaises(ValueError):
            Settings(mode="live").build()
        engine = Settings(mode="backtest", fee_bps=15, latency_ms=2).build()
        engine.dispose()

    async def test_read_only(self):
        with (
            patch.dict(
                os.environ, {"ALPACA_LIVE_API_KEY": "x", "ALPACA_LIVE_API_SECRET": "y"}
            ),
            self.assertRaises(PermissionError),
        ):
            await Transport("live").request("/orders", "POST", {})
        with (
            patch("alpaca_adapter.transport.credentials", return_value=("x", "y")),
            self.assertRaises(PermissionError),
        ):
            await Transport(read_only=True).request("/orders", "DELETE")

    async def test_health(self):
        h = Health(True, 60, data=True, orders=True)
        h.subscriptions.add(("quotes", "MU"))
        h.confirmed = h.subscriptions.copy()
        self.assertFalse(h.status()["ready"])
        h.last[("quotes", "MU")] = time.time()
        self.assertTrue(h.status()["ready"])
        h.halted.add("MU")
        self.assertFalse(h.status()["ready"])
        async with await h.serve(0) as server:
            reader, writer = await asyncio.open_connection(
                "127.0.0.1", server.sockets[0].getsockname()[1]
            )
            writer.write(b"GET /ready HTTP/1.0\r\n\r\n")
            self.assertIn(b"503", await reader.read())
            writer.close()
            await writer.wait_closed()

    def test_funding(self):
        account = {
            "status": "ACTIVE",
            "currency": "USD",
            "cash": "100",
            "buying_power": "1000",
        }
        order = payload(market())
        check_funding(order, account, [], [], 50)
        with self.assertRaises(ValueError):
            check_funding(order, account, [], [], 51)
        with self.assertRaises(ValueError):
            check_funding(order, account, [], [dict(ROW, limit_price="1")], 50)
        with self.assertRaises(ValueError):
            check_funding(
                dict(order, side="sell"),
                account,
                [{"symbol": "MU", "qty": "3"}],
                [dict(ROW, side="sell")],
            )

    def test_orders(self):
        o = market()
        args = [
            o.trader_id,
            o.strategy_id,
            o.instrument_id,
            o.client_order_id,
            OrderSide.BUY,
        ]
        for tif, expected in [
            (TimeInForce.AT_THE_OPEN, "opg"),
            (TimeInForce.AT_THE_CLOSE, "cls"),
            (TimeInForce.DAY, "day"),
        ]:
            extended = tif == TimeInForce.DAY
            order = LimitOrder(
                *args,
                qty("0.5" if extended else "1"),
                price("10.00"),
                tif,
                False,
                False,
                False,
                UUID4(),
                1,
                tags=["ALPACA_EXTENDED"] if extended else None,
            )
            body = payload(order)
            self.assertEqual(body["time_in_force"], expected)
            self.assertEqual(body["extended_hours"], extended)
            self.assertEqual(
                order_report({**ROW, **body}, execution().account_id, 10).time_in_force,
                tif,
            )
        trailing = TrailingStopMarketOrder(
            *args,
            qty(1),
            None,
            TriggerType.DEFAULT,
            Decimal(150),
            TrailingOffsetType.BASIS_POINTS,
            TimeInForce.DAY,
            False,
            False,
            UUID4(),
            1,
        )
        body = payload(trailing)
        self.assertEqual(body["trail_percent"], "1.5")
        self.assertEqual(
            order_report({**ROW, **body}, execution().account_id, 10).trailing_offset,
            Decimal(150),
        )

    def test_audit(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            j = Journal("paper", "test", root)
            for _ in range(2):
                j.record("a", ROW)
            j.backup(root / "backup.db")
            db = sqlite3.connect(root / "backup.db")
            self.assertEqual(db.execute("SELECT COUNT(*) FROM events").fetchone()[0], 1)
            db.close()

    def test_events(self):
        events = [
            {
                "kind": "forward_splits",
                "symbol": "MU",
                "new_rate": 2,
                "old_rate": 1,
                "ex_date": "2026-01-02",
            },
            {
                "kind": "cash_dividends",
                "symbol": "MU",
                "ex_date": "2026-02-01",
                "payable_date": "2026-02-05",
                "rate": 0.25,
                "id": "div",
            },
        ]
        positions = {"MU": 4}
        pending = {}
        for day in ("2026-01-02", "2026-02-01"):
            self.assertEqual(apply_actions(day, positions, events, pending), 0)
        self.assertEqual(positions["MU"], 8)
        positions.clear()
        self.assertEqual(apply_actions("2026-02-05", positions, events, pending), 2)
        self.assertEqual(apply_actions("2026-02-06", positions, events, pending), 0)

    async def test_catalog_repair(self):
        day = "2026-10-01"
        opening = pd.Timestamp(day + "T13:30:00Z")
        closing = opening + pd.Timedelta(minutes=10)
        source = AsyncMock()
        source.sessions.return_value = [(day, opening, closing)]
        ticks = [
            TradeTick(
                iid("MU"),
                price("10.00"),
                qty(2),
                AggressorSide.NO_AGGRESSOR,
                TradeId(str(i)),
                opening.value + i * 10**9,
                opening.value + i * 10**9,
            )
            for i in range(4)
        ]
        source.ticks.return_value = ticks
        with TemporaryDirectory() as root:
            catalog = Catalog(root, "iex")
            for _ in range(2):
                await catalog.sync(source, ["MU"], day, day, ["trades"])
            source.ticks.assert_awaited_once()
            next(Path(root).rglob("*.parquet")).write_bytes(b"corrupt")
            await catalog.sync(source, ["MU"], day, day, ["trades"])
            self.assertEqual(source.ticks.await_count, 2)
            self.assertEqual(catalog.read("MU", day, "trades")[0], ticks)
        for unit, step in [("TICK", 2), ("VALUE", 40), ("VOLUME", 4), ("SECOND", 2)]:
            bars = aggregate(ticks, unit, step, opening.value, closing.value)
            self.assertEqual(len(bars), 2)
            self.assertEqual(str(bars[0].volume), "4")

    def test_broker_price_and_trade_identity(self):
        from alpaca_adapter.data import quote_prices
        from alpaca_adapter.reports import fill_report

        bid, ask = quote_prices({"bp": 342.1, "ap": 342.15}, 2)
        self.assertEqual((str(bid), str(ask)), ("342.10", "342.15"))
        uid = "00000000-0000-4000-8000-000000000001"
        activity = dict(
            ROW,
            id="20250102120000000::" + uid,
            order_id="ord",
            price="342.09",
            transaction_time=ROW["updated_at"],
        )
        report = fill_report(activity, execution().account_id, 10)
        self.assertEqual(str(report.trade_id), uid)

    def test_native_id_mapping_and_atomic_list(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            j = Journal("paper", "binding", root)
            bodies = [
                payload(market()),
                dict(payload(market()), client_order_id="exit"),
            ]
            self.assertTrue(j.reserve_many(bodies))
            self.assertFalse(
                j.reserve_many([dict(bodies[0], client_order_id="third"), bodies[1]])
            )
            self.assertNotIn("third", j.pending())
            j.bind("exit", "broker-generated", bodies[1])
            restored = Journal("paper", "binding", root)
            self.assertEqual(restored.bindings(), {"exit": "broker-generated"})
            self.assertFalse(Journal("live", "binding", root).bindings())

    async def test_replace_reconciliation(self):
        from types import SimpleNamespace

        c = execution()
        c.orders.bind("order-1", "alias", "new")
        c.api.request.return_value = [
            dict(ROW, status="replaced"),
            dict(ROW, client_order_id="alias", id="new"),
        ]
        reports = await c._generate_order_status_reports(
            SimpleNamespace(open_only=False, start=None, end=None, instrument_id=None)
        )
        self.assertEqual(len(reports), 1)
        self.assertEqual(str(reports[0].client_order_id), "order-1")
        self.assertEqual(str(reports[0].venue_order_id), "new")

    def test_oco_oto_payloads(self):
        from types import SimpleNamespace

        from alpaca_adapter.linked import linked_payload, match_group

        common = {
            "qty": "1",
            "time_in_force": "day",
            "extended_hours": False,
            "symbol": "MU",
            "side": "sell",
        }
        entry = SimpleNamespace(
            row=dict(common, type="market", side="buy", client_order_id="parent")
        )
        profit = SimpleNamespace(
            row=dict(common, type="limit", limit_price="120", client_order_id="profit"),
            parent_order_id="parent",
            linked_order_ids=["stop"],
        )
        stop = SimpleNamespace(
            row=dict(common, type="stop", stop_price="100", client_order_id="stop"),
            parent_order_id="parent",
            client_order_id="stop",
        )
        for orders, kind in [
            ([entry, profit], "oto"),
            ([entry, stop, profit], "bracket"),
            ([profit, stop], "oco"),
        ]:
            request, rows = linked_payload(orders, lambda o: o.row)
            self.assertEqual(request["order_class"], kind)
            legs = [
                dict(r, id=str(i), client_order_id=f"broker-{i}")
                for i, r in enumerate(rows[1:])
            ]
            parent = dict(rows[0], id="root", order_class=kind, legs=legs[::-1])
            self.assertEqual(match_group(rows, parent), [parent, *legs])
            legs[0]["id"] = "root"
            with self.assertRaisesRegex(RuntimeError, "identities"):
                match_group(rows, parent)
        stop.row["stop_price"] = "125"
        with self.assertRaises(ValueError):
            linked_payload([entry, profit, stop], lambda o: o.row)

    def test_notional_reconciliation(self):
        from alpaca_adapter.reports import reportable

        row = dict(ROW, qty=None, notional="100", status="canceled")
        self.assertFalse(reportable(row))
        row.update(status="new")
        with self.assertRaises(RuntimeError):
            reportable(row)
        row.update(status="filled", filled_qty="0.5", filled_avg_price="200")
        self.assertTrue(reportable(row))
        self.assertEqual(
            str(order_report(row, execution().account_id, 10).quantity), "0.5"
        )

    def test_single_writer(self):
        with TemporaryDirectory() as tmp:
            journal = Journal("paper", "account", Path(tmp))
            with journal.claim():
                with self.assertRaises(RuntimeError):
                    journal.claim()
                with Journal("live", "account", Path(tmp)).claim():
                    pass
            journal.claim().close()
