"""Immutable, verified Nautilus partitions for regular US equity sessions."""

import asyncio
import hashlib
import json
import logging
from decimal import Decimal
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Protocol
from uuid import uuid4

import pandas as pd
from nautilus_trader.model import (
    AggressorSide,
    Bar,
    BarType,
    QuoteTick,
    TradeId,
    TradeTick,
)
from nautilus_trader.persistence import ParquetDataCatalog

from .history import history
from .primitives import SHARES_SINCE, iid, price, qty, quote_size, stamp

log = logging.getLogger(__name__)


class Source(Protocol):
    async def sessions(self, start, end): ...
    async def ticks(self, symbol, kind, start, end): ...


class AlpacaSource:
    def __init__(self, api):
        self.api = api

    async def sessions(self, start, end):
        rows = await self.api.request("/calendar", start=start, end=end)
        return [
            (
                r["date"],
                *(
                    pd.Timestamp(
                        r["date"] + " " + r[k], tz="America/New_York"
                    ).tz_convert("UTC")
                    for k in ("open", "close")
                ),
            )
            for r in rows
        ]

    async def ticks(self, symbol, kind, start, end):
        rows = await history(
            self.api,
            symbol,
            kind,
            start.isoformat(),
            end.isoformat(),
            feed=self.api.feed,
        )
        result: list[QuoteTick | TradeTick] = []
        for row in rows:
            t = stamp(row["t"])
            if t < start.value or t > end.value:
                raise ValueError("Unexpected session timestamp")
            if kind == "quotes":
                if (
                    row["bp"] <= 0
                    or row["bp"] > row["ap"]
                    or min(row["as"], row["bs"]) <= 0
                ):
                    continue
                result.append(
                    QuoteTick(
                        iid(symbol),
                        price(f"{row['bp']:.6f}"),
                        price(f"{row['ap']:.6f}"),
                        quote_size(row["bs"], t),
                        quote_size(row["as"], t),
                        t,
                        t,
                    )
                )
            else:
                if row["p"] <= 0 or row["s"] <= 0:
                    raise ValueError("Invalid trade")
                result.append(
                    TradeTick(
                        iid(symbol),
                        price(f"{row['p']:.6f}"),
                        qty(row["s"]),
                        AggressorSide.NO_AGGRESSOR,
                        TradeId(f"{row['x']}-{row['i']}"),
                        t,
                        t,
                    )
                )
        return result


def aggregate(ticks, kind, step, session_open, session_close):
    """Whole trades, UTC nanosecond session bounds, partial tail omitted."""
    if (
        kind not in ("SECOND", "MINUTE", "HOUR", "TICK", "VOLUME", "VALUE")
        or type(step) is not int
        or step <= 0
    ):
        raise ValueError("Unsupported bar specification")
    period = {"SECOND": 1, "MINUTE": 60, "HOUR": 3600}.get(kind, 0) * step * 10**9
    bucket: list[TradeTick] = []
    count = Decimal(0)
    end = None
    result = []
    previous = session_open

    def emit(t):
        prices = [q.price for q in bucket]
        result.append(
            Bar(
                bt,
                prices[0],
                max(prices, key=lambda p: p.as_decimal()),
                min(prices, key=lambda p: p.as_decimal()),
                prices[-1],
                qty(sum((Decimal(str(q.size)) for q in bucket), Decimal(0))),
                t,
                t,
            )
        )

    for tick in ticks:
        if not previous <= tick.ts_event <= session_close:
            raise ValueError("Unordered or out-of-session tick")
        if end is None:
            bt = BarType.from_str(f"{tick.instrument_id}-{step}-{kind}-LAST-EXTERNAL")
        elif bt.instrument_id != tick.instrument_id:
            raise ValueError("Mixed instruments")
        previous = tick.ts_event
        if period:
            if end and tick.ts_event >= end and bucket:
                emit(end)
                bucket = []
            end = session_open + ((previous - session_open) // period + 1) * period
        else:
            end = previous
            amount = Decimal(str(tick.size))
            count += (
                1
                if kind == "TICK"
                else amount
                if kind == "VOLUME"
                else amount * Decimal(str(tick.price))
            )
        bucket.append(tick)
        if not period and count >= step:
            emit(previous)
            count = Decimal(0)
            bucket = []
    if period and bucket and end <= session_close:
        emit(end)
    return result


def digest(path):
    h = hashlib.sha256()
    for file in sorted(path.rglob("*.parquet")):
        h.update(str(file.relative_to(path)).encode())
        with file.open("rb") as stream:
            h.update(hashlib.file_digest(stream, "sha256").digest())
    return h.hexdigest()


def in_round_lots(meta, kind):
    """Earlier versions stored Alpaca's quote sizes without converting them."""
    return (
        kind == "quotes"
        and meta.get("sizes") != "shares"
        and meta["open"] < SHARES_SINCE
    )


class Catalog:
    def __init__(self, root, feed):
        if feed not in ("iex", "sip"):
            raise ValueError("Unknown feed")
        self.root = Path(root).resolve() / feed

    def read(self, symbol, day, kind, pinned=None):
        iid(symbol)
        if str(pd.Timestamp(day).date()) != day or kind not in ("quotes", "trades"):
            raise ValueError("Invalid partition")
        folder = self.root / symbol / day / kind
        meta = (
            pinned
            if pinned is not None
            else json.loads((folder / "current.json").read_text())
        )
        if len(meta["version"]) != 32 or not meta["version"].isalnum():
            raise ValueError("Invalid partition version")
        path = folder / meta["version"]
        if path.parent != folder or not path.is_dir() or digest(path) != meta["sha256"]:
            raise ValueError("Damaged partition")
        db = ParquetDataCatalog(str(path))
        rows = getattr(db, "query_" + kind)([str(iid(symbol))])
        if not rows or len(rows) != meta["rows"]:
            raise ValueError("Incomplete partition")
        if in_round_lots(meta, kind):
            log.warning(
                "%s quote sizes on %s are in round lots. Run sync to convert them",
                symbol,
                day,
            )
        return rows, meta

    async def sync(
        self,
        source: Source,
        symbols,
        start,
        end,
        kinds=("quotes", "trades"),
        refresh=False,
    ):
        sessions = await source.sessions(start, end)
        if not sessions:
            raise ValueError("No sessions")
        lock = asyncio.Semaphore(3)

        async def partition(symbol, session, kind):
            day, opening, closing = session
            if closing > pd.Timestamp.now(tz="UTC"):
                raise ValueError("Session still open")
            iid(symbol)
            if kind not in ("quotes", "trades") or str(pd.Timestamp(day).date()) != day:
                raise ValueError("Invalid partition")
            async with lock:
                if not refresh:
                    try:
                        meta = self.read(symbol, day, kind)[1]
                        if not in_round_lots(meta, kind):
                            return meta
                    except OSError, KeyError, ValueError:
                        pass
                rows = await source.ticks(symbol, kind, opening, closing)
                if not rows or any(
                    r.instrument_id != iid(symbol)
                    or not opening.value <= r.ts_event <= closing.value
                    or r.ts_init != r.ts_event
                    or (i and rows[i - 1].ts_init > r.ts_init)
                    for i, r in enumerate(rows)
                ):
                    raise ValueError(f"Invalid {symbol} {day} {kind} data")
                folder = self.root / symbol / day / kind
                path = folder / uuid4().hex
                path.mkdir(parents=True)
                db = ParquetDataCatalog(str(path))
                getattr(db, "write_" + kind)(rows)
                if getattr(db, "query_" + kind)([str(iid(symbol))]) != rows:
                    raise ValueError("Catalog round trip failed")
                meta = {
                    "version": path.name,
                    "sha256": digest(path),
                    "rows": len(rows),
                    "open": opening.value,
                    "close": closing.value,
                }
                if kind == "quotes":
                    meta["sizes"] = "shares"
                with NamedTemporaryFile(mode="w", dir=folder, delete=False) as tmp:
                    json.dump(meta, tmp)
                Path(tmp.name).replace(folder / "current.json")
                return meta

        return await asyncio.gather(
            *(
                partition(s, d, k)
                for s in sorted(set(symbols))
                for d in sessions
                for k in kinds
            )
        )
