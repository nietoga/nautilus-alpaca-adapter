"""Historical Alpaca data shared by LiveNode and offline BacktestEngine."""

import json
from pathlib import Path

import pandas as pd
from nautilus_trader.model import Bar
from nautilus_trader.persistence import ParquetDataCatalog

from .precision import increment, tick_price
from .primitives import market_price, price, qty, stamp
from .symbols import validate_symbol

__all__ = [
    "bar",
    "daily_history",
    "history",
    "price",
    "qty",
    "session_closes",
    "session_day",
    "stamp",
]

INTERVALS = {
    "1-MINUTE-LAST": 60 * 1_000_000_000,
    "1-HOUR-LAST": 3600 * 1_000_000_000,
}


def bar(bt, row, now, digits, closed=None):
    """Alpaca labels a bar with its start. Nautilus expects the close."""
    if closed is None:
        closed = stamp(row["t"]) + INTERVALS[str(bt.spec)]
    o, h, l, c = (market_price(row[k], digits) for k in "ohlc")
    return Bar(bt, o, h, l, c, qty(row["v"]), closed, now)


def session_day(row):
    return str(pd.Timestamp(row["t"]).tz_convert("America/New_York").date())


async def session_closes(api, rows):
    """Map each daily bar's session to its exchange close, including half days."""
    if not rows:
        return {}
    days = [session_day(row) for row in rows]
    return {
        r["date"]: pd.Timestamp(
            r["date"] + " " + r["close"], tz="America/New_York"
        ).value
        for r in await api.request("/calendar", start=min(days), end=max(days))
    }


async def history(
    api,
    symbol,
    kind,
    start,
    end,
    *,
    frame=None,
    limit=None,
    adjustment="raw",
    feed="iex",
):
    if feed not in ("iex", "sip"):
        raise ValueError("Invalid feed")
    if kind not in ("bars", "quotes", "trades"):
        raise ValueError("Invalid historical data request")
    validate_symbol(symbol)
    options = {"timeframe": frame, "adjustment": adjustment} if kind == "bars" else {}
    rows: list[dict] = []
    token = None
    seen = set()
    while True:
        page = await api.request(
            f"/stocks/{symbol}/{kind}",
            data=True,
            start=start,
            end=end,
            feed=feed,
            limit=min(10000, limit or 10000),
            page_token=token,
            **options,
        )
        rows.extend(page[kind] or [])
        following = page.get("next_page_token")
        if not following or (limit and len(rows) >= limit):
            break
        if following in seen:
            raise RuntimeError("Stalled Alpaca pagination")
        seen.add(following)
        token = following
    return rows[: limit or None]


async def daily_history(
    symbols,
    start,
    end,
    cache,
    *,
    offline=False,
    tick_sizes=None,
    adjustment="split",
    feed="iex",
):
    """Cache raw or split-adjusted bars. Mark data available only at exchange close."""
    from nautilus_trader.model import BarType

    from .transport import Transport

    if adjustment not in ("raw", "split"):
        raise ValueError("Unsupported price adjustment")
    if feed not in ("iex", "sip"):
        raise ValueError("Invalid feed")
    cache = Path(cache)
    if feed == "sip":
        cache = cache / "sip"
    if adjustment == "raw":
        cache = cache / "raw"
    cache.mkdir(parents=True, exist_ok=True)
    first = pd.Timestamp(start).date().isoformat()
    last = pd.Timestamp(end).date().isoformat()
    api = None

    async def fetch(key):
        nonlocal api
        file = cache / f"{first}_{last}_{key}.json"
        if key == "calendar":
            for candidate in sorted(cache.glob("*_calendar.json")):
                lo, hi, _ = candidate.name.split("_", 2)
                if lo <= first and hi >= last:
                    return [
                        r
                        for r in json.loads(candidate.read_text())
                        if first <= r["date"] <= last
                    ]
            if offline:
                raise FileNotFoundError(file)
            if api is None:
                api = Transport(feed=feed, read_only=True)
            data = await api.request("/calendar", start=first, end=last)
        else:
            existing: dict[str, dict] = {}
            # Prefer exact snapshots. Never mix conflicting split bases.
            candidates = (
                [file] if file.exists() else sorted(cache.glob(f"*_{key}.json"))
            )
            for candidate in candidates:
                rows = json.loads(candidate.read_text())
                seen = set()
                for row in rows:
                    day = session(row)
                    if day not in closes:
                        continue
                    if day in seen or (day in existing and existing[day] != row):
                        raise ValueError(
                            f"Duplicate or conflicting {key} session {day}"
                        )
                    existing[day] = row
                    seen.add(day)
            missing = [d for d in closes if d not in existing]
            if missing:
                if offline:
                    raise FileNotFoundError(
                        f"{key} missing {missing[0]} through {missing[-1]}"
                    )
                if api is None:
                    api = Transport(feed=feed, read_only=True)
                dates = list(closes)
                lo = dates[max(0, dates.index(missing[0]) - 1)]
                hi = dates[min(len(dates) - 1, dates.index(missing[-1]) + 1)]

                async def download(a, b):
                    rows = await history(
                        api,
                        key,
                        "bars",
                        a,
                        b + "T23:59:59Z",
                        frame="1Day",
                        adjustment=adjustment,
                        feed=feed,
                    )
                    mapped = {session(r): r for r in rows}
                    if len(mapped) != len(rows) or set(mapped) != {
                        d for d in dates if a <= d <= b
                    }:
                        raise ValueError(f"Incomplete or duplicate download for {key}")
                    return mapped

                patch = await download(lo, hi)
                if any(existing[d] != patch[d] for d in existing.keys() & patch.keys()):
                    existing = await download(dates[0], dates[-1])
                else:
                    existing.update(patch)
            data = [existing[d] for d in closes]
            if not missing:
                return data
        if not data:
            raise ValueError(f"No rows for {key}")
        from tempfile import NamedTemporaryFile

        with NamedTemporaryFile(mode="w", dir=cache, delete=False) as tmp:
            json.dump(data, tmp)
        Path(tmp.name).replace(file)
        return data

    def session(row):
        return str(pd.Timestamp(row["t"]).tz_convert("America/New_York").date())

    sessions = await fetch("calendar")
    closes = {
        r["date"]: pd.Timestamp(
            r["date"] + " " + r["close"], tz="America/New_York"
        ).value
        for r in sessions
    }
    if list(closes) != sorted(closes) or len(closes) != len(sessions):
        raise ValueError("Invalid session calendar")
    if not closes or max(closes.values()) > pd.Timestamp.now(tz="UTC").value:
        raise ValueError("Incomplete session")
    series = {}
    for symbol in sorted(set(symbols)):
        validate_symbol(symbol)
        bt = BarType.from_str(symbol + ".ALPACA-1-DAY-LAST-EXTERNAL")
        step = increment((tick_sizes or {}).get(symbol, "0.01"))
        root = cache / "catalog" / f"{feed}-{adjustment}-{first}-{last}-{step:f}"
        root.mkdir(exist_ok=True, parents=True)
        catalog = ParquetDataCatalog(str(root.resolve()))
        stored = catalog.query_bars([str(bt)])
        if stored:
            if [b.ts_init for b in stored] != list(closes.values()):
                raise ValueError(f"Incomplete catalog for {symbol}")
            series[symbol] = stored
            continue
        rows = await fetch(symbol)
        bars = []
        for r in rows:
            day = session(r)
            if day not in closes:
                continue
            # Round executable prices to the equity tick size.
            o, h, l, c = (tick_price(r[k], step) for k in "ohlc")
            bars.append(Bar(bt, o, h, l, c, qty(r["v"]), closes[day], closes[day]))
        if [b.ts_init for b in bars] != list(closes.values()):
            raise ValueError(f"Missing, duplicate, or unordered {symbol} sessions")
        catalog.write_bars(bars)
        series[symbol] = catalog.query_bars([str(bt)])
        if series[symbol] != bars:
            raise RuntimeError(f"Catalog round trip failed for {symbol}")
    return series
