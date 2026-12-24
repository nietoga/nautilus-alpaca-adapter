"""IEX or SIP quotes around a scheduled execution, cached in raw broker units."""

import asyncio
import json
from pathlib import Path
from tempfile import NamedTemporaryFile

import pandas as pd

from .history import history
from .transport import Transport


async def snapshots(schedule, directory, *, offline=False, feed="iex"):
    if feed not in ("iex", "sip"):
        raise ValueError("Unknown feed")
    root = Path(directory) if feed == "iex" else Path(directory) / "sip"
    root.mkdir(exist_ok=True, parents=True)
    pool = asyncio.Semaphore(5)
    api = None

    async def load(symbol, day, close):
        nonlocal api
        # A recent quote at each cutoff plus a one-second latency scenario.
        start = close - pd.Timedelta(seconds=90)
        end = close - pd.Timedelta(seconds=59)
        path = root / f"{symbol}-{close.value}.json"
        if path.exists():
            return json.loads(path.read_text())
        if offline:
            raise FileNotFoundError(path)
        if api is None:
            api = Transport(read_only=True)
        async with pool:
            bars = await history(
                api,
                symbol,
                "bars",
                str(day.date()),
                str(day.date()) + "T23:59:59Z",
                frame="1Day",
                feed="iex",  # The execution study holds daily marks constant across quote feeds.
            )
            quotes = []
            for cutoff in (end - pd.Timedelta(seconds=1), end):
                page = await api.request(
                    f"/stocks/{symbol}/quotes",
                    data=True,
                    feed=feed,
                    start=start.isoformat(),
                    end=cutoff.isoformat(),
                    sort="desc",
                    limit=1,
                )
                if page["symbol"] != symbol or not page["quotes"]:
                    raise ValueError(f"Missing {feed} quote for {symbol} at {cutoff}")
                quotes.extend(page["quotes"])
        if len(bars) != 1 or not quotes:
            raise ValueError(f"Missing raw data for {symbol} {day}")
        value = {"bar": bars[0], "quotes": quotes}
        with NamedTemporaryFile(mode="w", dir=root, delete=False) as tmp:
            json.dump(value, tmp)
        Path(tmp.name).replace(path)
        return value

    keys = list(schedule)
    data = await asyncio.gather(*(load(s, d, schedule[s, d]) for s, d in keys))
    return dict(zip(keys, data, strict=True))
