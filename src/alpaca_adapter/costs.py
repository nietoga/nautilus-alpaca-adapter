"""Compare broker executions against order totals and pre-submission quotes."""

from collections import defaultdict
from decimal import Decimal

import pandas as pd

from .guards import amount


async def execution_costs(api, fills, feed, max_age_seconds):
    groups = defaultdict(list)
    for fill in fills:
        groups[fill["order_id"]].append(fill)
    mismatches = 0
    unavailable = 0
    reference = Decimal(0)
    slippage = Decimal(0)
    for oid, rows in groups.items():
        order = await api.request("/orders/" + oid)
        side = order["side"]
        if (
            order["id"] != oid
            or side not in ("buy", "sell")
            or any(r["side"] != side or r["symbol"] != order["symbol"] for r in rows)
        ):
            raise ValueError("Fill identity differs from broker order")
        quantity = Decimal(0)
        notional = Decimal(0)
        for row in rows:
            shares = amount(row["qty"])
            price = amount(row["price"])
            if min(shares, price) <= 0:
                raise ValueError("Invalid fill quantity or price")
            quantity += shares
            notional += price * shares
        if quantity != amount(order["filled_qty"]) or abs(
            notional - quantity * amount(order["filled_avg_price"])
        ) >= Decimal("0.005"):
            mismatches += 1
        submitted = pd.Timestamp(order["submitted_at"])
        start = submitted - pd.Timedelta(seconds=max_age_seconds)
        page = await api.request(
            "/stocks/" + order["symbol"] + "/quotes",
            data=True,
            feed=feed,
            start=start.isoformat(),
            end=submitted.isoformat(),
            sort="desc",
            limit=1,
        )
        if page.get("symbol") != order["symbol"]:
            raise ValueError("Unexpected benchmark symbol")
        quotes = page["quotes"]
        if not quotes:
            unavailable += 1
            continue
        quote = quotes[0]
        bid, ask = amount(quote["bp"]), amount(quote["ap"])
        if (
            not start <= pd.Timestamp(quote["t"]) <= submitted
            or not 0 < bid <= ask
            or min(quote["bs"], quote["as"]) <= 0
        ):
            unavailable += 1
            continue
        benchmark = quantity * (ask if side == "buy" else bid)
        reference += benchmark
        slippage += (notional - benchmark) if side == "buy" else (benchmark - notional)
    return {
        "mode": api.mode,
        "feed": feed,
        "orders_checked": len(groups),
        "order_mismatches": mismatches,
        "orders_without_quote": unavailable,
        "slippage_usd": str(slippage) if reference else None,
        "slippage_bps": str(round(slippage * 10000 / reference, 4))
        if reference
        else None,
    }
