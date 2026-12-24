"""Account operations scoped to one broker identity."""

import asyncio
import json
import time
from decimal import Decimal
from pathlib import Path
from tempfile import NamedTemporaryFile

import pandas as pd

from .costs import execution_costs
from .journal import Journal
from .ownership import reconcile_allocations

_FINAL = ("canceled", "expired", "filled", "rejected")


async def inspect_account(api):
    start = time.time()
    snapshot, clock, orders, positions = await asyncio.gather(
        api.request("/account"),
        api.request("/clock"),
        api.request("/orders", status="open", limit=500),
        api.request("/positions"),
    )
    skew = abs(pd.Timestamp(clock["timestamp"]).timestamp() - (time.time() + start) / 2)
    if (
        len(orders) >= 500
        or snapshot["status"] != "ACTIVE"
        or snapshot["trading_blocked"]
        or skew > 10
    ):
        raise RuntimeError("Incomplete, blocked or unsynchronized account")
    return {
        "mode": api.mode,
        "open": clock["is_open"],
        "skew_seconds": round(skew, 3),
        "orders": len(orders),
        "positions": len(positions),
    }


async def allocation_snapshot(api):
    account = await api.request("/account")
    journal = Journal(api.mode, account["id"])
    positions = await api.request("/positions")
    allocations = await asyncio.to_thread(journal.allocations)
    differences = reconcile_allocations(allocations, positions)
    return {
        "allocations": allocations,
        "performance": await asyncio.to_thread(journal.performance),
        "unassigned": differences,
        "matched": not differences and all(row["shares"] >= 0 for row in allocations),
    }


async def emergency_cancel(api):
    """Cancel journal-owned orders only. STOP remains active."""
    journal = Journal(api.mode, (await api.request("/account"))["id"])
    journal.stop.touch()
    aliases = journal.bindings()
    venues = journal.venues()
    pending = {
        aliases.get(cid, cid): {**body, "client_order_id": aliases.get(cid, cid)}
        for cid, body in journal.pending().items()
    }
    orders = await api.request("/orders", status="open", limit=500)
    if len(orders) >= 500:
        raise RuntimeError("Incomplete order list")
    sent = set()
    confirmed = {aliases.get(cid, cid): venue for cid, venue in venues.items()}
    for row in orders:
        if row["client_order_id"] in pending:
            if confirmed.get(row["client_order_id"]) != row["id"]:
                continue
            from .journal import verify_identity

            verify_identity(pending[row["client_order_id"]], row)
            await api.request("/orders/" + row["id"], "DELETE")
            sent.add(row["client_order_id"])
    for cid in pending:
        for delay in (0.5, 1, 2, 4, 0):
            row = await api.request("/orders:by_client_order_id", client_order_id=cid)
            if cid not in sent or row["status"] in _FINAL:
                break
            await asyncio.sleep(delay)
        if row["client_order_id"] != cid or (
            cid in confirmed and confirmed[cid] != row["id"]
        ):
            raise RuntimeError("Cancellation identity mismatch")
        journal.record(cid, row)
        if row["status"] not in _FINAL:
            raise RuntimeError("Cancellation pending, verify before resuming")
    return {"checked": len(pending)}


async def activities(
    api, after, opening_cash=None, *, benchmark_feed=None, max_age_seconds=120
):
    executions = []
    fee_entries = 0
    if benchmark_feed and opening_cash is None:
        raise ValueError("Audit requires opening cash")
    before = await api.request("/account")
    journal = Journal(api.mode, before["id"])
    fills = Decimal(0)
    count = 0
    totals: dict[str, Decimal] = {}
    token = None
    seen = set()
    while True:
        page = await api.request(
            "/account/activities",
            after=after,
            page_size=100,
            page_token=token,
            direction="asc",
        )
        for row in page:
            if row["id"] in seen:
                raise ValueError("Repeated account activity")
            seen.add(row["id"])
            journal.statement_entry(row)
            kind = row["activity_type"]
            if kind in ("FEE", "CFEE"):
                fee_entries += 1
            if kind == "FILL" and opening_cash is not None:
                if benchmark_feed:
                    executions.append(row)
                sign = {"buy": -1, "sell": 1}[row["side"]]
                fills += sign * Decimal(row["price"]) * Decimal(row["qty"])
                count += 1
            elif row.get("net_amount") is not None:
                totals[kind] = totals.get(kind, Decimal(0)) + Decimal(row["net_amount"])
            elif opening_cash is not None:
                raise ValueError("Missing activity cash amount")
        if len(page) < 100:
            amounts = {k: str(v) for k, v in totals.items()}
            if opening_cash is None:
                return amounts
            details = {}
            if benchmark_feed:
                details = await execution_costs(
                    api, executions, benchmark_feed, max_age_seconds
                )
                details["fee_entries"] = fee_entries
                details["fee_net_usd"] = (
                    str(sum(totals.get(k, Decimal(0)) for k in ("FEE", "CFEE")))
                    if fee_entries
                    else None
                )
            after_snapshot = await api.request("/account")
            if before["currency"] != "USD" or any(
                before[k] != after_snapshot[k] for k in ("id", "currency", "cash")
            ):
                raise RuntimeError("Account changed during audit")
            difference = Decimal(before["cash"]) - (
                Decimal(opening_cash) + fills + sum(totals.values())
            )
            return {
                "net_amounts": amounts,
                "fills": count,
                "fill_cash": str(fills),
                "difference": str(difference),
                **details,
                "matched": abs(difference) < Decimal("0.005")
                and not details.get("order_mismatches"),
            }
        token = page[-1]["id"]


async def actions(api, symbols, start, end, target):
    events: dict[str, dict] = {}
    token = None
    seen = set()
    while True:
        page = await api.request(
            "/corporate-actions",
            data=True,
            symbols=",".join(symbols),
            start=start,
            end=end,
            page_token=token,
        )
        for kind, rows in (page["corporate_actions"] or {}).items():
            for row in rows:
                event = {**row, "kind": kind}
                if events.setdefault(row["id"], event) != event:
                    raise ValueError("Conflicting corporate action pages")
        token = page.get("next_page_token")
        if not token:
            break
        if token in seen:
            raise RuntimeError("Repeated corporate action page")
        seen.add(token)
    target.parent.mkdir(parents=True, exist_ok=True)
    # A running execution node may be reading the previous snapshot.
    with NamedTemporaryFile("w", dir=target.parent, delete=False) as output:
        temporary = Path(output.name)
        try:
            json.dump(list(events.values()), output, indent=2, allow_nan=False)
            output.close()
            temporary.replace(target)
        finally:
            temporary.unlink(missing_ok=True)
    return {"events": len(events)}


def apply_actions(day, positions, events, receivables):
    """Advance an external ledger at session open in ISO date order."""
    for event in events:
        if event["ex_date"] != day:
            continue
        symbol = event["symbol"]
        n = positions.get(symbol, 0)
        if not n:
            continue
        if event["kind"] == "cash_dividends":
            receivables[event["id"]] = (
                event["payable_date"],
                Decimal(str(event["rate"])) * n,
            )
        elif event["kind"] in ("forward_splits", "reverse_splits"):
            positions[symbol] = (
                Decimal(n)
                * Decimal(str(event["new_rate"]))
                / Decimal(str(event["old_rate"]))
            )
        else:
            raise ValueError("Unsupported corporate event")
    return sum(
        (
            receivables.pop(k)[1]
            for k, (date, _) in list(receivables.items())
            if date <= day
        ),
        Decimal(0),
    )
