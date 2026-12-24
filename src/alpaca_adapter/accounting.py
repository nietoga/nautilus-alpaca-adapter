"""Replay owned equity executions and ex-date events in exchange time."""

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
SPLITS = {"forward_splits", "reverse_splits"}


def today():
    return datetime.now(NY).date()


def normalize(event):
    kind = event["kind"]
    if (
        not event["id"]
        or not event["symbol"]
        or kind not in SPLITS | {"cash_dividends"}
    ):
        raise ValueError("Unsupported corporate action")
    ex = date.fromisoformat(event["ex_date"])
    row = {
        "kind": kind,
        "symbol": event["symbol"],
        "id": event["id"],
        "ex_date": ex.isoformat(),
    }
    if kind in SPLITS:
        old, new = (Decimal(str(event[k])) for k in ("old_rate", "new_rate"))
        if (
            not all(n.is_finite() and n > 0 and n == int(n) for n in (old, new))
            or old == new
            or (new > old) != (kind == "forward_splits")
        ):
            raise ValueError("Invalid split ratio")
        row.update(old_rate=int(old), new_rate=int(new))
    else:
        rate = Decimal(str(event["rate"]))
        payable = date.fromisoformat(event["payable_date"])
        if not rate.is_finite() or rate <= 0 or payable < ex:
            raise ValueError("Invalid cash dividend")
        row.update(rate=str(rate.normalize()), payable_date=payable.isoformat())
    return row


@dataclass
class Balance:
    shares: int = 0
    cost: Decimal = Decimal(0)
    realized: Decimal = Decimal(0)
    dividends: Decimal = Decimal(0)
    receivable: Decimal = Decimal(0)

    def fill(self, n, price):
        if n > 0:
            self.cost += n * price
        else:
            if self.shares < -n:
                raise ValueError("Sale exceeds position history")
            basis = self.cost * (-n) / self.shares
            self.cost -= basis
            self.realized += (-n) * price - basis
        self.shares += n

    def apply(self, event, day):
        if event["kind"] in SPLITS:
            n, remainder = divmod(self.shares * event["new_rate"], event["old_rate"])
            if remainder:
                raise ValueError("Fractional split requires reconciliation")
            self.shares = n
        else:
            amount = self.shares * Decimal(event["rate"])
            if event["payable_date"] <= day:
                self.dividends += amount
            else:
                self.receivable += amount


def replay(fills, events, as_of):
    """Ex-date adjustments precede trading on that day. Never mutate raw fills."""
    balances: dict[tuple, Balance] = {}
    day = as_of.isoformat()
    due = iter(
        sorted(
            (e for e in events if e["ex_date"] <= day),
            key=lambda e: (e["ex_date"], e["id"]),
        )
    )
    event = next(due, None)

    def advance(until):
        nonlocal event
        while event and event["ex_date"] <= until:
            for key, position in balances.items():
                if key[-1] == event["symbol"]:
                    position.apply(event, day)
            event = next(due, None)

    for trader, strategy, position_id, symbol, n, price, ts in fills:
        session = datetime.fromtimestamp(ts // 1_000_000_000, NY).date().isoformat()
        if session > day:
            break
        advance(session)
        key = (trader, strategy, position_id, symbol)
        balances.setdefault(key, Balance()).fill(n, Decimal(price))
    advance(day)
    return [
        {
            "trader_id": t,
            "strategy_id": s,
            "position_id": p,
            "symbol": symbol,
            "shares": b.shares,
            "cost_basis_usd": str(b.cost),
            "realized_gross_usd": str(b.realized),
            "dividends_due_usd": str(b.dividends),
            "dividends_receivable_usd": str(b.receivable),
        }
        for (t, s, p, symbol), b in sorted(balances.items())
    ]
