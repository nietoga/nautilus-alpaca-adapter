"""Local order context and fill attribution. Never sent to Alpaca."""

import json
from dataclasses import dataclass
from decimal import Decimal


@dataclass(frozen=True)
class OrderOwner:
    trader_id: str
    strategy_id: str
    position_id: str
    tags: tuple[str, ...]
    metadata: dict
    initial: dict | None = None

    @classmethod
    def from_order(cls, order, position_id=None):
        tags = tuple(order.tags or ())
        metadata: dict[str, object] = {}
        for tag in tags:
            if tag.startswith("META:"):
                fields = json.loads(tag[5:])
                if not isinstance(fields, dict) or metadata.keys() & fields.keys():
                    raise ValueError(
                        "META tags require JSON objects with distinct keys"
                    )
                metadata.update(fields)
        json.dumps(metadata, allow_nan=False)
        return cls(
            str(order.trader_id),
            str(order.strategy_id),
            str(position_id or f"{order.instrument_id}-{order.strategy_id}"),
            tags,
            metadata,
            order.init_event.to_dict() if hasattr(order, "init_event") else None,
        )


@dataclass(frozen=True)
class AllocationFill:
    trade_id: str
    venue_order_id: str
    symbol: str
    side: str
    quantity: Decimal
    price: Decimal
    timestamp_ns: int

    def __post_init__(self):
        if (
            not self.trade_id
            or not self.venue_order_id
            or self.side not in ("buy", "sell")
            or not self.quantity.is_finite()
            or not self.price.is_finite()
            or self.quantity <= 0
            or self.quantity % 1
            or self.price <= 0
        ):
            raise ValueError("Invalid equity fill")


def reconcile_allocations(allocations, positions):
    """Retain explicit discrepancies. Never guess an owner for external shares."""
    totals: dict[str, int] = {}
    for row in allocations:
        symbol = row["symbol"]
        totals[symbol] = totals.get(symbol, 0) + row["shares"]
    broker = {p["symbol"]: Decimal(p["qty"]) for p in positions}
    return {
        symbol: str(broker.get(symbol, 0) - totals.get(symbol, 0))
        for symbol in sorted(totals.keys() | broker.keys())
        if totals.get(symbol, 0) != broker.get(symbol, 0)
    }


def verify_identity(body, row):
    for key, value in body.items():
        if key in (
            "qty",
            "limit_price",
            "stop_price",
            "trail_percent",
            "trail_price",
        ) and Decimal(row[key]) == Decimal(value):
            continue
        if row.get(key, False if key == "extended_hours" else None) != value:
            raise RuntimeError(f"Broker order mismatch for {key}")


def check_sale(owner, body, orders, positions, allocations, owners):
    # Do not let a strategy spend another strategy's tracked inventory.
    symbol = body["symbol"]
    tracked = [r for r in allocations if r["symbol"] == symbol]
    held = sum(Decimal(row["qty"]) for row in positions if row["symbol"] == symbol)
    if (
        not tracked
        or any(r["shares"] < 0 for r in tracked)
        or held != sum(r["shares"] for r in tracked)
    ):
        raise ValueError("Reconcile unassigned shares before automated sale")
    key = (owner.trader_id, owner.strategy_id)
    free = sum(
        r["shares"] for r in tracked if (r["trader_id"], r["strategy_id"]) == key
    )
    for row in orders:
        if row["symbol"] == symbol and row["side"] == "sell":
            other = owners.get(row["client_order_id"])
            if other is None or (other.trader_id, other.strategy_id) == key:
                free -= Decimal(row["qty"]) - Decimal(row["filled_qty"])
    if free < Decimal(body["qty"]):
        raise ValueError("Insufficient strategy allocation")


def managed_positions(allocations, positions):
    """Expose only ledger inventory, retaining broker rows separately for risk."""
    totals: dict[str, int] = {}
    for allocation in allocations:
        symbol = allocation["symbol"]
        if allocation["shares"] < 0:
            raise ValueError("Negative strategy allocation")
        totals[symbol] = totals.get(symbol, 0) + allocation["shares"]
    managed = []
    seen = set()
    for row in positions:
        symbol = row["symbol"]
        held = Decimal(row["qty"])
        if symbol in seen or held < 0 or row.get("side") == "short":
            raise ValueError("Inconsistent long-only account")
        seen.add(symbol)
        owned = totals.pop(symbol, 0)
        if held < owned:
            raise ValueError("Broker holds fewer shares than the journal")
        if owned:
            # The broker average includes manual trades on a mixed symbol.
            managed.append(
                row
                if held == owned
                else dict(row, qty=str(owned), avg_entry_price=None)
            )
    if totals:
        raise ValueError("Missing managed broker position")
    return managed
