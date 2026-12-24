"""Rebuild native orders for an explicitly registered strategy."""

from collections.abc import Callable

from nautilus_trader.model import (
    LimitOrder,
    MarketOrder,
    OrderInitialized,
    StopLimitOrder,
    StopMarketOrder,
    TrailingStopMarketOrder,
)

from .order_payload import payload
from .ownership import verify_identity

# Reserved for cache registration. Never forward these commands to Alpaca.
RECOVERY_TAG = "ALPACA_RECOVERY_ONLY"

_TYPES: dict[str, Callable] = {
    "MARKET": MarketOrder.create,
    "LIMIT": LimitOrder.create,
    "STOP_MARKET": StopMarketOrder.create,
    "STOP_LIMIT": StopLimitOrder.create,
    "TRAILING_STOP_MARKET": TrailingStopMarketOrder.create,
}


def rebuild(owner, body, *, linked=False):
    initial = owner.initial
    if (
        not initial
        or (initial.get("order_list_id") and not linked)
        or initial.get("exec_algorithm_id")
    ):
        return None
    fields: dict = dict(initial, quantity=body["qty"], tags=[*owner.tags, RECOVERY_TAG])
    if body["type"] == "limit":
        fields["price"] = body["limit_price"]
    order = _TYPES[fields["order_type"]](OrderInitialized.from_dict(fields))
    if (str(order.trader_id), str(order.strategy_id)) != (
        owner.trader_id,
        owner.strategy_id,
    ):
        raise ValueError("Persisted order owner mismatch")
    verify_identity(body, payload(order))
    return order
