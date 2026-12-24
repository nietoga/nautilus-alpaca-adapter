"""Canonical Alpaca order fields shared by submission and recovery."""

from decimal import Decimal

from nautilus_trader.model import (
    OrderType,
    TimeInForce,
    TrailingOffsetType,
    TriggerType,
)

from .primitives import iid


def payload(order):
    symbol = str(order.instrument_id.symbol)
    if iid(symbol) != order.instrument_id or order.order_type not in (
        OrderType.MARKET,
        OrderType.LIMIT,
        OrderType.STOP_MARKET,
        OrderType.STOP_LIMIT,
        OrderType.TRAILING_STOP_MARKET,
    ):
        raise ValueError("Unsupported venue or equity order type")
    if (
        order.time_in_force
        not in (
            TimeInForce.DAY,
            TimeInForce.GTC,
            TimeInForce.AT_THE_OPEN,
            TimeInForce.AT_THE_CLOSE,
        )
        or order.is_quote_quantity
        or order.is_reduce_only
        or getattr(order, "is_post_only", False)
    ):
        raise ValueError("Unsupported order flags or time in force")
    amount = Decimal(str(order.quantity))
    if (
        not amount.is_finite()
        or amount <= 0
        or int(amount.as_tuple().exponent) < -9
        or len(str(order.client_order_id)) > 48
    ):
        raise ValueError("Invalid order quantity or ID")
    if amount != int(amount) and (
        order.time_in_force != TimeInForce.DAY
        or order.order_type == OrderType.TRAILING_STOP_MARKET
    ):
        raise ValueError("Fractional orders require DAY without trailing stops")
    auction = {TimeInForce.AT_THE_OPEN: "opg", TimeInForce.AT_THE_CLOSE: "cls"}
    if order.time_in_force in auction and order.order_type not in (
        OrderType.MARKET,
        OrderType.LIMIT,
    ):
        raise ValueError("Invalid auction type")
    extended = "ALPACA_EXTENDED" in (getattr(order, "tags", None) or [])
    if extended and (
        order.order_type != OrderType.LIMIT or order.time_in_force != TimeInForce.DAY
    ):
        raise ValueError("Extended orders require DAY limit")
    data = {
        "symbol": symbol,
        "qty": str(amount),
        "side": order.side.name.lower(),
        "type": order.order_type.name.lower(),
        "time_in_force": auction.get(
            order.time_in_force, order.time_in_force.name.lower()
        ),
        "extended_hours": extended,
        "client_order_id": str(order.client_order_id),
    }
    if order.order_type in (OrderType.STOP_MARKET, OrderType.STOP_LIMIT):
        if order.trigger_type not in (
            TriggerType.DEFAULT,
            TriggerType.LAST_PRICE,
        ) or order.trigger_instrument_id not in (None, order.instrument_id):
            raise ValueError("Unsupported stop trigger")
        data["type"] = (
            "stop" if order.order_type == OrderType.STOP_MARKET else "stop_limit"
        )
        data["stop_price"] = str(order.trigger_price)
    if order.order_type in (OrderType.LIMIT, OrderType.STOP_LIMIT):
        data["limit_price"] = str(order.price)
    if order.order_type == OrderType.TRAILING_STOP_MARKET:
        data["type"] = "trailing_stop"
        if order.trailing_offset_type == TrailingOffsetType.PRICE:
            data["trail_price"] = str(order.trailing_offset)
        elif order.trailing_offset_type == TrailingOffsetType.BASIS_POINTS:
            data["trail_percent"] = str(Decimal(str(order.trailing_offset)) / 100)
        else:
            raise ValueError("Unsupported trailing offset")
    return data
