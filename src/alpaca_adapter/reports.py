"""Alpaca US equity reports for Nautilus reconciliation."""

from datetime import UTC, datetime
from decimal import Decimal

from nautilus_trader.model import (
    ClientOrderId,
    FillReport,
    LiquiditySide,
    Money,
    OrderSide,
    OrderStatus,
    OrderStatusReport,
    OrderType,
    PositionSide,
    PositionStatusReport,
    TimeInForce,
    TradeId,
    TrailingOffsetType,
    TriggerType,
    VenueOrderId,
)

from .primitives import USD, iid, price, qty, stamp

STATUS = {
    "held": OrderStatus.ACCEPTED,
    "accepted": OrderStatus.ACCEPTED,
    "pending_new": OrderStatus.ACCEPTED,
    "calculated": OrderStatus.ACCEPTED,
    "stopped": OrderStatus.ACCEPTED,
    "suspended": OrderStatus.ACCEPTED,
    "accepted_for_bidding": OrderStatus.ACCEPTED,
    "new": OrderStatus.ACCEPTED,
    "partially_filled": OrderStatus.PARTIALLY_FILLED,
    "filled": OrderStatus.FILLED,
    "rejected": OrderStatus.REJECTED,
    "pending_cancel": OrderStatus.PENDING_CANCEL,
    "expired": OrderStatus.EXPIRED,
    "canceled": OrderStatus.CANCELED,
    "replaced": OrderStatus.CANCELED,
    "pending_replace": OrderStatus.PENDING_UPDATE,
    # Execution can resume the next trading day. Alpaca reports expiry separately.
    "done_for_day": OrderStatus.ACCEPTED,
}


def side(s):
    return OrderSide.BUY if s in ("buy", "buy_to_cover") else OrderSide.SELL


def reportable(row):
    # Broker-only terminal notional orders have no share quantity to reconcile.
    if row.get("qty") is None and row.get("notional") is not None:
        if (
            row["status"] in ("expired", "canceled", "rejected")
            and Decimal(row["filled_qty"]) == 0
        ):
            return False
        if row["status"] != "filled":
            raise RuntimeError(
                "Unresolved notional order requires broker reconciliation"
            )
    return True


def order_report(row, account, now):
    kind = {"trailing_stop": "TRAILING_STOP_MARKET", "stop": "STOP_MARKET"}.get(
        row["type"], row["type"].upper()
    )
    tif = {"cls": "AT_THE_CLOSE", "opg": "AT_THE_OPEN"}.get(
        row["time_in_force"], row["time_in_force"].upper()
    )
    offset = offset_type = None
    if row.get("trail_price"):
        offset = Decimal(row["trail_price"])
        offset_type = TrailingOffsetType.PRICE
    elif row.get("trail_percent"):
        offset = Decimal(row["trail_percent"]) * 100
        offset_type = TrailingOffsetType.BASIS_POINTS
    status = STATUS[row["status"]]
    if row["status"] == "done_for_day" and Decimal(row["filled_qty"]) > 0:
        status = OrderStatus.PARTIALLY_FILLED
    return OrderStatusReport(
        account,
        iid(row["symbol"]),
        VenueOrderId(row["id"]),
        side(row["side"]),
        getattr(OrderType, kind),
        getattr(TimeInForce, tif),
        status,
        qty(row["qty"] or row["filled_qty"]),
        qty(row["filled_qty"]),
        stamp(row["submitted_at"] or row["created_at"]),
        stamp(row["updated_at"]),
        now,
        trailing_offset=offset,
        trailing_offset_type=offset_type,
        client_order_id=ClientOrderId(row["client_order_id"]),
        trigger_price=price(row["stop_price"]) if row.get("stop_price") else None,
        trigger_type=TriggerType.DEFAULT if row.get("stop_price") else None,
        price=price(row["limit_price"]) if row.get("limit_price") else None,
        avg_px=Decimal(row["filled_avg_price"])
        if row.get("filled_avg_price")
        else None,
    )


def position_report(row, account, now):
    return PositionStatusReport(
        account,
        iid(row["symbol"]),
        PositionSide.LONG if row["side"] == "long" else PositionSide.SHORT,
        qty(abs(Decimal(row["qty"]))),
        now,
        now,
        avg_px_open=Decimal(row["avg_entry_price"])
        if row["avg_entry_price"] is not None
        else None,
    )


def fill_report(row, account, now):
    return FillReport(
        account,
        iid(row["symbol"]),
        VenueOrderId(row["order_id"]),
        # The activity prefix is for pagination. The suffix is the stream execution ID.
        TradeId(row["id"].split("::")[-1]),
        side(row["side"]),
        qty(row["qty"]),
        price(row["price"]),
        Money(0, USD),
        LiquiditySide.NO_LIQUIDITY_SIDE,
        stamp(row["transaction_time"]),
        now,
    )


def iso(value):
    if value is None or isinstance(value, str):
        return value

    return (
        datetime.fromtimestamp(value / 1e9, UTC).isoformat()
        if isinstance(value, int)
        else value.isoformat()
    )
