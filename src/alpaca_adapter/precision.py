"""Shared equity increments for discovery, historical execution and order checks."""

from decimal import ROUND_HALF_EVEN, Decimal

from nautilus_trader.model import Price


def increment(value):
    tick = Decimal(str(value)).normalize()
    if not tick.is_finite() or tick <= 0 or int(tick.as_tuple().exponent) < -9:
        raise ValueError("Invalid equity tick size")
    return tick


def tick_price(value, tick):
    step = increment(tick)
    aligned = (Decimal(str(value)) / step).to_integral_value(
        rounding=ROUND_HALF_EVEN
    ) * step
    if aligned <= 0:
        raise ValueError("Non-positive price after tick rounding")
    return Price.from_str(format(aligned.quantize(step), "f"))


def validate_prices(body, tick):
    for field in ("limit_price", "stop_price"):
        if field in body:
            value = Decimal(body[field])
            if value <= 0 or value % increment(tick):
                raise ValueError(f"{field} must be a positive multiple of {tick}")
