"""Shared equity identifiers and native scalar conversions."""

from decimal import ROUND_HALF_EVEN, Decimal

import pandas as pd
from nautilus_trader.model import Currency, InstrumentId, Price, Quantity, Symbol, Venue

from .symbols import validate_symbol

VENUE = Venue("ALPACA")
USD = Currency.from_str("USD")


def iid(symbol):
    validate_symbol(symbol)
    return InstrumentId(Symbol(symbol), VENUE)


def price(value):
    return Price.from_str(str(value))


def market_price(value, digits):
    """Round a feed price to the precision its Nautilus instrument declares."""
    unit = Decimal(1).scaleb(-digits)
    return price(
        format(Decimal(str(value)).quantize(unit, rounding=ROUND_HALF_EVEN), "f")
    )


def qty(value):
    return Quantity.from_str(str(value))


def stamp(value):
    return pd.Timestamp(value).value


# Alpaca reported quote sizes in round lots before this session and in shares
# since. A few stocks priced in the thousands have smaller lots, which Alpaca
# does not publish. Their earlier sizes are overstated.
SHARES_SINCE = pd.Timestamp("2025-11-03", tz="America/New_York").value
ROUND_LOT = 100


def quote_size(value, timestamp):
    return qty(value if timestamp >= SHARES_SINCE else value * ROUND_LOT)


def describe(exc):
    """Name an error whose own text may be empty, such as a timeout."""
    return f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__
