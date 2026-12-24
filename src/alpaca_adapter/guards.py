"""Broker-side preflight for long-only USD cash accounts."""

from collections import defaultdict
from dataclasses import dataclass
from decimal import Decimal


def amount(value):
    try:
        number = Decimal(str(value))
    except ArithmeticError as exc:
        raise ValueError("Invalid broker amount") from exc
    if not number.is_finite():
        raise ValueError("Non-finite broker amount")
    return number


class RiskLimit(ValueError):
    """An account-wide buy constraint was reached."""


@dataclass(frozen=True)
class PortfolioLimits:
    max_gross_usd: int | float | None = None
    max_symbol_usd: int | float | None = None
    max_daily_loss_usd: int | float | None = None

    def __post_init__(self):
        for value in vars(self).values():
            if value is not None and (
                type(value) not in (int, float) or amount(value) <= 0
            ):
                raise ValueError("Portfolio limits must be positive finite USD amounts")

    def check(self, account, positions, orders, body, price):
        if self.max_daily_loss_usd is not None:
            previous = amount(account.get("last_equity"))
            equity = amount(account.get("equity"))
            if previous <= 0:
                raise RiskLimit("Missing prior closing equity")
            loss = previous + amount(account.get("intraday_adjustments", 0)) - equity
            if loss >= amount(self.max_daily_loss_usd):
                raise RiskLimit("Portfolio daily loss limit reached")
        if self.max_gross_usd is None and self.max_symbol_usd is None:
            return
        exposure: defaultdict[str, Decimal] = defaultdict(Decimal)
        for position in positions:
            value = amount(position.get("market_value"))
            if value <= 0 or amount(position["qty"]) <= 0:
                raise RiskLimit("Invalid long position mark")
            exposure[position["symbol"]] += value
        for order in orders:
            if order["side"] == "buy":
                exposure[order["symbol"]] += (
                    amount(order["qty"]) - amount(order["filled_qty"])
                ) * amount(order["limit_price"])
        exposure[body["symbol"]] += amount(body["qty"]) * price
        if self.max_gross_usd is not None and sum(exposure.values()) > amount(
            self.max_gross_usd
        ):
            raise RiskLimit("Portfolio gross exposure limit exceeded")
        if self.max_symbol_usd is not None and exposure[body["symbol"]] > amount(
            self.max_symbol_usd
        ):
            raise RiskLimit("Portfolio symbol exposure limit exceeded")


def check_funding(body, account, positions, open_orders, ask=None, limits=None):
    if (
        account.get("account_blocked")
        or account.get("trading_blocked")
        or account["status"] != "ACTIVE"
        or account["currency"] != "USD"
    ):
        raise ValueError("Trading unavailable")
    if len(open_orders) >= 500:
        raise ValueError("Cannot verify complete open orders")
    symbol = body["symbol"]
    if amount(body["qty"]) <= 0:
        raise ValueError("Non-positive quantity")
    for row in open_orders:
        if not 0 <= amount(row.get("filled_qty")) <= amount(row.get("qty")) or row[
            "side"
        ] not in ("buy", "sell"):
            raise ValueError("Invalid open order")
    if body["side"] == "sell":
        held = sum(amount(p["qty"]) for p in positions if p["symbol"] == symbol)
        reserved = sum(
            Decimal(o["qty"]) - Decimal(o["filled_qty"])
            for o in open_orders
            if o["side"] == "sell" and o["symbol"] == symbol
        )
        if held - reserved < Decimal(body["qty"]):
            raise ValueError("Insufficient unreserved shares")
        return
    cash = amount(account["cash"])
    for o in open_orders:
        if o["side"] == "buy":
            if not o.get("limit_price") or amount(o["limit_price"]) <= 0:
                raise ValueError("Pending buy has unbounded cost")
            cash -= (Decimal(o["qty"]) - Decimal(o["filled_qty"])) * Decimal(
                o["limit_price"]
            )
    cap = min(
        cash,
        amount(account["buying_power"]),
        amount(account.get("non_marginable_buying_power", account["buying_power"])),
    )
    price = (
        amount(body["limit_price"])
        if "limit_price" in body
        else max(amount(ask), amount(body.get("stop_price", "0")))
    )
    if not price.is_finite() or price <= 0 or price * Decimal(body["qty"]) > cap:
        raise ValueError("Insufficient cash or buying power")
    if limits:
        limits.check(account, positions, open_orders, body, price)
