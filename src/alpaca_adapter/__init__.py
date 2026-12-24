"""Public configuration and convenience constructors for NautilusTrader."""

from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING

from .config import Settings

if TYPE_CHECKING:
    from nautilus_trader.live import LiveNode
    from nautilus_trader.trading import Strategy

    from .health import Health

__all__ = ["Settings", "alpaca_node", "paper_node"]


def alpaca_node(
    symbols: Iterable[str],
    *,
    mode: str = "paper",
    trader_id: str | None = None,
    allow_live: bool = False,
    tick_sizes: Mapping[str, str] | None = None,
    settings: Settings | None = None,
    feed: str | None = None,
    health: Health | None = None,
    strategies: Iterable[Strategy] = (),
) -> LiveNode:
    """Build a network node. Use Settings.build directly for backtests."""
    if isinstance(symbols, str):
        raise TypeError("Supply a sequence of symbols, not a single string")
    names = tuple(symbols)
    if settings is None:
        settings = Settings(
            mode=mode, symbols=names, feed="iex" if feed is None else feed
        )
    elif (
        mode != settings.mode
        or names != settings.symbols
        or (feed is not None and feed != settings.feed)
    ):
        raise ValueError("Conflicting node settings")
    if mode == "backtest":
        raise ValueError("Use Settings.build for backtesting")
    return settings.build(
        trader_id=trader_id,
        allow_live=allow_live,
        tick_sizes=tick_sizes,
        health=health,
        strategies=strategies,
    )


def paper_node(
    symbols: Iterable[str],
    trader_id: str = "PAPER-001",
    *,
    strategies: Iterable[Strategy] = (),
    feed: str = "iex",
    tick_sizes: Mapping[str, str] | None = None,
    health: Health | None = None,
) -> LiveNode:
    """Build an Alpaca paper node with strategy registration at startup."""
    return alpaca_node(
        symbols,
        trader_id=trader_id,
        strategies=strategies,
        feed=feed,
        tick_sizes=tick_sizes,
        health=health,
    )
