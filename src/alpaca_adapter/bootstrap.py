"""Alpaca US equities for NautilusTrader v2, paper by default."""

from nautilus_trader.common import Environment
from nautilus_trader.live import (
    DataClientConfig,
    ExecutionClientConfig,
    InstrumentProviderConfig,
    LiveNode,
    RoutingConfig,
)
from nautilus_trader.model import AccountId, TraderId

from .data import AlpacaDataFactory
from .primitives import iid


def build_node(
    *,
    settings,
    trader_id=None,
    allow_live=False,
    tick_sizes=None,
    health=None,
    strategies=(),
):
    symbols, mode = settings.symbols, settings.mode
    strategies = tuple(strategies)
    if tick_sizes is not None:
        from .precision import increment

        tick_sizes = dict(tick_sizes)
        if tick_sizes.keys() - set(symbols):
            raise ValueError("Tick override for an unconfigured symbol")
        for value in tick_sizes.values():
            increment(value)
    sandbox = mode == "sandbox"
    from .health import Health

    health = health or Health(not sandbox, settings.stale_seconds)
    if mode == "live" and allow_live is not True:
        raise ValueError("Live execution requires allow_live=True")
    trader_id = trader_id or mode.upper() + "-" + settings.account
    ids = [str(iid(s)) for s in sorted(set(symbols))]
    if not ids:
        raise ValueError("Specify at least one instrument")
    routing = RoutingConfig(default=True, venues=["ALPACA"])
    config = DataClientConfig(
        instrument_provider=InstrumentProviderConfig(load_ids=ids)
    )
    builder = LiveNode.builder(
        "alpaca-" + mode, TraderId(trader_id), Environment.LIVE
    ).add_data_client(
        "ALPACA",
        AlpacaDataFactory(
            "paper" if sandbox else mode, tick_sizes, settings.feed, health
        ),
        config,
        routing,
    )
    if sandbox:
        from nautilus_trader.adapters.sandbox import (
            SandboxExecutionClientConfig,
            SandboxExecutionClientFactory,
        )

        builder = builder.add_simulated_exec_client(
            "ALPACA",
            SandboxExecutionClientFactory(),
            SandboxExecutionClientConfig(
                **settings.simulation(),
                account_id=AccountId("ALPACA-" + settings.account),
            ),
        )
    elif mode in ("paper", "live"):
        from .execution import AlpacaExecutionFactory

        builder = builder.add_exec_client(
            "ALPACA",
            AlpacaExecutionFactory(
                mode,
                allow_live=allow_live,
                health=health,
                feed=settings.feed,
                limits=settings.limits,
                actions_file=settings.actions_file,
                strategies=strategies,
            ),
            ExecutionClientConfig(),
            routing,
        )
    else:
        raise ValueError("Use Settings.build for backtesting")
    node = (
        builder.with_reconciliation(not sandbox)
        .with_reconciliation_lookback_mins(1440)
        .with_delay_post_stop_secs(1)
        .build()
    )
    for strategy in strategies:
        node.add_strategy(strategy)
    return node
