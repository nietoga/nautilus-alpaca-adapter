"""Environment and deterministic cash venue settings."""

import tomllib
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path

from .guards import PortfolioLimits
from .symbols import validate_symbol


@dataclass(frozen=True)
class Settings:
    mode: str = "sandbox"
    symbols: tuple[str, ...] = ("MU",)
    feed: str = "iex"
    account: str = "001"
    capital: int = 10000
    fee_bps: float = 0
    latency_ms: int = 0
    slippage_probability: float = 0
    seed: int = 42
    stale_seconds: int = 120
    actions_file: str | None = None
    limits: PortfolioLimits = field(default_factory=PortfolioLimits)

    @classmethod
    def read(cls, path):
        config = tomllib.loads(Path(path).read_text())
        if not isinstance(config.get("symbols"), list) or "mode" not in config:
            raise ValueError("Set mode and symbols explicitly")
        config["symbols"] = tuple(config["symbols"])
        if "limits" in config:
            config["limits"] = PortfolioLimits(**config["limits"])
        return cls(**config)

    def __post_init__(self):
        if self.actions_file is not None and (
            self.mode not in ("paper", "live")
            or not isinstance(self.actions_file, str)
            or not self.actions_file
        ):
            raise ValueError("Expected a corporate actions file for a broker account")
        if not isinstance(self.limits, PortfolioLimits):
            raise TypeError("Expected PortfolioLimits")
        if self.mode not in ("paper", "live") and self.limits != PortfolioLimits():
            raise ValueError("Broker limits require paper or live execution")
        if self.mode not in (
            "backtest",
            "sandbox",
            "paper",
            "live",
        ) or self.feed not in ("iex", "sip"):
            raise ValueError("Unsupported mode or feed")
        if (
            not isinstance(self.symbols, tuple)
            or not self.symbols
            or len(set(self.symbols)) != len(self.symbols)
        ):
            raise ValueError("Provide distinct symbols")
        for symbol in self.symbols:
            validate_symbol(symbol)
        if (
            not isinstance(self.account, str)
            or not self.account.isascii()
            or not self.account.isalnum()
        ):
            raise ValueError("Invalid account tag")
        if (
            any(
                type(n) is not int or n < 0
                for n in (self.capital, self.latency_ms, self.seed, self.stale_seconds)
            )
            or not self.capital
            or not self.stale_seconds
            or not 0 <= self.fee_bps < 10000
            or not 0 <= self.slippage_probability <= 1
        ):
            raise ValueError("Invalid venue settings")
        if self.mode in ("paper", "live") and (
            self.fee_bps
            or self.latency_ms
            or self.slippage_probability
            or self.capital != 10000
        ):
            raise ValueError("Simulation settings cannot configure a broker account")

    def simulation(self):
        if self.mode not in ("sandbox", "backtest"):
            raise ValueError("Simulation disabled")
        from nautilus_trader.execution import (
            DefaultFillModel,
            MakerTakerFeeModel,
            StaticLatencyModel,
        )
        from nautilus_trader.model import AccountType, Money, OmsType

        from .primitives import USD, VENUE

        rate = Decimal(str(self.fee_bps)) / 10000
        return {
            "venue": VENUE,
            "starting_balances": [Money(self.capital, USD)],
            "base_currency": USD,
            "account_type": AccountType.CASH,
            "oms_type": OmsType.NETTING,
            "fee_model": MakerTakerFeeModel(rate, rate),
            "fill_model": DefaultFillModel(
                prob_slippage=self.slippage_probability, random_seed=self.seed
            ),
            "latency_model": StaticLatencyModel(
                base_latency_nanos=self.latency_ms * 1000000
            ),
        }

    def build(
        self,
        *,
        allow_live=False,
        health=None,
        bar_execution=True,
        strategies=(),
        trader_id=None,
        tick_sizes=None,
    ):
        """Build a backtest engine or node and register its strategies once."""
        if self.mode == "backtest":
            if (
                trader_id is not None
                or tick_sizes is not None
                or health is not None
                or allow_live
            ):
                raise ValueError("Broker node options do not apply to backtests")
            from nautilus_trader.backtest import BacktestEngine, BacktestEngineConfig

            engine = BacktestEngine(
                BacktestEngineConfig(bypass_logging=True, run_analysis=False)
            )
            engine.add_venue(**self.simulation(), bar_execution=bar_execution)
            for strategy in strategies:
                engine.add_strategy(strategy)
            return engine
        if not bar_execution:
            raise ValueError("bar_execution applies only to backtests")
        from .bootstrap import build_node

        return build_node(
            trader_id=trader_id,
            tick_sizes=tick_sizes,
            allow_live=allow_live,
            settings=self,
            health=health,
            strategies=strategies,
        )
