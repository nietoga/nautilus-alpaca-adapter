# Nautilus Alpaca Adapter

[![Offline tests](https://github.com/nietoga/nautilus-alpaca-adapter/actions/workflows/ci.yml/badge.svg)](https://github.com/nietoga/nautilus-alpaca-adapter/actions/workflows/ci.yml)
[![License MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/nietoga/nautilus-alpaca-adapter/blob/main/LICENSE)

An independent Python adapter for running [NautilusTrader](https://github.com/nautechsystems/nautilus_trader) strategies against [Alpaca](https://docs.alpaca.markets/) US equity data and trading accounts. It uses Alpaca REST and WebSocket endpoints directly. Nautilus owns the strategy lifecycle, backtests and sandbox simulation.

**Alpha.** Designed for long-only, whole-share US equities in a netted USD cash account. The adapter targets Python 3.14 and NautilusTrader 2.0.0rc11. Use Linux or macOS for broker execution because the journal uses POSIX file locks. Real-money execution remains unverified. The included monitor only subscribes to quotes.

## Install

```sh
pip install nautilus-alpaca-adapter
```

This installs the exact NautilusTrader release candidate the adapter supports.

## Try it offline

Install [uv](https://docs.astral.sh/uv/) and run these commands from a terminal. No Alpaca account is needed for the tests.

```sh
git clone https://github.com/nietoga/nautilus-alpaca-adapter.git
cd nautilus-alpaca-adapter
uv sync --locked
uv run nautilus-alpaca --help
uv run python -m unittest discover -s tests -t .
uv run python -m scripts.verify_adapter async --source --multi
```

The final command runs three strategies against a local HTTP and WebSocket fixture. It checks that an external order and position count toward buying limits while staying outside strategy control.

## Choose an execution mode

| Mode | Data | Execution | Example configuration |
| --- | --- | --- | --- |
| Backtest | Local Parquet catalog | Nautilus backtest engine | [backtest.toml](https://github.com/nietoga/nautilus-alpaca-adapter/blob/main/configs/backtest.toml) |
| Sandbox | Alpaca streaming data | Nautilus simulation in memory | [sandbox.toml](https://github.com/nietoga/nautilus-alpaca-adapter/blob/main/configs/sandbox.toml) |
| Paper | Alpaca streaming data | Alpaca paper account | [paper.toml](https://github.com/nietoga/nautilus-alpaca-adapter/blob/main/configs/paper.toml) |
| Live | Alpaca streaming data | Real brokerage account, explicit opt-in | [live.toml](https://github.com/nietoga/nautilus-alpaca-adapter/blob/main/configs/live.toml) |

`Settings()` defaults to sandbox. The convenience functions `paper_node()` and `alpaca_node()` default to Alpaca paper. Supply an explicit mode when moving between environments. Use a fresh node and separate persistent state for each account.

### Connect to paper data

Supply `ALPACA_PAPER_API_KEY` and `ALPACA_PAPER_API_SECRET` through your environment or use the two file variables below. The adapter does not load dotenv files. Keep credentials outside version control.

```sh
export ALPACA_PAPER_API_KEY_FILE="$HOME/.config/alpaca/paper-key"
export ALPACA_PAPER_API_SECRET_FILE="$HOME/.config/alpaca/paper-secret"
export ALPACA_STATE_DIR="$HOME/.local/state/nautilus-alpaca-paper"
uv run nautilus-alpaca inspect --config configs/paper.toml
uv run nautilus-alpaca run --config configs/sandbox.toml
```

Inspect uses read-only requests. The sandbox monitor runs until interrupted. Check [local readiness](http://127.0.0.1:8787/ready) while it runs. Readiness can be false outside trading hours or before the first quote. For a paper monitor use `configs/paper.toml` with the same command.

### Run your own strategy

```python
from alpaca_adapter import Settings
from nautilus_trader.model import InstrumentId
from nautilus_trader.trading import Strategy, StrategyConfig


class Watch(Strategy):
    def on_start(self):
        self.subscribe_quotes(InstrumentId.from_str("MU.ALPACA"))

    def on_quote(self, quote):
        print(quote.bid_price, quote.ask_price)


strategy = Watch(StrategyConfig(order_id_tag="001"))
settings = Settings(mode="paper", symbols=("MU",), feed="iex")
node = settings.build(strategies=(strategy,))
node.run()
```

Pass all strategies to `build` with distinct and stable order ID tags. This makes the owners available during startup recovery. For the CLI, supply `--factory my_module:make_strategy` where the function takes a `Settings` instance and returns a Nautilus strategy.

### Download and replay a session

The first command requires paper credentials and market data access. The second runs offline from the local catalog. Use a new output directory for each run.

```sh
uv run nautilus-alpaca sync --config configs/backtest.toml --start 2025-01-03 --end 2025-01-03
uv run nautilus-alpaca replay --config configs/backtest.toml --days 2025-01-03 --output results/example
```

The [market data guide](https://github.com/nietoga/nautilus-alpaca-adapter/blob/main/INFRASTRUCTURE.md#market-data) covers feed selection, historical bars, trade and quote ticks, aggregation and manifest replay. The default feed is IEX. SIP requires the corresponding account entitlement.

## Before submitting orders

- Start with a dedicated paper account. Review [order coverage and limitations](https://github.com/nietoga/nautilus-alpaca-adapter/blob/main/INFRASTRUCTURE.md#broker-order-coverage-and-tests) and [optional broker limits](https://github.com/nietoga/nautilus-alpaca-adapter/blob/main/INFRASTRUCTURE.md#optional-broker-limits).
- Use one execution writer per account. Keep the SQLite journal on persistent local storage. Back it up before upgrades. Losing it can prevent ownership verification.
- [Shared accounts](https://github.com/nietoga/nautilus-alpaca-adapter/blob/main/INFRASTRUCTURE.md#sharing-a-broker-account-across-equity-strategies) retain manual orders and external inventory under your control. Conflicting exposure can block submissions. Alpaca nets quantities per symbol.
- [Pause and recovery](https://github.com/nietoga/nautilus-alpaca-adapter/blob/main/INFRASTRUCTURE.md#pause-cancel-recover) explains how to stop new submissions. Stopping a node or pausing execution leaves existing orders and positions in place.
- Live execution requires live credentials, explicit live mode and `allow_live=True` or `--allow-live`. Live orders can lose money. Paper tests cannot establish live execution quality.

## Development

See the [operations and architecture guide](https://github.com/nietoga/nautilus-alpaca-adapter/blob/main/INFRASTRUCTURE.md), [contribution guide](https://github.com/nietoga/nautilus-alpaca-adapter/blob/main/CONTRIBUTING.md) and [security policy](https://github.com/nietoga/nautilus-alpaca-adapter/blob/main/SECURITY.md). The project is independent of Alpaca and NautilusTrader. The original adapter code is distributed under the [MIT License](https://github.com/nietoga/nautilus-alpaca-adapter/blob/main/LICENSE). Dependencies retain their own licenses.
