# NautilusTrader and Alpaca operations

The CLI starts a quote monitor by default. It has no trading signals. Use Python
3.14 and NautilusTrader 2.0.0rc11. Run these commands from the repository root.

```sh
uv sync --locked
uv run nautilus-alpaca --help
uv run python -m unittest discover -s tests -t .
uv run nautilus-alpaca run --config configs/sandbox.toml
```

| TOML mode | Data | Execution |
|---|---|---|
| backtest | Local Parquet | Nautilus BacktestEngine |
| sandbox | Alpaca via read-only paper credentials | Native simulated execution client |
| paper | Alpaca | Alpaca Paper API |
| live | Alpaca | Alpaca real brokerage, explicit opt-in |

For one process, use `Settings.read(path).build()` or pass `--factory package.module:function`
to `run` or `replay`. The function receives a Settings instance and returns a
Nautilus Strategy. A factory runs trusted Python code with the process's permissions.
Run separate sandbox accounts in separate processes with distinct `account` tags
and `--port` values. Each needs a permitted data connection. Sandbox state resets
on exit. This project uses Nautilus's sandbox and has no local broker simulator.

The sandbox and backtest profiles accept integer starting USD `capital`, per-side
`fee_bps`, `latency_ms`, `slippage_probability` and `seed`. They model a netted
USD cash account. Broker balances and fills come from Alpaca. The account tag
sets the trader identity and sandbox account ID. It does not select an Alpaca
brokerage account. The API credentials select that account.

## Credentials and process isolation

Use ALPACA_PAPER_API_KEY and ALPACA_PAPER_API_SECRET or their corresponding
_FILE variables pointing to two protected files. Live uses only
ALPACA_LIVE_API_KEY and ALPACA_LIVE_API_SECRET or their _FILE variables.
Never provide real credentials to simulation containers. A live execution
node requires a live configuration and `--allow-live`. Live inspect uses GET
only. Real-money execution has not been certified.

```sh
uv run nautilus-alpaca inspect --config configs/paper.toml
uv run nautilus-alpaca inspect --config configs/live.toml
uv run nautilus-alpaca activities --config configs/paper.toml --start 2026-12-23
```

Inspect checks status, clock skew against the local clock, positions and
orders. Use host time synchronization. Activity import journals broker activity
IDs and totals net cash by activity type. Never charge those amounts twice.
Per-fill commission is still reported as zero. A later activity fee is not
automatically allocated to individual fills.

For a USD cash reconciliation, pass `--opening-cash` with the balance just
before the requested activity window. Use zero only if the window includes
initial funding. For example, on the dedicated paper test account run

```sh
uv run nautilus-alpaca activities --config configs/paper.toml --start 2026-01-01 --opening-cash 0
```

The audit compares signed equity fill amounts and net cash entries including
fees against broker cash. A discrepancy of half a cent or more exits with
status 1. Run against a quiet account. A changed balance during the scan,
conflicting activity IDs or missing cash amounts invalidate the audit.
The journal stores broker activities by account and ID. Before opening an
existing journal with this version, stop the service and run the backup
command below. It reads the source without migrating it and verifies the copy.
Opening the journal for normal use migrates it to schema 7 in one transaction.
Older clients reject schema 7. Keep the original backup for rollback.

Set ALPACA_STATE_DIR to an absolute, persistent, private directory shared
across upgrades and administration commands. The checkout defaults to
`state/` and installed wheels default to `~/.local/state/nautilus-alpaca`.
Use a local filesystem supporting SQLite transactions and POSIX advisory locks.
Only one execution writer may own the same account in that directory. This
does not protect against a different host or an independent state directory.

## Pause, cancel, recover

```sh
uv run nautilus-alpaca pause
uv run nautilus-alpaca cancel --config configs/paper.toml --confirm-cancel
uv run nautilus-alpaca backup --output /path/to/new-backup.sqlite3
```

Pause writes STOP and prevents new broker submissions and modifications.
It does not recall in-flight requests, close positions or halt simulations.
Cancel leaves STOP in place. It requires a journal owner, the confirmed
broker order ID, the current client ID and matching order terms. If a crash
left an order without a confirmed broker ID, verify it manually before
resuming. Live cancellation also requires the live flag. Check
broker status independently if cancellation is pending or a connection
drops. Restore a verified backup only with the service stopped. Check broker
positions, fills, pending IDs and aliases before removing STOP manually.
Never discard unresolved IDs to get the service running.

The journal preserves submission reservations, order events, broker aliases
and terminal outcomes. It migrates older order tables in place. Recovery
checks broker order IDs, quantities and fill activities. A missing reservation
at the broker, an incomplete fill ledger or unresolved replacement can require
manual investigation. Check the native cache and broker state after recovery. Include every held or working instrument in the config.
A broker/cache position discrepancy blocks submissions. The journal is not
a snapshot of application state or a distributed lock.

## Market data

Set `feed = "iex"` or `feed = "sip"`. A rejected stream login will not silently
change the feed. Historical and streaming access can have different entitlements.
Live subscriptions cover quotes, trades, trading status and one-minute bars.
Use `stale_seconds` for the maximum acceptable age of subscribed data. Closed
markets and illiquid instruments can legitimately leave readiness false.

Prices are rounded to the instrument's precision, two decimals by default. Set
`tick_sizes` for symbols that quote in finer increments. Bars carry their closing
time in `ts_event`. Daily bars use the exchange close. Historical bar requests
omit the interval still in progress. When Alpaca refuses a subscription the
remaining data keeps flowing and readiness stays false. Subscribe again after
resolving the cause, since reconnecting does not repeat a refused request.

Alpaca reported quote sizes in round lots until 2025-11-03 and in shares since.
The adapter converts earlier sizes to shares using 100-share lots. A few stocks
priced in the thousands had smaller lots, so their earlier sizes are overstated.
Catalog partitions written before version 0.1.4 log a warning. Run `sync` again
to replace them.

```sh
uv run nautilus-alpaca sync --config configs/backtest.toml --start 2026-11-27 --end 2026-11-27
uv run nautilus-alpaca actions --config configs/backtest.toml --start 2026-06-30 --end 2026-11-30 --output results/actions.json
uv run nautilus-alpaca replay --config configs/backtest.toml --days 2026-11-27 --output results/first
uv run nautilus-alpaca replay --config configs/backtest.toml --days 2026-11-27 --manifest results/first/manifest.json --output results/repeated
uv run nautilus-alpaca replay --profiles configs/backtest.toml configs/stress.toml --days 2026-11-27 --kinds trades --bars 5-MINUTE --output results/comparison
```

Choose a new output directory for each replay. Monitor-only runs have no trades.
The catalog stores regular-session raw ticks by feed, symbol, date, and record
type. Sync reads the exchange calendar, skips validated partitions and rebuilds
missing or damaged ones. Use `--refresh` to pick up upstream corrections.
Invalid or crossed quotes are excluded. Empty sessions fail. Integrity checks
cannot detect every upstream omission. The catalog keeps historical versions
for reproducibility. Manifest replay verifies versions and settings, so retain
old partitions and the corresponding factory source. Each run exports account,
order, fill and position CSVs. The catalog accepts other providers implementing
the async Source protocol and returning normalized Nautilus ticks. No research
files are needed for these commands.

Trading sessions are anchored to market open. Examples include `30-SECOND`,
`5-MINUTE`, `1-HOUR`, `100-TICK`, `1000-VOLUME` and `5000-VALUE`.
Threshold bars consume whole trades and discard the incomplete tail.
The corporate action command exports raw events. The separate apply_actions
helper adjusts a caller's holdings ledger for splits and pays cash dividends
on the payable date. It must run exactly once per session. It does not mutate
the native exchange, open orders or strategy positions. Avoid raw replays
across active corporate actions without explicit adjustments.

## Operations and deployment

The loopback server provides a dashboard at /, liveness at /health,
readiness at /ready, and Prometheus text at /metrics on port 8787.
Readiness checks stream state, acknowledgments, stale data, detected halts,
pending recovery and STOP. The `run` command logs readiness changes as JSON
after the time, level and source. A node built in Python has no such monitor.
Pass your own `Health` to the builder and run `health.monitor()` as a task.
The adapter logs through the standard `logging` module under `alpaca_adapter`.
The host application chooses the handlers and level.
Broker nodes check positions and open orders every 15 seconds. An inventory
deficit or failed audit blocks readiness on the first check. Repeated native
position or order ID discrepancies also block readiness. Each submission
independently checks the current allocations and open orders before dispatch.

To enable outbound alerts for the CLI runner, set `ALPACA_ALERT_WEBHOOK_FILE`
to a file containing an HTTPS endpoint or use `ALPACA_ALERT_WEBHOOK` directly.
The file takes precedence. The endpoint receives JSON such as
`{"mode":"paper","events":["disconnects","unready"]}`. Only mode and event
names are sent. Redirects are disabled. Alerts include unresolved orders,
stream errors, failed audits, position mismatches and changed order IDs.
Delivery is best effort with a 30-second cooldown per event. Check
`alpaca_alert_failures_total` for failed deliveries. No endpoint is configured by default.

SIGTERM and SIGINT
request graceful node shutdown. Shutdown does not automatically cancel orders.

```sh
uv build --wheel
docker compose config -q
docker compose build
docker compose up -d sandbox
docker compose logs sandbox
docker compose stop sandbox
```

Compose uses only paper credential files and runs an unprivileged sandbox
monitor with named volumes, health checks and bounded restarts on failures.
Supply the two _FILE paths to Compose before starting. The health server is
container-local. Check the volume permissions for UID 10001 and ensure that
both mounted secrets are readable by this user. Back up persistent data outside
the container. The CI workflow runs offline adapter tests and builds the image.
It does not publish images, start servers or use broker secrets.

## Broker order coverage and tests

Whole-share market, limit, stop-market and stop-limit orders use DAY or GTC.
AT_THE_OPEN and AT_THE_CLOSE are supported for market and limit requests.
The ALPACA_EXTENDED tag requests extended trading on DAY limits. Trailing
stops use price or basis-point offsets. Replacement is limited to unfilled,
standalone whole-share limits. Order lists support a long entry with one or
two linked exits, or a take-profit-first sell OCO. Use matching DAY or GTC
across all legs, no post-only or reduce-only flags and the required parent links.
Canceling a resting bracket and replacing then canceling a standalone limit
were exercised on paper. Replacement waits for the original order to confirm
the successor. Ambiguous replacements block new submissions for reconciliation.
Partial-fill races are tested with deterministic events. Triggered exits, OCO,
auctions and extended hours require further verification.
Size precision on the pinned native Equity is zero. Fractional and dollar
notional REST probes do not imply native strategy support. Open external
notional orders cannot be reconciled as fixed share quantities.

All commands below use paper credentials. The first four do not submit
broker orders. The others submit paper orders on a dedicated, flat test
account and check the final state. Run one at a time.

```sh
uv run python -m probes.check_sandbox
uv run python -m probes.check_node
uv run python -m probes.check_streams
uv run python -m probes.check_soak --seconds 1800 --require-open
uv run python -m probes.check_advanced
uv run python -m probes.check_fill
uv run python -m probes.check_lifecycle replace
uv run python -m probes.check_lifecycle bracket
uv run python -m probes.check_restart
uv run python -m probes.check_restart --bracket
uv run python -m probes.check_recovery
```

The read-only soak polls the paper account and clock and forces one disconnect
on each stream halfway through. It prints JSON counts. With `--require-open`
every sample must be in the regular session and IEX must deliver MU quotes
before and after the interruption. Omit the flag for connectivity checks
outside market hours. This probe does not exercise order fills.

The fill test buys one AAPL share and sells it. A failure can leave a
paper position requiring cleanup. The restart test deliberately leaves a
resting limit between processes. With `--bracket` the first process submits
a one-share AAPL bracket with a $1 entry limit, $2 profit target and
$0.50 stop. The second process verifies all three orders in the original
strategy's cache, cancels the parent, and expects three cancellations.
The probe checks broker IDs, exit aliases and the journal before and after
recovery. It requires regular market hours and a flat paper account.
After any failure, verify the paper dashboard
and journal before retrying. The integration probes never select live mode.


### Paper recovery probe

The recovery probe drops the execution socket as a one-share AAPL limit buy
is submitted. It verifies the native fill and position after reconnection,
then starts another process to recover and sell that share. Run only on a
dedicated paper account. An interrupted test can leave a paper position.

## Equity adapter verification

The supported execution model is long-only, whole-share US equities in a
netted USD cash account. The execution client owns the order state, locks and
broker identity. `commands.py` handles submissions, modifications and cancels,
`updates.py` converts broker events to native order events, and
`reconciliation.py` restores missing executions and provides native reports.
SQLite work on the execution path runs serially on worker threads. A reservation
must commit before a POST. The client checks readiness again after writing it.
A database error blocks execution. An ambiguous broker outcome remains pending.

To extend this scope, keep new historical sources behind `catalog.Source` and
new signals in Nautilus strategies loaded with `--factory`. Keep instrument
precision, account semantics and broker order capabilities explicit when
adding products. The existing cash checks assume whole-share equity positions.

### Offline tests

Run from the repository root with Python 3.14 and the development dependencies.

```sh
uv sync --locked
uv run python -m unittest discover
uv run coverage run -m unittest discover -s tests -t .
uv run coverage run --append -m scripts.verify_adapter async --source
uv run coverage report
```

The coverage report includes production adapter code and branches. It excludes
the tests and opt-in broker probes. Hypothesis exercises price increments,
reserved sell quantities and duplicate execution events. Tests also cover
cancellation during a SQLite transaction and STOP during reservation.

For package verification, install the wheel and its dependencies in a fresh
environment. The isolated interpreter checks that the adapter and Nautilus
resolve inside that environment.

```sh
uv build --wheel
uv venv .venv-verify --python 3.14
uv pip install --python .venv-verify/bin/python dist/nautilus_alpaca_adapter-*.whl
.venv-verify/bin/python -I scripts/verify_adapter.py sync
.venv-verify/bin/python -I scripts/verify_adapter.py async
```

The verifier runs in its own process with temporary state, dummy credentials
and loopback HTTP and WebSocket servers. Both launch modes exercise startup
reconciliation, subscription acknowledgment, quote delivery to the strategy
and cache, limit replacement, cancellation by replacement ID, partial fills,
duplicate delivery and final cached order status. It checks the two execution
IDs, quantities, prices and zero fixture commissions. This is a local protocol
test. It cannot establish real broker fee, liquidity or latency behavior.

### Replay semantics

For `TICK`, `VOLUME` and `VALUE` bars, the replay engine receives both the raw
trades and aggregated bars. Strategies can subscribe to those bars. Native
bar execution is disabled so fills use underlying market ticks. A strategy
subscribing to both kinds of data will receive both. The multi-symbol regression
test checks the native strategy callbacks, fills and pinned replay manifest.
The execution study uses raw IEX daily marks for both IEX and SIP quote variants.

## Sharing a broker account across equity strategies

Orders entered through the Alpaca dashboard or other applications stay
under their original operator's control. The adapter excludes them and
their fills from Nautilus order reports, callbacks and cancellation paths.
Their open quantities and the full broker portfolio still count toward
account risk. External buys without a known maximum cost can block new
buys account-wide.

Nautilus sees only the share quantity supported by the local fill ledger.
The adapter omits a mixed position's broker average because it includes
external fills. New submissions and replacements are blocked on symbols
with unassigned holdings or external open orders. Other symbols remain
eligible when account checks pass. If Alpaca holds fewer shares than the
ledger requires, submissions stop until the discrepancy is resolved.
Existing orders are not automatically canceled when a manual trade appears.
Alpaca nets shares, so offsetting manual trades that leave the same net
quantity cannot be identified from the position snapshot alone.

Run all strategies on one node with a distinct Nautilus order ID tag per strategy.
The broker execution client serializes submissions. It compares native long
positions with the managed share totals and validates each working order's
broker ID, current client ID, terms and filled quantity before admission. A missing local reservation in
the broker response blocks submission until the snapshots agree. Replacement
checks verify the original ID before excluding its reservation. Locally owned
orders cannot be modified or canceled through another strategy's ID.

Alpaca reports a net position per symbol. The adapter keeps a local record
of each strategy's shares in SQLite, scoped by paper or live mode and account.
Keep trader IDs, strategy IDs and the state directory stable across restarts.
The journal records the submitting trader, strategy, position ID and tags with
the original client order ID. Replacements retain this ownership. Streamed
and recovered fills count once per trade ID, including partial fills.

Attach optional context to a Nautilus order with
`tags=['META:{"signal_id":"abc","strategy_version":"v2"}']`. Use distinct
keys across JSON objects. Read the result with
`journal.owner(original_client_order_id)`. The journal stores these fields
locally in plaintext. Keep secrets out of tags. The submitting strategy owns the fills.

Check local allocations against broker positions with a read-only broker query.

```sh
uv run nautilus-alpaca allocations --config configs/paper.toml
```

The report groups shares by trader, strategy, position and symbol.
`unassigned` shows broker quantity minus attributed shares. A mismatch
exits with status 1. Legacy orders and manual trades receive no inferred
owner. Automated sales require a reconciled symbol and sufficient shares
for the submitting strategy after outstanding sell reservations. Investigate
differences against the original fills before resuming. The journal survives a cold start.

### Accounting and corporate actions

The `allocations` command reports open inventory and a `performance` list
including closed positions. Each row identifies the account-scoped trader,
strategy, position and symbol. `realized_gross_usd` uses the weighted-average
cost of owned fills and excludes commissions, fees, taxes and dividends.
`cost_basis_usd` is the remaining total basis. Dividend amounts move from
`dividends_receivable_usd` to `dividends_due_usd` on the payable date.
These fields are estimates. Confirm cash received through the activities
audit. Combined orders report P&L under their submitting strategy.

To enable automatic adjustments for a broker node, provide a trusted action
snapshot covering held symbols and dates since the earliest relevant fill.
Generate the JSON file with the `actions` command in the market data section
and set the following top-level TOML field before any table.

```toml
actions_file = "results/actions.json"
```

The path is relative to the process working directory. The node reads it on
startup, during exposure audits and before new orders. Refresh the file as
new events become available. The node does not fetch new announcements
itself. Without a file, it continues to use events already in the journal.
The adapter applies supported events on their ex-date in New York time
before that day's fills. Event IDs prevent repeat adjustments. Corrections
with conflicting data require review. Forward and reverse splits keep
total basis unchanged and must yield whole shares for each position and
match the broker total. Fractional results, unsupported events on owned
symbols and conflicting quantities require reconciliation. The adapter
does not edit live orders or rewrite old executions. If native quantities
disagree after a split, pause and reconcile before resuming.

### Strategy checkpoints

Pass strategies to the node builder using `strategies=`. A registered
strategy can implement `bind_checkpoint(self, checkpoint)`. This hook runs
after the account writer lock is acquired and before order recovery.
`checkpoint.load()` returns the most recent JSON dictionary or `None`.
Call `checkpoint.save(state)` at durable decision boundaries. Keys include
mode, broker account ID, trader ID and strategy ID. Writes are atomic and
reject stale revisions. Keep credentials out of the plaintext journal.

Save pending decisions before dispatch and verify uncertain outcomes with the broker before retrying. Backtests use fresh state.

### Native order recovery

The CLI registers the strategy returned by `--factory` automatically. For
custom nodes, pass the strategy instances when constructing the node. The
builder adds each strategy once and makes its identity available during
startup reconciliation. Keep each strategy's ID and order ID tag stable.

```python
from alpaca_adapter import Settings

settings = Settings.read("configs/paper.toml")
node = settings.build(strategies=(strategy_a, strategy_b))
node.run()
```

An order submitted with this version carries its original Nautilus
initialization in the local journal. At startup, the adapter verifies the
broker order, fill history, trader and unique strategy owner. It registers
each verified open order in the native cache before mass reconciliation.
This uses Nautilus's submit command internally with a reserved
`ALPACA_RECOVERY_ONLY` tag. The adapter blocks broker submission for this
tag. Nautilus can log a skipped stale submit when it has already applied
the recovered status. Modification and cancellation use the current broker
ID, including after a replacement. An interrupted replacement is adopted
only when the recorded patch, old and new broker IDs, and order terms agree.

For new bracket, OTO and OCO submissions, schema 7 stores the ordered group
with the reservations before dispatch. Recovery fetches the parent by client
ID and requests its nested broker record. It verifies the class, leg count,
terms, owner and known IDs before binding missing exit aliases. An already
terminal parent remains available for validating open exits. Missing records
keep the group pending. Conflicting identities abort reconciliation. Never
infer ownership from the symbol or price alone. Linked replacement remains
disabled. A partial exit that changes the sibling quantity requires review.

In `on_start`, inspect the cache before placing new orders. Only explicitly checkpointed strategy state is restored. Previously
delivered callbacks are not replayed. Use the journal for existing allocations. The native position
for a completed order can still be external. Strategies added only through
`node.add_strategy` after construction are unavailable for recovery.
Legacy records without initialization or group membership, execution algorithm
orders and unmatched owners are excluded from automatic adoption. Unresolved
open orders keep submissions paused. Verify those orders with the broker.

Run `.venv/bin/python -s scripts/verify_restart.py` for the offline crash
suite. Each scenario starts three strategies with a shared instrument. It
terminates child processes after simulated broker writes or after a partial
fill commits to SQLite. It checks the original owner's callbacks, native
position, journal balances and broker write counts. The bracket scenario
kills the process before the POST response reaches the adapter and verifies
three owned native orders after restart with just one broker POST. It uses
the `pending_new` parent and `held` exits seen in an Alpaca paper acknowledgment.
One parent DELETE must deliver all three cancellations to the owner and
clear every reservation. The test uses temporary
state and loopback servers. The separate paper probe submits a real paper
order and requires a flat, dedicated account.

### Optional broker limits

Add a `[limits]` table to a paper or live TOML file. The amounts below are
illustrative USD thresholds for tests. No thresholds were chosen for your
broker accounts. Omitted fields disable the corresponding check. The existing
funding, long-only and position checks remain active.

```toml
[limits]
max_gross_usd = 10000
max_symbol_usd = 2500
max_daily_loss_usd = 150
```

The checks run for new buys, linked buy entries and buy replacements across
all strategies. Exposure includes current market values, remaining buy limit
notional and the proposed purchase. Open sells do not release capital.
Market orders use a recent ask and stop buys use at least their trigger price.
A pending buy without a known limit blocks further buys.

Daily loss equals previous closing equity plus reported intraday adjustments
minus current equity. At or above the threshold the adapter denies new buys.
The adapter checks again at the next submission. A recovery in equity can
allow buys again. These checks do not liquidate holdings, cancel existing
orders, guarantee an execution price or cap realized losses. Covered sells
and cancellations remain available subject to existing safety checks.
Risk denials increment `risk_denials_total` and can trigger the optional webhook.
Broker limits are rejected in sandbox and backtest settings.

The local three-strategy scenario sends three simultaneous two-share buy
requests at USD 100 with a USD 600 gross cap. A manual position and manual
buy order consume USD 100 each. Exactly two strategy requests reach the
mock broker. The check verifies that the manual exposure stays outside
the native cache and that callbacks reach the owning strategies.
No broker credentials are needed.

```sh
uv run coverage run --append -m scripts.verify_adapter async --source --multi
uv run coverage report
.venv-verify/bin/python -I scripts/verify_adapter.py async --multi
```

### Read-only execution audit

Use a quiet account and a window covering all fills for the included orders.
Use the correct opening cash for the selected start. Zero below assumes that
the window includes the initial funding activity.

```sh
uv run nautilus-alpaca audit --config configs/paper.toml --start 2026-01-01 --opening-cash 0
```

The same command with a live config uses GET requests and live credentials.
It journals activities locally. It checks cash, filled quantities and total
fill value against each broker order. A discrepancy of half a cent or more
or a quantity mismatch fails the audit. Review `orders_without_quote` separately.
The slippage benchmark uses the most recent valid-sized quote returned at or
before order submission within `stale_seconds` for the configured feed. Invalid
or missing quotes are excluded and counted. Buys use the ask and sells use
the bid. Positive slippage means a worse fill. Basis points are weighted by
quoted notional. Resting orders include movement while waiting for execution.

`fee_net_usd` sums signed FEE and CFEE activity amounts independently of
slippage. A null result means there were no fee records. Other activity types
are reported separately in `net_amounts`. Charges may arrive after the fill.
No commission is inferred or posted back to the broker.

Native fills always carry a zero commission. Alpaca charges regulatory fees per
account at the end of the day, rounds the total and does not report an amount
for each fill. Nautilus P&L for live accounts is therefore before fees. Use this
audit for the amounts actually charged. Paper accounts are not charged.

## Adapter architecture and isolated tests

The wheel contains `src/alpaca_adapter`. Offline tests in `tests/` and broker probes in `probes/` live outside it.
`bootstrap.py` builds the node. `execution.py` connects the native execution
client to order commands, stream updates and reconciliation. Those services
receive separate immutable sets of dependencies defined in `ports.py`.
They share an `OrderState` per connection. It owns broker aliases, venue IDs
and open-order snapshot validation. Both preflight and the recurring audit
use this validation. `journal.py` persists account-scoped state. The client
opens its journal only after identifying the account.

| Boundary | What the checks enforce |
| --- | --- |
| Settings, journal, ownership and risk | Can load with Python site packages disabled |
| Backtesting | Can build an engine without importing the adapter's live clients or transport |
| Execution services | Use injected broker, journal, cache and event interfaces. No imports from the execution client or storage implementation |
| Distribution | Direct third-party imports match declared runtime dependencies. CI checks the installed wheel independently of the checkout |

The container exports runtime requirements from `uv.lock` in a build stage.
Pip verifies hashes and runs `pip check` in the final image. Development dependencies stay outside the image. Update the lockfile alongside
any dependency change.

Mypy covers the adapter source directory, including function bodies without
annotations. Pandas has no installed stubs in the development group.
The two configured factory instances implement the pinned Nautilus factory
callbacks. Its base classes declare static methods. Two local override
exceptions are paired with signature tests and native node launches.

The unit fixture constructs the adapter through its factory with the native
task runtime stubbed. This keeps thread-bound native objects out of mock
reference cycles. Native process tests exercise the real runtime and journal.
The combined statement and branch coverage floor is 85% for the adapter.

Run the adapter checks in a clean checkout.

```sh
uv sync --locked
.venv/bin/python -m unittest discover -s tests -t .
.venv/bin/mypy
.venv/bin/ruff check src tests probes scripts/verify_adapter.py scripts/verify_restart.py
```

Architecture tests check import direction and cycles. CI installs the built
wheel and exercises synchronous, asynchronous and multi-strategy execution
against local HTTP and WebSocket fixtures. Broker probes require separate
credentials.
