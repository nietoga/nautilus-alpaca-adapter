# Changelog

## 0.1.4

- Report order changes refused locally as `OrderModifyDenied`. Changes to another strategy's order or an unmanaged order previously raised an error without an event. Refusals by Alpaca remain `OrderModifyRejected`.
- Report the order as Alpaca has it shortly after an unconfirmed change. Previously the strategy heard nothing until the next reconnection. New orders stay blocked as before.
- Name the original command in every modify and cancel refusal. Nautilus only resolves a pending command when its ID matches.
- Return `done_for_day` orders to their strategy after a restart. Previously they blocked new orders until their status changed.
- Accept historical quote and trade requests for several instruments. Return the time bounds and parameters in every historical response.
- Convert quote sizes from before 2025-11-03 from round lots to shares, assuming 100-share lots. Run `sync` again to replace affected catalog partitions. Replays from an existing manifest keep their original sizes.

## 0.1.3

- Round streamed and historical prices to the instrument's precision. Previously the sandbox matching engine skipped trades and bars such as `100.1`. Sub-penny prices are rounded unless `tick_sizes` declares a finer increment.
- Stamp bars with their closing time, as Nautilus expects. Previously `ts_event` held the opening time. Daily bars use the exchange close, including half days. Historical requests omit the bar still in progress.
- Report the result of every cancellation. Previously a cancellation whose lookup also failed produced no event. Local refusals now arrive as `OrderCancelDenied`.
- Continue canceling the remaining orders when one cancellation fails.
- Keep `done_for_day` orders open. Previously they were reported as expired, although a GTC order can resume the next trading day.
- Reconcile accounts with 500 or more orders in the lookback window. Previously the node could not start.
- Keep streaming when Alpaca refuses a subscription. Previously all market data stopped until the node was restarted. Readiness stays false while requested data is missing. Other stream errors cause a reconnection.
- Load the instrument before subscribing to or requesting a symbol outside the configured list.

## 0.1.2

- Keep trading after a restarted strategy sells part of an earlier holding. Previously every later order in that session was denied with "Reconcile broker and Nautilus positions before trading".
- Release an order that never reached Alpaca. After a failed submission that Alpaca still does not know five minutes later, the order is reported as rejected. Previously it blocked new orders indefinitely, even after a restart. Linked orders and orders Alpaca ever confirmed still need review.
- Look up unconfirmed orders again every 15 seconds instead of only after a reconnection.
- Reconnect when order state becomes inconsistent. Previously new orders could stay blocked until the connection happened to drop.
- Finish a cancellation check when a request fails. Previously the order could not be canceled again.
- Accept subscription changes while the stream is reconnecting.
- Recognize the `stopped`, `suspended` and `calculated` order statuses.
- Wait for Alpaca to confirm each cancellation in the `cancel` command. Previously it usually reported a pending cancellation as a failure.
- Log the cause when a stream cannot be restored.
- Keep API keys out of logs. Previously, enabling DEBUG logging for the whole application recorded the WebSocket login message, including both keys. If you did this, rotate the keys and delete those logs.
- Log failed reconnections with their cause, and refused logins as errors. Previously the adapter retried them silently. Count them in `alpaca_reconnect_failures_total`.
- Include Alpaca's explanation when it rejects an order, cancellation or replacement, and the cause when an order is denied because the account could not be checked.
- Log retried reads, orders and cancellations without a confirmed outcome, failed account checks and failed journal writes.
- Show the time, level and source on every command line log message. Readiness messages keep their JSON after that prefix.

## 0.1.1

- Keep reconnecting when Alpaca returns a truncated or malformed response. Previously the order stream could stop until the node was restarted.
- Deny linked orders and reject modifications when a preflight response is damaged or incomplete. Previously the error escaped without an order event.
- Reserve request capacity for order submissions, replacements and cancellations so that ordinary reads do not use it up.
- Document installation from PyPI, declare supported operating systems and fix documentation links on the PyPI page.

## 0.1.0

First public release of the independent NautilusTrader adapter for Alpaca US equities.

- Run strategies in Nautilus backtests, sandbox simulation, Alpaca paper or explicitly enabled live mode.
- Stream quotes, trades and bars. Download IEX or SIP history into a local catalog for offline replay.
- Track strategy ownership, reservations, fills and checkpoints in SQLite. Recover supported standalone and linked orders after restarts.
- Monitor broker exposure and pause new orders when reconciliation fails.

Requires Python 3.14 and NautilusTrader 2.0.0rc11. The broker client targets long-only, whole-share US equities on POSIX systems. Live execution remains unverified. Review the [operations guide](https://github.com/nietoga/nautilus-alpaca-adapter/blob/v0.1.0/INFRASTRUCTURE.md) before submitting orders.
