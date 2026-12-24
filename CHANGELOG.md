# Changelog

## 0.1.2

- Keep trading after a restarted strategy sells part of an earlier holding. Previously every later order in that session was denied with "Reconcile broker and Nautilus positions before trading".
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
