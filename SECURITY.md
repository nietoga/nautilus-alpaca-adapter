# Security

Report suspected vulnerabilities privately through [GitHub security advisories](https://github.com/nietoga/nautilus-alpaca-adapter/security/advisories/new) when available. If private reporting is unavailable, request a private contact channel from the maintainer without disclosing the vulnerability. Include the commit, environment, impact and a minimal offline reproduction.

Never post credentials, account numbers, order IDs, trading logs, SQLite journals or webhook URLs. Revoke exposed credentials through the provider. Keep paper and live secrets separate. Store journals, backups, checkpoints and reports in private directories. Strategy factories execute Python with the privileges of the running process.

For an unexpected order, check the brokerage account directly. Pausing submissions does not cancel open orders. Review the [recovery procedure](INFRASTRUCTURE.md#pause-cancel-recover) before restarting.
