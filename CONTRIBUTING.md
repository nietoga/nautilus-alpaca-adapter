# Contributing

Use Python 3.14 and uv. Keep changes focused and include a regression test for each behavior change. Use synthetic symbols, IDs and account data in fixtures. Keep proprietary data and credentials out of issues, commits and logs.

## Local checks

```sh
uv sync --locked
uv run ruff check src tests probes scripts
uv run ruff format --check src tests probes scripts
uv run mypy
uv run coverage run -m unittest discover -s tests -t .
uv run coverage run --append -m scripts.verify_adapter async --source
uv run coverage run --append -m scripts.verify_adapter async --source --multi
uv run coverage report --fail-under=85
uv run python -s scripts/verify_restart.py
```

The restart verifier terminates child processes deliberately and uses temporary state. CI also builds and installs the wheel, runs the synchronous and asynchronous node checks, then builds the container. All normal checks run without broker credentials. The opt-in programs in `probes/` include tests that place orders in a paper account. Read the [probe guide](INFRASTRUCTURE.md#broker-order-coverage-and-tests) before using them.

## Design

Keep signal logic in strategies. Keep broker I/O in the transport layer and persistence in the journal. Preserve the rule that ambiguous order outcomes block resubmission. Changes to ownership or cancellation should include manual orders and multiple strategy IDs in their tests.

When changing dependencies, regenerate `uv.lock` with `uv lock`. Validate changes to the Nautilus pin with the installed wheel and both node launch modes. Describe compatibility or journal migration requirements in the pull request.
