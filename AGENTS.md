# Instructions for this repository

Run commands from the repository root unless a guide specifies another directory.
Use Python 3.12+ and the checked-in `uv.lock`. The optional diagnostics service
uses its own project and lockfile.

## Implementation workflow

1. Find the affected code and targeted test command in the
   [implementation map](docs/implementation/README.md). Read the linked contract
   before changing a wire model, transaction, or storage schema.
2. Check `git status --short` before editing. Preserve existing changes. Trace
   the feature from its public entry point to the adapter or store that commits
   the result.
3. Run the focused tests in the map. For shared sync behavior, also run the
   core suite below. Run the service test command separately when its behavior
   or SDK integration changes.
4. Update the feature guide if behavior, configuration, or operator steps
   change. Report commands, results, and any skipped live dependencies. Keep
   run output under the ignored `artifacts/qualification/` directory.

## Core checks

```sh
uv run --locked --all-extras pytest -q -rs
uv run --locked --all-extras ruff check src tests benchmarks app .github/scripts
uv run --locked --all-extras mypy src
```

Use disposable databases for [live tests](TESTING.md#live-integrations).
For schema changes, verify existing data and the upgrade path. For changes to
retry, recovery, or authorization, verify the persisted state after failure in
addition to the returned status. See [sync contracts](docs/contracts.md) and
[release engineering](docs/release-engineering.md).
