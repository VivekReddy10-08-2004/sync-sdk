# baseline/contracts: Baseline, contracts, and failure taxonomy

**Branch:** `baseline/contracts` · **Base:** `master` (`2bd37f0`) · **Roadmap phase:** 1

## Summary

This branch sets the starting point for the roadmap. It re-runs the existing
suite and the SQLite benchmark, writes down the guarantees 0.2.0 provides and
how each failure class behaves, and cleans up repository hygiene. It changes
no runtime code.

## What changed

| File | Change |
| --- | --- |
| `.gitignore` | Reduced to artifacts this project produces: uv build output, `.venv/`, pytest, pytest-cov, mypy, and Ruff caches, SQLite databases and their WAL sidecars, and local planning notes (`Next_Steps.md`, `Updates/`). |
| `.env` | Removed from the index. It was committed before the ignore rule existed, so git kept tracking it. The local file is unchanged. It contained only a local SQLite URL. |
| `.env.example` | New. Documents `SYNC_DATABASE_URL` with the reference gateway's default value. |
| `docs/contracts.md` | New. Device, gateway, and retry contracts; HTTP failure mapping; failure classes F1–F10; known gaps. |
| `docs/implementation/` | New. Branch index, merge order, note template, and this note. |

## Baseline measurements

Measured on December 1, 2026, on Linux x86-64 with 32 logical CPUs, Python
3.12.4, and SQLite 3.45.3.

**Test suite** (`uv run pytest -q`): 58 passed, 3 skipped, 0 failed. Two skips
are SQL-only adapter-contract cases that do not apply to the test-only document
adapter; the third is the live MongoDB test, because `SYNC_TEST_MONGODB_URL`
was not set. The SQL adapter contract ran against SQLite only, because
`SYNC_TEST_POSTGRES_URL` and `SYNC_TEST_MYSQL_URL` were not set. `ruff check`
and `mypy` both passed.

**SQLite throughput** (`benchmarks/sync_throughput.py`, 1,000 mutations, 100
warmup, batches of 100):

| Concurrency | Applied | Failed | Successful mutations/s | Mean batch latency | p95 batch latency | Audit | Run passed |
| ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| 1 | 1,000 | 0 | 100.88 | 991.3 ms | 1,016.8 ms | Passed | Yes |
| 8 | 500 | 500 | 96.67 | 3,751.2 ms | 5,170.2 ms | Passed | No |

The eight-writer run had five `OperationalError` batch failures from SQLite
write locking. The correctness audit still passed: failed batches left no
partial rows or feed entries. This reproduces the result in
[`docs/benchmarks.md`](../benchmarks.md) (seven failures in October). Single
short runs on a shared workstation are not capacity claims.

PostgreSQL, MySQL, and MongoDB were not benchmarked locally. Their baseline is
the Database adapters workflow in GitHub Actions.

## Findings that shape later branches

| Finding | Taxonomy | Addressed by |
| --- | --- | --- |
| One bad mutation blocks the whole outbox | F8 | `queueing-support` |
| No per-mutation retry state, priority, delay, or dependencies | — | `queueing-support` |
| Failures produce metrics but no sanitized incident record | — | `diagnostics-mvp` |
| Committed changes reach devices only through pulls | — | `kafka-relay` |
| One shared clock serializes every gateway write | F7 | `partitioning` |
| Replays match on `mutation_id` alone | — | Open; recorded in `docs/contracts.md` |

## Not implemented

No runtime behavior changed. The replay identity gap is documented, not
fixed: fixing it changes the wire contract and needs its own decision.

## Verification

```sh
uv run pytest -q
uv run ruff check src tests benchmarks
MYPYPATH=src uv run mypy src benchmarks/sync_throughput.py
uv run --extra sqlite python benchmarks/sync_throughput.py \
  --mutations 1000 --warmup 100 --batch-size 100 --concurrency 1 --fail-on-errors
```

## Merge notes

Merge first. Every other roadmap branch starts from this one.
