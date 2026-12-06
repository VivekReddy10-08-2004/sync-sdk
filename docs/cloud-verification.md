# Cloud verification

This file defines evidence required for the cloud-readiness release. Results
must name the exact commit, artifact hash, environment, database settings,
workload, and duration. Local or CI results are not production capacity claims.

## Required functional matrix

| Scenario | Required evidence |
| --- | --- |
| Incompatible schema | push, pull, startup, capture, and relay refuse work |
| Interrupted Mongo migration | marker remains non-ready; rerun validates safely |
| Compatible mixed versions | fingerprints, cursors, events, and writes agree |
| Gateway replacement | lost response replays the stored authoritative result |
| Client replacement | mounted SQLite directory retains pending mutations |
| Duplicate SQLite owner | second process receives `StorageOwnershipError` |
| Database unavailable | readiness fails while liveness remains independent |
| Partition lock timeout | full rollback and retryable 503 |
| Multiple gateways | tenant isolation and partition ordering remain correct |
| Relay replacement | lease takeover resumes from fenced checkpoint |
| Partitions > slots | bounded tasks and round-robin progress |
| Optional dependency outage | ordinary synchronization continues |
| Graceful shutdown | new work stops; active work drains or times out visibly |
| Database restore | epoch/cursor validation enters recovery-required state |

Run the primary suite and live adapter workflow on the release-candidate commit:

```sh
uv lock --check
uv run ruff check src tests benchmarks app
MYPYPATH=src uv run mypy src benchmarks/sync_throughput.py app
uv run pytest -q
```

The live workflow provisions PostgreSQL 16, MySQL 8.4, and a three-member
MongoDB 8 replica set. It exercises multi-process writers, epoch rotation,
relay fencing, tenant partitions, and adapter-specific failover behavior.
Skipped environments and scenarios must be listed, not folded into pass counts.

## Deployment benchmark

Run equivalent workloads for:

- one gateway, one partition;
- several gateway replicas, one partition;
- several independent tenant partitions;
- one hot tenant beside healthy tenants;
- lock-timeout recovery;
- more relay partitions than active slots.

Run for about 30 minutes initially and record successful mutations/second, P95
and P99 latency, lock wait, retries, connection count, admission rejection,
relay progress, relay lag, and all errors. Repeat equivalent workloads. A
shorter CI benchmark is a regression signal only.

## Release evidence

Before marking the release ready, append:

- release commit and branch;
- full-suite pass/skip counts;
- each live-adapter workflow URL and pass/skip counts;
- wheel and sdist SHA-256 hashes;
- clean-wheel smoke result;
- Compose replacement/persistence result;
- benchmark configuration and raw artifacts;
- every unsupported or untested scenario.

## Unverified until live execution

Repository tests can verify code paths but cannot prove cloud filesystem
semantics, production proxy limits, real connection budgets, long-duration
fairness, or operator restore procedures. These remain deployment-specific
acceptance work.

## Current status (working tree, not committed)

| Area | Status | Evidence |
| --- | --- | --- |
| Full suite, Ruff, mypy, lockfile | Locally verified | 278 passed, 13 skipped; the skips are live PostgreSQL, MySQL, and MongoDB tests. |
| SQL compatibility marker and Alembic `a72d904be183` | Locally verified (SQLite) | Fresh `upgrade head`, downgrade, and re-upgrade; legacy recognition; reinitialization keeps the marker. |
| Reference app startup, health, and drain | Locally verified (SQLite) | Unmigrated and schema-version-2 databases refuse startup; `/health/*` return 200; after `drain()` readiness and pulls return 503. |
| Installed-wheel synchronization | Locally verified | The `0.3.0a1` wheel, installed with the `sqlite` extra in a clean environment, ran `examples/pluggable_tasks.py`. CI now repeats this. |
| Tenant context example | Locally verified | `test_tenant_gateway_example.py`: tenant isolation, 401 for unknown credentials, readiness. |
| Optional-dependency degradation, supervisor stop and failure metric | Locally verified | Unit tests. |
| Partition lock timeout and rollback | Written, live only | `test_partition_lock_wait_is_bounded_and_rolls_back` (PostgreSQL, MySQL). |
| MongoDB marker, rerun, interrupted migration, index conflict | Written, live only | `test_mongodb_schema_compatibility_marker`. |
| Docker image and Compose (persistence, replicas, replacement) | Not verified | Docker was unavailable in the development environment. |
| Mixed-version rolling upgrade | Not applicable yet | `0.2.0` is marker-unaware; see release-engineering.md. |
| Sustained deployment benchmark | Not run | Requires the Compose deployment. |
