# Sync-SDK — Core reliability and scalability qualification

**Status:** qualification plan audited against the current branch

**Baseline:** `148a9cd` on `postgresql-snapshot-recovery`, draft PR #19

**Support policy:** ordinary synchronization remains supported across the
existing adapters. Authoritative snapshot recovery is opt-in and PostgreSQL
only. History pruning remains disabled.

## Audit result

The original proposal was useful, but it over-stated what the current branch
already proves. The current branch and PR #19 verify:

- Python 3.12, 3.13 and 3.14 test suites, Ruff, mypy and package installation.
- Live PostgreSQL/MySQL adapter, partition, multiprocess and benchmark jobs.
- Live MongoDB replica-set adapter tests.
- PostgreSQL durable immutable snapshots, retention pins, gateway-object
  restart, write serialization, expiry cleanup and fail-closed unversioned rows.
- HTTP epoch recovery, post-commit lost-response replay and exactly-once
  retry effects at the database/feed level.
- SQLite crash/restart, staged snapshot promotion and pending-mutation
  reconciliation behavior.

The following are not proven by PR #19 and remain qualification work:

- A physical PostgreSQL backup restore using `pg_dump`/`pg_restore` or the
  deployment's backup product.
- Killing a real client process during a live PostgreSQL snapshot page or
  promotion boundary.
- Snapshot authorization across two tenant/partition scopes.
- Concurrent snapshot resource-limit and cancellation behavior.
- A 30-minute soak, repeated recovery benchmarks and measured storage growth.
- Real Kafka broker failure and fencing behavior.
- Declarative YAML integration; the `declarative-yaml` branch is not in this
  baseline.

Do not describe epoch rotation alone as a physical restore test. Do not claim
production capacity, bounded storage, Kafka verification or YAML support from
the passing PR checks.

## What is implemented now

The existing implementation provides the following release contract:

1. A committed mutation whose response is lost remains retryable locally.
2. An identical retry returns the durable result without duplicating the
   business row or feed effect. Reusing the ID with different content is a
   conflict.
3. Epoch or cursor divergence persists `RecoveryRequired` and stops normal
   synchronization without resetting the local outbox or replica.
4. PostgreSQL recovery downloads a bounded immutable snapshot, verifies its
   integrity, promotes it atomically and classifies pending/uncertain work.
5. Previously acknowledged effects missing from a restored snapshot are
   surfaced as potential data loss; they are not silently replayed or deleted.
6. Snapshot sessions and retention pins are durable and expire lazily. They do
   not enable change-feed or processed-result pruning.

MySQL, MongoDB, SQLite and custom stores continue ordinary synchronization, but
their authoritative snapshot recovery is unsupported and fails closed.

## Qualification gates

### P0 — correctness and compatibility

Run the existing commands on the exact candidate SHA:

```sh
uv sync --locked --group dev --all-extras
uv run pytest -q
uv run ruff check src tests benchmarks app
MYPYPATH=src uv run mypy src benchmarks/sync_throughput.py \
  benchmarks/reconnection_storm.py app
uv lock --check
uv build --no-sources
```

The live adapter workflow must pass without required-service skips. It runs on
pull requests, `master`, `release/**` and manual dispatch; a feature-branch
push alone is not enough.

The PostgreSQL live gate must include:

```sh
tests/integration/test_postgresql_snapshots.py
tests/integration/test_sql_database_adapters.py
tests/integration/test_partitioned_sync.py
tests/integration/test_multiprocess_gateways.py
```

### P0 — physical restore rehearsal

On an isolated PostgreSQL deployment:

1. Stop gateways, relays and capture workers.
2. Create a backup and record its timestamp/LSN where the backup product
   supports it.
3. Commit writes after the backup, including one acknowledged mutation and one
   pending local mutation.
4. Restore the database and verify the surviving authoritative state.
5. Rotate the database epoch before restarting any service.
6. Restart the gateway and recover a client through the HTTP path.
7. Verify preserved pending work, explicit potential-data-loss reporting and
   no automatic replay of uncertain writes.

This is a scheduled/manual gate, not a shared-runner pull-request test. The
repository's deterministic epoch-rotation test is a protocol test, not a
backup-product test.

### P0 — missing live scenarios

Add these only when the live PostgreSQL environment is available:

- terminate a child client after a committed snapshot page and reopen its
  SQLite file;
- terminate before and after local snapshot promotion commit;
- request a snapshot from the wrong tenant/partition and assert rejection;
- cancel concurrent recovery requests at session, page and byte limits;
- run an independent expected-state ledger through recovery and catch-up.

Use barriers and real process termination. A mocked exception is not evidence
of crash recovery.

### P1 — performance and capacity

Start with 1,000 and 10,000 records. Treat 100,000 as a configured boundary,
not a routine workload: PostgreSQL snapshot limits are 100,000 rows, 64 MiB,
four active sessions and a 15-minute TTL. Use targeted cases rather than a
full Cartesian product. Report payload size, page size, writers, seeds,
database version, hardware, median and spread.

Run one 30-minute PostgreSQL qualification soak before repeating selected cases
three times. This is scheduled/pre-release evidence, not a pull-request gate.
Measure goodput, latency, retry amplification, lock waits, memory, disk,
sessions/pins, cleanup and storage growth. Do not add pruning to the benchmark
and do not report a speedup without raw results and correctness counters.

## Explicitly deferred

- Safe bounded retention and automatic pruning.
- MySQL/MongoDB snapshot materialization.
- Existing-database partition migration and dynamic sharding.
- Adaptive scheduling and hot-tenant rebalancing.
- Broker-side Kafka producer fencing.
- Declarative YAML until its branch is rebased, audited and tested against this
  baseline.

These are separate issues, not hidden release requirements. Unbounded metadata
growth and the prohibition on manual deletion remain operational limitations.

## Definition of done

The conservative release may claim qualification when the P0 CI gates and
existing live adapter checks pass, supported limitations are documented, and
the physical restore rehearsal is separately completed before advertising
restore-tested operations. Performance and storage claims require their own
raw benchmark evidence. No release claim implies exactly-once delivery,
automatic recovery of acknowledged writes lost by a restore, bounded storage,
Kafka verification or YAML support unless those gates are completed.

**Evidence boundary:** PR #19 passed its configured CI and live adapter jobs.
The physical restore, live child-process recovery, authorization stress,
30-minute soak and Kafka gates have not been run on this branch.
