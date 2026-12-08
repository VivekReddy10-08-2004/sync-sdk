# Sync-SDK qualification evidence

Local and GitHub Actions results identify their measurement origin in their
environment manifests. Compare results only for the same workload and backend.
A shared runner and a developer machine have different CPU, memory,
storage, and scheduling conditions.

## GitHub Actions jobs

| Job | Work and exported evidence |
| --- | --- |
| **CI / test** | Core tests for Python 3.12–3.14, JUnit, and the Python 3.12 SQLite, queue, reconnect, and diagnostic replay results. |
| **CI / diagnostics-service** | Independent add-on tests and one- and two-process bursts against a scripted BYOM endpoint. |
| **CI / container-images** | Builds the gateway and AI add-on images. Runs a migration, proves cross-gateway replay idempotency, restarts the persistent reference client, and exercises the add-on image against a loopback model fixture. Both runtime images have non-root gates. |
| **Database adapters / live-sql** | Real PostgreSQL and MySQL adapter and multiprocess tests, PostgreSQL backup and restore with that server's native tools, and throughput runs. |
| **Database adapters / live-mongodb** | A three-member MongoDB replica set, integration tests, and throughput runs. |
| **Database adapters / live-kafka** | Real-broker acknowledgement loss, replay, and relay lease handoff. |
| **Database adapters / postgres-soak** | Scheduled and manual sustained PostgreSQL workload, epoch rotation and snapshot recovery, incremental catch-up, database and replica audits, storage samples and raw batch timings. |

The extended job defaults to 30 minutes and 1,000 records. In the existing
**Database adapters** manual workflow, select 1,000 or 10,000 records and
30–1,800 seconds. Provisioning and the initial replica load precede the timed
interval. Recovery and correctness checks run during that interval. The
schedule targets the default branch under GitHub's workflow rules.
[GitHub Actions scheduled events](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#schedule)

Artifacts contain machine-readable benchmark output, JUnit, and relevant
process logs. The host manifest records package and service versions, CPU
and memory, Git commit and working-tree identity, and CI run metadata.
The image job also records package versions from inside each runtime image.
Throughput reports include per-batch timings and a post-run correctness
audit. The reconnect report includes each seed and identifies an
event-loop experiment with simulated service time. The sustained report
writes JSON Lines one sample at a time so earlier evidence survives a
later failure.

## Local user-space qualification

Use isolated Python environments and disposable databases. Set the
existing `SYNC_TEST_POSTGRES_URL`, `SYNC_TEST_MYSQL_URL`,
`SYNC_TEST_MONGODB_URL`, and `SYNC_TEST_KAFKA_URL` variables for running
native user-space services. PostgreSQL backup and restore also needs
matching `pg_dump` and `pg_restore` on PATH and
`SYNC_TEST_POSTGRES_RESTORE=1`. See the [PostgreSQL lab](postgresql-reliability-lab.md)
and [test guide](../TESTING.md).

Useful output paths for a local run are below. The
`artifacts/qualification/` directory is ignored by Git.

```sh
mkdir -p artifacts/qualification/local
uv run python benchmarks/environment.py --output artifacts/qualification/local/environment.json
uv run pytest -q -rs --junitxml=artifacts/qualification/local/pytest.xml
uv run python benchmarks/sync_throughput.py --mutations 1000 --warmup 100 \
  --batch-size 100 --concurrency 1 --fail-on-errors \
  --output artifacts/qualification/local/sqlite-throughput.json
uv run python benchmarks/queue_scheduling.py --relationships 2000 --producers 4 --batch-size 100 \
  > artifacts/qualification/local/queue-scheduling.json
uv run python benchmarks/reconnection_storm.py \
  > artifacts/qualification/local/reconnection-storm.json
```

Point the sustained benchmark at an **empty, disposable PostgreSQL test
database**. Its readback audit compares PostgreSQL business rows, record
versions, mutation results and feed cursors against the generated workload
and the recovered SQLite replica.

```sh
uv run python benchmarks/postgres_recovery.py --duration-seconds 75 \
  --recovery-interval-seconds 25 --records 1000 --seed 42 \
  --output artifacts/qualification/local/postgres-soak.jsonl
```

The sustained workload uses controlled epoch rotation and recovery. The
separate PostgreSQL integration test proves recovery after a real
`pg_dump` and `pg_restore`. The one- and two-replica AI benchmark uses a
scripted model and verifies admission and fallback. It leaves model
accuracy and production capacity to provider and deployment qualification.

### December 7, 2026 local run

User-space runs used an Intel Core i9-14900 with 32 logical CPUs and 31 GiB
of RAM. Live services were PostgreSQL 16.15, MySQL 8.0.46, a three-member
MongoDB 8.0.38 replica set, and Kafka 4.1.2. The raw environment manifests
contain the Python, SQLite, driver, and Git details. Some smoke tests and
interpreter checks overlapped the local throughput sweep on this host.

- The full core suite on Python 3.12 passed 418 tests, with six
  adapter-specific skips. The streaming PostgreSQL backup and restore
  test also passed in a separate run.
- Python 3.13 and 3.14 each passed 372 core tests with 28 skips in runs
  with external services disabled. The add-on passed seven tests on each
  Python version from 3.12 through 3.14. LangSmith emitted a transitive
  deprecation warning on Python 3.14.
- Two local gateway processes returned the same result on mutation
  replay and produced one feed entry. The persistent reference client
  pulled one change on the first run and zero after restart.
- The SQLite queue run scheduled all 4,000 mutations with four producers,
  zero dependency order violations, and an empty outbox at the end. The
  20,000-mutation run was stopped during enqueue and is recorded as
  incomplete.
- The add-on replica test processed one report with one replica and two
  with two replicas. The other requests returned the validated fallback
  while the local SDK enqueue succeeded. Scripted replay passed all ten
  incidents, including all six holdout cases.
- SQLite and the live adapters passed all 22 throughput audits. The
  75-second PostgreSQL run committed 1,000 initial records and 4,000
  updates, completed three snapshot recoveries, and passed all five
  database and replica audits with zero retries.

The adapter sweep uses three 1,000-mutation trials for each single- and
four-partition configuration, with 100 warmup mutations, batches of 100,
and concurrency eight. Each backend also gets a 2,000-mutation run with
80% of traffic routed to one of four partitions. These throughput
measurements include the gateway and database adapter call path.

The raw logs, JUnit files, benchmark reports, and machine manifests are
collected in `artifacts/qualification/local-evidence.tar.gz` on the
development machine. The new hosted jobs were checked with `actionlint`.
The Docker runs and 30-minute hosted workload have no measurements in
this local archive.

### Enqueue scaling

Run `uv run python benchmarks/enqueue_scaling.py 1000` on Linux for one
workload size. Each run creates an empty file-backed SQLite outbox and
starts the SDK worker before timing. Four producers enqueue one order
after its customer, using the same relationship as the scheduling
benchmark. All mutations remain pending throughout the run. The final
checks count committed, pending, and inferred dependency rows.

Wall time covers mutation creation and enqueue. Each latency sample
covers the asynchronous call, including the wait for the serialized
worker and the durable commit. Worker-connection tracing counts `SELECT`
separately and includes transaction statements in the SQL total. Tracing
is active during timing. RSS is for the whole process and includes SQLite,
Python, the worker thread, and the retained latency samples.

The December 7 local run measured 1,000, 2,000, 4,000, 8,000, 16,000, and
20,000 mutations once each. The processes overlapped on the same host and
were pinned to separate physical performance cores. All six queues matched
the expected pending and dependency counts. Wall time rose from 4.84 s to
1,271.31 s, with seven SQL statements per mutation at every size. The
summary and raw samples are in `artifacts/qualification/enqueue-scaling/`.

The indexed rerun used the same script, host, CPU assignments, transaction
settings, and workloads. At 20,000 mutations, wall time fell from 1,271.31 s
to 28.33 s, p95 latency from 710.73 ms to 8.71 ms, and peak RSS from
41.41 MiB to 39.25 MiB. Every size retained seven statements per mutation
and passed the pending and dependency counts. Comparison CSVs, raw samples,
per-operation SQL timings and query plans are in
`artifacts/qualification/enqueue-optimization/`.

The previous ID lookup searched the status index and sorted matching rows
by position before Python decoded candidates to find the parent. The partial
index now searches unresolved entries by entity and record ID in position
order. At a preloaded depth of 20,000 rows, the direct order probe decoded
one candidate after the change. Median candidate SQL time fell from 82.19 ms
to 0.037 ms. The profiler timed transaction begin and commit separately and
compared direct enqueue with one and four async producers. Queue graph and
priority calculations ran during scheduling, outside the measured enqueue
path.

The startup migration check scans the outbox once when a store connection
opens. The async worker scans the registered entity schemas each time it
refreshes schema definitions. Payload-key relationships still use the
entity-level lookup, and an explicitly configured queue limit still counts
unresolved rows through the status index. The scaling run exercised
record-ID relationships with the default queue configuration.

## Event-driven sync worker

Three local trials per implementation used a one-second poll interval, durable
SQLite, the same CPU affinity, and a scripted link. Latency starts after the
SQLite enqueue commit and ends on entry to the successful transport push.
Interrupted trials include time queued during the outage and retry backoff.

| Workload | Polling p50 / p95 / p99 (ms) | Event-driven p50 / p95 / p99 (ms) |
| --- | --- | --- |
| Idle | 979.38 / 1,001.90 / 1,002.73 | 3.99 / 8.91 / 11.64 |
| Concurrent producers | 969.29 / 981.19 / 984.24 | 21.50 / 44.86 / 50.48 |
| Sustained producers | 2,756.56 / 5,036.07 / 5,335.34 | 8.33 / 18.86 / 24.28 |
| Scripted interruptions | 251.24 / 1,265.12 / 1,272.41 | 247.96 / 264.17 / 268.55 |

The sustained test used eight producers with 250 mutations each. All workloads
acknowledged every accepted mutation and left an empty outbox. Once the scripted
link returned, the median wait was 163.25 ms for polling and 159.30 ms for the
event-driven loop. The persisted retry deadline still determined the next
attempt. A separate idle probe measured commit to sync-cycle start at 0.35 ms
p50, 0.44 ms p95 and 3.40 ms p99. This probe excludes dispatch preparation
and its durable SQLite write.

Local samples and environment metadata are in
`artifacts/qualification/worker-notification-evidence.tar.gz`.

## Dispatch claim and byte batching follow-up

The subsequent local rerun used the same isolated SQLite enqueue workload
and scripted-link dispatch scenarios, after atomic dispatch claims and
byte-aware batching were added.

| Measurement | Result |
| --- | --- |
| 20,000 durable enqueues | 28.54 s, 700.83 mutations/s, and seven SQL statements per mutation |
| Idle durable commit to successful dispatch entry | 3.39 ms p50, 7.29 ms p95, and 10.76 ms p99 |
| Local integrated correctness suite | 440 core tests passed with six adapter-specific skips, plus seven optional diagnostics service tests |

These figures describe that local qualification run. The separate hosted
30-minute PostgreSQL recovery soak recorded 180,800 committed writes.
[Hosted soak](https://github.com/VivekReddy10-08-2004/sync-sdk/actions/runs/47948522998/job/147080202491)

Local raw samples, environment records and JUnit reports are in
`artifacts/qualification/dispatch-correctness-evidence.tar.gz` where the local
qualification artifacts were retained.
