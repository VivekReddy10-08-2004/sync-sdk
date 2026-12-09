# Operations

[Return to the docs index](README.md#deploy-and-operate) · [Deployment](deployment.md) · [Recovery runbook](restores.md#restore-procedure)

## Lifecycle and health

`SyncRuntime` is optional. `start()` validates schema and database access;
`drain()` atomically refuses new SDK operations and waits for active work;
`close()` drains and closes only resources explicitly passed as SDK-owned.
Host-owned engines and HTTP clients remain host-owned.

`create_health_router()` exposes `/health/startup`, `/health/ready`, and
`/health/live`. Startup checks schema. Readiness checks runtime state and the
authoritative database. Liveness does no external I/O and only shows that the
host can answer. Draining and incompatible metadata are unready.

Optional services are probed concurrently only if the host passes them:
`SyncRuntime(gateway, optional_checks={"kafka": kafka_ok})`. Each probe gets
one second. A failed probe makes readiness `degraded` and names the service,
but the route still answers 200, because ordinary synchronization does not
depend on Kafka or a diagnostics model.

## Contention and admission

`SQLAlchemyConfig.build(lock_wait_timeout=...)` bounds individual PostgreSQL
and MySQL lock waits. PostgreSQL uses transaction-local `lock_timeout`.
MySQL restores the previous pooled-session value after commit or rollback and
invalidates a connection if restoration fails. Recognized timeouts enter the
existing `RetryableError` and HTTP 503 path.

Keep `lock_wait_timeout < request timeout` so rollback and the response fit.
`max_concurrency` and `admission_timeout` bound in-process database work.
`max_tenant_concurrency` (partitioned mode, off by default) also caps each
authenticated tenant, so one tenant's devices cannot hold every slot while
they queue on their own partition lock. A request takes its tenant permit
first, then a global one, and waits at most `admission_timeout` in total.
Rejections are counted as `sync.gateway.admission.rejected` with
`sync.admission.scope` = `global` or `tenant` (never the tenant name), and
all waits as `sync.gateway.admission.wait` (milliseconds), labelled by the
bounded outcome `admitted`, `rejected`, `cancelled`, or `error`.

Rejected requests get a retry hint drawn from `overload_retry_after`
(default 1–3 s; HTTP rounds up to whole seconds), so rejected clients spread
out instead of returning together. Permits are per process: they are not a
rate quota and not distributed fairness. Tenant permit entries are removed
when idle because admission precedes the partition-registry lookup; this keeps
unprovisioned tenant IDs from growing the map without bound.

## Partition relay supervisor

`RelaySupervisor(store.partition_ids, relay_factory,
max_active_partitions=K)` pages the durable partition registry and runs at most
K `EventRelay` pages concurrently. Each worker releases its fenced lease after
one page, then discovery advances round-robin. A failed partition is reported
in the round's report and counted as `sync.relay.supervisor.failures` (labelled
by error type only, never by partition), without stopping healthy partitions.
`RecoveryRequired` and permanent configuration failures block only their
partition until the host corrects the problem and calls `resume(partition_id)`.
Temporary failures use bounded exponential backoff with jitter.
`stop()` starts no new relay pages: `run()` finishes the current round and
returns. Multiple supervisors still coordinate through existing durable leases
and fenced checkpoints.

Delivery remains at least once. Database fencing prevents stale checkpoint
advancement but cannot retract a Kafka message already sent by a stale worker.
Consumers must deduplicate stable event IDs.

## SQLite ownership

A persistent `SQLiteStore` takes a non-blocking OS advisory lock on the
canonical database path for its complete lifetime. A second cooperating owner
gets `StorageOwnershipError`. Process termination releases the OS lock;
lock-file existence alone is never treated as ownership. In-memory stores skip
the file lock.

## Capacity planning

```text
MaximumConnections = replicas * processes * pool_maximum
                   + relay_connections + administrative_connections
ArrivalRate < SustainableServiceRate
L = mean_arrival_rate * mean_time_in_system
DrainTime = backlog / (service_rate - arrival_rate)
Speedup = partitioned_throughput / baseline_throughput
ActiveRelays <= configured_worker_limit
```

Include pool overflow in `pool_maximum`. Backlog drain is meaningful only when
service rate exceeds arrivals and queued work can progress. Benchmark sustained
representative workloads; peak CI throughput is not a capacity promise.

Monitor transaction duration, lock wait, retry count, admission rejection,
relay ownership transitions, relay lag, scheduling latency, and storage growth.
Avoid tenant IDs as unbounded metric labels. The local Grafana test shows
how queue depth, transport failures, and admission rejections appear during
an interruption. [Dashboard capture and setup](observability.md#local-grafana-test-results)

Synchronization history is currently unbounded. Poll
`SQLiteStore.storage_growth()` and the gateway store's async `storage_growth()`
alongside database-native byte and free-space metrics. Alert early enough to
expand capacity before backup/restore and provisioning lead times are consumed.
See [the retention runbook](retention.md). Never manually delete SDK metadata to
reduce usage; the counters are diagnostic and do not establish a safe replay
floor.

Configure `max_pending` for the maximum unresolved count the device can
drain in its expected reconnect window. Combine the count with your maximum
serialized mutation size and provision headroom for replica data, retained
outcomes, SQLite WAL and recovery staging. Exercise that bound on the actual
device class. A per-device count cap does not constrain total historical
storage or gateway concurrency. [Queue admission](scheduling.md#admission-limit)

For capacity estimates, start with the measured backlog and compaction runs
for device storage, and the hosted partition comparison for gateway throughput.
[Device measurements](qualification-evidence.md#performance) · [Gateway partition trials](releases/distributed-scalability.md#scalability-benchmark)

## Current limits

- Automatic feed/result retention is disabled pending replay-floor, relay and
  mutation-identity retention contracts; storage growth is unbounded.
- Among the built-in adapters, hybrid snapshot recovery is supported for
  explicitly configured PostgreSQL gateways. Replay of uncertain mutations
  still requires authoritative evidence.
- SQLite shared-WAL multi-host operation is unsupported.
- Lock timeout does not guarantee tenant fairness or bound a whole request.
- The supervisor bounds concurrency, not worst-case delivery latency.
