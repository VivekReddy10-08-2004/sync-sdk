# Offline Sync SDK 0.3.0

This release adds faster SQLite enqueue, commit-triggered synchronization,
safer dispatch, and PostgreSQL snapshot recovery. It requires Python 3.12
or newer.

## Highlights

- **Device synchronization.** A durable SQLite enqueue wakes the sync worker,
  with periodic polling for remote changes. Indexed dependency lookups improve
  enqueue scaling. SQLite claims eligible mutations atomically before
  dispatch. HTTP batches honor serialized byte and mutation-count limits.
  Oversized mutations enter durable quarantine while unrelated work can
  continue.
- **Gateways and recovery.** Opt-in tenant partitioning uses host-authenticated
  scopes. Bounded admission and retry hints help manage overload. PostgreSQL
  supports opt-in authoritative snapshots and recovery after an epoch change.
  Mutation history helps reconcile uncertain writes. Kafka relay checkpoints
  support lease fencing.
- **Configuration and operations.** Strict versioned YAML uses host-owned
  bindings. Runtime health checks and draining support gateway operation.
  OpenTelemetry metrics can feed the importable Grafana performance dashboard.
- **Diagnostics and security.** Native playbooks provide local advice. The
  separately deployable LangChain service adds bounded, read-only
  investigations with scoped evidence. The SDK hardens tenant resolution,
  request limits, redirect handling, and permissions on newly created POSIX
  SQLite files. Applications own authentication, business authorization, TLS,
  and credentials.

## Upgrade from 0.2.0

- Stop older gateway, relay, and capture writers before upgrading shared
  server metadata. Run the documented migration once before starting the
  upgraded services. Mixed `0.2.0` and `0.3.0` gateway operation is unsupported.
- Back up device databases before the SQLite outbox upgrade. Single-partition
  mode remains the default. Opt-in partitioning requires a fresh
  partition-aware database and a trusted tenant context.
- Authoritative snapshot recovery is PostgreSQL-only. Sync history continues
  to accumulate. The [release engineering
  guide](https://github.com/VivekReddy10-08-2004/sync-sdk/blob/master/docs/release-engineering.md#upgrading-from-020)
  covers migration and rollback.

## Verification

The local dispatch qualification completed 20,000 durable SQLite enqueues
in 28.54 seconds at seven SQL statements per mutation. Idle commit-to-dispatch
latency on a scripted transport was 3.39 ms at p50, 7.29 ms at p95, and
10.76 ms at p99. These measurements describe the test workloads.

The implementation and dashboard passed the
[hosted CI workflow](https://github.com/VivekReddy10-08-2004/sync-sdk/actions/runs/48105239393)
and [live database workflow](https://github.com/VivekReddy10-08-2004/sync-sdk/actions/runs/48105239487).
See the [changelog](https://github.com/VivekReddy10-08-2004/sync-sdk/blob/v0.3.0/CHANGELOG.md#030---2026-12-08)
and [developer guides](https://github.com/VivekReddy10-08-2004/sync-sdk/blob/master/docs/README.md).
