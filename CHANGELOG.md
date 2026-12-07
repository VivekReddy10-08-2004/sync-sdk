# Changelog

Notable changes to Sync SDK are recorded here. The project follows semantic
versioning while allowing breaking API changes before version 1.0.

## [Unreleased]

### Added

- Versioned SQL and MongoDB schema compatibility markers with explicit legacy
  migration, operation-time enforcement, and a `0.3.0a1` prerelease version.
- Composable runtime draining and structured startup, readiness, and liveness
  checks with an optional FastAPI health router.
- Configurable SQL lock waits, exclusive persistent SQLite store ownership, and
  a bounded round-robin partition relay supervisor.
- A non-root, installed-wheel reference image and Compose deployment with
  explicit migration and persistent PostgreSQL and client SQLite volumes.
- Degraded readiness for optional services, supervisor failure metrics and
  graceful stop, a tenant-context host example, and an installed-wheel
  synchronization smoke test in CI.
- Opt-in tenant partitions with authenticated tenant routing, independent
  partition clocks, partition-aware cursors, and per-partition relay progress.
- Durable relay leases and transactional checkpoint fencing.
- Bounded gateway admission and partition contention diagnostics.
- Randomized overload `Retry-After` hints and client jitter when a server hint
  wins, an optional per-tenant admission cap sharing one admission deadline,
  admission scope and wait metrics, and an exploratory reconnection storm model.
- Reconnection diagnostics playbooks (overload, synchronized retries, tenant
  overload, partition lock timeout), every matching playbook in reports, and
  opt-in model investigation of ambiguous incidents.
- Live PostgreSQL, MySQL, and MongoDB partition, epoch, and multi-process tests.
- Crash-safe client reconciliation and opt-in durable PostgreSQL authoritative
  snapshots with bounded sessions and retention pins.
- Optional v1 YAML configuration with strict parsing, host-owned SQLAlchemy
  and MongoDB bindings, atomic local schema registration, and a published
  JSON Schema.
- PostgreSQL snapshot quota serialization, session-bound continuation tokens,
  and an opt-in physical restore and Kafka qualification lab.
- Advisory playbooks for expired history and unavailable snapshots.
- Offline diagnostic replay evaluation for native and embedded investigation
  paths, plus background opt-in for ambiguous cases.
- Optional standalone LangChain investigator with authenticated read-only
  tools, bounded execution, and SDK-side evidence validation.

### Changed

- `admission_timeout=0` now admits a request when a slot is free instead of
  rejecting every request.
- Schema incompatibility responses are permanent transport errors instead of
  entering the client's retry loop.
- Relay supervision isolates factory failures, backs off transient failures,
  and blocks recovery-required or permanent partitions until explicitly resumed.
- Runtime startup cannot race draining, owned-resource cleanup attempts every
  close, optional readiness probes run concurrently, and development Compose
  ports bind only to loopback.
- Database verification now compares single-partition and four-partition
  throughput under the same workload in three repeated runs.
- Retryable gateway failures preserve HTTP 503 and bounded `Retry-After`
  signaling.
- Recovery holds cannot be released through the ordinary queue API.
  Potentially lost acknowledgements block dependent mutations, and local
  snapshot staging has explicit record and byte limits.
- Diagnostic model prompts use an allowlist of structured evidence. The
  dispatcher caps fingerprint memory, and provider deadlines and response
  byte limits bound model work.

### Compatibility

- Single-partition mode remains the default and keeps its existing public API.
- Opening a local SQLite store upgrades it to outbox schema 5. Keep a
  pre-upgrade backup if you need to reopen it with an older SDK.
- Deploy the updated PostgreSQL snapshot gateway together. Active sessions
  using previous numeric continuations can restart after their TTL expires.
- Partitioned mode is opt-in and requires a fresh partition-aware database,
  trusted host-provided tenant context, and tenant-aware application schemas.
- Mutation IDs remain globally unique across partitions.

### Known limitations

- Existing synchronization histories cannot yet migrate in place to tenant
  partitions.
- SQLite preserves partition semantics but still serializes writes.
- Cross-partition transactions, automatic tenant movement, automatic retention,
  and exactly-once Kafka delivery are not supported.
- Authoritative snapshot recovery is PostgreSQL-only and opt-in. MySQL,
  MongoDB, SQLite and custom gateway snapshots fail closed. Synchronization
  metadata is not pruned and can grow without bound.

## [0.2.0] - 2026-10-16

### Added

- Transactional MongoDB adapter for replica sets and sharded clusters.
- Polling SQL change capture for writes made outside the gateway.
- Reproducible PostgreSQL, MySQL, MongoDB, and SQLite throughput benchmarks.
- Database concurrency benchmarks with correctness auditing in GitHub Actions.
- Benchmark results and concise comparison visuals.
- MIT licensing and a DCO-based contribution policy.

### Changed

- Published under the `offline-sync-sdk` distribution name to avoid a production
  PyPI name collision; the `sync_sdk` import package and `sync-sdk` command remain
  unchanged.
- Documented PostgreSQL as the recommended production gateway database.
- Expanded database, packaging, observability, and deployment guidance.

### Verified

- PostgreSQL 16, MySQL 8.4, and MongoDB 8.0 completed the concurrency 1, 2, 4,
  and 8 benchmark matrix with zero failed mutations.
- The full local suite passed with 58 tests and 3 expected environment skips.

[Unreleased]: https://github.com/VivekReddy10-08-2004/sync-sdk/compare/v0.2.0...HEAD
