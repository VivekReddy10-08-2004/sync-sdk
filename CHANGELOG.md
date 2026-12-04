# Changelog

Notable changes to Sync SDK are recorded here. The project follows semantic
versioning while allowing breaking API changes before version 1.0.

## [Unreleased]

### Added

- Opt-in tenant partitions with authenticated tenant routing, independent
  partition clocks, partition-aware cursors, and per-partition relay progress.
- Durable relay leases and transactional checkpoint fencing.
- Bounded gateway admission and partition contention diagnostics.
- Live PostgreSQL, MySQL, and MongoDB partition, epoch, and multi-process tests.

### Changed

- Database verification now compares single-partition and four-partition
  throughput under the same workload in three repeated runs.
- Retryable gateway failures preserve HTTP 503 and bounded `Retry-After`
  signaling.

### Compatibility

- Single-partition mode remains the default and keeps its existing public API.
- Partitioned mode is opt-in and requires a fresh partition-aware database,
  trusted host-provided tenant context, and tenant-aware application schemas.
- Mutation IDs remain globally unique across partitions.

### Known limitations

- Existing synchronization histories cannot yet migrate in place to tenant
  partitions.
- SQLite preserves partition semantics but still serializes writes.
- Cross-partition transactions, automatic tenant movement, hybrid snapshot
  recovery, retention, and exactly-once Kafka delivery are not supported.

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
