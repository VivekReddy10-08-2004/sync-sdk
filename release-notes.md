# Offline Sync SDK 0.4.0

Sync SDK 0.4.0 adds opt-in device outbox compaction, reduces the amount of
payload data read during dispatch selection, and bounds detailed queue
diagnostics. It requires Python 3.12 or newer.

```sh
pip install --upgrade 'offline-sync-sdk==0.4.0'
```

## Upgrade existing devices

Opening a schema 5 outbox with 0.4.0 migrates it to schema 6, even when
compaction is disabled. Stop the worker and producers and make a consistent
SQLite backup before upgrading. SDK 0.3.0 refuses schema 6. A rollback must
account for writes accepted since the backup and any effects already committed
at the gateway. [Upgrade and rollback guide](https://github.com/VivekReddy10-08-2004/sync-sdk/blob/v0.4.0/docs/release-engineering.md#schema-6-outbox-upgrade)

## Changes

- Explicit acknowledged-payload compaction retains mutation identities,
  outcomes, and dependencies needed for replay and recovery. SQLite can
  reuse space internally, and physical size depends on page layout.
- Metadata-first dispatch loads the selected bodies within the atomic claim.
  Recovery validates dependency ordering before promoting a snapshot.
- Queue diagnostics bound traversal and report bytes and indicate truncation.
- The README adds a runnable first-sync example, a Grafana screenshot, and
  benchmark tables with local and hosted workloads labeled.

## Verification

The fresh local dispatch benchmark acknowledged all 2,232 mutations across
idle, concurrent, sustained with compaction, and interrupted workloads. Idle
commit-to-dispatch measured 3.88 ms p50, 5.58 ms p95, and 8.46 ms p99 with a
scripted link. A separate hosted PostgreSQL run committed 180,800 writes and
passed five audits during a 30-minute recovery test.
[Benchmark screenshot and table](https://github.com/VivekReddy10-08-2004/sync-sdk/blob/v0.4.0/README.md#grafana-dispatch-benchmark)
· [Qualification evidence](https://github.com/VivekReddy10-08-2004/sync-sdk/blob/v0.4.0/docs/qualification-evidence.md#integrated-candidate-f41e079)

This release distributes the Python package. Delivery of the reference
container images remains gated by the container vulnerability scan.
