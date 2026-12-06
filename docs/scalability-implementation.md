# Distributed coordination and functional scalability

This page records how the "Distributed Coordination and Functional
Scalability" specification (v2) was implemented, how it was verified, and what
it means for applications built on Sync SDK. The consolidated work is on
`release/distributed-scalability`. It has not been merged to `master`.

## Summary

Sync SDK now has an opt-in **tenant-partitioned mode**. Each tenant gets its
own logical partition, with its own change sequence, clock lock, cursor, and
relay checkpoint. All partitions share one database. Writers for different
tenants no longer wait for each other. Writers for the same tenant still run
one at a time, and that tenant keeps an exact, gap-free commit order.

Single-partition mode, the default, behaves as before. Existing databases,
clients, and relays need no changes.

## Status by phase

| Phase | Status | Notes |
| --- | --- | --- |
| 1. HTTP 503 with `Retry-After` | Already done | Commit `c0e5ee4`. |
| 2. Relay leases with fencing | Already done, gaps closed | Commit `b483f26` added leases. This work added jittered relay retries, stops on permanent errors, and makes lease checks work in either mode. |
| 3. Tenant isolation | Implemented; local tests pass | Host-provided `SyncContext`, tenant-scoped tables and documents, composite foreign keys. |
| 4. Global mutation identity | Implemented; local tests pass | Mutation IDs are unique across all tenants. A replay from another tenant is refused without revealing the stored result. |
| 5. Partitioned storage | Implemented; live server tests pass | SQL: shared/exclusive row locks. MongoDB: transactional partition-clock updates. Change capture routes rows by their tenant column. |
| 6. Partitioned runtime | Implemented; local tests pass | Gateway, FastAPI router, HTTP and direct transports, client, local store, and per-partition Kafka relays. |
| 7. Admission control and diagnostics | Implemented; local tests pass | Bounded gateway concurrency, lock-wait and refusal metrics. |
| 8. Verification | Complete | Local and live PostgreSQL, MySQL, and MongoDB suites pass; see [Verification](#verification). |

## How it works

### Registry

Tenants are provisioned explicitly; the SDK never creates a partition on
first use.

```python
await initialize_sync_metadata(engine, partitioned=True, max_partitions=1024)
ref = await provision_partition(engine, "acme")   # PartitionRef(partition_id, layout_version)
```

- Provisioning is idempotent. A tenant keeps its partition forever, and a
  partition ID is never reused for another tenant.
- The registry is bounded by `max_partitions`, 1024 by default.
  `SQLAlchemyConfig.create_tables` uses the default; to set another bound,
  call `initialize_sync_metadata` directly.
- MongoDB uses `initialize_mongodb_metadata(..., partitioned=True)` and
  `provision_mongodb_partition`.
- A database is created in one mode and never switches. Initializing it in
  the other mode raises `ValueError`. A partitioned database has no
  single-partition clock, so a gateway that is not configured for partitions
  refuses to write to it.

### Trust boundary

The tenant comes only from the host's authentication, never from the request
body or query string.

```python
async def sync_context(user = Depends(current_user)) -> SyncContext:
    return SyncContext(tenant_id=user.tenant_id, client_id=user.device_id)

app.include_router(create_sync_router(get_gateway, get_context=sync_context))
```

The client sends the partition and layout version it saved earlier. The
gateway compares them with the partition registered for the authenticated
tenant:

| Situation | Result |
| --- | --- |
| Tenant not provisioned | 403 `sync.tenant_authorization_failed` |
| Mutation `client_id` differs from `SyncContext.client_id` | 403 |
| Client sends a partition that is not its tenant's | `RecoveryRequired("scope_changed")` (409) |
| Client saved a cursor without a partition | `RecoveryRequired("scope_changed")` |
| Layout version differs | `RecoveryRequired("layout_changed")` |
| Client too old to send a layout version | 426 `sync.partitioning_required` |
| Gateway too busy | 503 with `Retry-After` of 1–3 s (randomized) |

A client never receives another tenant's records, mutation results, or
cursor positions. On `scope_changed` the client stops and keeps its local
data and pending mutations, exactly as it does for a restored database.

### Data model

- Each business table has a tenant column in its primary key:
  `register_table(..., tenant_column="tenant_id")`. Two tenants can use the
  same entity ID.
- A foreign key to a tenant-scoped table must include the tenant column.
  Registration refuses one that does not, so a reference can never cross
  tenants.
- MongoDB documents use `_id: {"tenant_id": ..., "id": ...}` and also store
  the tenant as a top-level field for indexing.

### Write path and coordination

Partitioned mode keeps the guarantee of single-partition mode: a change is
visible only after it is committed, and each feed is gap-free and in commit
order. Only the scope of the lock changes.

| Backend | Partition write | Epoch rotation and provisioning |
| --- | --- | --- |
| PostgreSQL, MySQL | Shared lock on the layout row, then an exclusive lock on the partition row, then business rows. | Exclusive lock on the layout row, so it waits for writes in flight. |
| SQLite | One writer per database file (`BEGIN IMMEDIATE`). Correct, but no parallelism. | Same. |
| MongoDB | A majority transaction increments the partition document. Concurrent writes to one partition conflict and are retried. | One transaction updates the layout document and every partition document. |

There are no cross-partition transactions. A push batch belongs to one
tenant, so it never needs one.

### Reading, relays, and capture

- Pulls are scoped to the tenant's partition. The gateway reads the feed head
  before and after each page and returns a retryable error if an epoch
  rotation happened in between.
- Relays: run one `EventRelay` per partition, with
  `gateway.partition_feed(partition_id)` as the source. Checkpoints and
  leases are per partition. Event IDs include the partition. The Kafka key
  becomes `partition_id:entity:entity_id`, so different tenants' records
  never share a key.
- Change capture groups rows by tenant column and captures each partition in
  its own transaction. Rows whose tenant is not provisioned are counted as
  `unrouted_rows` and not published. Provisioning the tenant takes them as its
  baseline.

### Admission control and metrics

`config.build(..., max_concurrency=N, admission_timeout=1.0)` limits how many
requests one gateway process handles at a time, including tenant resolution.
A request that cannot start
within the timeout gets a retryable 503 instead of waiting in a queue. New
metrics:

- `sync.gateway.admission.rejected`;
- `sync.storage.lock_wait.duration`: time spent waiting for the partition
  lock;
- `sync.gateway.scope_refused` and `sync.gateway.recovery_required`.

## What this means for applications

### If you change nothing

Nothing changes. Single-partition mode is the default. Every existing schema,
API call, client, and relay keeps working. New clients send `layout=0` to old
and single-partition gateways, which ignore it.

The SDK's own clock tables are unchanged. Alembic revision `5e9c3b7a1d24` adds
a nullable `tenant_id` column to the processed-mutations table and creates
empty partition tables. Single-partition mode leaves both unused.

### Adopting partitioned mode

This is a new deployment, not an in-place upgrade. The steps:

1. **Schema.** Add a tenant column to the primary key of every synced table.
   Extend every foreign key between synced tables with that column.
2. **Fresh sync database.** Create it with `partitioned=True`. There is no
   migration from a single-partition sync history. Existing clients must
   resync from an empty local store.
3. **Provisioning.** Call `provision_partition` when a tenant is created, for
   example in your sign-up flow. Requests from tenants that are not
   provisioned get 403.
4. **Authentication.** Implement `get_context` from your authentication
   layer. This is the security boundary: a bug here lets a user read another
   tenant's data.
5. **Clients.** Ship a client version that supports partitions; older
   clients get 426. Handle `scope_changed` the same way as `epoch_changed`:
   when a user switches tenant on the same device, give each tenant its own
   local database.
6. **Relays.** Run one relay per partition. Consumers that deduplicate by
   `event_id` keep working. Consumers that key on `entity:entity_id` must
   switch to the new partition key.
7. **Operations.** Epoch rotation after a restore now covers all partitions.
   Watch `lock_wait.duration` per tenant to find hot tenants.

### Expected effect

- **Measured result:** four partitions improved median throughput by 31.3% to
  43.1% across PostgreSQL, MySQL, and MongoDB in the release workload. This is
  evidence of concurrency, not a capacity promise.
- **SQLite** gains nothing. It has one writer per file. Use PostgreSQL,
  MySQL, or MongoDB to get parallel writes.
- **One hot tenant** does not slow others down, but its own writes are still
  serialized.
- **Mutation identity** is one shared unique index across all tenants. It
  stays correct under contention: a duplicate ID racing in from another
  partition becomes a retry, then a refusal.

## Verification

The full local suite passed with 265 tests and 11 environment-specific skips.
[GitHub Actions run 47440481839](https://github.com/VivekReddy10-08-2004/sync-sdk/actions/runs/47440481839)
then verified clean PostgreSQL 16, MySQL 8.4, and MongoDB 8.0 services:

- SQL: 42 passed and 3 expected skips.
- MongoDB: 7 passed and no skips.
- All 18 benchmark runs passed their row and feed audits with zero failed
  mutations and zero transaction retries.

The repeated equivalent workload produced these median results:

| Backend | Single partition | Four partitions | Change |
| --- | ---: | ---: | ---: |
| PostgreSQL 16 | 272.72 mutations/s | 390.24 mutations/s | +43.1% |
| MySQL 8.4 | 251.70 mutations/s | 357.90 mutations/s | +42.2% |
| MongoDB 8.0 | 353.67 mutations/s | 464.51 mutations/s | +31.3% |

See the [release-readiness report](releases/distributed-scalability.md) for
the exact workload, latency medians, compatibility guarantees, limitations,
and deferred issue links.

## Not implemented

- Moving a tenant to another partition, or splitting or merging partitions.
  The layout version is checked, but nothing changes it yet.
- Deprovisioning or deleting a tenant.
- Per-tenant fairness: admission control is one limit per gateway process.
- MongoDB serializes writes to one partition within a process with an
  in-process lock (marked `shortcut:` in the code). Across processes,
  transaction conflicts and retries serialize them.
- A diagnostics playbook for `scope_changed` and `layout_changed`.
- `sync_sdk.partitioning` (hash routing, owner epochs) is still unused. The
  new mode uses an explicit registry instead.

## Suggested follow-up issues

1. Run the PostgreSQL, MySQL, and MongoDB live tests in CI. Add the live
   suites to the database service jobs.
2. Publish partitioned benchmark results for PostgreSQL and MongoDB at 1, 4,
   and 16 tenants, with and without a hot tenant.
3. Tenant migration between partitions, using the layout version.
4. Tenant deprovisioning, with retention of its change log.
5. Per-tenant admission limits.
6. Diagnostics playbooks for the new recovery reasons.
7. Decide whether to remove or reuse `sync_sdk.partitioning`.
