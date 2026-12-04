# Distributed coordination and functional scalability

This page records how the "Distributed Coordination and Functional
Scalability" specification (v2) was implemented, how it was verified, and what
it means for applications built on Sync SDK. The work is in the
`tenant-isolation` working tree. It is not committed or merged.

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
| 5. Partitioned storage | Implemented; server backends unverified | SQL: shared/exclusive row locks. MongoDB: transactional partition-clock updates. Change capture routes rows by their tenant column. |
| 6. Partitioned runtime | Implemented; local tests pass | Gateway, FastAPI router, HTTP and direct transports, client, local store, and per-partition Kafka relays. |
| 7. Admission control and diagnostics | Implemented; local tests pass | Bounded gateway concurrency, lock-wait and refusal metrics. |
| 8. Verification | Partial | SQLite tests pass, including six independent writer processes. PostgreSQL, MySQL, and MongoDB tests are written but have **not been run** (see [Verification](#verification)). |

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
| Gateway too busy | 503 with `Retry-After: 1` |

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

- **Design expectation:** throughput can grow with independent tenant writes
  until database connections, I/O, or CPU become the limit. This has not yet
  been measured on a server database.
- **SQLite** gains nothing. It has one writer per file. Use PostgreSQL,
  MySQL, or MongoDB to get parallel writes.
- **One hot tenant** does not slow others down, but its own writes are still
  serialized.
- **Mutation identity** is one shared unique index across all tenants. It
  stays correct under contention: a duplicate ID racing in from another
  partition becomes a retry, then a refusal.

## Verification

`uv run pytest -q` gives 265 passed and 11 skipped. Changed files pass Ruff,
and `uv run mypy src` is clean. Repository-wide Ruff still reports eight
pre-existing issues in unchanged application and migration files.

| Test | SQLite | PostgreSQL / MySQL | MongoDB |
| --- | --- | --- | --- |
| `test_partitioned_sync.py`: isolation, trust boundary, global identity, duplicate-ID race, per-partition order, foreign keys, registry, mode exclusion, rotation, capture routing, admission, HTTP, direct transport, atomic scope adoption, per-partition relays | Pass (16) | Written, not run | — |
| Partition A held open while partition B commits; rotation waits for writes in flight | Skipped (one writer) | Written, not run | — |
| `test_multiprocess_gateways.py`: six independent gateway processes, four tenants, one contested mutation ID | Pass | Written, not run | Written, not run |
| `test_mongodb_adapter.py::test_mongodb_tenant_partitions` | — | — | Written, not run |

The live tests run when `SYNC_TEST_POSTGRES_URL`, `SYNC_TEST_MYSQL_URL`, or
`SYNC_TEST_MONGODB_URL` is set. MongoDB needs a replica set. **Until they
run, the parallel-write claims for server databases and the whole MongoDB
partitioned path are unverified.**

### Benchmark

`benchmarks/sync_throughput.py` has two new options:

- `--partitions N` spreads the workload over N tenants;
- `--hot-share F` sends a fraction F of batches to one tenant.

The correctness audit checks every partition's feed. A SQLite smoke run of
400 mutations passed in both modes at about 85–89 mutations per second, as
expected for one writer. No server-database numbers have been measured yet,
so this page makes no throughput claim.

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
