# Tenant-partitioned sync

[Return to the docs index](README.md#integrate-a-client-and-gateway) · [Tenant example](../README.md#tenant-partitioned-sync) · [Operations](operations.md)

A partitioned gateway serves one authenticated tenant per request. Each
provisioned tenant has a stable partition ID, layout version, and independent
commit-ordered feed. One push batch runs in one partition. A device keeps its
cursor, partition ID, and layout version together in its local SQLite store.

## Provision a tenant and mount the gateway

1. Register tenant-scoped business tables or collections with the adapter.
   SQL tenant keys are part of the primary key and tenant-scoped foreign keys
   include the tenant column. A MongoDB tenant-scoped document uses a composite
   `_id` containing the tenant and record ID.
2. Initialize partitioned SDK metadata once. Use
   `initialize_sync_metadata(engine, partitioned=True)` for SQLAlchemy or
   `initialize_mongodb_metadata(database, partitioned=True)` for MongoDB.
3. Use `provision_partition(engine, tenant_id)` or
   `provision_mongodb_partition(database, tenant_id)` in an administrative job.
   Provisioning is idempotent and the registry is bounded.
4. Build the partitioned gateway. Mount `create_sync_router` with a host
   dependency that verifies credentials and derives a trusted `SyncContext`.
   Grant access to a scope whose complete feed and snapshot projection the
   authenticated caller may read.
5. Bind the device store to the signed-in tenant. Use one persistent SQLite file
   per client identity and remote dataset.

```python
from fastapi import Depends
from sync_sdk import SyncContext
from sync_sdk.integrations.fastapi import create_sync_router

async def sync_context(principal=Depends(current_principal)) -> SyncContext:
    return SyncContext(tenant_id=principal.tenant_id, client_id=principal.device_id)

app.include_router(create_sync_router(lambda: gateway, get_context=sync_context))
```

`current_principal` is the host's verified identity dependency. The
[tenant gateway example](../examples/tenant_gateway.py) demonstrates the full
flow locally with development credentials.

## Request and checkpoint behavior

| Condition | Gateway behavior |
| --- | --- |
| Missing trusted identity or unknown tenant | Refuses the scope |
| Mutation claims a different client ID | Rejects the batch before writes |
| Client reports a different partition or an unscoped saved cursor | Returns `RecoveryRequired("scope_changed")` |
| Client reports an incompatible layout | Returns `RecoveryRequired("layout_changed")` |
| Client omits the layout for a partitioned gateway | Returns HTTP 426 with `sync.partitioning_required` |

The initial client handshake can use layout zero and cursor zero to learn the
scope. Incremental sync uses the saved partition and layout. A partition or
layout mismatch stops sync and preserves the outbox. See [restores](restores.md)
and [security](../SECURITY.md).

## Concurrency, relay, and limits

- PostgreSQL and MySQL lock the layout and then the tenant's partition clock.
  Distinct partitions can process writes independently.
- SQLite keeps one writer per database file. Partitioning isolates logical
  histories within that file.
- MongoDB uses transactional partition clocks and majority history reads.
- Gateway builds can set `max_concurrency`, `max_tenant_concurrency`, and
  `admission_timeout`. Limits apply to one gateway process. An admission
  timeout returns retryable HTTP 503 with a `Retry-After` hint.
- Trusted infrastructure can use `gateway.partition_feed(partition_id)` for
  a Kafka relay with partition-scoped checkpoints and leases.
- Placement is explicit and static. The runtime serves one partition per
  client store and push transaction. In-place partition migration, multi-feed
  subscriptions, and physical sharding are tracked separately on
  [GitHub](https://github.com/VivekReddy10-08-2004/sync-sdk/issues).
