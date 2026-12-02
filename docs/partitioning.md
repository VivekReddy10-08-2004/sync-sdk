# Partitioned sync

Today every gateway write takes one shared clock lock, which keeps the change
feed in commit order but serializes all writers (see
[benchmarks](benchmarks.md)). Partitioned sync gives each tenant or dataset
partition its own clock and feed, so unrelated partitions stop contending.

> Status: the building blocks below are implemented on the `partitioning`
> branch. They are **not** wired into the gateway, adapters, or client yet,
> and nothing about current sync behavior has changed.

## Model

| Concept | Rule |
| --- | --- |
| Partition | A tenant or dataset whose records and invariants live together. |
| Routing | The host chooses the partition from the caller's **authenticated** identity. A client-supplied tenant field is never trusted. |
| Batches | A pushed batch is atomic, so it must stay within one partition. Cross-partition batches are rejected, not split. |
| Write authority | Each partition has one owner at a time, identified by an epoch that increases on every handoff. |
| Ordering | Commit order is kept per partition. There is no global order and no cross-partition atomicity. |
| Checkpoint | Pull progress is one offset per partition, within one partition layout. |

## Building blocks

All live in `sync_sdk.partitioning` and are pure Python with no I/O.

### Routing

```python
from sync_sdk.partitioning import PartitionRouter

router = PartitionRouter(lambda principal, mutation: f"tenant:{principal.tenant_id}")
routed = router.route(current_user, mutations)   # RoutedBatch(partition, mutations)
```

The resolver receives your authenticated principal and each mutation. If the
batch resolves to more than one partition, `route()` raises
`CrossPartitionBatch`.

To spread keys over a fixed number of partitions, use `stable_partition(key,
count)`. It uses BLAKE2b, so it gives the same answer in every process and
run. Python's `hash()` does not.

### Ownership and fencing

```python
from sync_sdk.partitioning import OwnershipMap

ownership = OwnershipMap().assign("tenant:acme", "worker-a")
token = ownership.token("tenant:acme", "worker-a")   # FencingToken(partition, owner, epoch)

ownership = ownership.assign("tenant:acme", "worker-b")
ownership.check(token)   # raises StaleOwner: worker-a was fenced by the handoff
```

`OwnershipMap` is immutable and versioned. Reassigning a partition, even to
the same owner, increases its epoch. Other partitions are unaffected.

An in-memory check is not enough on its own: a writer that paused before the
handoff could still commit. The adapter integration must store each
partition's epoch in the database and compare it in the same transaction as
the write.

### Checkpoint token

```python
from sync_sdk.partitioning import PartitionedCheckpoint

checkpoint = PartitionedCheckpoint(layout=1).advance("tenant:acme", 120)
token = checkpoint.encode()   # "p1.eyJsYXlvdXQiOjEsIm9mZnNldHMiOnsidGVuYW50OmFjbWUiOjEyMH0sInYiOjF9"
restored = PartitionedCheckpoint.decode(token)
```

| Property | Behavior |
| --- | --- |
| Format | `p1.` plus unpadded base64url JSON: `{"layout", "offsets", "v": 1}`. |
| Canonical | Equal checkpoints encode identically; partitions are sorted and zero offsets omitted. Non-canonical tokens are rejected. |
| Monotonic | `advance()` refuses to move an offset backwards. |
| Bounded | Tokens over 64 KiB, or naming more than `max_partitions` (default 1,024), are rejected. |
| Not trusted | The token is opaque, not signed. The gateway must call `ensure_within(authorized_partitions)` before reading. |
| Layout-bound | Offsets only mean something within one partition layout. `check_layout(current)` raises `ResnapshotRequired` rather than translating offsets. |
| Legacy | `from_legacy(cursor, partition=..., layout=...)` carries a single-feed cursor into a one-partition layout. |

## Integration plan

The roadmap merges this branch after `queueing-support` and `kafka-relay`,
because integration changes the code they change.

1. **Storage.** Add `partition` and a per-partition clock to the SQL and
   MongoDB metadata, keyed sequences per partition, and a stored ownership
   epoch per partition. Keep the existing single clock as the `default`
   partition so 0.2.0 data needs no rewrite.
2. **Gateway.** Route each batch, check the fencing token inside the
   transaction, and lock only that partition's clock.
3. **Pull API.** Add a versioned endpoint that accepts and returns checkpoint
   tokens, merging pages from authorized partitions while keeping order within
   each. Keep the integer cursor endpoint for single-feed users.
4. **Client.** Store the token instead of the integer cursor, still in the
   same SQLite transaction as the records it covers.
5. **Relay.** Give `EventRelay` one checkpoint per partition.
6. **Tests and benchmarks.** Partition isolation, handoff with a stale
   writer, cursor migration, resnapshot, and the concurrency benchmark per
   partition count.

Physical sharding across databases comes only after this, and only if
measurements show one database is the limit.

## Open decisions

- The partition key for real workloads, and whether partitions are named
  tenants or hashed buckets.
- Where the ownership map lives and who may change it.
- Snapshot and bootstrap for new devices and after `ResnapshotRequired`.
- Retention: how long per-partition offsets stay valid.
