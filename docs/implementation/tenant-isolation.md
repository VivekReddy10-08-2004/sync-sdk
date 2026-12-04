# tenant-isolation: tenant-partitioned sync

**Branch:** `tenant-isolation` · **Base:** `relay-coordination` (`b483f26`) ·
**Roadmap phase:** scalability, phase 3

## Summary

Adds the trusted tenant context, tenant-aware mutation identity, partition
protocol types, and gateway authorization used by the later storage and
runtime branches. The complete design is described in
[scalability-implementation.md](../scalability-implementation.md).

## What changed

- `models.py`, `ports.py`: `SyncContext`, `PartitionRef`, partition-aware
  `ChangeBatch` and `FeedHead`, `TenantAuthorizationError`,
  `PartitioningRequired`, recovery reasons `scope_changed` and
  `layout_changed`, and the protocols `PartitionedStore` and
  `PartitionTracking`.
- `gateway.py`: scope resolution, tenant identity checks, and a pull that
  detects a mid-page epoch rotation. Also `partition_feed()`, admission
  control, and refusal metrics.
- `integrations/fastapi.py`: resolves `SyncContext` only through the host's
  authentication dependency and maps scope failures without leaking tenants.

## Design decisions

- Tenant authorization comes from host-provided context, never request data.
- Mutation IDs remain global and their fingerprints include the tenant.

## Not implemented

See [scalability-implementation.md](../scalability-implementation.md#not-implemented).

## Verification

- Verified as part of the final stack; see
  [scalability-verification.md](scalability-verification.md).

## Merge notes

- Stack `partitioned-storage` on this branch.
