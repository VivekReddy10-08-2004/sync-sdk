# Relay coordination implementation

**Branch:** `relay-coordination`

## Implemented

- SQL and MongoDB checkpoint stores persist one renewable lease per relay and
  logical partition.
- Lease acquisition, renewal, release, validation, and checkpoint advancement
  use database-authoritative time and durable monotonically increasing fencing
  tokens.
- SQL operations validate the database epoch while holding the existing clock
  transaction lock. MongoDB operations modify the clock and lease documents in
  one snapshot transaction, so ownership changes and epoch rotation conflict.
- `EventRelay` automatically uses leases when its checkpoint store implements
  the coordinated contract. Another instance reports standby without reading or
  publishing the feed.
- A heartbeat renews ownership independently while broker acknowledgments are
  pending. Losing ownership cancels ordinary publication and stale checkpoint
  writes raise `RelayOwnershipLost`.
- Existing custom and in-memory checkpoint stores keep their legacy behavior.

## Delivery contract

Checkpoint fencing cannot retract Kafka messages already accepted from an old
owner. Relay delivery therefore remains at least once. Stable event IDs and
consumer deduplication are still required.

## Verification

- Concurrent acquisition selects one SQL owner.
- Lease expiry permits takeover and increments the fencing token.
- A stale owner cannot advance a checkpoint.
- Epoch rotation invalidates old authority.
- A second `EventRelay` stays in standby.
- Slow broker acknowledgment does not let a healthy lease expire.
- SQLite migration upgrade and downgrade cover the lease table.
- Equivalent MongoDB takeover and epoch tests run in the live replica-set CI job.
