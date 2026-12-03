# Reliability hardening result

## Implemented

| Area | Result |
| --- | --- |
| Mutation identity | Versioned canonical SHA-256 fingerprints are committed with processed results. Identical retries return the saved result; changed content or client identity raises `MutationIdentityConflict`. Legacy rows use an explicit same-client-only policy because their original request body cannot be reconstructed. |
| Committed MongoDB history | Feed, high-water, epoch, health metadata, and relay checkpoints use majority read concern; metadata writes retain majority write concern. Live CI uses a three-member replica set and performs a primary stepdown. |
| Network classification | Interruptions, timeouts, 408, 429, 5xx, protocol-invalid successes, SQL deadlocks/serialization failures, and transient MongoDB transactions use the existing retry path. Authentication and incompatible permanent responses surface without indefinite retry. |
| Retry timing | Server hints are validated and capped, generated retry duration survives restart, in-process elapsed time uses a monotonic clock, and backward wall-clock movement cannot extend generated delays indefinitely. Application `not_before` deadlines are not shortened. |
| Request protection | Direct and HTTP gateways reject more than 1,000 mutations before a write transaction. FastAPI additionally enforces a configurable streamed request-body limit. |
| Local responsiveness | `sync_once()` uses one serialized SQLite worker connection; `enqueue_async()` offers the same for application writes. The queue is bounded, cancellation cannot cancel an executing transaction, and shutdown drains the worker. |
| Crash verification | Child-process termination tests cover partial enqueue rollback, committed enqueue survival, durable dispatch evidence, atomic acknowledgements, and atomic page/cursor application. Lost gateway responses and relay checkpoint ambiguity retain stable replay identities. |
| Retention visibility | Local, SQL, and MongoDB stores expose payload-free growth counters. The replay and retention contract is documented; automatic pruning remains disabled. |

## Verification

The final stacked branch passes locally with **234 tests passed and 7 skipped**,
plus clean Ruff and mypy checks. The skips are explicit adapter/environment
cases, including live PostgreSQL, MySQL, and MongoDB scenarios; the database
adapter workflow supplies those services and records JUnit and benchmark
artifacts. Docker is not installed in the local workspace, so MongoDB primary
stepdown is verified by CI rather than claimed as a local result.

The SQLite responsiveness regression test compares the same forced 100 ms
queue scan on both paths: the direct blocking control permits at most two
5 ms event-loop ticks, while the worker path permits at least ten. A separate
stress test interleaves 100 asynchronous enqueues with scheduling and verifies
all 100 authoritative acknowledgements.

## Branch stack

1. `restore-epochs`
2. `reliability-correctness`
3. `reliability-availability`
4. `reliability-verification`
5. `reliability-resources`

These branches are pushed independently and must merge in that order. No
reliability branch is merged into `master` by this work.

## Deliberately deferred

- Consistent snapshot generation, crash-safe staging, uncertain-mutation
  reconciliation, and controlled recovery-marker clearing.
- Safe pruning, minimum replay-position enforcement, and history-expired
  recovery responses.
- Kafka relay ownership leases, fencing, and broker-side coordination.
- Runtime partition ownership and partition-aware routing.
- Disaster recovery for previously acknowledged writes lost from an
  authoritative restore.

See [retention.md](retention.md) and [hybrid-recovery.md](hybrid-recovery.md)
for the contracts that constrain those future milestones.
