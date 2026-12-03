# reliability-verification: Crash and failover checks

**Branch:** `reliability-verification` · **Base:** `reliability-availability` · **Roadmap phase:** Reliability hardening, phase 3

## Summary

Reliability tests now terminate real child processes around local SQLite
transactions instead of relying only on raised mock exceptions. They verify
that an interrupted enqueue leaves no partial mutation or dependency rows, a
committed enqueue survives immediate process death, dispatch evidence remains
durable, acknowledgement batches roll back together, and pulled records and
their cursor remain atomic.

The relay suite also covers the broker/checkpoint ambiguity: if publication
succeeds and checkpoint storage fails, retry publishes the event again with
the same deterministic event ID. This documents and verifies at-least-once
delivery rather than claiming unconditional exactly-once behavior.

The database-adapter workflow now starts a three-member MongoDB replica set.
Its integration suite steps down the primary after a majority-committed change
and verifies that the authoritative majority-read feed returns the same
history after election.

## Coverage already present in the stack

- Gateway business data, change log, version, fingerprint, and result rollback
  together on a pre-commit failure.
- A response lost after gateway commit replays the same mutation ID and returns
  the stored authoritative result.
- Epoch validation occurs under the gateway write lock; rotated restores reject
  stale pushes before application.
- SQL and MongoDB relay checkpoints refuse regression; partial Kafka
  acknowledgements advance only through broker-confirmed events.
- CI runs the adapter contracts on PostgreSQL, MySQL, and MongoDB. SQLite runs
  in the normal Python-version matrix.

## Verification environments

The local suite exercises SQLite and skips tests needing live PostgreSQL,
MySQL, or MongoDB. The GitHub database-adapter workflow owns those live
services and publishes JUnit and benchmark artifacts. Unsupported or absent
services remain visible as skips rather than being reported as passes.

## Not implemented

- Test hooks are not added to production APIs; process tests use SQLite
  triggers and child termination at the actual transaction boundaries.
- Broker-side fencing and relay ownership remain the separate coordination
  milestone. Stable event IDs make ambiguous duplicate delivery identifiable.
- Full snapshot and uncertain-mutation recovery remain the hybrid-recovery
  milestone.

## Merge notes

Merge after `reliability-availability`.
