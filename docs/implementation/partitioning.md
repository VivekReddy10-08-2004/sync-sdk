# partitioning: Partitioned-sync building blocks

**Branch:** `partitioning` · **Base:** `baseline/contracts` · **Roadmap phase:** 4

## Summary

This branch starts distributed sync with the parts that can be built and
tested without touching the write path: a versioned per-partition checkpoint
token, an ownership map with fencing epochs, and a router that keeps each
atomic batch in one partition chosen from authenticated context. They are
pure, I/O-free, and not yet used by the gateway, adapters, or client, so sync
behavior is unchanged.

The design and integration plan are in [`docs/partitioning.md`](../partitioning.md).

## What changed

| File | Change |
| --- | --- |
| `src/sync_sdk/partitioning/checkpoint.py` | `PartitionedCheckpoint`: canonical `p1.` token, `advance()`, `check_layout()`, `ensure_within()`, `from_legacy()`; `InvalidCheckpoint`, `ResnapshotRequired`. |
| `src/sync_sdk/partitioning/ownership.py` | `OwnershipMap`, `Assignment`, `FencingToken`, `StaleOwner`. |
| `src/sync_sdk/partitioning/routing.py` | `PartitionRouter`, `RoutedBatch`, `CrossPartitionBatch`, `stable_partition()`. |
| `docs/partitioning.md` | Model, building blocks, integration plan, open decisions. |
| `tests/test_partitioning.py` | 28 tests. |

## Design decisions

**Build the contracts before the integration.** The roadmap merges this phase
after `queueing-support` (which changes the client and store) and
`kafka-relay` (which adds to the adapters). Wiring partitions into those files
now would guarantee conflicts and rework. The checkpoint, ownership, and
routing rules are the parts the rest depends on, and they can be fully tested
alone.

**Partition layout and ownership are versioned separately.** A checkpoint is
bound to a layout (which partitions exist). Moving a partition to another
owner does not change offsets, so it must not invalidate devices' tokens.
Ownership epochs are per partition, so moving one partition never fences
another.

**Refuse to translate.** A token from another layout raises
`ResnapshotRequired`, following the design rule "never translate offsets
across repartitioning without a tested mapping or explicit resnapshot".

**Tokens are canonical and untrusted.** Exactly one encoding exists per
checkpoint, so tokens can be compared and cached safely. Tokens are not
signed: authorization is the gateway's job, through `ensure_within()`, and a
signature would not replace it.

**Authenticated routing only.** The router's resolver receives the principal.
Tests check that a tenant field in the payload is ignored.

**Reject, never split.** A batch that spans partitions raises
`CrossPartitionBatch`; splitting would silently break its atomicity.

**Deterministic hashing.** `stable_partition()` uses BLAKE2b. A test pins
known outputs so any change that would move data fails loudly.

## Not implemented

All write-path and wire integration, listed in order in the guide's
[integration plan](../partitioning.md#integration-plan): partition clocks and
stored epochs in the adapters, gateway routing and in-transaction fencing, a
token-based pull endpoint, token storage in the client, per-partition relay
checkpoints, and partition benchmarks. No storage schema changed.

## Verification

```sh
uv run pytest -q                                   # 86 passed, 3 skipped
uv run ruff check src tests benchmarks             # passed
MYPYPATH=src uv run mypy src benchmarks/sync_throughput.py   # passed
```

Tests cover canonical round trips, monotonic advance, immutability, 16
malformed or tampered tokens, size and partition limits, layout and
authorization checks, legacy cursor mapping, handoff fencing (including
reassignment to the same owner), isolation between partitions, authenticated
routing, cross-partition rejection, deeply nested JSON, and pinned hash
outputs.

### Scenario testing

A separate, uncommitted scenario run (5,202 cases, all passing after the fix
below) went beyond the unit tests:

- 3,000 random checkpoints (up to 20 partitions, Unicode names, offsets up to
  2^63) round-tripped exactly, and each was then corrupted at random: decoding
  either raised `InvalidCheckpoint` or returned a checkpoint whose canonical
  encoding equals the input.
- 2,000 tokens of random bytes raised nothing but `InvalidCheckpoint`.
- 200 random sequences of 100 handoffs across 5 partitions and 4 workers:
  at every step, at most one token per partition was valid, and it had the
  newest epoch.
- 160,000 keys over 16 partitions: every partition received within 5% of an
  even share.

The run found one problem, now fixed: JSON nested about 20,000 levels deep
fits within the 64 KiB token limit but made the parser raise
`RecursionError`, which would have reached the gateway as a server error
instead of a rejected token. `decode()` now reports it as
`InvalidCheckpoint`. A regression test covers it.

## Merge notes

- Adds only new files, so it merges cleanly today.
- Before integration, rebase onto `master` after `queueing-support` and
  `kafka-relay` merge. Integration then changes `client.py`, `store.py`,
  `gateway.py`, both storage adapters, and the relay checkpoint keys.
- New Alembic revisions must revise the head at that time (`9b3e7d4a2c15`
  once `kafka-relay` merges).
- Add a CHANGELOG `[Unreleased]` entry when merging.
