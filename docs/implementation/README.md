# Implementation notes

Each roadmap branch carries its own note in this folder. A note says what the
branch implements, what it deliberately leaves out, how it was verified, and
what must happen before it can merge. Notes use one file per branch so that
branches never edit the same note.

## Branches

| Branch | Roadmap phase | Note | Starts from | Merge after |
| --- | --- | --- | --- | --- |
| `baseline/contracts` | 1. Baseline | [baseline-contracts.md](baseline-contracts.md) | `master` | — |
| `queueing-support` | 2. Queue and native scheduler | [queueing-support.md](queueing-support.md) | `baseline/contracts` | `baseline/contracts` |
| `diagnostics-mvp` | 3. Advisory diagnostics | [diagnostics-mvp.md](diagnostics-mvp.md) | `queueing-support` | `queueing-support` |
| `kafka-relay` | 5. Optional event streaming | [kafka-relay.md](kafka-relay.md) | `diagnostics-mvp` | `diagnostics-mvp` |
| `partitioning` | 4. Distributed sync | [partitioning.md](partitioning.md) | `kafka-relay` | `kafka-relay` |
| `restore-epochs` | Restore safety, milestone 1 | [restore-epochs.md](restore-epochs.md) | `partitioning` | `partitioning` |
| `reliability-correctness` | Reliability hardening, phase 1 | [reliability-correctness.md](reliability-correctness.md) | `restore-epochs` | `restore-epochs` |
| `reliability-availability` | Reliability hardening, phase 2 | [reliability-availability.md](reliability-availability.md) | `reliability-correctness` | `reliability-correctness` |
| `reliability-verification` | Reliability hardening, phase 3 | [reliability-verification.md](reliability-verification.md) | `reliability-availability` | `reliability-availability` |
| `reliability-resources` | Reliability hardening, phase 4 | [reliability-resources.md](reliability-resources.md) | `reliability-verification` | `reliability-verification` |
| `http-retry-signaling` | Scalability, phase 1 | — | `reliability-resources` | `reliability-resources` |
| `relay-coordination` | Scalability, phase 2 | [relay-coordination.md](relay-coordination.md) | `http-retry-signaling` | `http-retry-signaling` |
| `tenant-isolation` | Scalability, phase 3 | [tenant-isolation.md](tenant-isolation.md) | `relay-coordination` | `relay-coordination` |
| `partitioned-storage` | Scalability, phase 4 | [partitioned-storage.md](partitioned-storage.md) | `tenant-isolation` | `tenant-isolation` |
| `partitioned-runtime` | Scalability, phases 5–6 | [partitioned-runtime.md](partitioned-runtime.md) | `partitioned-storage` | `partitioned-storage` |
| `scalability-verification` | Scalability, phase 7 and verification | [scalability-verification.md](scalability-verification.md) | `partitioned-runtime` | `partitioned-runtime` |

A link resolves only on the branch that owns the note, or after that branch
merges.

## Suggested merge order

1. `baseline/contracts`
2. `queueing-support`
3. `diagnostics-mvp`
4. `kafka-relay`
5. `partitioning`
6. `restore-epochs`
7. `reliability-correctness`
8. `reliability-availability`
9. `reliability-verification`
10. `reliability-resources`
11. `http-retry-signaling`
12. `relay-coordination`
13. `tenant-isolation`
14. `partitioned-storage`
15. `partitioned-runtime`
16. `scalability-verification`

Files that more than one branch changes, and how to resolve them, are listed in
each branch's note under **Merge notes**.

## Note template

```markdown
# <branch>: <title>

**Branch:** `<branch>` · **Base:** `<base>` · **Roadmap phase:** <n>

## Summary
## What changed
## Design decisions
## Not implemented
## Verification
## Merge notes
```
