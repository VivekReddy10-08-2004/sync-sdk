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
