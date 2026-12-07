# Hybrid recovery after database restoration

> Status: client recovery and bounded PostgreSQL authoritative snapshots are
> implemented. Other authoritative adapters remain unsupported and fail closed.

## Release support policy

| Gateway adapter | Automatic authoritative snapshot recovery |
| --- | --- |
| PostgreSQL | Supported when explicitly configured with a stable `snapshot_projection` and the documented writer restrictions. |
| MySQL | Unsupported; snapshot operations raise `SnapshotUnsupported`. Ordinary synchronization remains supported. |
| MongoDB | Unsupported; snapshot operations raise `SnapshotUnsupported`. Ordinary synchronization remains supported. |
| SQLite/custom gateway stores | Unsupported unless the store implements and verifies the snapshot contract. |

This release intentionally chooses PostgreSQL-only recovery. It does not enable
history pruning; all synchronization metadata continues to grow until a
separately verified retention implementation is available.

Hybrid recovery automatically repairs state only when the SDK can prove what
happened. It pauses and asks the application or operator whenever replay could
duplicate a write, discard data, or choose between conflicting versions.

## Recovery contract

| Situation | Planned behavior | Automatic? |
| --- | --- | --- |
| No pending local mutations | Download a consistent server snapshot, atomically replace the local replica, adopt the snapshot epoch and cursor, then resume sync. | Yes |
| Pending mutation was never transmitted (`dispatch_count == 0`) | Preserve it, validate it against the recovered schema and snapshot, rebuild its dependencies, and resume it when eligible. Invalid or conflicting mutations remain visible for resolution. | Yes, when validation succeeds |
| Mutation was transmitted but has no authoritative result (`dispatch_count > 0`) | Query authoritative mutation status when available. Keep an unresolved mutation paused; do not replay it merely because it is absent from the restored database. | No, unless the server proves the outcome |
| Local and snapshot record versions conflict | Apply an explicitly configured deterministic conflict policy. If the policy rejects the mutation or cannot decide, keep it for application resolution. | Policy-dependent |
| A locally acknowledged write is missing from the restored database | Preserve the result, report potential data loss, and block work that depends on the suspect acknowledgement. | No |
| Snapshot download is interrupted | Retain the old replica and recovery marker. Resume a matching snapshot session if the server supports it; otherwise discard only the incomplete staging data and restart. | Yes |

The default is fail closed. “Not found after restoration” is not proof that a
previously transmitted mutation never committed: the restore itself may have
removed its result and its write.

## PostgreSQL snapshot support

PostgreSQL gateways can opt in with a stable `snapshot_projection` when built
from `SQLAlchemyConfig`. Snapshot capture takes the scope's feed-head lock and
materializes registered table rows, versions, an immutable session, and its
retention pin in one repeatable-read transaction. Sessions survive gateway
restart, are shared idempotently within their scope, and expire after a bounded
TTL. Closing a session is advisory because another recovering client may be
using the same immutable artifact; expired sessions, rows, and pins are removed
lazily by later snapshot operations.

The session quota serializes captures across PostgreSQL partitions. Continuation
tokens belong to their issuing sessions. Keep gateway binaries on one version
and allow older sessions to expire before retrying a recovery started with a
numeric token.

SQLite staging accepts up to 100,000 records and 64 MiB of serialized records.
Recovery holds survive restart and reject ordinary queue release. Once
promotion succeeds, `SyncClient.reconcile_uncertain()` can settle transmitted
mutations using matching authoritative history and locally verified effects.

This support assumes registered application rows are changed through the
gateway, or that outside writers are quiesced during capture. A row without
authoritative SDK version metadata makes capture fail closed. Snapshot count,
size, and concurrent-session limits are deliberately bounded. MySQL, MongoDB,
custom SQL bindings, and SQLite gateway snapshot materialization remain
unsupported; ordinary synchronization continues to work on those adapters.

Retention pins are durable coordination metadata only. Change-feed and
processed-mutation pruning remain disabled: no history is deleted based on a
snapshot or pin until retention-floor coordination is separately implemented
and verified.

## What milestone 2 covers

1. **Consistent snapshot protocol.** The gateway returns a stable snapshot ID,
   epoch, fixed high-water cursor, bounded pages, and an integrity check. Every
   page belongs to the same database history.
2. **Crash-safe local reconciliation.** Snapshot pages are written to staging
   tables. The current local replica remains readable until the complete
   snapshot and its integrity check are atomically promoted.
3. **Pending outbox classification.** Recovery separates never-transmitted,
   transmitted-with-unknown-outcome, acknowledged, and already resolved
   mutations. It never infers an outcome from absence in the restored snapshot.
4. **Safe pending-mutation recovery.** Never-transmitted mutations are
   preserved, revalidated, and have inferred dependencies rebuilt against the
   new snapshot. Existing mutation IDs and explicit dependencies are retained.
5. **Explicit ambiguity handling.** Uncertain transmissions, missing
   acknowledgements, rejected mutations, and undecidable version conflicts are
   exposed as recovery decisions. Independent safe mutations may continue only
   after promotion and only when they do not depend on an unresolved decision.
6. **Controlled resumption.** The persisted `RecoveryRequired` marker is cleared
   only by a successful recovery transaction that installs the snapshot and
   durably classifies unsafe mutations as unresolved. The client then adopts
   the snapshot epoch and cursor; unresolved mutations remain ineligible.
7. **Basic load protection.** Snapshot pages are bounded, retries use backoff,
   and the gateway may reject or throttle concurrent recovery sessions.

### Safety invariants

- The old replica is never partially overwritten by an incomplete snapshot.
- A mutation with an uncertain outcome is never automatically replayed.
- A retained local mutation or result is never silently deleted.
- Dependency eligibility still takes precedence over priority after recovery.
- Recovery cannot clear divergence against a different epoch or snapshot ID.
- Restarting the application repeats or resumes the same durable recovery step.
- Normal sync remains stopped until snapshot promotion and reconciliation commit.

## Deliberately not covered

These require separate work and must not be implied by “automatic recovery”:

| Exclusion | Why | Required response |
| --- | --- | --- |
| Reconstructing acknowledged writes lost by the restored server | The client result is evidence of acknowledgement, not enough information to prove that replay is safe or complete. | Disaster-recovery workflow using authoritative mutation history, backups, or an operator-approved replay. |
| Restore without epoch rotation after new writes overtake the client cursor | The restored history can reuse both the old epoch and sequence range, so the protocol has no observable difference to detect. | Enforce epoch rotation in the restore runbook; later consider an external generation authority. |
| Automatically resolving application-specific business conflicts | Entity schemas describe relational ordering, not business intent. | Application policy or manual decision. |
| Inventing missing child updates or cascade deletes | Automatic destructive writes could lose application data. | Gateway constraints and explicit application mutations. |
| Cross-client or cross-region reconciliation | One client's SQLite state cannot establish global write outcomes. | Separate server-side recovery coordination. |
| Unlimited recovery throughput | Large fleets can overload a freshly restored gateway. | Operational limits first; shared snapshot caching and fleet orchestration only when scale requires them. |

## Delivery plan

The work should remain separate from the divergence-detection branch.

| Phase | Scope | Exit condition |
| --- | --- | --- |
| 1 | Epoch-based divergence detection | Implemented on `restore-epochs`; unsafe sync stops durably. |
| 2 | Reliability fixes and recovery contract | Detection verified; this document defines safe and ambiguous cases. |
| 3 | Consistent snapshot and atomic local promotion | An interrupted download cannot change the active replica; a completed snapshot installs one epoch and cursor atomically. |
| 4 | Pending mutation reconciliation | Never-transmitted work resumes safely; uncertain and missing-acknowledgement cases remain paused with actionable details. |
| 5 | Configurable recovery policies and operations | Explicit conflict policies, recovery status, throttling, metrics, and operator decisions are supported. |
| 6 | Lost acknowledged-write recovery | A separate disaster-recovery design proves outcomes and supports audited replay or restoration. |

## GitHub issue backlog

Create these as separate issues when milestone 2 starts. The ordering is also
their dependency order.

### 1. Add a consistent, resumable snapshot protocol

**Priority:** High

- Return a snapshot ID, epoch, fixed high-water cursor, bounded page token, and
  integrity metadata.
- Reject mixed, expired, or epoch-mismatched snapshot pages.
- Resume the same snapshot when possible; otherwise restart without changing
  the active local replica.
- Add SQL and MongoDB consistency tests, interruption tests, and page tampering
  tests.

### 2. Stage and atomically promote recovered replicas

**Priority:** High · **Depends on:** issue 1

- Persist recovery progress and snapshot identity in SQLite.
- Write pages to staging state and promote records, epoch, and cursor in one
  transaction only after completeness and integrity checks pass.
- Preserve the outbox, results, schema registry, and old replica on failure.
- Test process termination before, during, and after promotion.

### 3. Reconcile pending and uncertain mutations

**Priority:** Critical · **Depends on:** issue 2

- Classify outbox entries by dispatch and result state.
- Revalidate never-transmitted mutations and rebuild inferred dependencies.
- Add an authoritative mutation-status lookup for transmitted mutations; never
  replay when the outcome remains unknown.
- Persist each recovery decision and allow unrelated safe work to progress.
- Test dependencies, deletes, conflicts, retries, restart, and idempotency.

### 4. Add recovery policy and operator APIs

**Priority:** High · **Depends on:** issue 3

- Reuse registered entity conflict policies for deterministic version decisions.
- Expose typed actions for retry, replace, cancel, or leave unresolved, with
  validation that prevents unsafe replay.
- Report snapshot progress, unresolved mutation IDs and reasons, retained
  acknowledgements, and recovery completion without exposing payloads.
- Add audit events and tests for every state transition.

### 5. Protect the gateway from recovery storms

**Priority:** Medium now; High before broad automatic-recovery rollout

- Bound page size and concurrent recovery sessions per application or tenant.
- Return retry guidance and use client backoff with jitter.
- Measure active recoveries, bytes served, restarts, throttling, and completion
  time.
- Consider shared snapshot materialization only if measurements justify it.

### 6. Recover acknowledged writes lost during restoration

**Priority:** Separate disaster-recovery initiative

- Define an authoritative mutation ledger or backup evidence that survives the
  restored database.
- Detect acknowledgements absent from the recovered server and distinguish
  lost writes from retained writes.
- Require an audited policy or operator approval before replay.
- Prove referential ordering, idempotency, and partial-replay recovery.

### 7. Detect restores even when epoch rotation is missed

**Priority:** High operational risk; separate architecture decision

- Evaluate a generation identifier stored outside the restored database or an
  infrastructure-enforced rotation hook.
- Fail startup if the gateway cannot verify the generation after a restore.
- Preserve the current high-water check as a fallback, not as proof of safety.
