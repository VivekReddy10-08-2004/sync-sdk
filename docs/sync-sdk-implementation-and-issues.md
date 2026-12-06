# Sync-SDK — Implementation and contribution plan

**Status:** Audited proposed backlog. **Baseline:** `postgresql-snapshot-recovery` at `66df4cd`. The codebase was inspected at this commit; green live database CI is maintainer-reported and must still be verified on the eventual release candidate. No issues are created by this document.

## 1. Objective

Complete the recovery guarantees selected for the release, optionally add safe bounded retention, rebase and validate declarative YAML, and validate the release. Delegate bounded, independently testable enhancements to contributors. Keep the SDK embeddable, Python-first and free of mandatory broker or model dependencies.

## 2. Verified codebase status and required decisions

| Area | Current status at the baseline | Planning consequence |
|---|---|---|
| Cursor expiry | `FeedHead.minimum_cursor`, `history_expired`, gateway validation and protocol tests already exist. Adapters still report the default floor and no adapter prunes history. | Reuse the existing protocol. Add durable floor storage only with a verified compaction policy; do not create a second expiry mechanism. |
| PostgreSQL snapshots | Durable snapshot sessions and retention pins, resumable reads, cleanup, storage diagnostics and live PostgreSQL tests exist. | PostgreSQL retention work starts from these tables and invariants; it does not need to recreate snapshot pins. |
| MySQL and MongoDB snapshots | The generic protocol fails closed with `SnapshotUnsupported`; no authoritative snapshot materializer exists for these adapters. | Decide whether cross-adapter automatic recovery is a release guarantee before treating either backend as P0. |
| Retention | Automatic pruning is disabled for the feed, processed-mutation ledger and local acknowledged evidence. | This is safe but unbounded. Retention is P0 only before claiming bounded server history/storage; otherwise document the limitation and schedule it independently. |
| Declarative YAML | Local branch `declarative-yaml` (`98d5c41`) is based on `b671fe9`, is not present on `origin`, and diverges from this baseline by six current commits and one YAML commit. It changes `SQLiteStore` registration code. | Port or rebase the small implementation and rerun all recovery, queue and packaging tests. Do not merge it wholesale or advertise it before that audit. |
| Existing-database partition migration | Current support intentionally remains greenfield/explicitly provisioned. | Keep migration as a separate high-risk milestone unless the release explicitly promises in-place upgrades. Explicit deferral is valid. |

The selected release policy is **Option 1, conservative PostgreSQL-only
recovery**:

- Ship verified PostgreSQL snapshot recovery.
- Keep feed and mutation-result pruning disabled and prominently document
  unbounded storage growth.
- Keep MySQL and MongoDB snapshot recovery unsupported and fail-closed.
- Make safe retention a release requirement before advertising bounded storage
  or supporting workloads where indefinite history growth is impractical.

Uniform cross-adapter recovery and bounded retention remain separate future
options; neither is implied by this release.

## 3. Maintainer-owned implementation

| Order | Workstream | Definition of done |
|---|---|---|
| 1 | Publish selected support policy (complete) | PostgreSQL-only automatic snapshot recovery; unsupported adapters fail closed; retention remains disabled and unbounded. |
| 2 | PostgreSQL safe retention (deferred) | Required before a bounded-storage claim: durable replay floors, existing snapshot-pin coordination, an explicit relay-protection policy, operator-approved bounded compaction, and live recovery/crash tests. Until then retain history and monitor/document growth. |
| 3 | MySQL snapshot recovery (conditional P0) | Required only for a release claiming MySQL automatic recovery: backend-specific consistent snapshots, durable sessions and pins, and live adapter tests. Retention remains disabled. |
| 4 | MongoDB snapshot recovery (conditional P0) | Required only for a release claiming MongoDB automatic recovery: replica-set snapshot consistency, durable sessions and pins, and live adapter tests. Retention remains disabled. |
| 5 | Declarative YAML (P1; parallel) | Rebase or port the local branch; preserve bounded parsing and host bindings, resolve `SQLiteStore` overlap, then verify atomic registration, compatibility preflight, packaging and examples. |
| 6 | Existing-database partition migration (independent) | Implement only for an explicit in-place migration promise; otherwise preserve greenfield-only support and publish the deferral. |
| 7 | Release integration (P0 gate) | The exact release candidate passes full regression, selected live-adapter, installed-wheel and packaging checks; publish the actual support matrix and limitations. |

## 4. PostgreSQL retention — issue breakdown

Branch from the verified recovery head. These are maintainer-owned tracking issues, not independent contributor assignments. IDs below are planning identifiers, not actual GitHub issue numbers.

| ID | Issue | Depends on | Acceptance criterion |
|---|---|---|---|
| R1 | Persist scope-specific replay floors | Recovery baseline | Persist the existing `minimum_cursor` contract per epoch/partition; the floor survives restart, cannot decrease within an epoch and continues to produce the existing `history_expired` response. |
| R2 | Coordinate existing snapshot pins and relay checkpoints | R1 | Floor advancement respects active durable snapshot pins and an explicit set of protected relays. Pin expiry/cleanup and checkpoint changes coordinate with floor advancement. |
| R3 | Add operator compaction plan and dry run | R1–R2 | Report proposed floor, blockers and estimated deletion count without writes; revalidate stale plans at execution. |
| R4 | Implement bounded transactional feed deletion | R3 | Lock/revalidate the plan, make the new floor authoritative before or in the same transaction as deleting entries at or below it, and prevent racing pulls from observing an unannounced gap. Crash/restart is safe and idempotent. |
| R5 | Verify concurrent compaction and epoch rotation | R4 | Concurrent pushes, pulls, pins and relay updates preserve replay safety; stale epoch operations fail closed. |
| R6 | Add live long-offline recovery tests | R4–R5 | Expired client recovers using a consistent snapshot, preserves pending writes and never blindly replays uncertain mutations. |
| R7 | Document retention and operational limits | R1–R6 | Publish operator workflow, invariants, metrics, supported adapters and known limitations. |

**Safety gates:** Keep processed-mutation-ledger pruning disabled until durable rejection of expired mutation identities is designed and verified. Do not delete acknowledged local outbox evidence needed by dependencies or recovery. Unsupported adapters fail closed. Never infer safe pruning from age alone. Use the existing snapshot consistency contract (gateway-managed writes or coordinated external-writer quiescence/reconciliation).

Relay protection needs an explicit contract because current checkpoint rows do not prove which relays may appear later:

- **Recommended:** require an operator-supplied/registered set of protected relay identities and block compaction when any required checkpoint is absent or behind.
- **Simpler restricted mode:** permit compaction only when relay delivery is disabled for that scope.

Do not infer the complete relay set from whichever checkpoint rows happen to exist. Do not add automatic pruning merely to exercise the floor protocol.

## 5. Public contributor backlog

Open issues against an explicitly named integration baseline; mark blocked items until their interfaces stabilize. Each issue must include relevant source paths, reproduction or example, scope/non-goals and acceptance tests. The maintainer reviews changes to public contracts.

| ID | Issue title | Difficulty | Acceptance criterion |
|---|---|---|---|
| C1 | Add real Kafka broker integration tests | Intermediate | Opt-in broker tests cover restart, lost acknowledgement and duplicate replay with stable event IDs; base package remains broker-independent. |
| C2 | Upgrade the seeded reconnection model to virtual time | Advanced | Extend `benchmarks/reconnection_storm.py` rather than replacing it: remove scaled real sleeps, add event traces and independent correctness assertions, and distinguish simulation from live performance evidence. |
| C3 | Create labeled diagnostics incident corpus | Intermediate | Sanitized, versioned JSONL cases with known causes, ambiguous cases and expected evidence. |
| C4 | Evaluate model-assisted vs rule-only diagnostics | Advanced | Depends on C3; report accuracy, unsupported claims, latency and cost; use held-out cases and BYOM/BYOK. |
| C5 | Generate YAML JSON Schema artifact | Beginner | Schema generated from stable strict config models; drift check in CI. Block until YAML interface stabilizes. |
| C6 | Write FastAPI YAML integration example | Beginner | Runnable example with host-provided bindings and secret references; no implicit migrations or workers. Block until YAML integration. |
| C7 | Add queue dependency-chain telemetry | Intermediate | Bounded, payload-free chain-depth and oldest-eligible-age metrics with tests. |
| C8 | Expose queue management through SyncClient | Intermediate | Thin wrappers preserve existing quarantine, release, defer and cancellation restrictions; no duplicated state machine. |
| C9 | Document or add sanitized diagnostic report export | Beginner–Intermediate | First verify whether Pydantic `model_dump_json()` plus existing `validate_report`/`Sanitizer` is sufficient. Add only a thin local export helper if a concrete consumer needs one; include redaction tests and no automatic upload. |
| C10 | Extend recovery and retention operational metrics | Intermediate | Build on existing recovery telemetry and `storage_growth()` counters. Add only missing scope-safe counters/timings; no identifiers or payloads as metric labels; telemetry cannot block sync. Retention metrics wait for R1–R4. |
| C11 | Extend the large SQLite outbox benchmark | Intermediate | Build on `benchmarks/queue_scheduling.py`: add reproducible workload matrices, memory and explicit correctness results; no scheduler redesign without evidence. |
| C12 | Add bounded read-only diagnostic evidence retrieval | Advanced | Depends on C4 demonstrating a need; scoped allowlisted tools, budgets, evidence validation and no write authority. |

Suggested labels: `good first issue` (C5/C6 once unblocked), `documentation`, `testing`, `observability`, `dx`, `kafka`, `diagnostics`, `performance`, `distributed-systems`, `help wanted`. Do not assign beginner labels to correctness-sensitive changes.

## 6. Milestones and release order

| Milestone | Ownership | Exit condition |
|---|---|---|
| M1 PostgreSQL safe retention (optional release scope) | Maintainer | R1–R7 verified live, or pruning remains disabled and unbounded retention is documented |
| M2 Cross-database recovery (policy-dependent) | Maintainer | Selected MySQL/MongoDB capabilities are implemented and live-verified; unsupported recovery remains explicit and fail-closed |
| M3 Declarative configuration | Maintainer + contributors | YAML branch rebased/ported, schema artifact and runnable example verified against the recovery baseline |
| M4 Distributed reliability | Shared | Deterministic simulator, live HTTP stress checks and Kafka verification |
| M5 Diagnostics evaluation | Shared | Labeled corpus and measured rule/model comparison; optional evidence tools only if justified |
| M6 Release stabilization | Maintainer | Integrated CI, compatibility, packaging, documentation and partition migration support or explicit deferral |

M3 and independent contributor issues may proceed in parallel with M1/M2. Release claims must match actual supported capabilities. Keep StackTrace.run, dynamic sharding, adaptive batching, Go rewrite, multi-agent orchestration, automatic ledger pruning and multi-process SQLite scheduling outside this edition.

## 7. Immediate action

The release support policy is PostgreSQL-only snapshot recovery with unbounded
retention and explicit adapter limitations. Next:

1. Keep pruning disabled, publish the monitoring runbook and retain R1–R7 as the gated path to a future bounded-storage claim.
2. Rebase or port `declarative-yaml` onto the recovery head and audit its `SQLiteStore` changes before opening schema/example contributor work.
3. Publish only independently useful contributor issues whose prerequisites exist. Treat diagnostics export as a concrete-consumer task, not a new serialization subsystem.
4. Integrate small reviewed changes and rerun full and live database CI on the exact release candidate. Do not advertise features before their acceptance gates pass.
