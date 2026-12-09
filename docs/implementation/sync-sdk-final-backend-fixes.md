# Sync-SDK — Final Backend Correctness and Scalability Plan

**Status:** Implemented in the development checkout. See [qualification evidence](../qualification-evidence.md#backend-qualification-for-the-schema-6-checkout) for verification and remaining gates.  
**Scope:** Recovery dependency integrity, dispatch scalability, upgrade compatibility, and integrated qualification.  
**Source:** Latest local agent review and reported reproductions; source paths and line numbers are reference points, not independently audited code.  
**Exit:** Technical review of consolidated evidence; no automatic merge, tag, or publication.

## 1. Objectives and constraints

Preserve the current Python-first architecture: durable SQLite outbox and replica, event-driven synchronization, atomic dispatch claims, byte-aware batching, tenant-scoped gateway transactions, idempotent replay, opt-in acknowledged-payload compaction, and PostgreSQL snapshot recovery. Kafka and AI remain outside the critical write path.

Make small-batch dispatch inexpensive even with large offline backlogs. Fix demonstrated defects rather than redesigning the SDK. Keep WAL and full synchronous durability, trusted tenant boundaries, cancellation semantics, retry deadlines, and existing public behavior. Do not discard unresolved payloads or introduce automatic history pruning.

| Finding | Priority | Deliverable |
|---|---|---|
| Recovery creates self-dependency and diagnostics recurse | P0 | Shared graph invariants, safe recovery holds, regression tests |
| Claim materializes all unresolved payloads under writer lock | P1 | Metadata-first scheduling and selected-payload loading |
| Opening schema 5 store migrates to schema 6 before compaction | P1 | Explicit upgrade boundary, migration and wire compatibility qualification |
| Unclassified gateway error can stall a batch | Conditional | Reproduce, classify, fix if unsafe; otherwise document |

## 2. Slice A — Recovery dependency correctness (P0)

### Existing failure

An unsent create referencing its own record is eligible before recovery. Snapshot promotion reportedly adds a self-edge; dispatch then stalls and `summary()` raises `RecursionError`. Review `store.py` snapshot promotion (~1718), queue diagnostics (~1177), enqueue dependency inference, and existing graph checks.

### Intended workflow

1. Audit all dependency-edge writers: enqueue, inferred and explicit edges, reverse delete ordering, recovery revalidation, and any manual reconciliation paths. Identify the actual transaction boundaries and existing hold states.
2. Reuse a shared graph-validation routine where practical. Exclude the current mutation ID from inferred prerequisite candidates (not all mutations with the same record key). Reject explicit self-dependencies. Preserve legitimate earlier same-record dependencies and tenant scoping.
3. Construct the proposed recovery graph using existing retained edges plus newly inferred edges. Validate the resulting graph before persisting changes. Detect self-edges and multi-node cycles, including those formed through existing edges. Avoid recursion proportional to graph depth; iterative traversal or topological validation is appropriate.
4. Treat valid self-referencing records according to the existing entity/foreign-key contract. Do not manufacture an edge to the mutation itself. If the record cannot be safely applied under that contract, hold it with a typed actionable reason rather than silently bypassing a required dependency.
5. For ambiguous/cyclic ordering, use the existing durable recovery hold mechanism where it can represent the condition safely. Preserve payloads and provenance; keep dependents blocked. Never arbitrarily remove a valid edge to force progress. If safe isolation cannot be established, abort promotion atomically and retain the previous replica and recovery state.
6. Commit replica promotion, cursor/epoch update, graph changes, and holds under existing atomic recovery guarantees. Do not leave half-updated graph state on exception or restart.
7. Harden diagnostics separately: detect malformed/cyclic persisted graphs, report a bounded structured integrity finding, and terminate without RecursionError. Diagnostics must not silently repair data or expose payloads. Ensure scheduler paths fail closed on invalid graph state.

### Required regression coverage

- Reproduce self-referencing create before and after snapshot promotion; confirm identical valid eligibility or explicit safe hold, as dictated by the contract. Verify `summary()` terminates and no self-edge persists.
- Multi-node cycles formed by mixing retained and newly inferred edges; valid acyclic graphs; deep chains beyond Python recursion depth; composite foreign keys; reverse delete ordering; same-record ordering; tenant isolation.
- Unsent, uncertain, compacted terminal and quarantined mutations retain their existing recovery behavior. No automatic replay of uncertain writes.
- Independent eligible work progresses when a problematic component is safely isolated; dependent work remains blocked.
- Inject faults before graph persistence and before promotion commit; verify rollback, restart, and prior replica availability.
- Simulate a corrupt persisted graph; diagnostics and scheduling terminate safely without unbounded recursion.

**Acceptance:** no self-edge or cycle introduced by any supported edge writer; recovery preserves existing safety guarantees; reproduced failure is covered by deterministic tests. A safe hold is not equivalent to successful dispatch and must be observable.

## 3. Slice B — Metadata-first dispatch selection (P1)

### Baseline evidence

The reported in-memory probe used roughly 4 KiB payloads and a one-mutation claim. At 1,000 queued writes the median claim took 81 ms and peak traced Python allocation was 5.2 MiB; at 4,000 it took 339 ms and 21.3 MiB. The measurements are not production-network or durable file-backed latency results.

### Intended workflow

```mermaid
flowchart TD
    A[Worker wakes or retry deadline expires] --> B[Begin atomic claim transaction]
    B --> C[Read scheduling metadata and dependency state]
    C --> D[Evaluate eligibility and ordering]
    D --> E[Select bounded candidate batch]
    E --> F[Fetch and validate selected payloads only]
    F --> G[Enforce exact serialized request byte limit]
    G --> H[Durably mark actual dispatch claim]
    H --> I[Commit transaction]
    I --> J[Transmit outside SQLite write lock]
    J --> K[Record outcome or durable retry state]
```

This is a proposed logical sequence. Audit the existing separation of store claims and transport serialization before choosing where exact byte enforcement belongs. Do not introduce a network call into a SQLite transaction.

### Implementation steps

1. Profile `_load_pending()` (~980), dispatch claim (~1053), graph calculations, and the exact payload serialization path. Record query plans, rows visited, payload bytes decoded, writer lock duration and queue size. Preserve a reproducible baseline.
2. Separate lightweight scheduling metadata from payload materialization. Metadata should include only fields required for identity, ordering, eligibility, priority/aging, scope fairness, dependency state, retry/delay and integrity checks. Audit actual fields before defining a projection; do not duplicate mutable state without a consistency contract.
3. Select eligible candidates using existing semantics and deterministic tie-breaking. Preserve FIFO default, same-record ordering, explicit/inferred dependencies, priority inheritance, cancellation, fairness, delay and quarantine. Do not assume that applying SQL LIMIT before eligibility produces the correct batch.
4. Fetch full bodies only for selected candidates, plus any bounded lookahead genuinely required by byte-aware batching. Verify body and summary integrity before dispatch. Preserve exact wire byte limits; stored body length is not necessarily request length. Oversized singleton handling and HTTP 413 splitting must retain existing identity and uncertainty semantics.
5. Preserve the single transactional claim/cancellation boundary. If any work is moved outside the write transaction, revalidate eligibility, versions of relevant scheduling state, and cancellation under the lock before marking claims. Prefer a simple metadata-first transaction initially. Never claim mutations as transmitted solely because they were inspected; preserve the existing durable distinction between claim and actual outcome.
6. Release the writer lock before transport I/O. Retain event notifications, retry scheduling, and bounded admission. Ensure compaction and recovery do not race claimed work.
7. Use EXPLAIN QUERY PLAN and measurements to decide whether an index is needed. Add only justified indexes; assess enqueue write amplification and migration consequences. Do not introduce a persistent ready-queue subsystem or in-memory source of truth unless measured residual costs justify a separate issue.

### Correctness gates

- Compare selected IDs and order against the existing scheduler on identical deterministic queue states (including mixed scopes, priorities, deadlines, graph shapes, blocked work and quarantined mutations).
- Force cancellation-first and claim-first races; restart between claim and transmission; lost acknowledgments; HTTP 413 split and singleton; oversized item with unrelated eligible work.
- Test recovery holds, concurrent enqueue, compaction, and notification coalescing. Preserve retry deadlines and no concurrent conflicting sync cycles.
- Verify bounded full-payload materialization using instrumentation, not timing alone. Check malformed selected payloads fail closed; document the detection timing for corruption in unselected rows.

### Performance qualification

Use fresh file-backed SQLite stores with WAL/FULL, fixed seeds, equal workloads, identical settings and at least three paired trials where practical. Include 1 KiB, 4 KiB and 16 KiB payloads; independent records and dependency-heavy or blocked queues.

| Backlog | Claim batch sizes |
|---:|---|
| 1,000 | 1, 100 |
| 4,000 | 1, 100 |
| 20,000 | 1, 100 |
| 100,000 | 1, 100 |

Capture claim p50/p95/p99, enqueue p95/p99, commit-to-dispatch p50/p95/p99, writer-lock hold and wait times, rows scanned, payloads decoded, peak Python allocation/RSS, throughput, SQL statements, DB/WAL bytes and correctness audits. Run idle, sustained producers, concurrent bounded compaction, blocked-heavy backlog, and reconnect drainage scenarios. Distinguish instrumentation overhead and claim-only measurements from end-to-end network acknowledgment latency.

**Acceptance:** full-payload loading scales with selected work rather than backlog; correctness parity passes; claim latency, memory and lock hold time materially improve at large backlogs; no unexplained material regression in enqueue or dispatch tails. Proposed initial regression review threshold: >10% sustained p99 or throughput degradation across paired trials warrants investigation, not an automatic universal SLA. Report any residual metadata scan/graph cost honestly; do not claim O(1) if selection still scales with backlog.

## 4. Slice C — Upgrade and wire compatibility (P1)

### Existing behavior

Opening a schema 5 outbox with the development SDK migrates it to schema 6 even when opt-in compaction never runs. Released v0.3.0 reportedly rejects schema 6. This refusal is protective, not a reason to bypass the schema check.

### Intended workflow

1. Verify exact released package/version and supported schema using an isolated environment. Record package hashes and candidate commit. Use copies of fixtures, never real user databases.
2. Document opening a store with the new SDK as the on-disk upgrade boundary. Compaction opt-in does not imply downgrade compatibility. Before upgrade, quiesce old processes and obtain a consistent SQLite backup using a supported backup mechanism; do not copy only the main file while WAL writes are active.
3. Test released-created v5 stores containing mixed mutation states, dependencies, results, retry state, cursor and epoch. Open with candidate; verify migration atomicity and state preservation, including injected failures. Reopen with released build and confirm safe rejection without modification, even with zero compacted rows.
4. Document rollback: restore a verified pre-upgrade backup only with an explicit plan for mutations accepted after backup and remote effects already committed. Never simply edit the schema marker or assume restoring a local copy undoes server writes. If safe rollback is unavailable, stop and use a documented forward recovery procedure.
5. Qualify network protocol separately: released client with candidate gateway using separate local stores, real HTTP transport and supported adapters. Test push/pull, stable mutation replay, lost response, tenant scope, conflicts, retry hints, byte limits and epoch/recovery negotiation where supported. Test candidate client with released gateway if that direction is intended to be supported; otherwise explicitly document it as unsupported. Distinguish ordinary sync compatibility from snapshot feature availability.
6. Publish a compatibility matrix in release-engineering documentation with tested version pairs, schema opening behavior, feature limitations, upgrade ordering and rollback instructions. Do not advertise rolling upgrade compatibility for untested combinations.

**Acceptance:** migration and downgrade refusal are verified; supported wire version pairs pass; unsupported combinations fail explicitly rather than corrupting state. No promise of mixed-version local database access.

## 5. Conditional investigation and deferred scope

Reproduce the reported unclassified gateway error with a poison mutation plus unrelated work. Determine whether the outcome is known rejected, retryable, or uncertain; retain idempotency and batch atomicity. If a supported path produces indefinite stalling or unsafe replay, fix before merge with a narrow regression. Never quarantine arbitrary transient errors or split a batch in a way that violates dependency/transaction guarantees.

Defer automatic server history pruning, metadata expiration, full ready-queue redesign, selective replication, optimistic local views, cross-adapter snapshots, dynamic sharding and extra AI features. Retain opt-in compaction; no automatic VACUUM or default-policy change in this task. Document continuing metadata, replica and server history growth, as well as host responsibility for capacity limits and authorization.

## 6. Integrated workflow and evidence

| Phase | Action | Exit gate |
|---|---|---|
| 0 | Freeze feature scope; record candidate SHA, current tests and baseline benchmarks | Reproducible baseline |
| A | Recovery graph fix and diagnostics | Deterministic regression and recovery suite passes |
| B | Metadata-first dispatch | Selection parity, concurrency tests and paired benchmarks pass review |
| C | Upgrade/compatibility qualification | Migration and supported wire matrix documented |
| D | Consolidate branches and clean obsolete code/docs | One reviewed integration candidate |
| E | Integrated qualification | Full suite, live adapters, CI, security scans, sustained workload and benchmark review |

Run Ruff, mypy, package build/install, core and diagnostics add-on tests; live PostgreSQL/MySQL/MongoDB/Kafka as supported; PostgreSQL physical restore, snapshot recovery and interruption tests; hosted container validation and secret/dependency scans. Exercise adapter failover where supported or explicitly document unverified behavior. Repeat sustained workloads with concurrent compaction and record storage/WAL and server history growth. Use hosted runners for correctness where local Docker is unavailable; avoid hard performance gates on noisy shared CI.

Suggested evidence layout (adapt to existing repository conventions):

- `docs/backend-final-fixes.md` — this plan and decisions.
- `docs/qualification-evidence.md` — summarized results, limits and links.
- `docs/release-engineering.md` — migration boundary and wire compatibility matrix.
- `artifacts/qualification/backend-final-fixes/` — raw benchmark JSON/CSV, query plans, test logs, environment metadata and commit IDs (avoid secrets and unnecessary payloads).

## 7. Final review checklist

- [x] Recovery cannot introduce self-edges or cycles; invalid graph diagnostics terminate.
- [x] Atomic promotion, dispatch claims, cancellation and uncertain-outcome semantics remain intact.
- [x] Selected-only payload loading is demonstrated; residual scheduler complexity is measured.
- [x] Byte limits, dependency ordering, fairness and retry behavior pass parity tests.
- [x] Compaction remains opt-in and unresolved bodies are retained.
- [x] Schema upgrade boundary and safe rollback limitations are documented.
- [x] Supported released-client/candidate-gateway compatibility is demonstrated.
- [ ] Integrated hosted checks and required security scans pass on the consolidated SHA.
- [ ] Remaining limitations are documented and classified as contributor issues.
- [ ] Maintainer reviews evidence before any merge or release decision.

No merge to master, package publication, tag, or issue mutation is authorized by this plan. Stop after implementation and qualification for technical discussion.
