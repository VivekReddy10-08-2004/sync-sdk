Sync-SDK — Final security and backend qualification plan
Date: 2026-12-08 | Status: proposed execution plan, not a release approval
1. Objective and evidence boundary
Finalize a Python-first, durable, low-latency synchronization library without expanding its architecture. Preserve offline reads through the existing replica, durable offline writes, tenant scope, dependency ordering, idempotent replay, atomic checkpoints and optional Kafka/AI integrations. The host owns authentication, business authorization, TLS termination, credentials and infrastructure capacity.

Remote source review inspected master at 043146a5c334b9acb8471cc03d4a3e13bd5304c8 and qualification/main-consolidation at 167a4f7450f951a932b21128177db89b0bce5187. Both still showed schema 5, full unresolved-body loading and snapshot inference without explicit cycle validation. The schema 6 compaction, subsequent security fixes and metadata optimizations were reported locally, not independently verified on those commits. Hosted security scans ran on a separate master-derived branch. Do not treat results from different commits as a single qualification run.

P0: correctness/security gate; must pass before merge. P1: maintainer-owned targeted improvement or qualification before release review. Issue: contributor enhancement, conditional on documented safe operating limits. Do not reimplement a control that already passes candidate-specific tests.
2. Ownership and disposition
ID	Category	Task	Owner / priority	Expected result
N1	Backend	Recovery dependency graph	Maintainer P0	No self-edge or newly committed cycle; safe holds; diagnostics terminate
N2	Backend	Metadata-first atomic dispatch	Maintainer P1	Only selected payloads loaded; lower lock time and memory; same scheduling outcomes
N3	Backend	Integrate schema 6 and opt-in compaction	Maintainer P0	Eligible payload bytes zero after sweep; no lost recovery evidence
N4	Backend	Migration and wire compatibility	Maintainer P0	Safe upgrade, explicit rollback boundary, supported old clients interoperate
N5	Backend	Batch failure and reconnection qualification	Maintainer P0/P1	No silent loss, duplicate effects or unrelated queue stalls in supported failure cases
N6	Backend	Storage/capacity qualification	Maintainer P1	Measured growth and explicit supported operating envelope
S1	Security	Bounded detailed diagnostics	Maintainer P0	Bounded work/output; explicit truncation; no sync starvation
S2	Security	Container OS remediation	Maintainer P0 for image delivery	Fixed advisories removed; residual risk explicitly adjudicated
S3	Security	Secret scan disposition and candidate scans	Maintainer P0	No undisposed genuine secret; scan policy enforced
S4	Security	Existing security control regression	Maintainer P0 verification	Tenant, replay, transport, storage and AI boundaries pass on final SHA
Q1	Both	Consolidation and final qualification	Maintainer P0	Reproducible candidate evidence; no unresolved correctness blocker


3. Maintainer implementation — non-security
N1. Recovery dependency graph correctness
Evidence: snapshot promotion rebuilds inferred edges; the local review reproduced a self-reference followed by RecursionError in summary.

Workflow: stage and verify snapshot → enter existing promotion transaction → revalidate unsent mutations → infer prerequisites excluding the mutation itself → validate proposed graph including explicit and retained edges and relevant same-record ordering → commit valid graph or hold affected mutations with typed reason → atomically promote replica/cursor/epoch. Preserve explicit edges, stable IDs, acknowledged-loss flags and uncertain-write holds. Self-referential creates should remain eligible if valid under the entity/adapter contract; otherwise hold explicitly. Do not silently drop real prerequisites to break cycles. Use iterative or otherwise bounded cycle detection; diagnostics must handle pre-existing corruption without recursion failure. Share validation logic where practical.

Acceptance: reproduce the self-reference before fix; after promotion test eligibility, summary and dispatch. Test two-node/multi-node cycles, explicit-plus-inferred cycles, same-record ordering, unaffected independent work, restart and injected rollback. No newly committed cycle; no unsafe send; no partial promotion. Existing valid graph scheduling remains unchanged.
N2. Metadata-first dispatch and lock duration
Evidence: pending loader loads all unresolved bodies under the claim transaction. Reported local probe: one-item claim median 81 ms at 1k and 339 ms at 4k, traced allocations 5.2 and 21.3 MiB, with approximately 4 KiB bodies.

Workflow: worker notification → BEGIN IMMEDIATE → read scheduling metadata and dependency state, including integrity flags without materializing bodies → select according to existing policy → fetch only selected candidate bodies → validate exact serialized byte limit and claim fitting prefix durably → commit → network transmission outside lock → record authoritative outcome or retry/uncertain state. Preserve oversized quarantine and safe 413 splitting; never mark unselected rows dispatched. Keep cancellation and claims mutually exclusive. Preserve fail-closed unresolved-row integrity checks; use metadata predicates or lightweight validation where feasible, not silent bypass. Preserve priorities, aging, fairness, dependency inheritance, delays, same-record order and recovery holds. Do not introduce an unverified incremental cache.

Acceptance: differential tests against previous scheduler on randomized graphs, delays, priorities, fairness and failures; selected IDs/order identical for valid inputs. Cancellation-first never sends; claim-first cannot report successful cancellation. Instrument bodies read: proportional to selected candidates, not backlog. Benchmark 1k/4k/20k/100k backlogs, batch 1/100, 1/4/16 KiB, blocked and independent mixes; three or more paired trials on fixed hardware. Measure claim p50/p95/p99, lock duration, enqueue tails, memory, and drainage while compaction competes. Proposed goal: at 4k batch=1 materially reduce claim latency and payload allocations (aim ≥2× improvement in both compared with matched baseline); report metadata scan cost separately. No claim of O(1). If 100k exceeds practical limits, publish measured supported envelope rather than inventing a pass.
N3. Schema 6 and acknowledged-payload compaction
Integrate existing reported implementation, not a new mechanism. Keep explicit opt-in compact_acknowledged() and async worker API; do not make automatic maintenance mandatory. Verify migration preserves all bodies, outcomes, dependencies and checkpoints. Compact only terminal rows with durable matching authoritative results and required identity/recovery evidence, respecting recovery holds and potential loss. Pending, blocked, uncertain and unresolved quarantined rows retain complete bodies. Candidate validation and guarded updates in one transaction; preserve exact serialized-body digest separately from protocol fingerprint. Preserve logical outcome, original operation, identity/coordinates, explicit options, result, dependency edges and dispatch history. Bounded sweep must revisit rows becoming eligible behind its cursor. Avoid auto-VACUUM in the write path.

Acceptance: migration fault rollback; duplicate same-content no-op even at queue limit, changed content/options rejected; compaction/reconciliation race; repeat sweep idempotency; recovery parity with full rows; applied-loss detection; dependent blocking; unresolved integrity rejection; crash/restart. Eligible body bytes become zero after complete sweep, protected payloads unchanged. SQLite page reuse measured separately from physical shrinkage. No assertion of secure erasure or bounded total metadata. Report retained result bytes too.
N4. Schema and network compatibility
Opening schema 5 with schema 6 code is the upgrade boundary, even with zero compactions. Document backup, quiesced upgrade, supported rollback and restoration procedures; older binaries must refuse newer schemas safely. A backup restore is not a transparent rollback if it discards subsequent local writes. Test real released v0.2.0/v0.3.0 packages against candidate gateway, not candidate code pretending to be an old client. Verify supported scoped reads/writes, retry, request size, replay, cursor and epoch semantics; reject incompatible unscoped partitioned requests with HTTP 426 as reported. Document snapshot continuation/version limits and mixed-gateway restrictions. Test interrupted migration, restart and fail-closed downgrade. Expected: no silent schema downgrade, no cursor gaps or tenant mixing; supported interoperability matrix explicitly published.
N5. Queue liveness and recovery qualification
Keep atomic gateway writes, stable mutation IDs, byte-aware batching, event wakeups and persisted backoff. Regress cancellation/dispatch race, commit-before-lost-response, commit-before-413, oversized singleton quarantine, independent work drainage, blocked dependencies, network flapping, restart during claim/ack and snapshot staging. Investigate unclassified gateway errors that roll back whole batches: reproduce first; isolate only when authoritative outcome or safe replay permits, otherwise hold/fail explicitly rather than blindly splitting ambiguous errors. Known permanent item errors must not indefinitely stall unrelated eligible work in supported cases. Unknown fatal failures should be surfaced with actionable diagnostics, not swallowed.

Run controlled multi-device HTTP reconnection scenarios with latency, outages, overload and hot tenants; confirm persisted retry hints/jitter, bounded configured admission and no unfair starvation under documented policy. Measure remote acknowledgement separately from local enqueue and dispatch. Verify Kafka broker outage and AI endpoint failure leave core sync usable within configured resource limits. Test supported PostgreSQL backup/restore, epoch rotation, snapshot and reconciliation, including compacted history. Non-PG snapshots must fail closed. Hosted adapter failover is a separate qualification scenario, not already established by ordinary live adapter tests.

Acceptance: all accepted mutations accounted for (applied, explicit terminal outcome or durable held/pending); no duplicate effects, missing accepted work, cursor regression or partial snapshot. Event-driven idle median target <5 ms under comparable eligible idle workload; prior 3.39 ms median, 7.29 ms p95 and 10.76 ms p99 are reported reference points, not WAN guarantees. Preserve backoff and capacity limits; report queue drain time and per-tenant outcomes.
N6. Capacity and storage envelope
Run paired file-backed compaction benchmarks at 10k and 100k completed mutations (larger stress run if feasible), multiple payload sizes, repeated editing of a fixed replica and growing record set. Include real process restarts, concurrent enqueue/dispatch, compaction and a disk-pressure/failure case. Measure DB/WAL bytes, freelist, live payload/result/dependency bytes, server ledger/feed growth, lock wait, p95/p99, memory and throughput. Previous 160/600-mutation results demonstrate initial logical reclamation, not indefinite bounded storage. Offline VACUUM is optional operator maintenance with space/time prerequisites. No physical server pruning in this task.

Acceptance: zero eligible body bytes after completed sweep, integrity audits pass, storage reuse observed, no lost work under disk-full errors, and no material unexplained regression. Proposed review threshold: >10% sustained p95/p99 regression in matched workload triggers investigation (not an absolute guarantee; report absolute differences and trial variability). Publish max_pending configuration guidance, disk headroom and growth alerts, supported backlog and workload envelope. If growth cannot fit an intended deployment, retention becomes a prerequisite for that deployment rather than an optional issue.
4. Maintainer implementation — security
S1. Bound detailed diagnostics
Reported summary allocation improved from 10.27 MiB to 1.32 MiB; detailed cause enumeration remains open. Separate summary from detail; enforce traversal/edge/node/work budgets and maximum returned causes/records/bytes before materializing unbounded results. Add pagination or explicit truncation metadata (complete=false, reason, counts where safely available); never imply partial diagnostics are exhaustive. Iterative cycle-safe traversal. Budget and authorize AI evidence requests identically; avoid raw payload/secret labels. Keep diagnostic operations off the write-critical path as much as existing ownership permits. No changes to mutation eligibility based on truncated diagnostics.

Acceptance: adversarial deep chains, wide fan-out, cyclic/corrupt graphs and large queues terminate; output and work respect configured limits; concurrent writes remain responsive; small valid graphs preserve existing semantics. Capture peak allocation and elapsed time across 1k/4k/20k and practical larger cases. A cap on output alone is insufficient if computation is still unbounded.
S2. Container OS findings
Hosted scan: jobs succeeded; reported zero critical and 54 high findings (14 distinct high advisories) per image. Scan-only branch is not final candidate. Inventory each advisory by image digest, package, installed/fixed version, runtime reachability and vendor status. Refresh supported base image, remove unnecessary runtime packages/build dependencies, rebuild core and addon images; run functional smoke tests and Trivy rescans. Avoid arbitrary distribution changes solely to lower counts. Pin reviewed image digests and record update policy. No-fix/false-positive exceptions require scope, rationale, mitigations, owner and expiry/review date. Do not blanket-ignore OS findings.

Acceptance: no unresolved critical or actionable high vulnerabilities under agreed shipping policy; remaining high findings explicitly reviewed and accepted or image delivery blocked. Record raw reports and digest, not just exit status. Package-only release decision remains separate from container delivery.
S3. Secret and supply-chain scans
Review two reported Gitleaks matches in sanitizer fixtures; verify they are synthetic, never copy values into evidence. Narrow allowlist to confirmed fixture/fingerprint, not whole repo. If any real credential found, revoke/rotate via owner and follow incident procedure; deletion alone insufficient. Run full-history scan and current-tree scan, core/addon dependency audits, static checks and image scans on integrated SHA. Verify scanner configuration actually enforces agreed thresholds. Use locked dependencies and record tool/database versions. Expected: no undisposed real secret, no unreviewed actionable dependency advisory, explicit exception register; all gated checks pass.
S4. Existing security controls — regression, not redesign
Test	Expected result
Missing/invalid context with configured provider; tenant spoofing	Fail closed; client cannot override trusted scope
Cross-tenant replay/history/feed/snapshot read or close	Rejected; missing/out-of-scope history indistinguishable
Altered mutation identity/client/fingerprint	No prior result leakage or new side effect
Oversized/streamed request, excessive count	Bounded rejection; safe client resolution
Redirect, untrusted TLS certificate	Refused; trusted certificate succeeds; no credential forwarding
Malformed input and exception containing secrets	Sanitized response/logs; no raw payload, URL or credentials
New SQLite DB, lock, WAL, SHM on POSIX	Owner-only permissions; durable WAL/FULL unchanged; plaintext limitation documented
AI evidence injection, scope escalation, destination/redirect attack	No expanded tool permissions or untrusted destination; bounded read-only tools and safe fallback
Old clients and security constraints	No bypass; supported scoped clients succeed
YAML hostile/config input and parameterized queries	Strict bounded parsing, no arbitrary execution; safe identifiers and bound values


Preserve host-owned authorization and TLS policy; do not implement custom identity provider or record filtering that breaks cursor semantics. Reported pass results must be rerun or tied to exact candidate SHA.
5. Contributor issues — do not implement in this cycle
Search existing issues before creating duplicates. Update existing issue #6 for retention; other IDs must be checked before linking. The following are proposed issue specifications, not claims that issues have been filed.
Issue / priority	Expected behavior and acceptance
Safe server retention/pruning (high)	Durable replay floors; fence incompatible readers; coordinate protected relay checkpoints and snapshot pins; expired cursors require recovery; no old mutation replay after ledger deletion. Separate change-feed and identity ledger contracts.
Local historical metadata expiration (high)	Preserve dependency resolution, duplicate identity and recovery evidence or explicit expiry contract; bounded growth under stated horizon; restart and restore tests.
Incremental ready scheduler (high)	Reduce metadata scans beyond N2; differential fairness/dependency tests; rebuild durable-derived cache safely; measured improvement.
Payload-key dependency indexing (medium)	Composite/tenant-safe key lookups without entity-wide payload scans; update/delete semantics and benchmark parity.
Selective replication / sync-only mode (high)	Explicit read/replication contract, scoped cursor correctness, dependency and recovery semantics; no silent missing data; preserve existing default.
Optimistic local read-your-writes (high)	Pending overlay with conflict/rejection rollback and deterministic reconciliation; authoritative replica remains intact.
MySQL/MongoDB authoritative snapshots (high)	Consistent immutable sessions, pins, epoch/manifest validation, crash and real restore tests; unsupported remains fail-closed until qualified.
Existing partition migration, dynamic sharding (medium)	Fenced cutover, no lost/duplicated feed entries, tenant-safe cursors, rollback/runbook and live evidence.
Adaptive admission/batching (medium)	Measured capacity improvement without retry storms, starvation or broken ordering.
Automatic client maintenance (medium)	Opt-in bounded scheduling, recovery-aware pause, resumable sweep; no hot-path VACUUM; tail latency qualification.
Encrypted local storage integration (medium)	Established encryption library, key lifecycle owned by host, migration/restart/WAL verification; no custom crypto.
OIDC, secrets managers, mTLS examples (medium)	Host integrations with least privilege and documented trust boundaries; no mandatory SDK auth service.
Distributed quotas/rate limiting (medium)	Cross-replica bounds and failure behavior without tenant starvation.
SBOM/provenance and expanded fuzzing (medium)	Verifiable artifacts and adversarial corpus; existing scan gates remain maintainer-owned.
Advanced AI evidence/evaluation (medium)	Scoped tools, real-model quality/cost evaluation and fallback; core correctness independent of model.
Browser/mobile/other language clients (medium)	Protocol conformance and offline durability tests; no unsupported platform claims.


Any issue that exposes a reproduced correctness/security defect in supported behavior becomes a maintainer blocker, not a deferred feature. Deployment-specific capacity, offline freshness and recovery requirements may also elevate an issue.
6. Consolidation workflow and execution gates
1. Inventory local working trees, commits, uncommitted diffs and branch ancestry. Identify canonical integration base and exact candidate SHA; preserve local schema 6 changes. Do not assume the remote master contains them. Commit small reviewable slices and avoid duplicate cherry-picks. Record baseline tests before new fixes.
2. Integrate existing fixes; execute N1 and S1 first; N2 next; integrate N3/N4 and S2/S3; run N5/N6/S4. Resolve merge conflicts by preserving behavior, not merely passing syntax checks. Keep public contracts and schema/version markers consistent.
3. Run focused tests per slice, then full core and addon suites. Run Ruff/mypy, build wheel/sdist, install in clean environments with optional dependencies absent/present; check YAML and package imports. Use repository's current CI commands rather than inventing test counts. Local Docker unavailability is a reason to use hosted CI, not skip image validation.
4. Run hosted Python 3.12–3.14 matrix, live PostgreSQL/MySQL/MongoDB/Kafka, physical PostgreSQL restore, scheduled/manual sustained recovery soak (at least comparable to previous 30-minute workload), container smoke and scans, compatibility and reconnection tests. Record expected skips and reasons. All correctness gates must pass; skipped required tests are not passes.
5. Run paired performance/capacity qualification on same host/config/seed with raw data, at least three trials when practical; isolate workloads from unrelated benchmarks. Keep prior 20k enqueue ~28.54 s and ~12.90 ms p99 as reference only. Compare new candidate to matched baseline. Investigate regressions, do not claim improvements from noisy single runs.
6. Update README, architecture diagrams, contracts, scheduling, recovery, retention, release engineering, security, operations and qualification evidence. Explicitly disclose opt-in compaction, unbounded metadata, non-PG snapshot limits, stale offline reads and host responsibilities. Remove obsolete docs only after confirming they contain no unique evidence. Prepare contributor issue drafts and review disposition.
7. Produce a final review packet: commit SHA, diff/branch map, test matrix, raw logs and environment manifest, benchmark comparisons, scanner reports and exceptions, compatibility matrix, capacity/runbook, remaining risks/issue links and go/no-go recommendation.
Stop at technical qualification. Do not merge master, publish, tag, create issues, or alter releases without separate authorization. If an existing control already passes, record evidence rather than redesigning it. No new infrastructure, Go rewrite, physical server history pruning or mandatory AI services.
7. Final expected results / decision checklist
- [ ] Recovery graph regression passes; no self-dependency, newly committed cycle or diagnostic recursion failure.
- [ ] Atomic metadata-first claim preserves scheduling and cancellation, selected payload materialization and improved measured lock/heap cost.
- [ ] Schema 6 compaction integrated; duplicate/recovery parity, fault rollback and protected payload retention pass.
- [ ] Upgrade boundary and real released-client compatibility proven; no incompatible silent downgrade.
- [ ] No lost accepted mutations, duplicate effects, tenant leaks or cursor gaps in supported qualification scenarios.
- [ ] Bounded diagnostics and candidate security regression pass; genuine secrets and actionable scan findings resolved or explicitly gated.
- [ ] Local/hosted correctness suites and required soak/restore jobs pass on exact candidate; performance evidence and operational limits recorded.
- [ ] Contributor backlog separated, documented and not mistaken for completed functionality.
8. Evidence references and limitations
- Pinned remote store source
- Retention contract
- Recovery support matrix
- Release engineering
- Qualification evidence
- Hosted PostgreSQL soak — reported 180,800 writes and five audits across three recoveries.
- Hosted security scan — job success verified previously, individual advisory details reported by user.
Local schema 6 test counts (including reported 431 core/28 skipped, nine addon and two live isolation tests), compaction measurements and diagnostic allocation results are user-supplied reports, not independently executed here. Proposed targets and priorities are engineering recommendations, not achieved results or a production certification. This document does not modify the repository.