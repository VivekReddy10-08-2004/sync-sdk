# Sync-SDK — Reliability and performance verification

**Status:** audited implementation plan; the first P0 live PostgreSQL tests are implemented in the working tree, but no new live result is claimed until CI runs with PostgreSQL.
**Baseline:** verified local `postgresql-snapshot-recovery` commit `6020227`.
**Release policy:** PostgreSQL-only opt-in snapshot recovery; ordinary SQL/MySQL/MongoDB synchronization remains supported under existing contracts; unsupported snapshot adapters fail closed; history pruning remains disabled.
**Goal:** establish reproducible correctness and operational evidence before integrating declarative YAML and publishing the release.

## 1. Scope and principles

Freeze feature expansion. Extend existing test suites, adapter fixtures, fault helpers, telemetry and benchmarks rather than building parallel infrastructure. Fix defects discovered by tests in small separate commits. Correctness gates precede performance measurements; no throughput improvement or production-readiness claim without evidence. StackTrace.run, new scheduling algorithms, retention implementation, new snapshot adapters, dynamic sharding and expanded AI orchestration are out of scope.

The reported baseline includes durable outbox/retry state, dependency scheduling, partition isolation, epoch detection, PostgreSQL immutable snapshot sessions and retention pins, crash-safe SQLite promotion, mutation reconciliation, and optional Kafka and BYOM diagnostics. Verify each applicable contract against the actual branch; do not infer capability from test names or an earlier green workflow.

### Codebase fit audit

Already covered and not to be rebuilt:

- Real SQLite process-crash boundaries for enqueue, dispatch, acknowledgement,
  page application and restart.
- Lost HTTP response replay through the FastAPI pipeline, mutation identity
  validation and authoritative reconciliation.
- Snapshot checksum/promotion failures, local staging restart and cleanup-error
  isolation.
- PostgreSQL immutable durable sessions, gateway restart, same-scope write
  serialization, session/pin expiry and unversioned-row rejection.
- Schema compatibility, legacy/incomplete metadata and interrupted MongoDB
  migration handling.
- Live ordinary adapter, multiprocess partition and MongoDB stepdown coverage.

This implementation slice adds live-PostgreSQL tests for complete recovery after
epoch rotation over HTTP and replay after a committed mutation response is lost.
Remaining highest-value gaps are a physical PostgreSQL restore rehearsal,
process termination during live snapshot download/promotion, partition-scoped
snapshot authorization, snapshot resource-limit cancellation, and sustained
recovery/storage measurements.

## 2. Phase A — establish the reproducible baseline (P0)

Continue from the selected recovery branch or a dedicated verification branch. Record commit SHA, dirty-tree status, Python and dependency versions, OS, CPU/RAM, database versions and CI run links. Preserve unrelated local files. Migration files are outside the repository's current Ruff command; their six known style violations may be fixed separately but do not block this reliability milestone.

```sh
uv sync --locked --group dev --all-extras
uv run pytest -q
uv run ruff check src tests benchmarks app
uv run mypy src benchmarks/sync_throughput.py benchmarks/reconnection_storm.py app
uv lock --check
git diff --check
```

Reproduce current live adapter CI using its actual environment variables and services. Record exact passed/failed/skipped counts and skip reasons; capability-specific skips are acceptable, missing required live service coverage is not. The live workflow runs for pull requests, `master`, `release/**` and manual dispatch, not an ordinary feature-branch push. Verify old client/custom adapter contracts and installed-wheel smoke tests. Do not silently weaken tests or change production behavior to obtain green results.

**Exit:** required checks and live ordinary adapter jobs green on the same SHA, or documented blockers resolved before proceeding.

## 3. Phase B — live PostgreSQL recovery correctness (P0)

Extend existing recovery tests or add `tests/integration/test_postgresql_recovery.py` if no suitable live module exists. Use the existing PostgreSQL CI service, actual gateway/HTTP transport and durable SQLite files. Use isolated database namespaces and deterministic synchronization barriers rather than timing-dependent sleeps. Process tests should terminate real child processes and reopen the same database/file; a mocked exception is not a process-crash test.

| Scenario | Required evidence |
|---|---|
| Restore/epoch rotation | PR gate: live PostgreSQL epoch rotation, durable recovery marker, authoritative snapshot, promotion and subsequent sync. Scheduled/manual gate: a physical restore rehearsal with required epoch rotation. Rotation alone must not be described as a restore test. |
| Interrupted download | Generic durable staging restart is already covered. Add live PostgreSQL client termination after a committed page, then reopen the same SQLite file and session with no duplicate staging or skipped pages. |
| Promotion boundary | Terminate before commit and after commit; old or new complete replica only, with matching cursor/epoch and preserved outbox. |
| Network interruption | Cut a page response; retry safely or restart expired session explicitly. |
| Gateway restart | Already covered at the store/gateway-object boundary. Add a child-process restart only if a process-local dependency is introduced or a failure is reproduced. |
| Epoch change mid-capture/delivery | Reject stale snapshot or stop before accepting new-history work; never silently mix histories. |
| Session expiration | No partial promotion; explicit fresh session when required; expired records and pins cleaned on documented trigger. |
| Enqueue during recovery | Preserve newly enqueued and never-sent work; validate dependencies and versions; quarantine uncertain transmissions. |
| Missing acknowledged write | Existing local classification covers the core rule. Add live restored-history evidence only as part of the physical restore rehearsal; legitimate later delete/update is not proof of disaster loss. |
| Concurrent capture/writes | Snapshot records, versions and feed head agree; post-capture committed changes arrive through incremental pull. |
| External writers | Unversioned-row rejection already exists. Add a documented host-controlled quiescence test only if that deployment mode is supported; do not imply arbitrary external writes are detected. |
| Scope and authorization | Cross-tenant/partition snapshot IDs and tokens cannot disclose another scope. Same-tenant clients intentionally share an immutable session, and close is advisory; do not require client-exclusive ownership that the protocol does not promise. |
| Resource exhaustion | Session/row/byte/page/TTL limits under concurrent requests; no leaked pins or permits on failure/cancellation. |
| Unsupported backends | Live MySQL/MongoDB and disabled PostgreSQL snapshot capability fail closed; ordinary synchronization unaffected. |

### Independent correctness oracle

Maintain a host-side test ledger of expected committed operations, record versions, deletes and authorized scope. Compare client replica after recovery **and catch-up** with authoritative business state at a controlled checkpoint. Verify feed order, current per-scope sequence contiguity and cursor progression, mutation fingerprints/results, exactly-once application effects for retried IDs, pending IDs and dependency eligibility. Account explicitly for intentionally lost server history after restore, conflicts, rejects and quarantined work; do not mistake them for successful writes. Use independent expected-state construction rather than deriving the oracle from the snapshot implementation under test.

**Hard gates:** zero silent missing committed effects within the surviving history, unintended duplicate effects, skipped committed feed entries, partial promotions, unauthorized disclosures, lost pending mutations or automatic replay of uncertain writes. Storage diagnostics must not change storage. Every failure yields a reproducible scenario and seed where applicable.

## 4. Phase C — remote commit ambiguity and compatibility (P0)

The generic FastAPI lost-response and process-restart behavior already exists. Keep the new live PostgreSQL regression at the test ASGI transport boundary: commit the request, discard the first response, reopen the durable client store and retry. Verify one business row, one processed result, one feed effect and a persisted local acknowledgement. Changed-content reuse is already covered by adapter contracts and need not be duplicated here. Separately exercise restore after uncertain commit only in the physical restore rehearsal: absence is not proof of nonexecution; quarantine unless authoritative evidence resolves it.

Interrupted schema upgrade, incompatible mode/version rejection, recognized and incomplete legacy metadata, and custom adapters without snapshot support already have coverage. Keep those suites in the release gate and add representative previously released database fixtures when an actual migration changes. Check that storage growth diagnostics are read-only; do not invent a migration scenario when no schema change is present.

**Exit:** all deterministic and live correctness/security tests pass before benchmark claims.

## 5. Phase D — deterministic reconnection and queue verification (P2, post-P0)

Extend `benchmarks/reconnection_storm.py`; retain the existing scaled-real-time mode explicitly as exploratory if useful. Add a seeded virtual-time event harness with injected clock, sleep and RNG, exercising real retry/admission helpers and real `SyncClient` state wherever practical. If real asyncio/SQLite execution cannot be virtualized reliably, isolate the modeled portion and clearly label it; keep complementary real integration tests. No network I/O while holding SQLite transactions.

Scenarios: simultaneous reconnects, fixed Retry-After, jitter, skewed tenants, global/tenant admission, dependency depth 1/5/20, pull backlog, lost acknowledgements, terminal prerequisite failure, session expiry and restart. Record seed, event timeline and state transitions; independently audit final state. Compare baseline and jitter/admission variants with identical workloads. Assert retry deadlines, concurrency bounds, dependency order and eventual drain only under explicitly finite faults, available capacity and eligible work; permanent conflicts remain visible, not falsely counted as drained.

Extend `benchmarks/queue_scheduling.py` for wide graphs, long chains, quarantined roots, mixed ready/blocked work, and 1k/10k/100k queues within configured capacity. Measure selection latency, memory, dependency correctness and starvation observations. Do not optimize selection until evidence warrants it.

## 6. Phase E — recovery and throughput benchmarks (P1 after correctness)

Reuse `benchmarks/sync_throughput.py` for normal synchronization; preserve single/four partition comparisons, concurrency 1/2/4/8, add hot-partition cases and existing correctness audits. Add a small recovery-specific harness (proposed `benchmarks/recovery.py`) only if existing harnesses cannot express snapshot phases. Use PostgreSQL and actual HTTP for end-to-end results; label DirectTransport separately.

Avoid full factorial sweeps. Begin with 1k and 10k records, then selected stress cases. Values below are proposed, subject to configured snapshot/session limits; record any adjusted values and why.

| Case | Records | Page size | Pending | Uncertain | Writers | Interrupt |
|---|---:|---:|---:|---:|---:|---|
| Baseline | 1,000 | 100 | 0 | 0 | 0 | none |
| Medium | 10,000 | 100 | 100 | 0 | 1 | none |
| Larger page | 10,000 | 1,000 | 100 | 0 | 1 | none |
| Contention | 10,000 | 100 | 100 | 0 | 8 | none |
| Resume early | 10,000 | 100 | 100 | 10 | 1 | 25%, restart |
| Resume late | 10,000 | 100 | 100 | 10 | 1 | 75%, restart |
| Offline backlog | 10,000 | 100 | 10,000 | 100 | 1 | none |
| Large (later) | 100,000 | 1,000 | 100 | 0 | 1 | none |

Start with the 1k and 10k cases. The current PostgreSQL implementation has hard limits of 100,000 rows, 64 MiB, four active sessions and a 15-minute TTL, so 100k is a boundary test rather than a routine benchmark and may correctly fail closed depending on payload size. Add combined stress only after smaller cases identify a justified workload. Use fixed workload definitions, seeds, warmup where appropriate, and at least three repetitions for reported comparisons. Keep payload sizes, hardware, database settings and software versions fixed for comparisons. Report median and spread across runs; distinguish per-request percentiles from run-level averages. Do not invent results or publish a speedup based on unstable runner timing.

| Metric group | Measurements |
|---|---|
| Recovery | capture duration, rows/bytes, download throughput, promotion duration, total recovery and catch-up time, resumed versus restarted pages |
| Synchronization | unique applied mutations/s (goodput), throughput, p50/p95/p99 push/pull latency, retry attempts per completed mutation, queue depth/drain time |
| Resource usage | gateway peak RSS, client DB/WAL bytes, DB lock wait and pool contention, admission wait/rejections, snapshot/pin counts, cleanup duration |
| Correctness | oracle mismatches, duplicate effects, lost pending writes, cursor errors, unresolved/quarantined counts, isolation violations |

## 7. Phase F — sustained reliability and storage capacity (P1)

Run one 30-minute PostgreSQL qualification workload first. After the harness and oracle are stable, repeat three times on fixed infrastructure with 1 and 8 writer configurations and selected even/hot-tenant workloads. Include periodic snapshots, interrupted clients, reconnection bursts, gateway restart and controlled database interruption. Use a bounded fault schedule and a clean post-fault catch-up interval. Track memory/resource leaks and session cleanup as well as latency. This is scheduled/pre-release evidence, not a shared-runner PR gate. Do not run destructive faults on a real production database.

Measure storage rather than prune: change-feed rows/bytes and processed-result rows/bytes per 100k mutations, table/index allocation, snapshot/session/pin footprint, local outbox and WAL size before/after acknowledgements. Report actual allocated size separately from logical row size. Estimate days to capacity = usable remaining bytes / measured net daily growth, with explicit workload assumptions and safety headroom; not a guarantee. Keep the existing unbounded-history warning and no-manual-deletion rule.

## 8. Phase G — optional integration validation (independent)

**Kafka:** real broker tests using a host-supplied producer and optional test-only dependency. Exercise broker outage/restart, partial acknowledgement, crash after broker ack before checkpoint, lease expiry/stale fencing, stable duplicate event IDs, ordering within partition and independent core sync. Assert at-least-once semantics, not exactly-once. No broker required for base SDK installation.

**Diagnostics:** independent contributor workstream; versioned sanitized incident corpus from fault tests, rule-only versus BYOM comparison, held-out cases, ambiguous evidence and hostile strings. Measure unsupported claims, accuracy, privacy, latency and cost; model unavailable must not affect sync. No new orchestration unless evaluation warrants it. Do not claim reduced time-to-fix without a suitable human study. Keep host-approved data processing and no maintainer telemetry.

Kafka verification is required before advertising production-verified Kafka; diagnostics evaluation is required before claiming measurable AI improvement. Neither should delay a narrowly scoped core release if limitations are explicit.

## 9. CI execution model

| Tier | Trigger | Required checks |
|---|---|---|
| A — fast correctness | Every PR | Unit, deterministic faults, SQLite, static checks, lockfile, packaging/installed-wheel smoke |
| B — live adapters | PRs/release candidates | PostgreSQL recovery and HTTP ambiguity, ordinary MySQL/MongoDB, unsupported capability tests, multiprocess and compatibility suites |
| C — expensive verification | Scheduled/manual and pre-release as applicable | Recovery matrix, soak, real HTTP storms, broker integration, process/DB interruption |

Extend existing `.github/workflows/database-adapters.yml` and CI workflows; avoid duplicating service setup. Use explicit timeouts, isolated resources, cleanup and artifacts even on failure. Required test skips due to unavailable services must fail the relevant live gate. Use correctness gates on shared runners; performance thresholds only after establishing stable-runner variance and documented targets. Record the exact SHA for each result; rerun required checks on the final integrated YAML release candidate.

## 10. Observability and publication — lightweight by design

Markdown and machine-readable raw results are the authoritative benchmark evidence. Use the existing OpenTelemetry/SigNoz integration for live investigations; do not add Grafana, Prometheus or another Compose stack for this milestone. Confirm existing metric names/units and add only missing instruments through current telemetry interfaces. Use bounded-cardinality labels; no payloads, tenant/client IDs, credentials or exception text. For tenant fairness, use controlled benchmark workload groups in offline result files rather than tenant identifiers in exported metrics. Telemetry failure must never block synchronization.

Suggested panels: goodput, push/pull latency histograms (p95/p99), queue depth, retry/admission rates, snapshot capture/download/promotion duration, active sessions/pins, resource utilization and storage growth, optional Kafka relay lag. Align histogram units/buckets and aggregation with existing instrumentation. Use local test-only metadata for scenario markers. Dashboard screenshots are illustrations, not correctness evidence.

Proposed repository artifacts (adapt to existing paths):

```text
docs/benchmarks.md                 # existing: extend methodology/results links
docs/reliability-testing.md        # test matrix, guarantees, limitations, CI links
docs/assets/                       # generated SVG charts
benchmarks/results/                # small representative JSON; large files as CI artifacts
```

Each result artifact: schema version, commit SHA, timestamp, command/config, seed, workload, environment, metric units, repetitions, correctness counters, skip/failure reasons and raw measurements. Generate charts from raw results; never hand-edit values. Publish unsuccessful runs and limitations where material. Dashboard work is subordinate to verification (roughly 10% effort, not a hard quota).

## 11. Execution and release gates

1. Establish the exact CI baseline and run live database jobs on the current SHA; migration lint cleanup is independent.
2. Run the newly added live PostgreSQL epoch-recovery and lost-response tests.
3. Add live interrupted-download/promotion, partition authorization and resource-limit cancellation tests.
4. Rehearse a physical PostgreSQL restore with mandatory epoch rotation on scheduled/manual infrastructure.
5. Add the 1k/10k recovery benchmark and storage evidence; proceed to one soak only after its oracle is stable.
6. Treat deterministic reconnection/queue extensions, repeated soaks, Kafka and diagnostics evaluation as independent follow-up work.
7. Publish raw artifacts and Markdown report, optional dashboard; record verified baseline SHA/tag.
8. Port/rebase declarative YAML, resolve SQLiteStore overlap, complete strict parsing/atomic registration acceptance tests, and rerun required gates on exact integrated release candidate.
9. Release only supported, verified capabilities; document remaining limitations and contributor issues.

Maintainer owns correctness contracts and release gates. Contributors may extend simulator, Kafka integration tests, dashboard, queue benchmarks and diagnostic corpus under review. Do not require every optional research task for the conservative release. No retention pruning or cross-adapter recovery is implied by passing ordinary adapter tests.

## 12. Definition of done

- The P0 baseline, live PostgreSQL epoch recovery, committed-response loss, existing snapshot invariants and ordinary live adapter tests pass; no required live test silently skips.
- Static checks, packaging and live-adapter workflows green on exact release candidate.
- The physical restore rehearsal is completed before claiming restore-tested PostgreSQL recovery. The initial 1k/10k recovery measurements are reproducible before publishing performance claims.
- Documented storage growth, supported snapshot matrix, external-writer restriction, process-local admission limits and any unsupported/untested optional integration.
- Markdown report is accessible without a dashboard; visualization is not a release dependency.
- YAML integration tested after baseline freeze; no regression in previous contracts.

Virtual-time simulation, 100k combined stress, three repeated 30-minute soaks,
real Kafka and diagnostics-model evaluation are not gates for the conservative
PostgreSQL-only recovery release unless the corresponding capability is
advertised as production-verified.

**Evidence limitation:** Source, tests, workflows and benchmark harnesses were audited at local commit `6020227`, and the two P0 PostgreSQL regressions were added afterward. No live PostgreSQL service or new benchmark result was available locally, so those tests must run in the existing database-adapter workflow before their behavior is claimed verified.
