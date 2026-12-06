# Sync-SDK: Reconnection storm mitigation

**Status (December 5, 2026):** Phases 1, 3, and 6 are implemented and tested;
Phase 2 has an exploratory timing model but still needs a deterministic model
driving a real `SyncClient`; Phase 4 therefore remains unevaluated. Phase 5
added admission metrics only (see §11). Not verified against live databases or
a real network. **Target:** the head
of the release stack (`cloud-schema-compatibility` on
`release/distributed-scalability`). `queueing-support` is too early: it has no
gateway admission control and no `SyncContext`, which Phase 3 extends.

## 1. Objective and boundaries

Reduce retry amplification, overload, unfairness, and recovery latency when
many offline clients reconnect, without weakening the existing correctness
contract. The SDK stays a library: the host owns authentication, deployment,
databases, secrets, and lifecycle. No hosted service, Kafka, Redis, or other
new distributed component is required, and nothing reports to the project
maintainers.

## 2. What already exists (Phase 0, verified)

Verified against the source at the target head. Reuse all of it.

| Concern | Existing behavior |
| --- | --- |
| Local order | `outbox.position INTEGER PRIMARY KEY AUTOINCREMENT`: stable, never reused. |
| Queue age | `enqueued_at` per row. Rows migrated from `0.2.0` got their migration time, so their true age is unknown. |
| Duplicate enqueue | Re-enqueueing an ID with identical content keeps the existing row, position, and time. Different content or scheduling options raise `ValueError`. |
| Aging | Optional (`SchedulingPolicy.aging_interval`); negative ages are clamped to zero. Wall-clock based: a clock jump can promote old items early, but never past same-record order or dependencies. |
| Dependencies | A prerequisite and its dependent are never in the same batch; the dependent becomes eligible only after the prerequisite's applied result is persisted. A chain of depth D needs D round trips. |
| `not_before` vs retry | `not_before` is per-mutation eligibility; the retry deadline (`attempts`, `retry_at`) is store-wide and gates the whole `sync_once()`. Neither changes the other; a mutation is sent only after both have passed. |
| Retry ownership | `SyncClient` is the only retry owner; `HTTPTransport` has no retry loop. The sampled delay is persisted once (`retry_timing`) and reused after restart. |
| Concurrency per client | One `sync_once()` at a time (`asyncio.Lock`); batches are pushed one after another. |
| Cycle shape | Up to `max_batches` push batches, then up to `max_batches` pull pages. Every successful cycle pulls. |
| Gateway admission | `max_concurrency` and `admission_timeout`; overload raises `RetryableError(retry_after=1)` before any write, served as 503 with `Retry-After`. |
| Write serialization | SQL: a row lock per partition (one clock in single-partition mode). MongoDB: per-partition transactions plus an in-process lock. SQLite: one writer per file. |
| Diagnostics | `sync_sdk.diagnostics`: playbooks, sanitizer, bring-your-own-model provider, report validation, deterministic fallback (see [diagnostics.md](diagnostics.md)). |

Document, rather than engineer around, the clock limits above. No new
timestamp columns, second scheduler, or monotonic/persisted clock hybrid.

## 3. Architecture

```mermaid
flowchart TD
    A[Existing durable SQLite outbox] --> B[Existing eligibility and priority scheduler]
    B --> C[SyncClient retry and recovery pacing]
    C --> D[Host authentication and tenant scope]
    D --> E[Global and tenant admission; bounded wait]
    E --> F[Existing gateway and database transaction]
    F --> G[Durable acknowledgement / pull checkpoint]
    G --> A
    E -. jittered Retry-After .-> C
    C -. metrics .-> H[Host OpenTelemetry]
    E -. metrics .-> H
    F -. metrics .-> H
    H --> I[Existing diagnostics: playbooks, optional model]
```

Telemetry and diagnostics stay outside the transaction, admission, retry, and
acknowledgement paths.

## 4. Phase 1: de-synchronize overload retries

**The bug.** Overload returns `retry_after=1` (`gateway.py`). The client waits
`max(hint, jittered backoff)`; on early attempts the backoff is 0.5–1 s, so the
flat hint wins and every rejected client retries at exactly one second. Over
HTTP, `Retry-After` carries whole seconds and the gateway rounds up, so storage
conflicts with a 0.1 s hint also become a flat `Retry-After: 1`.

Fix both sides; each is independently useful.

**1a. Gateway (ships first; helps every deployed client version).** Randomize
the overload hint over a whole-second range, for example 1–3 s, using an
injectable RNG. Clients already treat the hint as a minimum, so no client
change is needed. Keep the hint for non-overload storage conflicts small.

**1b. Client (sub-second spread, which HTTP cannot express).** In the existing
retry path, when a positive server hint is present, add bounded random jitter
after taking the maximum:

```python
base = max(existing_jittered_backoff, server_min_delay)
if server_min_delay > 0:
    base += rng.uniform(0, min(jitter_cap, base * jitter_fraction))
```

Never shorten the server minimum. Reject non-finite or negative settings. The
deadline is persisted once by the existing retry-timing mechanism, so restart
does not resample it. Terminal errors, conflicts, `RecoveryRequired`, and
authorization failures stay outside this path.

**Tests:** seeded RNG and fake clock; hint dominating backoff; absent, zero,
invalid, and large hints; no retry before the hint; spread of deadlines across
many seeded clients; restart keeps the deadline; push and pull paths; gateway
hint range. No wire or schema change.

## 5. Phase 2: evidence before more mechanism

Build a seeded discrete-event simulation (or a simulated gateway) with
injected service times, admission capacity, network failures, retry hints, and
per-tenant serialization. The simulator must call the SDK's own code, not a
reimplementation of it: today the retry delay is computed inline in
`SyncClient.sync_once()`, so first extract it into a pure function (attempts,
server hint, clock, RNG → delay) used by both, and drive the real admission
code with a virtual clock. Label every remaining model assumption (network,
database service times) separately from runtime results.

Compare: baseline; Phase 1 only; Phase 1 plus per-tenant admission; plus
recovery and pull pacing. Same seeded workloads, repeated seeds, parameter
sweeps; report spread, not best runs.

- **Workloads:** 1/10/100 clients; independent writes, same-record sequences,
  and dependency chains of depth 1/5/20; varied queue sizes, tenant skew, RTT,
  fixed and per-mutation transaction cost, outage length, synchronized restart,
  and pull backlog.
- **Correctness scenarios:** lost response after commit, transient overload,
  terminal dependency failure. No lost accepted mutations, duplicate effects,
  ordering violations, or cursor gaps.
- **Metrics:** p50/p95/p99 drain time; goodput (unique applied mutations/s);
  attempts per completed mutation; peak in-flight work; overload fraction;
  gateway wait and service time; pull progress; per-tenant tail latency.
  Report blocked work and chain-depth limits separately from eligible backlog;
  conflicts and rejections separately from overload.
- **Criteria, declared before tuning:** a phase is worth building only if it
  meets every target below on the declared workloads. The numbers are
  proposed thresholds, fixed before the first run so results cannot move the
  goalposts, not measured results. Revise them only with a written reason,
  before rerunning.

  | Metric | Target |
  | --- | --- |
  | Lost accepted mutations, duplicate effects, ordering violations, cursor gaps | Zero |
  | Retry amplification (attempts per completed mutation) under storms | At least 25% lower than baseline |
  | Steady-state p95 push latency | At most 5% higher than baseline |
  | Storm goodput | At most 5% lower than baseline |
  | Small-tenant p95 latency under tenant-skewed load | Lower than baseline (Phase 3) |

Later, confirm with the real HTTP gateway and database adapters
(`benchmarks/sync_throughput.py`), then larger client counts if resources
allow. Simulation and `DirectTransport` results are not network evidence.

## 6. Phase 3: per-tenant admission (expected to be justified)

Partitioned mode serializes each tenant's writes on its partition lock, so a
flooding tenant can hold every global admission slot while waiting on its own
lock. Extend the existing gateway admission:

- An optional per-tenant concurrency cap, keyed by the authenticated
  `SyncContext.tenant_id` resolved by the host, never a client-supplied value.
  Disabled unless configured; the global limit and API stay unchanged.
- Acquire the tenant permit before the global permit, so no request holds a
  global slot while waiting for its tenant. Both acquisitions share one
  deadline, `admission_timeout` from arrival, so the total wait never exceeds
  it; the global acquisition gets only the time left. Release permits in
  `finally` on success, error, cancellation, and timeout.
- Remove idle tenant entries. Admission happens before partition resolution, so
  even an authenticated but unprovisioned tenant ID must not grow the map
  forever. Active holders and waiters keep their shared entry until all leave.
- Reject before applying anything, with the existing 503 and the Phase 1
  jittered hint. Database conflicts are not overload.

A concurrency cap is not a rate quota or a strict fairness guarantee. Permits
are per process; a deployment-wide quota needs the host's load balancer or an
external limiter. Separate push and pull pools wait for Phase 2 evidence that
pulls actually starve.

**Tests:** tenant A flooding while tenant B progresses; global and tenant caps;
total admission wait bounded by one `admission_timeout`;
cancellation and timeout without permit leaks; nothing applied on rejection;
untrusted tenant input ignored.

## 7. Phase 4: only if Phase 2 shows the need

Build each item only when the simulation shows a measurable benefit after
Phases 1 and 3.

**Recovery staggering.** A one-time bounded delay when many clients resume
together with overdue deadlines (for example after a fleet restart). Reuse the
persisted `attempts`/`retry_at`; no new persisted field; steady-state requests
are never delayed. Likely redundant once Phase 1 jitter lands.

**Pull pacing.** Optional limits on pull pages or time per cycle, beyond the
existing `max_batches` bound. Never split a page or advance the cursor without
its records.

**Adaptive batch size.** An optional in-memory controller in `SyncClient`,
reset on restart. Drive it by explicit signals (429/503, `Retry-After`,
lock-timeout retries); raw latency grows with batch size, so use a
size-conditioned expected latency, never raw request latency alone. Bounded
additive increase and multiplicative decrease, minimum observations, cooldown,
no growth on empty or blocked queues. Larger batches cannot shorten dependency
chains.

## 8. Phase 5: reconnection metrics in host OpenTelemetry

Add to the existing telemetry interfaces, exported only where the host
configures them: retry delay and reason, server hint applied, admission
rejections by scope (global or tenant, never tenant names), admission wait,
queue depth, oldest eligible age, chain-depth bucket, recovery duration,
push/pull latency, batch size, and goodput. No payloads, identifiers, tenant
names, URLs, or exception text as metric labels. Telemetry failure never
blocks sync.

There is no project-wide or maintainer telemetry. It would require a hosted
ingestion service, consent and retention obligations, and would yield
opt-in-biased data, contradicting §1.

## 9. Phase 6: reconnection playbooks in the existing diagnostics

Extend `sync_sdk.diagnostics` rather than building a second investigation
system. It already provides sanitized incidents, deterministic playbooks,
bring-your-own-model with HTTPS-only endpoints (`allow_http_loopback` for local
development) and key-from-environment credentials, bounded model calls,
validated reports, and a deterministic fallback.

Add playbooks, with the Phase 5 metrics and incident facts as evidence:

- synchronized retries (rejections clustered at one hint interval);
- admission saturation, global versus single tenant;
- partition lock timeouts (hot tenant);
- dependency chain blocked on a terminal failure;
- pull lag behind a large upload backlog.

Each playbook states observed facts, a candidate cause, the evidence that
would confirm or refute it, and a controlled verification step. Correlation is
reported as a hypothesis, not a cause.

Storm symptoms overlap (synchronized retries and admission saturation often
appear together), but classification currently stops at the first matching
playbook, so ambiguity is invisible. Evaluate all playbooks and report every
match. When more than one matches, or the evidence is incomplete, the
developer can explicitly request a model investigation: the configured model
receives the sanitized incident and every matching playbook's facts, and
returns ranked hypotheses that the existing validator checks. Without that
request, the model is still used only for incidents no playbook matches. In
both cases it is read-only: it never changes sync state, configuration, or
admission. No new orchestration dependency; a multi-step tool workflow is out
of scope unless single-request investigation proves insufficient.

**Tests:** synthetic incidents with known injected causes, including ambiguous
cases, missing metrics, and hostile strings in error messages; playbook
selection and multiple matches; explicit investigation of an ambiguous
incident; no tenant data across incidents; model failure leaves sync
unaffected.

## 10. Invariants (all phases)

- Local enqueue order is stable; device clocks never decide global order or
  conflict winners.
- Same-record order and dependencies override priority and timing;
  prerequisites release only on persisted applied results.
- Never rewrite, merge, or cancel uncertain dispatched mutations; stable IDs
  and idempotent replay govern retries.
- Database atomicity, pull-checkpoint atomicity, version checks, and epoch
  guards are preserved.
- No retry bypasses a durable deadline; admission rejects before applying work.
- New behavior is off by default, except the Phase 1 jitter fix; API and wire
  compatibility are preserved.
- Telemetry and diagnostics never block sync, change state, or export data the
  host has not configured.

## 11. Deliverables and order

| Order | Phase | Deliverable | Status |
| --- | --- | --- | --- |
| 1 | 1 | Gateway hint jitter, then client jitter; tests | Done: `overload_retry_after`, `retry_delay` |
| 2 | 2 | Simulator and comparison report | Incomplete: the [exploratory model](benchmarks.md#reconnection-storm-exploratory-model) uses real sleeps and does not construct `SyncClient`; its output is not acceptance evidence. |
| 3 | 3 | Per-tenant admission; tests | Done: `max_tenant_concurrency`, off by default |
| 4 | 4 | Only the items Phase 2 justifies | Unevaluated until Phase 2 produces deterministic real-client evidence |
| 5 | 5 | Reconnection metrics | Partial: admission rejections by scope and admission wait; retry delay and reason, queue depth, push/pull duration, and batch size already existed. Oldest eligible age, chain-depth bucket, and recovery duration are not built. |
| 6 | 6 | Reconnection playbooks | Done for overload, synchronized retries, tenant overload, and lock timeouts; dependency-blocked and pull-lag playbooks need metric evidence an incident does not carry, and are not built. |

The exploratory model found behavior worth testing, but its pass/fail results
changed with the real-time scale and runner. No §5 criterion is therefore
claimed as met. Phase 1 remains the default correctness-preserving jitter fix;
Phase 3 remains opt-in until deterministic and live evidence quantify its
trade-off. The targets have not been revised.

Separate PRs per phase. Run lint, type checks, the full suite, and the live
adapter workflow; list skipped runs. No schema migration is expected.

Documentation: `docs/scheduling.md` (clock limits, pacing), `docs/contracts.md`
(retry hints, admission), `docs/benchmarks.md` (simulation versus live
results), `docs/observability.md` (new metrics), `docs/diagnostics.md` (new
playbooks), README and CHANGELOG. Mark features implemented only when code and
tests land.

## References

- [Existing scheduling guide](scheduling.md)
- [Existing diagnostics](diagnostics.md)
- [AWS: exponential backoff and jitter](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/)
- [AWS SDK retry behavior](https://docs.aws.amazon.com/sdkref/latest/guide/feature-retry-behavior.html)
- [HTTP `Retry-After` (RFC 9110)](https://www.rfc-editor.org/rfc/rfc9110.html#name-retry-after)
