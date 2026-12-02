# diagnostics-mvp: Advisory diagnostics with bring-your-own-model

**Branch:** `diagnostics-mvp` · **Base:** `baseline/contracts` · **Roadmap phase:** 3

## Summary

A new optional package, `sync_sdk.diagnostics`, captures failures as
sanitized incidents, explains known failures with deterministic playbooks,
and can ask a developer-operated, OpenAI-compatible model about unknown ones.
Reports are validated and evidence-linked, and are delivered to a callback by
a bounded background dispatcher. No existing module changed: sync behavior is
identical whether diagnostics are used or not.

The user guide is [`docs/diagnostics.md`](../diagnostics.md).

## What changed

| File | Purpose |
| --- | --- |
| `src/sync_sdk/diagnostics/sanitize.py` | `Sanitizer`: pattern redaction (URL credentials, tokens, secret `key=value` pairs, SQL bound parameters, provider keys, emails), length bound, `contains_secret()`. Idempotent. |
| `src/sync_sdk/diagnostics/incident.py` | `Incident` model, `capture_incident()`, `fingerprint()`, and `evidence()`, which gives every fact a citable ID. |
| `src/sync_sdk/diagnostics/playbooks.py` | Ten deterministic playbooks for failures the SDK raises itself (see the guide). |
| `src/sync_sdk/diagnostics/report.py` | `DiagnosticReport` contract and `validate_report()`. |
| `src/sync_sdk/diagnostics/provider.py` | `ModelConfig` and `OpenAICompatibleProvider`; imports httpx only when called. |
| `src/sync_sdk/diagnostics/investigator.py` | `Investigator` state machine: playbook → model (bounded calls and time) → validate, or fallback. |
| `src/sync_sdk/diagnostics/dispatcher.py` | `DiagnosticDispatcher` (bounded queue, fingerprint coalescing, isolated callbacks) and the `capture_incidents()` context manager. |
| `src/sync_sdk/diagnostics/config.py` | `DiagnosticsConfig`, opt-in (`enabled=False` by default). |
| `docs/diagnostics.md` | User guide. |
| `tests/test_diagnostics.py` | 28 tests. |

## Design decisions

**No hooks inside the client or gateway.** Capture is a context manager the
host wraps around `sync_once()` or any other call. This keeps sync code
unchanged and makes it impossible for diagnostics to alter a sync result. It
also avoids merge conflicts with `queueing-support` and `partitioning`, which
both change `client.py`.

**Facts and inference are separated by construction.** `observed_facts` is
always rebuilt from the incident during validation, so a model cannot add or
alter a fact. Model output is limited to hypotheses, impact, next steps, and
missing evidence. Every hypothesis must cite evidence IDs that exist in the
incident.

**Evidence is collected deterministically, once.** The design allows read-only
tools. This MVP takes the design's simpler option: collect evidence up front
and parse one structured reply. The model has no tools, so there is nothing
for injected text to call.

**Playbooks before models.** Known failures never reach the endpoint. That
costs nothing, gives the same answer every time, and keeps data local.

**Strict transport rules.** HTTPS only, except opt-in loopback HTTP; no
credentials in URLs; keys read from a named environment variable at call
time; redirects never followed; bounded retries for transient statuses only;
no provider fallback.

**Failures stay contained.** `submit()` never blocks or raises; a full queue
drops and counts. Investigator and callback errors are counted and
suppressed, and never produce another incident, so diagnostics cannot loop on
themselves.

**`likely` is the highest certainty.** Even a playbook's message match is
reported as `likely`, not `confirmed`: matching an error message is evidence,
not proof.

## Not implemented

- Read-only tools for the model (correlated traces, source and known-issue
  retrieval, health snapshots). Evidence is precollected instead.
- Persisted incidents for crashes that kill the process before capture.
- Report caching across processes. Coalescing is in memory, per dispatcher.
- A CLI or UI for reports; delivery is a callback.
- An evaluation harness comparing raw traces, playbooks, and model reports on
  labeled incidents. It is required before claiming the model helps.
- Queue-state facts from `SQLiteStore.summary()`. That method exists on
  `queueing-support`; until both merge, pass the counts as `facts=`.
- LangChain or LangGraph. A plain state machine covers the MVP.

## Verification

```sh
uv run pytest -q                                   # 86 passed, 3 skipped
uv run ruff check src tests benchmarks             # passed
MYPYPATH=src uv run mypy src benchmarks/sync_throughput.py   # passed
```

Tests cover redaction and idempotence, host-frame hiding, fingerprint
stability, HTTP error codes, playbook matching with no model call, fact-only
fallback, fact separation in model reports, removal of unsupported
hypotheses, retry after an invalid reply, refusal of secret-bearing replies,
time budgets, transport-security validation, request shape and
authentication, retry rules per status (including no redirect following),
queue bounds and coalescing, callback isolation, and pass-through of
cancellation. `import sync_sdk.diagnostics` was checked not to import httpx.

No real model endpoint was called; provider tests use `httpx.MockTransport`.

## Merge notes

- Adds only new files, so it merges cleanly in any order.
- After `queueing-support` merges, consider adding `store.summary()` counts to
  `capture_incidents()` when the store provides it.
- Add a CHANGELOG `[Unreleased]` entry when merging.
