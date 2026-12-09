# Advisory diagnostics

[Return to the docs index](README.md#deploy-and-operate) · [Failure taxonomy](contracts.md#failure-taxonomy) · [Optional service](sync-sdk-ai-diagnostics-orchestration.md)

`sync_sdk.diagnostics` turns sync failures into sanitized incident records and
explains them. Known failures are explained by built-in playbooks with no
model. Unknown failures can optionally be sent to a model endpoint that you
operate (bring your own model). Reports are advice for a developer: nothing in
this package retries, replays, writes data, edits code, or changes sync
behavior.

See the [optional LangChain service](sync-sdk-ai-diagnostics-orchestration.md)
for multi-step investigation and its evidence boundaries.

## Installation

| Mode | SDK installation | What you configure |
| --- | --- | --- |
| Native playbooks | `pip install offline-sync-sdk` | Add incident capture and `Investigator()`. Runs locally with deterministic playbooks. |
| Embedded model | `pip install 'offline-sync-sdk[http]'` | Configure an [approved model endpoint](#bring-your-own-model). The model receives bounded structured evidence in one investigation. |
| Remote LangChain investigator | `pip install 'offline-sync-sdk[http]'` | [Install and run the separate service](sync-sdk-ai-diagnostics-orchestration.md#start-the-separate-service), then wire a `RemoteDiagnosticClient`. The service can query scoped, read-only tools. |

To see a report before wiring the SDK into your application, run the
[standalone native example](../README.md#native-diagnostics). Applications
opt in by adding a dispatcher and submitting incidents. The
background queue, model credentials, and service are unnecessary for ordinary
sync. Keep any other SDK extras your application already uses.

## Quick start

```python
from sync_sdk.diagnostics import (
    DiagnosticDispatcher, Investigator, capture_incidents,
)

def show(report):
    print(report.summary)
    for step in report.suggested_next_steps:
        print(" -", step)

async with DiagnosticDispatcher(Investigator(), show) as diagnostics:
    try:
        with capture_incidents(diagnostics, stage="client.sync", store=store):
            await client.sync_once()
    finally:
        await diagnostics.drain()
```

`capture_incidents` records any `Exception` raised in the block and re-raises
it unchanged. Cancellation is not recorded. With `store=`, the incident
includes the store's retry state, pending count, and cursor. Capture retains
up to 30 stack frames and 32 host-supplied facts.

Without a model, this already gives deterministic explanations for the
failures listed under [Playbooks](#playbooks), and a fact-only report for
anything else.

## Pipeline

```text
capture → sanitize → fingerprint → classify → investigate → validate → report
```

| Step | What happens |
| --- | --- |
| Capture | `capture_incident()` builds an `Incident`: stage, error type and message, an error code (`http.<status>`, `RetryableError.reason`, or the exception's `code`), SDK stack frames, transaction outcome, retry state, queue depth, cursor, and facts you supply. |
| Sanitize | Messages and string facts pass through `Sanitizer`. Host stack frames are omitted unless `include_host_frames=True`, and even then only function names and line numbers are kept. Payloads and source are never captured. |
| Fingerprint | A hash of SDK release, stage, error type, code, the message with numbers and UUIDs normalized, and SDK frames. Repeats of one failure share a fingerprint. |
| Classify | Every playbook is checked. The first match produces the report and `matched_playbooks` lists all of them. No model is called. |
| Investigate | Without a playbook match, a configured provider receives structured evidence. An invalid reply can be retried within `max_model_calls`. |
| Validate | The report must match the incident ID and fingerprint, pass redaction checks, and cite available evidence. Model hypotheses can cite only evidence included in the prompt. A reply with no usable hypothesis falls back. |
| Report | `observed_facts` always come from the incident. Model content is limited to hypotheses, impact, next steps, and missing evidence. |

If the model is not configured, unavailable, slow, or keeps replying with
invalid output, the report has `source="fallback"`, the observed facts, and an
`unavailable_reason`.

When more than one playbook matches, the cause is ambiguous (overload and
synchronized retries often appear together). Call
`investigate(incident, investigate_ambiguous=True)` to ask the configured model
to weigh matching causes against the evidence. On the background dispatcher,
set `investigate_ambiguous=True` to make the same opt-in. The model receives
structured evidence and the candidate descriptions. If no
model is configured or it cannot answer, the first playbook's report is kept
with an `unavailable_reason`. Nothing in this path changes sync state.

## Reports

```json
{
  "incident_id": "inc-…",
  "fingerprint": "8c1f0e2a9b7d4c33",
  "source": "model",
  "summary": "Order insertion failed due to a foreign-key constraint.",
  "observed_facts": ["[error] sqlalchemy.exc.IntegrityError: …", "[stage] gateway.apply"],
  "root_cause_hypotheses": [
    {"hypothesis": "Missing customer prerequisite",
     "evidence_ids": ["error"], "certainty": "possible"}
  ],
  "impact": "Pending changes remain queued.",
  "suggested_next_steps": ["Check the customer mutation's result."],
  "missing_evidence": ["Customer mutation state"],
  "references": [],
  "playbook_id": null,
  "unavailable_reason": null,
  "execution_owner": "developer"
}
```

`source` is `playbook`, `model`, or `fallback`. Certainty is `likely` or
`possible`; a playbook match is `likely`, because a message match is strong
evidence but not proof. A valid report is not a true report: treat every
hypothesis as something to check.

## Delivery and limits

`DiagnosticDispatcher` runs investigations in background tasks beside sync.

| Setting | Default | Behavior |
| --- | --- | --- |
| `max_queue` | 100 | When full, `submit()` drops the incident and counts `sync.diagnostics.incidents.dropped`. It never blocks. |
| `dedup_seconds` | 300 | Repeats of a retained fingerprint inside the window are coalesced and counted in `dispatcher.suppressed`. Zero disables coalescing. |
| `max_fingerprints` | 1024 | Caps recent fingerprints and their associated suppression counts. The oldest entry is evicted first. |
| `workers` | 1 | Concurrent investigations. |

Use one dispatcher per authorization scope and give it a report destination
owned by that scope. The report callback may be a short function or a coroutine. Errors raised in
investigation or in the callback are counted as `sync.diagnostics.failures` and
suppressed; they never create another incident. `stop()` discards incidents
still queued; call `drain()` first to finish them.

## Bring your own model

The SDK does not host, proxy, or choose a model. You run an endpoint that
speaks the OpenAI-compatible Chat Completions API (for example llama.cpp,
Ollama, vLLM, or a managed provider) and approve where incident data may go.
Install the `http` extra.

```python
from sync_sdk.diagnostics import DiagnosticsConfig

config = DiagnosticsConfig.model_validate({
    "enabled": True,
    "model": {
        "base_url": "https://models.internal.example/v1",
        "model": "my-model",
        "api_key_env": "MODEL_API_KEY",   # optional; the name, never the key
        "timeout_seconds": 30,
        "max_output_tokens": 1024,
    },
    "investigation": {"max_model_calls": 2, "max_elapsed_seconds": 90},
})
investigator = config.build_investigator()   # None when enabled is false
```

`DiagnosticsConfig` accepts any mapping, so it can come from YAML, TOML, or
environment parsing in your application.

| Rule | Reason |
| --- | --- |
| The request is `POST {base_url}/chat/completions`, non-streaming, `temperature` 0 by default. | Works with common OpenAI-compatible servers. |
| HTTPS is required. Plain HTTP is accepted only for `localhost` or a loopback IP with `allow_http_loopback=True`. | Incident data stays encrypted in transit. |
| `base_url` may not contain credentials, a query, or a fragment. The key is read from the environment variable named in `api_key_env` at call time. | Secrets never sit in configuration or reports. |
| Redirects are never followed. | Credentials cannot be forwarded to another host. |
| 429, 5xx, HTTP timeouts, and connection errors are retried up to `max_retries` (default 1) within `timeout_seconds`, honoring numeric `Retry-After`. The deadline covers all attempts. | Bounds time and attempts. |
| Response bodies must be uncompressed and fit in 1 MiB. Completion text is capped at 64 KiB. | Bounds buffering and parsing. |
| `json_mode=True` adds `response_format={"type": "json_object"}`. | Enable only if your server supports it. |
| There is no fallback to any other provider. | You control where data goes. |

The provider prompt contains the exception type, stage label, recognized
failure code, transaction outcome, retry attempts, queue depth, and selected
host-supplied numeric observations. Where relevant it includes descriptions
of matching playbooks. Raw exception messages, stack frames, free-form
facts, and incident and correlation identifiers stay in the host. The
[evidence table](sync-sdk-ai-diagnostics-orchestration.md#read-only-tools)
lists the supported host observations.

In embedded mode the model has no tools. Its reply is parsed as advisory data and checked
against the evidence sent to it. Valid citations still require human
judgment about whether evidence supports the conclusion.

## Remote investigation

Pass a `RemoteDiagnosticClient` to `Investigator(remote=...)` to send
eligible incidents to the separately deployed diagnostics service. Enable
`investigate_ambiguous=True` on the dispatcher to investigate multiple
matching playbooks. The SDK verifies returned citations against the
retrieved evidence and preserves the native playbook on failure. See the
[service deployment and tool contracts](sync-sdk-ai-diagnostics-orchestration.md).

## Playbooks

| ID | Matches |
| --- | --- |
| `metadata-not-initialized` | Gateway SDK tables, clock row, clock document, or database epoch missing |
| `history-diverged` | `RecoveryRequired`: the gateway database was restored or replaced (see [restores](restores.md)) |
| `client-id-mismatch` | Local file opened with another `client_id` |
| `mutation-id-reused` | New body enqueued under an existing mutation ID |
| `acknowledgement-mismatch` | Gateway results do not match the pushed batch |
| `invalid-feed-checkpoint` | Pull page breaks cursor or sequence rules |
| `http-unauthorized` | HTTP 401 or 403 |
| `http-not-found` | HTTP 404 |
| `http-contract-mismatch` | HTTP 422 |
| `sqlite-write-contention` | SQLite `database is locked` |
| `missing-storage-binding` | Registered entity without a storage binding |
| `gateway-overloaded` | `RetryableError` with reason `overloaded` (global admission limit) |
| `synchronized-retries` | Overload rejections on the third or later consecutive attempt |
| `tenant-overloaded` | Reason `tenant_overloaded` (`max_tenant_concurrency`) |
| `partition-lock-timeout` | PostgreSQL `lock timeout` or MySQL `Lock wait timeout exceeded` |

Pass `playbooks=` to `Investigator` to replace or extend the list. Each
`Playbook` has an ID, a match function, a cause, next steps, and the evidence
IDs it cites.

## Privacy

- Captured: error type, sanitized message, SDK frame names and line numbers,
  stage, codes, retry state, queue depth, cursor, and facts you pass.
- Not captured: mutation payloads, records, request bodies, local variables,
  source code, environment variables.
- `Sanitizer` redacts URL credentials, bearer and basic tokens, secret-looking
  `key=value` pairs, SQLAlchemy bound parameters, AWS key IDs, `sk-`/`pk-`/`rk-`
  keys, and email addresses. Add patterns with
  `Sanitizer(extra_patterns=((regex, replacement), ...))`.
- Pattern redaction cannot recognize every secret. Do not pass secrets or
  personal data as facts, and approve the endpoint before sending incidents to
  it.
