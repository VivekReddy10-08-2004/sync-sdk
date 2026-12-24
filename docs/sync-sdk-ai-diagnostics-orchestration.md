# Sync-SDK production failure investigator

[Return to the docs index](README.md#deploy-and-operate) · [Native diagnostics](diagnostics.md) · [Service quick start](../services/ai-diagnostics/README.md)

The optional diagnostics service runs a [LangChain agent](https://docs.langchain.com/oss/python/langchain/agents)
in a separate FastAPI process. It investigates failures and proposes
developer actions. The SDK retains control of synchronization and validates
the report before delivery.

The service is the deployment target for the existing optional AI add-on.
Embedded callers retain their existing API. Both entry points reuse the same
model transport, evidence policy, report draft, and citation validator.
LangChain runs inside the service and stays out of the SDK's dependencies.

## Investigation workflow

1. The host captures a sanitized SDK failure or creates an incident from a
   signal such as falling throughput. Exceptions handled internally by
   `sync_once()` are visible through existing reports and telemetry.
2. The SDK handles a single playbook match locally. Hosts can enable the
   remote investigator for unknown failures and opt into sending incidents
   with multiple matching playbooks.
3. The background dispatcher submits bounded structured evidence to the
   diagnostics service. The agent forms hypotheses, calls the tools it
   selects, and uses their results to decide whether to retrieve more.
4. The service returns a structured report and evidence gathered during that
   invocation. The SDK checks the request identity, response shape and cited
   evidence. A usable investigation includes a hypothesis that cites
   retrieved operational evidence. If the service is busy, unavailable, or
   produces an invalid result, the SDK returns the native playbook or a
   fact-only report.

## Read-only tools

Operational tools use the authenticated host binding and bounded observations
for the incident. They accept no arguments. Knowledge retrieval accepts one
topic from a fixed catalog and adds a matching excerpt to the model's context.

| Tool | Evidence |
| --- | --- |
| `get_queue_state` | Pending, ready, blocked, deferred and quarantined counts, and oldest pending age |
| `get_dependency_graph` | Aggregate blocked dependency counts and maximum chain depth |
| `get_retry_history` | Retry attempts, counts, rate limits and observation window |
| `get_partition_metrics` | Scoped admission and lock waits, throughput and overload rejections |
| `get_recovery_status` | Snapshot pages, recovery status, history expiry and uncertainty counts |
| `get_relay_status` | Relay lag, publication failures and checkpoint status |
| `get_correlated_traces` | Aggregate span and error counts collected and correlated by the host |
| `search_sdk_docs` | Curated troubleshooting excerpts for the service's installed SDK version when it matches the incident version |

The SDK supplies the incident's queue depth and retry attempts when they
are available. To add evidence, pass numeric or Boolean observations via
`capture_incident(..., facts=...)` or bind an async reader to a service
credential. Use the [wire contract](../src/sync_sdk/diagnostics/remote.py)
for the accepted measurement names. Gather custom telemetry off the sync
path. Missing evidence remains unavailable in the report. The dependency
and trace tools use summaries so records, identifiers and raw spans stay
with the host.

Example for an existing scope-specific telemetry client:

```python
from sync_diagnostics_service.app import Scope, create_app

async def read_scope_evidence(tool):
    if tool == "get_partition_metrics":
        return await authorized_partition_summary()
    if tool == "get_correlated_traces":
        return await authorized_trace_summary()
    return {}

app = create_app(tool_calling_model, {service_token: Scope(read_scope_evidence)})
```

Bind a different reader and credential for each authorization scope. The
callbacks in this example are host functions that return already aggregated,
authorized metrics. Use the incident facts for observations that need to
stay bound to a specific device incident, such as pre-correlated spans.

## Start the separate service

For a first run without provider credentials, try the
[scripted-model quickstart](../services/ai-diagnostics/README.md#try-the-service-with-a-scripted-model).

The service has its own [dependencies and lockfile](../services/ai-diagnostics).
Install it from the repository checkout or build its image. PyPI provides the
SDK and its client extras. To get the service source for release 0.4.0, run:

```sh
git clone --branch v0.4.0 --depth 1 https://github.com/VivekReddy10-08-2004/sync-sdk.git
cd sync-sdk
```

The service can run independently of the SDK gateway. Configure a high-entropy
32–128 character URL-safe `SYNC_DIAGNOSTICS_TOKEN` and a
`SYNC_DIAGNOSTICS_MODEL` with tool calling support. Set
`SYNC_DIAGNOSTICS_MODEL_URL` to the model's Chat Completions base URL, including
any version prefix. If inference requires a key, set
`SYNC_DIAGNOSTICS_MODEL_KEY_ENV` to the name of the environment variable
holding it. The service reads this key at model call time. Keep the SDK's
service bearer credential separate.

```sh
uv sync --project services/ai-diagnostics --locked --no-dev
uv run --project services/ai-diagnostics --locked --no-dev \
  uvicorn sync_diagnostics_service.app:from_env --factory --host 127.0.0.1 --port 8001
```

Run `curl -fsS http://127.0.0.1:8001/healthz` to check that the service is
listening. This health route returns its own status without contacting the model.
The standalone command starts with one bearer token and uses evidence from
the incident. To add operational data from your own telemetry, supply a
[scoped evidence reader](#read-only-tools) through `create_app()`.

For an installed local model served through [Ollama's compatible endpoint](https://docs.ollama.com/api/openai-compatibility),
use `SYNC_DIAGNOSTICS_MODEL_URL=http://127.0.0.1:11434/v1`, set
`SYNC_DIAGNOSTICS_MODEL_ALLOW_LOOPBACK=1`, and supply the installed model
name in `SYNC_DIAGNOSTICS_MODEL`. Confirm tool-call support before use.
A host can also inject a configured LangChain chat model through
`create_app()`. Set a provider-side output token cap on any injected model.

Build the standalone container from the repository root with
`docker build -f services/ai-diagnostics/Dockerfile -t sync-sdk-diagnostics .`.
Supply the service settings through your deployment environment. Use HTTPS
and a dedicated client for the production URL. Put the service on a
restricted network and provision its worker and provider capacity
independently of the sync gateway.

## Enable the SDK integration

On the SDK side, install its HTTP extra:

```sh
pip install 'offline-sync-sdk[http]'
```

Use a dedicated authenticated HTTPX client and close it after stopping
diagnostics. Set `diagnostics_url` to the service address and
`service_token` to its bearer credential.
The [sample incident command](../services/ai-diagnostics/README.md#connect-the-sdk-and-request-a-report)
checks this connection before adding the dispatcher to your application.

```python
import httpx
from sync_sdk.diagnostics import (
    DiagnosticDispatcher,
    Investigator,
    RemoteDiagnosticClient,
    capture_incidents,
)

async with httpx.AsyncClient(
    base_url=diagnostics_url,
    headers={"Authorization": f"Bearer {service_token}"},
) as http:
    investigator = Investigator(remote=RemoteDiagnosticClient(http))
    async with DiagnosticDispatcher(
        investigator, show_report, investigate_ambiguous=True
    ) as dispatcher:
        try:
            with capture_incidents(dispatcher, stage="client.sync", store=store):
                await client.sync_once()
        finally:
            await dispatcher.drain()
```

The drains in these one-shot examples allow the report to finish before
shutdown. For a long-running host, keep the dispatcher open across sync calls
and drain it at shutdown when delivery is required. For local testing on a
loopback HTTP URL, explicitly pass
`allow_http_loopback=True`. Existing deterministic and embedded modes
remain available through the same dispatcher.

## Capacity and evaluation

The SDK calls one authenticated, versioned endpoint from its bounded
background queue. The service admits up to two investigations by default
and one per credential. It rejects excess work with HTTP 429. Each admitted
request has a 20-second deadline, up to five model turns, up to six
diagnostic tool calls, and a two-second limit per host read. Host reads
must be async and cooperate with cancellation. The service is stateless
between investigations and its limits are per process. SDK readiness and
retry decisions continue to come from the sync pipeline.

Run the isolated agent suite with
`uv run --project services/ai-diagnostics --locked pytest services/ai-diagnostics/tests`.
Its scripted chat model drives the actual LangChain agent, allowing
authorization, tool selection, deadlines and fallback to be checked
without recording production incidents or contacting a model provider.
The [shared evaluation harness](../benchmarks/diagnostics_evaluation.py)
checks the deterministic and embedded baselines on the same labeled
corpus. With an approved service and its bearer credential configured in
`SYNC_DIAGNOSTICS_TOKEN`, add
`--service-url https://diagnostics.example` to collect hosted hypotheses,
uncertainty, suggestions, and per-case latency for review. Add
`--model-config <file>` with the existing `ModelConfig` JSON shape to
compare the same approved model in embedded mode.

Run the local process benchmark on POSIX with:

```sh
uv run --project services/ai-diagnostics --locked \
  python services/ai-diagnostics/benchmarks/replica_smoke.py
```

In the hosted six-request burst using a scripted loopback model, one service process
completed one investigation and returned five overload fallbacks. Two
processes completed two and returned four fallbacks. The local SQLite
outbox accepted a mutation during both bursts. These checks verify
per-process admission and application progress under this fault model.
[Hosted burst timings and artifacts](qualification-evidence.md#candidate-diagnostics-admission)

Production qualification still requires a host-approved real model, an
independently labeled holdout corpus and a representative load test.
Compare correct root causes, semantic support for citations, false
certainty, latency, cost, and sync overhead before claiming improvement.
