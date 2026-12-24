# Sync SDK diagnostics service

An optional FastAPI service that investigates sync incidents using a host-selected
model and scoped, read-only evidence. Native SDK playbooks run locally.
See the [service guide](../../docs/sync-sdk-ai-diagnostics-orchestration.md) for
deployment, evidence readers, and the model contract.

[Quick start](#try-the-service-with-a-scripted-model) · [Start the service](#start-the-service-with-your-model) · [Connect the SDK](#connect-the-sdk-and-request-a-report) · [Test](#test)

## Try the service with a scripted model

Run the smoke test from the repository root with Python 3.12+ and `uv` installed.

```sh
uv run --project services/ai-diagnostics --locked --no-dev python services/ai-diagnostics/benchmarks/replica_smoke.py
```

Expect two JSON records with `"passed": true` for one- and two-process
deployments. The local scripted model requires no provider account.

## Start the service with your model

Load a 32–128 character URL-safe `SYNC_DIAGNOSTICS_TOKEN` from your secrets
store into the service and client environments. Set
`SYNC_DIAGNOSTICS_MODEL` to a tool-capable model and
`SYNC_DIAGNOSTICS_MODEL_URL` to its Chat Completions base URL. If the provider
requires a key, set `SYNC_DIAGNOSTICS_MODEL_KEY_ENV` to the name of the
environment variable holding that key.

Start the service from the repository root.

```sh
uv run --project services/ai-diagnostics --locked --no-dev \
  uvicorn sync_diagnostics_service.app:from_env --factory --host 127.0.0.1 --port 8001
```

From another terminal, run `curl -fsS http://127.0.0.1:8001/healthz`.
Expect `{"status":"ok"}`. This checks the service process.

## Connect the SDK and request a report

In your application's Python environment, install the HTTP extra. With the
service running on loopback and `SYNC_DIAGNOSTICS_TOKEN` available here too,
submit one sample incident.

```sh
pip install 'offline-sync-sdk[http]'

python - <<'PYTHON'
import asyncio
import os

import httpx
from sync_sdk.diagnostics import Investigator, RemoteDiagnosticClient, capture_incident

async def main():
    async with httpx.AsyncClient(
        base_url="http://127.0.0.1:8001",
        headers={"Authorization": f"Bearer {os.environ['SYNC_DIAGNOSTICS_TOKEN']}"},
    ) as http:
        remote = RemoteDiagnosticClient(http, allow_http_loopback=True)
        incident = capture_incident(
            RuntimeError("Unexpected drop in sync throughput"),
            stage="gateway.apply",
            facts={"lock_wait_ms": 81},
        )
        report = await Investigator(remote=remote).investigate(incident)
        print(report.source, report.summary)
        if report.unavailable_reason:
            print(report.unavailable_reason)

asyncio.run(main())
PYTHON
```

A valid investigation reports `source="model"`. A fallback includes a reason
for why the model report was unavailable. For your application, keep the
dispatcher and HTTP client open across sync calls. Use HTTPS for remote
deployments and scope each evidence reader to its bearer credential.

## Test

Use the service lockfile to test changes.

```sh
uv run --project services/ai-diagnostics --locked pytest -q services/ai-diagnostics/tests
```

For changes to the SDK client or response contract, also run
`uv run --locked --all-extras pytest -q tests/test_remote_diagnostics.py`.
See the [implementation map](../../docs/implementation/README.md) for source paths.
