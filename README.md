# Sync SDK

**Simplicity for developers. Reliability for applications. Predictability for operators.**

Sync SDK is a Python library for applications that write through intermittent
connections. Save changes in a durable SQLite outbox, synchronize them with
your central database when connectivity returns, and keep a local copy of
the server records your application needs for offline reads.

[Try it locally](#try-it-locally) · [Build an integration](#add-sync-sdk-to-an-application) · [Understand failure behavior](#consistency-and-failure-behavior) · [Operate a deployment](docs/README.md#deploy-and-operate) · [Benchmarks](#performance-evidence)

> **Beta · Python 3.12+.** Version `0.4.0` upgrades device databases to schema
> 6 and adds opt-in acknowledged-payload compaction. Version `0.3.0` cannot
> reopen an upgraded device database. Back up the outbox and read the
> [upgrade and rollback notes](https://github.com/VivekReddy10-08-2004/sync-sdk/blob/v0.4.0/docs/release-engineering.md#schema-6-outbox-upgrade)
> before deploying.
> [Release documentation](https://github.com/VivekReddy10-08-2004/sync-sdk/tree/v0.4.0/docs)

## Install

```sh
pip install offline-sync-sdk
```

| I’m building… | Install |
| --- | --- |
| A device that connects over HTTP | `pip install 'offline-sync-sdk[http]'` |
| A FastAPI gateway for PostgreSQL | `pip install 'offline-sync-sdk[http,fastapi,postgres]'` |
| A FastAPI gateway for MySQL or MongoDB | Add `mysql` or `mongodb` in place of `postgres`. |
| An in-process example with two SQLite databases | `pip install 'offline-sync-sdk[sqlite]'` |

Add `config` for YAML or `observability` for OpenTelemetry. Native diagnostics
come with the base package. The optional AI service has its own install steps.

## Try it locally

Install the `sqlite` extra above and save this as `first_sync.py`. The script
uses separate temporary files for the device and the gateway. It queues a task,
runs one sync cycle, and reads the server-derived result from the device.

```python
import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import Column, Integer, MetaData, String, Table
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from sync_sdk import SQLiteStore, SyncClient
from sync_sdk.adapters.direct import DirectTransport
from sync_sdk.adapters.sqlalchemy_config import SQLAlchemyConfig


async def main():
    tasks = Table(
        "tasks", MetaData(),
        Column("id", Integer, primary_key=True),
        Column("title", String(200), nullable=False),
    )
    config = SQLAlchemyConfig()
    config.register_table("tasks", tasks, fields={"title": "title"})

    with TemporaryDirectory() as directory:
        root = Path(directory)
        engine = create_async_engine(f"sqlite+aiosqlite:///{root / 'server.db'}")
        try:
            await config.create_tables(engine)
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            gateway = config.build(sessions)
            with SQLiteStore(root / "device.db", client_id="device-1") as store:
                sync = SyncClient(store, transport=DirectTransport(gateway))
                sync.enqueue(
                    entity="tasks",
                    entity_id="1",
                    operation="create",
                    payload={"title": "Call the customer"},
                    base_version=0,
                )
                await sync.sync_once()
                print(store.get_record("tasks", "1"))
        finally:
            await engine.dispose()


asyncio.run(main())
```

Run `python first_sync.py`. Expected output:

```text
{'payload': {'title': 'Call the customer'}, 'version': 1}
```

The [complete repository example](examples/pluggable_tasks.py) also shows how
to keep a private database field out of the device projection.

## Add Sync SDK to an application

1. **On the server**, register the entities and fields you want to share,
   initialize the adapter’s metadata, and build a `SyncGateway`. For HTTP,
   mount its routes behind your authentication and authorization.
   [Gateway setup](docs/deployment.md#host-integration) · [Schemas and adapters](docs/approach_architecture.md)
2. **On the device**, open a persistent `SQLiteStore` with a stable client ID
   and give `SyncClient` an `HTTPTransport` backed by a long-lived
   `httpx.AsyncClient`. When the gateway is in the same process, use
   `DirectTransport`. [Worker and storage lifecycle](docs/scheduling.md#continuous-worker-and-asynchronous-enqueue)
3. **In your application**, queue writes with `await sync.enqueue_async(...)`
   in async handlers. Keep one sync worker per device database, or call
   `sync_once()` when the host schedules synchronization itself.

### Choose a gateway database

| Database | Where it fits |
| --- | --- |
| PostgreSQL | Recommended starting point for production. Supports optional snapshot recovery. |
| MySQL | Existing MySQL deployments using a transactional engine. |
| MongoDB | Document applications with a replica set and multi-document transactions. |
| SQLite | Local development and small gateways in addition to its role as device storage. |

[Adapter contracts](docs/approach_architecture.md#rules-every-storage-adapter-must-follow) · [MongoDB requirements](docs/mongodb.md)

## How it works

```mermaid
flowchart LR
    app["Host application"] -->|"Durable enqueue"| outbox[("Device SQLite outbox")]
    outbox -->|"Wake on commit"| worker["SyncClient worker"]
    worker <-->|"Push and pull"| gateway["SyncGateway"]
    gateway <--> database[("Central database")]
    worker -->|"Apply records and cursor atomically"| replica[("Device SQLite replica")]
    replica -->|"Read server-derived state"| app
```

Sync requires the host, client, device SQLite file, gateway, central database
adapter, and either direct or HTTP transport. A direct gateway can run inside
the host process. [Detailed architecture and recovery diagrams](docs/approach_architecture.md#component-boundaries)

### Event-driven sync worker

Start `sync.run(poll_interval=1)` as a task during startup. A successful
durable enqueue wakes it immediately. Polling still checks for remote changes
and acts as a fallback. The worker atomically claims eligible mutations,
honors dependencies and persisted retry deadlines, and limits HTTP batches by
count and serialized bytes. At shutdown, cancel and await the worker before
closing its HTTP client and SQLite store.
[Async startup and shutdown example](docs/scheduling.md#continuous-worker-and-asynchronous-enqueue)
· [Batch limits and quarantine](docs/scheduling.md#http-batch-limits)

## Consistency and failure behavior

| Situation | What you can rely on |
| --- | --- |
| Device is offline | A successful file-backed enqueue has committed locally. The replica returns the last pulled server state. Keep a host-side optimistic view if you need to show pending writes immediately. |
| A response goes missing | The client retries eligible work with the original mutation ID. The gateway stores the mutation result in the same transaction as the business write and its feed entry, so a replay can return the saved result. |
| One mutation cannot proceed | Oversized or uncertain entries can be held durably. Their dependents wait, and unrelated eligible mutations can continue. Conflicts and rejections are recorded outcomes for the application to resolve. |
| The device is interrupted while pulling | The applied changes and pull cursor commit together in SQLite. |
| The server history changes after a restore | The device pauses when it detects an epoch or history mismatch. With PostgreSQL snapshot recovery enabled, it stages and verifies a replacement replica and preserves pending intent and uncertain outcomes. |

The transport classifies communication errors. `SyncClient` owns durable
retry scheduling, including bounded waits for applicable `Retry-After`
responses. Ordering is scoped to the feed or partition.
[Sync contracts](docs/contracts.md) · [Recovery runbook](docs/restores.md#restore-procedure)

## Optional components

| Use when you need… | Start here |
| --- | --- |
| Tenant-partitioned feeds and scoped admission | <a id="tenant-partitioned-sync"></a>[Tenant provisioning](docs/partitioning.md#provision-a-tenant-and-mount-the-gateway) · [Runnable example](examples/tenant_gateway.py) |
| Configuration outside Python code | <a id="declarative-yaml"></a>[Declarative YAML](docs/configuration.md) · [Example configuration](examples/configuration/client.yaml) |
| Events in a Kafka topic | [Set up the Kafka relay](docs/events.md#set-it-up) |
| Detection of changes made directly to registered SQL tables | [External-write capture](docs/approach_architecture.md#capture-writes-made-outside-the-gateway) polls projections. Changes between scans can collapse into one. |
| Device recovery after a PostgreSQL restore | <a id="postgresql-snapshot-recovery"></a>[PostgreSQL snapshot recovery](docs/hybrid-recovery.md#recover-a-device) |
| Live health and performance visibility | [Observability](#observability) and [health routes](docs/operations.md) |
| Model-assisted root-cause investigation | [Optional AI diagnostics service](#optional-ai-diagnostics-service) |
| Less acknowledged payload data on the device | [Schema 6 retention and compaction](docs/retention.md) in the development checkout |

## Security and host responsibilities

| Area | SDK safeguards | What the host must configure |
| --- | --- | --- |
| Identity and access | Partitioned routes require a trusted `SyncContext` and check the requested partition and layout. | Authenticate and authorize the full router. Derive `SyncContext` from verified identity. Grant a scope only if the caller may read its complete feed and snapshot projection. Apply domain-specific permissions in the host. |
| Transport and ingress | SDK HTTP clients refuse redirects. The gateway bounds request bodies and mutation counts and omits raw input from validation errors. | Use certificate-verifying HTTPS, keep secrets out of logs, and set ingress deadlines and rate limits. |
| Data and infrastructure | New SQLite database and ownership files have restrictive POSIX permissions. The database stores plaintext. | Use a private directory, review existing file permissions, and protect sidecars and backups. Configure encryption where required, least-privilege database roles, and Kafka ACLs. |
| Diagnostics | The SDK sanitizes incidents and validates citations. The AI service uses scoped bearer tokens and bounded, read-only tools. | Separate service and model credentials, restrict egress to approved destinations, and supply sanitized evidence and report destinations scoped to each caller. |

Apply these controls before exposing the reference gateway remotely. See the
[security policy](SECURITY.md#application-responsibilities) and
[verified controls](docs/sync-sdk-security-hardening.md).

## Observability

Use the `observability` extra to export metrics and traces. Watch queue depth,
dispatch and gateway latency, retries, and admission rejections. Scrape or
export them to Grafana or SigNoz using the
[observability guide](docs/observability.md).

[Grafana benchmark capture](#grafana-dispatch-benchmark) · [Import the live telemetry dashboard](docs/observability.md#connect-to-grafana)

## Native diagnostics

Local playbooks are included in the base SDK. Applications choose when to
capture incidents. Run this example to see the report for a simulated
database epoch change:

```sh
pip install offline-sync-sdk

python - <<'PYTHON'
import asyncio
from sync_sdk import RecoveryRequired
from sync_sdk.diagnostics import Investigator, capture_incident

incident = capture_incident(RecoveryRequired("epoch_changed"), stage="client.sync")
report = asyncio.run(Investigator().investigate(incident))
print(report.source, report.playbook_id)
PYTHON
```

Expected output: `playbook history-diverged`. In an application, use
`DiagnosticDispatcher` and `capture_incidents()` to produce reports in the
background while preserving the original exception. Inspect queue counts,
blocked prerequisites, and quarantine reasons with `store.summary()`,
`store.blocked()`, and `store.diagnostics()`.
[Application wiring and privacy](docs/diagnostics.md#quick-start)

## Optional AI diagnostics service

The service investigates incidents outside the sync write path. Local
playbooks handle known failures. An opted-in LangChain agent can gather
scoped, read-only evidence for unknown or ambiguous incidents. The SDK
validates the report and falls back to native diagnostics if needed.

### Try the service with a scripted model

With `uv` installed, run the test from the repository root. If you installed
from PyPI and need the source, clone the matching release first.

```sh
git clone --branch v0.4.0 --depth 1 https://github.com/VivekReddy10-08-2004/sync-sdk.git
cd sync-sdk
```

The test starts one and two local service processes.

```sh
uv run --project services/ai-diagnostics --locked --no-dev \
  python services/ai-diagnostics/benchmarks/replica_smoke.py
```

Expect two JSON records with `"passed": true`, showing agent reports and
fallbacks during request bursts. This test uses a local model fixture and
works without provider credentials.

### Start the service with your model

Use a Chat Completions endpoint and a model that supports tool calls. Load
a high-entropy `SYNC_DIAGNOSTICS_TOKEN` into the service and client
environments from your secrets store. Use the same bearer token on both
sides. Run from the source checkout and replace the model and URL below:

```sh
export SYNC_DIAGNOSTICS_MODEL='your-tool-capable-model'
export SYNC_DIAGNOSTICS_MODEL_URL='https://your-model-provider.example/v1'
# If your provider requires a key, load MODEL_API_KEY through your secrets store.
# export SYNC_DIAGNOSTICS_MODEL_KEY_ENV=MODEL_API_KEY

uv sync --project services/ai-diagnostics --locked --no-dev
uv run --project services/ai-diagnostics --locked --no-dev \
  uvicorn sync_diagnostics_service.app:from_env --factory --host 127.0.0.1 --port 8001
```

From another terminal, run `curl -fsS http://127.0.0.1:8001/healthz`. Expect
`{"status":"ok"}`. This checks the service process. For Docker, approved
model destinations, or custom evidence readers, see the
[service deployment guide](docs/sync-sdk-ai-diagnostics-orchestration.md#start-the-separate-service).

### Connect the SDK and request a report

In your application's Python environment, install the HTTP extra. With the
service running on loopback and `SYNC_DIAGNOSTICS_TOKEN` available here too,
submit one sample incident:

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
[Production SDK wiring](docs/sync-sdk-ai-diagnostics-orchestration.md#enable-the-sdk-integration)
· [Embedded model option](docs/diagnostics.md#bring-your-own-model)
· [Read-only evidence tools](docs/sync-sdk-ai-diagnostics-orchestration.md#read-only-tools)

## Performance evidence

These measurements come from separate local and hosted workloads. The
[candidate results for `f41e079`](docs/qualification-evidence.md#integrated-candidate-f41e079)
identify the development build and its delivery status. Worker latency
measures scheduling after durable commit with a scripted transport.

| Environment | Workload | Result |
| --- | --- | --- |
| Local, earlier dispatch and batching follow-up | Enqueue 20,000 mutations | 28.54 s · 701 mutations/s · seven SQL statements per mutation |
| Local, candidate | Idle, concurrent, sustained, and interrupted worker dispatch | See the [Grafana capture and percentile table](#grafana-dispatch-benchmark). |
| Local | One dispatch claim with 4,000 independent queued mutations | Median 369.82 ms → 218.27 ms, peak traced Python allocation 21.28 MiB → 4.53 MiB with metadata-first selection |
| Local | 100,000 repeated edits with 1 KiB target payloads | Compaction removed all 119,877,790 bytes of eligible acknowledged payload. The DB plus WAL stayed about the same size in this case. |
| Hosted GitHub Actions | 30-minute PostgreSQL recovery soak | 180,800 committed writes, three recoveries including initialization, five passing audits |
| Hosted GitHub Actions, earlier adapter trials | One vs. four partitions | Median throughput rose from 273 to 390 mutations/s on PostgreSQL, 252 to 358 on MySQL, and 354 to 465 on MongoDB. [Workload and audits](docs/releases/distributed-scalability.md#scalability-benchmark) |
| Hosted GitHub Actions, candidate | Six AI diagnostics requests with a scripted model | One replica returned one investigation and five overload fallbacks in 268 ms. Two replicas returned two investigations and four fallbacks in 230 ms. Local enqueue passed both checks. [Workload and artifact](docs/qualification-evidence.md#candidate-diagnostics-admission) |

Enqueue, dispatch, and recovery latency depend on device storage, backlog,
adapter, and network. Size the outbox and measure your reconnect workload on
target hardware. Compaction retains acknowledgment evidence and the local
replica. Plan capacity for both, and for server history.
[Find a benchmark by workload](docs/benchmarks.md#choose-a-benchmark) · [Operating limits](docs/operations.md#current-limits) · [Earlier benchmark charts](docs/assets/sqlite-worker-qualification.svg)

### Grafana dispatch benchmark

Fresh local run on development candidate `f41e079`. Timings start at the
durable SQLite enqueue commit and end at entry to the first successful
scripted transport push. The interruption scenario includes retry waiting.

![Grafana bars and table showing p50, p95, and p99 dispatch latency across four workloads](https://raw.githubusercontent.com/VivekReddy10-08-2004/sync-sdk/v0.4.0/docs/assets/grafana-dispatch-benchmarks.png)

| Workload | p50 | p95 | p99 | Acknowledged | Pending at end |
| --- | ---: | ---: | ---: | ---: | ---: |
| Idle | 3.88 ms | 5.58 ms | 8.46 ms | 24 | 0 |
| Concurrent producers | 22.98 ms | 34.99 ms | 39.56 ms | 160 | 0 |
| Sustained with compaction | 6.32 ms | 16.93 ms | 21.34 ms | 2,000 | 0 |
| Scripted interruption | 247.39 ms | 261.97 ms | 265.78 ms | 48 | 0 |

The idle median was under 5 ms in this run. Its p95 was 5.58 ms, and every
workload drained its queue. [Environment and reproduction](docs/observability.md#grafana-dispatch-benchmark) · [Earlier polling comparison](docs/qualification-evidence.md#event-driven-sync-worker)

## Test and develop

```sh
uv sync --locked --group dev --all-extras
uv run pytest -q
```

Use the [documentation index](docs/README.md) to find integration, reliability,
and operations guides. For a source checkout, see the
[contribution workflow](CONTRIBUTING.md), [live integration tests](TESTING.md),
and [release qualification](docs/sync-sdk-release-qualification.md). Report
vulnerabilities privately. [Security policy](SECURITY.md)

[MIT License](LICENSE)
