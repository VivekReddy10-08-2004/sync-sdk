# Sync SDK

Send changes made offline to a central database, retry safely after connection
failures, and pull server changes back to the device.

> **Beta:** Core durability and database guarantees are tested. Public APIs may
> change before version 1.0.

This guide covers `offline-sync-sdk 0.3.0`, including its examples and
performance measurements. See the [upgrade guide](https://github.com/VivekReddy10-08-2004/sync-sdk/blob/v0.3.0/docs/release-engineering.md#upgrading-from-020)
before moving a `0.2.0` deployment to this release.
Run repository examples from a matching source checkout.

Your application chooses the records, fields, database, authentication, and access
rules. Sync SDK supplies the durable device outbox, synchronization loop, gateway,
conflict checks, and database adapters.

[Quick start](#try-it-locally) · [Installation](#install) · [Feature guides](docs/README.md) · [Security](#security-and-host-responsibilities) · [Diagnostics](#native-diagnostics) · [AI setup](#optional-ai-diagnostics-service) · [Deployment](docs/deployment.md) · [Benchmarks](#performance-evidence) · [Technical submission](docs/sync-sdk-release-qualification.md)

## Install

Python 3.12 or newer is required. Install the SDK into your application's
Python environment:

```sh
pip install offline-sync-sdk
```

Choose only the extras your integration needs:

| Use case | Install command |
| --- | --- |
| Device connecting over HTTP | `pip install 'offline-sync-sdk[http]'` |
| FastAPI gateway with PostgreSQL | `pip install 'offline-sync-sdk[http,fastapi,postgres]'` |
| FastAPI gateway with MySQL or MongoDB | `pip install 'offline-sync-sdk[http,fastapi,mysql]'` or `pip install 'offline-sync-sdk[http,fastapi,mongodb]'` |
| SQLite gateway for local development | `pip install 'offline-sync-sdk[http,fastapi,sqlite]'` |
| YAML configuration or OpenTelemetry | Add `config` or `observability` to the extras you already use. [YAML](#declarative-yaml) · [Observability](#observability) |

[Native diagnostics](#native-diagnostics) use the base package. The SDK side
of AI diagnostics uses the `http` extra. The [LangChain service](#optional-ai-diagnostics-service)
runs from a source checkout or a container.

## Try it locally

With Python 3.12+ and `uv` installed, clone the release and run the SQLite
example:

```sh
git clone --branch v0.3.0 --depth 1 https://github.com/VivekReddy10-08-2004/sync-sdk.git
cd sync-sdk
uv run --locked --extra sqlite python examples/pluggable_tasks.py
```

The first line of output shows the synced record on the device:

```text
{'payload': {'title': "My application's task"}, 'version': 1}
```

The second line shows the server row, including a field that stays on the
server. The example cleans up both SQLite databases.
[Example source](examples/pluggable_tasks.py)

For your own application, [register your records and mount a gateway](#add-sync-sdk-to-an-application),
then [run the device worker](#event-driven-sync-worker). For contributor setup,
use [Test and develop](#test-and-develop).

## What’s new in 0.3.0

| Feature | How to use it |
| --- | --- |
| Event-driven sync and indexed SQLite enqueue | Run `SyncClient.run()` and enqueue through that client. A durable commit wakes the worker. The outbox index accelerates record-ID dependency lookups. [Example](#event-driven-sync-worker) · [Scheduling guide](docs/scheduling.md) |
| Atomic dispatch and byte-aware HTTP batches | SQLite claims mutations before sending, so cancellation and dispatch cannot both succeed. HTTP batching limits serialized bytes as well as count. Oversized mutations enter durable quarantine while unrelated work continues. [Batch limits and resolution](docs/scheduling.md#http-batch-limits) |
| Declarative configuration | Load strict versioned YAML and build a client or gateway using host-owned bindings. [Example](#declarative-yaml) · [Configuration guide](docs/configuration.md) |
| Tenant-partitioned feeds | Provision tenants explicitly and mount the gateway with a host-authenticated `SyncContext`. [Example](#tenant-partitioned-sync) · [Partitioning guide](docs/partitioning.md) |
| PostgreSQL snapshot recovery | Enable a stable snapshot projection, then recover a stopped device after a restore and epoch rotation. [Example](#postgresql-snapshot-recovery) · [Recovery guide](docs/hybrid-recovery.md) |
| Optional Kafka relay | Publish committed changes to Kafka. Durable checkpoints and lease fencing are available with coordinated relay storage. [Relay setup](docs/events.md#set-it-up) |
| Native diagnostics and optional AI investigation | Inspect the outbox, explain known failures with local playbooks, and opt in to read-only LangChain investigations. [Native setup](#native-diagnostics) · [AI setup](#optional-ai-diagnostics-service) |
| Security hardening | Configure host authentication and authorization. The SDK provides tenant scope checks, request limits, and restrictive permissions for new SQLite files. [Security responsibilities](#security-and-host-responsibilities) · [Verified controls](docs/sync-sdk-security-hardening.md) |

See the [benchmark results](#performance-evidence) for SQLite enqueue, worker
dispatch, PostgreSQL recovery, and diagnostics admission.

## Integration overview

| Part | What you add |
| --- | --- |
| Server | [Register records, initialize storage, and mount sync routes](#add-sync-sdk-to-an-application). |
| Device | [Open the store, create the client, and enqueue changes](#4-queue-and-synchronize-device-changes). |
| Worker | [Start a continuous worker](#event-driven-sync-worker) or call `sync_once()` for one bounded cycle. |

## How it works

The sync path connects a durable device outbox to a commit-ordered server
feed. [Recovery](#postgresql-snapshot-recovery) and
[diagnostics](#optional-ai-diagnostics-service) have separate paths below.

```mermaid
flowchart TB
    subgraph device["Device · SQLite-backed SyncClient"]
        app["Host application"]
        outbox[("SQLite outbox<br/>durable intent · stable mutation IDs")]
        worker["SyncClient worker<br/>commit wakeups · polling · persisted retry deadlines"]
        claim["Atomic SQLite dispatch claim<br/>dependencies · priority · fairness · not-before<br/>count and serialized HTTP bytes"]
        hold[("Outbox quarantine<br/>oversized · operator-held · recovery-uncertain")]
        apply["Validate pull page<br/>one SQLite transaction for changes and cursor"]
        replica[("SQLite local replica<br/>server-derived records · cursor · epoch")]

        app -->|"enqueue and commit"| outbox
        outbox -->|"wake after commit"| worker
        worker --> claim
        outbox -->|"select and mark in one write transaction"| claim
        claim -->|"hold oversized item"| hold
        worker -->|"pull page"| apply
        apply --> replica
        replica -->|"read server-derived state"| app
    end

    http["HTTPTransport<br/>requests · responses · error classification"]

    subgraph host["Gateway · host application"]
        auth["Host authentication and authorization<br/>derive trusted tenant context"]
        gateway["SyncGateway<br/>scope enforcement · admission · replay"]
        auth --> gateway
    end

    subgraph database["Authoritative storage · PostgreSQL, MySQL, SQLite, MongoDB"]
        tx["One gateway write transaction"]
        records[("Business records and versions")]
        ledger[("Mutation identity and saved results")]
        feed[("Commit-ordered change feed<br/>per-partition clock when enabled")]
        tx --> records
        tx --> ledger
        tx --> feed
    end

    claim -->|"commit claim before sending"| worker
    worker <-->|"push claimed batches · pull after cursor"| http
    http <-->|"bounded HTTP requests"| auth
    worker -.->|"in-process DirectTransport"| gateway
    gateway --> tx
    feed -->|"committed pages"| gateway

    records -.->|"poll registered SQL fields"| capture["Optional external-write capture"]
    capture -.->|"publish detected differences"| feed
    feed -.->|"read committed pages"| relay["Optional relay<br/>checkpoint · lease fencing"]
    relay -.-> kafka["Kafka broker"]
```

- **Schedule and claim.** Dependencies and same-record ordering determine
  eligibility, while the scheduling policy governs priority, fairness, and
  deferral. SQLite takes a write lock before selection and records the
  claim before network I/O. Cancellation participates in the same write-lock
  ordering. [Scheduling and atomic claims](docs/scheduling.md#hold-release-and-cancel)
- **Send and resolve.** HTTP batches honor both mutation count and exact
  serialized body size. HTTP 413 can trigger smaller retries with the same
  IDs. SQLite can quarantine an oversized item, an operator-identified
  failure, or an uncertain recovery item. Gateway conflicts and rejections
  are saved results. Unrelated eligible work can continue past a hold.
  [HTTP limits and quarantine](docs/scheduling.md#http-batch-limits)
- **Apply and read.** The client validates pull order, scope, and history,
  then commits records, deletes, and cursor advancement together. The local
  view comes from the server feed. Applications can maintain their own
  optimistic view for pending edits. [Device contracts](docs/contracts.md#device-side-contracts)
- **Capture external writes.** The SQL worker polls registered projections
  and appends differences when it observes them. Multiple writes between
  scans can collapse into one change. Gateway writes create their feed
  entries in the same transaction as the business change.
  [Outside-write capture](docs/approach_architecture.md#capture-writes-made-outside-the-gateway)

The [architecture guide](docs/approach_architecture.md#component-boundaries)
maps these paths to code and documents ownership and configuration.

## Add Sync SDK to an application

The following path uses PostgreSQL or another SQLAlchemy-supported backend. See
the [MongoDB guide](docs/mongodb.md)
for document collection mapping.

### 1. Register records and fields

Use a new SQLAlchemy table or one your application already owns:

```python
from sqlalchemy import Column, Integer, MetaData, String, Table
from sync_sdk.adapters.sqlalchemy_config import SQLAlchemyConfig

metadata = MetaData()
tasks = Table(
    "my_tasks",
    metadata,
    Column("id", Integer, primary_key=True),
    Column("title", String(200), nullable=False),
    Column("private_note", String(200), server_default="private"),
)

config = SQLAlchemyConfig()
task_binding = config.register_table(
    "tasks",
    tasks,
    fields={"title": "title"},
)
```

`tasks` is the name sent over sync, while `my_tasks` is the database table.
Only `title` is synchronized; `private_note` stays on the server. If `fields` is
omitted, every non-key column is included.

### 2. Initialize storage and build the gateway

```python
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

engine = create_async_engine("postgresql+asyncpg://user:pass@localhost/app")
sessions = async_sessionmaker(engine, expire_on_commit=False)

await config.create_tables(engine)
gateway = config.build(sessions)
```

`create_tables()` creates registered tables that are missing and the SDK tracking
tables. It does not alter existing tables. Use application migrations for schema
changes. If the application already creates its business tables, initialize only
the SDK metadata:

```python
from sync_sdk.adapters.sqlalchemy import initialize_sync_metadata

await initialize_sync_metadata(engine)
```

Run initialization once before starting sync workers.

### 3. Mount the gateway routes

```python
from fastapi import FastAPI
from sync_sdk.integrations.fastapi import create_sync_router

app = FastAPI()
app.include_router(create_sync_router(lambda: gateway, prefix="/v1/sync"))
```

The example mounts a single-scope router. The host must authenticate and authorize
remote callers for the entire feed in that scope. Use the
[partitioned gateway pattern](docs/deployment.md#host-integration) when a host
serves multiple tenants.

### 4. Queue and synchronize device changes

```python
import httpx
from sync_sdk import SQLiteStore, SyncClient
from sync_sdk.adapters.http import HTTPTransport

with SQLiteStore("device.db", client_id="device-1") as local:
    async with httpx.AsyncClient(
        base_url="https://api.example.com",
        timeout=10,
    ) as http:
        sync = SyncClient(local, transport=HTTPTransport(http))
        sync.enqueue(
            entity="tasks",
            entity_id="1",
            operation="create",
            payload={"title": "Offline edit"},
            base_version=0,
        )
        report = await sync.sync_once()
        print(report, local.results())
```

Call `enqueue()` once for every application change. Do not enqueue the same logical
change again after a send failure; the pending mutation keeps its stable ID and is
retried safely.

`sync_once()` performs a bounded amount of push and pull work. For interactive
applications, keep the store and HTTP client open and run the continuous worker.

## Event-driven sync worker

Start one worker in the host's startup code and cancel it during shutdown,
before closing its HTTP client and SQLite store. Here `sync` is the client from
the integration example.

```python
import asyncio
from contextlib import suppress

worker = asyncio.create_task(sync.run(poll_interval=1))
try:
    await sync.enqueue_async(
        entity="tasks",
        entity_id="2",
        operation="create",
        payload={"title": "Write to the outbox first"},
    )
    await wait_for_application_shutdown()  # Your application's lifetime hook.
finally:
    worker.cancel()
    with suppress(asyncio.CancelledError):
        await worker
```

```mermaid
sequenceDiagram
    participant App as Application
    participant Client as SyncClient
    participant DB as SQLite worker
    participant Sync as Sync loop
    App->>Client: await enqueue_async(...)
    Client->>DB: Enqueue mutation
    DB->>DB: Commit durable outbox write
    DB-->>Sync: Notify the worker
    Client-->>App: Return locally committed mutation
    Sync->>DB: Select eligible work and record dispatch
    Sync->>Sync: Push and pull within batch limits
```

`enqueue_async()` waits for local persistence. Network I/O runs in the sync task.
The worker coalesces notifications, polls for remote changes, and respects saved
retry deadlines. See [outbox scheduling](docs/scheduling.md).

Reopen the same SQLite file with the same client ID after a restart. Use one sync
worker per local file, on the thread that opened it. `DirectTransport(gateway)` can
replace HTTP when the client and gateway run in the same process.

## Declarative YAML

From the development checkout, run `uv sync --locked --extra config`.
The [example YAML](examples/configuration/client.yaml) binds a device outbox
and declares an inferred relationship between orders and customers:

```yaml
version: 1
client:
  sqlite_path: ./device.db
  batch_size: 50
entities:
  - name: customer
    client: {}
  - name: order
    client:
      foreign_keys:
        - fields: [customer_id]
          entity: customer
          target_fields: [id]
```

```python
from sync_sdk.configuration import build_client, load_config

config = load_config("examples/configuration/client.yaml")
client = build_client(config, client_id="device-1", transport=transport)
```

The host supplies `transport` and owns the lifetime of the returned client's
store. Use the [configuration guide](docs/configuration.md) for gateway bindings,
validation rules, and the editor schema.

## Tenant-partitioned sync

```sh
uv sync --locked --group dev --all-extras
uv run --locked python examples/tenant_gateway.py
```

The example provisions two tenants, syncs a task for each, and reads each
tenant's scoped record. In your application, derive `SyncContext` from a verified
identity and bind each device database to its tenant. See the
[tenant setup and admission limits](docs/partitioning.md).

## PostgreSQL snapshot recovery

Opt in on the server with `config.build(sessions, snapshot_projection="tasks-v1")`.
After a database restore, rotate the gateway epoch before resuming traffic.
When the device reaches `RecoveryRequired`, preserve its SQLite file and recover
with the same projection:

```python
from sync_sdk import RecoveryRequired

try:
    await sync.sync_once()
except RecoveryRequired:
    await sync.recover(projection="tasks-v1")
    await sync.reconcile_uncertain()
```

```mermaid
flowchart LR
    check["Validate epoch and checkpoint"] -->|"Divergence detected"| stop["Persist RecoveryRequired<br/>pause normal sync"]
    stop --> stage["Stage and verify scoped<br/>PostgreSQL snapshot"]
    stage --> promote["Atomically promote replica,<br/>epoch and cursor in SQLite"]
    promote -->|"Check held writes"| history["Check authoritative mutation history<br/>and the recovered local effect"]
    history -->|"Outcome proven"| settle["Settle the held mutation"]
    history -->|"Outcome remains uncertain"| hold["Preserve hold for operator review"]
```

Recovery preserves queued intent. An applied result is reconciled only when its
identity matches and the recovered replica verifies its effect. If history is
missing after a restore, the outcome can remain uncertain. See the
[PostgreSQL recovery guide](docs/hybrid-recovery.md) and
[restore runbook](docs/restores.md).

## Consistency and failure behavior

| Behavior | Guarantee |
| --- | --- |
| Local enqueue | The mutation commits to SQLite before `enqueue()` returns. |
| Lost response | The mutation remains pending and replays with the same ID. |
| Duplicate ID | Stored results prevent duplicate application. |
| Gateway batch | Data and sync metadata commit or roll back together. |
| Feed order | Sequences are strictly increasing and commit-ordered. |
| Device checkpoint | Pulled records, deletes, and the cursor commit together. |

`base_version` is the last server version known by the application. A different
server version returns `conflict`; omitting `base_version` skips the default
version check. Results are `applied`, `conflict`, or `rejected`. The latter two are
acknowledged and require the application to create a new mutation after resolving
the problem.

The HTTP transport classifies connection failures and HTTP 408/429 and 5xx
responses. `SyncClient` persists retry deadlines using exponential backoff and
jitter. `Retry-After` can extend the wait within configured bounds. Other
responses may require application action or recovery.

The local record view contains changes pulled from the server. `enqueue()` does
not apply an optimistic update to that view; applications that need immediate
local UI changes should maintain their own local state.

## Capture writes made directly to SQL

The optional SQL change-capture worker detects committed inserts, updates, and
deletes made outside the gateway, including selected trigger effects and cascading
deletes:

```python
import asyncio

capture = config.build_change_capture(sessions)
await capture.capture_once()  # establish a baseline; existing rows are not emitted
capture_task = asyncio.create_task(capture.run(interval=1.0))
```

The worker polls the selected fields of every registered table. Multiple writes to
one row between scans appear as one final-state change. Large or high-write tables
may need a native transaction-log CDC adapter instead. MongoDB direct writes are
not captured by this SQL worker.

## Choose a gateway database

| Backend | Recommended use | Requirement |
| --- | --- | --- |
| PostgreSQL | Production default | Row locking and transactions |
| MySQL | Existing MySQL deployments | Transactional engine |
| MongoDB | Document applications | Multi-document transactions on a replica set. Qualification uses a three-member replica set. |
| SQLite | Development and small gateways | One local file |

Every adapter implements the same gateway contract. SQL and MongoDB adapters
serialize sequence allocation so a cursor cannot skip a late-committing change.
This favors correctness over maximum concurrent write throughput.

## Performance evidence

![Two local benchmark charts showing lower total SQLite enqueue time with indexed lookup and lower p95 commit-to-dispatch latency with event-driven worker notifications. Both vertical axes are logarithmic.](https://raw.githubusercontent.com/VivekReddy10-08-2004/sync-sdk/9d591baf9328a514160b6410fc55d9b9697a6415/docs/assets/sqlite-worker-qualification.svg)

### SQLite enqueue and worker latency · local

At **20,000 mutations**, durable enqueue took **1,271.31 s** before indexing,
**28.33 s** with indexed record-ID lookups, and **28.54 s** in the follow-up
after atomic dispatch and byte-aware batching. The follow-up sustained **701
mutations/s**. All three runs averaged seven SQL statements per mutation and
kept WAL and full synchronous commits.

Worker latency is measured from the SQLite commit to successful entry into the
transport's push method. Each workload used three local trials, a scripted
link, and a one-second fallback poll interval.

| Workload | Polling p50 / p95 / p99 (ms) | Event-driven follow-up p50 / p95 / p99 (ms) |
| --- | ---: | ---: |
| Idle | 979.38 / 1,001.90 / 1,002.73 | 3.39 / 7.29 / 10.76 |
| Concurrent producers | 969.29 / 981.19 / 984.24 | 17.49 / 29.82 / 32.84 |
| Sustained producers | 2,756.56 / 5,036.07 / 5,335.34 | 7.60 / 14.31 / 20.53 |
| Scripted interruption | 251.24 / 1,265.12 / 1,272.41 | 248.19 / 260.06 / 262.60 |

The chart above shows the earlier indexing and worker runs. In the follow-up,
idle median latency fell below 5 ms. The idle p95 and p99 include durable
dispatch preparation and remain above 5 ms. All worker trials acknowledged
every accepted mutation. Interruption samples include retry backoff.
[Workloads and evidence](docs/qualification-evidence.md#dispatch-claim-and-byte-batching-follow-up)

```sh
uv run --locked python benchmarks/enqueue_scaling.py 20000
uv run --locked python benchmarks/worker_dispatch.py --label event-driven
```

### Recovery, partitioning, and diagnostics · hosted runners

| Workload | Result |
| --- | --- |
| 30-minute PostgreSQL recovery soak | 180,800 committed writes, three snapshot recoveries, five passing correctness audits, and zero retries. [Workflow evidence](https://github.com/VivekReddy10-08-2004/sync-sdk/actions/runs/47948522998/job/147080202491) |
| Single- vs. four-partition adapter trials | Median throughput rose from 273 to 390 mutations/s on PostgreSQL, 252 to 358 on MySQL, and 354 to 465 on MongoDB. All 18 correctness audits passed. [Distributed scalability report](docs/releases/distributed-scalability.md) |
| Six-request diagnostics burst with a scripted model | One replica completed the burst in 244 ms with one investigation and five fallbacks. Two replicas completed it in 212 ms with two investigations and four fallbacks. Local SDK enqueue succeeded in both cases. [CI evidence](https://github.com/VivekReddy10-08-2004/sync-sdk/actions/runs/47958776805/artifacts/16122129238) |

These are workload-specific shared-runner results. The diagnostics burst
exercises admission and fallback with a fixture model. See the
[benchmark guide](docs/benchmarks.md) for adapter commands and the
[technical submission](docs/sync-sdk-release-qualification.md#verification)
for the tested commits and environments.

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

Send live performance metrics to Grafana with the
[dashboard and setup guide](docs/observability.md#connect-to-grafana), or
send telemetry to SigNoz.

![Grafana dashboard showing sync latency, queue depth, mutation outcomes, retries, and admission rejections](https://raw.githubusercontent.com/VivekReddy10-08-2004/sync-sdk/9d591baf9328a514160b6410fc55d9b9697a6415/docs/assets/grafana-performance-preview.png)

*Local test run with simulated connection interruptions and gateway admission limits.*

Install the `observability` extra and configure OpenTelemetry once at startup:

```python
from sync_sdk.adapters.opentelemetry import setup_signoz

monitoring = setup_signoz("my-sync-service")
sync = SyncClient(local, transport=transport, telemetry=monitoring.telemetry)
gateway = config.build(sessions, telemetry=monitoring.telemetry)
```

Set `OTEL_EXPORTER_OTLP_ENDPOINT` for the collector and call
`monitoring.shutdown()` during application shutdown. Monitoring failures do not
stop synchronization, and payloads or record identifiers are not used as metric
labels. See the
[observability guide](docs/observability.md)
for metrics, traces, SigNoz setup, and alert suggestions.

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

From the source checkout in [Try it locally](#try-it-locally), run the test
that starts one and two local service processes:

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

```mermaid
flowchart TB
    runtime["Sync client, gateway and runtime"]
    runtime -.-> otel["OpenTelemetry metrics and traces"]
    runtime -.-> health["Optional health routes<br/>startup · readiness · liveness"]
    runtime -.-> incident["Sanitized incident"]
    incident --> playbook["Local deterministic playbooks"]
    playbook -->|"Known failure"| report["Advisory report for developer"]
    playbook -.->|"Opt-in unknown or ambiguous incident"| service["Separate LangChain investigation service"]
    playbook -.->|"Unmatched without AI"| fallback["Native fallback"]
    service <--> evidence["Scoped read-only evidence"]
    service --> validate["SDK report and citation validation"]
    validate --> report
    service -.->|"Unavailable or invalid result"| fallback
    validate -.->|"Validation fails"| fallback
    fallback --> report
```

## Test and develop

Run the normal suite:

```sh
uv sync --locked --group dev --all-extras
uv run pytest -q
```

GitHub Actions runs the suite on Python 3.12, 3.13, and 3.14, builds and installs
the package, and verifies live PostgreSQL, MySQL, MongoDB, and Kafka. The
[testing guide](TESTING.md) lists commands, live test prerequisites, and
artifact locations.

The `app/` directory contains a [reference FastAPI gateway](docs/deployment.md#reference-application).
Run it on loopback for development. Apply the [host security controls](SECURITY.md)
before exposing sync routes remotely.

```sh
uv sync --locked --extra gateway
uv run --locked --extra gateway python -m app.migrate
uv run --locked --extra gateway uvicorn app.main:app --host 127.0.0.1
```

## Current scope

- Among the built-in adapters, only PostgreSQL provides opt-in snapshot
  recovery. MySQL, MongoDB, and SQLite support ordinary sync. See the
  [recovery support matrix](docs/hybrid-recovery.md#release-support-policy).
- Device reads return the last pulled server state. Pending writes are
  durable in the outbox, and they appear in the replica after synchronization.
  [Device contracts](docs/contracts.md#device-side-contracts)
- Schema 6 supports opt-in cleanup of eligible acknowledged SQLite payloads
  with `compact_acknowledged()`. Replica records, acknowledgment evidence,
  and server history continue to grow with the workload. Monitor local and
  server `storage_growth()` alongside free space. [Retention](docs/retention.md)
- The host application owns authentication, authorization, tenant isolation,
  database credentials, schema migrations, backups, and retention.
- Existing server rows are not emitted automatically. The first SQL capture scan
  records them as its baseline.
- SQL change capture scans registered tables; native transaction-log CDC is not
  included.
- MongoDB is the ready-to-use NoSQL adapter. Its gateway writes require
  multi-document transaction support.
- The SDK provides at-least-once delivery attempts with idempotent server
  processing; permanent validation or authorization errors require application
  handling.

For composite keys, linked tables, custom schemas, custom adapters, and metadata
tables, see the
[setup and adapter guide](docs/approach_architecture.md).

## Contributing and security

See [CONTRIBUTING.md](CONTRIBUTING.md)
for development setup and DCO sign-off. Report vulnerabilities privately through
the process in
[SECURITY.md](SECURITY.md).

## License

Sync SDK is available under the
[MIT License](LICENSE).
