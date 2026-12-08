# Sync SDK

Send changes made offline to a central database, retry safely after connection
failures, and pull server changes back to the device.

> **Beta:** Core durability and database guarantees are tested. Public APIs may
> change before version 1.0.

This guide covers the `offline-sync-sdk 0.3.0a1` alpha, including its
examples and performance measurements. The
[`0.2.0` stable release](https://pypi.org/project/offline-sync-sdk/0.2.0/)
has its own [release notes](https://github.com/VivekReddy10-08-2004/sync-sdk/releases/tag/v0.2.0).
Run repository examples from a matching source checkout.

Your application chooses the records, fields, database, authentication, and access
rules. Sync SDK supplies the durable device outbox, synchronization loop, gateway,
conflict checks, and database adapters.

[Quick start](#try-it-locally) · [Installation](#install) · [Feature guides](docs/README.md) · [Security](#security-and-host-responsibilities) · [Diagnostics](#native-diagnostics) · [AI setup](#optional-ai-diagnostics-service) · [Deployment](docs/deployment.md) · [Benchmarks](#performance-evidence) · [Technical submission](docs/sync-sdk-release-qualification.md)

## What’s new in 0.3.0a1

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

## Try it locally

Run the complete pipeline against temporary SQLite databases:

```sh
uv sync --locked --extra sqlite
uv run --locked --extra sqlite python examples/pluggable_tasks.py
```

The example registers a task table, queues one offline change, synchronizes it
through an in-process gateway, and prints the device and server records. It removes
its temporary files when finished. See the
[example source](examples/pluggable_tasks.py).

## Install

### PyPI packages

Pin the alpha explicitly when installing it from PyPI. For example, a
PostgreSQL gateway can use:

```sh
pip install 'offline-sync-sdk[http,fastapi,postgres]==0.3.0a1'
```

For the stable `0.2.0` release, choose the extras for your application:

```sh
# Recommended production gateway
pip install 'offline-sync-sdk[http,fastapi,postgres]==0.2.0'

# Other supported gateway databases
pip install 'offline-sync-sdk[http,fastapi,mysql]==0.2.0'
pip install 'offline-sync-sdk[http,fastapi,mongodb]==0.2.0'

# Local development or a small single-instance gateway
pip install 'offline-sync-sdk[http,fastapi,sqlite]==0.2.0'

# Optional OpenTelemetry support
pip install 'offline-sync-sdk[http,fastapi,postgres,observability]==0.2.0'
```

Python 3.12 or newer is required. The device outbox uses Python's built-in SQLite
support. You provide the gateway database connection and credentials.

### Development checkout

Run these commands from the root of the source checkout containing the feature
you want to try. The optional diagnostics service has a
[separate environment](#optional-ai-diagnostics-service).

```sh
uv sync --locked --group dev --all-extras
uv run --locked python examples/pluggable_tasks.py
```

## Integration overview

| Part | What you add |
| --- | --- |
| Server | [Register records, initialize storage, and mount sync routes](#add-sync-sdk-to-an-application). |
| Device | [Open the store, create the client, and enqueue changes](#4-queue-and-synchronize-device-changes). |
| Worker | [Start a continuous worker](#event-driven-sync-worker) or call `sync_once()` for one bounded cycle. |

## How it works

The main path runs from the application to the gateway and authoritative
database. Dashed edges show optional capabilities or the in-process transport.

```mermaid
flowchart TB
    subgraph device["Device"]
        direction LR
        app["Application"]
        client["SyncClient<br/>enqueue · sync_once · run"]
        local[("SQLiteStore<br/>durable outbox · local replica<br/>cursor · epoch · retry state")]

        app -->|"enqueue mutation"| client
        client -->|"durable enqueue<br/>acknowledge · retry state"| local
        local -->|"Eligible pending batch<br/>cursor"| client
        local -->|"read server-derived state"| app
        local -->|"Commit wakes active sync worker"| client
    end

    subgraph transport["Transport"]
        direction LR
        http["HTTPTransport<br/>push · pull<br/>retry transient failures"]
        network["Network<br/>offline · timeout · lost response"]
    end

    subgraph host["Host application"]
        direction LR
        access["Authentication<br/>authorization · tenant scope"]
        routes["FastAPI sync routes"]
        gateway["SyncGateway<br/>tenant scope · admission · replay"]

        access --> routes --> gateway
    end

    subgraph server["Server database adapter: PostgreSQL · MySQL · SQLite · MongoDB"]
        direction LR
        transaction["One adapter transaction<br/>whole batch commits or rolls back"]
        records[("Business records<br/>+ sync versions")]
        results[("Processed mutation results<br/>for idempotent replay")]
        feed[("Ordered change feed<br/>per-tenant clock when partitioned")]
        snapshot["PostgreSQL snapshot<br/>rows · versions · epoch · cursor"]
    end

    subgraph workers["Optional host-run workers"]
        capture["SQL change capture<br/>direct writes · triggers · cascades"]
        relay["EventRelay<br/>checkpoint · optional lease"]
    end
    kafka["Kafka broker"]

    client <-->|"push batches<br/>pull pages"| http
    http <--> network <--> access
    client -.->|"DirectTransport<br/>(same process)"| gateway

    gateway --> transaction
    transaction -->|"accepted writes"| records
    transaction -->|"applied · conflict · rejected results"| results
    transaction -->|"accepted changes"| feed
    feed -->|"changes after cursor"| gateway
    records -.->|"poll selected fields"| capture
    capture -.->|"append detected changes"| feed
    gateway -.->|"Opt-in recovery"| snapshot
    snapshot -.->|"Through gateway and client<br/>stage, verify, promote"| local
    feed -.->|"Read committed changes"| relay
    relay -.-> kafka

    retry["Retryable failures keep mutations pending<br/>stable IDs make replay safe"]
    http --- retry
```

1. The application queues a mutation in the device outbox.
2. The client sends eligible pending mutations in bounded batches. Dependency
   and same-record ordering apply before priority.
3. The gateway validates a batch and applies it in one database transaction.
4. Each mutation result is saved for idempotent replay. Accepted changes also enter
   the ordered server feed.
5. The device acknowledges outbox results and pulls feed pages after its cursor.
6. Each page updates local records and its cursor in one SQLite transaction.
7. After a failure or restart, synchronization resumes from the saved outbox,
   retry state, and cursor.

The [architecture guide](docs/approach_architecture.md#component-boundaries)
maps these paths to code and explains host ownership, YAML construction, and
optional diagnostics. The [diagnostics diagram](#optional-ai-diagnostics-service)
shows the advisory path separately from synchronization.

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

Recovery stages and verifies a snapshot before atomically promoting it. Pending
mutations are preserved. Ambiguous transmissions stay held until an outcome can
be verified. See the [PostgreSQL recovery guide](docs/hybrid-recovery.md) for
requirements and the [restore runbook](docs/restores.md) for epoch rotation.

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

Connection failures, HTTP 408/429, and 5xx responses schedule a retry with
exponential backoff and jitter. `Retry-After` can extend the wait. Other errors are
raised to the application.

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

At **20,000 mutations**, the indexed record-ID lookup reduced durable enqueue
time from **1,271.31 s to 28.33 s**. Throughput rose from **15.7 to 705.9
mutations/s**. Both runs averaged seven SQL statements per mutation and kept
the same WAL and full synchronous commit settings.

Worker latency is measured from the SQLite commit to successful entry into the
transport's push method. Each workload used three local trials, a scripted
link, and a one-second fallback poll interval.

| Workload | Polling p50 / p95 / p99 (ms) | Event-driven p50 / p95 / p99 (ms) |
| --- | ---: | ---: |
| Idle | 979.38 / 1,001.90 / 1,002.73 | 3.99 / 8.91 / 11.64 |
| Concurrent producers | 969.29 / 981.19 / 984.24 | 21.50 / 44.86 / 50.48 |
| Sustained producers | 2,756.56 / 5,036.07 / 5,335.34 | 8.33 / 18.86 / 24.28 |
| Scripted interruption | 251.24 / 1,265.12 / 1,272.41 | 247.96 / 264.17 / 268.55 |

Idle median latency fell below 5 ms. The idle p95 and p99 include durable
dispatch preparation and remain above 5 ms. All worker trials acknowledged
every accepted mutation. Interruption samples include retry backoff.
[Workloads and raw evidence](docs/qualification-evidence.md#event-driven-sync-worker)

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

Use `store.summary()`, `store.blocked()`, and `store.diagnostics()` to inspect
queue counts, blocked prerequisites, attempts, and quarantine reasons. To
produce failure reports, wrap your sync operation with the background dispatcher:

```python
from sync_sdk.diagnostics import DiagnosticDispatcher, Investigator, capture_incidents

def show_report(report):
    print(report.summary)
    for step in report.suggested_next_steps:
        print(step)

async with DiagnosticDispatcher(Investigator(), show_report) as dispatcher:
    try:
        with capture_incidents(dispatcher, stage="client.sync", store=local):
            await sync.sync_once()
    finally:
        await dispatcher.drain()  # Finish queued reports before this example exits.
```

Known failures get a local playbook. Other failures get a fact-only report
by default. `capture_incidents()` records and re-raises exceptions that escape
the block. Scheduled retries are reported through `SyncReport.retry_at` and
[telemetry](#observability). Reports contain suggested steps for the
developer to evaluate. See [playbooks, limits, and privacy](docs/diagnostics.md).

## Optional AI diagnostics service

Native [diagnostic playbooks](docs/diagnostics.md) explain known failures locally.
The optional service runs bounded LangChain investigations for unknown failures.
The host can also enable investigation when several playbooks match. The model
can request authorized read-only evidence. The SDK validates the report and uses
the native fallback if the service cannot return a usable investigation.

```mermaid
flowchart LR
    Incident[Sanitized incident] --> Playbook[Native playbook match]
    Playbook -->|Known failure| Report[Advisory report]
    Playbook -->|Unknown or ambiguous with opt-in| Service[Optional diagnostics service]
    Service <--> Evidence[Scoped read-only evidence]
    Service --> Validate[SDK report validation]
    Validate --> Report
    Service -.->|Unavailable| Fallback[Native fallback]
    Validate -.->|Invalid report| Fallback
```

1. Set a high-entropy `SYNC_DIAGNOSTICS_TOKEN`, a tool-capable
   `SYNC_DIAGNOSTICS_MODEL`, and its Chat Completions base URL in
   `SYNC_DIAGNOSTICS_MODEL_URL`. If the provider requires a key, set
   `SYNC_DIAGNOSTICS_MODEL_KEY_ENV` to the name of the variable holding it.
2. Start the separate service from the repository root:

   ```sh
   uv sync --project services/ai-diagnostics --locked
   uv run --project services/ai-diagnostics --locked \
     uvicorn sync_diagnostics_service.app:from_env --factory --host 127.0.0.1 --port 8001
   ```

3. Install the SDK's `http` extra. In the host, create a dedicated
   `httpx.AsyncClient` with the diagnostics service URL and bearer credential.
   Use `Investigator(remote=RemoteDiagnosticClient(http))` in the dispatcher
   above and keep the HTTP client open for the lifetime of the dispatcher.
   Use HTTPS in production. For the local HTTP command above, explicitly pass
   `allow_http_loopback=True` to `RemoteDiagnosticClient`. Set
   `investigate_ambiguous=True` on the dispatcher to include incidents with
   multiple matching playbooks. [SDK integration example](docs/sync-sdk-ai-diagnostics-orchestration.md#enable-the-sdk-integration)
4. Bind an authorized evidence reader per service credential when you need
   operational evidence beyond the incident. The agent can inspect queue,
   dependency, retry, partition, recovery, relay, and trace summaries, and
   retrieve version-matched SDK guidance. [Tool contracts and scoped reader example](docs/sync-sdk-ai-diagnostics-orchestration.md#read-only-tools)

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
- Synchronization metadata is not automatically pruned and can grow without
  bound. Monitor local and server `storage_growth()` plus database free space;
  do not manually delete SDK metadata. See the
  [retention contract](docs/retention.md).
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
