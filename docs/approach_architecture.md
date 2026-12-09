# Setup and adapter guide

[Return to the docs index](README.md#integrate-a-client-and-gateway) · [Integration example](../README.md#add-sync-sdk-to-an-application) · [Sync contracts](contracts.md)

The app chooses what data to store and where to store it. The SDK moves that data
and keeps track of what was sent.

This guide explains the less common setup choices and the rules for connecting
a new database. Start with the [README](../README.md) for the basic setup.

## Names used in the code

| Name | Meaning |
| --- | --- |
| Entity | A name for a kind of data, such as `tasks` |
| Mutation | One request to create, update, or delete a row |
| Payload | The values sent with that request |
| Outbox | The local queue of changes waiting to be sent |
| Gateway | The server part that checks and saves changes |
| Adapter | Code that connects the pipeline to a database or transport |
| Binding | The rules that connect data fields to table columns |
| Cursor or checkpoint | The saved position in the server change list |
| Transaction | A group of database writes that all save or all undo together |

## Component boundaries

The host chooses the data model, mounts the gateway, and manages routes,
connections, and service lifetimes. FastAPI and SQLAlchemy are optional
integrations.

[Sync path](#sync-path) · [Snapshot recovery](#snapshot-recovery) · [Observability and diagnostics](#observability-and-diagnostics)

| Component | Current behavior | Source and guide |
| --- | --- | --- |
| Device client and outbox | `SyncClient` wakes after durable enqueue, polls for remote changes, and owns durable retry scheduling. The scheduler handles dependencies, priority, fairness, and delayed eligibility. SQLite selects and claims eligible mutations in one write transaction, with cancellation ordered by the same lock. Oversized singleton requests and unresolved recovery work can be held in the outbox. | [Client](../src/sync_sdk/client.py), [store](../src/sync_sdk/store.py), [scheduling](scheduling.md) |
| Device replica | SQLite commits pulled records, deletes, and cursor advancement together. Reads return server-derived state. The host can layer its own optimistic view over pending changes. | [Device contracts](contracts.md#device-side-contracts) |
| Transport and gateway | HTTP transport communicates and classifies errors. HTTP dispatch honors mutation-count and serialized-byte bounds. The host authenticates, authorizes, and supplies trusted tenant context. The SDK enforces scope and admission and coordinates validation, replay, and the ordered feed. In-process transport is also available. | [HTTP transport](../src/sync_sdk/adapters/http.py), [gateway](../src/sync_sdk/gateway.py), [partitioning](partitioning.md) |
| Configuration | Python registration or versioned YAML builds the same client and gateway. The host supplies the bindings, connection objects, and credentials. | [Configuration builders](../src/sync_sdk/configuration/builders.py), [YAML guide](configuration.md) |
| Recovery | History divergence pauses normal sync. An opt-in PostgreSQL snapshot is staged and verified before atomic SQLite promotion. Mutation-history reconciliation can settle held writes when it can prove the outcome. | [Recovery guide](hybrid-recovery.md) |
| External SQL writes | Optional polling observes changes to registered projections and appends detected differences. Multiple writes between scans can collapse into one observed change. | [Capture limits](#capture-writes-made-outside-the-gateway) |
| Event delivery | A host-run relay reads a committed feed and publishes to Kafka. Coordinated deployments use checkpoints and leases. Delivery does not sit in the mutation transaction. | [Relay code](../src/sync_sdk/events/relay.py), [event guide](events.md) |
| Diagnostics and telemetry | Metrics, traces, and health checks report runtime state. Deterministic playbooks explain known failures. A separate optional AI service reads scoped evidence and returns advice that the SDK validates. Operators decide whether to act. | [Observability](observability.md), [health checks](operations.md), [diagnostics service](sync-sdk-ai-diagnostics-orchestration.md) |

The [technical submission](sync-sdk-release-qualification.md#release-and-implementation-status)
distinguishes local development from pushed and published versions.

### Sync path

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

### Snapshot recovery

```mermaid
flowchart LR
    check["Validate epoch and checkpoint"] -->|"Divergence detected"| stop["Persist RecoveryRequired<br/>pause normal sync"]
    stop --> stage["Stage and verify scoped<br/>PostgreSQL snapshot"]
    stage --> promote["Atomically promote replica,<br/>epoch and cursor in SQLite"]
    promote -->|"Check held writes"| history["Check authoritative mutation history<br/>and the recovered local effect"]
    history -->|"Outcome proven"| settle["Settle the held mutation"]
    history -->|"Outcome remains uncertain"| hold["Preserve hold for operator review"]
```

### Observability and diagnostics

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

## Choose fields and data checks

`SQLAlchemyConfig.register_table()` connects a table to a sync name. It also sets
up the field checks. `config.build(sessions)` uses those settings to make a gateway.
Later registrations do not change a gateway you already built.

Use `fields={"sent_name": "column_name"}` to choose fields. Leaving out `fields`
includes every column except the row's key. A table can contain just key columns.
For example, a membership table may contain only a user ID and a group ID.

The generated checks use column types and whether a column allows `None`. Extra
fields are rejected. Simple Python default values can fill missing fields. A
selected field with no such default must be sent, even if it allows `None`.

Defaults calculated by a function or by the database are not added to sent data.
Your app must supply those values, leave those columns out of sync, or use custom
write code. If the database changes a synced value during a write, custom code
must also put the final value in the change list.

Pass `schema=YourPydanticModel` to use your own data checks. Use
`ConfigDict(extra="forbid")` in that model to reject extra fields.

## Keys made from several columns

A row can use one key column or several key columns. Use the returned binding to
make the ID you send:

```python
# For a table whose key is one integer column:
row_id = task_binding.encode_key(7)

# For a table whose key uses both of these columns:
row_id = account_binding.encode_key({"tenant": "acme", "account_number": 7})
```

For one key column, the ID is a string such as `"7"`. For several columns, the ID
is a JSON object with sorted names and string values. `encode_key()` makes that
format for you. It gives the same row the same ID each time.

The adapter rejects other forms of that ID. For example, integer key `"07"` is not
accepted as another name for `"7"`. The current SQL tracking tables allow up to
191 characters in the full ID.

Use `key_parsers` to supply a reader for each key column when its type needs special
handling. Use `value_decoders` to convert custom field values before writing them.
For custom column types, also supply a Pydantic schema for the sent values.

## Create tables and keep their links

Describe your tables with SQLAlchemy. You can include foreign keys, indexes,
column rules, and default values.

`register_table()` and `build()` do not read or change the database.
`await config.create_tables(engine)` creates only the registered tables and the
SDK tracking tables. SQLAlchemy handles the order needed to create linked tables,
including foreign keys that must be added after table creation.

Existing tables are left alone. Unregistered tables are not created. A table your
new table points to must be registered or already exist in the database.

Run setup before sync workers start. Do not run it from several workers at once.
Use your app's migration tool to add columns or change existing tables.

## Send linked changes in the right order

The gateway writes changes in the order you send them. It does not sort them.

For example, if an order row refers to a customer row:

1. Create the customer before creating the order.
2. Delete the order before deleting the customer.

If a database rule blocks a write, the whole group of writes is undone. Pending
client changes remain in the queue.

The SDK does not create missing related rows for you. Run the SQL change-capture
worker when changes made by triggers, cascading deletes, or direct database writes
must be sent to clients.

## Change the conflict rule

The default rule compares `base_version`, when supplied, with the server version.
A different version causes a conflict.

To use another rule, set `Entity.conflict_policy(mutation, current_version)`, or
pass `conflict_policy=` when registering a table. The function returns:

- `None` to accept the change.
- A message string to return a conflict.

A corrected change needs a new mutation ID. Do not reuse an old ID with new data.

## Connect a different database

The interfaces are in [ports.py](../src/sync_sdk/ports.py). These are the methods
an adapter must provide:

| Interface | Job |
| --- | --- |
| `LocalStore` | Save queued changes, results, retry times, received rows, and progress |
| `SyncTransport` | Send changes with `push()` and fetch changes with `pull()` |
| `RemoteStore` | Provide the gateway's apply, fetch, and health methods |
| `GatewayStore` | Open a write transaction, read changes, and check the store |
| `GatewayTransaction` | Read saved results and versions; write data, versions, changes, and results |

For a failed send that can be tried again, a transport raises
`RetryableError(retry_after=...)`. Other errors and cancellation are passed back
to the caller.

The gateway accepts only names in `EntityRegistry`. Each name must have a matching
storage binding. A missing binding is a setup error; the gateway does not choose
a fallback table.

Other databases use these same interfaces. Their adapters own the connection and
table or collection setup. The main pipeline does not need database-specific code.

## Rules every storage adapter must follow

1. Save each group's data, row versions, change entries, and results together.
   A failed group must not leave only some of those writes saved.
2. An identical retry receives its saved result without applying the write again.
   The gateway verifies client, tenant scope, and fingerprint where supported.
   Keep this property under concurrent requests.
3. Keep mutation IDs unique within the store. A reused ID with incompatible
   identity must be refused.
4. Check a row's version and save its new value as one protected step. Two writers
   must not both accept the same old version. Keep the version after a row is deleted.
5. Give saved changes increasing numbers in the order they become visible. Once a
   client sees number 10, number 9 must not appear later. A database-generated ID
   alone is not enough to promise this order.
6. Fetch only changes after the requested cursor. Return them in order. Return the
   last number sent, or the input cursor if the list is empty. Set `has_more` when
   more changes remain.
7. On the client, save received rows and their cursor together. A restart must not
   keep a new cursor while losing the rows that belong to it.

If a connection is lost during a save, the caller may not know whether it finished.
Retrying the same IDs must be safe whether the save completed or not.

These rules apply to SQL and NoSQL. If a database cannot save the needed writes
together, its adapter needs another tested way to recover from a partial write.

## How the supplied SQL adapter works

`SQLAlchemyStore` uses the async sessions your app supplies. `TableBinding` reads
the row ID, converts field values, and writes the chosen table columns.

For writes that affect several tables, supply your own
`SQLAlchemyBinding.write(session, mutation, version)`. Use the provided session.
Do not commit inside the binding or write to an outside service.

A binding may raise `MutationRejected` only before it changes any data for that
mutation. Other write errors must stop and undo the whole group.

The SDK keeps its tracking data in separate tables. Key tables include:

| Table | What it keeps |
| --- | --- |
| `sync_clock` | The last server change number and epoch in single-scope mode |
| `sync_versions` | The last version of each row, including deleted rows |
| `sync_processed_mutations` | Results for requests already handled |
| `sync_change_log` | The list of server changes |
| `sync_capture_checkpoints` | Whether each entity has a capture baseline |
| `sync_captured_rows` | The last sync-visible database snapshot |
| `sync_layout`, `sync_partitions`, `sync_partition_change_log` | Partition layout, tenant registry and clocks, and partition-scoped feed entries |
| `sync_relay_checkpoints`, `sync_relay_leases` | Relay progress and fenced ownership |
| `sync_schema_compatibility` | Schema version, minimum gateway version, and deployment mode |

`initialize_sync_metadata(engine)` initializes SDK tracking tables and the
metadata for the selected mode. Run it separately from the host's business-table
migrations. See [release engineering](release-engineering.md#applying-migrations).

PostgreSQL and MySQL serialize writes on the clock for the requested scope.
Tenant partitions can have independent clocks and feeds. SQLite uses
`BEGIN IMMEDIATE` and serializes writes per database file. See
[coordination and scaling](coordination-and-scaling.md).

Your data and the tracking tables must share one database transaction. MySQL tables
must use a storage engine that supports transactions. Outside writers do not take
the SDK clock lock; the polling worker detects their committed state and appends it
under that lock on its next scan.

Rows that already exist are not sent automatically. A row with no sync history
starts at sync version zero.

## Capture writes made outside the gateway

`SQLAlchemyConfig.build_change_capture(sessions)` builds a portable polling worker
for the registered tables. Its first `capture_once()` call stores a baseline and
does not publish existing rows. Later calls compare each table's selected fields
with the durable snapshot and append creates, updates, and deletes to the normal
change log. `run(interval=...)` repeats this until cancelled.

The snapshot, versions, clock, and captured changes commit together. Gateway
writes update the snapshot in their own transaction, so the next scan does not
publish them twice. Trigger changes to selected fields and cascading deletes are
visible on the following scan. A change committed while a scan is in progress is
picked up by that scan or the next one.

This mechanism scans the registered tables rather than reading a vendor-specific
transaction log. Its cost grows with the number of rows, so applications with
large or high-write tables may need a native CDC adapter in place of this worker.
Several writes to the same row between scans appear as one change with the final
state.

## Add the gateway to an app

`HTTPTransport` sends requests over HTTP and reads `Retry-After`.
`DirectTransport` calls the gateway in the same process.
`create_sync_router()` adds sync routes to an existing FastAPI app.

The host authenticates callers and authorizes the full feed and snapshot
projection in each scope. A single-scope gateway exposes one feed. A
[partitioned gateway](partitioning.md) serves the feed selected by the host's
verified `SyncContext`.

`SyncClient(local, http)` still works. You can also pass `transport=` and use any
store that follows `LocalStore`.

## Monitoring

Monitoring is optional. The client and gateway send data through
`PipelineTelemetry`. With no monitoring object, the pipeline uses
`NoOpTelemetry`, which does nothing.

`SafeTelemetry` catches errors from the monitoring code. A SigNoz outage or a
broken custom monitoring adapter does not stop sync.

The OpenTelemetry adapter creates traces, counters, time records, and a queue-size
gauge. It does not put payloads, row IDs, mutation IDs, client IDs, or error
messages in metric labels. Entity names are used as labels, so keep the set of
entity names small and fixed.

The app owns the OpenTelemetry setup and shutdown. The client and server can each
use their own service name. HTTPX and FastAPI tracing passes the same trace ID
between them.

See [the OpenTelemetry and SigNoz guide](observability.md).

## The sample app and its database update

The `app/` folder registers `task` and uses its sample `Record` table. The old
`PostgresRemoteStore` name is kept so earlier imports still work. It now calls the
shared gateway code.

The database update copies old change entries and results into the SDK tracking
tables. It keeps their change numbers so saved client positions still work. It
uses the latest old change to set each row's version, including deleted rows.
If a row has no logged change, it uses the version saved on that row.

## What has been tested

Tests run the HTTP gateway and client against SQLite. A simple store that holds
documents in memory runs the same adapter tests. That store is only for tests;
it is not a ready-to-use NoSQL adapter.

Tests cover repeated sends, competing writes, conflicts, failed groups of writes,
saved rejections, table creation, linked tables, direct calls, HTTP, and restarts.
They also check that old database data still works after the update.

The SQL adapter contract runs on SQLite, PostgreSQL, and MySQL. A production
MongoDB adapter runs the same gateway rules with multi-document transactions on a
replica set or sharded cluster. GitHub Actions exercises the adapters against live
database servers. Native transaction-log CDC and automatic sending of existing
rows still need separate work.
