# Sync SDK

Python SDK for offline writes and synchronization. Queue writes in SQLite, send
them to a gateway when connectivity returns, and keep a local replica for reads.

[Quick start](#try-it-locally) · [Integration](#add-sync-sdk-to-an-application) · [Docs](docs/README.md) · [Implementation map](docs/implementation/README.md) · [Testing](TESTING.md)

> **Beta · Python 3.12+.** Release [0.4.0](https://github.com/VivekReddy10-08-2004/sync-sdk/releases/tag/v0.4.0)
> upgrades device databases to schema 6 and adds opt-in acknowledged-payload
> compaction. Version 0.3.0 cannot reopen an upgraded database. Back up the outbox
> and follow the [upgrade and rollback guide](docs/release-engineering.md#schema-6-outbox-upgrade).

## Getting started

### Install

```sh
pip install offline-sync-sdk
```

| Use case | Install |
| --- | --- |
| HTTP sync client | `pip install 'offline-sync-sdk[http]'` |
| FastAPI gateway with PostgreSQL | `pip install 'offline-sync-sdk[http,fastapi,postgres]'` |
| FastAPI gateway with MySQL or MongoDB | Replace `postgres` with `mysql` or `mongodb`. |
| In-process SQLite example | `pip install 'offline-sync-sdk[sqlite]'` |

### Try it locally

Install [uv](https://docs.astral.sh/uv/getting-started/installation/), then run the example.

```sh
git clone https://github.com/VivekReddy10-08-2004/sync-sdk.git
cd sync-sdk
uv run --locked --extra sqlite python examples/pluggable_tasks.py
```

Expect the same task title on the device and server. The private server field
appears only in the server output. The example uses temporary databases.
[More examples](examples/README.md)

## Usage

### Add Sync SDK to an application

1. **Gateway.** Register the entities and fields to share, initialize adapter
   metadata, and build a `SyncGateway`. Mount HTTP routes behind host
   authentication and authorization. [Gateway setup](docs/deployment.md#host-integration)
2. **Device.** Open a persistent `SQLiteStore` with a stable client ID and pass
   an `HTTPTransport` to `SyncClient`. Use `DirectTransport` for an in-process
   gateway. [Client and worker lifecycle](docs/scheduling.md#continuous-worker-and-asynchronous-enqueue)
3. **Application.** Use `await sync.enqueue_async(...)` in async handlers.
   Run one continuous worker per device database or call `sync_once()` from
   the host scheduler. [Runnable example](examples/pluggable_tasks.py)

A successful enqueue persists the write locally. The gateway deduplicates
retries by mutation ID, and the device commits applied changes and the pull
cursor together. Local reads use the last synchronized server state.
[Sync contracts](docs/contracts.md)

### Feature guides

| To add | Start here |
| --- | --- |
| Tenant isolation or YAML configuration | [Partitioning](docs/partitioning.md) · [Configuration](docs/configuration.md) |
| Authentication and host security responsibilities | [Security policy](SECURITY.md) · [Gateway deployment](docs/deployment.md#host-integration) |
| PostgreSQL snapshot recovery or outbox compaction | [Recovery](docs/hybrid-recovery.md) · [Retention](docs/retention.md) |
| Kafka relay, telemetry, or diagnostics | [Events](docs/events.md) · [Observability](docs/observability.md) · [Diagnostics](docs/diagnostics.md) · [Optional service](services/ai-diagnostics/README.md) |

## Roadmap and evidence

See [Next steps](docs/roadmap.md) for open work, the [release record](docs/sync-sdk-release-qualification.md)
for published support, and [qualification evidence](docs/qualification-evidence.md)
for measured results. The [benchmark guide](docs/benchmarks.md) gives commands
by workload.

## Contributing

Start with [AGENTS.md](AGENTS.md) and the [implementation map](docs/implementation/README.md)
to find the source and tests for your change. See [CONTRIBUTING.md](CONTRIBUTING.md)
for submission and sign-off. Report vulnerabilities privately through the
[security policy](SECURITY.md).

## License

[MIT](LICENSE)
