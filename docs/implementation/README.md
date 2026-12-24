# Implementation map

[Agent workflow](../../AGENTS.md) · [Architecture](../approach_architecture.md#component-boundaries) · [Sync contracts](../contracts.md) · [Full test guide](../../TESTING.md)

## Find the code and run its tests

Run `uv run --locked --all-extras pytest -q` from the repository root with the
test paths in the last column. The diagnostics service has its own command below.

| Area | Start in the code | Contract or guide | Test paths |
| --- | --- | --- | --- |
| Device outbox, retries, and worker wakeups | [client.py](../../src/sync_sdk/client.py) · [store.py](../../src/sync_sdk/store.py) · [scheduling](../../src/sync_sdk/scheduling/) | [Scheduling](../scheduling.md) | `tests/integration/test_dispatch_claims.py tests/integration/test_worker_notification.py tests/integration/test_queue_scheduling.py` |
| Gateway writes, pulls, and HTTP | [gateway.py](../../src/sync_sdk/gateway.py) · [FastAPI routes](../../src/sync_sdk/integrations/fastapi.py) · [HTTP transport](../../src/sync_sdk/adapters/http.py) | [Sync contracts](../contracts.md) | `tests/integration/test_sync_api.py tests/integration/test_byte_batching.py tests/test_admission.py` |
| Tenant partitioning and adapters | [ports.py](../../src/sync_sdk/ports.py) · [adapters](../../src/sync_sdk/adapters/) | [Adapter rules](../approach_architecture.md#rules-every-storage-adapter-must-follow) · [Partitioning](../partitioning.md) | `tests/contracts tests/integration/test_partitioned_sync.py` |
| Restore, snapshots, and retention | [SQLAlchemy store](../../src/sync_sdk/adapters/sqlalchemy.py) · [client.py](../../src/sync_sdk/client.py) · [store.py](../../src/sync_sdk/store.py) | [Recovery](../hybrid-recovery.md) · [Retention](../retention.md) | `tests/integration/test_restore_epochs.py tests/integration/test_snapshot_recovery.py tests/integration/test_outbox_compaction.py` |
| Declarative configuration | [configuration](../../src/sync_sdk/configuration/) · [YAML schema](../sync-config-v1.schema.json) | [Configuration](../configuration.md) | `tests/test_configuration.py tests/contracts/test_schema_configuration.py` |
| Kafka relay | [events](../../src/sync_sdk/events/) | [Event relay](../events.md) | `tests/integration/test_event_relay.py tests/test_relay_supervisor.py` |
| Native and remote diagnostics | [diagnostics](../../src/sync_sdk/diagnostics/) · [service source](../../services/ai-diagnostics/src/) | [Native diagnostics](../diagnostics.md) · [Service guide](../../services/ai-diagnostics/README.md) | `tests/test_diagnostics.py tests/test_remote_diagnostics.py` |
| Telemetry and runtime lifecycle | [telemetry.py](../../src/sync_sdk/telemetry.py) · [operations.py](../../src/sync_sdk/operations.py) | [Observability](../observability.md) · [Operations](../operations.md) | `tests/test_observability.py tests/test_operations.py` |

## Checks that need a separate environment

- **Diagnostics service.** Run `uv run --project services/ai-diagnostics --locked pytest -q services/ai-diagnostics/tests`.
- **Backend behavior.** Set up the affected service using [live integration instructions](../../TESTING.md#live-integrations). Add the matching adapter, PostgreSQL snapshot, or relay tests to your focused run.
- **Packaging or migration changes.** Run `uv run --locked --all-extras pytest -q tests/contracts/test_packaging_and_migration.py tests/test_compatibility.py` and follow the [release engineering gate](../release-engineering.md).
- **Performance changes.** Select a workload in the [benchmark guide](../benchmarks.md) and use the same backend, workload, and durability settings for the baseline and candidate.

## Workspace layout

| Location | Role |
| --- | --- |
| [src/sync_sdk](../../src/sync_sdk/) | Published SDK |
| [app](../../app/) and [migrations](../../migrations/) | Reference gateway and its database migrations |
| [examples](../../examples/README.md) | Runnable host integrations |
| [services/ai-diagnostics](../../services/ai-diagnostics/README.md) | Separately locked investigation service |
| [tests](../../tests/) and [benchmarks](../../benchmarks/) | Behavior checks and measurement harnesses |
| [docs](../README.md) and [.github/workflows](../../.github/workflows/) | Maintained guides and qualification jobs |

Local run output belongs under `artifacts/qualification/`. See
[Next steps](../roadmap.md) for open work and [qualification evidence](../qualification-evidence.md)
for results tied to a specific workload.
