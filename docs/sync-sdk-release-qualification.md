# Sync-SDK technical submission

Sync-SDK is an embeddable Python 3.12+ toolkit for offline-first synchronization.
A device writes to a durable SQLite outbox. The host mounts a gateway that
validates and applies mutations, saves results for idempotent replay, and exposes
a commit-ordered feed. Devices apply feed pages and advance their local
checkpoint atomically. Start with the [developer documentation](README.md).

## Release and implementation status

Version 0.4.0 adds the schema 6 device upgrade, opt-in acknowledged-payload
compaction, and bounded queue diagnostics. The [candidate qualification
results](qualification-evidence.md#integrated-candidate-f41e079) cover the
backend changes and image delivery policy. See the [changelog](../CHANGELOG.md)
and [upgrade procedure](release-engineering.md#schema-6-outbox-upgrade).

| Capability | Implemented scope | Reference |
| --- | --- | --- |
| Device | Durable SQLite outbox, dependency scheduling, bounded sync cycles, asynchronous storage operations, and commit-triggered worker wakeups with polling fallback | [Scheduling](scheduling.md), [contracts](contracts.md) |
| Gateway | FastAPI integration, scoped mutations and feeds, optimistic versions, replay identity, and request limits | [Setup and adapters](approach_architecture.md), [security](sync-sdk-security-hardening.md) |
| Adapters | PostgreSQL, transactional MySQL, SQLite, and transactional MongoDB for ordinary sync | [Setup and adapters](approach_architecture.md), [MongoDB](mongodb.md) |
| Partitioning | Explicit provisioning and one authenticated tenant per client store and feed | [Partitioned sync](partitioning.md) |
| Recovery | Epoch divergence detection for built-in gateways and opt-in authoritative PostgreSQL snapshot recovery | [Restores](restores.md), [snapshot recovery](hybrid-recovery.md) |
| Configuration | Strict, versioned YAML and host-owned adapter and transport bindings | [Configuration](configuration.md) |
| Relay | Optional Kafka relay with durable checkpoints and lease fencing | [Events](events.md) |
| Diagnostics | Native playbooks and optional read-only LangChain investigator with scoped evidence and SDK validation | [Diagnostics](diagnostics.md), [diagnostics service](sync-sdk-ai-diagnostics-orchestration.md) |

## Reproduce the core demonstration

From the repository root:

```sh
uv sync --locked --group dev --all-extras
uv run --locked python examples/pluggable_tasks.py
uv run --locked pytest -q -rs
```

The example registers a host-owned table, enqueues a device mutation, and
synchronizes through an in-process gateway. See [testing](../TESTING.md) for
the optional add-on, live services, Docker workflow, and distribution checks.

## Verification

| Evidence | Result and source |
| --- | --- |
| Hosted qualification at the `0.3.0` merge | The Python matrix, package and container tests, add-on tests, and live database and Kafka workflow passed. [CI](https://github.com/VivekReddy10-08-2004/sync-sdk/actions/runs/48110942968) · [Database adapters](https://github.com/VivekReddy10-08-2004/sync-sdk/actions/runs/48110942723) |
| Hosted CI at `4b859ed` | Python 3.12–3.14, both image smoke tests, package build, add-on tests, and locked Python dependency audit passed. [CI run](https://github.com/VivekReddy10-08-2004/sync-sdk/actions/runs/47958776805) |
| Hosted adapter workflow at `4b859ed` | Live SQL, MongoDB, and Kafka jobs passed. [Adapter run](https://github.com/VivekReddy10-08-2004/sync-sdk/actions/runs/47958776927) |
| Hosted 30-minute PostgreSQL soak at `666f027` | 180,800 committed writes, three snapshot recoveries, and five successful state audits. [Soak job](https://github.com/VivekReddy10-08-2004/sync-sdk/actions/runs/47948522998/job/147080202491) |
| Local indexed SQLite enqueue | At 20,000 record-ID mutations, enqueue time went from 1,271.31 s to 28.33 s with the same seven SQL statements per mutation. [Workload and results](qualification-evidence.md#enqueue-scaling) |
| Local worker notification | Idle median durable commit to successful dispatch went from 979.38 ms with one-second polling to 3.99 ms with commit-triggered wakeups. [Latency comparison](qualification-evidence.md#event-driven-sync-worker) |
| Local atomic dispatch and HTTP batching follow-up | 440 core tests passed with six adapter-specific skips, plus seven AI service tests. At 20,000 mutations, enqueue took 28.54 seconds at 700.83 mutations/s and seven SQL statements per mutation. Idle dispatch on the scripted transport measured 3.39 ms p50, 7.29 ms p95, and 10.76 ms p99. [Follow-up evidence](qualification-evidence.md#dispatch-claim-and-byte-batching-follow-up) |

## Support limits

- PostgreSQL provides authoritative snapshot recovery for the documented
  configuration. The other built-in adapters support ordinary sync and fail
  closed for snapshots.
- History accumulates. Preserve SDK metadata and monitor storage growth. Safe
  compaction is tracked in [issue #6](https://github.com/VivekReddy10-08-2004/sync-sdk/issues/6).
- Tenant placement is explicit and static. Admission bounds apply per gateway
  process. See [partitioned sync](partitioning.md).
- The host owns authentication, business authorization, TLS, backups, and
  infrastructure limits. The reference gateway uses trusted development access.
- AI diagnostic qualification uses scripted evidence and model responses.
  Hosted results and local measurements apply to the listed commits and
  workloads.

Future work is tracked in [GitHub issues](https://github.com/VivekReddy10-08-2004/sync-sdk/issues).
