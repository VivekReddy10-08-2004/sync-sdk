# Sync SDK documentation

[Project](../README.md) · [Run an example](../examples/README.md) · [Implement a change](implementation/README.md) · [Test](../TESTING.md)

## Integrate a client and gateway

| Task | Guide |
| --- | --- |
| Run the first sync | [Quick start](../README.md#try-it-locally) |
| Register entities, fields, and keys | [Architecture and schema binding](approach_architecture.md) |
| Choose a transport or adapter | [Component boundaries](approach_architecture.md#component-boundaries) · [MongoDB](mongodb.md) |
| Configure tenants or load YAML | [Partitioning](partitioning.md) · [Declarative configuration](configuration.md) |
| Start and stop a worker | [Scheduling and workers](scheduling.md#continuous-worker-and-asynchronous-enqueue) |
| Understand retry, replay, and consistency | [Sync contracts](contracts.md) |

## Deploy and operate

| Task | Guide |
| --- | --- |
| Deploy a gateway | [Deployment](deployment.md) · [Operations](operations.md) |
| Configure identity, access, or TLS | [Security policy](../SECURITY.md) · [Deployment](deployment.md#secrets-and-tls) |
| Recover after a database restore | [Restore runbook](restores.md#restore-procedure) · [PostgreSQL snapshot recovery](hybrid-recovery.md#recover-a-device) |
| Manage storage growth | [Retention and compaction](retention.md) |
| Relay changes to Kafka | [Event relay](events.md) |
| Monitor throughput and queues | [Observability](observability.md) |
| Investigate a sync failure | [Native diagnostics](diagnostics.md) · [Optional service](../services/ai-diagnostics/README.md) |

## Verify and submit

- [Implementation map](implementation/README.md) for source files and targeted tests
- [Test commands](../TESTING.md) for core, service, and live integrations
- [Benchmarks](benchmarks.md) and the [Grafana dispatch capture](observability.md#grafana-dispatch-benchmark)
- [Qualification evidence](qualification-evidence.md) and [release status](sync-sdk-release-qualification.md)
- [Roadmap](roadmap.md), [release engineering](release-engineering.md), and [contributing](../CONTRIBUTING.md)
