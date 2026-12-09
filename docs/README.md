# Sync-SDK developer documentation

These guides describe the development checkout. Use the [installation guide](../README.md#install)
to choose between the published package and source checkout.

[Project README](../README.md) · [Architecture](approach_architecture.md#component-boundaries) · [Integrate](#integrate-a-client-and-gateway) · [Deploy and operate](#deploy-and-operate) · [Verify and submit](#verify-and-submit)

## Common tasks

| I want to… | Start here |
| --- | --- |
| See device-to-server sync run locally | [Run the SQLite example](../README.md#try-it-locally) |
| Keep an application responsive while it syncs | [Run the worker](../README.md#event-driven-sync-worker) and [review cancellation and backpressure](scheduling.md#continuous-worker-and-asynchronous-enqueue) |
| Mount a gateway for several tenants | [Provision and authenticate tenant scopes](partitioning.md#provision-a-tenant-and-mount-the-gateway) |
| Secure a remote deployment | [SDK safeguards and host responsibilities](../README.md#security-and-host-responsibilities) |
| Recover after a PostgreSQL restore | [Rotate the server epoch](restores.md#restore-procedure), then [recover the device](hybrid-recovery.md#recover-a-device) |
| Generate a report locally | [Run the native diagnostics example](../README.md#native-diagnostics), then [capture application failures](diagnostics.md#quick-start) |
| Try AI diagnostics without a model account | [Run the scripted-model service test](../README.md#try-the-service-with-a-scripted-model) |
| Enable AI-assisted investigation | [Start the service with your model](../README.md#start-the-service-with-your-model), then [connect the SDK](../README.md#connect-the-sdk-and-request-a-report) and [bind scoped evidence readers](sync-sdk-ai-diagnostics-orchestration.md#read-only-tools) |
| Check which features and performance results were verified | [Release status, support matrix, and evidence](sync-sdk-release-qualification.md) |

## Integrate a client and gateway

| Guide | What it covers |
| --- | --- |
| [Setup and adapters](approach_architecture.md) | Schema registration, projections, keys, custom adapters, and SQL change capture |
| [Declarative configuration](configuration.md) | Versioned YAML, host bindings, validation, and schema export |
| [MongoDB](mongodb.md) | Collection registration, transactions, and deployment requirements |
| [Outbox scheduling](scheduling.md) | Dependencies, priorities, retries, worker wakeups, and asynchronous enqueue |
| [Partitioned sync](partitioning.md) | Tenant routing, partition provisioning, and process-local admission |
| [Coordination and scaling](coordination-and-scaling.md) | Feed clocks, adapter concurrency, and measured scaling |
| [Sync contracts](contracts.md) | Durability, replay, checkpoint behavior, and failure handling |

## Deploy and operate

| Guide | What it covers |
| --- | --- |
| [Deployment](deployment.md) and [operations](operations.md) | Reference gateway, readiness, shutdown, pools, and capacity |
| [Database restores](restores.md) and [PostgreSQL snapshot recovery](hybrid-recovery.md) | Epoch rotation, recovery entry, snapshot promotion, and uncertain mutations |
| [Retention](retention.md) | Storage growth, replay floors, and operator constraints |
| [Event relay](events.md) | Kafka publishing, checkpoints, leases, and delivery guarantees |
| [Observability](observability.md) | OpenTelemetry metrics and traces, [Grafana dashboard setup](observability.md#connect-to-grafana), and SigNoz |
| [Diagnostics](diagnostics.md) and [AI diagnostics service](sync-sdk-ai-diagnostics-orchestration.md) | Native playbooks, optional model investigation, evidence bindings, and deployment |
| [Security policy](../SECURITY.md) and [hardening controls](sync-sdk-security-hardening.md) | Host responsibilities, trust boundaries, and verified SDK safeguards |

## Verify and submit

- [Technical submission and release status](sync-sdk-release-qualification.md)
- [Backend qualification evidence](qualification-evidence.md#backend-qualification-for-the-schema-6-checkout)
- [Test commands](../TESTING.md), [benchmark overview](../README.md#performance-evidence), [benchmark methods](benchmarks.md), and [qualification evidence](qualification-evidence.md)
- [Release engineering](release-engineering.md) and [contribution workflow](../CONTRIBUTING.md)
- [GitHub issues](https://github.com/VivekReddy10-08-2004/sync-sdk/issues) for future work
