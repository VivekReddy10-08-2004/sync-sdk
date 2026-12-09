# Monitor Sync-SDK with OpenTelemetry

OpenTelemetry collects metrics and traces from the sync pipeline. Use a
Prometheus-compatible data source in Grafana for metrics, or send telemetry to
an OTLP backend such as SigNoz.

Monitoring is optional. Sync still works when it is not installed or when the
monitoring service is down.

## Install it

From this project folder:

```sh
pip install '.[observability]'
```

Add your database and web options to the same command when needed:

```sh
pip install '.[http,fastapi,postgres,observability]'
```

## Connect to Grafana

The [Sync-SDK Performance dashboard](../examples/observability/grafana-dashboard.json)
shows client sync and gateway batch latency percentiles, pending mutations,
mutation throughput by outcome, transport failures, retries, and admission
rejections. Use the same SDK initialization shown in [server setup](#set-up-the-server)
and [client setup](#set-up-the-client). Despite its name, `setup_signoz()`
exports standard OTLP over HTTP and works with either backend below. Start
with `export_interval_millis=15_000` for a local dashboard.

### Grafana with self-managed Prometheus

1. On a trusted network or on loopback, enable the Prometheus OTLP metrics
   receiver with `--web.enable-otlp-receiver`. Keep the default
   `UnderscoreEscapingWithSuffixes` translation strategy for this dashboard.
   The receiver accepts writes, so restrict access to trusted senders.
   [Prometheus OTLP configuration](https://prometheus.io/docs/guides/opentelemetry/)
2. Set these variables before starting each instrumented client or gateway:

   ```sh
   export OTEL_EXPORTER_OTLP_METRICS_ENDPOINT="http://127.0.0.1:9090/api/v1/otlp/v1/metrics"
   export OTEL_TRACES_SAMPLER="always_off"
   ```

   This is a metrics-only configuration. For traces, configure a separate
   OTLP trace backend and leave tracing enabled. A container needs the
   Prometheus service address in place of loopback. Leave the
   `endpoint=` argument to `setup_signoz()` unset so the SDK honors
   the signal-specific environment variable.
3. Add a Prometheus data source to Grafana using the Prometheus server's
   base URL from Grafana's network. Set the data source's scrape interval
   to the metric export interval so Grafana chooses a suitable rate window.
   In **Dashboards → New → Import dashboard**, upload the JSON and select
   that data source. [Grafana import instructions](https://grafana.com/docs/grafana/latest/visualizations/dashboards/build-dashboards/import-dashboards/)
4. Run mutations through both the client and gateway and wait for at least
   two exports. In Grafana Explore, query `sync_client_queue_depth` to
   check ingestion. Failure and admission series appear after those events
   occur.

### Grafana Cloud

Use the `OTEL_EXPORTER_OTLP_ENDPOINT` and `OTEL_EXPORTER_OTLP_HEADERS`
values provided by your Grafana Cloud stack. Enable the same SDK telemetry
and import the dashboard against that stack's Prometheus data source. Check
in Explore that the stack uses the dashboard's metric names, such as
`sync_client_sync_duration_milliseconds_bucket`. Keep ingestion credentials
in host configuration. [Grafana Cloud OTLP setup](https://grafana.com/docs/grafana-cloud/send-data/otlp/send-data-otlp/)

The dashboard groups results by Prometheus `job`, which is derived from the
OpenTelemetry service name. Use distinct service names for different
deployments sharing a data source. Latency percentiles are histogram
estimates. Historical enqueue and dispatch benchmarks stay in their
[qualification artifacts](qualification-evidence.md).

### Grafana dispatch benchmark

This Grafana capture renders the recorded samples from a December 8, 2026
local rerun on development candidate `f41e079`. The run used an Intel Core
i9-14900, Python 3.12.4, SQLite 3.45.3, and a scripted transport with a
one-second worker poll interval. The poll interval is the periodic fallback.
The benchmark measured from durable enqueue commit to entry into a successful
transport push.

![Grafana benchmark capture with separate online and interruption latency scales and queue outcomes](assets/grafana-dispatch-benchmarks.png)

| Workload | p50 | p95 | p99 | Acknowledged | Pending at end |
| --- | ---: | ---: | ---: | ---: | ---: |
| Idle | 3.88 ms | 5.58 ms | 8.46 ms | 24 | 0 |
| Concurrent producers | 22.98 ms | 34.99 ms | 39.56 ms | 160 | 0 |
| Sustained with compaction | 6.32 ms | 16.93 ms | 21.34 ms | 2,000 | 0 |
| Scripted interruption | 247.39 ms | 261.97 ms | 265.78 ms | 48 | 0 |

The sustained scenario used eight producers and compacted 1,997 acknowledged
payloads during the timed run. The interruption scenario simulated six outages
and includes time spent waiting for the retry deadline. The two bar charts use
separate scales. This benchmark measures local dispatch scheduling and does
not include the network round trip or a central database commit.

```sh
uv run --locked python benchmarks/worker_dispatch.py --label grafana-dispatch --compact-sustained
```

The original capture used Grafana 12.3.1+security-01 and imported summary
values from the benchmark JSON. The raw samples, environment manifest, and
Grafana configuration are under `artifacts/qualification/grafana-dispatch/`
on the benchmark machine. Use the live dashboard above to observe sync-cycle
and gateway-batch latency during deployment.
[Earlier candidate results](qualification-evidence.md#candidate-worker-dispatch) · [Other benchmark workloads](benchmarks.md#choose-a-benchmark)

### Earlier live telemetry test

<a id="local-grafana-test-results"></a>

The [dashboard capture](assets/grafana-performance-preview.png) shows a
December 8, 2026 local run with simulated connection interruptions and
gateway admission limiting. The recorded test window lasted 40.3 seconds.

![Local Grafana capture with sync and gateway latency, queue depth, mutation outcomes, transport failures, and admission rejections](assets/grafana-performance-preview.png)

| Measurement | Recorded result |
| --- | --- |
| Gateway mutation outcomes | 160 applied, 12 conflicts, seven rejected |
| Peak pending mutations after a sync cycle | 29 |
| Pending mutations at the end | 0 |

The chart shows retries and admission rejections alongside the queue and
outcome rates. Its latency panels estimate percentiles over rolling windows
for whole client sync cycles and gateway batches. Use the separate
[worker benchmark](qualification-evidence.md#candidate-worker-dispatch) for
enqueue commit-to-dispatch latency. The local run summary and original
screenshot were saved under `artifacts/qualification/grafana-preview/`.
[Import the dashboard](#connect-to-grafana) · [Other benchmark workloads](benchmarks.md#choose-a-benchmark)

## Connect to SigNoz

For SigNoz Cloud, set these values before starting your app:

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT="https://ingest.<region>.signoz.cloud:443"
export OTEL_EXPORTER_OTLP_HEADERS="signoz-ingestion-key=<your-key>"
```

Replace `<region>` and `<your-key>` with the values shown by SigNoz.

For SigNoz running on the same computer, the usual HTTP collector address is:

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT="http://localhost:4318"
```

If the app runs in a container, `localhost` means that container. Use the SigNoz
collector's service name or network address instead.

The setup follows the
[SigNoz environment variable guide](https://signoz.io/docs/ingestion/opentelemetry-environment-variables/)
and sends data with
[OpenTelemetry OTLP over HTTP](https://opentelemetry.io/docs/languages/python/exporters/).

## Set up the server

Call `setup_signoz()` once when the server process starts:

```python
from fastapi import FastAPI
from sync_sdk.adapters.opentelemetry import setup_signoz
from sync_sdk.integrations.fastapi import create_sync_router

app = FastAPI()
monitoring = setup_signoz(
    "my-sync-server",
    fastapi_app=app,
    service_version="1.0.0",
    environment="production",
)

gateway = config.build(sessions, telemetry=monitoring.telemetry)
app.include_router(create_sync_router(lambda: gateway))
```

`fastapi_app=app` adds the HTTP server spans. The pipeline adds its own spans
inside those HTTP spans.

Call `monitoring.shutdown()` when the process stops. This sends waiting data and
closes the OpenTelemetry workers.

## Set up the client

Call `setup_signoz()` once when the client process starts:

```python
import httpx
from sync_sdk import SQLiteStore, SyncClient
from sync_sdk.adapters.http import HTTPTransport
from sync_sdk.adapters.opentelemetry import setup_signoz

monitoring = setup_signoz(
    "my-sync-client",
    instrument_httpx=True,
    service_version="1.0.0",
    environment="production",
)

with SQLiteStore("device.db", client_id="device-1") as local:
    async with httpx.AsyncClient(base_url="https://api.example.com") as http:
        sync = SyncClient(
            local,
            transport=HTTPTransport(http),
            telemetry=monitoring.telemetry,
        )
        await sync.sync_once()

monitoring.shutdown()
```

`instrument_httpx=True` adds HTTP client spans and sends the trace ID to the
server. This lets SigNoz show one trace from the client sync call through the
server write.

If the client and gateway run in the same process, make one monitoring object and
pass the same `monitoring.telemetry` to both.

## Pipeline metrics and traces

Metrics:

| Name | Meaning |
| --- | --- |
| `sync.client.queue.depth` | Changes waiting on the device |
| `sync.client.sync.duration` | Time used by one sync run, in milliseconds |
| `sync.client.mutations` | Results received by the client |
| `sync.client.changes.pulled` | Server changes received by the client |
| `sync.client.retries` | Retries planned by the client |
| `sync.client.retry.delay` | Seconds before the next retry |
| `sync.client.transport.failures` | Temporary connection, timeout, rate-limit, or server failures |
| `sync.client.connection.failures` | Failures caused by a broken connection |
| `sync.client.failures` | Client errors that are not retried |
| `sync.gateway.mutations` | Mutations handled by the server |
| `sync.gateway.conflicts` | Changes blocked by a version conflict |
| `sync.gateway.failed_mutations` | Changes rejected by data checks |
| `sync.gateway.batch.duration` | Time used to handle a group of changes |
| `sync.gateway.batch.failures` | Groups that failed and were undone |
| `sync.gateway.pull.duration` | Time used to read server changes |
| `sync.gateway.pull.failures` | Failed server change reads |
| `sync.gateway.changes.returned` | Changes returned to clients |
| `sync.gateway.admission.rejected` | Requests refused at the concurrency limit, by `sync.admission.scope` (`global` or `tenant`) |
| `sync.gateway.admission.wait` | Time a request waited for permits, in milliseconds, by bounded `sync.admission.outcome` |
| `sync.storage.transactions` | Database write groups |
| `sync.storage.transaction.duration` | Database write-group time in milliseconds |
| `sync.storage.pull.duration` | Database change-read time in milliseconds |
| `sync.storage.health.duration` | Database health-check time in milliseconds |
| `sync.storage.failures` | Failed database writes or reads |

Main trace spans:

| Name | Meaning |
| --- | --- |
| `sync.client.sync` | One full client sync run |
| `sync.client.push` | One group sent to the server |
| `sync.client.pull` | One page read from the server |
| `sync.gateway.apply` | One group handled by the server |
| `sync.gateway.pull` | One page read from the server change list |
| `sync.storage.transaction` | One database write group |

Mutation result events are added to `sync.gateway.apply` spans.

Metric labels use the entity name, operation, result, sync result, failure type,
and database type where needed. The database label is `db.system.name`, such as
`sqlite`, `postgresql`, or `mysql`. Labels do not include payloads, row IDs,
mutation IDs, client IDs, or error messages.

Queue size is reported when a change is added and when sync runs. A stopped client
cannot send a new queue size until it starts again.

## Useful SigNoz views

In SigNoz, open **Metrics Explorer** and search for the metric names above. Start
with these views:

- Latest queue depth by service.
- Retry count over time.
- Connection failures over time.
- 95th percentile client sync time.
- Conflict and rejected change counts.
- Failed gateway groups.

Open **Services** and choose the client or server service name to inspect traces.

Good first alerts are:

- Queue depth stays above zero for too long.
- Retry or connection failure count rises quickly.
- Gateway batch failures are above zero.
- Sync time becomes much higher than normal.
- Conflict count becomes much higher than normal.

Set alert limits from your own normal traffic. A fixed limit that works for one
app may be wrong for another.

## Turn it off

Leave out `telemetry=` to run with no monitoring code:

```python
sync = SyncClient(local, transport=transport)
gateway = config.build(sessions)
```

## Use another monitoring system

The pipeline uses the small `PipelineTelemetry` interface. You can send the same
data to another system by implementing `span()`, `count()`, `record()`, and
`gauge()`.

Monitoring code is wrapped so a monitoring error does not stop data sync.
