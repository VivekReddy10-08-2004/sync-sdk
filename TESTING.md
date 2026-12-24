# Testing Sync-SDK

Start from the repository root with Python 3.12 or newer and `uv`. See the
[technical submission](docs/sync-sdk-release-qualification.md) for versioned
results and the [qualification evidence](docs/qualification-evidence.md) for
benchmark workloads and artifact locations.

## Core checks

```sh
uv run --locked --all-extras pytest -q -rs
uv run --locked --all-extras ruff check src tests benchmarks app .github/scripts
MYPYPATH=src:benchmarks uv run --locked --all-extras mypy src benchmarks/sync_throughput.py app
uv run --locked --extra sqlite python examples/pluggable_tasks.py
```

The core suite covers durable queueing, replay, scheduling, tenant scope,
restore detection, YAML, telemetry, and diagnostics. `-rs` lists tests that need
an external service or a backend-specific capability.

## Optional diagnostics service

```sh
uv run --project services/ai-diagnostics --locked pytest -q services/ai-diagnostics/tests
uv run --project services/ai-diagnostics --locked python services/ai-diagnostics/benchmarks/replica_smoke.py
```

These checks use a scripted model endpoint and exercise evidence scope,
validation, capacity, and fallback. See the [service guide](docs/sync-sdk-ai-diagnostics-orchestration.md).

## Live integrations

Use disposable services and databases. SQL tests create and remove tables. Use
database names containing `test`. MongoDB needs a replica set for transaction
and primary-stepdown tests. The Kafka broker must allow temporary topic creation
and deletion.

| Service | Environment variable | Main tests |
| --- | --- | --- |
| PostgreSQL | `SYNC_TEST_POSTGRES_URL` with an asyncpg URL | [SQL adapter](tests/integration/test_sql_database_adapters.py), [snapshot recovery](tests/integration/test_postgresql_snapshots.py) |
| MySQL | `SYNC_TEST_MYSQL_URL` with an asyncmy URL | [SQL adapter](tests/integration/test_sql_database_adapters.py) |
| MongoDB | `SYNC_TEST_MONGODB_URL` with the replica-set connection string | [MongoDB adapter](tests/integration/test_mongodb_adapter.py) |
| Kafka | `SYNC_TEST_KAFKA_URL` with broker host and port | [Event relay](tests/integration/test_event_relay.py) |

```sh
SYNC_TEST_POSTGRES_URL='postgresql+asyncpg://sync@127.0.0.1:5432/sync_test' \
  uv run --locked --all-extras pytest -q -rs tests/integration/test_sql_database_adapters.py
SYNC_TEST_KAFKA_URL=127.0.0.1:9092 uv run --locked --all-extras --with aiokafka==0.15.0 \
  pytest -q -rs tests/integration/test_event_relay.py
```

The PostgreSQL backup-and-restore test also requires `SYNC_TEST_POSTGRES_RESTORE=1`
and matching `pg_dump` and `pg_restore` on PATH. The test replaces objects in the
configured database. See the [PostgreSQL lab](docs/postgresql-reliability-lab.md).

## Benchmarks and packages

Use the [benchmark guide](docs/benchmarks.md) for adapter throughput and
[qualification evidence](docs/qualification-evidence.md) for enqueue,
worker dispatch, recovery, and runner metadata. Keep local and hosted results
labeled by workload, runtime, and commit.

```sh
uv build --no-sources
uv build --project services/ai-diagnostics --no-sources
```

[CI](.github/workflows/ci.yml) runs Python 3.12–3.14, verifies both images,
audits locked dependencies, and smoke-tests installed wheels.
[Database adapters](.github/workflows/database-adapters.yml) runs live SQL,
MongoDB and Kafka checks and exports benchmark artifacts. The scheduled and
manual PostgreSQL soak publishes state audits and recovery samples.
The [0.2.0 test report](https://github.com/VivekReddy10-08-2004/sync-sdk/blob/v0.2.0/TESTING.md)
records the historical release results.
