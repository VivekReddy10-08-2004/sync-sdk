# PostgreSQL reliability lab

This lab runs existing integration contracts against an isolated PostgreSQL
16.15 container. It demonstrates failure behavior and must never target a
production database.

## Start a clean database

```sh
docker compose -f compose.reliability.yaml down --volumes
docker compose -f compose.reliability.yaml up --detach --wait
uv sync --locked --group dev --extra postgres
export SYNC_TEST_POSTGRES_URL='postgresql+asyncpg://sync:sync@127.0.0.1:55432/sync_test'
```

The tests reject database names that do not contain `test`. Run the complete
PostgreSQL recovery module:

```sh
uv run pytest tests/integration/test_postgresql_snapshots.py -q -s
```

Or run each controlled network/history experiment independently:

```sh
# Commit the request, lose its response, restart the durable client, and retry.
uv run pytest tests/integration/test_postgresql_snapshots.py \
  -k lost_http_response_replays_one_effect -q -s

# Change the authoritative epoch, stop safely, recover by snapshot, and resume.
uv run pytest tests/integration/test_postgresql_snapshots.py \
  -k epoch_recovery_completes_over_http -q -s
```

Clean up the isolated database and its history:

```sh
docker compose -f compose.reliability.yaml down --volumes
```

These tests verify SDK behavior on a real PostgreSQL server. Before claiming
that an operational restore procedure is verified, also rehearse
`pg_dump`/`pg_restore` (or the production backup tool) while gateways, relays,
and capture workers are stopped, then rotate the epoch before restarting them.
Follow [the restore runbook](restores.md).

## What the experiments prove

### The transaction commits but confirmation is lost

The server may have committed the business row, change-feed entry, and
processed-mutation result even though the client only sees a timeout. The
client retains the mutation because a missing response does not reveal the
remote outcome.

### Blind retry is dangerous

A retry is another execution request. Without idempotency it can create a
duplicate order, charge twice, increment twice, or append another feed event.
Network failure says nothing about whether the first transaction committed.

### Idempotency prevents duplicate effects

Sync-SDK binds a globally unique mutation ID to a canonical fingerprint and
stores its result in the same transaction as the application effect and feed
entry. An identical retry returns that result. Reusing the ID with different
content is rejected. The lost-response test asserts one business row, one
processed result, and one feed entry after restart and retry.

### The database is restored to an earlier state

The restored server may lose rows, feed entries, and mutation results committed
after the backup. A client can therefore hold records and acknowledgements the
server no longer has. Absence from the restored database is not proof that a
mutation never executed.

### The client detects an inconsistent replica

Every authoritative history has an epoch. The restore runbook rotates it before
service resumes. Push and pull compare the saved client epoch and cursor with
the server epoch and high-water mark. A mismatch persists `RecoveryRequired`
and stops synchronization without resetting the replica or outbox. The
cursor-ahead check is only a fallback: without epoch rotation, new writes can
overtake the old cursor and make divergence unobservable.

### Recovery does not silently lose mutations

Recovery downloads an immutable PostgreSQL snapshot into local staging and
promotes records, epoch, and cursor atomically. Never-transmitted mutations are
revalidated and retained. Transmitted mutations with uncertain outcomes are
quarantined. Acknowledged writes absent from the snapshot are reported as
potential data loss. They are neither silently deleted nor automatically
replayed. The old replica remains active if download, integrity validation, or
promotion fails.

This is a fail-closed guarantee, not automatic disaster recovery. Restoring
acknowledged writes lost by the authoritative database requires backup history
or an operator-approved recovery procedure.
