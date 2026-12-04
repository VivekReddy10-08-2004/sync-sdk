"""SQLAlchemy adapter for developer-owned tables and SDK-owned sync metadata.

All participating tables must use the same transactional database. A singleton
metadata row serializes gateway writes, including sequence allocation, so a pull
cursor can never skip a late-committing change. This prioritizes correctness over
write throughput. Schema initialization is an explicit application/setup action.
"""

import asyncio
import json
import math
import sqlite3
import time
from collections.abc import Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol
from uuid import UUID

from pydantic import TypeAdapter, ValidationError
from sqlalchemy import (
    JSON,
    Column,
    DateTime,
    Float,
    Integer,
    MetaData,
    String,
    Table,
    and_,
    delete,
    func,
    insert,
    inspect,
    select,
    text,
    update,
)
from sqlalchemy.exc import DBAPIError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from ..events.ports import (
    CheckpointRegression,
    CoordinatedRelayCheckpointStore,
    RelayLease,
    RelayOwnershipLost,
)
from ..models import (
    MUTATION_FINGERPRINT_VERSION,
    Change,
    ChangeBatch,
    Mutation,
    MutationResult,
    mutation_fingerprint,
    new_epoch,
    validate_epoch,
)
from ..ports import FeedHead, MutationIdentity, MutationRejected, RetryableError
from ..telemetry import PipelineTelemetry, safe_telemetry

sync_metadata = MetaData()
clock = Table(
    "sync_clock",
    sync_metadata,
    Column("id", Integer, primary_key=True),
    Column("sequence", Integer, nullable=False),
    # Nullable only so the column can be added to existing tables; the SDK
    # refuses to serve while it is empty (see initialize_sync_metadata).
    Column("epoch", String(64), nullable=True),
)
versions = Table(
    "sync_versions",
    sync_metadata,
    Column("entity", String(191), primary_key=True),
    Column("entity_id", String(191), primary_key=True),
    Column("version", Integer, nullable=False),
)
processed = Table(
    "sync_processed_mutations",
    sync_metadata,
    Column("mutation_id", String(36), primary_key=True),
    Column("client_id", String(191), nullable=False),
    Column("fingerprint_version", Integer, nullable=True),
    Column("fingerprint", String(64), nullable=True),
    Column("result", JSON, nullable=False),
    Column("processed_at", DateTime(timezone=True), nullable=False),
)
changes = Table(
    "sync_change_log",
    sync_metadata,
    Column("sequence", Integer, primary_key=True, autoincrement=False),
    Column("entity", String(191), nullable=False),
    Column("entity_id", String(191), nullable=False),
    Column("operation", String(16), nullable=False),
    Column("payload", JSON, nullable=False),
    Column("version", Integer, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
    # Epoch the change was committed under; NULL for changes from before epochs.
    Column("epoch", String(64), nullable=True),
)
capture_checkpoints = Table(
    "sync_capture_checkpoints",
    sync_metadata,
    Column("entity", String(191), primary_key=True),
    Column("scanned_at", DateTime(timezone=True), nullable=False),
)
captured_rows = Table(
    "sync_captured_rows",
    sync_metadata,
    Column("entity", String(191), primary_key=True),
    Column("entity_id", String(191), primary_key=True),
    Column("payload", JSON, nullable=False),
)
relay_checkpoints = Table(
    "sync_relay_checkpoints",
    sync_metadata,
    Column("relay", String(191), primary_key=True),
    Column("cursor", Integer, nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False),
)

relay_leases = Table(
    "sync_relay_leases",
    sync_metadata,
    Column("relay", String(191), primary_key=True),
    Column("partition_id", String(191), primary_key=True),
    Column("owner_id", String(191), nullable=True),
    Column("fencing_token", Integer, nullable=False),
    Column("database_epoch", String(64), nullable=False),
    Column("lease_expires_at", Float, nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False),
)

_UPGRADE_COLUMNS = (
    (clock, "epoch"),
    (changes, "epoch"),
    (processed, "fingerprint_version"),
    (processed, "fingerprint"),
)
_METADATA_NOT_INITIALIZED = (
    "Sync metadata is not initialized: run initialize_sync_metadata(engine) or "
    "the SDK migrations before serving traffic"
)

_TRANSIENT_SQLSTATES = frozenset({"40001", "40P01"})
_TRANSIENT_MYSQL_CODES = frozenset({1205, 1213})


def _is_transient_database_error(error: DBAPIError) -> bool:
    if error.connection_invalidated:
        return True
    original = error.orig
    if original is None:
        return False
    sqlstate = getattr(original, "sqlstate", None) or getattr(
        original, "pgcode", None
    )
    if sqlstate in _TRANSIENT_SQLSTATES:
        return True
    code = original.args[0] if original.args else None
    return code in _TRANSIENT_MYSQL_CODES or getattr(
        original, "sqlite_errorcode", None
    ) in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}


def _add_missing_metadata_columns(connection: Any) -> None:
    inspector = inspect(connection)
    for table, name in _UPGRADE_COLUMNS:
        if name in {column["name"] for column in inspector.get_columns(table.name)}:
            continue
        column = table.c[name]
        preparer = connection.dialect.identifier_preparer
        connection.execute(
            text(
                f"ALTER TABLE {preparer.format_table(table)} ADD COLUMN "
                f"{preparer.format_column(column)} "
                f"{column.type.compile(dialect=connection.dialect)}"
            )
        )


async def initialize_sync_metadata(engine: AsyncEngine) -> None:
    """Create or upgrade only SDK tables and the lock row. Run before serving.

    Safe to run on every deployment. It creates missing SDK tables, adds the
    epoch columns to SDK tables created by earlier versions, and gives the
    database its epoch if it has none. It never changes an existing epoch
    (use ``rotate_sync_epoch`` after a restore) and never creates or alters
    business tables. Production applications may include ``sync_metadata``
    in their own migrations instead.
    """
    async with engine.begin() as connection:
        await connection.run_sync(sync_metadata.create_all)
        await connection.run_sync(_add_missing_metadata_columns)
        if (await connection.scalar(select(clock.c.id).where(clock.c.id == 1))) is None:
            await connection.execute(
                insert(clock).values(id=1, sequence=0, epoch=new_epoch())
            )
        else:
            await connection.execute(
                update(clock)
                .where(clock.c.id == 1, clock.c.epoch.is_(None))
                .values(epoch=new_epoch())
            )


async def rotate_sync_epoch(engine: AsyncEngine, *, epoch: str | None = None) -> str:
    """Give the database a new epoch and return it.

    Run this after restoring the database from a backup or snapshot, and
    before any gateway, relay, or capture worker serves it again. Clients
    that synced with the previous epoch then stop with ``RecoveryRequired``
    instead of silently diverging. It takes the gateway write lock, so it
    waits for in-flight batches. ``epoch`` defaults to a random value; a
    given one must be valid and differ from the current epoch.
    """
    replacement = new_epoch() if epoch is None else validate_epoch(epoch)
    async with AsyncSession(engine) as session, session.begin():
        _, current = await _lock_clock(session)
        if current == replacement:
            raise ValueError("The new epoch must differ from the current epoch")
        await session.execute(
            update(clock).where(clock.c.id == 1).values(epoch=replacement)
        )
    return replacement


class SQLAlchemyBinding(Protocol):
    """Custom entity mapping; MUST use this session and MUST NOT commit."""

    async def write(
        self, session: AsyncSession, mutation: Mutation, version: int
    ) -> None: ...


class TableBinding:
    """Map explicitly selected payload fields to application-owned columns.

    Scalar keys use canonical strings. Composite keys use a canonical JSON object
    of primary-key column names and string values, generated by encode_key().
    Complete mapped payloads are required; nonmapped columns remain untouched.
    """

    def __init__(
        self,
        table: Table,
        *,
        fields: Mapping[str, str],
        parse_key: Callable[[str], Any] | None = None,
        key_parsers: Mapping[str, Callable[[str], Any]] | None = None,
        value_decoders: Mapping[str, Callable[[Any], Any]] | None = None,
    ):
        self.keys = list(table.primary_key.columns)
        if not self.keys:
            raise ValueError("A synced table needs a primary key")
        if parse_key is not None and (len(self.keys) != 1 or key_parsers is not None):
            raise ValueError(
                "parse_key is for scalar keys; use key_parsers for composite keys"
            )
        self.table = table
        self.fields = dict(fields)
        names = {column.name for column in self.keys}
        if key_parsers is not None and set(key_parsers) != names:
            raise ValueError("key_parsers must cover exactly the primary-key columns")
        self.key_parsers = (
            dict(key_parsers)
            if key_parsers is not None
            else {
                column.name: parse_key or column.type.python_type
                for column in self.keys
            }
        )
        if len(set(self.fields.values())) != len(self.fields):
            raise ValueError("Payload fields must map to distinct columns")
        if any(
            column not in table.c or column in names for column in self.fields.values()
        ):
            raise ValueError(
                "Mapped columns must exist and cannot include the primary key"
            )

        overrides = dict(value_decoders or {})
        if not set(overrides).issubset(self.fields):
            raise ValueError("value_decoders must refer to registered payload fields")
        self.value_decoders = {}
        for field, column_name in self.fields.items():
            column = table.c[column_name]
            if field in overrides:
                self.value_decoders[field] = overrides[field]
            elif isinstance(column.type, JSON):
                self.value_decoders[field] = lambda value: value
            else:
                self.value_decoders[field] = TypeAdapter(
                    column.type.python_type
                ).validate_python

    def encode_key(self, value: Any) -> str:
        """Generate a stable wire ID from a scalar or a composite-key dictionary."""
        if len(self.keys) == 1:
            encoded = str(value)
        else:
            if not isinstance(value, Mapping) or set(value) != set(self.key_parsers):
                raise ValueError("Supply exactly the composite-key columns")
            encoded = json.dumps(
                {name: str(value[name]) for name in self.key_parsers},
                sort_keys=True,
                separators=(",", ":"),
            )
        self._decode_key(encoded)
        return encoded

    def _decode_key(self, entity_id: str) -> dict[str, Any]:
        try:
            if len(self.keys) == 1:
                raw = {self.keys[0].name: entity_id}
            else:
                raw = json.loads(entity_id)
                if not isinstance(raw, dict) or set(raw) != set(self.key_parsers):
                    raise ValueError("Invalid composite key")
                if json.dumps(raw, sort_keys=True, separators=(",", ":")) != entity_id:
                    raise ValueError("Noncanonical composite key")
            values = {}
            for name, parser in self.key_parsers.items():
                if not isinstance(raw[name], str):
                    raise TypeError("Key parts must be strings")
                value = parser(raw[name])
                if str(value) != raw[name]:
                    raise ValueError("Noncanonical key part")
                values[name] = value
            if len(entity_id) > 191:
                raise ValueError(
                    "Encoded key exceeds SQL metadata limit of 191 characters"
                )
            return values
        except (ValueError, TypeError, OverflowError) as exc:
            raise MutationRejected(
                "Invalid entity ID; use the binding's encode_key() for canonical keys"
            ) from exc

    async def write(
        self, session: AsyncSession, mutation: Mutation, version: int
    ) -> None:
        keys = self._decode_key(mutation.entity_id)
        predicate = and_(*(self.table.c[name] == value for name, value in keys.items()))
        if mutation.operation == "delete":
            await session.execute(delete(self.table).where(predicate))
            return
        if set(mutation.payload) != set(self.fields):
            raise MutationRejected(
                "Payload must contain exactly the registered table fields; configure an Entity schema"
            )
        values: dict[str, Any] = {}
        try:
            for field, value in mutation.payload.items():
                column = self.table.c[self.fields[field]]
                if value is None:
                    if not column.nullable:
                        raise ValueError("Null is not allowed")
                    values[column.name] = None
                else:
                    values[column.name] = self.value_decoders[field](value)
        except (ValueError, TypeError, OverflowError, ValidationError) as exc:
            raise MutationRejected(
                "Payload value is incompatible with the registered column"
            ) from exc
        row = {**keys, **values}
        for constraint in self.table.foreign_key_constraints:
            pairs = [
                (element.parent, element.column) for element in constraint.elements
            ]
            if any(column.name not in row for column, _ in pairs) or any(
                row[column.name] is None for column, _ in pairs
            ):
                continue
            if await session.scalar(
                select(1)
                .select_from(pairs[0][1].table)
                .where(
                    and_(
                        *(remote == row[local.name] for local, remote in pairs)
                    )
                )
                .limit(1)
            ) is None:
                raise MutationRejected("Referenced record does not exist")
        exists = await session.scalar(select(self.keys[0]).where(predicate))
        if exists is None:
            await session.execute(insert(self.table).values(row))
        elif values:
            await session.execute(update(self.table).where(predicate).values(values))

    async def read_rows(
        self,
        session: AsyncSession,
        normalize: Callable[[dict[str, Any]], dict[str, Any]],
    ) -> dict[str, dict[str, Any]]:
        """Read the sync-visible projection used by change capture."""
        selected = [*self.keys]
        selected.extend(self.table.c[name] for name in self.fields.values())
        rows = (
            (await session.execute(select(*selected).order_by(*self.keys)))
            .mappings()
            .all()
        )
        result: dict[str, dict[str, Any]] = {}
        for row in rows:
            if len(self.keys) == 1:
                key: Any = row[self.keys[0].name]
            else:
                key = {column.name: row[column.name] for column in self.keys}
            entity_id = self.encode_key(key)
            payload = {
                field: row[column_name] for field, column_name in self.fields.items()
            }
            result[entity_id] = normalize(payload)
        return result


@dataclass(frozen=True)
class CaptureReport:
    """Work completed by one database change-capture scan."""

    scanned_rows: int = 0
    captured_changes: int = 0
    initialized_entities: int = 0


class SQLAlchemyChangeCapture:
    """Poll registered SQL tables and append outside writes to the sync feed.

    An entity's first scan stores a baseline without publishing its existing rows.
    Later scans publish creates, updates, and deletes. The durable snapshot and feed
    entries are committed together under the same clock lock as gateway writes.
    """

    def __init__(
        self,
        session_factory: Callable[[], AsyncSession],
        bindings: Mapping[str, TableBinding],
        normalizers: Mapping[str, Callable[[dict[str, Any]], dict[str, Any]]],
    ):
        self.session_factory = session_factory
        self.bindings = dict(bindings)
        self.normalizers = dict(normalizers)

    async def capture_once(self) -> CaptureReport:
        scanned_rows = captured_count = initialized_count = 0
        async with self.session_factory() as session, session.begin():
            sequence, epoch = await _lock_clock(session)
            transaction = _Transaction(session, self.bindings, sequence, epoch)
            for entity, binding in self.bindings.items():
                current = await binding.read_rows(session, self.normalizers[entity])
                scanned_rows += len(current)
                initialized = await session.scalar(
                    select(capture_checkpoints.c.entity).where(
                        capture_checkpoints.c.entity == entity
                    )
                )
                if initialized is None:
                    await session.execute(
                        delete(captured_rows).where(captured_rows.c.entity == entity)
                    )
                    await self._save_rows(session, entity, current)
                    await session.execute(
                        insert(capture_checkpoints).values(
                            entity=entity, scanned_at=datetime.now(UTC)
                        )
                    )
                    initialized_count += 1
                    continue

                previous_rows = (
                    (
                        await session.execute(
                            select(
                                captured_rows.c.entity_id,
                                captured_rows.c.payload,
                            ).where(captured_rows.c.entity == entity)
                        )
                    )
                    .mappings()
                    .all()
                )
                previous = {row["entity_id"]: row["payload"] for row in previous_rows}
                for entity_id in sorted(current.keys() | previous.keys()):
                    payload = current.get(entity_id)
                    old_payload = previous.get(entity_id)
                    if payload is None:
                        await transaction.append_captured_change(
                            entity, entity_id, "delete", {}
                        )
                        await session.execute(
                            delete(captured_rows).where(
                                captured_rows.c.entity == entity,
                                captured_rows.c.entity_id == entity_id,
                            )
                        )
                    elif old_payload is None:
                        await transaction.append_captured_change(
                            entity, entity_id, "create", payload
                        )
                        await self._save_row(session, entity, entity_id, payload)
                    elif payload != old_payload:
                        await transaction.append_captured_change(
                            entity, entity_id, "update", payload
                        )
                        await session.execute(
                            update(captured_rows)
                            .where(
                                captured_rows.c.entity == entity,
                                captured_rows.c.entity_id == entity_id,
                            )
                            .values(payload=payload)
                        )
                    else:
                        continue
                    captured_count += 1
                await session.execute(
                    update(capture_checkpoints)
                    .where(capture_checkpoints.c.entity == entity)
                    .values(scanned_at=datetime.now(UTC))
                )
        return CaptureReport(scanned_rows, captured_count, initialized_count)

    async def run(self, *, interval: float = 1.0) -> None:
        """Continuously capture changes until the task is cancelled."""
        if interval <= 0:
            raise ValueError("Capture interval must be greater than zero")
        while True:
            await self.capture_once()
            await asyncio.sleep(interval)

    @staticmethod
    async def _save_row(
        session: AsyncSession, entity: str, entity_id: str, payload: dict[str, Any]
    ) -> None:
        await session.execute(
            insert(captured_rows).values(
                entity=entity, entity_id=entity_id, payload=payload
            )
        )

    @classmethod
    async def _save_rows(
        cls,
        session: AsyncSession,
        entity: str,
        rows: Mapping[str, dict[str, Any]],
    ) -> None:
        for entity_id, payload in rows.items():
            await cls._save_row(session, entity, entity_id, payload)


def _clock_values(row: Any) -> tuple[int, str]:
    if row is None or row.epoch is None:
        raise RuntimeError(_METADATA_NOT_INITIALIZED)
    return int(row.sequence), row.epoch


async def _lock_clock(session: AsyncSession) -> tuple[int, str]:
    """Take the gateway write lock; return the committed sequence and epoch."""
    backend = session.get_bind().dialect.name
    if backend == "sqlite":
        await session.execute(text("BEGIN IMMEDIATE"))
    row = (
        await session.execute(
            select(clock.c.sequence, clock.c.epoch)
            .where(clock.c.id == 1)
            .with_for_update()
        )
    ).one_or_none()
    return _clock_values(row)


async def _database_timestamp(session: AsyncSession) -> float:
    backend = session.get_bind().dialect.name
    queries = {
        "postgresql": "SELECT EXTRACT(EPOCH FROM clock_timestamp())",
        "mysql": "SELECT UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6))",
        "sqlite": "SELECT (julianday('now') - 2440587.5) * 86400.0",
    }
    if backend not in queries:
        raise RuntimeError(f"Relay leases do not support SQL dialect {backend!r}")
    value = await session.scalar(text(queries[backend]))
    if value is None:
        raise RuntimeError("Database did not return its current time")
    return float(value)


class SQLAlchemyStore:
    def __init__(
        self,
        session_factory: Callable[[], AsyncSession],
        bindings: Mapping[str, SQLAlchemyBinding],
        *,
        telemetry: PipelineTelemetry | None = None,
    ):
        self.session_factory, self.bindings = session_factory, dict(bindings)
        self.telemetry = safe_telemetry(telemetry)

    @staticmethod
    def _metric_attributes(
        backend: str, *, operation: str, outcome: str
    ) -> dict[str, str]:
        return {
            "db.system.name": backend,
            "sync.storage.operation": operation,
            "sync.outcome": outcome,
        }

    @asynccontextmanager
    async def transaction(self):
        started = time.perf_counter()
        async with self.session_factory() as session:
            backend = session.get_bind().dialect.name
            span_attributes = {"db.system.name": backend}
            outcome = "ok"
            with self.telemetry.span(
                "sync.storage.transaction", span_attributes
            ) as span:
                try:
                    async with session.begin():
                        sequence, epoch = await _lock_clock(session)
                        yield _Transaction(session, self.bindings, sequence, epoch)
                except BaseException as error:
                    outcome = "error"
                    self.telemetry.count(
                        "sync.storage.failures",
                        attributes=self._metric_attributes(
                            backend, operation="transaction", outcome=outcome
                        ),
                    )
                    if isinstance(error, DBAPIError) and _is_transient_database_error(
                        error
                    ):
                        raise RetryableError(
                            str(error), reason="storage", retry_after=0.1
                        ) from error
                    raise
                finally:
                    attributes = self._metric_attributes(
                        backend, operation="transaction", outcome=outcome
                    )
                    self.telemetry.count(
                        "sync.storage.transactions", attributes=attributes
                    )
                    self.telemetry.record(
                        "sync.storage.transaction.duration",
                        (time.perf_counter() - started) * 1000,
                        attributes,
                    )
                    span.set_attribute("sync.outcome", outcome)

    async def get_changes(self, cursor: int, limit: int) -> ChangeBatch:
        started = time.perf_counter()
        async with self.session_factory() as session:
            backend = session.get_bind().dialect.name
            outcome = "ok"
            try:
                rows = (
                    (
                        await session.execute(
                            select(changes)
                            .where(changes.c.sequence > cursor)
                            .order_by(changes.c.sequence)
                            .limit(limit + 1)
                        )
                    )
                    .mappings()
                    .all()
                )
                batch = [Change.model_validate(dict(row)) for row in rows[:limit]]
                return ChangeBatch(
                    cursor=batch[-1].sequence if batch else cursor,
                    has_more=len(rows) > limit,
                    changes=batch,
                )
            except BaseException:
                outcome = "error"
                self.telemetry.count(
                    "sync.storage.failures",
                    attributes=self._metric_attributes(
                        backend, operation="pull", outcome=outcome
                    ),
                )
                raise
            finally:
                self.telemetry.record(
                    "sync.storage.pull.duration",
                    (time.perf_counter() - started) * 1000,
                    self._metric_attributes(backend, operation="pull", outcome=outcome),
                )

    async def feed_head(self) -> FeedHead:
        """The database epoch and latest committed sequence (no lock taken)."""
        async with self.session_factory() as session:
            row = (
                await session.execute(
                    select(clock.c.sequence, clock.c.epoch).where(clock.c.id == 1)
                )
            ).one_or_none()
        sequence, epoch = _clock_values(row)
        return FeedHead(epoch=epoch, sequence=sequence)

    async def health_check(self) -> bool:
        started = time.perf_counter()
        async with self.session_factory() as session:
            backend = session.get_bind().dialect.name
            outcome = "ok"
            try:
                # Healthy only when the gateway can serve: lock row and epoch set.
                healthy = (
                    await session.scalar(select(clock.c.epoch).where(clock.c.id == 1))
                    is not None
                )
                if not healthy:
                    outcome = "error"
                return healthy
            except (SQLAlchemyError, OSError):
                outcome = "error"
                return False
            finally:
                self.telemetry.record(
                    "sync.storage.health.duration",
                    (time.perf_counter() - started) * 1000,
                    self._metric_attributes(
                        backend, operation="health", outcome=outcome
                    ),
                )

    async def storage_growth(self) -> dict[str, int]:
        """Return server retention counters without changing retention."""
        async with self.session_factory() as session:
            change_count = await session.scalar(select(func.count()).select_from(changes))
            result_count = await session.scalar(select(func.count()).select_from(processed))
            checkpoint_count = await session.scalar(
                select(func.count()).select_from(relay_checkpoints)
            )
        return {
            "change_feed_entries": int(change_count or 0),
            "processed_mutations": int(result_count or 0),
            "relay_checkpoints": int(checkpoint_count or 0),
        }


class SQLAlchemyRelayCheckpoints(CoordinatedRelayCheckpointStore):
    """Durable event-relay progress in ``sync_relay_checkpoints``.

    Lives in the gateway database next to the change log it tracks.
    """

    def __init__(self, session_factory: Callable[[], AsyncSession]):
        self.session_factory = session_factory

    @staticmethod
    async def _save_cursor(session: AsyncSession, relay: str, cursor: int) -> None:
        current = await session.scalar(
            select(relay_checkpoints.c.cursor)
            .where(relay_checkpoints.c.relay == relay)
            .with_for_update()
        )
        if current is None:
            await session.execute(
                insert(relay_checkpoints).values(
                    relay=relay, cursor=cursor, updated_at=datetime.now(UTC)
                )
            )
        elif cursor < current:
            raise CheckpointRegression(
                f"Relay {relay} checkpoint cannot move from {current} to {cursor}"
            )
        elif cursor > current:
            await session.execute(
                update(relay_checkpoints)
                .where(relay_checkpoints.c.relay == relay)
                .values(cursor=cursor, updated_at=datetime.now(UTC))
            )

    @staticmethod
    async def _require(session: AsyncSession, lease: RelayLease) -> float:
        _, epoch = await _lock_clock(session)
        now = await _database_timestamp(session)
        row = (
            (
                await session.execute(
                    select(relay_leases)
                    .where(
                        relay_leases.c.relay == lease.relay,
                        relay_leases.c.partition_id == lease.partition_id,
                    )
                    .with_for_update()
                )
            )
            .mappings()
            .one_or_none()
        )
        if (
            row is None
            or row["owner_id"] != lease.owner_id
            or row["fencing_token"] != lease.fencing_token
            or row["database_epoch"] != lease.database_epoch
            or epoch != lease.database_epoch
            or row["lease_expires_at"] <= now
        ):
            raise RelayOwnershipLost(
                f"Relay {lease.relay} no longer owns partition {lease.partition_id}"
            )
        return now

    async def acquire(
        self,
        relay: str,
        owner_id: str,
        *,
        partition_id: str = "default",
        lease_seconds: float = 30.0,
    ) -> RelayLease | None:
        if (
            not relay
            or not owner_id
            or not partition_id
            or not math.isfinite(lease_seconds)
            or lease_seconds <= 0
        ):
            raise ValueError("Invalid relay lease request")
        async with self.session_factory() as session, session.begin():
            _, epoch = await _lock_clock(session)
            now = await _database_timestamp(session)
            row = (
                (
                    await session.execute(
                        select(relay_leases)
                        .where(
                            relay_leases.c.relay == relay,
                            relay_leases.c.partition_id == partition_id,
                        )
                        .with_for_update()
                    )
                )
                .mappings()
                .one_or_none()
            )
            active = (
                row is not None
                and row["owner_id"] is not None
                and row["database_epoch"] == epoch
                and row["lease_expires_at"] > now
            )
            if active:
                assert row is not None
                if row["owner_id"] != owner_id:
                    return None
                token = int(row["fencing_token"])
            else:
                token = int(row["fencing_token"] if row is not None else 0) + 1
            expires = now + lease_seconds
            values = {
                "owner_id": owner_id,
                "fencing_token": token,
                "database_epoch": epoch,
                "lease_expires_at": expires,
                "updated_at": datetime.now(UTC),
            }
            if row is None:
                await session.execute(
                    insert(relay_leases).values(
                        relay=relay, partition_id=partition_id, **values
                    )
                )
            else:
                await session.execute(
                    update(relay_leases)
                    .where(
                        relay_leases.c.relay == relay,
                        relay_leases.c.partition_id == partition_id,
                    )
                    .values(**values)
                )
            return RelayLease(relay, partition_id, owner_id, token, epoch, expires)

    async def renew(self, lease: RelayLease, *, lease_seconds: float) -> RelayLease:
        if not math.isfinite(lease_seconds) or lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive and finite")
        async with self.session_factory() as session, session.begin():
            now = await self._require(session, lease)
            expires = now + lease_seconds
            await session.execute(
                update(relay_leases)
                .where(
                    relay_leases.c.relay == lease.relay,
                    relay_leases.c.partition_id == lease.partition_id,
                )
                .values(lease_expires_at=expires, updated_at=datetime.now(UTC))
            )
        return RelayLease(
            lease.relay,
            lease.partition_id,
            lease.owner_id,
            lease.fencing_token,
            lease.database_epoch,
            expires,
        )

    async def release(self, lease: RelayLease) -> None:
        async with self.session_factory() as session, session.begin():
            await _lock_clock(session)
            now = await _database_timestamp(session)
            await session.execute(
                update(relay_leases)
                .where(
                    relay_leases.c.relay == lease.relay,
                    relay_leases.c.partition_id == lease.partition_id,
                    relay_leases.c.owner_id == lease.owner_id,
                    relay_leases.c.fencing_token == lease.fencing_token,
                    relay_leases.c.database_epoch == lease.database_epoch,
                )
                .values(
                    owner_id=None,
                    lease_expires_at=now,
                    updated_at=datetime.now(UTC),
                )
            )

    async def validate(self, lease: RelayLease) -> None:
        async with self.session_factory() as session, session.begin():
            await self._require(session, lease)

    async def save_fenced(self, lease: RelayLease, cursor: int) -> None:
        async with self.session_factory() as session, session.begin():
            await self._require(session, lease)
            await self._save_cursor(session, lease.relay, cursor)

    async def load(self, relay: str) -> int:
        async with self.session_factory() as session:
            cursor = await session.scalar(
                select(relay_checkpoints.c.cursor).where(
                    relay_checkpoints.c.relay == relay
                )
            )
            return int(cursor) if cursor is not None else 0

    async def save(self, relay: str, cursor: int) -> None:
        async with self.session_factory() as session, session.begin():
            await self._save_cursor(session, relay, cursor)


class _Transaction:
    def __init__(
        self,
        session: AsyncSession,
        bindings: Mapping[str, SQLAlchemyBinding],
        sequence: int,
        epoch: str,
    ):
        self.session, self.bindings, self.sequence = session, bindings, sequence
        self.epoch = epoch
        self.high_water = sequence
        """Latest committed sequence when this transaction took the lock."""

    async def get_result(self, mutation_id: UUID) -> MutationResult | None:
        result = await self.session.scalar(
            select(processed.c.result).where(
                processed.c.mutation_id == str(mutation_id)
            )
        )
        return MutationResult.model_validate(result) if result is not None else None

    async def get_mutation_identity(
        self, mutation_id: UUID
    ) -> MutationIdentity | None:
        row = (
            await self.session.execute(
                select(
                    processed.c.client_id,
                    processed.c.fingerprint_version,
                    processed.c.fingerprint,
                ).where(processed.c.mutation_id == str(mutation_id))
            )
        ).one_or_none()
        return MutationIdentity(*row) if row is not None else None

    async def get_version(self, entity: str, entity_id: str) -> int:
        return (
            await self.session.scalar(
                select(versions.c.version).where(
                    versions.c.entity == entity, versions.c.entity_id == entity_id
                )
            )
            or 0
        )

    async def write(self, mutation: Mutation, version: int) -> None:
        binding = self.bindings.get(mutation.entity)
        if binding is None:
            raise ValueError(
                f"No storage binding for registered entity: {mutation.entity}"
            )
        await binding.write(self.session, mutation, version)
        predicate = (versions.c.entity == mutation.entity) & (
            versions.c.entity_id == mutation.entity_id
        )
        existing = await self.session.scalar(
            select(versions.c.version).where(predicate)
        )
        if existing is None:
            await self.session.execute(
                insert(versions).values(
                    entity=mutation.entity,
                    entity_id=mutation.entity_id,
                    version=version,
                )
            )
        else:
            await self.session.execute(
                update(versions).where(predicate).values(version=version)
            )
        if isinstance(binding, TableBinding):
            await self._sync_capture_snapshot(mutation)

    async def _sync_capture_snapshot(self, mutation: Mutation) -> None:
        initialized = await self.session.scalar(
            select(capture_checkpoints.c.entity).where(
                capture_checkpoints.c.entity == mutation.entity
            )
        )
        if initialized is None:
            return
        predicate = (captured_rows.c.entity == mutation.entity) & (
            captured_rows.c.entity_id == mutation.entity_id
        )
        existing = await self.session.scalar(
            select(captured_rows.c.entity_id).where(predicate)
        )
        if mutation.operation == "delete":
            if existing is not None:
                await self.session.execute(delete(captured_rows).where(predicate))
        elif existing is None:
            await self.session.execute(
                insert(captured_rows).values(
                    entity=mutation.entity,
                    entity_id=mutation.entity_id,
                    payload=mutation.payload,
                )
            )
        else:
            await self.session.execute(
                update(captured_rows).where(predicate).values(payload=mutation.payload)
            )

    async def append_change(self, mutation: Mutation, version: int) -> None:
        self.sequence += 1
        await self.session.execute(
            insert(changes).values(
                sequence=self.sequence,
                entity=mutation.entity,
                entity_id=mutation.entity_id,
                operation=mutation.operation,
                payload=mutation.payload,
                version=version,
                created_at=datetime.now(UTC),
                epoch=self.epoch,
            )
        )
        await self.session.execute(
            update(clock).where(clock.c.id == 1).values(sequence=self.sequence)
        )

    async def append_captured_change(
        self,
        entity: str,
        entity_id: str,
        operation: str,
        payload: dict[str, Any],
    ) -> None:
        version = await self.get_version(entity, entity_id) + 1
        predicate = (versions.c.entity == entity) & (versions.c.entity_id == entity_id)
        existing = await self.session.scalar(
            select(versions.c.version).where(predicate)
        )
        if existing is None:
            await self.session.execute(
                insert(versions).values(
                    entity=entity, entity_id=entity_id, version=version
                )
            )
        else:
            await self.session.execute(
                update(versions).where(predicate).values(version=version)
            )
        self.sequence += 1
        await self.session.execute(
            insert(changes).values(
                sequence=self.sequence,
                entity=entity,
                entity_id=entity_id,
                operation=operation,
                payload=payload,
                version=version,
                created_at=datetime.now(UTC),
                epoch=self.epoch,
            )
        )
        await self.session.execute(
            update(clock).where(clock.c.id == 1).values(sequence=self.sequence)
        )

    async def save_result(self, mutation: Mutation, result: MutationResult) -> None:
        await self.session.execute(
            insert(processed).values(
                mutation_id=str(mutation.mutation_id),
                client_id=mutation.client_id,
                fingerprint_version=MUTATION_FINGERPRINT_VERSION,
                fingerprint=mutation_fingerprint(mutation),
                result=result.model_dump(mode="json"),
                processed_at=datetime.now(UTC),
            )
        )
