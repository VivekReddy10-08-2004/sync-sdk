"""SQLAlchemy adapter for developer-owned tables and SDK-owned sync metadata.

All participating tables must use the same transactional database. In the default
single-partition mode a singleton metadata row serializes gateway writes,
including sequence allocation, so a pull cursor can never skip a late-committing
change. In partitioned mode each tenant partition has its own clock row, so writes
to different partitions run concurrently while each partition's feed stays in
commit order. Schema initialization is an explicit application/setup action.
"""

import asyncio
import json
import math
import sqlite3
import time
from collections.abc import Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol
from uuid import UUID, uuid4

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
    true,
    update,
)
from sqlalchemy.exc import DBAPIError, IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from ..compatibility import (
    MIGRATION_READY,
    MINIMUM_GATEWAY_VERSION,
    SERVER_SCHEMA_VERSION,
    SchemaCompatibility,
    SchemaCompatibilityError,
    validate_schema_compatibility,
)
from ..events.ports import (
    CheckpointRegression,
    CoordinatedRelayCheckpointStore,
    RelayLease,
    RelayOwnershipLost,
    checkpoint_key,
)
from ..models import (
    MUTATION_FINGERPRINT_VERSION,
    Change,
    ChangeBatch,
    Mutation,
    MutationResult,
    SnapshotDescriptor,
    SnapshotPage,
    SnapshotRecord,
    mutation_fingerprint,
    new_epoch,
    snapshot_checksum,
    validate_epoch,
    validate_partition_id,
)
from ..ports import (
    FeedHead,
    InvalidSnapshotPageToken,
    MutationHistoryEntry,
    MutationIdentity,
    MutationRejected,
    PartitionRef,
    RetryableError,
    SnapshotUnsupported,
    TenantAuthorizationError,
)
from ..telemetry import PipelineTelemetry, safe_telemetry

sync_metadata = MetaData()
schema_compatibility = Table(
    "sync_schema_compatibility",
    sync_metadata,
    Column("id", Integer, primary_key=True),
    Column("schema_version", Integer, nullable=False),
    Column("minimum_gateway_version", String(64), nullable=False),
    Column("migration_state", String(32), nullable=False),
    Column("deployment_mode", String(32), nullable=False),
)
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
    # Tenant that executed the mutation; NULL in single-partition mode.
    Column("tenant_id", String(191), nullable=True),
    Column("epoch", String(64), nullable=True),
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

# Partitioned mode. These tables stay empty in single-partition databases, and
# a partitioned database has no ``sync_clock`` row, so a single-partition
# gateway (of any version) refuses to write to it.
layout = Table(
    "sync_layout",
    sync_metadata,
    Column("id", Integer, primary_key=True),
    Column("epoch", String(64), nullable=False),
    Column("layout_version", Integer, nullable=False),
    Column("max_partitions", Integer, nullable=False),
)
partitions = Table(
    "sync_partitions",
    sync_metadata,
    Column("partition_id", String(64), primary_key=True),
    Column("tenant_id", String(191), nullable=False, unique=True),
    Column("layout_version", Integer, nullable=False),
    Column("sequence", Integer, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
)
partition_versions = Table(
    "sync_partition_versions",
    sync_metadata,
    Column("partition_id", String(64), primary_key=True),
    Column("entity", String(191), primary_key=True),
    Column("entity_id", String(191), primary_key=True),
    Column("version", Integer, nullable=False),
)
partition_changes = Table(
    "sync_partition_change_log",
    sync_metadata,
    Column("partition_id", String(64), primary_key=True),
    Column("sequence", Integer, primary_key=True, autoincrement=False),
    Column("entity", String(191), nullable=False),
    Column("entity_id", String(191), nullable=False),
    Column("operation", String(16), nullable=False),
    Column("payload", JSON, nullable=False),
    Column("version", Integer, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("epoch", String(64), nullable=False),
)
partition_capture_checkpoints = Table(
    "sync_partition_capture_checkpoints",
    sync_metadata,
    Column("partition_id", String(64), primary_key=True),
    Column("entity", String(191), primary_key=True),
    Column("scanned_at", DateTime(timezone=True), nullable=False),
)
partition_captured_rows = Table(
    "sync_partition_captured_rows",
    sync_metadata,
    Column("partition_id", String(64), primary_key=True),
    Column("entity", String(191), primary_key=True),
    Column("entity_id", String(191), primary_key=True),
    Column("payload", JSON, nullable=False),
)

# PostgreSQL-only recovery snapshots. Capture and publication commit together,
# so incomplete sessions are never visible. Pins are metadata for future safe
# retention coordination; this module deliberately provides no pruning path.
snapshot_sessions = Table(
    "sync_snapshot_sessions",
    sync_metadata,
    Column("snapshot_id", String(128), primary_key=True),
    Column("partition_id", String(64), nullable=True),
    Column("projection", String(128), nullable=False),
    Column("epoch", String(64), nullable=False),
    Column("layout_version", Integer, nullable=True),
    Column("high_water", Integer, nullable=False),
    Column("record_count", Integer, nullable=False),
    Column("checksum", String(64), nullable=False),
    Column("expires_at", DateTime(timezone=True), nullable=False),
    Column("status", String(16), nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
)
snapshot_records = Table(
    "sync_snapshot_records",
    sync_metadata,
    Column("snapshot_id", String(128), primary_key=True),
    Column("ordinal", Integer, primary_key=True),
    Column("entity", String(191), nullable=False),
    Column("entity_id", String(191), nullable=False),
    Column("payload", JSON, nullable=False),
    Column("version", Integer, nullable=False),
)
retention_pins = Table(
    "sync_retention_pins",
    sync_metadata,
    Column("snapshot_id", String(128), primary_key=True),
    Column("partition_id", String(64), nullable=True),
    Column("epoch", String(64), nullable=False),
    Column("cursor", Integer, nullable=False),
    Column("expires_at", DateTime(timezone=True), nullable=False),
)

_SNAPSHOT_TTL = timedelta(minutes=15)
_SNAPSHOT_MAX_ACTIVE = 4
_SNAPSHOT_MAX_ROWS = 100_000
_SNAPSHOT_MAX_BYTES = 64 * 1024 * 1024

_UPGRADE_COLUMNS = (
    (clock, "epoch"),
    (changes, "epoch"),
    (processed, "fingerprint_version"),
    (processed, "fingerprint"),
    (processed, "tenant_id"),
    (processed, "epoch"),
)
_METADATA_NOT_INITIALIZED = (
    "Sync metadata is not initialized: run initialize_sync_metadata(engine) or "
    "the SDK migrations before serving traffic"
)
_LAYOUT_NOT_INITIALIZED = (
    "Partitioned sync metadata is not initialized: run "
    "initialize_sync_metadata(engine, partitioned=True) before serving traffic"
)

_TRANSIENT_SQLSTATES = frozenset({"40001", "40P01", "55P03"})
_TRANSIENT_MYSQL_CODES = frozenset({1205, 1213})


def _is_transient_database_error(error: DBAPIError) -> bool:
    if error.connection_invalidated:
        return True
    original = error.orig
    if original is None:
        return False
    sqlstate = getattr(original, "sqlstate", None) or getattr(original, "pgcode", None)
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


def _validate_legacy_sql_metadata(connection: Any) -> None:
    tables = set(inspect(connection).get_table_names())
    existing = tables & {table.name for table in sync_metadata.sorted_tables}
    if not existing or schema_compatibility.name in existing:
        return
    common = {versions.name, processed.name}
    single = common | {clock.name, changes.name}
    partitioned = common | {
        layout.name,
        partitions.name,
        partition_versions.name,
        partition_changes.name,
    }
    if not (single <= existing or partitioned <= existing):
        raise SchemaCompatibilityError(
            "Unrecognized or incomplete legacy sync metadata; "
            "refusing to create a compatibility marker"
        )


async def _validate_sql_session(
    session: AsyncSession, *, partitioned: bool | None
) -> SchemaCompatibility:
    try:
        row = (
            await session.execute(
                select(
                    schema_compatibility.c.schema_version,
                    schema_compatibility.c.minimum_gateway_version,
                    schema_compatibility.c.migration_state,
                    schema_compatibility.c.deployment_mode,
                ).where(schema_compatibility.c.id == 1)
            )
        ).one_or_none()
    except SQLAlchemyError as error:
        raise SchemaCompatibilityError(_METADATA_NOT_INITIALIZED) from error
    if row is None:
        raise SchemaCompatibilityError(_METADATA_NOT_INITIALIZED)
    compatibility = SchemaCompatibility(*row)
    expected = compatibility.deployment_mode == "partitioned"
    validate_schema_compatibility(
        compatibility, partitioned=expected if partitioned is None else partitioned
    )
    return compatibility


async def validate_sql_schema(
    engine: AsyncEngine,
    *,
    partitioned: bool = False,
) -> SchemaCompatibility:
    """Validate persisted SDK metadata without modifying it."""
    try:
        async with engine.connect() as connection:
            row = (
                await connection.execute(
                    select(
                        schema_compatibility.c.schema_version,
                        schema_compatibility.c.minimum_gateway_version,
                        schema_compatibility.c.migration_state,
                        schema_compatibility.c.deployment_mode,
                    ).where(schema_compatibility.c.id == 1)
                )
            ).one_or_none()
    except SQLAlchemyError as error:
        raise SchemaCompatibilityError(_METADATA_NOT_INITIALIZED) from error
    if row is None:
        raise SchemaCompatibilityError(_METADATA_NOT_INITIALIZED)
    compatibility = SchemaCompatibility(*row)
    validate_schema_compatibility(compatibility, partitioned=partitioned)
    return compatibility


async def initialize_sync_metadata(
    engine: AsyncEngine,
    *,
    partitioned: bool = False,
    max_partitions: int = 1024,
) -> None:
    """Create or upgrade only SDK tables and the lock row. Run before serving.

    Safe to run on every deployment. It creates missing SDK tables, adds the
    epoch columns to SDK tables created by earlier versions, and gives the
    database its epoch if it has none. It never changes an existing epoch
    (use ``rotate_sync_epoch`` after a restore) and never creates or alters
    business tables. Production applications may include ``sync_metadata``
    in their own migrations instead.

    ``partitioned=True`` prepares a new database for partitioned mode: it
    creates the layout row (epoch, layout version 1, and the registry bound
    ``max_partitions``) instead of the single-partition clock. A database
    never changes mode: initializing a database that already has the other
    mode's metadata raises ``ValueError`` and changes nothing.
    """
    if isinstance(max_partitions, bool) or max_partitions < 1:
        raise ValueError("max_partitions must be a positive integer")
    async with engine.begin() as connection:
        await connection.run_sync(_validate_legacy_sql_metadata)
        await connection.run_sync(sync_metadata.create_all)
        await connection.run_sync(_add_missing_metadata_columns)
        has_clock = (
            await connection.scalar(select(clock.c.id).where(clock.c.id == 1))
        ) is not None
        has_layout = (
            await connection.scalar(select(layout.c.id).where(layout.c.id == 1))
        ) is not None
        if partitioned:
            if has_clock:
                raise ValueError(
                    "This database already holds a single-partition history; "
                    "partitioned mode is supported only for new databases"
                )
            if not has_layout:
                await connection.execute(
                    insert(layout).values(
                        id=1,
                        epoch=new_epoch(),
                        layout_version=1,
                        max_partitions=max_partitions,
                    )
                )
        elif has_layout:
            raise ValueError(
                "This database is partitioned; initialize it with partitioned=True"
            )
        elif not has_clock:
            await connection.execute(
                insert(clock).values(id=1, sequence=0, epoch=new_epoch())
            )
        else:
            await connection.execute(
                update(clock)
                .where(clock.c.id == 1, clock.c.epoch.is_(None))
                .values(epoch=new_epoch())
            )
        mode = "partitioned" if partitioned else "single"
        marker = await connection.scalar(
            select(schema_compatibility.c.id).where(schema_compatibility.c.id == 1)
        )
        if marker is None:
            await connection.execute(
                insert(schema_compatibility).values(
                    id=1,
                    schema_version=SERVER_SCHEMA_VERSION,
                    minimum_gateway_version=MINIMUM_GATEWAY_VERSION,
                    migration_state=MIGRATION_READY,
                    deployment_mode=mode,
                )
            )
        row = (await connection.execute(select(schema_compatibility))).one()
        validate_schema_compatibility(
            SchemaCompatibility(*row[1:]), partitioned=partitioned
        )


async def _begin_write(session: AsyncSession) -> None:
    # SQLite has no row locks: take the database write lock up front instead.
    if session.get_bind().dialect.name == "sqlite":
        await session.execute(text("BEGIN IMMEDIATE"))


async def _lock_layout(session: AsyncSession, *, exclusive: bool) -> Any:
    """Lock the layout row: shared for writes, exclusive for rotation/provisioning.

    Returns the row, or ``None`` in a single-partition database. Lock order is
    always layout, then partition, then business rows.
    """
    return (
        await session.execute(
            select(layout.c.epoch, layout.c.layout_version, layout.c.max_partitions)
            .where(layout.c.id == 1)
            .with_for_update(read=not exclusive)
        )
    ).one_or_none()


async def _lock_partition(
    session: AsyncSession, partition_id: str, tenant_id: str | None = None
) -> tuple[int, str, int]:
    """Take a partition's write lock; return its sequence, the epoch, and layout.

    The layout row is locked in shared mode first, so an epoch rotation (which
    locks it exclusively) waits for in-flight partition writes, and writes to
    different partitions never wait for each other.
    """
    await _begin_write(session)
    head = await _lock_layout(session, exclusive=False)
    if head is None:
        raise RuntimeError(_LAYOUT_NOT_INITIALIZED)
    query = (
        select(partitions.c.sequence)
        .where(partitions.c.partition_id == partition_id)
        .with_for_update()
    )
    if tenant_id is not None:
        query = query.where(partitions.c.tenant_id == tenant_id)
    sequence = await session.scalar(query)
    if sequence is None:
        raise TenantAuthorizationError("The tenant has no provisioned partition")
    return int(sequence), head.epoch, int(head.layout_version)


async def provision_partition(
    engine: AsyncEngine, tenant_id: str, *, partition_id: str | None = None
) -> PartitionRef:
    """Explicitly give a tenant its partition, and return it.

    Idempotent: an already provisioned tenant gets its existing partition, and
    a partition is never reassigned or reused. Takes the layout lock
    exclusively, so it cannot interleave with an epoch rotation. Refuses when
    the registry already holds ``max_partitions`` partitions. ``partition_id``
    defaults to a random opaque ID, which keeps tenant names out of event IDs
    and client checkpoints.
    """
    if not isinstance(tenant_id, str) or not 1 <= len(tenant_id) <= 191:
        raise ValueError("tenant_id must contain 1 to 191 characters")
    requested = validate_partition_id(partition_id or f"p{uuid4().hex}")
    async with AsyncSession(engine) as session, session.begin():
        await _begin_write(session)
        head = await _lock_layout(session, exclusive=True)
        if head is None:
            raise RuntimeError(_LAYOUT_NOT_INITIALIZED)
        existing = (
            await session.execute(
                select(partitions.c.partition_id, partitions.c.layout_version).where(
                    partitions.c.tenant_id == tenant_id
                )
            )
        ).one_or_none()
        if existing is not None:
            if partition_id is not None and existing.partition_id != partition_id:
                raise ValueError("The tenant already has a different partition")
            return PartitionRef(existing.partition_id, int(existing.layout_version))
        count = await session.scalar(select(func.count()).select_from(partitions))
        if int(count or 0) >= int(head.max_partitions):
            raise ValueError(
                f"The partition registry is full ({head.max_partitions} partitions)"
            )
        if await session.scalar(
            select(partitions.c.partition_id).where(
                partitions.c.partition_id == requested
            )
        ):
            raise ValueError("The partition ID is already in use")
        await session.execute(
            insert(partitions).values(
                partition_id=requested,
                tenant_id=tenant_id,
                layout_version=int(head.layout_version),
                sequence=0,
                created_at=datetime.now(UTC),
            )
        )
        return PartitionRef(requested, int(head.layout_version))


async def rotate_sync_epoch(engine: AsyncEngine, *, epoch: str | None = None) -> str:
    """Give the database a new epoch and return it.

    Run this after restoring the database from a backup or snapshot, and
    before any gateway, relay, or capture worker serves it again. Clients
    that synced with the previous epoch then stop with ``RecoveryRequired``
    instead of silently diverging. It takes the gateway write lock (in
    partitioned mode, the layout lock exclusively), so it waits for in-flight
    batches in every partition. ``epoch`` defaults to a random value; a given
    one must be valid and differ from the current epoch.
    """
    replacement = new_epoch() if epoch is None else validate_epoch(epoch)
    async with AsyncSession(engine) as session, session.begin():
        await _begin_write(session)
        head = await _lock_layout(session, exclusive=True)
        if head is not None:
            if head.epoch == replacement:
                raise ValueError("The new epoch must differ from the current epoch")
            await session.execute(
                update(layout).where(layout.c.id == 1).values(epoch=replacement)
            )
            return replacement
        _, current = await _lock_clock(session, begin=False)
        if current == replacement:
            raise ValueError("The new epoch must differ from the current epoch")
        await session.execute(
            update(clock).where(clock.c.id == 1).values(epoch=replacement)
        )
    return replacement


class SQLAlchemyBinding(Protocol):
    """Custom entity mapping; MUST use this session and MUST NOT commit.

    In partitioned mode ``write`` is also called with ``tenant_id=`` and must
    read and write only that tenant's rows.
    """

    async def write(
        self, session: AsyncSession, mutation: Mutation, version: int
    ) -> None: ...


class TableBinding:
    """Map explicitly selected payload fields to application-owned columns.

    Scalar keys use canonical strings. Composite keys use a canonical JSON object
    of primary-key column names and string values, generated by encode_key().
    Complete mapped payloads are required; nonmapped columns remain untouched.

    ``tenant_column`` makes the table tenant-scoped for partitioned mode. It must
    be part of the primary key, so two tenants can use the same entity ID. It is
    filled from the trusted context, never from the payload, and is not part of
    the wire entity ID. Foreign keys to tables with the same tenant column must
    include it, so a reference can never cross tenants.
    """

    def __init__(
        self,
        table: Table,
        *,
        fields: Mapping[str, str],
        parse_key: Callable[[str], Any] | None = None,
        key_parsers: Mapping[str, Callable[[str], Any]] | None = None,
        value_decoders: Mapping[str, Callable[[Any], Any]] | None = None,
        tenant_column: str | None = None,
    ):
        primary_key = list(table.primary_key.columns)
        self.tenant_column = tenant_column
        if tenant_column is not None:
            if tenant_column not in {column.name for column in primary_key}:
                raise ValueError(
                    "tenant_column must be part of the table's primary key"
                )
            for constraint in table.foreign_key_constraints:
                local = {element.parent.name for element in constraint.elements}
                remote = constraint.referred_table
                if tenant_column in remote.c and tenant_column not in local:
                    raise ValueError(
                        f"Foreign key to {remote.name} must include {tenant_column} "
                        "so references stay within one tenant"
                    )
        self.keys = [column for column in primary_key if column.name != tenant_column]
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
        if tenant_column is not None and tenant_column in self.fields.values():
            raise ValueError("The tenant column cannot be a payload field")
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

    def _scoped_keys(self, entity_id: str, tenant_id: str | None) -> dict[str, Any]:
        keys = self._decode_key(entity_id)
        if self.tenant_column is None:
            if tenant_id is not None:
                raise ValueError("This binding is not tenant-scoped")
            return keys
        if tenant_id is None:
            raise ValueError(
                "This binding is tenant-scoped; use it with a partitioned store"
            )
        return {self.tenant_column: tenant_id, **keys}

    async def write(
        self,
        session: AsyncSession,
        mutation: Mutation,
        version: int,
        *,
        tenant_id: str | None = None,
    ) -> None:
        keys = self._scoped_keys(mutation.entity_id, tenant_id)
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
            if constraint.deferrable and (
                session.get_bind().dialect.name != "sqlite"
                or await session.scalar(text("PRAGMA foreign_keys"))
            ):
                continue
            pairs = [
                (element.parent, element.column) for element in constraint.elements
            ]
            if any(column.name not in row for column, _ in pairs) or any(
                row[column.name] is None for column, _ in pairs
            ):
                continue
            if all(
                remote.table is self.table
                and remote.name in row
                and row[remote.name] == row[local.name]
                for local, remote in pairs
            ):
                continue
            if (
                await session.scalar(
                    select(1)
                    .select_from(pairs[0][1].table)
                    .where(
                        and_(*(remote == row[local.name] for local, remote in pairs))
                    )
                    .limit(1)
                )
                is None
            ):
                raise MutationRejected("Referenced record does not exist")
        exists = await session.scalar(select(self.keys[0]).where(predicate).limit(1))
        if exists is None:
            await session.execute(insert(self.table).values(row))
        elif values:
            await session.execute(update(self.table).where(predicate).values(values))

    async def read_rows(
        self,
        session: AsyncSession,
        normalize: Callable[[dict[str, Any]], dict[str, Any]],
        *,
        tenant_id: str | None = None,
        limit: int | None = None,
    ) -> dict[str, dict[str, Any]]:
        """Read the sync-visible projection used by change capture.

        A tenant-scoped binding reads only ``tenant_id``'s rows.
        """
        selected = [*self.keys]
        selected.extend(self.table.c[name] for name in self.fields.values())
        query = select(*selected).order_by(*self.keys)
        if self.tenant_column is not None:
            if tenant_id is None:
                raise ValueError("A tenant-scoped binding reads one tenant at a time")
            query = query.where(self.table.c[self.tenant_column] == tenant_id)
        if limit is not None:
            query = query.limit(limit)
        rows = (await session.execute(query)).mappings().all()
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

    async def count_unrouted(self, session: AsyncSession) -> int:
        """Rows whose tenant has no provisioned partition (not captured yet)."""
        if self.tenant_column is None:
            return 0
        column = self.table.c[self.tenant_column]
        return int(
            await session.scalar(
                select(func.count())
                .select_from(self.table)
                .where(column.not_in(select(partitions.c.tenant_id)))
            )
            or 0
        )


@dataclass(frozen=True)
class CaptureReport:
    """Work completed by one database change-capture scan."""

    scanned_rows: int = 0
    captured_changes: int = 0
    initialized_entities: int = 0
    unrouted_rows: int = 0
    """Partitioned mode: rows whose tenant has no partition yet; not captured."""


class SQLAlchemyChangeCapture:
    """Poll registered SQL tables and append outside writes to the sync feed.

    An entity's first scan stores a baseline without publishing its existing rows.
    Later scans publish creates, updates, and deletes. The durable snapshot and feed
    entries are committed together under the same clock lock as gateway writes.

    In partitioned mode each provisioned partition is scanned in its own
    transaction under that partition's lock, reading only its tenant's rows
    (routing comes from the row's tenant column, never from a request). Rows of
    tenants without a partition are counted in ``unrouted_rows`` and left
    uncaptured, so they are not lost: a later scan after provisioning
    baselines them. The baseline is per partition and entity.
    """

    def __init__(
        self,
        session_factory: Callable[[], AsyncSession],
        bindings: Mapping[str, TableBinding],
        normalizers: Mapping[str, Callable[[dict[str, Any]], dict[str, Any]]],
        *,
        partitioned: bool = False,
    ):
        self.session_factory = session_factory
        self.bindings = dict(bindings)
        self.normalizers = dict(normalizers)
        self.partitioned = partitioned
        if any(
            (binding.tenant_column is None) == partitioned
            for binding in self.bindings.values()
        ):
            raise ValueError(
                "Partitioned capture needs tenant-scoped bindings, and "
                "single-partition capture needs unscoped ones"
            )

    async def capture_once(self) -> CaptureReport:
        async with self.session_factory() as compatibility_session:
            await _validate_sql_session(
                compatibility_session, partitioned=self.partitioned
            )
        if not self.partitioned:
            async with self.session_factory() as session, session.begin():
                sequence, epoch = await _lock_clock(session)
                transaction = _Transaction(session, self.bindings, sequence, epoch)
                return await self._capture(session, transaction)
        async with self.session_factory() as session:
            scopes = (
                await session.execute(
                    select(partitions.c.partition_id, partitions.c.tenant_id).order_by(
                        partitions.c.partition_id
                    )
                )
            ).all()
            unrouted = 0
            for binding in self.bindings.values():
                unrouted += await binding.count_unrouted(session)
        total = CaptureReport(unrouted_rows=unrouted)
        for partition_id, tenant_id in scopes:
            async with self.session_factory() as session, session.begin():
                sequence, epoch, _ = await _lock_partition(
                    session, partition_id, tenant_id
                )
                transaction = _Transaction(
                    session,
                    self.bindings,
                    sequence,
                    epoch,
                    partition_id=partition_id,
                    tenant_id=tenant_id,
                )
                report = await self._capture(session, transaction)
            total = CaptureReport(
                total.scanned_rows + report.scanned_rows,
                total.captured_changes + report.captured_changes,
                total.initialized_entities + report.initialized_entities,
                unrouted,
            )
        return total

    async def _capture(
        self, session: AsyncSession, transaction: "_Transaction"
    ) -> CaptureReport:
        scanned_rows = captured_count = initialized_count = 0
        checkpoints = transaction._capture_checkpoints
        snapshot = transaction._captured
        for entity, binding in self.bindings.items():
            current = await binding.read_rows(
                session, self.normalizers[entity], tenant_id=transaction.tenant_id
            )
            scanned_rows += len(current)
            initialized = await session.scalar(
                select(checkpoints.c.entity).where(
                    transaction._where(checkpoints, entity=entity)
                )
            )
            if initialized is None:
                await session.execute(
                    delete(snapshot).where(transaction._where(snapshot, entity=entity))
                )
                for baseline_id, baseline in current.items():
                    await self._save_row(
                        session, transaction, entity, baseline_id, baseline
                    )
                await session.execute(
                    insert(checkpoints).values(
                        transaction._row(entity=entity, scanned_at=datetime.now(UTC))
                    )
                )
                initialized_count += 1
                continue

            previous_rows = (
                (
                    await session.execute(
                        select(snapshot.c.entity_id, snapshot.c.payload).where(
                            transaction._where(snapshot, entity=entity)
                        )
                    )
                )
                .mappings()
                .all()
            )
            previous = {row["entity_id"]: row["payload"] for row in previous_rows}
            for entity_id in sorted(current.keys() | previous.keys()):
                payload = current.get(entity_id)
                old_payload = previous.get(entity_id)
                where = transaction._where(snapshot, entity=entity, entity_id=entity_id)
                if payload is None:
                    await transaction.append_captured_change(
                        entity, entity_id, "delete", {}
                    )
                    await session.execute(delete(snapshot).where(where))
                elif old_payload is None:
                    await transaction.append_captured_change(
                        entity, entity_id, "create", payload
                    )
                    await self._save_row(
                        session, transaction, entity, entity_id, payload
                    )
                elif payload != old_payload:
                    await transaction.append_captured_change(
                        entity, entity_id, "update", payload
                    )
                    await session.execute(
                        update(snapshot).where(where).values(payload=payload)
                    )
                else:
                    continue
                captured_count += 1
            await session.execute(
                update(checkpoints)
                .where(transaction._where(checkpoints, entity=entity))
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
        session: AsyncSession,
        transaction: "_Transaction",
        entity: str,
        entity_id: str,
        payload: dict[str, Any],
    ) -> None:
        await session.execute(
            insert(transaction._captured).values(
                transaction._row(entity=entity, entity_id=entity_id, payload=payload)
            )
        )


def _clock_values(row: Any) -> tuple[int, str]:
    if row is None or row.epoch is None:
        raise RuntimeError(_METADATA_NOT_INITIALIZED)
    return int(row.sequence), row.epoch


async def _lock_clock(session: AsyncSession, *, begin: bool = True) -> tuple[int, str]:
    """Take the gateway write lock; return the committed sequence and epoch."""
    if begin:
        await _begin_write(session)
    row = (
        await session.execute(
            select(clock.c.sequence, clock.c.epoch)
            .where(clock.c.id == 1)
            .with_for_update()
        )
    ).one_or_none()
    return _clock_values(row)


async def _coordination_epoch(session: AsyncSession) -> str:
    """Lock against epoch rotation and return the epoch, in either mode.

    Partitioned databases take the layout lock in shared mode, so relay lease
    operations never wait for partition writes; single-partition databases
    take the clock lock, as rotation does.
    """
    await _validate_sql_session(session, partitioned=None)
    await _begin_write(session)
    head = await _lock_layout(session, exclusive=False)
    if head is not None:
        return str(head.epoch)
    _, epoch = await _lock_clock(session, begin=False)
    return epoch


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
    """Gateway storage on SQLAlchemy, in single-partition or partitioned mode.

    ``partitioned=True`` gives each provisioned tenant its own clock row and
    change feed. Every ``TableBinding`` must then be tenant-scoped
    (``tenant_column``). The database must have been initialized with
    ``initialize_sync_metadata(engine, partitioned=True)``.
    """

    def __init__(
        self,
        session_factory: Callable[[], AsyncSession],
        bindings: Mapping[str, SQLAlchemyBinding],
        *,
        telemetry: PipelineTelemetry | None = None,
        partitioned: bool = False,
        lock_wait_timeout: float | None = None,
        snapshot_projection: str | None = None,
        snapshot_normalizers: Mapping[str, Callable[[dict[str, Any]], dict[str, Any]]]
        | None = None,
    ):
        if lock_wait_timeout is not None and (
            isinstance(lock_wait_timeout, bool)
            or not math.isfinite(lock_wait_timeout)
            or lock_wait_timeout <= 0
        ):
            raise ValueError("lock_wait_timeout must be positive and finite")
        self.session_factory, self.bindings = session_factory, dict(bindings)
        self.telemetry = safe_telemetry(telemetry)
        self.partitioned = partitioned
        self.lock_wait_timeout = lock_wait_timeout
        if snapshot_projection is not None and not 1 <= len(snapshot_projection) <= 128:
            raise ValueError("snapshot_projection must contain 1 to 128 characters")
        self.snapshot_projection = snapshot_projection
        self.snapshot_normalizers = dict(snapshot_normalizers or {})
        unscoped = sorted(
            name
            for name, binding in self.bindings.items()
            if isinstance(binding, TableBinding)
            and (binding.tenant_column is None) == partitioned
        )
        if unscoped:
            raise ValueError(
                f"Bindings {unscoped} must "
                + ("set tenant_column" if partitioned else "not set tenant_column")
                + (" in partitioned mode" if partitioned else " without partitions")
            )

    async def validate_schema(self) -> SchemaCompatibility:
        async with self.session_factory() as session:
            return await _validate_sql_session(session, partitioned=self.partitioned)

    async def partition_for(self, tenant_id: str) -> PartitionRef:
        """Return the tenant's provisioned partition (partitioned mode only)."""
        if not self.partitioned:
            raise ValueError("partition_for() needs a partitioned store")
        async with self.session_factory() as session:
            row = (
                await session.execute(
                    select(
                        partitions.c.partition_id, partitions.c.layout_version
                    ).where(partitions.c.tenant_id == tenant_id)
                )
            ).one_or_none()
        if row is None:
            raise TenantAuthorizationError("The tenant has no provisioned partition")
        return PartitionRef(row.partition_id, int(row.layout_version))

    async def partition_ids(
        self, limit: int = 1000, after: str | None = None
    ) -> list[str]:
        """A bounded page of partitions, for trusted relays and capture."""
        if not 1 <= limit <= 1000:
            raise ValueError("partition discovery limit must be between 1 and 1000")
        query = select(partitions.c.partition_id).order_by(partitions.c.partition_id)
        if after is not None:
            query = query.where(partitions.c.partition_id > after)
        async with self.session_factory() as session:
            return list(await session.scalars(query.limit(limit)))

    @staticmethod
    def _metric_attributes(
        backend: str, *, operation: str, outcome: str
    ) -> dict[str, str]:
        return {
            "db.system.name": backend,
            "sync.storage.operation": operation,
            "sync.outcome": outcome,
        }

    async def _configure_lock_wait(self, session: AsyncSession) -> int | None:
        if self.lock_wait_timeout is None:
            return None
        backend = session.get_bind().dialect.name
        if backend == "postgresql":
            milliseconds = max(1, math.ceil(self.lock_wait_timeout * 1000))
            await session.execute(text(f"SET LOCAL lock_timeout = {milliseconds}"))
        elif backend == "mysql":
            previous = int(
                await session.scalar(text("SELECT @@SESSION.innodb_lock_wait_timeout"))
            )
            seconds = max(1, math.ceil(self.lock_wait_timeout))
            await session.execute(
                text(f"SET SESSION innodb_lock_wait_timeout = {seconds}")
            )
            return previous
        return None

    @staticmethod
    async def _restore_mysql_lock_wait(
        session: AsyncSession, previous: int, *, suppress: bool
    ) -> None:
        try:
            await session.execute(
                text(f"SET SESSION innodb_lock_wait_timeout = {previous}")
            )
            await session.commit()
        except BaseException:
            await session.invalidate()
            if not suppress:
                raise

    @asynccontextmanager
    async def transaction(
        self, partition_id: str | None = None, *, tenant_id: str | None = None
    ):
        if self.partitioned != (partition_id is not None) or (
            (partition_id is None) != (tenant_id is None)
        ):
            raise ValueError(
                "A partitioned store needs a partition and tenant; "
                "a single-partition store takes neither"
            )
        started = time.perf_counter()
        async with self.session_factory() as session:
            backend = session.get_bind().dialect.name
            span_attributes = {"db.system.name": backend}
            outcome = "ok"
            with self.telemetry.span(
                "sync.storage.transaction", span_attributes
            ) as span:
                mysql_lock_wait: int | None = None
                try:
                    async with session.begin():
                        mysql_lock_wait = await self._configure_lock_wait(session)
                        if partition_id is None:
                            sequence, epoch = await _lock_clock(session)
                        else:
                            sequence, epoch, _ = await _lock_partition(
                                session, partition_id, tenant_id
                            )
                        self.telemetry.record(
                            "sync.storage.lock_wait.duration",
                            (time.perf_counter() - started) * 1000,
                            {"db.system.name": backend},
                        )
                        yield _Transaction(
                            session,
                            self.bindings,
                            sequence,
                            epoch,
                            partition_id=partition_id,
                            tenant_id=tenant_id,
                        )
                except BaseException as error:
                    if mysql_lock_wait is not None:
                        await self._restore_mysql_lock_wait(
                            session, mysql_lock_wait, suppress=True
                        )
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
                else:
                    if mysql_lock_wait is not None:
                        await self._restore_mysql_lock_wait(
                            session, mysql_lock_wait, suppress=False
                        )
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

    async def get_changes(
        self, cursor: int, limit: int, *, partition_id: str | None = None
    ) -> ChangeBatch:
        if self.partitioned != (partition_id is not None):
            raise ValueError("A partitioned store reads one partition at a time")
        table = changes if partition_id is None else partition_changes
        query = select(table).where(table.c.sequence > cursor)
        if partition_id is not None:
            query = query.where(table.c.partition_id == partition_id)
        started = time.perf_counter()
        async with self.session_factory() as session:
            backend = session.get_bind().dialect.name
            outcome = "ok"
            try:
                rows = (
                    (
                        await session.execute(
                            query.order_by(table.c.sequence).limit(limit + 1)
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

    async def feed_head(self, partition_id: str | None = None) -> FeedHead:
        """The database epoch and latest committed sequence (no lock taken).

        In partitioned mode, the sequence is ``partition_id``'s, read together
        with the epoch and layout version in one statement.
        """
        if self.partitioned != (partition_id is not None):
            raise ValueError("A partitioned store reports one partition's head")
        async with self.session_factory() as session:
            if partition_id is None:
                row = (
                    await session.execute(
                        select(clock.c.sequence, clock.c.epoch).where(clock.c.id == 1)
                    )
                ).one_or_none()
                sequence, epoch = _clock_values(row)
                return FeedHead(epoch=epoch, sequence=sequence)
            head = (
                await session.execute(
                    select(
                        layout.c.epoch, layout.c.layout_version, partitions.c.sequence
                    )
                    # One layout row joined to one partition row, in one snapshot.
                    .select_from(layout.join(partitions, true()))
                    .where(layout.c.id == 1, partitions.c.partition_id == partition_id)
                )
            ).one_or_none()
        if head is None:
            raise TenantAuthorizationError("The tenant has no provisioned partition")
        return FeedHead(
            epoch=head.epoch,
            sequence=int(head.sequence),
            partition_id=partition_id,
            layout_version=int(head.layout_version),
        )

    async def mutation_history(self, mutation_id: UUID) -> MutationHistoryEntry | None:
        """Read one globally unique ledger row without exposing another identity."""
        async with self.session_factory() as session:
            row = (
                await session.execute(
                    select(
                        processed.c.client_id,
                        processed.c.fingerprint_version,
                        processed.c.fingerprint,
                        processed.c.tenant_id,
                        processed.c.result,
                        processed.c.epoch,
                    ).where(processed.c.mutation_id == str(mutation_id))
                )
            ).one_or_none()
        if row is None:
            return None
        return MutationHistoryEntry(
            MutationIdentity(row[0], row[1], row[2], row[3]),
            MutationResult.model_validate(row[4]),
            row[5],
        )

    @staticmethod
    def _snapshot_descriptor(row: Any) -> SnapshotDescriptor:
        return SnapshotDescriptor(
            snapshot_id=row.snapshot_id,
            epoch=row.epoch,
            high_water=int(row.high_water),
            projection=row.projection,
            record_count=int(row.record_count),
            checksum=row.checksum,
            expires_at=row.expires_at,
            partition_id=row.partition_id,
            layout_version=row.layout_version,
        )

    @staticmethod
    async def _cleanup_expired_snapshots(session: AsyncSession, now: datetime) -> None:
        expired = list(
            await session.scalars(
                select(snapshot_sessions.c.snapshot_id).where(
                    snapshot_sessions.c.expires_at <= now
                )
            )
        )
        if not expired:
            return
        await session.execute(
            delete(snapshot_records).where(snapshot_records.c.snapshot_id.in_(expired))
        )
        await session.execute(
            delete(retention_pins).where(retention_pins.c.snapshot_id.in_(expired))
        )
        await session.execute(
            delete(snapshot_sessions).where(
                snapshot_sessions.c.snapshot_id.in_(expired)
            )
        )

    def _require_postgresql_snapshots(self, session: AsyncSession) -> None:
        if (
            self.snapshot_projection is None
            or session.get_bind().dialect.name != "postgresql"
            or any(
                not isinstance(binding, TableBinding)
                for binding in self.bindings.values()
            )
        ):
            raise SnapshotUnsupported()

    async def _snapshot_head(
        self, session: AsyncSession, partition_id: str | None
    ) -> tuple[int, str, int | None, str | None]:
        if self.partitioned != (partition_id is not None):
            raise ValueError("A partitioned snapshot requires one partition")
        if partition_id is None:
            row = (
                await session.execute(
                    select(clock.c.sequence, clock.c.epoch)
                    .where(clock.c.id == 1)
                    .with_for_update()
                )
            ).one_or_none()
            sequence, epoch = _clock_values(row)
            return sequence, epoch, None, None
        head = await _lock_layout(session, exclusive=False)
        row = (
            await session.execute(
                select(
                    partitions.c.sequence,
                    partitions.c.tenant_id,
                    partitions.c.layout_version,
                )
                .where(partitions.c.partition_id == partition_id)
                .with_for_update()
            )
        ).one_or_none()
        if head is None or row is None:
            raise TenantAuthorizationError("The tenant has no provisioned partition")
        return (
            int(row.sequence),
            str(head.epoch),
            int(row.layout_version),
            str(row.tenant_id),
        )

    async def _snapshot_generation(
        self, session: AsyncSession, partition_id: str | None
    ) -> tuple[str, int | None]:
        if partition_id is None:
            epoch = await session.scalar(select(clock.c.epoch).where(clock.c.id == 1))
            if epoch is None:
                raise RuntimeError(_METADATA_NOT_INITIALIZED)
            return str(epoch), None
        row = (
            await session.execute(
                select(layout.c.epoch, partitions.c.layout_version)
                .select_from(layout.join(partitions, true()))
                .where(
                    layout.c.id == 1,
                    partitions.c.partition_id == partition_id,
                )
            )
        ).one_or_none()
        if row is None:
            raise TenantAuthorizationError("The tenant has no provisioned partition")
        return str(row.epoch), int(row.layout_version)

    async def _snapshot_versions(
        self,
        session: AsyncSession,
        entity: str,
        entity_ids: list[str],
        partition_id: str | None,
    ) -> dict[str, int]:
        table = versions if partition_id is None else partition_versions
        found: dict[str, int] = {}
        for offset in range(0, len(entity_ids), 1000):
            query = select(table.c.entity_id, table.c.version).where(
                table.c.entity == entity,
                table.c.entity_id.in_(entity_ids[offset : offset + 1000]),
            )
            if partition_id is not None:
                query = query.where(table.c.partition_id == partition_id)
            for entity_id, version in await session.execute(query):
                found[str(entity_id)] = int(version)
        return found

    async def create_snapshot(
        self, *, projection: str, partition_id: str | None = None
    ) -> SnapshotDescriptor:
        """Materialize one bounded PostgreSQL view under the feed-head lock.

        Enabling this capability asserts that registered rows are changed only
        through the gateway, or that the host has quiesced outside writers.
        """
        async with self.session_factory() as session, session.begin():
            self._require_postgresql_snapshots(session)
            if projection != self.snapshot_projection:
                raise SnapshotUnsupported()
            await session.execute(
                text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            )
            await session.execute(text("SET LOCAL lock_timeout = '1s'"))
            try:
                # Take the quota lock before the first repeatable-read snapshot.
                await session.execute(
                    text(
                        "LOCK TABLE sync_snapshot_sessions IN SHARE ROW EXCLUSIVE MODE"
                    )
                )
                (
                    high_water,
                    epoch,
                    layout_version,
                    tenant_id,
                ) = await self._snapshot_head(session, partition_id)
            except DBAPIError as error:
                if _is_transient_database_error(error):
                    raise RetryableError(
                        "Snapshot capture is busy", reason="storage", retry_after=1
                    ) from error
                raise
            now = await session.scalar(select(func.clock_timestamp()))
            if not isinstance(now, datetime):
                raise TypeError("PostgreSQL did not return its current time")
            await self._cleanup_expired_snapshots(session, now)
            scope = (
                snapshot_sessions.c.partition_id.is_(None)
                if partition_id is None
                else snapshot_sessions.c.partition_id == partition_id
            )
            existing = (
                await session.execute(
                    select(snapshot_sessions).where(
                        scope,
                        snapshot_sessions.c.projection == projection,
                        snapshot_sessions.c.epoch == epoch,
                        snapshot_sessions.c.status == "ready",
                        snapshot_sessions.c.expires_at > now,
                    )
                )
            ).one_or_none()
            if existing is not None:
                return self._snapshot_descriptor(existing)
            active = await session.scalar(
                select(func.count())
                .select_from(snapshot_sessions)
                .where(
                    snapshot_sessions.c.status == "ready",
                    snapshot_sessions.c.expires_at > now,
                )
            )
            if int(active or 0) >= _SNAPSHOT_MAX_ACTIVE:
                raise RetryableError(
                    "The snapshot session limit is reached",
                    reason="overloaded",
                    retry_after=1,
                )

            records: list[SnapshotRecord] = []
            encoded_bytes = 0
            for entity, binding in sorted(self.bindings.items()):
                assert isinstance(binding, TableBinding)
                remaining = _SNAPSHOT_MAX_ROWS - len(records)
                rows = await binding.read_rows(
                    session,
                    self.snapshot_normalizers[entity],
                    tenant_id=tenant_id,
                    limit=remaining + 1,
                )
                if len(rows) > remaining:
                    raise SnapshotUnsupported()
                entity_ids = list(rows)
                entity_versions = await self._snapshot_versions(
                    session, entity, entity_ids, partition_id
                )
                if set(entity_versions) != set(entity_ids):
                    raise SnapshotUnsupported()
                for entity_id, payload in rows.items():
                    record = SnapshotRecord(
                        entity=entity,
                        entity_id=entity_id,
                        payload=payload,
                        version=entity_versions[entity_id],
                    )
                    encoded_bytes += len(record.model_dump_json().encode())
                    if encoded_bytes > _SNAPSHOT_MAX_BYTES:
                        raise SnapshotUnsupported()
                    records.append(record)
            records.sort(key=lambda record: (record.entity, record.entity_id))
            snapshot_id = uuid4().hex
            checksum = snapshot_checksum(records)
            expires_at = now + _SNAPSHOT_TTL
            await session.execute(
                insert(snapshot_sessions).values(
                    snapshot_id=snapshot_id,
                    partition_id=partition_id,
                    projection=projection,
                    epoch=epoch,
                    layout_version=layout_version,
                    high_water=high_water,
                    record_count=len(records),
                    checksum=checksum,
                    expires_at=expires_at,
                    status="ready",
                    created_at=now,
                )
            )
            if records:
                await session.execute(
                    insert(snapshot_records),
                    [
                        {
                            "snapshot_id": snapshot_id,
                            "ordinal": ordinal,
                            **record.model_dump(mode="json"),
                        }
                        for ordinal, record in enumerate(records)
                    ],
                )
            await session.execute(
                insert(retention_pins).values(
                    snapshot_id=snapshot_id,
                    partition_id=partition_id,
                    epoch=epoch,
                    cursor=high_water,
                    expires_at=expires_at,
                )
            )
            return SnapshotDescriptor(
                snapshot_id=snapshot_id,
                epoch=epoch,
                high_water=high_water,
                projection=projection,
                record_count=len(records),
                checksum=checksum,
                expires_at=expires_at,
                partition_id=partition_id,
                layout_version=layout_version,
            )

    async def read_snapshot(
        self,
        snapshot_id: str,
        page_token: str | None,
        limit: int,
        *,
        partition_id: str | None = None,
    ) -> SnapshotPage:
        async with self.session_factory() as session, session.begin():
            self._require_postgresql_snapshots(session)
            now = await session.scalar(select(func.clock_timestamp()))
            if not isinstance(now, datetime):
                raise TypeError("PostgreSQL did not return its current time")
            await self._cleanup_expired_snapshots(session, now)
            scope = (
                snapshot_sessions.c.partition_id.is_(None)
                if partition_id is None
                else snapshot_sessions.c.partition_id == partition_id
            )
            row = (
                await session.execute(
                    select(snapshot_sessions).where(
                        snapshot_sessions.c.snapshot_id == snapshot_id,
                        scope,
                        snapshot_sessions.c.status == "ready",
                    )
                )
            ).one_or_none()
            if row is None or row.projection != self.snapshot_projection:
                raise RetryableError(
                    "The snapshot session expired or is unavailable",
                    reason="protocol",
                    retry_after=0,
                )
            epoch, layout_version = await self._snapshot_generation(
                session, partition_id
            )
            if epoch != row.epoch or layout_version != row.layout_version:
                raise RetryableError(
                    "The database generation changed during snapshot recovery",
                    reason="protocol",
                    retry_after=0,
                )
            if page_token is None:
                start = 0
            else:
                token_snapshot, _, ordinal = page_token.partition(":")
                if (
                    token_snapshot != snapshot_id
                    or not ordinal.isascii()
                    or not ordinal.isdigit()
                    or len(ordinal) > len(str(_SNAPSHOT_MAX_ROWS))
                ):
                    raise InvalidSnapshotPageToken("Invalid snapshot page token")
                start = int(ordinal)
            if start < 0 or start > int(row.record_count):
                raise InvalidSnapshotPageToken("Invalid snapshot page token")
            result = (
                await session.execute(
                    select(snapshot_records)
                    .where(
                        snapshot_records.c.snapshot_id == snapshot_id,
                        snapshot_records.c.ordinal >= start,
                    )
                    .order_by(snapshot_records.c.ordinal)
                    .limit(limit)
                )
            ).mappings()
            records = [
                SnapshotRecord(
                    entity=item["entity"],
                    entity_id=item["entity_id"],
                    payload=item["payload"],
                    version=item["version"],
                )
                for item in result
            ]
            end = start + len(records)
            return SnapshotPage(
                snapshot_id=snapshot_id,
                page_token=page_token,
                next_page_token=(
                    f"{snapshot_id}:{end}" if end < int(row.record_count) else None
                ),
                records=records,
                checksum=snapshot_checksum(records),
            )

    async def close_snapshot(
        self, snapshot_id: str, *, partition_id: str | None = None
    ) -> None:
        """Leave shared immutable sessions pinned until their bounded TTL."""
        async with self.session_factory() as session:
            self._require_postgresql_snapshots(session)

    async def health_check(self) -> bool:
        started = time.perf_counter()
        async with self.session_factory() as session:
            backend = session.get_bind().dialect.name
            outcome = "ok"
            try:
                # Healthy only when the gateway can serve: lock row and epoch set.
                head = layout if self.partitioned else clock
                healthy = (
                    await session.scalar(select(head.c.epoch).where(head.c.id == 1))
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
            feed = partition_changes if self.partitioned else changes
            change_count = await session.scalar(select(func.count()).select_from(feed))
            result_count = await session.scalar(
                select(func.count()).select_from(processed)
            )
            checkpoint_count = await session.scalar(
                select(func.count()).select_from(relay_checkpoints)
            )
            snapshot_count = pin_count = None
            if self.snapshot_projection is not None:
                snapshot_count = await session.scalar(
                    select(func.count()).select_from(snapshot_sessions)
                )
                pin_count = await session.scalar(
                    select(func.count()).select_from(retention_pins)
                )
        growth = {
            "change_feed_entries": int(change_count or 0),
            "processed_mutations": int(result_count or 0),
            "relay_checkpoints": int(checkpoint_count or 0),
        }
        if snapshot_count is not None:
            growth["snapshot_sessions"] = int(snapshot_count)
            growth["retention_pins"] = int(pin_count or 0)
        return growth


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
        epoch = await _coordination_epoch(session)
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
            epoch = await _coordination_epoch(session)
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
            await _coordination_epoch(session)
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
            await self._save_cursor(
                session, checkpoint_key(lease.relay, lease.partition_id), cursor
            )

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
    """One gateway batch, in the single feed or in one tenant partition.

    In partitioned mode every key includes ``partition_id``, and business
    rows are scoped to ``tenant_id``; processed mutations stay global.
    """

    def __init__(
        self,
        session: AsyncSession,
        bindings: Mapping[str, SQLAlchemyBinding],
        sequence: int,
        epoch: str,
        *,
        partition_id: str | None = None,
        tenant_id: str | None = None,
    ):
        self.session, self.bindings, self.sequence = session, bindings, sequence
        self.epoch = epoch
        self.high_water = sequence
        """Latest committed sequence when this transaction took the lock."""
        self.partition_id, self.tenant_id = partition_id, tenant_id
        partitioned = partition_id is not None
        self._versions = partition_versions if partitioned else versions
        self._changes = partition_changes if partitioned else changes
        self._captured = partition_captured_rows if partitioned else captured_rows
        self._capture_checkpoints = (
            partition_capture_checkpoints if partitioned else capture_checkpoints
        )

    def _where(self, table: Table, **columns: Any) -> Any:
        clauses = [table.c[name] == value for name, value in columns.items()]
        if self.partition_id is not None:
            clauses.append(table.c.partition_id == self.partition_id)
        return and_(*clauses)

    def _row(self, **values: Any) -> dict[str, Any]:
        if self.partition_id is not None:
            values["partition_id"] = self.partition_id
        return values

    async def get_result(self, mutation_id: UUID) -> MutationResult | None:
        result = await self.session.scalar(
            select(processed.c.result).where(
                processed.c.mutation_id == str(mutation_id)
            )
        )
        return MutationResult.model_validate(result) if result is not None else None

    async def get_mutation_identity(self, mutation_id: UUID) -> MutationIdentity | None:
        row = (
            await self.session.execute(
                select(
                    processed.c.client_id,
                    processed.c.fingerprint_version,
                    processed.c.fingerprint,
                    processed.c.tenant_id,
                ).where(processed.c.mutation_id == str(mutation_id))
            )
        ).one_or_none()
        return MutationIdentity(*row) if row is not None else None

    async def get_version(self, entity: str, entity_id: str) -> int:
        return (
            await self.session.scalar(
                select(self._versions.c.version).where(
                    self._where(self._versions, entity=entity, entity_id=entity_id)
                )
            )
            or 0
        )

    async def _set_version(self, entity: str, entity_id: str, version: int) -> None:
        predicate = self._where(self._versions, entity=entity, entity_id=entity_id)
        existing = await self.session.scalar(
            select(self._versions.c.version).where(predicate)
        )
        if existing is None:
            await self.session.execute(
                insert(self._versions).values(
                    self._row(entity=entity, entity_id=entity_id, version=version)
                )
            )
        else:
            await self.session.execute(
                update(self._versions).where(predicate).values(version=version)
            )

    async def write(self, mutation: Mutation, version: int) -> None:
        binding = self.bindings.get(mutation.entity)
        if binding is None:
            raise ValueError(
                f"No storage binding for registered entity: {mutation.entity}"
            )
        if self.tenant_id is None:
            await binding.write(self.session, mutation, version)
        else:
            custom: Any = binding
            await custom.write(
                self.session, mutation, version, tenant_id=self.tenant_id
            )
        await self._set_version(mutation.entity, mutation.entity_id, version)
        if isinstance(binding, TableBinding):
            await self._sync_capture_snapshot(mutation)

    async def _sync_capture_snapshot(self, mutation: Mutation) -> None:
        initialized = await self.session.scalar(
            select(self._capture_checkpoints.c.entity).where(
                self._where(self._capture_checkpoints, entity=mutation.entity)
            )
        )
        if initialized is None:
            return
        predicate = self._where(
            self._captured, entity=mutation.entity, entity_id=mutation.entity_id
        )
        existing = await self.session.scalar(
            select(self._captured.c.entity_id).where(predicate)
        )
        if mutation.operation == "delete":
            if existing is not None:
                await self.session.execute(delete(self._captured).where(predicate))
        elif existing is None:
            await self.session.execute(
                insert(self._captured).values(
                    self._row(
                        entity=mutation.entity,
                        entity_id=mutation.entity_id,
                        payload=mutation.payload,
                    )
                )
            )
        else:
            await self.session.execute(
                update(self._captured).where(predicate).values(payload=mutation.payload)
            )

    async def _append(
        self,
        entity: str,
        entity_id: str,
        operation: str,
        payload: dict[str, Any],
        version: int,
    ) -> None:
        self.sequence += 1
        await self.session.execute(
            insert(self._changes).values(
                self._row(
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
        )
        if self.partition_id is None:
            await self.session.execute(
                update(clock).where(clock.c.id == 1).values(sequence=self.sequence)
            )
        else:
            await self.session.execute(
                update(partitions)
                .where(partitions.c.partition_id == self.partition_id)
                .values(sequence=self.sequence)
            )

    async def append_change(self, mutation: Mutation, version: int) -> None:
        await self._append(
            mutation.entity,
            mutation.entity_id,
            mutation.operation,
            mutation.payload,
            version,
        )

    async def append_captured_change(
        self,
        entity: str,
        entity_id: str,
        operation: str,
        payload: dict[str, Any],
    ) -> None:
        version = await self.get_version(entity, entity_id) + 1
        await self._set_version(entity, entity_id, version)
        await self._append(entity, entity_id, operation, payload, version)

    async def save_result(self, mutation: Mutation, result: MutationResult) -> None:
        try:
            await self.session.execute(
                insert(processed).values(
                    mutation_id=str(mutation.mutation_id),
                    client_id=mutation.client_id,
                    fingerprint_version=MUTATION_FINGERPRINT_VERSION,
                    fingerprint=mutation_fingerprint(
                        mutation, tenant_id=self.tenant_id
                    ),
                    tenant_id=self.tenant_id,
                    epoch=self.epoch,
                    result=result.model_dump(mode="json"),
                    processed_at=datetime.now(UTC),
                )
            )
        except IntegrityError as error:
            # Mutation IDs are global, but partitions do not share a lock: a
            # concurrent batch in another partition committed this ID first.
            # Retrying finds its result and checks the identity.
            raise RetryableError(
                "A concurrent request committed the same mutation ID",
                reason="storage",
                retry_after=0,
            ) from error
