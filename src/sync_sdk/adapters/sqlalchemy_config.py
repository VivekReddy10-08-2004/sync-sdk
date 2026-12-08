"""Application configuration for SQL schemas and their sync registrations."""

from collections.abc import Callable, Mapping
from typing import Any, cast

from pydantic import BaseModel, ConfigDict, create_model
from sqlalchemy import JSON, Connection, MetaData, Table
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from ..gateway import SyncGateway
from ..registry import ConflictPolicy, Entity, EntityRegistry, optimistic_version
from ..telemetry import PipelineTelemetry
from .sqlalchemy import (
    SQLAlchemyChangeCapture,
    SQLAlchemyStore,
    TableBinding,
    initialize_sync_metadata,
    sync_metadata,
)


class SQLAlchemyConfig:
    """Declare participating tables once; create them only when explicitly asked.

    Native SQLAlchemy tables retain application-defined columns, indexes, foreign
    keys, constraints, and defaults. Registration and build() perform no I/O.

    ``partitioned=True`` builds a gateway with one partition per tenant. Every
    table must then name its ``tenant_column``, and every call needs a trusted
    ``SyncContext``. Partitioned mode is for new databases.
    """

    def __init__(self, *, partitioned: bool = False) -> None:
        self.partitioned = partitioned
        self._bindings: dict[str, TableBinding] = {}
        self._entities: dict[str, Entity] = {}

    def register_table(
        self,
        name: str,
        table: Table,
        *,
        fields: Mapping[str, str] | None = None,
        schema: type[BaseModel] | None = None,
        key_parsers: Mapping[str, Callable[[str], Any]] | None = None,
        value_decoders: Mapping[str, Callable[[Any], Any]] | None = None,
        conflict_policy: ConflictPolicy = optimistic_version,
        tenant_column: str | None = None,
    ) -> TableBinding:
        """Register a new or existing table and return its key encoder.

        Omit fields to sync every non-primary-key column, or explicitly select a
        subset. schema is application-owned validation (including defaults).
        In partitioned mode ``tenant_column`` is required and must be part of
        the primary key; it is filled from the trusted context.
        """
        if self.partitioned != (tenant_column is not None):
            raise ValueError(
                "tenant_column is required in partitioned mode and not allowed "
                "without it"
            )
        if not name or len(name) > 191 or name in self._bindings:
            raise ValueError(
                "Entity names must be unique and contain 1 to 191 characters"
            )
        if table.name in sync_metadata.tables:
            raise ValueError(
                "Sync metadata tables cannot be registered as business data"
            )
        if any(
            binding.table.fullname == table.fullname
            for binding in self._bindings.values()
        ):
            raise ValueError(
                "Register a physical table once to preserve one version history per row"
            )
        if fields is None:
            fields = {
                column.name: column.name
                for column in table.columns
                if not column.primary_key
            }
        binding = TableBinding(
            table,
            fields=fields,
            key_parsers=key_parsers,
            value_decoders=value_decoders,
            tenant_column=tenant_column,
        )
        if schema is None:
            schema = self._payload_schema(name, table, fields)
        self._bindings[name] = binding
        self._entities[name] = Entity(name, schema, conflict_policy)
        return binding

    @staticmethod
    def _payload_schema(
        name: str, table: Table, fields: Mapping[str, str]
    ) -> type[BaseModel]:
        definitions: dict[str, Any] = {}
        for field, column_name in fields.items():
            column = table.c[column_name]
            annotation: Any = (
                Any if isinstance(column.type, JSON) else column.type.python_type
            )
            default: Any = ...
            if column.nullable:
                annotation = annotation | None
            if column.default is not None and column.default.is_scalar:
                default = cast(Any, column.default).arg
            definitions[field] = (annotation, default)
        return create_model(
            f"{name}Payload", __config__=ConfigDict(extra="forbid"), **definitions
        )

    def build(
        self,
        session_factory: Callable[[], AsyncSession],
        *,
        telemetry: PipelineTelemetry | None = None,
        max_concurrency: int | None = None,
        admission_timeout: float = 1.0,
        max_tenant_concurrency: int | None = None,
        lock_wait_timeout: float | None = None,
        snapshot_projection: str | None = None,
    ) -> SyncGateway:
        """Snapshot this configuration into an embeddable gateway.

        ``max_concurrency`` and ``admission_timeout`` bound in-flight requests
        per process; keep ``max_concurrency`` at or below the engine's pool size.
        ``max_tenant_concurrency`` caps each tenant's share (partitioned mode).
        """
        self._validate_tenant_foreign_keys()
        normalizers = {
            name: (
                lambda payload, schema=entity.schema: schema.model_validate(
                    payload
                ).model_dump(mode="json")
            )
            for name, entity in self._entities.items()
            if entity.schema is not None
        }
        return SyncGateway(
            SQLAlchemyStore(
                session_factory,
                self._bindings,
                telemetry=telemetry,
                partitioned=self.partitioned,
                lock_wait_timeout=lock_wait_timeout,
                snapshot_projection=snapshot_projection,
                snapshot_normalizers=normalizers,
            ),
            EntityRegistry(self._entities.values()),
            telemetry=telemetry,
            max_concurrency=max_concurrency,
            admission_timeout=admission_timeout,
            max_tenant_concurrency=max_tenant_concurrency,
        )

    def build_change_capture(
        self, session_factory: Callable[[], AsyncSession]
    ) -> SQLAlchemyChangeCapture:
        """Build a polling worker for writes made outside the sync gateway."""
        self._validate_tenant_foreign_keys()
        normalizers = {
            name: (
                lambda payload, schema=entity.schema: schema.model_validate(
                    payload
                ).model_dump(mode="json")
            )
            for name, entity in self._entities.items()
            if entity.schema is not None
        }
        return SQLAlchemyChangeCapture(
            session_factory, self._bindings, normalizers, partitioned=self.partitioned
        )

    def _validate_tenant_foreign_keys(self) -> None:
        if not self.partitioned:
            return
        tenants = {
            binding.table.fullname: binding.tenant_column
            for binding in self._bindings.values()
        }
        for binding in self._bindings.values():
            for constraint in binding.table.foreign_key_constraints:
                remote_tenant = tenants.get(constraint.referred_table.fullname)
                if remote_tenant is None:
                    continue
                pairs = {
                    (element.parent.name, element.column.name)
                    for element in constraint.elements
                }
                if (binding.tenant_column, remote_tenant) not in pairs:
                    raise ValueError(
                        f"Foreign key to {constraint.referred_table.name} must map "
                        f"{binding.tenant_column} to {remote_tenant}"
                    )

    async def create_tables(self, engine: AsyncEngine) -> None:
        """Explicit setup: create registered business tables and sync metadata.

        Existing business tables are left intact: this is not schema migration,
        ALTER, backfill, or change capture for them. Use application migrations
        for schema changes. SDK tables are created or upgraded, and the database
        epoch is set if missing, by ``initialize_sync_metadata``.
        Foreign-key prerequisites must be registered or already exist. Run setup
        once before serving traffic, rather than from concurrent workers.
        """
        tables = [binding.table for binding in self._bindings.values()]
        async with engine.begin() as connection:
            await connection.run_sync(self._create_tables, tables)
        await initialize_sync_metadata(engine, partitioned=self.partitioned)

    @staticmethod
    def _create_tables(connection: Connection, tables: list[Table]) -> None:
        # Native create_all handles dependency ordering and deferred ALTER FKs.
        # Its explicit tables argument prevents creation of unregistered tables.
        metadata = tables[0].metadata if tables else MetaData()
        metadata.create_all(connection, tables=tables, checkfirst=True)
