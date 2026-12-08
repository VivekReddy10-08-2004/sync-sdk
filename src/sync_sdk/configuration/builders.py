import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, cast

from pydantic import BaseModel

from ..client import SyncClient
from ..diagnostics import Investigator, Sanitizer
from ..gateway import SyncGateway
from ..ports import SyncTransport
from ..registry import ConflictPolicy, optimistic_version
from ..scheduling import SchedulingPolicy
from ..store import ForeignKey, SQLiteStore
from ..telemetry import PipelineTelemetry
from .errors import ConfigurationError
from .models import SyncConfig

if TYPE_CHECKING:
    from pymongo.asynchronous.database import AsyncDatabase
    from sqlalchemy import Table
    from sqlalchemy.ext.asyncio import AsyncSession

    from ..adapters.mongodb import MongoDBConfig
    from ..adapters.sqlalchemy_config import SQLAlchemyConfig


@dataclass(frozen=True)
class SQLBinding:
    table: "Table"
    fields: Mapping[str, str]
    schema: type[BaseModel] | None = None
    key_parsers: Mapping[str, Callable[[str], Any]] | None = None
    value_decoders: Mapping[str, Callable[[Any], Any]] | None = None
    conflict_policy: ConflictPolicy = optimistic_version
    tenant_column: str | None = None


@dataclass(frozen=True)
class MongoBinding:
    collection_name: str
    fields: Mapping[str, str]
    schema: type[BaseModel] | None = None
    parse_key: Callable[[str], Any] = str
    value_decoders: Mapping[str, Callable[[Any], Any]] | None = None
    conflict_policy: ConflictPolicy = optimistic_version
    tenant_field: str | None = None


HostBinding = SQLBinding | MongoBinding


def _gateway_config(
    config: SyncConfig, bindings: Mapping[str, HostBinding], partitioned: bool
) -> "SQLAlchemyConfig | MongoDBConfig":
    gateway = config.gateway
    if gateway is None:
        raise ConfigurationError("missing_role", "Configuration has no gateway section")
    if gateway.max_tenant_concurrency is not None and not partitioned:
        raise ConfigurationError(
            "missing_partitioning",
            "Tenant concurrency requires host-configured partitioning",
            path="gateway.max_tenant_concurrency",
        )
    native: SQLAlchemyConfig | MongoDBConfig
    try:
        if gateway.adapter == "mongodb":
            from ..adapters.mongodb import MongoDBConfig as MongoConfig

            native = MongoConfig(partitioned=partitioned)
        else:
            from ..adapters.sqlalchemy_config import SQLAlchemyConfig as SQLConfig

            native = SQLConfig(partitioned=partitioned)
    except ImportError:
        extra = "mongodb" if gateway.adapter == "mongodb" else "sqlalchemy"
        raise ConfigurationError(
            "missing_extra",
            f"Install offline-sync-sdk[{extra}] for this gateway",
            path="gateway.adapter",
        ) from None

    for index, entity in enumerate(config.entities):
        selection = entity.gateway
        if selection is None:
            continue
        binding = bindings.get(selection.binding)
        path = f"entities.{index}.gateway"
        if binding is None:
            raise ConfigurationError(
                "missing_binding", "No matching host binding", path=f"{path}.binding"
            )
        if not isinstance(
            binding, MongoBinding if gateway.adapter == "mongodb" else SQLBinding
        ):
            raise ConfigurationError(
                "wrong_binding",
                "Binding does not match the gateway adapter",
                path=f"{path}.binding",
            )
        if not set(selection.fields) <= binding.fields.keys():
            raise ConfigurationError(
                "unknown_field",
                "Binding does not allow every selected field",
                path=f"{path}.fields",
            )
        if (
            binding.schema is not None
            and set(selection.fields) != binding.schema.model_fields.keys()
        ):
            raise ConfigurationError(
                "schema_fields",
                "Selection must match the host payload schema fields",
                path=f"{path}.fields",
            )
        fields = {field: binding.fields[field] for field in selection.fields}
        decoders = {
            field: decoder
            for field, decoder in (binding.value_decoders or {}).items()
            if field in fields
        }
        try:
            if isinstance(binding, MongoBinding):
                assert isinstance(native, MongoConfig)
                native.register_collection(
                    entity.name,
                    binding.collection_name,
                    fields=fields,
                    schema=binding.schema,
                    parse_key=binding.parse_key,
                    value_decoders=decoders,
                    conflict_policy=binding.conflict_policy,
                    tenant_field=binding.tenant_field,
                )
            else:
                assert isinstance(native, SQLConfig)
                native.register_table(
                    entity.name,
                    binding.table,
                    fields=fields,
                    schema=binding.schema,
                    key_parsers=binding.key_parsers,
                    value_decoders=decoders,
                    conflict_policy=binding.conflict_policy,
                    tenant_column=binding.tenant_column,
                )
        except (ValueError, TypeError, NotImplementedError):
            raise ConfigurationError(
                "invalid_binding",
                "Host binding cannot register the selected projection",
                path=path,
            ) from None
    if gateway.adapter == "sqlalchemy":
        assert isinstance(native, SQLConfig)
        try:
            native._validate_tenant_foreign_keys()
        except ValueError:
            raise ConfigurationError(
                "invalid_binding",
                "SQL foreign keys must preserve tenant scope",
                path="entities",
            ) from None
    return native


def validate_config(
    config: SyncConfig,
    *,
    role: Literal["client", "gateway"],
    bindings: Mapping[str, HostBinding] | None = None,
    partitioned: bool = False,
) -> None:
    """Validate a role and its host bindings without connecting or opening SQLite."""
    if role == "gateway":
        _gateway_config(config, bindings or {}, partitioned)
    elif config.client is None:
        raise ConfigurationError("missing_role", "Configuration has no client section")


def build_client(
    config: SyncConfig,
    *,
    client_id: str,
    transport: SyncTransport,
    tenant_id: str | None = None,
    telemetry: PipelineTelemetry | None = None,
) -> SyncClient:
    validate_config(config, role="client")
    assert config.client is not None
    context = getattr(transport, "context", None)
    if context is not None and (
        getattr(context, "client_id", client_id) != client_id
        or (
            tenant_id is not None
            and getattr(context, "tenant_id", tenant_id) != tenant_id
        )
    ):
        raise ConfigurationError(
            "identity_mismatch",
            "Client identity differs from the transport context",
            path="client",
        )
    options = config.client
    scheduling = options.scheduling
    store = SQLiteStore(
        options.sqlite_path,
        client_id=client_id,
        policy=SchedulingPolicy(
            aging_interval=scheduling.aging_interval,
            max_per_scope=scheduling.max_per_scope,
        ),
        max_pending=scheduling.max_pending,
    )
    try:
        client = SyncClient(
            store,
            transport=transport,
            tenant_id=tenant_id,
            telemetry=telemetry,
            batch_size=options.batch_size,
            max_batches=options.max_batches,
            backoff_base=options.backoff_base,
            backoff_cap=options.backoff_cap,
            max_retry_after=options.max_retry_after,
        )
        store.register_entities(
            (
                entity.name,
                tuple(
                    ForeignKey(
                        tuple(relation.fields),
                        relation.entity,
                        tuple(relation.target_fields),
                        relation.on_delete,
                    )
                    for relation in entity.client.foreign_keys
                ),
                entity.client.schema_version,
            )
            for entity in config.entities
            if entity.client is not None
        )
        return client
    except BaseException:
        store.close()
        raise


def build_gateway(
    config: SyncConfig,
    *,
    bindings: Mapping[str, HostBinding],
    session_factory: "Callable[[], AsyncSession] | None" = None,
    database: "AsyncDatabase[Any] | None" = None,
    partitioned: bool = False,
    telemetry: PipelineTelemetry | None = None,
) -> SyncGateway:
    native = _gateway_config(config, bindings, partitioned)
    assert config.gateway is not None
    gateway = config.gateway
    if gateway.adapter == "mongodb":
        if database is None or session_factory is not None:
            raise ConfigurationError(
                "missing_resource", "Provide only a MongoDB database"
            )
        return cast("MongoDBConfig", native).build(
            database,
            telemetry=telemetry,
            max_concurrency=gateway.max_concurrency,
            max_tenant_concurrency=gateway.max_tenant_concurrency,
            admission_timeout=gateway.admission_timeout,
        )
    if session_factory is None or database is not None:
        raise ConfigurationError(
            "missing_resource", "Provide only a SQL session factory"
        )
    return cast("SQLAlchemyConfig", native).build(
        session_factory,
        telemetry=telemetry,
        max_concurrency=gateway.max_concurrency,
        max_tenant_concurrency=gateway.max_tenant_concurrency,
        admission_timeout=gateway.admission_timeout,
    )


def build_investigator(
    config: SyncConfig, *, sanitizer: Sanitizer | None = None
) -> Investigator | None:
    """Opt into diagnostics and check the enabled model's host prerequisites."""
    diagnostics = config.diagnostics
    if not diagnostics.enabled:
        return None
    if diagnostics.model is not None:
        try:
            import httpx  # noqa: F401
        except ImportError:
            raise ConfigurationError(
                "missing_extra",
                "Model diagnostics require offline-sync-sdk[http]",
                path="diagnostics.model",
            ) from None
        reference = diagnostics.model.api_key_env
        if reference and not os.environ.get(reference):
            raise ConfigurationError(
                "missing_secret",
                "The configured credential environment variable is empty or unset",
                path="diagnostics.model.api_key_env",
            )
    return diagnostics.to_runtime().build_investigator(sanitizer=sanitizer)
