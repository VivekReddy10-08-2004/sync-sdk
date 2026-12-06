from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Literal

from .errors import ConfigurationError
from .models import SyncConfig


@dataclass(frozen=True)
class SQLBinding:
    table: Any
    fields: Mapping[str, str]
    schema: Any = None
    key_parsers: Mapping[str, Callable[[str], Any]] | None = None
    value_decoders: Mapping[str, Callable[[Any], Any]] | None = None
    conflict_policy: Any = None
    tenant_column: str | None = None


@dataclass(frozen=True)
class MongoBinding:
    collection_name: str
    fields: Mapping[str, str]
    schema: Any = None
    parse_key: Callable[[str], Any] = str
    value_decoders: Mapping[str, Callable[[Any], Any]] | None = None
    conflict_policy: Any = None
    tenant_field: str | None = None


HostBinding = SQLBinding | MongoBinding


def validate_config(
    config: SyncConfig,
    *,
    role: Literal["client", "gateway"],
    bindings: Mapping[str, HostBinding] | None = None,
) -> None:
    if getattr(config, role) is None:
        raise ConfigurationError("missing_role", f"configuration has no {role} section")
    if role == "client":
        if not any(entity.client is not None for entity in config.entities):
            raise ConfigurationError(
                "missing_entities", "client has no configured entities"
            )
        return
    assert config.gateway is not None
    supplied = bindings or {}
    for index, entity in enumerate(config.entities):
        if entity.gateway is None:
            continue
        binding = supplied.get(entity.gateway.binding)
        path = f"entities.{index}.gateway.binding"
        if binding is None:
            raise ConfigurationError(
                "missing_binding",
                f"unknown host binding: {entity.gateway.binding}",
                path=path,
            )
        wants_mongo = config.gateway.adapter == "mongodb"
        if wants_mongo != isinstance(binding, MongoBinding):
            raise ConfigurationError(
                "wrong_binding", "binding does not match gateway adapter", path=path
            )
        unknown = set(entity.gateway.fields) - set(binding.fields)
        if unknown:
            raise ConfigurationError(
                "unknown_field",
                f"binding does not allow fields: {', '.join(sorted(unknown))}",
                path=f"entities.{index}.gateway.fields",
            )
    if not any(entity.gateway is not None for entity in config.entities):
        raise ConfigurationError(
            "missing_entities", "gateway has no configured entities"
        )


def build_client(
    config: SyncConfig,
    *,
    client_id: str,
    transport: Any,
    tenant_id: str | None = None,
):
    from ..client import SyncClient
    from ..scheduling import SchedulingPolicy
    from ..store import ForeignKey, SQLiteStore

    validate_config(config, role="client")
    assert config.client is not None
    scheduling = config.client.scheduling
    store = SQLiteStore(
        config.client.sqlite_path,
        client_id=client_id,
        tenant_id=tenant_id,
        policy=SchedulingPolicy(
            aging_interval=scheduling.aging_interval,
            max_per_scope=scheduling.max_per_scope,
        ),
        max_pending=scheduling.max_pending,
    )
    try:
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
        return SyncClient(
            store,
            transport=transport,
            tenant_id=tenant_id,
            batch_size=config.client.batch_size,
            max_batches=config.client.max_batches,
            backoff_base=config.client.backoff_base,
            backoff_cap=config.client.backoff_cap,
            max_retry_after=config.client.max_retry_after,
        )
    except BaseException:
        store.close()
        raise


def build_gateway(
    config: SyncConfig,
    *,
    bindings: Mapping[str, HostBinding],
    session_factory: Any = None,
    database: Any = None,
    telemetry: Any = None,
):
    validate_config(config, role="gateway", bindings=bindings)
    assert config.gateway is not None
    gateway = config.gateway
    if gateway.adapter == "mongodb":
        if database is None or session_factory is not None:
            raise ConfigurationError(
                "missing_resource", "provide only a MongoDB database"
            )
        from ..adapters.mongodb import MongoDBConfig

        mongo_config = MongoDBConfig(partitioned=gateway.partitioned)
        for entity in config.entities:
            if entity.gateway is None:
                continue
            binding = bindings[entity.gateway.binding]
            assert isinstance(binding, MongoBinding)
            options = {
                "fields": {
                    field: binding.fields[field] for field in entity.gateway.fields
                },
                "schema": binding.schema,
                "parse_key": binding.parse_key,
                "value_decoders": binding.value_decoders,
                "tenant_field": binding.tenant_field,
            }
            if binding.conflict_policy is not None:
                options["conflict_policy"] = binding.conflict_policy
            mongo_config.register_collection(
                entity.name, binding.collection_name, **options
            )
        return mongo_config.build(
            database,
            telemetry=telemetry,
            max_concurrency=gateway.max_concurrency,
            max_tenant_concurrency=gateway.max_tenant_concurrency,
            admission_timeout=gateway.admission_timeout,
        )
    if session_factory is None or database is not None:
        raise ConfigurationError(
            "missing_resource", "provide only a SQL session factory"
        )
    from ..adapters.sqlalchemy_config import SQLAlchemyConfig

    sql_config = SQLAlchemyConfig(partitioned=gateway.partitioned)
    for entity in config.entities:
        if entity.gateway is None:
            continue
        binding = bindings[entity.gateway.binding]
        assert isinstance(binding, SQLBinding)
        options = {
            "fields": {field: binding.fields[field] for field in entity.gateway.fields},
            "schema": binding.schema,
            "key_parsers": binding.key_parsers,
            "value_decoders": binding.value_decoders,
            "tenant_column": binding.tenant_column,
        }
        if binding.conflict_policy is not None:
            options["conflict_policy"] = binding.conflict_policy
        sql_config.register_table(entity.name, binding.table, **options)
    return sql_config.build(
        session_factory,
        telemetry=telemetry,
        max_concurrency=gateway.max_concurrency,
        max_tenant_concurrency=gateway.max_tenant_concurrency,
        admission_timeout=gateway.admission_timeout,
    )
