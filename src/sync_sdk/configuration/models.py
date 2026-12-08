from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from ..diagnostics import DiagnosticsConfig, InvestigationLimits, ModelConfig

_MAX_INT = 2**63 - 1
PositiveInt = Annotated[int, Field(ge=1, le=_MAX_INT)]
Name = Annotated[str, Field(min_length=1, max_length=191, pattern=r"^[^\x00]+$")]


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)


class SchedulingConfig(_StrictModel):
    max_pending: PositiveInt | None = None
    aging_interval: float | None = Field(default=None, ge=1e-9)
    max_per_scope: PositiveInt | None = None


class ClientConfig(_StrictModel):
    sqlite_path: Path
    batch_size: int = Field(default=100, ge=1, le=1000)
    max_batches: PositiveInt = 10
    backoff_base: float = Field(default=1, gt=0)
    backoff_cap: float = Field(default=60, gt=0)
    max_retry_after: float = Field(default=3600, gt=0)
    scheduling: SchedulingConfig = Field(default_factory=SchedulingConfig)

    @field_validator("sqlite_path", mode="before")
    @classmethod
    def _parse_path(cls, value: Any) -> Any:
        if isinstance(value, str):
            if not value.strip() or "\x00" in value:
                raise ValueError("sqlite_path must be nonempty and contain no NUL")
            return Path(value)
        return value

    @model_validator(mode="after")
    def _check_backoff(self) -> "ClientConfig":
        if self.backoff_cap < self.backoff_base:
            raise ValueError(
                "backoff_cap must be greater than or equal to backoff_base"
            )
        return self


class _GatewayOptions(_StrictModel):
    max_concurrency: PositiveInt | None = None
    max_tenant_concurrency: PositiveInt | None = None
    admission_timeout: float = Field(default=1, ge=0)


class SQLGatewayConfig(_GatewayOptions):
    adapter: Literal["sqlalchemy"]


class MongoGatewayConfig(_GatewayOptions):
    adapter: Literal["mongodb"]


class ForeignKeyConfig(_StrictModel):
    fields: list[Name] = Field(min_length=1)
    entity: Name
    target_fields: list[Name] = Field(default_factory=lambda: ["id"], min_length=1)
    on_delete: Literal["restrict", "cascade", "set_null"] = "restrict"

    @model_validator(mode="after")
    def _check_arity(self) -> "ForeignKeyConfig":
        if len(self.fields) != len(self.target_fields):
            raise ValueError(
                "Foreign-key source and target fields must have equal arity"
            )
        if len(set(self.fields)) != len(self.fields) or len(
            set(self.target_fields)
        ) != len(self.target_fields):
            raise ValueError("Foreign-key fields must be unique on each side")
        return self


class ClientEntityConfig(_StrictModel):
    schema_version: PositiveInt = 1
    foreign_keys: list[ForeignKeyConfig] = Field(default_factory=list)


class GatewayEntityConfig(_StrictModel):
    binding: Name
    fields: list[Name] = Field(min_length=1)

    @model_validator(mode="after")
    def _check_fields(self) -> "GatewayEntityConfig":
        if len(set(self.fields)) != len(self.fields):
            raise ValueError("Gateway fields must be unique")
        return self


class EntityConfig(_StrictModel):
    name: Name
    gateway: GatewayEntityConfig | None = None
    client: ClientEntityConfig | None = None

    @model_validator(mode="after")
    def _check_role(self) -> "EntityConfig":
        if self.gateway is None and self.client is None:
            raise ValueError("An entity must configure the client or gateway role")
        return self


class DiagnosticModelConfig(ModelConfig, _StrictModel):
    api_key_env: str | None = Field(default=None, pattern=r"^[A-Za-z_][A-Za-z0-9_]*$")


class DiagnosticInvestigationConfig(InvestigationLimits, _StrictModel):
    pass


class DiagnosticConfig(_StrictModel):
    enabled: bool = False
    model: DiagnosticModelConfig | None = None
    investigation: DiagnosticInvestigationConfig = Field(
        default_factory=DiagnosticInvestigationConfig
    )

    def to_runtime(self) -> DiagnosticsConfig:
        return DiagnosticsConfig(
            enabled=self.enabled, model=self.model, investigation=self.investigation
        )


class SyncConfig(_StrictModel):
    version: Literal[1]
    client: ClientConfig | None = None
    gateway: (
        Annotated[SQLGatewayConfig | MongoGatewayConfig, Field(discriminator="adapter")]
        | None
    ) = None
    entities: list[EntityConfig] = Field(default_factory=list)
    diagnostics: DiagnosticConfig = Field(default_factory=DiagnosticConfig)

    @field_validator("version", mode="before")
    @classmethod
    def _check_version(cls, value: Any) -> Any:
        if type(value) is not int or value != 1:
            raise ValueError("Configuration version must be the integer 1")
        return value

    @model_validator(mode="after")
    def _check_entities(self) -> "SyncConfig":
        if self.client is None and self.gateway is None:
            raise ValueError("Configure at least one role")
        entities = {entity.name: entity for entity in self.entities}
        if len(entities) != len(self.entities):
            raise ValueError("Entity names must be unique")
        bindings = [
            entity.gateway.binding for entity in self.entities if entity.gateway
        ]
        if len(set(bindings)) != len(bindings):
            raise ValueError("Gateway bindings must be unique")
        if (self.gateway is None) != (not bindings):
            raise ValueError(
                "The gateway section and gateway entities must be configured together"
            )

        for entity in self.entities:
            if entity.client is None:
                continue
            if self.client is None:
                raise ValueError("Client entities require the client section")
            sources: set[tuple[str, ...]] = set()
            for relation in entity.client.foreign_keys:
                target = entities.get(relation.entity)
                if target is None or target.client is None:
                    raise ValueError(
                        "A local foreign key must target a configured client entity"
                    )
                source = tuple(relation.fields)
                if source in sources:
                    raise ValueError("An entity cannot repeat foreign-key fields")
                sources.add(source)
                if entity.gateway and not set(source) <= set(entity.gateway.fields):
                    raise ValueError(
                        "Foreign-key source fields must be present in the gateway projection"
                    )
                if (
                    target.gateway
                    and relation.target_fields not in (["id"], ["entity_id"])
                    and not set(relation.target_fields) <= set(target.gateway.fields)
                ):
                    raise ValueError(
                        "Foreign-key target fields must be present in the gateway projection"
                    )
        return self
