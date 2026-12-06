from pathlib import Path
from typing import Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)


class SchedulingConfig(_StrictModel):
    max_pending: int | None = Field(default=None, ge=1)
    aging_interval: float | None = Field(default=None, gt=0)
    max_per_scope: int | None = Field(default=None, ge=1)


class ClientConfig(_StrictModel):
    sqlite_path: Path
    batch_size: int = Field(default=100, ge=1, le=1000)
    max_batches: int = Field(default=10, ge=1)
    backoff_base: float = Field(default=1, gt=0)
    backoff_cap: float = Field(default=60, gt=0)
    max_retry_after: float = Field(default=3600, gt=0)
    scheduling: SchedulingConfig = Field(default_factory=SchedulingConfig)

    @field_validator("sqlite_path", mode="before")
    @classmethod
    def _parse_path(cls, value):
        return Path(value) if isinstance(value, str) else value

    @model_validator(mode="after")
    def _check_backoff(self) -> "ClientConfig":
        if self.backoff_cap < self.backoff_base:
            raise ValueError(
                "backoff_cap must be greater than or equal to backoff_base"
            )
        return self


class GatewayConfig(_StrictModel):
    adapter: Literal["postgresql", "mysql", "sqlite", "mongodb"]
    partitioned: bool = False
    max_concurrency: int | None = Field(default=None, ge=1)
    max_tenant_concurrency: int | None = Field(default=None, ge=1)
    admission_timeout: float = Field(default=1, ge=0)


class ForeignKeyConfig(_StrictModel):
    fields: list[str] = Field(min_length=1)
    entity: str = Field(min_length=1)
    target_fields: list[str] = Field(default_factory=lambda: ["id"])
    on_delete: Literal["restrict", "cascade", "set_null"] = "restrict"

    @model_validator(mode="after")
    def _check_arity(self) -> "ForeignKeyConfig":
        if len(self.fields) != len(self.target_fields):
            raise ValueError(
                "foreign-key source and target fields must have equal arity"
            )
        if len(set(self.fields)) != len(self.fields):
            raise ValueError("foreign-key fields must be unique")
        return self


class ClientEntityConfig(_StrictModel):
    schema_version: int = Field(default=1, ge=1)
    foreign_keys: list[ForeignKeyConfig] = Field(default_factory=list)


class GatewayEntityConfig(_StrictModel):
    binding: str = Field(min_length=1)
    fields: list[str] = Field(min_length=1)

    @model_validator(mode="after")
    def _check_fields(self) -> "GatewayEntityConfig":
        if len(set(self.fields)) != len(self.fields):
            raise ValueError("gateway fields must be unique")
        return self


class EntityConfig(_StrictModel):
    name: str = Field(min_length=1, max_length=191)
    gateway: GatewayEntityConfig | None = None
    client: ClientEntityConfig | None = None

    @model_validator(mode="after")
    def _check_role(self) -> "EntityConfig":
        if self.gateway is None and self.client is None:
            raise ValueError("an entity must configure the client or gateway role")
        return self


class DiagnosticModelConfig(_StrictModel):
    base_url: str
    model: str = Field(min_length=1)
    api_key_env: str | None = None
    temperature: float = Field(default=0, ge=0, le=2)
    timeout_seconds: float = Field(default=30, gt=0, le=600)
    max_output_tokens: int = Field(default=1024, ge=16, le=32768)
    max_retries: int = Field(default=1, ge=0, le=5)
    json_mode: bool = False
    allow_http_loopback: bool = False


class DiagnosticInvestigationConfig(_StrictModel):
    max_model_calls: int = Field(default=2, ge=1, le=5)
    max_elapsed_seconds: float = Field(default=90, gt=0, le=900)


class DiagnosticConfig(_StrictModel):
    enabled: bool = False
    model: DiagnosticModelConfig | None = None
    investigation: DiagnosticInvestigationConfig = Field(
        default_factory=DiagnosticInvestigationConfig
    )

    def to_runtime(self):
        from ..diagnostics import DiagnosticsConfig, InvestigationLimits, ModelConfig

        model = ModelConfig(**self.model.model_dump()) if self.model else None
        limits = InvestigationLimits(**self.investigation.model_dump())
        return DiagnosticsConfig(
            enabled=self.enabled, model=model, investigation=limits
        )


class SyncConfig(_StrictModel):
    version: Literal[1]
    client: ClientConfig | None = None
    gateway: GatewayConfig | None = None
    entities: list[EntityConfig] = Field(default_factory=list)
    diagnostics: DiagnosticConfig = Field(default_factory=DiagnosticConfig)

    @model_validator(mode="after")
    def _check_entities(self) -> "SyncConfig":
        names = [entity.name for entity in self.entities]
        if len(set(names)) != len(names):
            raise ValueError("entity names must be unique")
        known = set(names)
        for entity in self.entities:
            if entity.client is None:
                continue
            sources: set[tuple[str, ...]] = set()
            for relation in entity.client.foreign_keys:
                if relation.entity not in known:
                    raise ValueError(
                        f"entity {entity.name!r} references unknown entity "
                        f"{relation.entity!r}"
                    )
                source = tuple(relation.fields)
                if source in sources:
                    raise ValueError(
                        f"entity {entity.name!r} repeats foreign-key fields"
                    )
                sources.add(source)
        return self
