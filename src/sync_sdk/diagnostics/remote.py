"""Optional transport and v1 contract for a separately hosted investigator."""

import asyncio
import re
from collections.abc import Sequence
from typing import TYPE_CHECKING, Annotated, Literal, cast
from urllib.parse import urlsplit
from uuid import UUID, uuid4

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)

from .ai import model_evidence
from .incident import Incident, sdk_version
from .playbooks import Playbook
from .provider import DiagnosticUnavailable, _is_loopback, read_response
from .report import DiagnosticDraft, DiagnosticReport, model_report
from .sanitize import Sanitizer

if TYPE_CHECKING:
    import httpx

PATH = "/v1/investigate"
MAX_REQUEST_BYTES = 8192
MAX_RESPONSE_BYTES = 65536

ToolName = Literal[
    "get_queue_state",
    "get_dependency_graph",
    "get_retry_history",
    "get_partition_metrics",
    "get_recovery_status",
    "get_relay_status",
    "get_correlated_traces",
    "search_sdk_docs",
]
TOOL_FIELDS: dict[ToolName, frozenset[str]] = {
    "get_queue_state": frozenset(
        {
            "pending",
            "ready",
            "blocked",
            "deferred",
            "quarantined",
            "oldest_pending_seconds",
        }
    ),
    "get_dependency_graph": frozenset(
        {"stalled", "dependency_failed", "max_dependency_depth"}
    ),
    "get_retry_history": frozenset(
        {"retry_attempts", "retries", "retry_window_seconds", "rate_limited"}
    ),
    "get_partition_metrics": frozenset(
        {
            "admission_wait_ms",
            "lock_wait_ms",
            "throughput_per_second",
            "overload_rejections",
        }
    ),
    "get_recovery_status": frozenset(
        {
            "recovery_required",
            "snapshot_pages",
            "uncertain_mutations",
            "history_expired",
        }
    ),
    "get_relay_status": frozenset(
        {"relay_lag", "publication_failures", "checkpoint_stalled"}
    ),
    "get_correlated_traces": frozenset(
        {
            "correlated_spans",
            "storage_errors",
            "transport_errors",
            "trace_window_seconds",
        }
    ),
    "search_sdk_docs": frozenset(),
}
MEASUREMENTS = frozenset().union(*TOOL_FIELDS.values())

DocTopic = Literal["queue", "retry", "recovery", "relay", "partitions"]
DOC_PATHS: dict[DocTopic, str] = {
    "queue": "docs/scheduling.md",
    "retry": "docs/contracts.md#retry-policy",
    "recovery": "docs/hybrid-recovery.md",
    "relay": "docs/events.md",
    "partitions": "docs/partitioning.md",
}
Metric = (
    Annotated[int, Field(ge=0, le=2**63 - 1)]
    | Annotated[float, Field(ge=0, le=1e20)]
    | bool
)
Label = Annotated[str, Field(min_length=1, max_length=96, pattern=r"^[a-zA-Z0-9_.-]+$")]
VersionLabel = Annotated[
    str, Field(min_length=1, max_length=96, pattern=r"^[a-zA-Z0-9_.!+-]+$")
]
InitialKey = Literal["error", "stage", "error_code", "transaction_outcome"]


class _WireModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)


class _Versioned(_WireModel):
    version: Literal[1]

    @field_validator("version", mode="before")
    @classmethod
    def _int_version(cls, value: object) -> object:
        if type(value) is not int:
            raise ValueError("Protocol version must be an integer")
        return value


class InvestigationRequest(_Versioned):
    request_id: UUID
    sdk_version: VersionLabel
    evidence: dict[InitialKey, Label] = Field(max_length=4)
    playbooks: list[Label] = Field(default_factory=list, max_length=8)
    measurements: dict[str, Metric] = Field(default_factory=dict, max_length=32)

    @model_validator(mode="after")
    def _known_measurements(self) -> "InvestigationRequest":
        if self.measurements.keys() - MEASUREMENTS:
            raise ValueError("Unknown measurement")
        return self


class ToolEvidence(_WireModel):
    tool: ToolName
    values: dict[str, Metric] = Field(default_factory=dict, max_length=8)
    topics: list[DocTopic] = Field(default_factory=list, max_length=5)

    @model_validator(mode="after")
    def _allowed_fields(self) -> "ToolEvidence":
        if self.values.keys() - TOOL_FIELDS[self.tool]:
            raise ValueError("Measurement is outside the tool's schema")
        if self.tool == "search_sdk_docs":
            if not self.topics or len(set(self.topics)) != len(self.topics):
                raise ValueError("Expected distinct documentation topics")
        elif self.topics or not self.values:
            raise ValueError("Expected operational measurements")
        return self

    @property
    def citation(self) -> str:
        return f"fact.tool.{self.tool}"

    def content(self) -> str:
        if self.topics:
            return ", ".join(DOC_PATHS[topic] for topic in self.topics)
        return ", ".join(f"{key}={value}" for key, value in sorted(self.values.items()))


class InvestigationResult(_Versioned):
    request_id: UUID
    draft: DiagnosticDraft
    evidence: list[ToolEvidence] = Field(min_length=1, max_length=8)

    @model_validator(mode="after")
    def _distinct_tools(self) -> "InvestigationResult":
        if len({item.tool for item in self.evidence}) != len(self.evidence):
            raise ValueError("Duplicate tool evidence")
        return self


class RemoteDiagnosticClient:
    """Call the host's diagnostics service using a dedicated authenticated client."""

    def __init__(self, http: "httpx.AsyncClient", *, allow_http_loopback: bool = False):
        url = urlsplit(str(http.base_url))
        if (
            not url.hostname
            or url.username
            or url.password
            or url.query
            or url.fragment
            or (
                url.scheme != "https"
                and not (
                    url.scheme == "http"
                    and allow_http_loopback
                    and _is_loopback(url.hostname)
                )
            )
        ):
            raise ValueError(
                "Diagnostics service requires HTTPS or explicit HTTP loopback"
            )
        self.http = http

    async def investigate(self, request: InvestigationRequest) -> InvestigationResult:
        import httpx

        try:
            async with (
                asyncio.timeout(25),
                self.http.stream(
                    "POST",
                    PATH,
                    content=request.model_dump_json(),
                    headers={
                        "Content-Type": "application/json",
                        "Accept-Encoding": "identity",
                    },
                    follow_redirects=False,
                ) as response,
            ):
                if response.status_code != 200:
                    raise DiagnosticUnavailable(
                        f"Diagnostics service returned HTTP {response.status_code}"
                    )
                body = await read_response(
                    response,
                    byte_limit=MAX_RESPONSE_BYTES,
                    subject="Diagnostics service",
                )
                result = InvestigationResult.model_validate_json(body)
        except (TimeoutError, httpx.HTTPError, ValidationError):
            raise DiagnosticUnavailable(
                "Diagnostics service is unavailable or returned an invalid result"
            ) from None
        if result.request_id != request.request_id:
            raise DiagnosticUnavailable(
                "Diagnostics service result does not match the request"
            )
        return result

    async def investigate_report(
        self, incident: Incident, candidates: Sequence[Playbook], sanitizer: Sanitizer
    ) -> DiagnosticReport:
        initial = model_evidence(incident, sanitizer)
        measurements = {
            key: value
            for key, value in incident.facts.items()
            if key in MEASUREMENTS
            and (
                (isinstance(value, int) and 0 <= value < 2**63)
                or (isinstance(value, float) and 0 <= value <= 1e20)
            )
        }
        if incident.queue_depth is not None and 0 <= incident.queue_depth < 2**63:
            measurements.setdefault("pending", incident.queue_depth)
        if incident.retry is not None and 0 <= incident.retry.attempts < 2**63:
            measurements.setdefault("retry_attempts", incident.retry.attempts)
        request = InvestigationRequest(
            version=1,
            request_id=uuid4(),
            sdk_version=sdk_version(),
            evidence={
                cast(InitialKey, key): initial[key]
                for key in ("stage", "error", "error_code", "transaction_outcome")
                if key in initial
            },
            playbooks=[
                item.id
                for item in candidates[:8]
                if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_.-]{0,95}", item.id)
                and not sanitizer.contains_secret(item.id)
            ],
            measurements=measurements,
        )
        result = await self.investigate(request)
        facts = {
            item.citation.removeprefix("fact."): item.content()
            for item in result.evidence
        }
        augmented = incident.model_copy(update={"facts": incident.facts | facts})
        return model_report(
            augmented,
            result.draft,
            set(request.evidence) | {item.citation for item in result.evidence},
            sanitizer,
            required_evidence={
                item.citation for item in result.evidence if item.values
            },
        )
