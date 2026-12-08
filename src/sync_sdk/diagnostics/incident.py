"""Structured, sanitized records of sync failures."""

import hashlib
import re
import traceback
from collections import deque
from collections.abc import Mapping
from datetime import UTC, datetime
from functools import cache
from importlib import metadata
from itertools import islice
from pathlib import PurePath
from typing import Literal
from uuid import uuid4

from pydantic import BaseModel, Field

from .sanitize import Sanitizer

TransactionOutcome = Literal["committed", "rolled_back", "unknown", "not_applicable"]
FactValue = str | int | float | bool

_MAX_FRAMES = 30
_MAX_FACTS = 32


@cache
def sdk_version() -> str:
    """Installed SDK version, read once per process (metadata reads are slow)."""
    try:
        return metadata.version("offline-sync-sdk")
    except metadata.PackageNotFoundError:
        return "unknown"


class StackFrame(BaseModel):
    """One frame, without source text or local variables."""

    module: str
    """Dotted SDK module, or ``<host>`` for application frames."""
    function: str
    line: int | None = None


class RetryState(BaseModel):
    attempts: int
    retry_at: float


class Incident(BaseModel):
    """A sanitized failure record. Facts only; no inference.

    ``facts`` are observed values the host chose to attach. Raw payloads,
    secrets, and application source are excluded by construction.
    """

    incident_id: str = Field(default_factory=lambda: f"inc-{uuid4().hex}")
    correlation_id: str | None = None
    occurred_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    sdk_version: str = Field(default_factory=sdk_version)
    stage: str
    """Where it failed, for example ``client.sync`` or ``gateway.apply``."""
    component: str | None = None
    """Adapter or transport in use, for example ``sqlalchemy:postgresql``."""
    error_type: str
    error_message: str
    error_code: str | None = None
    stack: list[StackFrame] = Field(default_factory=list)
    transaction_outcome: TransactionOutcome = "unknown"
    retry: RetryState | None = None
    queue_depth: int | None = None
    cursor: int | None = None
    facts: dict[str, FactValue] = Field(default_factory=dict)
    fingerprint: str = ""

    def evidence(self) -> dict[str, str]:
        """Evidence items a report may cite, keyed by evidence ID."""
        items = {
            "error": f"{self.error_type}: {self.error_message}",
            "stage": self.stage,
            "transaction_outcome": self.transaction_outcome,
        }
        if self.error_code is not None:
            items["error_code"] = self.error_code
        if self.stack:
            items["stack"] = " <- ".join(
                f"{frame.module}.{frame.function}" for frame in reversed(self.stack)
            )
        if self.component is not None:
            items["component"] = self.component
        if self.retry is not None:
            items["retry"] = (
                f"attempts={self.retry.attempts} retry_at={self.retry.retry_at}"
            )
        if self.queue_depth is not None:
            items["queue_depth"] = str(self.queue_depth)
        if self.cursor is not None:
            items["cursor"] = str(self.cursor)
        for name, value in self.facts.items():
            items[f"fact.{name}"] = str(value)
        return items

    def observed_facts(self) -> list[str]:
        """Human-readable facts, each prefixed with its evidence ID."""
        return [f"[{key}] {value}" for key, value in self.evidence().items()]


def _qualified_name(error: BaseException) -> str:
    kind = type(error)
    module = kind.__module__
    return (
        kind.__qualname__ if module == "builtins" else f"{module}.{kind.__qualname__}"
    )


def _error_code(error: BaseException) -> str | None:
    response = getattr(error, "response", None)
    status = getattr(response, "status_code", None)
    if isinstance(status, int):
        return f"http.{status}"
    reason = getattr(error, "reason", None)
    if isinstance(reason, str) and reason:
        return reason
    code = getattr(error, "code", None)
    if isinstance(code, (str, int)) and not isinstance(code, bool):
        return str(code)
    return None


def _frames(error: BaseException, *, include_host_frames: bool) -> list[StackFrame]:
    frames: list[StackFrame] = []
    for frame, lineno in deque(
        traceback.walk_tb(error.__traceback__), maxlen=_MAX_FRAMES
    ):
        parts = PurePath(frame.f_code.co_filename).with_suffix("").parts
        if "sync_sdk" in parts:
            module = ".".join(parts[len(parts) - parts[::-1].index("sync_sdk") - 1 :])
            frames.append(
                StackFrame(module=module, function=frame.f_code.co_name, line=lineno)
            )
        elif include_host_frames:
            frames.append(
                StackFrame(module="<host>", function=frame.f_code.co_name, line=lineno)
            )
    return frames


_VOLATILE = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
    r"|0x[0-9a-fA-F]+|\d+"
)


def fingerprint(incident: Incident) -> str:
    """Stable signature: the same failure in the same place gets the same value.

    Numbers, UUIDs, and addresses are normalized away; the SDK's major and
    minor version are included because a fix may change behavior.
    """
    release = ".".join(incident.sdk_version.split(".")[:2])
    signature = "|".join(
        [
            release,
            incident.stage,
            incident.error_type,
            incident.error_code or "",
            _VOLATILE.sub("#", incident.error_message),
            ",".join(
                f"{frame.module}:{frame.function}"
                for frame in incident.stack
                if frame.module != "<host>"
            ),
        ]
    )
    return hashlib.sha256(signature.encode()).hexdigest()[:16]


def capture_incident(
    error: BaseException,
    *,
    stage: str,
    sanitizer: Sanitizer | None = None,
    component: str | None = None,
    correlation_id: str | None = None,
    transaction_outcome: TransactionOutcome = "unknown",
    retry: tuple[int, float] | None = None,
    queue_depth: int | None = None,
    cursor: int | None = None,
    facts: Mapping[str, FactValue] | None = None,
    include_host_frames: bool = False,
) -> Incident:
    """Build a sanitized incident from an exception.

    Host stack frames are omitted unless ``include_host_frames`` is set, and
    even then only function names and line numbers are kept. String facts are
    sanitized like the error message.
    """
    sanitizer = sanitizer or Sanitizer()
    clean_facts: dict[str, FactValue] = {}
    for name, value in islice((facts or {}).items(), _MAX_FACTS):
        clean_facts[sanitizer.clean(name)] = (
            sanitizer.clean(value) if isinstance(value, str) else value
        )
    code = _error_code(error)
    incident = Incident(
        stage=sanitizer.clean(stage),
        component=sanitizer.clean(component) if component is not None else None,
        correlation_id=sanitizer.clean(correlation_id)
        if correlation_id is not None
        else None,
        error_type=_qualified_name(error),
        error_message=sanitizer.clean(str(error)),
        error_code=sanitizer.clean(code) if code is not None else None,
        stack=_frames(error, include_host_frames=include_host_frames),
        transaction_outcome=transaction_outcome,
        retry=RetryState(attempts=retry[0], retry_at=retry[1]) if retry else None,
        queue_depth=queue_depth,
        cursor=cursor,
        facts=clean_facts,
    )
    incident.fingerprint = fingerprint(incident)
    return incident
