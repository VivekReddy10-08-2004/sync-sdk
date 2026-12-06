"""Wire contracts shared by the SDK and gateway."""

import hashlib
import json
import re
from datetime import datetime
from typing import Annotated, Any, Final, Literal
from uuid import UUID, uuid4

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

_EPOCH_PATTERN: Final = re.compile(r"[A-Za-z0-9._:-]{1,64}")
MUTATION_FINGERPRINT_VERSION: Final = 1


def validate_epoch(epoch: str) -> str:
    """Return ``epoch`` if it is a valid database epoch, else raise ``ValueError``.

    An epoch is an opaque label of 1 to 64 letters, digits, ``.``, ``_``,
    ``:``, or ``-``, so it is safe in URLs, headers, and logs.
    """
    if not isinstance(epoch, str) or _EPOCH_PATTERN.fullmatch(epoch) is None:
        raise ValueError(
            "An epoch must be 1-64 characters of letters, digits, '.', '_', ':', or '-'"
        )
    return epoch


def new_epoch() -> str:
    """A fresh, random database epoch."""
    return uuid4().hex


Epoch = Annotated[str, AfterValidator(validate_epoch)]


def validate_partition_id(partition_id: str) -> str:
    """Return ``partition_id`` if valid, else raise ``ValueError``.

    Partition IDs use the same safe alphabet as epochs: 1 to 64 letters,
    digits, ``.``, ``_``, ``:``, or ``-``.
    """
    if (
        not isinstance(partition_id, str)
        or _EPOCH_PATTERN.fullmatch(partition_id) is None
    ):
        raise ValueError(
            "A partition ID must be 1-64 characters of letters, digits, "
            "'.', '_', ':', or '-'"
        )
    return partition_id


PartitionId = Annotated[str, AfterValidator(validate_partition_id)]


class SyncContext(BaseModel):
    """Trusted synchronization identity established by the host application.

    Build it from authenticated request state, never from request fields the
    client controls. Partitioned gateways require it; single-partition
    gateways refuse it, so a host cannot believe a legacy gateway is scoped.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    tenant_id: str = Field(min_length=1, max_length=191, pattern=r"^[^\x00]+$")
    client_id: str = Field(min_length=1, max_length=191, pattern=r"^[^\x00]+$")


class Mutation(BaseModel):
    mutation_id: UUID
    client_id: str
    entity: str
    entity_id: str
    operation: Literal["create", "update", "delete"]
    payload: dict[str, Any] = Field(default_factory=dict)
    base_version: int | None = None
    created_at: datetime


def mutation_fingerprint(mutation: Mutation, *, tenant_id: str | None = None) -> str:
    """Return the canonical identity of fields that affect remote execution.

    In partitioned mode ``tenant_id`` binds the mutation to the tenant that
    executed it, so the same ID replayed by another tenant cannot match.
    """
    content = mutation.model_dump(
        mode="json",
        include={
            "client_id",
            "entity",
            "entity_id",
            "operation",
            "payload",
            "base_version",
        },
    )
    canonical = {"version": MUTATION_FINGERPRINT_VERSION, **content}
    if tenant_id is not None:
        canonical["tenant_id"] = tenant_id
    encoded = json.dumps(
        canonical,
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    return hashlib.sha256(encoded).hexdigest()


class MutationResult(BaseModel):
    mutation_id: UUID
    status: Literal["applied", "conflict", "rejected"]
    server_version: int | None = None
    message: str | None = None


class Change(BaseModel):
    sequence: int
    entity: str
    entity_id: str
    operation: Literal["create", "update", "delete"]
    payload: dict[str, Any]
    version: int
    created_at: datetime
    epoch: Epoch | None = None
    """Database epoch the change was committed under; ``None`` before epochs."""


class MutationHistory(BaseModel):
    """A scope-safe authoritative answer used only during recovery."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    state: Literal[
        "verified_result",
        "identity_conflict",
        "history_unavailable",
        "not_found_ambiguous",
    ]
    result: MutationResult | None = None
    epoch: Epoch | None = None

    @model_validator(mode="after")
    def _check_result(self) -> "MutationHistory":
        verified = self.state == "verified_result"
        if verified != (self.result is not None and self.epoch is not None):
            raise ValueError(
                "only a verified history response carries a result and epoch"
            )
        return self


class SnapshotRecord(BaseModel):
    """One authoritative record in a consistent recovery snapshot."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    entity: str = Field(min_length=1, max_length=191)
    entity_id: str = Field(min_length=1)
    payload: dict[str, Any]
    version: int = Field(ge=1)


class SnapshotDescriptor(BaseModel):
    """Scope and integrity contract for one materialized snapshot."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    snapshot_id: str = Field(
        min_length=1, max_length=128, pattern=r"^[A-Za-z0-9._:-]+$"
    )
    epoch: Epoch
    high_water: int = Field(ge=0)
    projection: str = Field(min_length=1, max_length=128)
    record_count: int = Field(ge=0)
    checksum: str = Field(pattern=r"^[0-9a-f]{64}$")
    expires_at: datetime
    partition_id: PartitionId | None = None
    layout_version: int | None = Field(default=None, ge=1)
    format_version: Literal[1] = 1


class SnapshotPage(BaseModel):
    """A bounded, idempotent page from a materialized snapshot."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    snapshot_id: str = Field(
        min_length=1, max_length=128, pattern=r"^[A-Za-z0-9._:-]+$"
    )
    page_token: str | None = Field(default=None, max_length=512)
    next_page_token: str | None = Field(default=None, max_length=512)
    records: list[SnapshotRecord]
    checksum: str = Field(pattern=r"^[0-9a-f]{64}$")


def snapshot_checksum(records: list[SnapshotRecord]) -> str:
    """Canonical SHA-256 for an ordered sequence of snapshot records."""
    encoded = json.dumps(
        [record.model_dump(mode="json") for record in records],
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    return hashlib.sha256(encoded).hexdigest()


class ChangeBatch(BaseModel):
    cursor: int
    has_more: bool
    changes: list[Change]
    epoch: Epoch | None = None
    """The gateway database's current epoch. ``None`` from servers without epochs.

    It stays the same across restarts and changes only when an operator
    rotates it, which must happen after every restore from a backup.
    """
    high_water: int | None = Field(default=None, ge=0)
    """The latest committed change sequence when the page was read."""
    partition_id: PartitionId | None = None
    """The partition this page belongs to; ``None`` from single-partition gateways.

    In partitioned mode ``cursor``, ``high_water``, and change sequences are
    positions in this partition's own feed.
    """
    layout_version: int | None = Field(default=None, ge=1)
    """Version of the gateway's partition layout; ``None`` when unpartitioned."""
