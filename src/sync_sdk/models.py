"""Wire contracts shared by the SDK and gateway."""

import hashlib
import json
import re
from datetime import datetime
from typing import Annotated, Any, Final, Literal
from uuid import UUID, uuid4

from pydantic import AfterValidator, BaseModel, Field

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


class Mutation(BaseModel):
    mutation_id: UUID
    client_id: str
    entity: str
    entity_id: str
    operation: Literal["create", "update", "delete"]
    payload: dict[str, Any] = Field(default_factory=dict)
    base_version: int | None = None
    created_at: datetime


def mutation_fingerprint(mutation: Mutation) -> str:
    """Return the canonical identity of fields that affect remote execution."""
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
    encoded = json.dumps(
        {"version": MUTATION_FINGERPRINT_VERSION, **content},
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
