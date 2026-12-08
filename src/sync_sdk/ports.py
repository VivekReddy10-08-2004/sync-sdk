"""Database and framework independent contracts for sync integrations."""

from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import (
    Any,
    Final,
    Literal,
    Protocol,
    cast,
    get_args,
    runtime_checkable,
)
from uuid import UUID

from .models import (
    ChangeBatch,
    Mutation,
    MutationHistory,
    MutationResult,
    SnapshotDescriptor,
    SnapshotPage,
)


class MutationRejected(Exception):
    """Adapter validation failed BEFORE any writes for this mutation.

    A binding may use this for invalid keys/payloads. It must never raise this
    after changing data; operational failures must abort the transaction instead.
    """


class MutationIdentityConflict(Exception):
    """A mutation ID was reused by a different client or for different work."""

    WIRE_CODE: Final = "sync.mutation_identity_conflict"

    def __init__(self, mutation_id: UUID):
        self.mutation_id = mutation_id
        super().__init__(f"Mutation ID {mutation_id} was reused with different content")

    def to_wire(self) -> dict[str, str]:
        return {
            "code": self.WIRE_CODE,
            "message": str(self),
            "mutation_id": str(self.mutation_id),
        }

    @classmethod
    def from_wire(cls, detail: object) -> "MutationIdentityConflict | None":
        if not isinstance(detail, Mapping) or detail.get("code") != cls.WIRE_CODE:
            return None
        try:
            return cls(UUID(str(detail.get("mutation_id"))))
        except (ValueError, TypeError, AttributeError):
            return None


class TenantAuthorizationError(PermissionError):
    """The request has no trusted scope, or contradicts its trusted identity.

    Raised before any read or write. The message never names another tenant
    or partition.
    """

    WIRE_CODE: Final = "sync.tenant_authorization_failed"

    def __init__(
        self, message: str = "The request is not authorized for this sync scope"
    ):
        super().__init__(message)

    def to_wire(self) -> dict[str, str]:
        return {"code": self.WIRE_CODE, "message": str(self)}


class PartitioningRequired(Exception):
    """A client without partition support called a partitioned gateway.

    Such a client cannot detect a change of tenant or partition layout, so it
    is refused instead of being served with weaker guarantees.
    """

    WIRE_CODE: Final = "sync.partitioning_required"

    def __init__(self) -> None:
        super().__init__(
            "This gateway is partitioned; upgrade the client to a version that "
            "sends its partition and layout"
        )

    def to_wire(self) -> dict[str, str]:
        return {"code": self.WIRE_CODE, "message": str(self)}


DEFAULT_MAX_REQUEST_BYTES = 8 * 1024 * 1024


class PushTooLarge(ValueError):
    """A mutation request exceeds the local or remote HTTP body limit."""


class RetryableError(Exception):
    """A transport can be retried without changing mutation IDs."""

    def __init__(
        self,
        message: str,
        *,
        retry_after: float = 0,
        reason: str = "transient",
    ):
        super().__init__(message)
        self.retry_after = retry_after
        self.reason = reason


class ProtocolError(RetryableError):
    """A successful response violated the sync wire contract."""

    code: Final = "sync.protocol_error"

    def __init__(self, message: str):
        super().__init__(message, reason="protocol")


class SnapshotUnsupported(Exception):
    """The authoritative adapter cannot provide a consistent snapshot."""

    WIRE_CODE: Final = "sync.snapshot_unsupported"

    def __init__(self) -> None:
        super().__init__("This gateway cannot provide a consistent recovery snapshot")

    def to_wire(self) -> dict[str, str]:
        return {"code": self.WIRE_CODE, "message": str(self)}

    @classmethod
    def from_wire(cls, detail: object) -> "SnapshotUnsupported | None":
        if isinstance(detail, Mapping) and detail.get("code") == cls.WIRE_CODE:
            return cls()
        return None


class InvalidSnapshotPageToken(ValueError):
    """A continuation does not address a page of the requested snapshot."""


class QueueFull(Exception):
    """The local outbox reached its admission limit; nothing was enqueued.

    Retry later with the same mutation. Re-enqueuing a mutation that was
    already accepted never raises this.
    """


RecoveryReason = Literal[
    "epoch_changed",
    "cursor_ahead",
    "epoch_withdrawn",
    "scope_changed",
    "layout_changed",
    "history_expired",
]
"""Why a client's checkpoint no longer matches the gateway's history.

``epoch_changed``: the gateway's database epoch differs from the one the
client synced with, so the database was restored (or replaced) since.
``cursor_ahead``: the client's cursor is beyond the latest committed change,
so the gateway's history moved backwards without an epoch rotation.
``epoch_withdrawn``: a gateway that reported epochs stopped reporting them, so
the client can no longer verify the history.
``scope_changed``: the client's saved partition differs from the partition the
gateway now serves it (another tenant signed in, or partitioning was removed).
``layout_changed``: the gateway's partition layout version differs from the
one the client synced with, so its offsets cannot be trusted.
``history_expired``: the requested cursor is below the operator-selected minimum
replay position and requires snapshot recovery.
"""

_DEFAULT_MESSAGES: Final[dict[str, str]] = {
    "epoch_changed": "The gateway database epoch changed; its history was restored "
    "or replaced since this client last synced",
    "cursor_ahead": "The client cursor is beyond the gateway's latest committed "
    "change; the gateway history moved backwards",
    "epoch_withdrawn": "The gateway stopped reporting its database epoch, so its "
    "history can no longer be verified",
    "scope_changed": "The gateway serves this client a different partition than the "
    "one its local data belongs to",
    "layout_changed": "The gateway's partition layout changed since this client "
    "last synced",
    "history_expired": "The requested change history has expired; recover from an "
    "authoritative snapshot before resuming",
}


class RecoveryRequired(Exception):
    """The gateway's history no longer matches this client's durable checkpoint.

    Syncing further could send writes based on obsolete server state or skip
    changes, so synchronization stops until the client is recovered. It is
    never retried automatically. Pending local mutations are kept.
    """

    WIRE_CODE: Final = "sync.recovery_required"
    """``detail.code`` of the HTTP 409 response that carries this error."""

    def __init__(
        self,
        reason: RecoveryReason,
        *,
        client_epoch: str | None = None,
        server_epoch: str | None = None,
        cursor: int | None = None,
        high_water: int | None = None,
        message: str | None = None,
    ):
        if reason not in get_args(RecoveryReason):
            raise ValueError(f"Unknown recovery reason: {reason!r}")
        self.reason: RecoveryReason = reason
        self.client_epoch, self.server_epoch = client_epoch, server_epoch
        self.cursor, self.high_water = cursor, high_water
        self.message = message or _DEFAULT_MESSAGES[reason]
        super().__init__(self.message)

    def to_wire(self) -> dict[str, Any]:
        """The JSON ``detail`` object a gateway sends with HTTP 409."""
        return {
            "code": self.WIRE_CODE,
            "reason": self.reason,
            "message": self.message,
            "client_epoch": self.client_epoch,
            "server_epoch": self.server_epoch,
            "cursor": self.cursor,
            "high_water": self.high_water,
        }

    @classmethod
    def from_wire(cls, detail: object) -> "RecoveryRequired | None":
        """Rebuild the error from a 409 ``detail``; ``None`` if it is not one."""
        if not isinstance(detail, Mapping) or detail.get("code") != cls.WIRE_CODE:
            return None
        reason = detail.get("reason")
        if reason not in get_args(RecoveryReason):
            return None
        known_reason = cast(RecoveryReason, reason)

        def text(name: str) -> str | None:
            value = detail.get(name)
            return value if isinstance(value, str) and value else None

        def number(name: str) -> int | None:
            value = detail.get(name)
            return (
                value
                if isinstance(value, int) and not isinstance(value, bool)
                else None
            )

        return cls(
            known_reason,
            client_epoch=text("client_epoch"),
            server_epoch=text("server_epoch"),
            cursor=number("cursor"),
            high_water=number("high_water"),
            message=text("message"),
        )


@dataclass(frozen=True)
class RecoveryState:
    """A persisted ``RecoveryRequired`` and when the client first detected it."""

    reason: RecoveryReason
    message: str
    detected_at: float
    client_epoch: str | None = None
    server_epoch: str | None = None
    cursor: int | None = None
    high_water: int | None = None

    @classmethod
    def from_error(
        cls, error: RecoveryRequired, *, detected_at: float
    ) -> "RecoveryState":
        return cls(
            reason=error.reason,
            message=error.message,
            detected_at=detected_at,
            client_epoch=error.client_epoch,
            server_epoch=error.server_epoch,
            cursor=error.cursor,
            high_water=error.high_water,
        )

    def error(self) -> RecoveryRequired:
        return RecoveryRequired(
            self.reason,
            client_epoch=self.client_epoch,
            server_epoch=self.server_epoch,
            cursor=self.cursor,
            high_water=self.high_water,
            message=self.message,
        )


@dataclass(frozen=True)
class FeedHead:
    """A gateway database's identity and progress at one moment."""

    epoch: str
    sequence: int
    """The latest committed change sequence (the high-water mark)."""
    partition_id: str | None = None
    """The partition whose head this is; ``None`` for a single-partition feed."""
    layout_version: int | None = None
    minimum_cursor: int = 0


@dataclass(frozen=True)
class PartitionRef:
    """A provisioned partition, as resolved from a tenant."""

    partition_id: str
    layout_version: int


@dataclass(frozen=True)
class MutationIdentity:
    """Stored identity evidence for one processed mutation.

    ``fingerprint=None`` is a legacy row whose original body is unavailable.
    Such a row can verify only its client identity.
    """

    client_id: str
    fingerprint_version: int | None = None
    fingerprint: str | None = None
    tenant_id: str | None = None
    """Tenant that executed the mutation; ``None`` in single-partition mode."""


@dataclass(frozen=True)
class RetryTiming:
    """Persisted generated retry delay, separate from application deadlines."""

    attempts: int
    scheduled_at: float
    delay: float


def page_divergence(
    page: ChangeBatch,
    *,
    epoch: str | None,
    cursor: int,
    partition_id: str | None = None,
    layout_version: int | None = None,
) -> RecoveryRequired | None:
    """Return why ``page`` contradicts a reader's saved checkpoint, if it does.

    ``epoch`` is the epoch the reader saved (``None`` if it never saw one) and
    ``cursor`` the position it requested from. Pages from servers without
    epochs carry neither field and are accepted while the reader has no epoch.
    ``partition_id`` and ``layout_version`` are the partition scope the reader
    saved; a reader without one adopts the scope of its first page.
    """
    if partition_id is not None and page.partition_id != partition_id:
        return RecoveryRequired("scope_changed", client_epoch=epoch, cursor=cursor)
    if partition_id is None and page.partition_id is not None and cursor > 0:
        # Progress saved before partitioning cannot belong to this partition.
        return RecoveryRequired("scope_changed", client_epoch=epoch, cursor=cursor)
    if layout_version is not None and page.layout_version != layout_version:
        return RecoveryRequired("layout_changed", client_epoch=epoch, cursor=cursor)
    if epoch is not None and page.epoch is None:
        return RecoveryRequired("epoch_withdrawn", client_epoch=epoch, cursor=cursor)
    if epoch is not None and page.epoch != epoch:
        return RecoveryRequired(
            "epoch_changed",
            client_epoch=epoch,
            server_epoch=page.epoch,
            cursor=cursor,
            high_water=page.high_water,
        )
    if page.high_water is not None and cursor > page.high_water:
        return RecoveryRequired(
            "cursor_ahead",
            client_epoch=epoch,
            server_epoch=page.epoch,
            cursor=cursor,
            high_water=page.high_water,
        )
    return None


def supports_epochs(component: object) -> bool:
    """True when a transport or remote store accepts the epoch keywords.

    Epoch-aware components set ``supports_epochs = True`` and accept
    ``push(mutations, *, epoch, cursor)`` and ``pull(cursor, limit, *, epoch)``
    (transports) or ``apply_mutations(mutations, *, epoch, cursor)`` and
    ``get_changes(cursor, limit, *, epoch)`` (remote stores). Components
    without the attribute are called exactly as before.
    """
    return getattr(component, "supports_epochs", False) is True


def supports_partitions(component: object) -> bool:
    """True when a transport or remote store accepts the partition keywords.

    Partition-aware components set ``supports_partitions = True`` and also
    accept ``partition`` (the saved partition ID or ``None``) and ``layout``
    (the saved layout version, or ``0`` before the first page) on ``push``
    and ``pull``, or on ``apply_mutations`` and ``get_changes``.
    """
    return getattr(component, "supports_partitions", False) is True


class SyncTransport(Protocol):
    async def push(self, mutations: list[Mutation]) -> list[MutationResult]: ...
    async def pull(self, cursor: int, limit: int) -> ChangeBatch: ...


class LocalStore(Protocol):
    """Single-worker durable store; all mutating methods commit before returning.

    apply_page MUST atomically apply records/deletes and advance the cursor.
    acknowledge MUST atomically persist the whole batch of results. Pending work
    survives process interruption and retains immutable mutation IDs and bodies.
    """

    client_id: str

    @property
    def cursor(self) -> int: ...
    @property
    def retry_state(self) -> tuple[int, float]: ...
    def enqueue(self, mutation: Mutation) -> None: ...
    def pending(self, limit: int) -> list[Mutation]: ...
    def pending_count(self) -> int: ...
    def acknowledge(self, results: list[MutationResult]) -> None: ...
    def apply_page(self, page: ChangeBatch) -> None: ...
    def schedule_retry(self, attempts: int, retry_at: float) -> None: ...


@runtime_checkable
class RecoveryTracking(Protocol):
    """Optional LocalStore capability: remember the gateway epoch and recovery.

    A tracking store saves the gateway's epoch with the cursor and pulled
    changes, refuses pages from a different history, and persists a
    ``RecoveryRequired`` so that sync stays stopped across restarts. Stores
    without it keep working, with only the gateway's own checks.
    """

    @property
    def epoch(self) -> str | None: ...
    @property
    def recovery_state(self) -> RecoveryState | None: ...
    def require_recovery(self, error: RecoveryRequired) -> RecoveryState: ...


@runtime_checkable
class PartitionTracking(Protocol):
    """Optional LocalStore capability: remember the partition scope of the data.

    Saved with the first page from a partitioned gateway, in the same
    transaction as that page, and never changed afterwards.
    """

    @property
    def partition_id(self) -> str | None: ...
    @property
    def layout_version(self) -> int | None: ...


@runtime_checkable
class DispatchTracking(Protocol):
    """Optional LocalStore capability: record that a batch is about to be sent.

    The client calls this, and the store commits it, before network I/O. It
    marks the mutations as possibly committed, which makes them ineligible for
    cancellation. Stores without this method still work.
    """

    def mark_dispatched(self, mutation_ids: Sequence[UUID]) -> None: ...


@runtime_checkable
class RetryTimingTracking(Protocol):
    """Optional LocalStore capability for clock-safe generated retry delays."""

    @property
    def retry_timing(self) -> RetryTiming | None: ...
    def schedule_retry(
        self,
        attempts: int,
        retry_at: float,
        *,
        delay: float | None = None,
        scheduled_at: float | None = None,
    ) -> None: ...


@runtime_checkable
class AsyncStoreExecution(Protocol):
    """Optional LocalStore capability for serialized, non-blocking calls."""

    async def run_async(self, operation: str, /, *args: Any, **kwargs: Any) -> Any: ...


class GatewayTransaction(Protocol):
    """One atomic, serialized gateway batch, including developer-owned data.

    The adapter must prevent concurrent duplicate IDs/version races. Versions
    survive deletion. Changes have strictly increasing, commit-ordered sequences:
    a later cursor must never hide a change that commits subsequently. Aborting
    or cancellation rolls back entity writes, versions, changes AND results.

    Epoch-aware adapters also expose ``epoch`` (the database epoch) and
    ``high_water`` (the latest committed sequence when the transaction took
    the write lock). ``SyncGateway`` checks a client's epoch and cursor
    against them before applying anything. A store that enforces retention
    also exposes its ``minimum_cursor`` from the same locked view.
    """

    async def get_result(self, mutation_id: UUID) -> MutationResult | None: ...
    async def get_version(self, entity: str, entity_id: str) -> int: ...
    async def write(self, mutation: Mutation, version: int) -> None:
        """Write business data and its sync version in this transaction."""
        ...

    async def append_change(self, mutation: Mutation, version: int) -> None: ...
    async def save_result(self, mutation: Mutation, result: MutationResult) -> None: ...


@runtime_checkable
class MutationIdentityTracking(Protocol):
    """Optional transaction capability for verifying idempotent replays."""

    async def get_mutation_identity(
        self, mutation_id: UUID
    ) -> MutationIdentity | None: ...


class GatewayStore(Protocol):
    """SQL/NoSQL adapter. No connection creation or schema creation in the engine."""

    def transaction(self) -> AbstractAsyncContextManager[GatewayTransaction]: ...
    async def get_changes(self, cursor: int, limit: int) -> ChangeBatch: ...
    async def health_check(self) -> bool: ...


@dataclass(frozen=True)
class MutationHistoryEntry:
    identity: MutationIdentity
    result: MutationResult
    epoch: str | None


@runtime_checkable
class MutationHistoryStore(Protocol):
    """Optional authoritative ledger lookup; missing rows remain ambiguous."""

    async def mutation_history(
        self, mutation_id: UUID
    ) -> MutationHistoryEntry | None: ...


@runtime_checkable
class MutationReconciliationStore(Protocol):
    """Optional local capability for inspecting and settling uncertain writes."""

    def uncertain_mutations(self, limit: int) -> list[Mutation]: ...
    def reconcile_mutation(
        self, mutation: Mutation, history: MutationHistory
    ) -> bool: ...


@runtime_checkable
class SnapshotStore(Protocol):
    """Optional gateway capability backed by a consistent materialized view."""

    async def create_snapshot(
        self, *, projection: str, partition_id: str | None = None
    ) -> SnapshotDescriptor: ...
    async def read_snapshot(
        self,
        snapshot_id: str,
        page_token: str | None,
        limit: int,
        *,
        partition_id: str | None = None,
    ) -> SnapshotPage: ...
    async def close_snapshot(
        self, snapshot_id: str, *, partition_id: str | None = None
    ) -> None: ...


@runtime_checkable
class SnapshotRecoveryStore(Protocol):
    """Optional local-store capability for crash-safe snapshot installation."""

    def begin_snapshot(
        self, descriptor: SnapshotDescriptor, projection: str
    ) -> tuple[str | None, int, bool]: ...
    def apply_snapshot_page(self, page: SnapshotPage) -> None: ...
    def promote_snapshot(self, descriptor: SnapshotDescriptor) -> None: ...


def supports_mutation_history(component: object) -> bool:
    return getattr(component, "supports_mutation_history", False) is True


def supports_snapshots(component: object) -> bool:
    return getattr(component, "supports_snapshots", False) is True


@runtime_checkable
class EpochAwareStore(Protocol):
    """Optional GatewayStore capability: report the database epoch and head.

    The epoch is persisted in the database, so it survives restarts, and
    changes only through an explicit rotation after a restore.
    """

    async def feed_head(self) -> FeedHead: ...


@runtime_checkable
class PartitionedStore(Protocol):
    """GatewayStore in partitioned mode: one clock and feed per tenant partition.

    Stores set ``partitioned = True``. ``transaction``, ``get_changes`` and
    ``feed_head`` then take the partition to use, which the gateway resolves
    from the trusted tenant with ``partition_for``.
    """

    partitioned: bool

    async def partition_for(self, tenant_id: str) -> PartitionRef:
        """Return the tenant's partition or raise ``TenantAuthorizationError``."""
        ...

    def transaction(
        self, partition_id: str, *, tenant_id: str
    ) -> AbstractAsyncContextManager[GatewayTransaction]: ...
    async def get_changes(
        self, cursor: int, limit: int, *, partition_id: str
    ) -> ChangeBatch: ...
    async def feed_head(self, partition_id: str) -> FeedHead: ...
    async def health_check(self) -> bool: ...


class RemoteStore(Protocol):
    """Service boundary used by HTTP, direct in-process, or other integrations."""

    async def apply_mutations(
        self, mutations: list[Mutation]
    ) -> list[MutationResult]: ...
    async def get_changes(self, cursor: int, limit: int = 100) -> ChangeBatch: ...
    async def health_check(self) -> bool: ...
