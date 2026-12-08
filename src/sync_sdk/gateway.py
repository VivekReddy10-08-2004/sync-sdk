"""Reusable mutation pipeline with no database or web framework imports."""

import asyncio
import math
import random
import time
from collections.abc import Callable
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID

from pydantic import ValidationError

from .compatibility import SchemaCompatibilityError
from .models import (
    MUTATION_FINGERPRINT_VERSION,
    ChangeBatch,
    Mutation,
    MutationHistory,
    MutationResult,
    SnapshotDescriptor,
    SnapshotPage,
    SyncContext,
    mutation_fingerprint,
    validate_epoch,
    validate_partition_id,
)
from .ports import (
    EpochAwareStore,
    GatewayStore,
    GatewayTransaction,
    MutationHistoryStore,
    MutationIdentityConflict,
    MutationIdentityTracking,
    MutationRejected,
    PartitioningRequired,
    PartitionRef,
    RecoveryRequired,
    RetryableError,
    SnapshotStore,
    SnapshotUnsupported,
    TenantAuthorizationError,
)
from .registry import EntityRegistry
from .telemetry import PipelineTelemetry, safe_telemetry

MAX_MUTATIONS_PER_BATCH = 1000


def _check_history(
    *,
    client_epoch: str | None,
    cursor: int | None,
    server_epoch: str | None,
    high_water: int | None,
    minimum_cursor: int | None = None,
) -> None:
    """Raise ``RecoveryRequired`` if the client's view contradicts the database."""
    if client_epoch is not None:
        if server_epoch is None:
            raise RecoveryRequired("epoch_withdrawn", client_epoch=client_epoch)
        if client_epoch != server_epoch:
            raise RecoveryRequired(
                "epoch_changed",
                client_epoch=client_epoch,
                server_epoch=server_epoch,
                cursor=cursor,
                high_water=high_water,
            )
    if cursor is not None and high_water is not None and cursor > high_water:
        raise RecoveryRequired(
            "cursor_ahead",
            client_epoch=client_epoch,
            server_epoch=server_epoch,
            cursor=cursor,
            high_water=high_water,
        )
    if cursor is not None and minimum_cursor is not None and cursor < minimum_cursor:
        raise RecoveryRequired(
            "history_expired",
            client_epoch=client_epoch,
            server_epoch=server_epoch,
            cursor=cursor,
            high_water=high_water,
        )


def _check_arguments(
    epoch: str | None,
    cursor: int | None,
    partition: str | None = None,
    layout: int | None = None,
) -> None:
    if epoch is not None:
        validate_epoch(epoch)
    if cursor is not None and (isinstance(cursor, bool) or cursor < 0):
        raise ValueError("cursor must be a non-negative integer")
    if partition is not None:
        validate_partition_id(partition)
    if layout is not None and (isinstance(layout, bool) or layout < 0):
        raise ValueError("layout must be a non-negative integer")
    if partition is not None and not layout:
        raise ValueError("A client that sends its partition must send its layout")


class SyncGateway:
    supports_epochs = True
    supports_mutation_history = True
    supports_snapshots = True
    """Accepts the client's ``epoch`` and ``cursor`` (see ``supports_epochs``)."""
    supports_partitions = True
    """Accepts ``partition``, ``layout``, and a trusted ``context``.

    A single-partition store serves clients exactly as before and refuses a
    ``context``: it has no tenant boundary to enforce. A partitioned store
    (``store.partitioned is True``) requires a context on every call and
    serves only the context's tenant partition.
    """

    def __init__(
        self,
        store: GatewayStore,
        entities: EntityRegistry,
        *,
        telemetry: PipelineTelemetry | None = None,
        max_concurrency: int | None = None,
        admission_timeout: float = 1.0,
        max_tenant_concurrency: int | None = None,
        overload_retry_after: tuple[float, float] = (1.0, 3.0),
        rng: Callable[[], float] = random.random,
    ):
        """``max_concurrency`` bounds the pushes and pulls this process runs at
        once. Requests that wait longer than ``admission_timeout`` seconds for a
        slot fail with a retryable ``overloaded`` error instead of queueing
        without limit. ``None`` (the default) admits everything.

        ``max_tenant_concurrency`` additionally bounds each authenticated
        tenant (partitioned mode), so one tenant cannot hold every slot.
        A request waits at most ``admission_timeout`` in total for both.

        Rejected requests get a retry hint drawn uniformly from
        ``overload_retry_after`` (seconds), so rejected clients do not all
        return at the same instant. HTTP rounds it up to whole seconds.
        """
        for name, limit in (
            ("max_concurrency", max_concurrency),
            ("max_tenant_concurrency", max_tenant_concurrency),
        ):
            if limit is not None and (isinstance(limit, bool) or limit < 1):
                raise ValueError(f"{name} must be a positive integer")
        if not math.isfinite(admission_timeout) or admission_timeout < 0:
            raise ValueError("admission_timeout must be a non-negative number")
        low, high = overload_retry_after
        if not (math.isfinite(low) and math.isfinite(high) and 0 <= low <= high):
            raise ValueError(
                "overload_retry_after must be finite with 0 <= low <= high"
            )
        self.store, self.entities = store, entities
        self.telemetry = safe_telemetry(telemetry)
        self.admission_timeout = admission_timeout
        self.overload_retry_after = (float(low), float(high))
        self._rng = rng
        self._slots = (
            asyncio.Semaphore(max_concurrency) if max_concurrency is not None else None
        )
        self._tenant_limit = max_tenant_concurrency
        # tenant -> [permits, holders and waiters]. Admission runs before the
        # registry lookup, so idle entries are removed to bound unprovisioned IDs.
        self._tenant_slots: dict[str, list[Any]] = {}
        self._operation_gate: Any | None = None

    @property
    def partitioned(self) -> bool:
        return getattr(self.store, "partitioned", False) is True

    @asynccontextmanager
    async def _admit(self, tenant_id: str | None = None):
        if self._operation_gate is None:
            async with self._admission_slot(tenant_id):
                yield
            return
        async with self._operation_gate.operation(), self._admission_slot(tenant_id):
            yield

    def overload_hint(self) -> float:
        """A retry hint spread over ``overload_retry_after``."""
        low, high = self.overload_retry_after
        return low + (high - low) * self._rng()

    async def _acquire(self, permits: asyncio.Semaphore, deadline: float, scope: str):
        if not permits.locked():
            # A free permit is taken at once; wait_for(..., 0) would refuse it.
            await permits.acquire()
            return
        remaining = max(0.0, deadline - asyncio.get_running_loop().time())
        try:
            await asyncio.wait_for(permits.acquire(), remaining)
        except TimeoutError:
            self.telemetry.count(
                "sync.gateway.admission.rejected",
                attributes={"sync.admission.scope": scope},
            )
            raise RetryableError(
                "The gateway is at its concurrency limit"
                if scope == "global"
                else "This tenant is at its concurrency limit",
                reason="overloaded" if scope == "global" else "tenant_overloaded",
                retry_after=self.overload_hint(),
            ) from None

    @asynccontextmanager
    async def _admission_slot(self, tenant_id: str | None = None):
        tenant = tenant_id if self._tenant_limit is not None else None
        if self._slots is None and tenant is None:
            yield
            return
        # One deadline for both permits: the total wait is admission_timeout.
        deadline = asyncio.get_running_loop().time() + self.admission_timeout
        started = time.perf_counter()
        entry: list[Any] | None = None
        holds_tenant = holds_global = False
        try:
            try:
                if tenant is not None:
                    entry = self._tenant_slots.get(tenant)
                    if entry is None:
                        entry = [asyncio.Semaphore(self._tenant_limit or 1), 0]
                        self._tenant_slots[tenant] = entry
                    entry[1] += 1
                    # Tenant first, so no request holds a global slot while it
                    # waits behind its own tenant.
                    await self._acquire(entry[0], deadline, "tenant")
                    holds_tenant = True
                if self._slots is not None:
                    await self._acquire(self._slots, deadline, "global")
                    holds_global = True
            except RetryableError:
                outcome = "rejected"
                raise
            except asyncio.CancelledError:
                outcome = "cancelled"
                raise
            except BaseException:
                outcome = "error"
                raise
            else:
                outcome = "admitted"
            finally:
                self.telemetry.record(
                    "sync.gateway.admission.wait",
                    (time.perf_counter() - started) * 1000,
                    {"sync.admission.outcome": outcome},
                )
            yield
        finally:
            if holds_global and self._slots is not None:
                self._slots.release()
            if entry is not None:
                if holds_tenant:
                    entry[0].release()
                entry[1] -= 1
                if entry[1] == 0 and self._tenant_slots.get(tenant or "") is entry:
                    del self._tenant_slots[tenant or ""]

    async def _validate_store(self) -> None:
        validator = getattr(self.store, "validate_schema", None)
        if validator is not None:
            await validator()

    async def _scope(
        self,
        context: SyncContext | None,
        *,
        partition: str | None,
        layout: int | None,
        cursor: int | None,
        client_epoch: str | None,
    ) -> PartitionRef | None:
        """Resolve the partition a request may use, from trusted context only."""
        if not self.partitioned:
            if context is not None:
                raise TenantAuthorizationError(
                    "This gateway is not partitioned and cannot enforce a tenant "
                    "scope; configure a partitioned store or omit the context"
                )
            if partition is not None:
                raise RecoveryRequired(
                    "scope_changed", client_epoch=client_epoch, cursor=cursor
                )
            return None
        if context is None:
            raise TenantAuthorizationError()
        if layout is None:
            raise PartitioningRequired()
        store: Any = self.store
        ref: PartitionRef = await store.partition_for(context.tenant_id)
        if partition is None:
            if cursor:
                # Progress from before partitioning, or from another scope.
                raise RecoveryRequired(
                    "scope_changed", client_epoch=client_epoch, cursor=cursor
                )
        elif partition != ref.partition_id:
            raise RecoveryRequired(
                "scope_changed", client_epoch=client_epoch, cursor=cursor
            )
        elif layout != ref.layout_version:
            raise RecoveryRequired(
                "layout_changed", client_epoch=client_epoch, cursor=cursor
            )
        return ref

    def _count_refusal(self, error: Exception) -> None:
        if isinstance(error, RecoveryRequired):
            self.telemetry.count(
                "sync.gateway.recovery_required",
                attributes={"sync.recovery.reason": error.reason},
            )
        elif isinstance(error, (TenantAuthorizationError, PartitioningRequired)):
            self.telemetry.count(
                "sync.gateway.scope_refused",
                attributes={"sync.refusal": type(error).__name__},
            )

    async def apply_mutations(
        self,
        mutations: list[Mutation],
        *,
        epoch: str | None = None,
        cursor: int | None = None,
        partition: str | None = None,
        layout: int | None = None,
        context: SyncContext | None = None,
    ) -> list[MutationResult]:
        """Apply a batch atomically and return one result per mutation.

        ``epoch`` and ``cursor`` describe the history the client last synced
        with. When given, they are checked under the write lock before
        anything is applied: a different epoch, or a cursor beyond the latest
        committed change, raises ``RecoveryRequired`` and applies nothing.

        In partitioned mode the batch runs in the partition of
        ``context.tenant_id`` under that partition's lock only, every mutation
        must carry ``context.client_id``, and ``partition`` and ``layout`` are
        checked against the partition the context resolves to.
        """
        if len(mutations) > MAX_MUTATIONS_PER_BATCH:
            raise ValueError(
                f"A mutation batch cannot exceed {MAX_MUTATIONS_PER_BATCH} items"
            )
        _check_arguments(epoch, cursor, partition, layout)
        if context is not None and any(
            mutation.client_id != context.client_id for mutation in mutations
        ):
            raise TenantAuthorizationError(
                "Every mutation must carry the authenticated client ID"
            )
        started = time.perf_counter()
        results: list[MutationResult] = []
        outcome = "ok"
        with self.telemetry.span(
            "sync.gateway.apply", {"sync.batch.size": len(mutations)}
        ) as span:
            try:
                async with self._admit(context.tenant_id if context else None):
                    ref = await self._scope(
                        context,
                        partition=partition,
                        layout=layout,
                        cursor=cursor,
                        client_epoch=epoch,
                    )
                    await self._validate_store()
                    store: Any = self.store
                    opened = (
                        store.transaction()
                        if ref is None or context is None
                        else store.transaction(
                            ref.partition_id, tenant_id=context.tenant_id
                        )
                    )
                    async with opened as transaction:
                        _check_history(
                            client_epoch=epoch,
                            cursor=cursor,
                            server_epoch=getattr(transaction, "epoch", None),
                            high_water=getattr(transaction, "high_water", None),
                            minimum_cursor=getattr(transaction, "minimum_cursor", None),
                        )
                        for mutation in mutations:
                            result, is_new = await self._apply_mutation(
                                transaction, mutation, context
                            )
                            if is_new:
                                await transaction.save_result(mutation, result)
                            results.append(result)
            except (
                RecoveryRequired,
                TenantAuthorizationError,
                PartitioningRequired,
            ) as error:
                outcome = (
                    "recovery_required"
                    if isinstance(error, RecoveryRequired)
                    else "refused"
                )
                self._count_refusal(error)
                raise
            except Exception:
                outcome = "error"
                self.telemetry.count("sync.gateway.batch.failures")
                raise
            finally:
                self.telemetry.record(
                    "sync.gateway.batch.duration",
                    (time.perf_counter() - started) * 1000,
                    {"sync.outcome": outcome},
                )
                span.set_attribute("sync.outcome", outcome)

            for mutation, result in zip(mutations, results, strict=True):
                attributes = {
                    "sync.entity": mutation.entity,
                    "sync.operation": mutation.operation,
                    "sync.mutation.status": result.status,
                }
                self.telemetry.count("sync.gateway.mutations", attributes=attributes)
                span.add_event("sync.mutation.result", attributes)
                if result.status == "conflict":
                    self.telemetry.count(
                        "sync.gateway.conflicts",
                        attributes={"sync.entity": mutation.entity},
                    )
                elif result.status == "rejected":
                    self.telemetry.count(
                        "sync.gateway.failed_mutations",
                        attributes={
                            "sync.entity": mutation.entity,
                            "sync.mutation.status": result.status,
                        },
                    )
            return results

    async def _apply_mutation(
        self,
        transaction: GatewayTransaction,
        mutation: Mutation,
        context: SyncContext | None = None,
    ) -> tuple[MutationResult, bool]:
        tenant_id = context.tenant_id if context is not None else None
        existing = await transaction.get_result(mutation.mutation_id)
        if existing is not None:
            if isinstance(transaction, MutationIdentityTracking):
                identity = await transaction.get_mutation_identity(mutation.mutation_id)
                # Mutation IDs are global: another tenant's ID is a conflict,
                # and its saved result is never returned.
                if (
                    identity is None
                    or identity.client_id != mutation.client_id
                    or identity.tenant_id != tenant_id
                ):
                    raise MutationIdentityConflict(mutation.mutation_id)
                if identity.fingerprint is not None and (
                    identity.fingerprint_version != MUTATION_FINGERPRINT_VERSION
                    or identity.fingerprint
                    != mutation_fingerprint(mutation, tenant_id=tenant_id)
                ):
                    raise MutationIdentityConflict(mutation.mutation_id)
                if (
                    identity.fingerprint is None
                    and identity.fingerprint_version is not None
                ):
                    raise MutationIdentityConflict(mutation.mutation_id)
            elif tenant_id is not None:
                # Without identity evidence a result cannot be scoped to a tenant.
                raise MutationIdentityConflict(mutation.mutation_id)
            return existing, False

        entity = self.entities.get(mutation.entity)
        rejection = None
        if entity is None:
            rejection = "Entity is not registered"
        else:
            try:
                mutation = entity.validate(mutation)
            except ValidationError:
                rejection = "Payload failed entity validation"

        if rejection:
            return (
                MutationResult(
                    mutation_id=mutation.mutation_id,
                    status="rejected",
                    message=rejection,
                ),
                True,
            )

        assert entity is not None
        version = await transaction.get_version(mutation.entity, mutation.entity_id)
        conflict = entity.conflict_policy(mutation, version)
        if conflict:
            return (
                MutationResult(
                    mutation_id=mutation.mutation_id,
                    status="conflict",
                    server_version=version,
                    message=conflict,
                ),
                True,
            )

        version += 1
        try:
            await transaction.write(mutation, version)
        except MutationRejected as error:
            return (
                MutationResult(
                    mutation_id=mutation.mutation_id,
                    status="rejected",
                    message=str(error),
                ),
                True,
            )

        await transaction.append_change(mutation, version)
        return (
            MutationResult(
                mutation_id=mutation.mutation_id,
                status="applied",
                server_version=version,
            ),
            True,
        )

    async def get_changes(
        self,
        cursor: int,
        limit: int = 100,
        *,
        epoch: str | None = None,
        partition: str | None = None,
        layout: int | None = None,
        context: SyncContext | None = None,
    ) -> ChangeBatch:
        """Return committed changes after ``cursor``.

        With an epoch-aware store, the page carries the database ``epoch``
        and ``high_water`` mark, and the request is refused with
        ``RecoveryRequired`` if ``epoch`` differs from the database's or
        ``cursor`` is beyond the latest committed change. The cursor check
        applies even when the client sends no epoch.

        In partitioned mode only the context tenant's partition is read, and
        the page also carries ``partition_id`` and ``layout_version``.
        """
        if cursor < 0 or not 1 <= limit <= 1000:
            raise ValueError("Invalid cursor or page limit")
        _check_arguments(epoch, None, partition, layout)

        started = time.perf_counter()
        with self.telemetry.span(
            "sync.gateway.pull", {"sync.cursor": cursor, "sync.page.limit": limit}
        ) as span:
            try:
                async with self._admit(context.tenant_id if context else None):
                    ref = await self._scope(
                        context,
                        partition=partition,
                        layout=layout,
                        cursor=cursor,
                        client_epoch=epoch,
                    )
                    await self._validate_store()
                    page = await self._read_page(
                        cursor,
                        limit,
                        epoch=epoch,
                        partition_id=ref.partition_id if ref is not None else None,
                    )
            except (
                RecoveryRequired,
                TenantAuthorizationError,
                PartitioningRequired,
            ) as error:
                self._count_refusal(error)
                raise
            except Exception:
                self.telemetry.count("sync.gateway.pull.failures")
                raise
            finally:
                self.telemetry.record(
                    "sync.gateway.pull.duration",
                    (time.perf_counter() - started) * 1000,
                )
            span.set_attribute("sync.changes.returned", len(page.changes))
            span.set_attribute("sync.has_more", page.has_more)
            self.telemetry.count("sync.gateway.changes.returned", len(page.changes))
            return page

    async def _read_page(
        self,
        cursor: int,
        limit: int,
        *,
        epoch: str | None,
        partition_id: str | None,
    ) -> ChangeBatch:
        store: Any = self.store
        if partition_id is not None:
            before = await store.feed_head(partition_id)
            _check_history(
                client_epoch=epoch,
                cursor=cursor,
                server_epoch=before.epoch,
                high_water=before.sequence,
                minimum_cursor=before.minimum_cursor,
            )
            page = await store.get_changes(cursor, limit, partition_id=partition_id)
            head = await store.feed_head(partition_id)
        elif isinstance(self.store, EpochAwareStore):
            before = await self.store.feed_head()
            _check_history(
                client_epoch=epoch,
                cursor=cursor,
                server_epoch=before.epoch,
                high_water=before.sequence,
                minimum_cursor=before.minimum_cursor,
            )
            page = await self.store.get_changes(cursor, limit)
            head = await self.store.feed_head()
        else:
            page = await self.store.get_changes(cursor, limit)
            _check_history(
                client_epoch=epoch, cursor=None, server_epoch=None, high_water=None
            )
            return page
        if before.epoch != head.epoch:
            # A rotation landed during the read: the page may mix histories.
            raise RetryableError(
                "The database epoch changed during the read",
                reason="storage",
                retry_after=0,
            )
        # The head is read after the page and only moves forward, so it covers
        # every change in the page and labels it with the current epoch.
        _check_history(
            client_epoch=epoch,
            cursor=cursor,
            server_epoch=head.epoch,
            high_water=head.sequence,
            minimum_cursor=head.minimum_cursor,
        )
        return page.model_copy(
            update={
                "epoch": head.epoch,
                "high_water": head.sequence,
                "partition_id": head.partition_id,
                "layout_version": head.layout_version,
            }
        )

    async def mutation_history(
        self,
        mutation_id: UUID,
        *,
        client_id: str,
        fingerprint_version: int,
        fingerprint: str,
        partition: str | None = None,
        layout: int | None = None,
        context: SyncContext | None = None,
    ) -> MutationHistory:
        """Return a result only when every authenticated identity field matches."""
        if not client_id or fingerprint_version != MUTATION_FINGERPRINT_VERSION:
            raise ValueError("Invalid mutation history identity")
        if len(fingerprint) != 64 or any(
            character not in "0123456789abcdef" for character in fingerprint
        ):
            raise ValueError("Invalid mutation fingerprint")
        _check_arguments(None, None, partition, layout)
        if context is not None and context.client_id != client_id:
            raise TenantAuthorizationError()
        async with self._admit(context.tenant_id if context else None):
            await self._scope(
                context,
                partition=partition,
                layout=layout,
                cursor=0,
                client_epoch=None,
            )
            await self._validate_store()
            if not isinstance(self.store, MutationHistoryStore):
                return MutationHistory(state="history_unavailable")
            entry = await self.store.mutation_history(mutation_id)
            if entry is None:
                return MutationHistory(state="not_found_ambiguous")
            identity = entry.identity
            tenant_id = context.tenant_id if context is not None else None
            if identity.client_id != client_id or identity.tenant_id != tenant_id:
                return MutationHistory(state="not_found_ambiguous")
            if identity.fingerprint is None or entry.epoch is None:
                return MutationHistory(state="history_unavailable")
            if (
                identity.fingerprint_version != fingerprint_version
                or identity.fingerprint != fingerprint
            ):
                return MutationHistory(state="identity_conflict")
            return MutationHistory(
                state="verified_result", result=entry.result, epoch=entry.epoch
            )

    async def create_snapshot(
        self,
        projection: str,
        *,
        partition: str | None = None,
        layout: int | None = None,
        context: SyncContext | None = None,
    ) -> SnapshotDescriptor:
        """Create a scope-bound materialized snapshot, or fail closed."""
        if not projection or len(projection) > 128:
            raise ValueError("projection must contain 1 to 128 characters")
        _check_arguments(None, None, partition, layout)
        async with self._admit(context.tenant_id if context else None):
            ref = await self._scope(
                context,
                partition=partition,
                layout=layout,
                cursor=0,
                client_epoch=None,
            )
            await self._validate_store()
            if not isinstance(self.store, SnapshotStore):
                raise SnapshotUnsupported()
            partition_id = ref.partition_id if ref is not None else None
            descriptor = await self.store.create_snapshot(
                projection=projection, partition_id=partition_id
            )
            if descriptor.projection != projection:
                raise RetryableError(
                    "Snapshot adapter returned the wrong projection",
                    reason="protocol",
                )
            if descriptor.partition_id != partition_id:
                raise RetryableError(
                    "Snapshot adapter returned the wrong partition",
                    reason="protocol",
                )
            return descriptor

    async def read_snapshot(
        self,
        snapshot_id: str,
        page_token: str | None,
        limit: int = 1000,
        *,
        partition: str | None = None,
        layout: int | None = None,
        context: SyncContext | None = None,
    ) -> SnapshotPage:
        if not snapshot_id or len(snapshot_id) > 128 or not 1 <= limit <= 1000:
            raise ValueError("Invalid snapshot ID or page limit")
        _check_arguments(None, None, partition, layout)
        async with self._admit(context.tenant_id if context else None):
            ref = await self._scope(
                context,
                partition=partition,
                layout=layout,
                cursor=0,
                client_epoch=None,
            )
            await self._validate_store()
            if not isinstance(self.store, SnapshotStore):
                raise SnapshotUnsupported()
            page = await self.store.read_snapshot(
                snapshot_id,
                page_token,
                limit,
                partition_id=ref.partition_id if ref is not None else None,
            )
            if page.snapshot_id != snapshot_id or page.page_token != page_token:
                raise RetryableError(
                    "Snapshot adapter returned a page for another request",
                    reason="protocol",
                )
            return page

    async def close_snapshot(
        self,
        snapshot_id: str,
        *,
        partition: str | None = None,
        layout: int | None = None,
        context: SyncContext | None = None,
    ) -> None:
        if not snapshot_id or len(snapshot_id) > 128:
            raise ValueError("Invalid snapshot ID")
        _check_arguments(None, None, partition, layout)
        ref = await self._scope(
            context,
            partition=partition,
            layout=layout,
            cursor=0,
            client_epoch=None,
        )
        if not isinstance(self.store, SnapshotStore):
            raise SnapshotUnsupported()
        await self.store.close_snapshot(
            snapshot_id, partition_id=ref.partition_id if ref is not None else None
        )

    def partition_feed(self, partition_id: str) -> "PartitionFeed":
        """Administrative, unscoped reader of one partition's committed feed.

        For trusted infrastructure such as ``EventRelay``; never expose it to
        clients. Pages are labeled and history-checked like client pulls.
        """
        if not self.partitioned:
            raise ValueError("partition_feed() needs a partitioned store")
        return PartitionFeed(self, validate_partition_id(partition_id))

    async def health_check(self) -> bool:
        try:
            await self._validate_store()
            return await self.store.health_check()
        except SchemaCompatibilityError:
            return False


class PartitionFeed:
    """One partition's committed change feed, for trusted relays.

    Fits ``ChangeSource`` and supports epochs, so ``EventRelay`` validates it
    like the single-partition feed.
    """

    supports_epochs = True

    def __init__(self, gateway: SyncGateway, partition_id: str):
        self.gateway, self.partition_id = gateway, partition_id

    async def get_changes(
        self, cursor: int, limit: int, *, epoch: str | None = None
    ) -> ChangeBatch:
        if cursor < 0 or not 1 <= limit <= 1000:
            raise ValueError("Invalid cursor or page limit")
        _check_arguments(epoch, None)
        async with self.gateway._admit():
            await self.gateway._validate_store()
            return await self.gateway._read_page(
                cursor, limit, epoch=epoch, partition_id=self.partition_id
            )
