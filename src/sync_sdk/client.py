"""Bounded sync cycles and an optional reconnect loop."""

import asyncio
import math
import random
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from threading import Lock
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID, uuid4

from .models import (
    MUTATION_FINGERPRINT_VERSION,
    ChangeBatch,
    Mutation,
    MutationResult,
    mutation_fingerprint,
)
from .ports import (
    AsyncStoreExecution,
    DispatchTracking,
    LocalStore,
    MutationReconciliationStore,
    PartitionTracking,
    ProtocolError,
    PushTooLarge,
    RecoveryRequired,
    RecoveryTracking,
    RetryableError,
    RetryTiming,
    RetryTimingTracking,
    SnapshotRecoveryStore,
    SnapshotUnsupported,
    SyncTransport,
    TenantAuthorizationError,
    supports_epochs,
    supports_mutation_history,
    supports_partitions,
    supports_snapshots,
)
from .store import OutboxIntegrityError, SQLiteStore
from .telemetry import PipelineTelemetry, safe_telemetry

if TYPE_CHECKING:
    import httpx


@dataclass(frozen=True)
class SyncReport:
    pushed: int = 0
    pulled: int = 0
    retry_at: float | None = None
    retry_hint_capped: bool = False
    retry_clock_adjusted: bool = False


HINT_JITTER_FRACTION = 0.5
HINT_JITTER_CAP = 1.0


def retry_delay(
    attempts: int,
    retry_hint: float,
    *,
    backoff_base: float,
    backoff_cap: float,
    max_retry_after: float,
    jitter: Callable[[], float] = random.random,
) -> tuple[float, bool]:
    """Seconds to wait before retry number ``attempts + 1``, and whether the
    server's hint was capped at ``max_retry_after``.

    The delay is the larger of jittered exponential backoff and the server's
    hint. When the hint wins, up to ``HINT_JITTER_CAP`` seconds of extra
    jitter are added, so clients rejected together (HTTP hints are
    whole seconds) do not return together. The hint is never shortened.
    """
    ceiling = min(backoff_cap, backoff_base * 2 ** min(attempts, 30))
    hint = max(0.0, retry_hint) if math.isfinite(retry_hint) else max_retry_after
    hint_capped = not math.isfinite(retry_hint) or hint > max_retry_after
    backoff = ceiling * (0.5 + 0.5 * jitter())
    delay = max(min(hint, max_retry_after), backoff)
    # Backoff is already jittered; a flat hint that wins over it is not.
    if 0 < hint >= backoff and not hint_capped:
        spread = min(HINT_JITTER_CAP, delay * HINT_JITTER_FRACTION)
        delay = min(delay + spread * jitter(), max_retry_after)
    return delay, hint_capped


class SyncClient:
    def __init__(
        self,
        store: LocalStore,
        http: "httpx.AsyncClient | None" = None,
        *,
        transport: SyncTransport | None = None,
        batch_size: int = 100,
        max_batches: int = 10,
        backoff_base: float = 1,
        backoff_cap: float = 60,
        max_retry_after: float = 3600,
        clock: Callable[[], float] = time.time,
        monotonic: Callable[[], float] = time.monotonic,
        jitter: Callable[[], float] = random.random,
        telemetry: PipelineTelemetry | None = None,
        tenant_id: str | None = None,
    ):
        if not 1 <= batch_size <= 1000 or max_batches < 1:
            raise ValueError("Invalid batch limits")
        if (
            not math.isfinite(backoff_base)
            or not math.isfinite(backoff_cap)
            or backoff_base <= 0
            or backoff_cap < backoff_base
        ):
            raise ValueError("Invalid backoff limits")
        if not math.isfinite(max_retry_after) or max_retry_after <= 0:
            raise ValueError("max_retry_after must be a positive finite duration")
        if (http is None) == (transport is None):
            raise ValueError("Provide exactly one of transport or http")
        if http is not None:
            from .adapters.http import HTTPTransport

            transport = HTTPTransport(http, clock=clock)
        assert transport is not None
        if tenant_id is None:
            context = getattr(transport, "context", None)
            tenant_id = getattr(context, "tenant_id", None)
        bind_tenant = getattr(store, "bind_tenant", None)
        if tenant_id is not None and bind_tenant is not None:
            bind_tenant(tenant_id)
        self.store, self.transport = store, transport
        self.tenant_id = tenant_id
        self.batch_size, self.max_batches = batch_size, max_batches
        self._push_batch_size = batch_size
        self.backoff_base, self.backoff_cap = backoff_base, backoff_cap
        self.max_retry_after = max_retry_after
        self.clock, self.monotonic, self.jitter = clock, monotonic, jitter
        self.telemetry = safe_telemetry(telemetry)
        self._lock = asyncio.Lock()
        self._wake_lock = Lock()
        self._worker_wakeup: tuple[asyncio.AbstractEventLoop, asyncio.Event] | None = (
            None
        )
        self._wake_requested = False
        self._retry_attempts: int | None = None
        self._retry_deadline: float | None = None

    def register_entity(
        self,
        *,
        name: str,
        foreign_keys: Mapping[str, str] | Sequence[Any],
        version: int = 1,
    ) -> None:
        """Register foreign keys for automatic local dependency inference."""
        register = getattr(self.store, "register_entity", None)
        if register is None:
            raise TypeError("This local store does not support entity registration")
        options: dict[str, Any] = {"name": name, "foreign_keys": foreign_keys}
        if version != 1:
            options["version"] = version
        register(**options)

    async def reconcile_uncertain(self, *, limit: int = 100) -> dict[str, int]:
        """Verify quarantined transmitted mutations without automatically replaying."""
        if not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        if not isinstance(self.store, MutationReconciliationStore):
            raise TypeError("This local store does not support mutation reconciliation")
        async with self._lock:
            if isinstance(self.store, RecoveryTracking):
                state = await self._store_call("recovery_state")
                if state is not None:
                    raise state.error()
            mutations = await self._store_call("uncertain_mutations", limit)
            if not supports_mutation_history(self.transport):
                return {
                    "examined": len(mutations),
                    "settled": 0,
                    "held": len(mutations),
                }
            scope = await self._scope()
            transport: Any = self.transport
            settled = 0
            for mutation in mutations:
                history = await transport.mutation_history(
                    mutation.mutation_id,
                    client_id=mutation.client_id,
                    fingerprint_version=MUTATION_FINGERPRINT_VERSION,
                    fingerprint=mutation_fingerprint(
                        mutation, tenant_id=self.tenant_id
                    ),
                    **scope,
                )
                if await self._store_call("reconcile_mutation", mutation, history):
                    settled += 1
            return {
                "examined": len(mutations),
                "settled": settled,
                "held": len(mutations) - settled,
            }

    async def recover(self, *, projection: str, page_size: int = 1000):
        """Install a verified snapshot while preserving and classifying the outbox."""
        if not projection or len(projection) > 128:
            raise ValueError("projection must contain 1 to 128 characters")
        if not 1 <= page_size <= 1000:
            raise ValueError("page_size must be between 1 and 1000")
        if not supports_snapshots(self.transport):
            raise SnapshotUnsupported()
        if not isinstance(self.store, RecoveryTracking) or not isinstance(
            self.store, SnapshotRecoveryStore
        ):
            raise TypeError("This local store does not support snapshot recovery")

        async with self._lock:
            if await self._store_call("recovery_state") is None:
                raise ValueError("Recovery is not required")
            scope = await self._scope()
            transport: Any = self.transport
            descriptor = await transport.create_snapshot(projection, **scope)
            try:
                try:
                    token, received, complete = await self._store_call(
                        "begin_snapshot", descriptor, projection
                    )
                except ValueError as error:
                    raise ProtocolError("Invalid snapshot descriptor") from error
                seen_tokens: set[str] = set()
                while not complete:
                    page = await transport.read_snapshot(
                        descriptor.snapshot_id, token, page_size, **scope
                    )
                    if len(page.records) > page_size:
                        raise ProtocolError("Snapshot page exceeded the requested size")
                    if page.next_page_token is not None and not page.records:
                        raise ProtocolError("Snapshot returned an empty non-final page")
                    received += len(page.records)
                    if received > descriptor.record_count:
                        raise ProtocolError(
                            "Snapshot exceeded its declared record count"
                        )
                    try:
                        await self._store_call("apply_snapshot_page", page)
                    except ValueError as error:
                        raise ProtocolError("Invalid snapshot page") from error
                    token = page.next_page_token
                    if token is None:
                        complete = True
                        break
                    if token in seen_tokens:
                        raise ProtocolError("Snapshot page token repeated")
                    seen_tokens.add(token)
                if received != descriptor.record_count:
                    raise ProtocolError(
                        "Snapshot ended before its declared record count"
                    )
                try:
                    await self._store_call("promote_snapshot", descriptor)
                except OutboxIntegrityError:
                    raise
                except ValueError as error:
                    raise ProtocolError("Invalid snapshot manifest") from error
                return descriptor
            finally:
                try:
                    await transport.close_snapshot(descriptor.snapshot_id, **scope)
                except Exception:  # noqa: BLE001 - cleanup cannot mask recovery
                    self.telemetry.count("sync.client.snapshot.cleanup_failures")

    def enqueue(
        self,
        *,
        entity: str,
        entity_id: str,
        operation: Literal["create", "update", "delete"],
        payload: dict | None = None,
        base_version: int | None = None,
        depends_on: Iterable[UUID] | None = None,
        priority: int | None = None,
        scope: str | None = None,
        not_before: float | None = None,
    ) -> Mutation:
        """Create a mutation and commit it to the local outbox.

        The scheduling options are forwarded to the store only when given, so
        stores without scheduling support keep working with plain calls. See
        ``SQLiteStore.enqueue`` for their meaning.
        """
        mutation, options = self._prepare_enqueue(
            entity,
            entity_id,
            operation,
            payload,
            base_version,
            depends_on,
            priority,
            scope,
            not_before,
        )
        if options:
            self.store.enqueue(mutation, **options)  # type: ignore[call-arg]
        else:
            self.store.enqueue(mutation)
        self._notify_worker()
        self.telemetry.gauge("sync.client.queue.depth", self.store.pending_count())
        return mutation

    async def enqueue_async(
        self,
        *,
        entity: str,
        entity_id: str,
        operation: Literal["create", "update", "delete"],
        payload: dict | None = None,
        base_version: int | None = None,
        depends_on: Iterable[UUID] | None = None,
        priority: int | None = None,
        scope: str | None = None,
        not_before: float | None = None,
    ) -> Mutation:
        """Enqueue without running SQLite work on the application event loop."""
        mutation, options = self._prepare_enqueue(
            entity,
            entity_id,
            operation,
            payload,
            base_version,
            depends_on,
            priority,
            scope,
            not_before,
        )
        if isinstance(self.store, SQLiteStore):
            await self.store.run_async(
                "enqueue", mutation, _on_success=self._notify_worker, **options
            )
        else:
            await self._store_call("enqueue", mutation, **options)
            self._notify_worker()
        depth = await self._store_call("pending_count")
        self.telemetry.gauge("sync.client.queue.depth", depth)
        return mutation

    def _notify_worker(self) -> None:
        with self._wake_lock:
            if self._worker_wakeup is None or self._wake_requested:
                return
            loop, event = self._worker_wakeup
            self._wake_requested = True
            # The SQLite commit callback can run off-loop as the worker shuts down.
            with suppress(RuntimeError):
                loop.call_soon_threadsafe(event.set)

    def _prepare_enqueue(
        self,
        entity: str,
        entity_id: str,
        operation: Literal["create", "update", "delete"],
        payload: dict | None,
        base_version: int | None,
        depends_on: Iterable[UUID] | None,
        priority: int | None,
        scope: str | None,
        not_before: float | None,
    ) -> tuple[Mutation, dict[str, Any]]:
        mutation = Mutation(
            mutation_id=uuid4(),
            client_id=self.store.client_id,
            entity=entity,
            entity_id=entity_id,
            operation=operation,
            payload=payload or {},
            base_version=base_version,
            created_at=datetime.now(UTC),
        )
        options = {
            name: value
            for name, value in (
                ("depends_on", depends_on),
                ("priority", priority),
                ("scope", scope),
                ("not_before", not_before),
            )
            if value is not None
        }
        return mutation, options

    async def _store_call(self, operation: str, /, *args, **kwargs):
        if isinstance(self.store, AsyncStoreExecution):
            return await self.store.run_async(operation, *args, **kwargs)
        target = getattr(self.store, operation)
        return target(*args, **kwargs) if callable(target) else target

    async def _scope(self) -> dict[str, Any]:
        """The partition scope to send: saved partition and layout (0 if none).

        Sent only when both the transport and the store support partitions;
        a partitioned gateway refuses clients that cannot remember a scope.
        """
        if not supports_partitions(self.transport) or not isinstance(
            self.store, PartitionTracking
        ):
            return {}
        return {
            "partition": await self._store_call("partition_id"),
            "layout": await self._store_call("layout_version") or 0,
        }

    async def _initialize_partition_scope(self) -> ChangeBatch | None:
        """Learn a partition before the first push, without trusting an unbound DB."""
        if not supports_partitions(self.transport) or not isinstance(
            self.store, PartitionTracking
        ):
            return None
        if await self._store_call("partition_id") is not None:
            return None
        epoch = (
            await self._store_call("epoch")
            if isinstance(self.store, RecoveryTracking)
            else None
        )
        page = await self._pull(epoch=epoch, cursor=await self._store_call("cursor"))
        if page.partition_id is not None and self.tenant_id is None:
            raise TenantAuthorizationError(
                "Bind the local database to its authenticated tenant before syncing"
            )
        return page

    async def _push(
        self,
        batch: list[Mutation],
        *,
        epoch: str | None,
        cursor: int,
    ) -> list[MutationResult]:
        if supports_epochs(self.transport):
            transport: Any = self.transport
            return await transport.push(
                batch, epoch=epoch, cursor=cursor, **await self._scope()
            )
        return await self.transport.push(batch)

    async def _pull(self, *, epoch: str | None, cursor: int) -> ChangeBatch:
        if supports_epochs(self.transport):
            transport: Any = self.transport
            return await transport.pull(
                cursor, self.batch_size, epoch=epoch, **await self._scope()
            )
        return await self.transport.pull(cursor, self.batch_size)

    async def _schedule_retry(
        self, attempts: int, retry_at: float, delay: float
    ) -> None:
        if isinstance(self.store, RetryTimingTracking):
            await self._store_call(
                "schedule_retry",
                attempts,
                retry_at,
                delay=delay,
                scheduled_at=self.clock(),
            )
        else:
            await self._store_call("schedule_retry", attempts, retry_at)
        self._retry_attempts = attempts
        self._retry_deadline = self.monotonic() + delay

    async def _retry_wait(
        self, attempts: int, retry_at: float, timing: RetryTiming | None
    ) -> tuple[float, bool]:
        now = self.clock()
        adjusted = False
        if timing is not None and timing.attempts == attempts:
            if now < timing.scheduled_at:
                remaining = timing.delay
                adjusted = True
                await self._store_call(
                    "schedule_retry",
                    attempts,
                    now + remaining,
                    delay=remaining,
                    scheduled_at=now,
                )
            else:
                remaining = max(0.0, timing.delay - (now - timing.scheduled_at))
        else:
            raw = max(0.0, retry_at - now)
            remaining = min(raw, max(self.backoff_cap, self.max_retry_after))
            adjusted = remaining < raw

        if self._retry_attempts != attempts or self._retry_deadline is None:
            self._retry_attempts = attempts
            self._retry_deadline = self.monotonic() + remaining
        else:
            remaining = min(
                remaining, max(0.0, self._retry_deadline - self.monotonic())
            )
        return remaining, adjusted

    async def sync_once(self) -> SyncReport:
        """Push and pull bounded batches; save retry time after connection failures.

        Raises ``RecoveryRequired``, without retrying, when the gateway's
        history no longer matches this client's checkpoint. A tracking store
        persists it, and every later call raises it again without network
        I/O until the client is recovered. Pending mutations are kept.
        """
        async with self._lock:
            started = time.perf_counter()
            sqlite = isinstance(self.store, SQLiteStore)
            if sqlite:
                (
                    queue_depth,
                    (attempts, retry_at),
                    state,
                    timing,
                ) = await self._store_call("_sync_status")
            else:
                queue_depth = await self._store_call("pending_count")
            self.telemetry.gauge("sync.client.queue.depth", queue_depth)
            with self.telemetry.span(
                "sync.client.sync", {"sync.queue.depth": queue_depth}
            ) as sync_span:
                if not sqlite:
                    attempts, retry_at = await self._store_call("retry_state")
                pushed = pulled = 0
                outcome = "ok"
                try:
                    if not sqlite:
                        state = (
                            await self._store_call("recovery_state")
                            if isinstance(self.store, RecoveryTracking)
                            else None
                        )
                        timing = (
                            await self._store_call("retry_timing")
                            if state is None
                            and isinstance(self.store, RetryTimingTracking)
                            else None
                        )
                    if state is not None:
                        raise state.error()
                    retry_wait, clock_adjusted = await self._retry_wait(
                        attempts, retry_at, timing
                    )
                    if retry_wait > 0:
                        outcome = "waiting"
                        retry_at = self.clock() + retry_wait
                        sync_span.set_attribute("sync.retry.at", retry_at)
                        if clock_adjusted:
                            self.telemetry.count("sync.client.retry.clock_adjusted")
                            sync_span.add_event("sync.retry.clock_adjusted")
                        return SyncReport(
                            retry_at=retry_at,
                            retry_clock_adjusted=clock_adjusted,
                        )

                    first_page = (
                        await self._initialize_partition_scope()
                        if queue_depth
                        else None
                    )
                    if first_page is not None and first_page.partition_id is not None:
                        try:
                            await self._store_call("apply_page", first_page)
                        except ValueError as error:
                            raise ProtocolError("Invalid change-feed page") from error
                        pulled += len(first_page.changes)

                    fitting_prefix = getattr(self.transport, "fitting_prefix", None)
                    for _ in range(self.max_batches):
                        if sqlite:
                            batch, cursor, epoch, held = await self._store_call(
                                "_prepare_dispatch",
                                self._push_batch_size,
                                fitting_prefix,
                            )
                            if held:
                                continue
                        else:
                            batch = await self._store_call(
                                "pending", self._push_batch_size
                            )
                            if not batch:
                                break
                            if fitting_prefix is not None:
                                batch = batch[: fitting_prefix(batch)]
                                if not batch:
                                    raise PushTooLarge(
                                        "Local store cannot hold an oversized mutation"
                                    )
                            if isinstance(self.store, DispatchTracking):
                                await self._store_call(
                                    "mark_dispatched",
                                    [mutation.mutation_id for mutation in batch],
                                )
                            cursor = await self._store_call("cursor")
                            epoch = (
                                await self._store_call("epoch")
                                if isinstance(self.store, RecoveryTracking)
                                else None
                            )
                        if not batch:
                            break
                        try:
                            with self.telemetry.span(
                                "sync.client.push", {"sync.batch.size": len(batch)}
                            ):
                                results = await self._push(
                                    batch, epoch=epoch, cursor=cursor
                                )
                        except PushTooLarge:
                            if len(batch) > 1:
                                self._push_batch_size = len(batch) // 2
                            elif sqlite:
                                await self._store_call(
                                    "_hold_rejected_dispatch", batch[0].mutation_id
                                )
                            else:
                                raise
                            continue
                        if len(results) != len(batch) or {
                            result.mutation_id for result in results
                        } != {mutation.mutation_id for mutation in batch}:
                            raise ProtocolError(
                                "Mutation acknowledgements do not match submitted batch"
                            )
                        await self._store_call("acknowledge", results)
                        pushed += len(results)
                        for result in results:
                            self.telemetry.count(
                                "sync.client.mutations",
                                attributes={"sync.mutation.status": result.status},
                            )

                    for _ in range(self.max_batches):
                        cursor = await self._store_call("cursor")
                        epoch = (
                            await self._store_call("epoch")
                            if isinstance(self.store, RecoveryTracking)
                            else None
                        )
                        with self.telemetry.span(
                            "sync.client.pull", {"sync.cursor": cursor}
                        ):
                            page = await self._pull(epoch=epoch, cursor=cursor)
                        try:
                            await self._store_call("apply_page", page)
                        except ValueError as error:
                            raise ProtocolError("Invalid change-feed page") from error
                        pulled += len(page.changes)
                        self.telemetry.count(
                            "sync.client.changes.pulled", len(page.changes)
                        )
                        if not page.has_more:
                            break
                except RecoveryRequired as error:
                    outcome = "recovery_required"
                    if isinstance(self.store, RecoveryTracking):
                        await self._store_call("require_recovery", error)
                    self.telemetry.count(
                        "sync.client.recovery_required",
                        attributes={"sync.recovery.reason": error.reason},
                    )
                    sync_span.add_event(
                        "sync.recovery.required", {"sync.recovery.reason": error.reason}
                    )
                    raise
                except RetryableError as error:
                    outcome = "retry"
                    delay, hint_capped = retry_delay(
                        attempts,
                        error.retry_after,
                        backoff_base=self.backoff_base,
                        backoff_cap=self.backoff_cap,
                        max_retry_after=self.max_retry_after,
                        jitter=self.jitter,
                    )
                    retry_at = self.clock() + delay
                    await self._schedule_retry(attempts + 1, retry_at, delay)
                    failure_attributes = {"sync.failure.type": error.reason}
                    self.telemetry.count(
                        "sync.client.transport.failures",
                        attributes=failure_attributes,
                    )
                    if error.reason == "connection":
                        self.telemetry.count("sync.client.connection.failures")
                    self.telemetry.count(
                        "sync.client.retries", attributes=failure_attributes
                    )
                    self.telemetry.record("sync.client.retry.delay", delay)
                    if hint_capped:
                        self.telemetry.count("sync.client.retry.hint_capped")
                    event_attributes = {
                        "sync.retry.attempt": attempts + 1,
                        "sync.retry.delay": delay,
                        "sync.failure.type": error.reason,
                    }
                    if hint_capped:
                        event_attributes["sync.retry.hint_capped"] = True
                    sync_span.add_event("sync.retry.scheduled", event_attributes)
                    return SyncReport(
                        pushed,
                        pulled,
                        retry_at,
                        retry_hint_capped=hint_capped,
                    )
                except Exception:
                    outcome = "error"
                    self.telemetry.count("sync.client.failures")
                    raise
                else:
                    await self._store_call("schedule_retry", 0, 0)
                    self._retry_attempts = self._retry_deadline = None
                    return SyncReport(pushed, pulled)
                finally:
                    depth = await self._store_call("pending_count")
                    self.telemetry.gauge("sync.client.queue.depth", depth)
                    self.telemetry.record(
                        "sync.client.sync.duration",
                        (time.perf_counter() - started) * 1000,
                        {"sync.outcome": outcome},
                    )
                    sync_span.set_attribute("sync.outcome", outcome)
                    sync_span.set_attribute("sync.mutations.pushed", pushed)
                    sync_span.set_attribute("sync.changes.pulled", pulled)
                    sync_span.set_attribute("sync.queue.depth", depth)

    async def run(self, *, poll_interval: float = 1) -> None:
        """Sync on local commits and poll for remote changes until cancelled.

        The caller owns HTTP and SQLite lifetimes. Run one worker per client.
        Stops by raising on errors that retrying cannot fix, including
        ``RecoveryRequired``.
        """
        if poll_interval <= 0:
            raise ValueError("poll_interval must be positive")
        event = asyncio.Event()
        with self._wake_lock:
            if self._worker_wakeup is not None:
                raise RuntimeError("A sync worker is already running for this client")
            self._worker_wakeup = (asyncio.get_running_loop(), event)
        try:
            while True:
                # Clear before scanning so commits during the cycle trigger another pass.
                with self._wake_lock:
                    event.clear()
                    self._wake_requested = False
                report = await self.sync_once()
                if report.retry_at is not None:
                    deadline = self._retry_deadline or self.monotonic()
                    await asyncio.sleep(max(0, deadline - self.monotonic()))
                else:
                    with suppress(TimeoutError):
                        async with asyncio.timeout(poll_interval):
                            await event.wait()
        finally:
            with self._wake_lock:
                self._worker_wakeup = None
