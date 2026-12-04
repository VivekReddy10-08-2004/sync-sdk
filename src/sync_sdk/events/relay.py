"""Publish committed changes to a broker after they commit, never during.

The relay reads the gateway's committed change log, which every adapter
writes in the same transaction as business data, versions, and results. That
log is the publication outbox: there is no database-and-broker dual write.
Publication progress is a separate checkpoint saved only after the broker
acknowledges a page. Delivery is at least once.
"""

import asyncio
import math
import time
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

from ..models import ChangeBatch
from ..ports import RecoveryRequired, page_divergence, supports_epochs
from ..telemetry import PipelineTelemetry, safe_telemetry
from .envelope import EventRules
from .ports import (
    ChangeSource,
    CheckpointRegression,
    CoordinatedRelayCheckpointStore,
    EventPublisher,
    PublishFailed,
    RelayCheckpointStore,
    RelayLease,
    RelayOwnershipLost,
)


@dataclass(frozen=True)
class RelayReport:
    published: int
    skipped: int
    cursor: int
    has_more: bool
    standby: bool = False


class InMemoryCheckpointStore:
    """Non-durable checkpoints for tests and examples."""

    def __init__(self) -> None:
        self.cursors: dict[str, int] = {}

    async def load(self, relay: str) -> int:
        return self.cursors.get(relay, 0)

    async def save(self, relay: str, cursor: int) -> None:
        if cursor < self.cursors.get(relay, 0):
            raise CheckpointRegression(f"Relay {relay} checkpoint cannot move back")
        self.cursors[relay] = cursor


class EventRelay:
    """Move committed changes from a ``ChangeSource`` to an ``EventPublisher``.

    Run exactly one relay per ``name`` at a time. A broker outage stops
    publication but never affects sync: the change log keeps every committed
    change, and the relay resumes from its checkpoint.
    """

    def __init__(
        self,
        source: ChangeSource,
        publisher: EventPublisher,
        checkpoints: RelayCheckpointStore,
        rules: EventRules,
        *,
        name: str = "default",
        partition_id: str = "default",
        owner_id: str | None = None,
        lease_seconds: float = 30.0,
        batch_size: int = 100,
        telemetry: PipelineTelemetry | None = None,
    ):
        if not name or not partition_id or owner_id == "":
            raise ValueError("Relay name, partition, and owner must be nonempty")
        if not math.isfinite(lease_seconds) or lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive and finite")
        if not 1 <= batch_size <= 1000:
            raise ValueError("batch_size must be between 1 and 1000")
        self.source, self.publisher = source, publisher
        self.checkpoints, self.rules = checkpoints, rules
        self.name, self.batch_size = name, batch_size
        self.partition_id = partition_id
        self.owner_id = owner_id or str(uuid4())
        self.lease_seconds = float(lease_seconds)
        self._coordinated = (
            checkpoints
            if isinstance(checkpoints, CoordinatedRelayCheckpointStore)
            else None
        )
        self._lease: RelayLease | None = None
        self.telemetry = safe_telemetry(telemetry)
        self._lock = asyncio.Lock()
        self.epoch: str | None = None
        """Database epoch this relay has read under, learned from the source.

        Kept in memory only: a restarted relay adopts the current epoch. Keep
        relay checkpoints in the gateway database (the SDK's checkpoint stores
        do) so a restore rewinds them together with the change log.
        """

    async def _acquire(self) -> bool:
        if self._coordinated is None:
            return True
        if self._lease is not None:
            try:
                self._lease = await self._coordinated.renew(
                    self._lease, lease_seconds=self.lease_seconds
                )
                return True
            except RelayOwnershipLost:
                self._lease = None
        self._lease = await self._coordinated.acquire(
            self.name,
            self.owner_id,
            partition_id=self.partition_id,
            lease_seconds=self.lease_seconds,
        )
        if self._lease is None:
            return False
        if self.epoch is None:
            self.epoch = self._lease.database_epoch
        return True

    async def _save(self, cursor: int) -> None:
        if self._coordinated is None:
            await self.checkpoints.save(self.name, cursor)
            return
        if self._lease is None:
            raise RelayOwnershipLost("Relay has no active lease")
        await self._coordinated.save_fenced(self._lease, cursor)

    async def _publish(self, events) -> None:
        coordinated = self._coordinated
        if coordinated is None:
            await self.publisher.publish(events)
            return

        async def heartbeat() -> None:
            while True:
                await asyncio.sleep(self.lease_seconds / 3)
                if self._lease is None:
                    raise RelayOwnershipLost("Relay lease was released")
                self._lease = await coordinated.renew(
                    self._lease, lease_seconds=self.lease_seconds
                )

        publication = asyncio.create_task(self.publisher.publish(events))
        renewal = asyncio.create_task(heartbeat())
        try:
            done, _ = await asyncio.wait(
                {publication, renewal}, return_when=asyncio.FIRST_COMPLETED
            )
            if publication in done:
                await publication
                return
            publication.cancel()
            await asyncio.gather(publication, return_exceptions=True)
            await renewal
        finally:
            publication.cancel()
            renewal.cancel()
            await asyncio.gather(publication, renewal, return_exceptions=True)

    async def _release(self) -> None:
        if self._coordinated is not None and self._lease is not None:
            lease, self._lease = self._lease, None
            await self._coordinated.release(lease)

    async def _read(self, cursor: int) -> ChangeBatch:
        if supports_epochs(self.source):
            source: Any = self.source
            page = await source.get_changes(cursor, self.batch_size, epoch=self.epoch)
        else:
            page = await self.source.get_changes(cursor, self.batch_size)
        divergence = page_divergence(page, epoch=self.epoch, cursor=cursor)
        if divergence is not None:
            raise divergence
        if self.epoch is None and page.epoch is not None:
            self.epoch = page.epoch
        return page

    async def relay_once(self) -> RelayReport:
        """Publish one page of committed changes and save progress.

        If publishing fails, the error propagates. The checkpoint moves past
        the events the publisher reported as acknowledged (``PublishFailed``)
        and no further, so the next call resends only the rest of the page.
        """
        async with self._lock:
            attributes = {"sync.relay.name": self.name}
            try:
                if not await self._acquire():
                    cursor = await self.checkpoints.load(self.name)
                    self.telemetry.count("sync.relay.standby", attributes=attributes)
                    return RelayReport(0, 0, cursor, False, standby=True)
                return await self._relay_page(attributes)
            except Exception:
                self.telemetry.count("sync.relay.failures", attributes=attributes)
                raise

    async def _relay_page(self, attributes: dict[str, str]) -> RelayReport:
        started = time.perf_counter()
        cursor = await self.checkpoints.load(self.name)
        page = await self._read(cursor)
        routed = [self.rules.route(change) for change in page.changes]
        events = [event for event in routed if event is not None]
        skipped = len(routed) - len(events)
        if events:
            with self.telemetry.span(
                "sync.relay.publish",
                {**attributes, "sync.cursor": cursor, "sync.batch.size": len(events)},
            ):
                try:
                    await self._publish(events)
                except PublishFailed as error:
                    # Keep acknowledged progress so a retry resends only the rest.
                    if 0 < error.acknowledged <= len(events):
                        await self._save(events[error.acknowledged - 1][1].sequence)
                    raise
        if page.cursor != cursor:
            await self._save(page.cursor)
        self.telemetry.count("sync.relay.events.published", len(events), attributes)
        self.telemetry.count("sync.relay.events.skipped", skipped, attributes)
        self.telemetry.gauge("sync.relay.cursor", page.cursor, attributes)
        self.telemetry.record(
            "sync.relay.page.duration",
            (time.perf_counter() - started) * 1000,
            attributes,
        )
        return RelayReport(len(events), skipped, page.cursor, page.has_more)

    async def run(
        self,
        *,
        interval: float = 1.0,
        backoff_base: float = 1.0,
        backoff_cap: float = 60.0,
    ) -> None:
        """Relay until cancelled, backing off after failures.

        A full page is followed immediately by the next; an empty or partial
        page waits ``interval`` seconds. Errors are counted, never dropped
        silently, and retried after an exponential delay, except
        ``RecoveryRequired``: the source's history no longer matches this
        relay's checkpoint, so the relay stops by raising it.
        """
        if interval <= 0 or backoff_base <= 0 or backoff_cap < backoff_base:
            raise ValueError("Invalid relay timing")
        failures = 0
        while True:
            try:
                report = await self.relay_once()
            except (RecoveryRequired, RelayOwnershipLost):
                raise
            except Exception:  # noqa: BLE001 -- retry; the log keeps every change
                failures += 1
                delay = min(backoff_cap, backoff_base * 2 ** min(failures - 1, 30))
                await asyncio.sleep(delay)
                continue
            failures = 0
            await asyncio.sleep(0 if report.has_more else interval)
