"""Publish committed changes to a broker after they commit, never during.

The relay reads the gateway's committed change log, which every adapter
writes in the same transaction as business data, versions, and results. That
log is the publication outbox: there is no database-and-broker dual write.
Publication progress is a separate checkpoint saved only after the broker
acknowledges a page. Delivery is at least once.
"""

import asyncio
import time
from dataclasses import dataclass
from typing import Any

from ..models import ChangeBatch
from ..ports import RecoveryRequired, page_divergence, supports_epochs
from ..telemetry import PipelineTelemetry, safe_telemetry
from .envelope import EventRules
from .ports import (
    ChangeSource,
    CheckpointRegression,
    EventPublisher,
    PublishFailed,
    RelayCheckpointStore,
)


@dataclass(frozen=True)
class RelayReport:
    published: int
    skipped: int
    cursor: int
    has_more: bool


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
        batch_size: int = 100,
        telemetry: PipelineTelemetry | None = None,
    ):
        if not name:
            raise ValueError("Relay name must be nonempty")
        if not 1 <= batch_size <= 1000:
            raise ValueError("batch_size must be between 1 and 1000")
        self.source, self.publisher = source, publisher
        self.checkpoints, self.rules = checkpoints, rules
        self.name, self.batch_size = name, batch_size
        self.telemetry = safe_telemetry(telemetry)
        self._lock = asyncio.Lock()
        self.epoch: str | None = None
        """Database epoch this relay has read under, learned from the source.

        Kept in memory only: a restarted relay adopts the current epoch. Keep
        relay checkpoints in the gateway database (the SDK's checkpoint stores
        do) so a restore rewinds them together with the change log.
        """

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
                    await self.publisher.publish(events)
                except PublishFailed as error:
                    # Keep acknowledged progress so a retry resends only the rest.
                    if 0 < error.acknowledged <= len(events):
                        await self.checkpoints.save(
                            self.name, events[error.acknowledged - 1][1].sequence
                        )
                    raise
        if page.cursor != cursor:
            await self.checkpoints.save(self.name, page.cursor)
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
            except RecoveryRequired:
                raise
            except Exception:  # noqa: BLE001 -- retry; the log keeps every change
                failures += 1
                delay = min(backoff_cap, backoff_base * 2 ** min(failures - 1, 30))
                await asyncio.sleep(delay)
                continue
            failures = 0
            await asyncio.sleep(0 if report.has_more else interval)
