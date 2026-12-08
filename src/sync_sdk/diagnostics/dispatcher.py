"""Bounded, asynchronous delivery of incidents to the investigator.

Diagnosis runs beside sync, never inside it. ``submit()`` never blocks and
never raises; when the queue is full the incident is dropped and counted. A
fault in diagnosis or in the report callback is counted and suppressed, and
never produces another incident.
"""

import asyncio
import inspect
import math
import time
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager, suppress
from typing import Any, Self

from ..telemetry import PipelineTelemetry, safe_telemetry
from .incident import FactValue, Incident, TransactionOutcome, capture_incident
from .investigator import Investigator
from .report import DiagnosticReport
from .sanitize import Sanitizer

ReportCallback = Callable[[DiagnosticReport], Awaitable[None] | None]


class DiagnosticDispatcher:
    """Queue incidents, coalesce repeats, and deliver reports to a callback.

    Use as an async context manager, or call ``start()`` and ``stop()``.
    Use one dispatcher per host authorization scope. Incidents with the same
    fingerprint within ``dedup_seconds`` are coalesced while retained in the cache.
    """

    def __init__(
        self,
        investigator: Investigator,
        on_report: ReportCallback,
        *,
        max_queue: int = 100,
        workers: int = 1,
        dedup_seconds: float = 300,
        max_fingerprints: int = 1024,
        investigate_ambiguous: bool = False,
        telemetry: PipelineTelemetry | None = None,
        clock: Callable[[], float] = time.monotonic,
    ):
        if (
            max_queue < 1
            or workers < 1
            or max_fingerprints < 1
            or not math.isfinite(dedup_seconds)
            or dedup_seconds < 0
        ):
            raise ValueError("Invalid dispatcher limits")
        self.investigator = investigator
        self.on_report = on_report
        self.workers = workers
        self.dedup_seconds = dedup_seconds
        self.max_fingerprints = max_fingerprints
        self.investigate_ambiguous = investigate_ambiguous
        self.telemetry = safe_telemetry(telemetry)
        self.clock = clock
        self._queue: asyncio.Queue[Incident] = asyncio.Queue(max_queue)
        self._seen: dict[str, float] = {}
        self._tasks: list[asyncio.Task[None]] = []
        self.suppressed: dict[str, int] = {}
        """Coalesced repeats for fingerprints still in the cache."""

    def submit(self, incident: Incident) -> bool:
        """Queue an incident; return False if it was coalesced or dropped."""
        try:
            now = self.clock()
            first_seen = self._seen.get(incident.fingerprint)
            if first_seen is not None and now - first_seen < self.dedup_seconds:
                self.suppressed[incident.fingerprint] = (
                    self.suppressed.get(incident.fingerprint, 0) + 1
                )
                self.telemetry.count("sync.diagnostics.incidents.coalesced")
                return False
            self._queue.put_nowait(incident)
        except asyncio.QueueFull:
            self.telemetry.count("sync.diagnostics.incidents.dropped")
            return False
        except Exception:  # noqa: BLE001 -- diagnostics must not affect sync
            self.telemetry.count("sync.diagnostics.failures")
            return False
        if self.dedup_seconds:
            self._seen.pop(incident.fingerprint, None)
            self.suppressed.pop(incident.fingerprint, None)
            if len(self._seen) == self.max_fingerprints:
                oldest = next(iter(self._seen))
                self._seen.pop(oldest)
                self.suppressed.pop(oldest, None)
            self._seen[incident.fingerprint] = now
        self.telemetry.count("sync.diagnostics.incidents.accepted")
        return True

    async def _work(self) -> None:
        while True:
            incident = await self._queue.get()
            try:
                options = (
                    {"investigate_ambiguous": True}
                    if self.investigate_ambiguous
                    else {}
                )
                report = await self.investigator.investigate(incident, **options)
                self.telemetry.count(
                    "sync.diagnostics.reports",
                    attributes={"sync.diagnostics.source": report.source},
                )
                result = self.on_report(report)
                if inspect.isawaitable(result):
                    await result
            except Exception:  # noqa: BLE001 -- never recurse into diagnostics
                self.telemetry.count("sync.diagnostics.failures")
            finally:
                self._queue.task_done()

    def start(self) -> None:
        if self._tasks:
            raise RuntimeError("Dispatcher is already running")
        self._tasks = [
            asyncio.create_task(self._work(), name=f"sync-diagnostics-{index}")
            for index in range(self.workers)
        ]

    async def drain(self) -> None:
        """Wait until every queued incident has been handled."""
        await self._queue.join()

    async def stop(self) -> None:
        """Cancel workers. Incidents still queued are discarded."""
        tasks = self._tasks
        for task in tasks:
            task.cancel()
        for task in tasks:
            with suppress(asyncio.CancelledError):
                await task
        if self._tasks is not tasks:
            return
        while not self._queue.empty():
            self._queue.get_nowait()
            self._queue.task_done()
        self._seen.clear()
        self.suppressed.clear()
        self._tasks = []

    async def __aenter__(self) -> Self:
        self.start()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.stop()


@contextmanager
def capture_incidents(
    dispatcher: DiagnosticDispatcher,
    *,
    stage: str,
    store: Any = None,
    component: str | None = None,
    correlation_id: str | None = None,
    transaction_outcome: TransactionOutcome = "unknown",
    facts: dict[str, FactValue] | None = None,
    sanitizer: Sanitizer | None = None,
    include_host_frames: bool = False,
) -> Iterator[None]:
    """Report any ``Exception`` raised inside the block, then re-raise it.

    ``store`` is an optional ``LocalStore``; its retry state, pending count,
    and cursor are added as facts. Cancellation and other ``BaseException``
    subclasses are not incidents and pass through untouched.

    Example::

        with capture_incidents(dispatcher, stage="client.sync", store=store):
            await client.sync_once()
    """
    try:
        yield
    except Exception as error:
        with suppress(Exception):
            retry = queue_depth = cursor = None
            if store is not None:
                with suppress(Exception):
                    retry = store.retry_state
                with suppress(Exception):
                    queue_depth = store.pending_count()
                with suppress(Exception):
                    cursor = store.cursor
            dispatcher.submit(
                capture_incident(
                    error,
                    stage=stage,
                    sanitizer=sanitizer,
                    component=component,
                    correlation_id=correlation_id,
                    transaction_outcome=transaction_outcome,
                    retry=retry,
                    queue_depth=queue_depth,
                    cursor=cursor,
                    facts=facts,
                    include_host_frames=include_host_frames,
                )
            )
        raise
