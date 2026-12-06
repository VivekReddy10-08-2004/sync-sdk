"""Bounded round-robin supervision for partition relays."""

import asyncio
import math
import random
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass

from ..ports import RecoveryRequired
from ..telemetry import PipelineTelemetry, safe_telemetry
from .ports import RelayOwnershipLost
from .relay import EventRelay, RelayReport, relay_error_is_permanent

PartitionDiscovery = Callable[[int, str | None], Awaitable[Sequence[str]]]
RelayFactory = Callable[[str], EventRelay]


@dataclass(frozen=True)
class RelaySupervisorReport:
    partitions: tuple[str, ...]
    published: int
    standby: int
    failures: tuple[tuple[str, str], ...]


class RelaySupervisor:
    """Service more partitions than workers without one task per partition."""

    def __init__(
        self,
        discover: PartitionDiscovery,
        relay_factory: RelayFactory,
        *,
        max_active_partitions: int = 8,
        telemetry: PipelineTelemetry | None = None,
    ) -> None:
        if not 1 <= max_active_partitions <= 1000:
            raise ValueError("max_active_partitions must be between 1 and 1000")
        self.discover = discover
        self.relay_factory = relay_factory
        self.max_active_partitions = max_active_partitions
        self.telemetry = safe_telemetry(telemetry)
        self._after: str | None = None
        self._stopping = asyncio.Event()
        self._blocked: dict[str, str] = {}
        self._failures: dict[str, int] = {}
        self._retry_at: dict[str, float] = {}
        self.last_report: RelaySupervisorReport | None = None

    @property
    def blocked_partitions(self) -> dict[str, str]:
        """Partitions requiring operator correction before another attempt."""
        return dict(self._blocked)

    def resume(self, partition_id: str) -> None:
        """Retry a partition after its permanent or recovery issue is resolved."""
        self._blocked.pop(partition_id, None)
        self._failures.pop(partition_id, None)
        self._retry_at.pop(partition_id, None)

    async def _next_partitions(self) -> tuple[str, ...]:
        found = tuple(await self.discover(self.max_active_partitions, self._after))
        if not found and self._after is not None:
            self._after = None
            found = tuple(await self.discover(self.max_active_partitions, None))
        if len(found) > self.max_active_partitions:
            raise ValueError("partition discovery exceeded its requested limit")
        if found != tuple(sorted(set(found))):
            raise ValueError("partition discovery must return unique sorted IDs")
        if found:
            self._after = found[-1]
        return found

    async def _visit(
        self, partition_id: str
    ) -> tuple[RelayReport | None, tuple[str, str] | None, bool]:
        relay: EventRelay | None = None
        report: RelayReport | None = None
        failure: tuple[str, str] | None = None
        blocked = False
        try:
            relay = self.relay_factory(partition_id)
            report = await relay.relay_once()
        except RecoveryRequired as error:
            failure = (partition_id, type(error).__name__)
            blocked = True
        except RelayOwnershipLost as error:
            failure = (partition_id, type(error).__name__)
        except Exception as error:  # noqa: BLE001 - isolate partition failure
            failure = (partition_id, type(error).__name__)
            blocked = relay_error_is_permanent(error)
        finally:
            if relay is not None:
                try:
                    await relay.close()
                except Exception as error:  # noqa: BLE001 - isolate cleanup failure
                    failure = failure or (partition_id, type(error).__name__)
                    blocked = blocked or relay_error_is_permanent(error)
        return report, failure, blocked

    async def run_once(self) -> RelaySupervisorReport:
        discovered = await self._next_partitions()
        now = time.monotonic()
        partitions = tuple(
            partition_id
            for partition_id in discovered
            if partition_id not in self._blocked
            and self._retry_at.get(partition_id, 0) <= now
        )
        outcomes = await asyncio.gather(
            *(self._visit(partition_id) for partition_id in partitions)
        )
        reports = [report for report, _, _ in outcomes if report is not None]
        failures = tuple(failure for _, failure, _ in outcomes if failure is not None)
        retry_from = time.monotonic()
        for partition_id, outcome in zip(partitions, outcomes, strict=True):
            _, failure, blocked = outcome
            if failure is None:
                self._failures.pop(partition_id, None)
                self._retry_at.pop(partition_id, None)
            elif blocked:
                self._blocked[partition_id] = failure[1]
            else:
                attempts = self._failures.get(partition_id, 0) + 1
                self._failures[partition_id] = attempts
                ceiling = min(60.0, 2 ** min(attempts - 1, 6))
                self._retry_at[partition_id] = retry_from + random.uniform(
                    ceiling / 2, ceiling
                )
        for _, error_type in failures:
            # Error type only: partition IDs are unbounded metric labels.
            self.telemetry.count(
                "sync.relay.supervisor.failures", attributes={"error.type": error_type}
            )
        self.last_report = RelaySupervisorReport(
            partitions,
            sum(report.published for report in reports),
            sum(report.standby for report in reports),
            failures,
        )
        return self.last_report

    def stop(self) -> None:
        """Start no new relay pages; ``run()`` returns after the current round."""
        self._stopping.set()

    async def run(self, *, interval: float = 1.0) -> None:
        if not math.isfinite(interval) or interval <= 0:
            raise ValueError("interval must be positive and finite")
        while not self._stopping.is_set():
            await self.run_once()
            try:
                await asyncio.wait_for(self._stopping.wait(), interval)
            except TimeoutError:
                pass
