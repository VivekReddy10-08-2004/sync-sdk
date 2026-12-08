import asyncio

from sync_sdk import RecoveryRequired
from sync_sdk.events import RelayReport, RelaySupervisor


class Relay:
    active = 0
    maximum_active = 0

    def __init__(self, partition_id: str, closed: list[str]):
        self.partition_id = partition_id
        self.closed = closed

    async def relay_once(self) -> RelayReport:
        type(self).active += 1
        type(self).maximum_active = max(type(self).maximum_active, type(self).active)
        try:
            await asyncio.sleep(0)
            if self.partition_id == "p2":
                raise ConnectionError("partition unavailable")
            return RelayReport(1, 0, 1, False)
        finally:
            type(self).active -= 1

    async def close(self) -> None:
        self.closed.append(self.partition_id)


async def test_supervisor_bounds_workers_rotates_and_isolates_failures():
    partitions = ("p1", "p2", "p3", "p4")
    discovery_calls: list[tuple[int, str | None]] = []
    closed: list[str] = []

    async def discover(limit: int, after: str | None):
        discovery_calls.append((limit, after))
        eligible = [item for item in partitions if after is None or item > after]
        return eligible[:limit]

    supervisor = RelaySupervisor(
        discover,
        lambda partition_id: Relay(partition_id, closed),  # type: ignore[arg-type]
        max_active_partitions=2,
    )

    first = await supervisor.run_once()
    second = await supervisor.run_once()
    third = await supervisor.run_once()

    assert first.partitions == ("p1", "p2")
    assert first.published == 1
    assert first.failures == (("p2", "ConnectionError"),)
    assert second.partitions == ("p3", "p4")
    assert second.published == 2
    assert third.partitions == ("p1",)
    assert Relay.maximum_active == 2
    assert closed == ["p1", "p2", "p3", "p4", "p1"]
    assert discovery_calls == [(2, None), (2, "p2"), (2, "p4"), (2, None)]


async def test_supervisor_reports_failures_and_stops_between_rounds():
    from sync_sdk import NoOpTelemetry

    class Counts(NoOpTelemetry):
        def __init__(self):
            self.counts: list[tuple[str, dict]] = []

        def count(self, name, value=1, attributes=None):
            self.counts.append((name, dict(attributes or {})))

    telemetry = Counts()
    rounds = 0

    async def discover(limit: int, after: str | None):
        nonlocal rounds
        rounds += 1
        if rounds == 2:
            supervisor.stop()  # requested while a round is running
        return ["p2"] if after is None else []

    supervisor = RelaySupervisor(
        discover,
        lambda partition_id: Relay(partition_id, []),  # type: ignore[arg-type]
        telemetry=telemetry,
    )
    await asyncio.wait_for(supervisor.run(interval=0.01), 2)

    # The round in progress finished; no round started after stop().
    assert rounds == 3  # round 2 rediscovers from the start (two calls)
    assert telemetry.counts == [
        ("sync.relay.supervisor.failures", {"error.type": "ConnectionError"}),
    ]


async def test_factory_failure_isolated_and_permanent_partition_can_resume():
    closed: list[str] = []

    async def discover(limit: int, after: str | None):
        return ["p1", "p2"]

    def factory(partition_id: str):
        if partition_id == "p2":
            raise ValueError("invalid partition configuration")
        return Relay(partition_id, closed)

    supervisor = RelaySupervisor(discover, factory)  # type: ignore[arg-type]
    first = await supervisor.run_once()
    second = await supervisor.run_once()

    assert first.published == 1
    assert first.failures == (("p2", "ValueError"),)
    assert supervisor.blocked_partitions == {"p2": "ValueError"}
    assert second.partitions == ("p1",)
    supervisor.resume("p2")
    assert supervisor.blocked_partitions == {}


async def test_recovery_required_blocks_only_affected_partition():
    class RecoveringRelay(Relay):
        async def relay_once(self) -> RelayReport:
            if self.partition_id == "p2":
                raise RecoveryRequired("epoch_changed")
            return await super().relay_once()

    async def discover(limit: int, after: str | None):
        return ["p1", "p2"]

    supervisor = RelaySupervisor(
        discover,
        lambda partition_id: RecoveringRelay(partition_id, []),  # type: ignore[arg-type]
    )
    report = await supervisor.run_once()

    assert report.published == 1
    assert report.failures == (("p2", "RecoveryRequired"),)
    assert supervisor.blocked_partitions == {"p2": "RecoveryRequired"}
