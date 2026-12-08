import asyncio

import pytest

from sync_sdk import (
    DrainTimeoutError,
    RuntimeUnavailableError,
    SyncRuntime,
    check_liveness,
    check_readiness,
    check_startup,
)


class Store:
    def __init__(self):
        self.available = True

    async def health_check(self):
        return self.available


class Gateway:
    def __init__(self):
        self.store = Store()
        self._operation_gate = None
        self.compatible = True

    async def _validate_store(self):
        if not self.compatible:
            raise RuntimeError("incompatible")

    async def health_check(self):
        return self.store.available


class Resource:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


class FailingResource(Resource):
    def close(self):
        self.closed = True
        raise RuntimeError("close failed")


async def test_runtime_drains_active_work_and_refuses_new_work():
    gateway = Gateway()
    runtime = SyncRuntime(gateway)
    await runtime.start()
    entered = asyncio.Event()
    release = asyncio.Event()

    async def active():
        async with runtime.operation():
            entered.set()
            await release.wait()

    task = asyncio.create_task(active())
    await entered.wait()
    draining = asyncio.create_task(runtime.drain(1))
    await asyncio.sleep(0)
    with pytest.raises(RuntimeUnavailableError, match="draining"):
        async with runtime.operation():
            pass
    release.set()
    await asyncio.gather(task, draining)
    assert runtime.state == "draining"


async def test_runtime_health_and_owned_resource_lifecycle():
    gateway = Gateway()
    resource = Resource()
    runtime = SyncRuntime(gateway, owned_resources=[resource])
    assert (await check_readiness(runtime)).status == "unhealthy"
    assert (await check_startup(runtime)).healthy
    assert check_liveness(runtime).healthy
    await runtime.start()
    assert (await check_readiness(runtime)).healthy
    gateway.store.available = False
    assert (await check_readiness(runtime)).status == "unhealthy"
    await runtime.close()
    assert resource.closed
    assert runtime.state == "closed"


async def test_drain_timeout_is_explicit():
    runtime = SyncRuntime(Gateway())
    await runtime.start()
    async with runtime.operation():
        with pytest.raises(DrainTimeoutError, match="still active"):
            await runtime.drain(0)


async def test_optional_dependency_outage_degrades_without_unreadiness():
    async def kafka() -> bool:
        return False

    async def model() -> bool:
        raise ConnectionError("model endpoint down")

    runtime = SyncRuntime(Gateway(), optional_checks={"kafka": kafka, "model": model})
    await runtime.start()
    result = await check_readiness(runtime)
    assert result.status == "degraded" and result.serving and not result.healthy
    assert result.checks["kafka"] == result.checks["model"] == "unavailable"
    assert result.checks["database"] == "available"


async def test_start_cannot_restore_readiness_after_drain():
    gateway = Gateway()
    validation_started = asyncio.Event()
    release_validation = asyncio.Event()

    async def validate():
        validation_started.set()
        await release_validation.wait()

    gateway._validate_store = validate
    runtime = SyncRuntime(gateway)
    starting = asyncio.create_task(runtime.start())
    await validation_started.wait()
    await runtime.drain()
    release_validation.set()

    with pytest.raises(RuntimeUnavailableError, match="draining"):
        await starting
    assert runtime.state == "draining"


async def test_close_attempts_every_owned_resource_before_reporting_failure():
    first = Resource()
    failing = FailingResource()
    runtime = SyncRuntime(Gateway(), owned_resources=[first, failing])
    await runtime.start()

    with pytest.raises(ExceptionGroup, match="close SDK-owned"):
        await runtime.close()
    assert first.closed and failing.closed
    assert runtime.state == "closed"


async def test_optional_health_checks_run_concurrently():
    both_started = asyncio.Event()
    started = 0

    async def probe() -> bool:
        nonlocal started
        started += 1
        if started == 2:
            both_started.set()
        await both_started.wait()
        return True

    runtime = SyncRuntime(Gateway(), optional_checks={"kafka": probe, "model": probe})
    await runtime.start()

    result = await check_readiness(runtime)
    assert result.healthy
    assert result.checks["kafka"] == result.checks["model"] == "available"
