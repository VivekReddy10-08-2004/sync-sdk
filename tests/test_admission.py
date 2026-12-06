"""Gateway admission and client retry delays during reconnection storms."""

import asyncio
import random

import pytest

from sync_sdk import SyncClient, SyncGateway
from sync_sdk.client import retry_delay
from sync_sdk.ports import RetryableError


def gateway(**options) -> SyncGateway:
    # Admission runs before the store or entities are touched.
    return SyncGateway(None, None, **options)  # type: ignore[arg-type]


class AdmissionTelemetry:
    def __init__(self):
        self.records = []

    def count(self, *args, **kwargs):
        pass

    def record(self, name, value, attributes=None):
        self.records.append((name, value, attributes))


async def hold(gate: SyncGateway, tenant: str | None, release: asyncio.Event):
    async with gate._admit(tenant):
        await release.wait()


async def test_overload_hints_are_spread_over_the_configured_range():
    rng = iter([0.0, 0.5, 0.999]).__next__
    gate = gateway(max_concurrency=1, admission_timeout=0, rng=rng)
    release = asyncio.Event()
    holder = asyncio.create_task(hold(gate, None, release))
    await asyncio.sleep(0)
    hints = []
    for _ in range(3):
        with pytest.raises(RetryableError) as raised:
            async with gate._admit():
                pass
        assert raised.value.reason == "overloaded"
        hints.append(raised.value.retry_after)
    release.set()
    await holder
    assert hints == pytest.approx([1.0, 2.0, 2.998])
    with pytest.raises(ValueError):
        gateway(overload_retry_after=(3, 1))
    with pytest.raises(ValueError):
        gateway(max_tenant_concurrency=0)


async def test_a_flooding_tenant_cannot_hold_every_global_slot():
    gate = gateway(max_concurrency=2, max_tenant_concurrency=1, admission_timeout=0.05)
    release = asyncio.Event()
    holder = asyncio.create_task(hold(gate, "acme", release))
    await asyncio.sleep(0)
    with pytest.raises(RetryableError) as raised:
        async with gate._admit("acme"):
            pass
    assert raised.value.reason == "tenant_overloaded"
    async with gate._admit("globex"):  # the second global slot is still free
        pass
    release.set()
    await holder
    assert gate._tenant_slots == {}  # idle tenants are not retained


async def test_both_permits_share_one_admission_deadline():
    gate = gateway(max_concurrency=1, max_tenant_concurrency=1, admission_timeout=0.2)
    tenant_release, global_release = asyncio.Event(), asyncio.Event()
    tenant_holder = asyncio.create_task(hold(gate, "acme", tenant_release))
    global_holder = asyncio.create_task(hold(gate, None, global_release))
    await asyncio.sleep(0)
    loop = asyncio.get_running_loop()
    loop.call_later(0.15, tenant_release.set)  # tenant permit after 0.15 s
    started = loop.time()
    with pytest.raises(RetryableError) as raised:
        async with gate._admit("acme"):
            pass
    assert raised.value.reason == "overloaded"
    assert loop.time() - started < 0.3  # not 0.15 + a fresh 0.2
    global_release.set()
    await asyncio.gather(tenant_holder, global_holder)
    assert gate._slots is not None and not gate._slots.locked()
    assert gate._tenant_slots == {}


async def test_cancelled_waiters_leak_no_permits():
    gate = gateway(max_concurrency=1, max_tenant_concurrency=1, admission_timeout=5)
    release = asyncio.Event()
    holder = asyncio.create_task(hold(gate, "acme", release))
    await asyncio.sleep(0)
    waiter = asyncio.create_task(hold(gate, "acme", asyncio.Event()))
    await asyncio.sleep(0.01)
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    release.set()
    await holder
    assert gate._slots is not None and not gate._slots.locked()
    assert gate._tenant_slots == {}


async def test_admission_wait_includes_rejected_requests():
    telemetry = AdmissionTelemetry()
    gate = gateway(max_concurrency=1, admission_timeout=0, telemetry=telemetry)
    release = asyncio.Event()
    holder = asyncio.create_task(hold(gate, None, release))
    await asyncio.sleep(0)
    with pytest.raises(RetryableError):
        async with gate._admit():
            pass
    release.set()
    await holder

    assert [item[2] for item in telemetry.records] == [
        {"sync.admission.outcome": "admitted"},
        {"sync.admission.outcome": "rejected"},
    ]


def delay(attempts, hint, *, jitter=random.random):
    return retry_delay(
        attempts,
        hint,
        backoff_base=1,
        backoff_cap=60,
        max_retry_after=3600,
        jitter=jitter,
    )


def test_retry_delay_never_shortens_the_server_hint():
    for hint in (0.1, 1, 2, 3, 30):
        for seed in range(50):
            rng = random.Random(seed).random
            assert delay(0, hint, jitter=rng)[0] >= hint
    assert delay(0, float("nan"))[1]  # invalid hints are capped
    assert delay(0, 10_000) == (3600, True)


def test_clients_rejected_together_do_not_return_together():
    # 100 clients, all told "Retry-After: 1" at the same moment.
    deadlines = {
        round(delay(0, 1, jitter=random.Random(seed).random)[0], 2)
        for seed in range(100)
    }
    assert min(deadlines) >= 1 and max(deadlines) <= 1.5
    assert len(deadlines) > 30  # spread, not one instant


def test_without_a_hint_the_backoff_is_unchanged():
    assert delay(3, 0, jitter=lambda: 1) == (8, False)
    assert delay(3, 0, jitter=lambda: 0) == (4, False)


@pytest.mark.parametrize(
    ("base", "cap"),
    [(float("nan"), 60), (1, float("nan")), (float("inf"), float("inf"))],
)
def test_client_rejects_non_finite_backoff_limits(base, cap):
    with pytest.raises(ValueError, match="backoff"):
        SyncClient(  # type: ignore[arg-type]
            None,
            transport=object(),
            backoff_base=base,
            backoff_cap=cap,
        )
