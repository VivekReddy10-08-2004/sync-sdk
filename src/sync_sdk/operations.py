"""Composable lifecycle and health helpers for host applications."""

import asyncio
import inspect
from collections.abc import Awaitable, Callable, Iterable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, Literal


class RuntimeUnavailableError(RuntimeError):
    """The SDK runtime is not accepting new operations."""


class DrainTimeoutError(TimeoutError):
    """Active SDK operations did not finish before the drain deadline."""


@dataclass(frozen=True)
class HealthResult:
    status: Literal["healthy", "degraded", "unhealthy"]
    checks: dict[str, str] = field(default_factory=dict)

    @property
    def healthy(self) -> bool:
        return self.status == "healthy"

    @property
    def serving(self) -> bool:
        """Degraded optional features still serve ordinary synchronization."""
        return self.status != "unhealthy"


class SyncRuntime:
    """Optional lifecycle gate; the host still owns process and server lifespan."""

    def __init__(
        self,
        gateway: Any,
        *,
        owned_resources: Iterable[Any] = (),
        optional_checks: Mapping[str, Callable[[], Awaitable[bool]]] | None = None,
    ) -> None:
        self.gateway = gateway
        self.owned_resources = tuple(owned_resources)
        self.optional_checks = dict(optional_checks or {})
        """Host-supplied probes for optional services such as Kafka; failure degrades."""
        self.state: Literal["new", "ready", "draining", "closed"] = "new"
        self._active = 0
        self._condition = asyncio.Condition()
        gateway._operation_gate = self

    @property
    def ready(self) -> bool:
        return self.state == "ready"

    async def start(self) -> None:
        async with self._condition:
            if self.state == "ready":
                return
            if self.state != "new":
                raise RuntimeUnavailableError(
                    f"The SDK runtime cannot start while {self.state}"
                )
        validator = getattr(self.gateway, "_validate_store", None)
        if validator is not None:
            await validator()
        if not await self.gateway.store.health_check():
            raise RuntimeUnavailableError("The synchronization database is unavailable")
        async with self._condition:
            if self.state == "ready":
                return
            if self.state != "new":
                raise RuntimeUnavailableError(
                    f"The SDK runtime cannot finish starting while {self.state}"
                )
            self.state = "ready"

    @asynccontextmanager
    async def operation(self):
        async with self._condition:
            if self.state != "ready":
                raise RuntimeUnavailableError(
                    f"The SDK runtime is {self.state} and is not accepting operations"
                )
            self._active += 1
        try:
            yield
        finally:
            async with self._condition:
                self._active -= 1
                self._condition.notify_all()

    async def drain(self, timeout: float = 30) -> None:
        if timeout < 0:
            raise ValueError("timeout must be non-negative")
        async with self._condition:
            if self.state == "closed":
                return
            self.state = "draining"
            try:
                async with asyncio.timeout(timeout):
                    await self._condition.wait_for(lambda: self._active == 0)
            except TimeoutError as error:
                raise DrainTimeoutError(
                    f"{self._active} SDK operation(s) still active"
                ) from error

    async def close(self, timeout: float = 30) -> None:
        if self.state == "closed":
            return
        if self.state in {"ready", "draining"}:
            await self.drain(timeout)
        failures: list[Exception] = []
        for resource in reversed(self.owned_resources):
            try:
                close: Callable[[], Any] | None = getattr(resource, "close", None)
                if close is None:
                    continue
                result = close()
                if inspect.isawaitable(result):
                    await result
            except Exception as error:  # noqa: BLE001 - close every owned resource
                failures.append(error)
        async with self._condition:
            self.state = "closed"
        if failures:
            raise ExceptionGroup("Failed to close SDK-owned resources", failures)


async def check_startup(runtime: SyncRuntime) -> HealthResult:
    try:
        validator = getattr(runtime.gateway, "_validate_store", None)
        if validator is not None:
            await validator()
        return HealthResult("healthy", {"schema": "compatible"})
    except Exception as error:  # noqa: BLE001 - health must report, not propagate
        return HealthResult("unhealthy", {"startup": type(error).__name__})


async def check_readiness(runtime: SyncRuntime) -> HealthResult:
    if not runtime.ready:
        return HealthResult("unhealthy", {"runtime": runtime.state})
    if not await runtime.gateway.health_check():
        return HealthResult("unhealthy", {"database": "unavailable"})
    checks = {"runtime": "ready", "database": "available"}

    async def optional_status(
        name: str, probe: Callable[[], Awaitable[bool]]
    ) -> tuple[str, str]:
        try:
            async with asyncio.timeout(1):
                available = await probe()
        except Exception:  # noqa: BLE001 - an optional outage only degrades
            available = False
        return name, "available" if available else "unavailable"

    statuses = await asyncio.gather(
        *(
            optional_status(name, probe)
            for name, probe in runtime.optional_checks.items()
        )
    )
    checks.update(statuses)
    degraded = "unavailable" in checks.values()
    return HealthResult("degraded" if degraded else "healthy", checks)


def check_liveness(runtime: SyncRuntime) -> HealthResult:
    return HealthResult("healthy", {"runtime": runtime.state})
