"""HTTP transport; HTTP-specific failures stay outside the sync engine."""

import math
import time
from collections.abc import Callable
from email.utils import parsedate_to_datetime

import httpx
from pydantic import TypeAdapter

from ..models import ChangeBatch, Mutation, MutationResult
from ..ports import (
    MutationIdentityConflict,
    ProtocolError,
    RecoveryRequired,
    RetryableError,
)


class HTTPTransport:
    """Talk to ``create_sync_router`` over HTTP.

    Sends the client's ``epoch`` and ``cursor`` as query parameters, which
    servers without epoch support ignore, and turns a ``409`` with a
    ``sync.recovery_required`` detail into ``RecoveryRequired``.
    """

    supports_epochs = True

    def __init__(
        self,
        client: httpx.AsyncClient,
        *,
        prefix: str = "/v1/sync",
        clock: Callable[[], float] = time.time,
    ):
        self.client, self.prefix, self.clock = client, prefix.rstrip("/"), clock

    def _retry_after(self, response: httpx.Response) -> float:
        value = response.headers.get("Retry-After", "")
        try:
            delay = float(value)
        except ValueError:
            try:
                delay = parsedate_to_datetime(value).timestamp() - self.clock()
            except (ValueError, TypeError, OverflowError):
                return 0
        return max(0, delay) if math.isfinite(delay) else 0

    @staticmethod
    def _recovery(response: httpx.Response) -> RecoveryRequired | None:
        try:
            body = response.json()
        except ValueError:
            return None
        detail = body.get("detail") if isinstance(body, dict) else None
        return RecoveryRequired.from_wire(detail)

    @staticmethod
    def _identity_conflict(
        response: httpx.Response,
    ) -> MutationIdentityConflict | None:
        try:
            body = response.json()
        except ValueError:
            return None
        detail = body.get("detail") if isinstance(body, dict) else None
        return MutationIdentityConflict.from_wire(detail)

    async def _request(self, method: str, path: str, **kwargs) -> httpx.Response:
        try:
            response = await self.client.request(method, self.prefix + path, **kwargs)
            response.raise_for_status()
            return response
        except httpx.TransportError as exc:
            reason = "timeout" if isinstance(exc, httpx.TimeoutException) else "connection"
            raise RetryableError(str(exc), reason=reason) from exc
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 409:
                recovery = self._recovery(exc.response)
                if recovery is not None:
                    raise recovery from exc
                identity_conflict = self._identity_conflict(exc.response)
                if identity_conflict is not None:
                    raise identity_conflict from exc
            if (
                exc.response.status_code in (408, 429)
                or exc.response.status_code >= 500
            ):
                if exc.response.status_code == 408:
                    reason = "timeout"
                elif exc.response.status_code == 429:
                    reason = "rate_limit"
                else:
                    reason = "server"
                raise RetryableError(
                    str(exc),
                    retry_after=self._retry_after(exc.response),
                    reason=reason,
                ) from exc
            raise

    async def push(
        self,
        mutations: list[Mutation],
        *,
        epoch: str | None = None,
        cursor: int | None = None,
    ) -> list[MutationResult]:
        params: dict[str, str | int] = {}
        if epoch is not None:
            params["epoch"] = epoch
        if cursor is not None:
            params["cursor"] = cursor
        response = await self._request(
            "POST",
            "/mutations",
            json=[m.model_dump(mode="json") for m in mutations],
            params=params,
        )
        try:
            return TypeAdapter(list[MutationResult]).validate_python(response.json())
        except (ValueError, UnicodeError) as error:
            raise ProtocolError("Invalid mutation response from sync gateway") from error

    async def pull(
        self, cursor: int, limit: int, *, epoch: str | None = None
    ) -> ChangeBatch:
        params: dict[str, str | int] = {"cursor": cursor, "limit": limit}
        if epoch is not None:
            params["epoch"] = epoch
        response = await self._request("GET", "/changes", params=params)
        try:
            return ChangeBatch.model_validate(response.json())
        except (ValueError, UnicodeError) as error:
            raise ProtocolError("Invalid change response from sync gateway") from error
