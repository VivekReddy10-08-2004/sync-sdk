"""HTTP transport; HTTP-specific failures stay outside the sync engine."""

import json
import math
import time
from collections.abc import Callable
from email.utils import parsedate_to_datetime
from uuid import UUID

import httpx
from pydantic import TypeAdapter

from ..compatibility import SchemaCompatibilityError
from ..models import (
    ChangeBatch,
    Mutation,
    MutationHistory,
    MutationResult,
    SnapshotDescriptor,
    SnapshotPage,
)
from ..ports import (
    DEFAULT_MAX_REQUEST_BYTES,
    MutationIdentityConflict,
    ProtocolError,
    PushTooLarge,
    RecoveryRequired,
    RetryableError,
    SnapshotUnsupported,
)


class HTTPTransport:
    supports_mutation_history = True
    supports_snapshots = True
    """Talk to ``create_sync_router`` over HTTP.

    Sends the client's ``epoch``, ``cursor``, ``partition``, and ``layout`` as
    query parameters, which older servers ignore, and turns a ``409`` with a
    ``sync.recovery_required`` detail into ``RecoveryRequired``. The tenant is
    never sent: the server derives it from the request's authentication.
    """

    supports_epochs = True
    supports_partitions = True

    def __init__(
        self,
        client: httpx.AsyncClient,
        *,
        prefix: str = "/v1/sync",
        clock: Callable[[], float] = time.time,
        max_request_bytes: int = DEFAULT_MAX_REQUEST_BYTES,
    ):
        if type(max_request_bytes) is not int or max_request_bytes < 1:
            raise ValueError("max_request_bytes must be a positive integer")
        self.client, self.prefix, self.clock = client, prefix.rstrip("/"), clock
        self.max_request_bytes = max_request_bytes

    @staticmethod
    def _encode_mutation(mutation: Mutation) -> bytes:
        return json.dumps(
            mutation.model_dump(mode="json"),
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")

    def fitting_prefix(self, mutations: list[Mutation]) -> int:
        """Count a prefix that fits in one serialized HTTP request body."""
        size = 2  # JSON array brackets
        for index, mutation in enumerate(mutations):
            size += len(self._encode_mutation(mutation)) + bool(index)
            if size > self.max_request_bytes:
                return index
        return len(mutations)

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

    @staticmethod
    def _snapshot_unsupported(
        response: httpx.Response,
    ) -> SnapshotUnsupported | None:
        try:
            body = response.json()
        except ValueError:
            return None
        detail = body.get("detail") if isinstance(body, dict) else None
        return SnapshotUnsupported.from_wire(detail)

    @staticmethod
    def _error_code(response: httpx.Response) -> str | None:
        try:
            body = response.json()
        except ValueError:
            return None
        detail = body.get("detail") if isinstance(body, dict) else None
        return detail.get("code") if isinstance(detail, dict) else None

    @staticmethod
    def _scope(**values: str | int | None) -> dict[str, str | int]:
        return {name: value for name, value in values.items() if value is not None}

    async def _request(self, method: str, path: str, **kwargs) -> httpx.Response:
        try:
            response = await self.client.request(
                method, self.prefix + path, follow_redirects=False, **kwargs
            )
            response.raise_for_status()
            return response
        except httpx.TransportError as exc:
            reason = (
                "timeout" if isinstance(exc, httpx.TimeoutException) else "connection"
            )
            raise RetryableError(
                "Sync gateway transport failed", reason=reason
            ) from None
        except httpx.HTTPStatusError as exc:
            status = exc.response.status_code
            message = f"Sync gateway returned HTTP {status}"
            if self._error_code(exc.response) == "schema_incompatible":
                raise SchemaCompatibilityError(
                    "The gateway metadata schema is incompatible with this client"
                ) from None
            unsupported = self._snapshot_unsupported(exc.response)
            if unsupported is not None:
                raise unsupported from None
            if status == 409:
                recovery = self._recovery(exc.response)
                if recovery is not None:
                    raise recovery from None
                identity_conflict = self._identity_conflict(exc.response)
                if identity_conflict is not None:
                    raise identity_conflict from None
            if status in (408, 429) or status >= 500:
                if status == 408:
                    reason = "timeout"
                elif status == 429:
                    reason = "rate_limit"
                else:
                    reason = "server"
                raise RetryableError(
                    message,
                    retry_after=self._retry_after(exc.response),
                    reason=reason,
                ) from None
            raise httpx.HTTPStatusError(
                message, request=exc.request, response=exc.response
            ) from None

    async def push(
        self,
        mutations: list[Mutation],
        *,
        epoch: str | None = None,
        cursor: int | None = None,
        partition: str | None = None,
        layout: int | None = None,
    ) -> list[MutationResult]:
        params = self._scope(epoch=epoch, partition=partition, layout=layout)
        if cursor is not None:
            params["cursor"] = cursor
        body = b"[" + b",".join(map(self._encode_mutation, mutations)) + b"]"
        if len(body) > self.max_request_bytes:
            raise PushTooLarge(
                "Mutation request exceeds the configured HTTP byte limit"
            )
        try:
            response = await self._request(
                "POST",
                "/mutations",
                content=body,
                headers={"Content-Type": "application/json"},
                params=params,
            )
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 413:
                raise PushTooLarge(
                    "Gateway rejected mutation request with HTTP 413"
                ) from None
            raise
        try:
            return TypeAdapter(list[MutationResult]).validate_python(response.json())
        except (ValueError, UnicodeError) as error:
            raise ProtocolError(
                "Invalid mutation response from sync gateway"
            ) from error

    async def pull(
        self,
        cursor: int,
        limit: int,
        *,
        epoch: str | None = None,
        partition: str | None = None,
        layout: int | None = None,
    ) -> ChangeBatch:
        params = self._scope(epoch=epoch, partition=partition, layout=layout)
        params.update(cursor=cursor, limit=limit)
        response = await self._request("GET", "/changes", params=params)
        try:
            return ChangeBatch.model_validate(response.json())
        except (ValueError, UnicodeError) as error:
            raise ProtocolError("Invalid change response from sync gateway") from error

    async def mutation_history(
        self,
        mutation_id: UUID,
        *,
        client_id: str,
        fingerprint_version: int,
        fingerprint: str,
        partition: str | None = None,
        layout: int | None = None,
    ) -> MutationHistory:
        response = await self._request(
            "POST",
            "/mutation-history",
            json={
                "mutation_id": str(mutation_id),
                "client_id": client_id,
                "fingerprint_version": fingerprint_version,
                "fingerprint": fingerprint,
            },
            params=self._scope(partition=partition, layout=layout),
        )
        try:
            return MutationHistory.model_validate(response.json())
        except (ValueError, UnicodeError) as error:
            raise ProtocolError("Invalid mutation history response") from error

    async def create_snapshot(
        self,
        projection: str,
        *,
        partition: str | None = None,
        layout: int | None = None,
    ) -> SnapshotDescriptor:
        response = await self._request(
            "POST",
            "/snapshots",
            json={"projection": projection},
            params=self._scope(partition=partition, layout=layout),
        )
        try:
            return SnapshotDescriptor.model_validate(response.json())
        except (ValueError, UnicodeError) as error:
            raise ProtocolError("Invalid snapshot descriptor") from error

    async def read_snapshot(
        self,
        snapshot_id: str,
        page_token: str | None,
        limit: int,
        *,
        partition: str | None = None,
        layout: int | None = None,
    ) -> SnapshotPage:
        params = self._scope(token=page_token, partition=partition, layout=layout)
        params["limit"] = limit
        response = await self._request(
            "GET", f"/snapshots/{snapshot_id}", params=params
        )
        try:
            return SnapshotPage.model_validate(response.json())
        except (ValueError, UnicodeError) as error:
            raise ProtocolError("Invalid snapshot page") from error

    async def close_snapshot(
        self,
        snapshot_id: str,
        *,
        partition: str | None = None,
        layout: int | None = None,
    ) -> None:
        await self._request(
            "DELETE",
            f"/snapshots/{snapshot_id}",
            params=self._scope(partition=partition, layout=layout),
        )
