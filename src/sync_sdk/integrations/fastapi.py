"""Mount sync routes in a developer's existing FastAPI application."""

import math
from collections.abc import Callable
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.routing import APIRoute
from pydantic import Field

from ..gateway import MAX_MUTATIONS_PER_BATCH
from ..models import ChangeBatch, Mutation, MutationResult
from ..ports import (
    MutationIdentityConflict,
    RecoveryRequired,
    RemoteStore,
    RetryableError,
    supports_epochs,
)

_EPOCH_QUERY = Query(
    min_length=1,
    max_length=64,
    pattern=r"^[A-Za-z0-9._:-]+$",
    description="Database epoch the client last synced with.",
)


def _recovery_response(error: RecoveryRequired) -> HTTPException:
    # 409: the request conflicts with the database's current history. Clients
    # recognize the body by detail.code; older clients stop on any 409.
    return HTTPException(status_code=409, detail=error.to_wire())


def _retryable_response(error: RetryableError) -> HTTPException:
    headers = None
    hint = error.retry_after
    if (
        not isinstance(hint, bool)
        and isinstance(hint, (int, float))
        and math.isfinite(hint)
        and hint >= 0
    ):
        headers = {"Retry-After": str(math.ceil(hint))}
    return HTTPException(
        status_code=503,
        detail={"code": "retryable_error"},
        headers=headers,
    )


def _limited_route(max_request_bytes: int) -> type[APIRoute]:
    class LimitedBodyRoute(APIRoute):
        def get_route_handler(self):
            handler = super().get_route_handler()

            async def limited(request: Request):
                length = request.headers.get("content-length")
                if length is not None:
                    try:
                        if int(length) > max_request_bytes:
                            raise HTTPException(413, "Sync request body is too large")
                    except ValueError as error:
                        raise HTTPException(400, "Invalid Content-Length") from error

                receive = request.receive
                received = 0

                async def limited_receive():
                    nonlocal received
                    message = await receive()
                    if message["type"] == "http.request":
                        received += len(message.get("body", b""))
                        if received > max_request_bytes:
                            raise HTTPException(413, "Sync request body is too large")
                    return message

                return await handler(Request(request.scope, limited_receive))

            return limited

    return LimitedBodyRoute


def create_sync_router(
    get_gateway: Callable[..., RemoteStore],
    *,
    prefix: str = "/v1/sync",
    max_request_bytes: int = 8 * 1024 * 1024,
) -> APIRouter:
    """Dependency providers may apply application authentication/tenant scoping.

    Both routes accept an optional ``epoch`` query parameter, and pushes an
    optional ``cursor``. Requests without them behave exactly as before. A
    divergence is answered with HTTP 409 and a ``sync.recovery_required``
    detail.
    """
    if (
        isinstance(max_request_bytes, bool)
        or not isinstance(max_request_bytes, int)
        or max_request_bytes < 1
    ):
        raise ValueError("max_request_bytes must be a positive integer")
    router = APIRouter(
        prefix=prefix,
        tags=["sync"],
        route_class=_limited_route(max_request_bytes),
    )

    @router.post("/mutations", response_model=list[MutationResult])
    async def push(
        mutations: Annotated[list[Mutation], Field(max_length=MAX_MUTATIONS_PER_BATCH)],
        gateway: Annotated[RemoteStore, Depends(get_gateway)],
        epoch: Annotated[str | None, _EPOCH_QUERY] = None,
        cursor: Annotated[
            int | None,
            Query(ge=0, description="Cursor the client last synced to."),
        ] = None,
    ):
        try:
            if supports_epochs(gateway):
                aware: Any = gateway
                return await aware.apply_mutations(
                    mutations, epoch=epoch, cursor=cursor
                )
            return await gateway.apply_mutations(mutations)
        except RecoveryRequired as error:
            raise _recovery_response(error) from error
        except MutationIdentityConflict as error:
            raise HTTPException(status_code=409, detail=error.to_wire()) from error
        except RetryableError as error:
            raise _retryable_response(error) from error

    @router.get("/changes", response_model=ChangeBatch)
    async def pull(
        gateway: Annotated[RemoteStore, Depends(get_gateway)],
        cursor: int = Query(0, ge=0),
        limit: int = Query(100, ge=1, le=1000),
        epoch: Annotated[str | None, _EPOCH_QUERY] = None,
    ):
        try:
            if supports_epochs(gateway):
                aware: Any = gateway
                return await aware.get_changes(cursor, limit, epoch=epoch)
            return await gateway.get_changes(cursor, limit)
        except RecoveryRequired as error:
            raise _recovery_response(error) from error
        except RetryableError as error:
            raise _retryable_response(error) from error

    return router
