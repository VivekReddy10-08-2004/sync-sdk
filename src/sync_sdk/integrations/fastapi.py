"""Mount sync routes in a developer's existing FastAPI application."""

from collections.abc import Callable
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query

from ..models import ChangeBatch, Mutation, MutationResult
from ..ports import RecoveryRequired, RemoteStore, supports_epochs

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


def create_sync_router(
    get_gateway: Callable[..., RemoteStore], *, prefix: str = "/v1/sync"
) -> APIRouter:
    """Dependency providers may apply application authentication/tenant scoping.

    Both routes accept an optional ``epoch`` query parameter, and pushes an
    optional ``cursor``. Requests without them behave exactly as before. A
    divergence is answered with HTTP 409 and a ``sync.recovery_required``
    detail.
    """
    router = APIRouter(prefix=prefix, tags=["sync"])

    @router.post("/mutations", response_model=list[MutationResult])
    async def push(
        mutations: list[Mutation],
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

    return router
