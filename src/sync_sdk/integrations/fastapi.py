"""Mount sync routes in a developer's existing FastAPI application."""

import math
from collections.abc import Callable
from dataclasses import asdict
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from pydantic import BaseModel, ConfigDict, Field

from ..compatibility import SchemaCompatibilityError
from ..gateway import MAX_MUTATIONS_PER_BATCH
from ..models import (
    MUTATION_FINGERPRINT_VERSION,
    ChangeBatch,
    Mutation,
    MutationHistory,
    MutationResult,
    SnapshotDescriptor,
    SnapshotPage,
    SyncContext,
)
from ..operations import (
    RuntimeUnavailableError,
    SyncRuntime,
    check_liveness,
    check_readiness,
    check_startup,
)
from ..ports import (
    DEFAULT_MAX_REQUEST_BYTES,
    InvalidSnapshotPageToken,
    MutationIdentityConflict,
    PartitioningRequired,
    RecoveryRequired,
    RemoteStore,
    RetryableError,
    SnapshotUnsupported,
    TenantAuthorizationError,
    supports_epochs,
    supports_partitions,
)

_EPOCH_QUERY = Query(
    min_length=1,
    max_length=64,
    pattern=r"^[A-Za-z0-9._:-]+$",
    description="Database epoch the client last synced with.",
)


_PARTITION_QUERY = Query(
    min_length=1,
    max_length=64,
    pattern=r"^[A-Za-z0-9._:-]+$",
    description="Partition the client's local data belongs to.",
)
_LAYOUT_QUERY = Query(
    ge=0,
    description="Partition layout version the client synced with; 0 before its "
    "first page from a partitioned gateway.",
)


class _MutationHistoryRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mutation_id: UUID
    client_id: str = Field(min_length=1, max_length=191)
    fingerprint_version: int = Field(
        ge=MUTATION_FINGERPRINT_VERSION, le=MUTATION_FINGERPRINT_VERSION
    )
    fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")


class _SnapshotRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    projection: str = Field(min_length=1, max_length=128)


async def _no_context() -> None:
    return None


def _scope_arguments(
    gateway: RemoteStore,
    context: SyncContext | None,
    partition: str | None,
    layout: int | None,
) -> dict[str, Any]:
    if partition is not None and not layout:
        raise HTTPException(422, "partition requires a positive layout")
    if not supports_partitions(gateway):
        if context is not None:
            # Never let a host believe an unscoped gateway enforces its tenant.
            raise HTTPException(500, "The gateway does not support a sync context")
        return {}
    return {"partition": partition, "layout": layout, "context": context}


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
                lengths = request.headers.getlist("content-length")
                if lengths:
                    length = lengths[0]
                    if (
                        len(lengths) != 1
                        or not length.isascii()
                        or not length.isdigit()
                    ):
                        raise HTTPException(400, "Invalid Content-Length")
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

                try:
                    return await handler(Request(request.scope, limited_receive))
                except RequestValidationError:
                    # Framework validation errors can echo credential-bearing input.
                    raise HTTPException(422, "Invalid sync request") from None

            return limited

    return LimitedBodyRoute


def create_sync_router(
    get_gateway: Callable[..., RemoteStore],
    *,
    get_context: Callable[..., SyncContext | None] | None = None,
    prefix: str = "/v1/sync",
    max_request_bytes: int = DEFAULT_MAX_REQUEST_BYTES,
) -> APIRouter:
    """Dependency providers may apply application authentication/tenant scoping.

    Both routes accept an optional ``epoch`` query parameter, and pushes an
    optional ``cursor``. Requests without them behave exactly as before. A
    divergence is answered with HTTP 409 and a ``sync.recovery_required``
    detail.

    ``get_context`` is a FastAPI dependency that authenticates the request and
    returns its trusted ``SyncContext``; a configured provider must return a
    context. Partitioned gateways require a provider. Its
    tenant must come from authenticated state, never from client input. Both
    routes then also accept ``partition`` and ``layout``. A request outside the
    authenticated scope gets HTTP 403, and a client too old to send its
    partition and layout to a partitioned gateway gets HTTP 426.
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

    async def resolve_context(
        context: Annotated[SyncContext | None, Depends(get_context or _no_context)],
    ) -> SyncContext | None:
        if get_context is not None and not isinstance(context, SyncContext):
            raise HTTPException(401, "Authentication required")
        return context

    @router.post("/mutations", response_model=list[MutationResult])
    async def push(
        mutations: Annotated[list[Mutation], Field(max_length=MAX_MUTATIONS_PER_BATCH)],
        gateway: Annotated[RemoteStore, Depends(get_gateway)],
        context: Annotated[SyncContext | None, Depends(resolve_context)],
        epoch: Annotated[str | None, _EPOCH_QUERY] = None,
        cursor: Annotated[
            int | None,
            Query(ge=0, description="Cursor the client last synced to."),
        ] = None,
        partition: Annotated[str | None, _PARTITION_QUERY] = None,
        layout: Annotated[int | None, _LAYOUT_QUERY] = None,
    ):
        scope = _scope_arguments(gateway, context, partition, layout)
        try:
            if supports_epochs(gateway):
                aware: Any = gateway
                return await aware.apply_mutations(
                    mutations, epoch=epoch, cursor=cursor, **scope
                )
            return await gateway.apply_mutations(mutations)
        except RecoveryRequired as error:
            raise _recovery_response(error) from error
        except MutationIdentityConflict as error:
            raise HTTPException(status_code=409, detail=error.to_wire()) from error
        except TenantAuthorizationError as error:
            raise HTTPException(status_code=403, detail=error.to_wire()) from error
        except PartitioningRequired as error:
            raise HTTPException(status_code=426, detail=error.to_wire()) from error
        except RetryableError as error:
            raise _retryable_response(error) from error
        except RuntimeUnavailableError as error:
            raise HTTPException(503, detail={"code": "draining"}) from error
        except SchemaCompatibilityError as error:
            raise HTTPException(503, detail={"code": "schema_incompatible"}) from error

    @router.get("/changes", response_model=ChangeBatch)
    async def pull(
        gateway: Annotated[RemoteStore, Depends(get_gateway)],
        context: Annotated[SyncContext | None, Depends(resolve_context)],
        cursor: int = Query(0, ge=0),
        limit: int = Query(100, ge=1, le=1000),
        epoch: Annotated[str | None, _EPOCH_QUERY] = None,
        partition: Annotated[str | None, _PARTITION_QUERY] = None,
        layout: Annotated[int | None, _LAYOUT_QUERY] = None,
    ):
        scope = _scope_arguments(gateway, context, partition, layout)
        try:
            if supports_epochs(gateway):
                aware: Any = gateway
                return await aware.get_changes(cursor, limit, epoch=epoch, **scope)
            return await gateway.get_changes(cursor, limit)
        except RecoveryRequired as error:
            raise _recovery_response(error) from error
        except TenantAuthorizationError as error:
            raise HTTPException(status_code=403, detail=error.to_wire()) from error
        except PartitioningRequired as error:
            raise HTTPException(status_code=426, detail=error.to_wire()) from error
        except RetryableError as error:
            raise _retryable_response(error) from error
        except RuntimeUnavailableError as error:
            raise HTTPException(503, detail={"code": "draining"}) from error

        except SchemaCompatibilityError as error:
            raise HTTPException(503, detail={"code": "schema_incompatible"}) from error

    @router.post("/mutation-history", response_model=MutationHistory)
    async def mutation_history(
        request: _MutationHistoryRequest,
        gateway: Annotated[RemoteStore, Depends(get_gateway)],
        context: Annotated[SyncContext | None, Depends(resolve_context)],
        partition: Annotated[str | None, _PARTITION_QUERY] = None,
        layout: Annotated[int | None, _LAYOUT_QUERY] = None,
    ):
        scope = _scope_arguments(gateway, context, partition, layout)
        try:
            aware: Any = gateway
            return await aware.mutation_history(
                request.mutation_id,
                client_id=request.client_id,
                fingerprint_version=request.fingerprint_version,
                fingerprint=request.fingerprint,
                **scope,
            )
        except TenantAuthorizationError as error:
            raise HTTPException(403, detail=error.to_wire()) from error
        except PartitioningRequired as error:
            raise HTTPException(426, detail=error.to_wire()) from error
        except RetryableError as error:
            raise _retryable_response(error) from error

    @router.post("/snapshots", response_model=SnapshotDescriptor)
    async def create_snapshot(
        request: _SnapshotRequest,
        gateway: Annotated[RemoteStore, Depends(get_gateway)],
        context: Annotated[SyncContext | None, Depends(resolve_context)],
        partition: Annotated[str | None, _PARTITION_QUERY] = None,
        layout: Annotated[int | None, _LAYOUT_QUERY] = None,
    ):
        scope = _scope_arguments(gateway, context, partition, layout)
        try:
            aware: Any = gateway
            return await aware.create_snapshot(request.projection, **scope)
        except SnapshotUnsupported as error:
            raise HTTPException(501, detail=error.to_wire()) from error
        except TenantAuthorizationError as error:
            raise HTTPException(403, detail=error.to_wire()) from error
        except PartitioningRequired as error:
            raise HTTPException(426, detail=error.to_wire()) from error
        except RetryableError as error:
            raise _retryable_response(error) from error

    @router.get("/snapshots/{snapshot_id}", response_model=SnapshotPage)
    async def read_snapshot(
        gateway: Annotated[RemoteStore, Depends(get_gateway)],
        context: Annotated[SyncContext | None, Depends(resolve_context)],
        snapshot_id: Annotated[
            str, Path(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9._:-]+$")
        ],
        token: str | None = Query(default=None, max_length=512),
        limit: int = Query(default=1000, ge=1, le=1000),
        partition: Annotated[str | None, _PARTITION_QUERY] = None,
        layout: Annotated[int | None, _LAYOUT_QUERY] = None,
    ):
        scope = _scope_arguments(gateway, context, partition, layout)
        try:
            aware: Any = gateway
            return await aware.read_snapshot(snapshot_id, token, limit, **scope)
        except InvalidSnapshotPageToken:
            raise HTTPException(422, "Invalid snapshot page request") from None
        except SnapshotUnsupported as error:
            raise HTTPException(501, detail=error.to_wire()) from error
        except TenantAuthorizationError as error:
            raise HTTPException(403, detail=error.to_wire()) from error
        except PartitioningRequired as error:
            raise HTTPException(426, detail=error.to_wire()) from error
        except RetryableError as error:
            raise _retryable_response(error) from error

    @router.delete("/snapshots/{snapshot_id}", status_code=204)
    async def close_snapshot(
        gateway: Annotated[RemoteStore, Depends(get_gateway)],
        context: Annotated[SyncContext | None, Depends(resolve_context)],
        snapshot_id: Annotated[
            str, Path(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9._:-]+$")
        ],
        partition: Annotated[str | None, _PARTITION_QUERY] = None,
        layout: Annotated[int | None, _LAYOUT_QUERY] = None,
    ) -> None:
        scope = _scope_arguments(gateway, context, partition, layout)
        try:
            aware: Any = gateway
            await aware.close_snapshot(snapshot_id, **scope)
        except SnapshotUnsupported as error:
            raise HTTPException(501, detail=error.to_wire()) from error
        except TenantAuthorizationError as error:
            raise HTTPException(403, detail=error.to_wire()) from error
        except PartitioningRequired as error:
            raise HTTPException(426, detail=error.to_wire()) from error
        except RetryableError as error:
            raise _retryable_response(error) from error

    return router


def create_health_router(runtime: SyncRuntime, *, prefix: str = "/health") -> APIRouter:
    """Optional host-mounted health routes; no process or server ownership."""
    router = APIRouter(prefix=prefix, tags=["health"])

    @router.get("/live")
    async def live():
        return asdict(check_liveness(runtime))

    @router.get("/ready")
    async def ready():
        result = await check_readiness(runtime)
        return JSONResponse(asdict(result), status_code=200 if result.serving else 503)

    @router.get("/startup")
    async def startup():
        result = await check_startup(runtime)
        return JSONResponse(asdict(result), status_code=200 if result.healthy else 503)

    return router
