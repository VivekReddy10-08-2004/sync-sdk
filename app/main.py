from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.dependencies import get_remote_store, runtime
from app.db.session import engine
from sync_sdk.compatibility import GATEWAY_VERSION
from sync_sdk.integrations.fastapi import create_health_router, create_sync_router


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    try:
        await runtime.start()
        yield
    finally:
        try:
            await runtime.close()
        finally:
            await engine.dispose()


app = FastAPI(
    title="Offline Sync Gateway",
    version=GATEWAY_VERSION,
    description="Reference host application for the embeddable Sync-SDK.",
    lifespan=lifespan,
)
app.include_router(create_sync_router(get_remote_store))
app.include_router(create_health_router(runtime))


@app.get("/")
async def root():
    return {
        "service": "offline-sync-gateway",
        "version": GATEWAY_VERSION,
        "status": runtime.state,
    }
