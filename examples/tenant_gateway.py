"""Run: uv run --extra gateway python examples/tenant_gateway.py

A host FastAPI app serving tenant-partitioned sync. It shows the wiring the
host owns: trusted SyncContext resolution, SDK startup validation, the health
router, draining, and engine ownership. The demo uses temporary files.

DEVELOPMENT AUTHENTICATION ONLY: tokens map to fixed identities in memory. A
real host verifies a signed token (signature, issuer, audience, expiry) and
reads the tenant from its verified claims, never from the request body.
"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx
from fastapi import FastAPI, Header, HTTPException
from sqlalchemy import Column, Integer, MetaData, String, Table
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine

from sync_sdk import SQLiteStore, SyncClient, SyncContext, SyncRuntime
from sync_sdk.adapters.sqlalchemy import initialize_sync_metadata, provision_partition
from sync_sdk.adapters.sqlalchemy_config import SQLAlchemyConfig
from sync_sdk.integrations.fastapi import create_health_router, create_sync_router

DEV_TOKENS = {
    "acme-phone-token": SyncContext(tenant_id="acme", client_id="acme-phone"),
    "globex-tablet-token": SyncContext(tenant_id="globex", client_id="globex-tablet"),
}

metadata = MetaData()
tasks = Table(
    "tenant_tasks",
    metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("id", Integer, primary_key=True, autoincrement=False),
    Column("title", String(200), nullable=False),
)
config = SQLAlchemyConfig(partitioned=True)
config.register_table("tasks", tasks, fields={"title": "title"}, tenant_column="tenant_id")


async def setup(engine: AsyncEngine) -> None:
    """One-shot administrative job: schema and tenant provisioning, never per replica."""
    async with engine.begin() as connection:
        await connection.run_sync(metadata.create_all)
    await initialize_sync_metadata(engine, partitioned=True)
    for context in DEV_TOKENS.values():
        await provision_partition(engine, context.tenant_id)


async def sync_context(authorization: str = Header()) -> SyncContext:
    """Development stand-in for verified authentication."""
    context = DEV_TOKENS.get(authorization.removeprefix("Bearer "))
    if context is None:
        raise HTTPException(status_code=401, detail="Unknown credentials")
    return context


def create_app(engine: AsyncEngine) -> FastAPI:
    gateway = config.build(async_sessionmaker(engine, expire_on_commit=False))
    runtime = SyncRuntime(gateway)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        await runtime.start()  # refuses unmigrated or incompatible metadata
        try:
            yield
        finally:
            try:
                await runtime.close()  # drain SDK work first
            finally:
                await engine.dispose()  # host-owned resource, host closes it

    app = FastAPI(lifespan=lifespan)
    app.include_router(create_sync_router(lambda: gateway, get_context=sync_context))
    app.include_router(create_health_router(runtime))
    return app


async def main() -> None:
    with TemporaryDirectory() as directory:
        engine = create_async_engine(f"sqlite+aiosqlite:///{Path(directory) / 'server.db'}")
        await setup(engine)
        app = create_app(engine)
        async with app.router.lifespan_context(app):
            for token, context in DEV_TOKENS.items():
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app),
                    base_url="http://gateway",
                    headers={"Authorization": f"Bearer {token}"},
                ) as http:
                    path = Path(directory) / f"{context.client_id}.db"
                    with SQLiteStore(path, client_id=context.client_id) as store:
                        # The signed-in tenant; the client binds the file to it forever.
                        sdk = SyncClient(store, http, tenant_id=context.tenant_id)
                        sdk.enqueue(
                            entity="tasks",
                            entity_id="1",
                            operation="create",
                            payload={"title": f"{context.tenant_id} task"},
                        )
                        await sdk.sync_once()
                        print(context.tenant_id, store.get_record("tasks", "1"))


if __name__ == "__main__":
    asyncio.run(main())
