# Deployment

[Return to the docs index](README.md#deploy-and-operate) · [Operations](operations.md) · [Security policy](../SECURITY.md)

Sync-SDK is an embeddable library. The host owns authentication, HTTP server,
ports, process signals, secrets, database pools, migration coordination, and
container orchestration. The SDK owns synchronization validation, admission
bounds, metadata compatibility checks, and optional lifecycle/health helpers.

## Reference application

The root `Dockerfile` builds the wheel, installs dependencies from `uv.lock`,
then copies only the installed environment and `app/` into a non-root runtime
image. `compose.yaml` is a development/reference topology, not a production
platform.

Set a URL-safe development password, then start one gateway:

```sh
export SYNC_POSTGRES_PASSWORD='replace-this-development-secret'
docker compose up --build
```

The development gateway ports bind to loopback only. Put authentication and
host-owned TLS in front of the gateway before exposing it beyond the machine.

The `migrate` service initializes host business tables and SDK metadata once
before the gateway starts. Replicas only validate schema.

Use `--profile replicas` to start a second gateway sharing PostgreSQL. Use
`--profile client` to run the one-shot example client. Its entire SQLite
directory is mounted as `client-data`, preserving the database, WAL, shared
memory, and ownership lock across replacement.

Do not store pending mutations on an ephemeral filesystem. Run one SDK
`SQLiteStore` owner per persistent database. Network/shared-WAL filesystems
are unsupported.

## Host integration

The reference FastAPI lifespan starts `SyncRuntime`, mounts
`create_sync_router()` and `create_health_router()`, drains active SDK work,
then disposes the host-owned engine. The SDK does not install signal handlers
or bind ports.

Production partitioned gateways must provide a trusted `SyncContext` resolver:

```python
async def sync_context(user=Depends(require_authenticated_user)):
    return SyncContext(tenant_id=user.tenant_id, client_id=user.device_id)

app.include_router(create_sync_router(get_gateway, get_context=sync_context))
```

Never derive tenant scope from an unverified request field. The bundled
reference app intentionally demonstrates legacy single-partition operation;
its lack of authentication is unsuitable for Internet exposure.

`examples/tenant_gateway.py` shows the partitioned wiring end to end: a
one-shot setup job that provisions tenants, a trusted `SyncContext` resolver,
`SyncRuntime` startup validation and draining, the health router, and clients
bound to their tenant. Its token table is **development authentication only**;
a real host verifies signed tokens and reads the tenant from verified claims.
Run it with `uv run --extra gateway python examples/tenant_gateway.py`.

The Compose topology does not yet include Kafka or a relay supervisor
service: the supervisor serves partitioned databases, and the reference app is
single-partition.

## Secrets and TLS

`compose.yaml` requires `SYNC_POSTGRES_PASSWORD`; no password is stored in the
image. Production deployments should use their secret manager or mounted
secret files, URL-encode database credentials, terminate HTTPS in host-owned
infrastructure, and restrict migration and administrative relay credentials.

## Deployment profiles

- Local/edge client: persistent SQLite directory, one store owner.
- Single gateway: one process and authoritative server database.
- Replicated gateway: several processes sharing the database; process-local
  admission bounds and database transactions coordinate writes.
- Tenant partitions: explicit provisioning, trusted context, tenant-safe
  application schema, and no cross-partition transaction.

SQLite implements partition semantics but not horizontal write concurrency.
Kafka remains optional and at-least-once; ordinary synchronization does not
depend on Kafka or diagnostic model availability.
