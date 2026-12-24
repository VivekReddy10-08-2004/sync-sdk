# Declarative configuration

[Return to the docs index](README.md#integrate-a-client-and-gateway) · [Example YAML](../examples/configuration/client.yaml)

Install `offline-sync-sdk[config]` for YAML support. A configured gateway
also needs its normal adapter extra, such as `postgres`, `mysql`, `sqlite`,
or `mongodb`. The YAML adapter name is `sqlalchemy` for all three SQL
dialects. The supplied session factory determines the actual dialect.

Use [client.yaml](../examples/configuration/client.yaml) or
[gateway.yaml](../examples/configuration/gateway.yaml) as a starting point.
Editors can use the [v1 JSON Schema](sync-config-v1.schema.json). The version
describes the YAML format independently of the server database and wire
protocol.

## Client

```python
from sync_sdk.configuration import build_client, load_config

config = load_config("examples/configuration/client.yaml")
client = build_client(config, client_id=trusted_client_id, transport=transport)
# Run client.sync_once() or client.run() as part of the host lifecycle.
# Stop the worker before calling client.store.close().
```

The host supplies a transport and decides how to authenticate. Use one
persistent SQLite file per client and remote dataset. Relative paths start
at the YAML file's directory. Quote `":memory:"` for an ephemeral replica.
The builder owns the SQLite connection until it returns. The caller then
owns it and closes it with `client.store.close()`. The host retains ownership
of its transport and any HTTP client.

The example is equivalent to constructing
`SQLiteStore(path, client_id=trusted_client_id, max_pending=1000)` and
`SyncClient(store, transport=transport, batch_size=50)`, then registering
`customer` with no foreign keys and `order` with
`ForeignKey(("customer_id",), "customer")`. Local relationships infer
outbox order. For a composite reference, list the source payload fields and
the target payload fields in matching order. A single target of `id` or
`entity_id` refers to the encoded wire record ID.

The SDK checks persisted versions before committing the whole registration
batch. Bump an entity's `schema_version` when changing its local
relationships. Entities omitted from the new file keep their persisted
registrations. Opening a SQLite store can create or upgrade its SDK metadata
even if registration subsequently fails. Stop the old client before
reconfiguring its file. SQLite outbox schema 5 prevents older SDK builds from
opening stores with durable recovery holds.

## Gateway

```python
from sync_sdk.configuration import SQLBinding, build_gateway, load_config
from sync_sdk.configuration import validate_config

config = load_config("examples/configuration/gateway.yaml")
bindings = {
    "customers": SQLBinding(customers, {"name": "name"}),
    "orders": SQLBinding(orders, {"customer_id": "customer_id", "total": "total"}),
}
validate_config(config, role="gateway", bindings=bindings)
gateway = build_gateway(config, session_factory=sessions, bindings=bindings)
```

Here `customers` and `orders` are host-defined SQLAlchemy tables and
`sessions` is the host's async session factory. The equivalent Python uses
`SQLAlchemyConfig.register_table()` for both entities with the same field
mappings, then calls
`SQLAlchemyConfig.build(sessions, max_concurrency=16, admission_timeout=1)`.
Use `MongoBinding`, `adapter: mongodb`, and the host's `database` object for
MongoDB. Construction uses existing adapter registration and performs no
schema discovery or database initialization. Provision storage separately.

YAML chooses symbolic bindings and selects fields already in each host
allowlist. The host still owns physical names, decoders, key parsers,
validation, conflict policies, and the selected columns' insert defaults and
constraints. If a binding has a custom Pydantic schema, the selection must
match its fields. Supply a dedicated host binding with the intended schema
when narrowing such a projection.

A committed feed contains payloads from the projection that produced it.
Use the same entity names and field mappings across every writer, reader,
and gateway sharing that history. Plan an explicit dataset migration before
changing that projection on an existing feed.

For an existing partitioned deployment, pass `partitioned=True` to both
gateway validation and construction and include a tenant column or field
on the host binding. Requests still need the same trusted `SyncContext` as
the Python setup. The host owns sessions, migrations, tenant provision and
authorization. Recovery opt-in and retention policy stay in host code.

## Parsing and diagnostics

`load_config()` reads at most 1 MiB and validates one document. The loader
counts mapping keys, values and collections toward a 10,000-node limit and
limits nesting to 32 levels. Use lowercase `true`, `false`, and `null`
for typed scalar values. Plain `yes`, `on`, and `01` are strings. Quote
numeric-looking strings such as a binding name of `"123"`. Anchors,
aliases, merge keys, explicit tags, duplicate keys, and unknown settings
raise `ConfigurationError`, whose `code` and `path` are suitable for logs.
The parser performs no network I/O, SQLite access, or environment lookup.

Pass the loaded config to `build_investigator(config)` only when the host
wants advisory diagnostics. A disabled section returns `None`. A model
configuration requires the `http` extra, an eligible HTTPS or explicitly
allowed loopback URL, and any referenced `api_key_env` to be set.
The existing provider reads the credential when it makes a request. The host
attaches the investigator to its own dispatcher and decides whether sanitized
incidents may be sent to the selected endpoint. See [diagnostics](diagnostics.md).
