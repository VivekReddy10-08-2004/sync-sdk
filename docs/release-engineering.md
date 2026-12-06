# Release engineering

Sync-SDK package, protocol, server metadata, client storage, partition layout,
and database epoch versions are independent. The first marker-aware package is
`0.3.0a1`; server metadata schema version `1` supports protocol version `1`.

## Compatibility marker

`sync_schema_compatibility` (SQL) and `sync_schema_compatibility` metadata
(MongoDB) store the schema version, minimum gateway version, migration state,
and deployment mode. Gateways validate the marker on every authoritative push
and pull. Change capture and fenced relay checkpoints validate it at their
storage boundary. Comparisons use PEP 440 versions, not strings.

A missing marker is not treated as compatible. `initialize_sync_metadata()`
recognizes complete legacy SDK metadata, preserves epochs and history, and
creates the marker. Incomplete or unknown legacy shapes are rejected. Routine
initialization never overwrites an existing marker.

## Applying migrations

- SQL uses Alembic. Revision `a72d904be183` adds the compatibility marker after
  `5e9c3b7a1d24`. Run migrations once as an authorized administrative action.
- MongoDB initialization is the version-1 migration. On a new database it
  writes `migration_state=migrating`, creates and verifies the required unique
  indexes and metadata, then marks the schema ready. Every step is idempotent:
  rerunning it on a ready database leaves the marker ready, so live gateways
  keep serving. An interrupted run stays `migrating` until a rerun completes.
- If a required unique index cannot be created (a conflicting index, or
  duplicate values), initialization raises `SchemaCompatibilityError` and sets
  the marker to `migrating`, so gateways stop instead of running without the
  uniqueness guarantee. Application documents are never deleted to fix it.
- A step-by-step MongoDB migration list (start version, steps, verification,
  result version) is deferred until schema version 2 exists; with one version
  it would contain a single step.
- Business-table migrations remain owned by the host application.
- Gateway replicas validate schema at startup and at operation boundaries; they
  do not migrate automatically.

Initial incompatible transitions require quiesced writers. Future compatible
changes should use expand, migrate/backfill, then contract in a later release.
Marker-unaware binaries must be removed before an incompatible contract step.

## Compatibility matrix

| Gateway | Schema | Result |
| --- | --- | --- |
| Previous supported | Previous | supported |
| Previous supported | additive expanded | supported only when verified |
| New | previous recognized | migrate or explicit migration-required error |
| New | current ready | supported |
| Marker-aware old | contracted incompatible | rejected |
| Marker-unaware old | incompatible | exclude operationally |

Mixed-version verification must include fingerprints, event IDs, cursors,
transaction behavior, and not only table columns.

### Upgrading from 0.2.0

`0.2.0` is the preceding release and is marker-unaware. It also predates
database epochs, mutation fingerprints, and tenant partitions, so it cannot
write the same metadata as `0.3.0a1`. Mixed `0.2.0`/`0.3.0a1` operation is
**not supported**:

1. Stop every `0.2.0` gateway, relay, and capture worker.
2. Run `alembic upgrade head` (or `initialize_sync_metadata()`) once.
3. Start `0.3.0a1` gateways; they refuse to serve until the marker is ready.

Rolling, mixed-version upgrades become possible from `0.3.0a1` onward, between
marker-aware releases, and must be verified per release. No mixed-version test
exists yet because no second marker-aware release exists to test against.

## Release candidate procedure

1. Confirm the release branch and clean commit.
2. Run `uv lock --check`, Ruff, mypy, and the full pytest suite.
3. Run the live PostgreSQL, MySQL, and MongoDB workflows on that same commit.
4. Exercise upgrades from the preceding supported metadata revision.
5. Run `uv build --no-sources` and `twine check`.
6. Install the wheel in a clean environment and run an SQLite synchronization
   smoke test plus optional-dependency import checks.
7. Record commit, workflow links, test counts, benchmark environment, and
   artifact hashes.
8. With maintainer approval, dispatch `.github/workflows/testpypi.yml`.

TestPyPI publication and the final PyPI release are separate builds and
versions. Trusted Publishing is used by both workflows. No agent or gateway
publishes, tags, or migrates production data automatically.

## Rollback

Code rollback is safe only while the stored schema and wire behavior remain
compatible with the older gateway. Contract migrations and partition-layout
changes require a documented recovery/migration plan; do not infer rollback
safety from package version alone.
