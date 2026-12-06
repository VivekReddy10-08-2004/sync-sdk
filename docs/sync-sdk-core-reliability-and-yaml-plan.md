# Sync-SDK — Core reliability and declarative configuration

**Status:** proposed implementation specification, not implemented or benchmarked.  
**Target:** current `cloud-schema-compatibility` release-stack head; verify commit and working tree before implementation.  
**Scope:** SDK core, optional adapters and YAML configuration only. StackTrace.run, Studio, MCP, full CLI, framework expansion and new hosted services are excluded.

## 1. Objective and source of truth

Finish safe synchronization throughout the data lifecycle, then make adoption easier through configuration. The SDK remains a library. The host owns authorization, tenant resolution, database sessions, secrets, migrations, deployment and lifecycle. Existing Python APIs remain first-class; YAML is a thin typed composition layer, not another runtime.

Repository documents reviewed: [hybrid recovery](https://github.com/VivekReddy10-08-2004/sync-sdk/blob/cloud-schema-compatibility/docs/hybrid-recovery.md), [retention](https://github.com/VivekReddy10-08-2004/sync-sdk/blob/cloud-schema-compatibility/docs/retention.md), [diagnostics](https://github.com/VivekReddy10-08-2004/sync-sdk/blob/cloud-schema-compatibility/docs/diagnostics.md). Existing scheduler, epoch detection, partitioning, Kafka relay, jitter and tenant admission are reported implemented; verify source and latest tests before modifying them. The reported 304 passed / 13 skipped is a historical baseline, not verification of this proposal.

## 2. Architecture and delivery order

```mermaid
flowchart TD
  Y[Versioned YAML] --> V[Strict typed validation]
  V --> B[Explicit builders + host-supplied dependencies]
  B --> C[Existing SyncClient and SQLiteStore]
  B --> G[Existing gateway and adapters]
  C --> G
  G --> D[Central DB and ordered feed]
  G --> S[Snapshot and recovery protocol]
  S --> C
  D --> R[Retention coordinator]
  D --> K[Optional Kafka relay]
  K --> R
  C -. metrics .-> O[Host telemetry / optional BYOM diagnostics]
  G -. metrics .-> O
```

| Order | Work | Release gate |
|---|---|---|
| 0 | Audit and freeze existing contracts; rerun live adapter tests | Baseline recorded and skips explained |
| 1 | Consistent snapshot and crash-safe promotion | No mixed snapshots or partial replica installation |
| 2 | Pending and uncertain mutation reconciliation | No unsafe replay or silent loss |
| 3 | Safe retention, replay floors and bounded cleanup | Expired clients recover, old IDs cannot execute twice |
| 4 | Distributed fault, HTTP and real Kafka validation | Reproducible evidence and no invariant violations |
| 5 | Existing-history partition migration | Explicit opt-in, recovery and rollback contract |
| 6 | YAML configuration MVP (may develop alongside 1–4 for already stable APIs) | Programmatic/configured behavior equivalent |
| 7 | Diagnostics evaluation and release closure | Measured results; unsupported claims excluded |

### Decisions required by the current SDK contracts

The following decisions are part of this specification, rather than details to
choose during implementation:

1. Snapshot recovery is an optional adapter capability. Existing third-party
   `GatewayStore` implementations remain valid and fail closed when recovery is
   requested but unsupported.
2. Offline enqueue remains available during recovery. New mutations are durably
   held, never dispatched, and revalidated with all other never-dispatched work
   after snapshot promotion.
3. Mutation-history lookup is authenticated and scope-bound. An identity
   mismatch never reveals another client or tenant's stored result.
4. A retention floor is an explicit operator decision. The server cannot infer
   the oldest cursor of every client that may currently be offline.
5. YAML selects host-provided, allowlisted bindings. It does not turn physical
   table names, import paths, or request data into executable SDK bindings.
6. Declarative configuration is all-or-nothing: static validation and persisted
   local schema preflight complete before any registration is changed.

## 3. Phase 0 — baseline and contracts

Pin a commit. Inventory constructors, extras, adapter capabilities, schema markers, protocol errors, ownership rules, tenant/partition behavior and existing telemetry. Preserve durable queue positions, IDs, explicit dependencies, retry deadlines, epoch checks, priority inheritance, gateway admission and relay checkpoints. Do not implement adaptive batching or another scheduler. Run lint, mypy, unit suite and supported live database workflows; record versions, results and skips.

Review snapshot on 2026-12-05 for `cloud-schema-compatibility` at `8ef506f`:

- `pytest`: 304 passed, 13 skipped.
- `mypy src`: passed.
- `ruff check src tests`: passed.
- Repository-wide Ruff is not yet green: six fixable import/style findings
  remain in generated or historical migration files.
- Live PostgreSQL, MySQL, MongoDB replica-set and Kafka verification was not run
  in this review environment and remains a Phase 0 release gate.

The plan file was untracked at the time of this review; implementation must pin
the committed plan and code revision used for the baseline.

## 4. Phase 1 — consistent snapshot recovery

### Protocol

Add an optional snapshot capability rather than methods on the base `GatewayStore` protocol. The capability creates a snapshot, reads a bounded page, and closes or expires the snapshot. HTTP and direct transports expose the same typed operations. An unsupported adapter returns a typed `snapshot_unsupported` recovery result and leaves local state unchanged.

Snapshot descriptor binds opaque ID, authenticated scope, epoch, schema/projection fingerprint, committed high-water cursor H, format version, expiry and integrity manifest. Use stable keyset ordering, opaque scope-bound page tokens and byte/record limits. Retry a page idempotently; reject token reuse across sessions or scopes. No server URL or client payload can select an unauthorized tenant. Page checksums and a final manifest detect corruption, not substitute for authentication.

The projection fingerprint is a canonical, versioned digest of entity names, field mappings, key representation, tenant fields, projection version and other settings that affect snapshot interpretation. Host callables are not serialized or guessed: the host supplies a stable projection version whenever behavior cannot be represented canonically. A client must reject a snapshot whose projection it cannot interpret.

Require the snapshot contents and H to describe the same committed database state. PostgreSQL exported snapshots illustrate this invariant, but are not a portable implementation. Prefer a bounded, adapter-specific consistent materialization published only after completion; do not page through a changing live table or keep unbounded transactions open across arbitrary client downtime. For SQL/MongoDB prove isolation and cursor coupling against each adapter's existing sequence/epoch locks. Bound server storage, creation time, concurrent sessions and page size; expired sessions require restart. Pin required post-H history until promotion/catch-up or expiry.

Initial support matrix:

| Write path | Initial recovery support |
|---|---|
| Gateway-owned SQL writes using the SDK transaction and feed clock | Supported after adapter consistency tests pass |
| Gateway-owned MongoDB writes using the SDK transaction and partition clock | Supported after replica-set consistency tests pass |
| SQLite gateway configurations | Supported functionally; no horizontal-write scalability claim |
| Polling change capture or direct business-table writes outside the gateway | Unsupported unless the host establishes and tests a quiescence/consistency barrier |
| Third-party adapters without the optional snapshot capability | Fail closed |

Do not advertise snapshot recovery for polling change capture merely because a scan completed. A lagging scan cannot prove that business records and H belong to the same history.

### Local state machine

`recovery_required -> staging -> verified -> reconciling -> promoted -> catch_up -> normal` (names illustrative). Preserve old readable replica, outbox, results and registry. Persist session and page progress in SQLite atomically with staged records; duplicates must be identical or rejected. On restart resume the same valid session, otherwise discard staging only. Preserve the existing offline-first contract: enqueue remains available while recovery is active, but normal synchronization is stopped, so newly enqueued mutations remain never-dispatched. Revalidate them against the promoted snapshot before making them eligible. Prevent competing recovery via existing exclusive ownership and client lock, and serialize enqueue with the final reconciliation/promotion transaction.

Promotion transaction installs the complete replica, epoch, H and durable classifications together. Check session scope, schema, manifest and epoch; confirm server generation before promotion and revalidate at first catch-up request (no claim of atomic coordination across network). If generation changed, stop again. Never clear recovery merely because a page completed. Subsequent pulls start strictly after H; no cursor advance without corresponding records. Bound local staging and check disk capacity; failed promotion retains previous state.

## 5. Phase 2 — reconcile mutation outcomes

| Local state | Safe action |
|---|---|
| Never dispatched | Preserve ID, explicit dependencies and original intent; revalidate against snapshot and current schema; rebuild inferred edges atomically. Hold conflicts or invalid operations. |
| Dispatched without authoritative outcome | Lookup ID + fingerprint in authenticated authoritative history. If unavailable or absence is ambiguous, hold; no automatic replay. |
| Acknowledged but potentially lost after restore | Preserve evidence and report potential data loss; do not recreate automatically. |
| Authoritative applied/rejected/conflict result | Persist verified outcome with history provenance; release dependents only when prerequisite is valid in recovered history. |

Absence after a restore is not evidence of nonexecution. A historical applied result alone does not prove its effects survive in the restored state. Never rewrite previously dispatched bodies or reuse IDs for changed intent. A deterministic conflict policy is host-supplied, not inferred from timestamps or AI. Expose typed recovery decisions and reason codes; explicit operator-approved replacement uses a new ID and records provenance. Keep unresolved work and transitive dependents blocked, allowing independent safe work after promotion. No generic force-replay or marker-clearing API. Recovery of globally lost acknowledged writes and external generation authority are separate designs; require restore runbook epoch rotation and document missed-rotation limitations.

### Authoritative mutation-history capability

Add an optional, read-only capability shared by direct and HTTP transports. A lookup includes mutation ID, canonical fingerprint and trusted synchronization context. It returns exactly one typed state:

- `verified_result`: identity and scope match, with the stored authoritative result and its database-generation provenance;
- `identity_conflict`: the ID is known but the caller's identity, scope or fingerprint differs, without returning the original result;
- `history_unavailable`: the adapter or retained history cannot establish an answer;
- `not_found_ambiguous`: no retained entry exists, which is never treated as proof that the mutation did not execute.

The existing transaction-internal result lookup is not this recovery protocol. The public capability must enforce the same tenant and client boundaries as push and must be rate bounded. A verified historical result releases dependents only after reconciliation also proves the prerequisite's effects are valid in the promoted database history.

## 6. Phase 3 — retention and compaction

Define independent retention domains. Do not treat a duration setting as authorization to delete history.

* Feed: define floor F as minimum valid client cursor; retain changes strictly after F. Advancing F is an explicit operator action that may intentionally invalidate unknown offline clients. The server does not claim to discover every client cursor. Requests with cursor < F receive typed `history_expired`/recovery-required, never partial incremental success. Add this reason to the wire and local recovery contracts. Scope floor to epoch and partition. Publish a recoverable snapshot with H >= F; retain required post-snapshot history. Account for active snapshot pins and every durable relay checkpoint; no pruning past a known consumer that still needs history unless an explicit safe recovery contract exists.
* Ledger: keep mutation ID + fingerprint and sufficient result evidence for every acceptable retry. Initially retain ledger indefinitely if there is no durable protocol preventing old IDs from being accepted. Feed pruning does not authorize ledger pruning. Any future finite retry window requires durable rejection of expired identities (including legacy clients, restore and clock changes), not just timestamps or TTL. Do not claim fully bounded storage until this is solved.
* Local outbox: delete acknowledged entries only when no unresolved dependency, reconciliation or restore evidence needs them; retain compact tombstones/results if required. Do not delete uncertain work. Protect duplicate-enqueue behavior and prerequisite lookup.

Advance durable floor and delete in bounded transactions under existing serialization rules, with monotonic floors, interruption-safe progress, dry-run plan and explicit host invocation. The dry run reports the snapshot protecting the floor, active pins, known relay checkpoints and the fact that unknown offline clients below F will require recovery. Ensure the boundary is enforced before physical deletion; use transactional reads or equivalent locking so a racing pull cannot silently skip deleted rows. No auto-pruning default. Relay checkpoint expiry and abandoned-client policies require explicit operator decisions. Track bytes, rows, floor, pins, oldest checkpoint and cleanup results; never use raw tenant IDs as metric labels.

## 7. Phase 4 — reliability evidence and Kafka

Replace exploratory scaled-sleep simulation with deterministic virtual-time tests driving real retry helpers and, where feasible, real SyncClient with injected clock/sleep/transport. Separate simulation evidence from live HTTP/DB measurements. Use same seeded workloads and multiple seeds, reporting distributions. Workloads: 1/10/100 clients, outage and synchronized restart, skewed tenants, independent and same-record operations, dependency depths 1/5/20, pull backlog and lost response after commit. Test recovery storms and history expiry as well.

Live integration: PostgreSQL, MySQL, MongoDB and SQLite-supported configurations, real HTTP gateway, connection pool contention, multiple gateway processes, real Kafka broker with relay restart, lost/partial broker acknowledgements, stale lease and checkpoint fencing, consumer deduplication, broker outage and retention interaction. Process-local admission is not fleet-wide quota. Kafka remains downstream and optional; no exactly-once claim.

Mandatory correctness gates: zero lost accepted writes within the stated fault model, zero duplicate effects, zero ordering violations, cursor gaps or cross-tenant exposures; fail closed for unrecoverable restore loss. Report p95/p99 drain and pull latency, goodput, retries per completed mutation, admission wait, fairness and relay lag. Pre-register workload-specific performance thresholds before tuning; proposed initial targets are 25% lower retry amplification under storms and <=5% steady-state p95 regression, subject to baseline feasibility. Record hardware, seeds, commands, failures and skipped tests. Do not block correctness fixes on performance targets; do block performance claims without evidence.

## 8. Phase 5 — established-history partition migration

Prefer explicit offline maintenance migration for first release, not mixed writers. The SDK supplies validation, dry-run reporting and sync-metadata transition primitives; the host owns writer quiescence, backups, business-data migration and deployment coordination. Do not build a general migration orchestrator into the library. This phase is a separate operational milestone and does not block recovery or YAML for deployments that retain the documented greenfield-only partition limitation. Inventory and validate tenant ownership, FK mappings, ID uniqueness and relay state. Quiesce all writers and relays, fence incompatible clients/writers using durable compatibility markers, back up, establish new layout and generation, generate partition snapshots and require client resnapshot rather than inventing cursor translations. Reconcile pending writes with same recovery contract. Dry-run reports unmapped or ambiguous rows and refuses migration. Verify counts, projection checksums, constraints, tenant isolation, relay replay policy and recovery before enabling writes. Rollback before cutover via backup; after new writes, rollback requires explicit reconciliation rather than destructive restore. Dynamic rebalancing and cross-partition transactions excluded. If migration is not safely implemented, retain greenfield-only partition support and document limitation.

## 9. Phase 6 — declarative YAML developer experience

### Goals and non-goals

Provide one versioned typed configuration for stable client/gateway options, scheduling, explicit schema mappings and diagnostics. Relay publishers, telemetry implementations, authentication and database resources remain host-injected capabilities rather than duplicate YAML runtimes. YAML v1 does not construct relay or telemetry components. No implicit network calls, database mutations, schema reflection, migration, worker startup or environment-wide expansion during parsing. No arbitrary Python imports, executable YAML tags, templates, remote includes, automatic auth or hidden telemetry. No full CLI, dashboard or new engine. YAML support is an optional package extra; existing installs and Python construction remain unchanged.

### Proposed configuration (illustrative, not current API)

```yaml
version: 1
client:
  sqlite_path: ./device.db
  batch_size: 100
  max_batches: 4
  scheduling:
    max_pending: 10000
    aging_interval: 30
    max_per_scope: 50
gateway:
  adapter: postgresql
  max_concurrency: 32
  max_tenant_concurrency: 4
  admission_timeout: 2
entities:
  - name: customer
    gateway:
      binding: customer
      fields: [name]
    client:
      schema_version: 1
      foreign_keys: []
  - name: order
    gateway:
      binding: order
      fields: [customer_id, total]
    client:
      schema_version: 1
      foreign_keys:
        - fields: [customer_id]
          entity: customer
          target_fields: [id]
diagnostics:
  enabled: true
  model: null
```

Numbers are examples, not new defaults. The symbolic `gateway.binding` value selects a host-provided allowlisted binding; it is not a physical table name to reflect or import. Align field names and relationship syntax with actual constructors and registered primary-key rules; `id` above is an illustrative target. Explicit field allowlists are required and may narrow, but never widen, the host binding. Support composite keys and schema-qualified SQL tables only through bindings whose existing adapters support them. MongoDB uses a discriminated binding type, not invented relational constraints. Partition and tenant bindings must come from trusted host wiring, not untrusted request fields. No arbitrary partition registry creation or recovery/retention activation in v1 YAML. Use role-specific sections and minimal examples; client-only deployments must not need gateway credentials.

### Host binding and registration contract

The host provides a mapping from symbolic binding names to adapter-native, application-owned definitions. A SQL binding supplies the existing SQLAlchemy `Table`, allowed field mapping, optional schema, key parsers, decoders and conflict policy. A MongoDB binding supplies the collection definition and the equivalent existing parser, decoder, schema and policy inputs. YAML can select a binding and narrow its fields; it cannot change physical storage, add a field the binding did not allow, or name a callable. Missing, wrong-adapter or duplicate bindings fail validation before construction.

Gateway projection and local dependency inference remain distinct contracts joined by the entity name. The `gateway` section builds the existing adapter registration. The `client` section builds the persisted `ForeignKey` relationships used by `SQLiteStore`. Validation checks their names and key arity together but does not pretend that a local relationship creates a server database constraint.

Before changing a persistent client store, the builder validates the complete document, resolves every host binding, reads existing local entity schema versions and prepares the full registration set. It then commits all changed entity schemas in one SQLite transaction and updates the in-memory registry only after commit. Existing single-entity `register_entity()` remains supported; configured construction uses a batch operation so one conflict cannot leave half the configuration installed.

### Public API and construction

```python
# Proposed signatures; finalize against actual SDK builders.
from sync_sdk.configuration import load_config, validate_config

config = load_config('sync.yaml')  # file parsing and static checks only
validate_config(config, role='gateway', bindings=host_bindings)
# Explicit host calls; no implicit initialization or start.
gateway = build_gateway(config, sessions=host_sessions, bindings=host_bindings)
client = build_client(config, client_id=trusted_client_id, transport=host_transport)
```

Use a pure parse/validate stage followed by role-specific builders returning existing SDK instances. Host injects SQL sessions or MongoDB client, existing table bindings, transport/auth, trusted context resolver, telemetry and report callbacks. No automatic connection ownership transfer; document who closes each resource and ensure partial build failure cleans only owned resources. Use a strict YAML-facing diagnostics model and convert it to the existing `DiagnosticsConfig`, unless the existing diagnostics models are deliberately hardened in a separately reviewed compatibility change. BYOM endpoint and `api_key_env` remain explicit and existing HTTPS/loopback validation stays intact. Configuration may reference a secret by a typed environment variable name when a host explicitly requests resolution; never serialize resolved values or interpolate arbitrary strings. Host-managed DB sessions mean no database URL needed in MVP. Optional URL-based convenience factory is deferred.

### Validation and security

* Declare PyYAML directly in the optional `config` extra; do not rely on its current transitive lockfile presence. Use a hardened safe loader that rejects duplicate keys, aliases/anchors, merge keys, custom tags, multiple documents and non-string mapping keys. Before object construction, cap input at 1 MiB, nesting at 32 levels and parsed nodes at 10,000. Reject malformed YAML and recursive structures. Use documented YAML scalar semantics; test ambiguous booleans and numeric strings.
* Pydantic strict models with `extra=forbid` at all YAML-facing levels, discriminated adapter unions, bounded finite numbers, cross-field constraints, unique entity names and compatible FK arity. Do not embed existing runtime models that silently ignore unknown fields. Validate the installed `config` and role-specific adapter extras plus host bindings without connecting. Builders still call existing constructors so runtime validation remains authoritative.
* Resolve relative filesystem paths against config file directory; document ownership and avoid silent creation on validation. No environment-wide overrides in v1. Precedence: SDK defaults < explicit YAML; host-injected capabilities are separate, not silent setting overrides. Reject conflicting explicit settings rather than guessing. No live reload; changes applied through host restart and existing lifecycle.
* Require exact supported top-level `version`; unknown versions fail closed. Config version is independent of database schema and wire version. Generate JSON Schema from typed models for IDE completion; pin schema to release and test schema drift. No silent migrations of semantic changes.
* Validation errors include path, stable code and safe explanation, never raw secret values or connection strings. Missing env refs fail only for enabled components at explicit resolution/build; disabled components must not access credentials or network. No SDK-maintainer telemetry; model export requires explicit host consent.

### Deliverables and tests

Proposed modules `configuration/models.py`, `loader.py`, `builders.py`, `errors.py`; direct optional `config` extra; JSON Schema; client-only and gateway examples; docs with programmatic equivalents. YAML v1 does not add relay or telemetry builders; hosts inject those existing runtime objects explicitly. A minimal `python -m sync_sdk.configuration validate FILE` may be included as a validation entry point only, not a full management CLI. No new runtime service. Tests: minimal/full config, unknown/duplicate keys, unsafe YAML and size limits, invalid cross-fields, missing enabled secrets, disabled component behavior, relative paths, unsupported versions/extras, builder cleanup, SQL/Mongo mappings, field allowlists, tenant isolation, no parse side effects, JSON schema consistency and parity of configured vs programmatic execution. Test install without extra. Benchmark onboarding using the same reference example: fewer handwritten wiring lines with equivalent behavior, no reduction in security controls.

## 10. Phase 7 — diagnostics and final release closure

Reuse existing deterministic playbooks, sanitized incident envelope, bounded dispatcher and BYOM/BYOK provider. Add recovery/expired-history/retention playbooks; evaluate raw facts vs deterministic reports vs model-assisted reports against labeled fault injections, including ambiguous and missing evidence cases. Measure diagnosis accuracy, unsupported claims, privacy leakage, latency, cost and developer time (actual human study required for time-to-fix claims). Model calls remain optional, read-only and outside sync. Never give AI authority to clear recovery, replay, prune or change configuration. Add read-only evidence retrieval only if evaluation warrants it.

## 11. Release invariants and work boundaries

No device-clock conflict winners; same-record and dependency order preserved; no automatic replay of uncertain mutations; no silent history gaps; no unauthorized tenant access; no schema downgrade without compatibility proof; no network or DB side effects during YAML load; no default remote telemetry. All additions use separate reviewable PRs, update contracts and changelog, and preserve existing defaults. Do not declare a production-ready release while critical correctness tests or supported adapter recovery remain unverified. Clearly label partial adapter support and unbounded retention domains. Deferred: hot tenant splitting, dynamic partition assignment, multi-partition client subscriptions, adaptive batching, automatic poison-batch isolation, Go rewrite, broad CLI, Studio, MCP and multi-agent tooling.

## 12. References and design adaptation

- [PowerSync CLI](https://releases.powersync.com/announcements/introducing-the-new-powersync-cli): versioned YAML, env references and schema-aware validation. Adopt the config UX, not its managed service deployment model.
- [OpenTelemetry Collector configuration](https://opentelemetry.io/docs/collector/configuration/): declarative components and validation. Deliberately omit remote config and arbitrary provider composition in MVP.
- [Pydantic configuration](https://pydantic.dev/docs/validation/latest/api/pydantic/config/): strict models and forbidden extra fields. Use existing typed configs and avoid implicit environment precedence.
- [PostgreSQL streaming replication protocol](https://www.postgresql.org/docs/current/protocol-replication.html): exported snapshot and consistent replication point. Adapt the consistency invariant to SDK adapters rather than requiring logical replication slots.
- [CouchDB replication protocol](https://docs.couchdb.org/en/stable/replication/protocol.html): durable checkpoints and resumable replication. Preserve SDK's own mutation ledger and conflict semantics rather than copying CouchDB revision behavior.

**Verification limitation:** repository recovery, retention and diagnostics documents were inspected; complete source audit, current working-tree verification and new benchmarks were not performed. All new API names, thresholds and YAML fields are proposed and must be reconciled with actual constructors before implementation.
