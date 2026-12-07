# Sync-SDK — Core reliability and declarative configuration

**Status:** implementation and qualification record for the
`postgresql-snapshot-recovery` branch. The audited code baseline is `c5e634c`;
the declarative configuration implementation started from local commit
`98d5c41` and was adapted to that branch.

**Scope:** SDK core, optional adapters and YAML configuration. The host owns
authorization, tenant resolution, database resources, secrets, migrations,
deployment and lifecycle.

## 1. Current contracts

[Hybrid recovery](hybrid-recovery.md), [retention](retention.md),
[configuration](configuration.md), [diagnostics](diagnostics.md) and
[release qualification](sync-sdk-release-qualification.md) describe the
supported deployment and operational boundaries.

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

| Phase | Current status |
|---|---|
| 0. Baseline | Existing recovery and adapter contracts audited at `c5e634c`. See verification below. |
| 1. Snapshots | PostgreSQL opt-in plus crash-safe SQLite promotion. Session quota, token scope and staging bounds verified. |
| 2. Reconciliation | Durable recovery holds, conservative outcome reconciliation, and dependency blocking for known missing acknowledged effects. |
| 3. Retention | Typed replay floor enforcement on pull and on writes when an adapter reports a floor under the write lock. Durable floor administration and physical pruning remain open. |
| 4. Evidence | Seeded virtual-time reconnect case, live PostgreSQL restore and tenant tests, and opt-in broker qualification. The workload matrix and capacity measurements remain open. |
| 5. Partition migration | Greenfield-only support. Established-history migration remains a separately gated operational milestone. |
| 6. YAML | Implemented as optional `config` extra with native adapter builders and schema. |
| 7. Diagnostics | Typed history-expiry and unsupported-snapshot playbooks. Human and model evaluation remain open. |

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

At `c5e634c`, the no-service baseline passed 314 tests with 20 skips.
Ruff (`src tests`) and mypy (`src`) passed. Six skips were
adapter-specific cases, six required PostgreSQL, and eight required MongoDB.
The historical cloud-schema branch results describe an earlier revision.

Preserve durable queue positions and IDs, explicit dependencies, retry
deadlines, epoch checks, admission and relay checkpoints. The existing
scheduler and partition routing remain the execution path.

## 4. Phase 1 — consistent snapshot recovery

### Protocol

Add an optional snapshot capability rather than methods on the base `GatewayStore` protocol. The capability creates a snapshot, reads a bounded page, and closes or expires the snapshot. HTTP and direct transports expose the same typed operations. An unsupported adapter returns a typed `snapshot_unsupported` recovery result and leaves local state unchanged.

The existing `SnapshotDescriptor` carries the session ID, epoch, layout/partition,
projection, high-water cursor, record count, manifest checksum, format and
expiry. The host supplies a stable `snapshot_projection` when building a
PostgreSQL gateway and passes that same identifier to `SyncClient.recover()`.
The SDK does not derive it from registered tables or callables. Bump the
projection identifier whenever mapping or interpretation changes.

PostgreSQL materializes and publishes records, versions, the high-water
cursor and a pin in one repeatable-read transaction. The shared session quota
is checked under a PostgreSQL lock. Pages bind continuation tokens to their
session, and requests are checked against the host-resolved scope, projection,
epoch and layout. Sessions are immutable and shared within a scope until
expiry. Deploy the gateway snapshot change together and allow pre-upgrade
sessions with old numeric continuation tokens to expire before retrying.
The pin establishes a future retention boundary. It does not authorize pruning.

| Write path | Current recovery support |
|---|---|
| PostgreSQL with `SQLAlchemyConfig.build(snapshot_projection=...)` | Supported for gateway-owned writes with authoritative versions. |
| MySQL, MongoDB, SQLite server adapters and custom stores without the snapshot capability | Ordinary synchronization continues. Snapshot recovery fails closed. |
| Out-of-band writes and polling change capture | The host must establish a quiescent, verified consistency barrier. A scan alone cannot couple records to the feed head. |

### Local state machine

`recovery_required -> staging -> verified -> reconciling -> promoted -> catch_up -> normal` (names illustrative). Preserve old readable replica, outbox, results and registry. Persist session and page progress in SQLite atomically with staged records; duplicates must be identical or rejected. On restart resume the same valid session, otherwise discard staging only. Preserve the existing offline-first contract: enqueue remains available while recovery is active, but normal synchronization is stopped, so newly enqueued mutations remain never-dispatched. Revalidate them against the promoted snapshot before making them eligible. Prevent competing recovery via existing exclusive ownership and client lock, and serialize enqueue with the final reconciliation/promotion transaction.

Promotion transaction installs the complete replica, epoch, H and durable classifications together. Check scope, projection and manifest. PostgreSQL checks its generation on page reads, and the ordinary push/pull path checks the installed epoch on catch-up. A rotation between the last read and promotion is detected on the next sync. If generation changed, stop again. Never clear recovery merely because a page completed. Subsequent pulls start strictly after H; no cursor advance without corresponding records. SQLite bounds staging to 100,000 records and 64 MiB of serialized records. SQLite errors and failed promotion preserve the previously installed replica.

## 5. Phase 2 — reconcile mutation outcomes

| Local state | Safe action |
|---|---|
| Never dispatched | Preserve ID, explicit dependencies and original intent; revalidate against snapshot and current schema; rebuild inferred edges atomically. Hold conflicts or invalid operations. |
| Dispatched without authoritative outcome | Lookup ID + fingerprint in authenticated authoritative history. If unavailable or absence is ambiguous, hold; no automatic replay. |
| Acknowledged but potentially lost after restore | Preserve evidence and report potential data loss; do not recreate automatically. |
| Authoritative applied/rejected/conflict result | Persist verified outcome with history provenance; release dependents only when prerequisite is valid in recovered history. |

Absence after a restore is not evidence of nonexecution. A historical applied result alone does not prove its effects survive in the restored state. Never rewrite previously dispatched bodies or reuse IDs for changed intent. A deterministic conflict policy is host-supplied, not inferred from timestamps or AI. Use the persisted quarantine state, recovery marker, potential-loss IDs and scheduling diagnostics to inspect recovery. Use a new mutation ID for any application-authored replacement; a generic operator replacement API remains future work. Keep unresolved work and transitive dependents blocked, allowing independent safe work after promotion. No generic force-replay or marker-clearing API. Recovery of globally lost acknowledged writes and external generation authority are separate designs; require restore runbook epoch rotation and document missed-rotation limitations.

### Authoritative mutation-history capability

Add an optional, read-only capability shared by direct and HTTP transports. A lookup includes mutation ID, canonical fingerprint and trusted synchronization context. It returns exactly one typed state:

- `verified_result`: identity and scope match, with the stored authoritative result and its database-generation provenance;
- `identity_conflict`: the ID is known but the caller's identity, scope or fingerprint differs, without returning the original result;
- `history_unavailable`: the adapter or retained history cannot establish an answer;
- `not_found_ambiguous`: no retained entry exists, which is never treated as proof that the mutation did not execute.

The existing transaction-internal result lookup is not this recovery protocol. The public capability must enforce the same tenant and client boundaries as push and must be rate bounded. Call `SyncClient.reconcile_uncertain()` after promotion. For an applied result, the retained identity and epoch must match and the installed or caught-up replica must support the result. Previously acknowledged effects reported as potentially lost block dependent work. Ordinary queue release rejects recovery-held mutations.

## 6. Phase 3 — retention and compaction

`FeedHead.minimum_cursor` guards incremental reads. A floor-capable store can
also supply `minimum_cursor` on its transaction object so stale writes fail
before executing. The shipped stores have no operator API that advances a
floor or removes history.

A destructive rollout needs a compatibility marker or equivalent fencing so
older readers cannot skip pruned rows. It also needs an inventory of relay
checkpoints, including host-managed checkpoint stores. A snapshot pin alone
establishes neither of those conditions. Ledger and acknowledged-outbox
evidence remain retained.

Define independent retention domains. Do not treat a duration setting as authorization to delete history.

* Feed: define floor F as minimum valid client cursor; retain changes strictly after F. Advancing F is an explicit operator action that may intentionally invalidate unknown offline clients. The server does not claim to discover every client cursor. Requests with cursor < F receive typed `history_expired`/recovery-required, never partial incremental success. The wire and local recovery contracts already carry this reason. Preserve the floor across an epoch rotation if it leaves the retained sequence range intact. Publish a recoverable snapshot with H >= F; retain required post-snapshot history. Account for active snapshot pins and every durable relay checkpoint; no pruning past a known consumer that still needs history unless an explicit safe recovery contract exists.
* Ledger: keep mutation ID + fingerprint and sufficient result evidence for every acceptable retry. Initially retain ledger indefinitely if there is no durable protocol preventing old IDs from being accepted. Feed pruning does not authorize ledger pruning. Any future finite retry window requires durable rejection of expired identities (including legacy clients, restore and clock changes), not just timestamps or TTL. Do not claim fully bounded storage until this is solved.
* Local outbox: delete acknowledged entries only when no unresolved dependency, reconciliation or restore evidence needs them; retain compact tombstones/results if required. Do not delete uncertain work. Protect duplicate-enqueue behavior and prerequisite lookup.

Advance durable floor and delete in bounded transactions under existing serialization rules, with monotonic floors, interruption-safe progress, dry-run plan and explicit host invocation. The dry run reports the snapshot protecting the floor, active pins, known relay checkpoints and the fact that unknown offline clients below F will require recovery. Ensure the boundary is enforced before physical deletion; use transactional reads or equivalent locking so a racing pull cannot silently skip deleted rows. No auto-pruning default. Relay checkpoint expiry and abandoned-client policies require explicit operator decisions. Track bytes, rows, floor, pins, oldest checkpoint and cleanup results; never use raw tenant IDs as metric labels.

## 7. Phase 4 — reliability evidence and Kafka

The seeded virtual-time regression drives SyncClient with its real retry behavior and HTTP fault injection. It covers ten clients, an outage, post-commit response loss, dependent work, and feed catch-up with two seeds. Scaled-sleep simulations remain exploratory. Separate simulation evidence from live HTTP/DB measurements. Use same seeded workloads and multiple seeds, reporting distributions. Workloads: 1/10/100 clients, outage and synchronized restart, skewed tenants, independent and same-record operations, dependency depths 1/5/20, pull backlog and lost response after commit. Test recovery storms and history expiry as well.

Live integration: PostgreSQL, MySQL, MongoDB and SQLite-supported configurations, real HTTP gateway, connection pool contention, multiple gateway processes, real Kafka broker with relay restart, lost/partial broker acknowledgements, stale lease and checkpoint fencing, consumer deduplication, broker outage and retention interaction. Process-local admission is not fleet-wide quota. Kafka remains downstream and optional; no exactly-once claim.

Mandatory correctness gates: zero lost accepted writes within the stated fault model, zero duplicate effects, zero ordering violations, cursor gaps or cross-tenant exposures; fail closed for unrecoverable restore loss. Report p95/p99 drain and pull latency, goodput, retries per completed mutation, admission wait, fairness and relay lag. Use the measured baseline and deployment capacity to choose workload-specific thresholds before tuning. Record hardware, seeds, commands, failures and skipped tests. Do not block correctness fixes on performance targets; do block performance claims without evidence.

## 8. Phase 5 — established-history partition migration

Prefer explicit offline maintenance migration for first release, not mixed writers. A future migration API can supply validation, dry-run reporting and sync-metadata transitions. The host owns writer quiescence, backups, business-data migration and deployment coordination. Do not build a general migration orchestrator into the library. This phase is a separate operational milestone and does not block recovery or YAML for deployments that retain the documented greenfield-only partition limitation. Inventory and validate tenant ownership, FK mappings, ID uniqueness and relay state. Quiesce all writers and relays, fence incompatible clients/writers using durable compatibility markers, back up, establish new layout and generation, generate partition snapshots and require client resnapshot rather than inventing cursor translations. Reconcile pending writes with same recovery contract. Dry-run reports unmapped or ambiguous rows and refuses migration. Verify counts, projection checksums, constraints, tenant isolation, relay replay policy and recovery before enabling writes. Rollback before cutover via backup; after new writes, rollback requires explicit reconciliation rather than destructive restore. Dynamic rebalancing and cross-partition transactions excluded. If migration is not safely implemented, retain greenfield-only partition support and document limitation.

## 9. Phase 6 — declarative YAML

[Declarative configuration](configuration.md) is the v1 contract. It documents
optional installation, examples, host-owned resources, schema generation,
and Python equivalents.

- `load_config()` and `loads_config()` parse and validate without opening a
  store, creating a gateway session, or accessing credentials. A safe loader
  caps input size, depth and node count before construction.
- `validate_config()` checks the selected role and native allowlisted bindings
  without contacting a database. SQL uses `adapter: sqlalchemy` for all SQL
  dialects. The injected resource determines the dialect. The distinct
  `mongodb` adapter uses collection bindings and a host-provided database.
- `build_gateway()` delegates to the existing adapter configuration classes.
  The host selects partitioning and supplies tenant fields, sessions and
  request context. YAML exposes neither recovery enablement nor retention.
- `build_client()` returns the existing `SyncClient`. It applies a full
  relationship registration batch after checking all persisted versions.
  Opening the store can create or upgrade SQLite metadata. Registration
  itself is atomic.
- `build_investigator()` explicitly enables the existing advisory diagnostics
  path. Enabled models use the existing URL policy and may name a credential
  environment variable. Parsing and disabled diagnostics never resolve it.
- `config_schema()` generates the checked-in [v1 schema](sync-config-v1.schema.json).
  The sample files and configured/programmatic execution are covered by tests.

## 10. Phase 7 — diagnostics and final release closure

Reuse existing deterministic playbooks, sanitized incident envelope, bounded dispatcher and BYOM/BYOK provider. History expiry and unavailable snapshots now have distinct deterministic playbooks. Before making diagnostic performance claims, evaluate raw facts vs deterministic reports vs model-assisted reports against labeled fault injections, including ambiguous and missing evidence cases. Measure diagnosis accuracy, unsupported claims, privacy leakage, latency, cost and developer time (actual human study required for time-to-fix claims). Model calls remain optional, read-only and outside sync. Never give AI authority to clear recovery, replay, prune or change configuration. Add read-only evidence retrieval only if evaluation warrants it.

## 11. Release invariants and work boundaries

No device-clock conflict winners; same-record and dependency order preserved; no automatic replay of uncertain mutations; no silent history gaps; no unauthorized tenant access; no schema downgrade without compatibility proof; no network or DB side effects during YAML load; no default remote telemetry. All additions use separate reviewable PRs, update contracts and changelog, and preserve existing defaults. Do not declare a production-ready release while critical correctness tests or supported adapter recovery remain unverified. Clearly label partial adapter support and unbounded retention domains. Deferred: hot tenant splitting, dynamic partition assignment, multi-partition client subscriptions, adaptive batching, automatic poison-batch isolation, Go rewrite, broad CLI, Studio, MCP and multi-agent tooling.

## 12. References and design adaptation

- [PowerSync CLI](https://releases.powersync.com/announcements/introducing-the-new-powersync-cli): versioned YAML, env references and schema-aware validation. Adopt the config UX, not its managed service deployment model.
- [OpenTelemetry Collector configuration](https://opentelemetry.io/docs/collector/configuration/): declarative components and validation. Deliberately omit remote config and arbitrary provider composition in MVP.
- [Pydantic configuration](https://pydantic.dev/docs/validation/latest/api/pydantic/config/): strict models and forbidden extra fields. Use existing typed configs and avoid implicit environment precedence.
- [PostgreSQL streaming replication protocol](https://www.postgresql.org/docs/current/protocol-replication.html): exported snapshot and consistent replication point. Adapt the consistency invariant to SDK adapters rather than requiring logical replication slots.
- [CouchDB replication protocol](https://docs.couchdb.org/en/stable/replication/protocol.html): durable checkpoints and resumable replication. Preserve SDK's own mutation ledger and conflict semantics rather than copying CouchDB revision behavior.

## 13. Verification

The Python 3.12.4 suite passed 403 tests with six adapter-specific skips.
The run used real PostgreSQL 16.15, MySQL 8.0.46, a three-member MongoDB
8.0.38 replica set, and a local Kafka 4.1.2 broker. No required service
tests were skipped. Recovery tests exercised client process exits during
staging and on both sides of promotion, a PostgreSQL backup and restore,
and tenant-token isolation. The Kafka case injected an acknowledgement
loss after the broker appended the record and verified relay handoff and
deduplication by event ID.

The 46-test configuration, replay-floor, and snapshot regression subset
also passed under Python 3.13 and 3.14. Ruff, mypy, the lockfile check, and
source and wheel builds passed. A clean installed-wheel smoke test verified
the base SDK without PyYAML and YAML loading after adding the `config` extra.

The candidate uses the existing test suite plus configuration execution,
restore rehearsal, snapshot resource and scope tests, and deterministic
reconnection coverage. The PostgreSQL restore rehearsal runs only against an
isolated disposable test database with `SYNC_TEST_POSTGRES_RESTORE=1` and
`pg_dump` / `pg_restore` on PATH. The Kafka lab uses an isolated broker supplied
through `SYNC_TEST_KAFKA_URL` and an externally installed `aiokafka` driver.
See the [release qualification](sync-sdk-release-qualification.md) for the
remaining capacity and fault gates.
