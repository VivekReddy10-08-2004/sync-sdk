# Sync-SDK security hardening

This review covers the Python SDK, reference ASGI gateway, registered SQL and
MongoDB adapters, PostgreSQL snapshot recovery, the Kafka relay, and the optional
AI diagnostics service. See the [security policy](../SECURITY.md) for deployment
responsibilities and private reporting.

## Supported trust boundaries

- **Trusted local or in-process use.** Direct adapters and the reference
  gateway are suitable for trusted callers. Compose publishes the gateway on
  loopback. Deployment on a remotely reachable interface requires host
  authentication, authorization and TLS.
- **Remotely hosted single scope.** The host authenticates and authorizes
  access to the whole sync router through middleware or router dependencies.
  This gateway has one feed and one snapshot scope.
- **Remotely hosted partitioned scope.** The host's authentication dependency
  returns a `SyncContext` from verified identity. The gateway binds requests
  to that tenant and checks the client's claimed partition, layout, and
  mutation client ID. Authorize the complete feed and projection when granting
  the scope. Applications with narrower read policies need a separately
  authorized feed and compatible cursor semantics.
- **Trusted infrastructure.** Gateway database sessions, administrative
  partition feeds, workload identities and broker credentials stay with the
  host. Use scoped roles, broker ACLs and TLS. The optional diagnostics add-on
  uses its own bearer credentials and host-configured evidence readers.

## Applicability and implementation

| Control | Assessment |
|---|---|
| S1. Identity | The SDK supports host identity integration. When a context provider is configured, the router now requires it to return a `SyncContext`. The router rejects missing or invalid results across push, pull, history, and snapshot routes. The host continues to own caller authentication. |
| S2. Authorization and isolation | Registered partitioned adapters bind feeds and snapshots to the authenticated tenant. History lookups now return the same ambiguous result for out-of-scope and absent IDs. Mutation IDs are globally unique. A push can report a collision for a reserved UUID, with access to the existing result limited to matching tenant, client, and fingerprint. Row-level policy and permission changes within a feed require a host-owned scope design. Filtering responses after cursor advancement is unsafe. |
| S3. Mutation integrity | The wire model checks operation and payload shape, the router bounds request bytes and mutation count, and registered entities validate domain fields. The gateway checks identity and fingerprint before returning a prior result. History rejects unsupported fingerprint versions at the HTTP boundary. The host defines business ID constraints and domain permissions. |
| S4. Recovery | PostgreSQL snapshots are bound to session, projection, scope, expiry, and generation. Continuations are an offset within an authorized snapshot. Invalid continuations now return a generic 422. The client checks pages before promoting staging and preserves recovery holds. History pruning remains outside this change. SQLite, MySQL and MongoDB do not serve PostgreSQL snapshots. |
| S5. Resource bounds | The router limits both declared and streamed body size and rejects malformed length headers. Gateway batch and page caps, admission limits, snapshot quotas, and diagnostics deadlines already exist. SQLite has an optional queue cap and only accepts explicit prerequisites already in the queue. Scheduling work still grows with the unresolved queue. Deadline enforcement for slow requests and aggregate replica limits belong to the ingress or deployment layer. |
| S6. Database and relay safety | Adapters pass data as parameters through registered SQLAlchemy or PyMongo bindings. Entity/table registration, migrations, administrative feeds, privileges and Kafka ACLs are trusted host operations. The SDK does not accept SQL, database credentials or broker destinations in client requests. |
| S7. Transport and secrets | Gateway, model and remote diagnostics requests refuse redirects. SDK HTTP status and transport error messages omit request URLs, and route validation responses omit raw input. Model configuration error strings hide input values. Certificate verification and log filtering still depend on the HTTP client and deployment configuration. Treat underlying HTTP request/response objects as sensitive. |
| S8. Local persistence | Newly created database and ownership files use mode 0600 on POSIX. SQLite derives WAL and SHM permissions from the database, which has a regression test. The reference client creates its target directory with mode 0700 where supported. The host controls existing paths, permissions, ACLs, backups, and device encryption. The database remains plaintext with WAL and full synchronous commits. |
| S9. Configuration | The existing YAML loader bounds bytes, nodes and depth and rejects duplicate keys, aliases and explicit tags. The builder accepts registered host bindings and references secrets through environment-variable names. Treat configuration files and their paths as administrator inputs. |
| S10. Diagnostics isolation | The service authenticates scoped bearer tokens and gives the model bounded, read-only, argument-free tools. A tool can only access its configured evidence binding. Report and citation validation and SDK fallback remain authoritative. Host readers are responsible for selecting and sanitizing evidence for their scope. |
| S11. Model destinations | Provider URLs come from host configuration. HTTPS supports administrator-approved private endpoints. Plain HTTP requires a loopback opt-in. Incidents and tools cannot choose destinations. For production egress, enforce destination and DNS policy at deployment. The SDK has no user-supplied URL fetcher. |
| S12. Supply chain | CI audits the locked core and add-on dependency sets with pinned `pip-audit`, saves separate JSON reports, and flags advisories for review. Source analysis, secret-history review and container scanning have separate coverage. A scanner report is evidence for review. |

## Verification boundary

Regressions exercise the actual ASGI router, scoped history and recovery,
bounded streamed bodies, transport redirect and error handling, and POSIX
database and sidecar modes. Existing suites cover idempotency, queue behavior,
YAML bounds, snapshot quotas and recovery, and optional diagnostics isolation.
PostgreSQL snapshot tests use an isolated database and native backup tools.
Raw reports belong with the qualification artifacts, with local and hosted
runs identified separately.

Local checks passed 380 core tests in the updated locked environment, seven
add-on tests, 45 tests in the live PostgreSQL group, and 31 in the live
MySQL, MongoDB and Kafka group. Six focused tests were rerun after the final
HTTP assertions. The local archive is
`artifacts/qualification/security-hardening-evidence.tar.gz`.

On December 7, 2026, the local core audit reported seven advisories across
four packages. The core lock now resolves `certifi` 2026.11.20, `dnspython`
2.9.2, `opentelemetry-api` 1.46.1 and `urllib3` 2.8.0. The observability
extra declares the patched OpenTelemetry API minimum for consumers who
resolve their own environment. Rescans of the two locked Python dependency
sets reported no known vulnerabilities.
[certifi advisory](https://github.com/advisories/GHSA-6q48-6c7w-9gw2)
[dnspython advisory](https://github.com/advisories/GHSA-vvf4-9x63-8xvv)
[OpenTelemetry advisory](https://github.com/advisories/GHSA-mf5v-w3w3-f6cg)
[urllib3 release notes](https://github.com/urllib3/urllib3/releases/tag/2.8.0)

Bandit under Python 3.12 reported 17 low-severity findings and one medium
finding. The medium item flags the YAML loader call. Its loader subclasses
`SafeLoader` and its preflight disallows explicit tags and aliases. The low
items cover internal assertions, retry jitter, and a checkpoint format
prefix. The local archive records the scanner output, test results, and
loopback TLS check. The hosted Git-history and container scans are recorded
below for the scanned revision.

Follow-up work belongs in a dedicated change when an advertised deployment
requires it. Examples include encrypted storage, policy-aware subscriptions,
aggregate admission, image and repository-history scans, TLS deployment
fixtures, and additional adapter or performance qualification. Changes to
authentication infrastructure, broker policy, backups and device encryption
belong with the host. Keep this review scoped to tested deployment behavior.

## Follow-up verification

The local rerun passed 431 core tests with 28 environment or adapter skips,
nine diagnostics-service tests, and two focused live PostgreSQL isolation
tests. Raw local test and scan evidence is under
`artifacts/qualification/security-verification/`.

- **Tenant boundaries.** The HTTP regression checks history, same-tenant
  replay, cross-tenant UUID collisions and forged partition reads. It uses
  the same client ID in both tenants to verify that tenant identity is checked
  independently. The live PostgreSQL snapshot regression checks both read
  and close attempts from another tenant and confirms the owner's session
  remains usable. [Partition tests](../tests/integration/test_partitioned_sync.py)
  · [Snapshot tests](../tests/integration/test_postgresql_snapshots.py)
- **Older SDKs.** The published `0.2.0` client receives HTTP 426 for unscoped
  partitioned reads and writes. The gateway leaves the mutation in the local
  queue. Published `0.3.0` passes the scoped compatibility, retry and HTTP 413
  checks. This qualifies those versions against the tested partitioned gateway.
  [Compatibility tests](../tests/integration/test_release_compatibility.py)
- **Diagnostics trust boundary.** The BYOM regression supplies unexpected
  instructions and destination fields in an evidence reader response. A
  scripted model then attempts to supply a target URL and scope to a tool.
  The service refuses the call before it reaches the evidence reader and the
  provider transport stays on the configured origin. The redirect test also
  verifies that a redirect to a placeholder host is refused with an HTTP client
  configured to follow redirects. Host-managed DNS and egress rules still apply.
  [Diagnostics tests](../services/ai-diagnostics/tests/test_agent_service.py)
- **Queue resource use.** A local probe with 512 failed prerequisites and
  513 pending dependents reduced peak traced Python allocation in queue
  summaries from 10.27 MiB to 1.32 MiB. The summary needs one failure witness
  per mutation. Detailed diagnostics retain all causes and used 10.61 MiB in
  the same probe. Dispatch still scans outstanding metadata and edges. The
  optional queue cap and host workload limits remain important for large
  backlogs. [Scheduling](scheduling.md) · [Backend qualification](qualification-evidence.md#backend-qualification-for-the-schema-6-checkout)
- **Hosted scans.** The scan-only qualification branch built the gateway and
  diagnostics images from base `043146a` plus the scan workflow. Gitleaks
  reported two matches in reachable history and the same two in the checkout,
  both in the existing sanitizer fixture. Trivy reported zero critical and 54
  high-severity OS package findings per image, representing 14 distinct high
  advisories per image. Seven high package findings per image had a fixed
  version listed. Treat image remediation as an open release item. Scan
  results apply to the built image IDs recorded in the artifacts.
  [Hosted scan and reports](https://github.com/VivekReddy10-08-2004/sync-sdk/actions/runs/48210689810)
