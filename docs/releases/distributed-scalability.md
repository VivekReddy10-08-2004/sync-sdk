# Distributed scalability release readiness

**Status:** verified on the release integration branch
**Evidence date:** December 4, 2026
**Integration branch:** `release/distributed-scalability`
**Live run:** [GitHub Actions run 47440481839](https://github.com/VivekReddy10-08-2004/sync-sdk/actions/runs/47440481839)

## Consolidated branch order

The release branch was built without merging `master`:

1. `http-retry-signaling`
2. `relay-coordination`
3. `tenant-isolation`
4. `partitioned-storage`
5. `partitioned-runtime`
6. `scalability-verification`

Each phase remains independently reviewable. The release branch adds only the
live verification matrix and this release documentation.

## Verification

GitHub Actions created clean PostgreSQL 16, MySQL 8.4, and three-member MongoDB
8.0 replica-set services.

- SQL job: 42 passed and 3 expected skips across adapter, tenant isolation,
  partition ordering, epoch rotation, change capture, HTTP/runtime, and
  multi-process tests.
- MongoDB job: 7 passed with no skips, including majority-read failover,
  tenant partitions, relay checkpoints, epochs, and multi-process writers.
- Full local suite before consolidation: 265 passed and 11 skipped.
- Every benchmark correctness audit passed; no measured batch failed and no
  transaction retry was recorded.

The three SQL skips are intentional: two SQLite-only concurrency cases because
one SQLite file has one writer, and the MongoDB multi-process case because that
runs in the separate MongoDB job.

## Scalability benchmark

Each result is the median of three clean runs with 1,000 measured creates,
100 warm-up creates, batch size 100, and concurrency 8. Single-partition and
four-partition runs used the same service and workload.

| Backend | Single partition | Four partitions | Throughput change | P95 batch latency change |
| --- | ---: | ---: | ---: | ---: |
| PostgreSQL 16 | 272.72 mutations/s | 390.24 mutations/s | +43.1% | 3245.148 ms to 2059.455 ms (-36.5%) |
| MySQL 8.4 | 251.70 mutations/s | 357.90 mutations/s | +42.2% | 3180.614 ms to 2226.578 ms (-30.0%) |
| MongoDB 8.0 | 353.67 mutations/s | 464.51 mutations/s | +31.3% | 2274.944 ms to 1699.017 ms (-25.3%) |

These are GitHub-hosted-runner measurements, not capacity promises. With ten
measured batches per run, P95 and P99 both select the slowest batch. The useful
claim is limited: independent partitions executed concurrently and improved
this equivalent workload without a correctness regression.

## Compatibility guarantees

- Single-partition mode remains the default.
- Existing single-partition API calls, clients, and database metadata continue
  to work without tenant configuration.
- Partitioned mode is explicitly enabled and requires a newly provisioned
  partition-aware database.
- Tenant identity comes from trusted host context, never request payload data.
- Mutation IDs stay globally unique across all partitions.
- A local client database binds to one tenant scope and cannot silently switch.
- Cross-tenant records, feeds, mutation results, and cursors remain isolated.
- SQLite supports the same functional semantics but not concurrent writers.

## Known limitations

- No in-place migration from an established single-partition history.
- No hybrid snapshot recovery or automatic replay of uncertain mutations.
- No automatic feed or mutation-ledger pruning.
- No tenant reassignment, dynamic rebalancing, or hot-tenant splitting.
- No cross-partition atomic transactions.
- Kafka remains at-least-once; database fencing cannot retract an already sent
  broker message.
- MongoDB epoch rotation updates the bounded registry in one transaction.
- Admission control is process-local and not tenant-fair.
- Benchmarks cover in-process gateway/storage work, not HTTP or WAN latency.

## Deferred work

The release backlog is published as issues
[#4 through #18](https://github.com/VivekReddy10-08-2004/sync-sdk/issues?q=is%3Aissue+is%3Aopen).
P1 issues cover migration, hybrid recovery, and safe retention. P2 issues cover
bounded shared partitions, MongoDB rotation scale, Kafka fencing, relay and
outbox throughput, dynamic provisioning, fairness, multi-partition clients, and
hot tenants. P3 issues cover physical sharding, cross-partition transactions,
and optional external coordination.
