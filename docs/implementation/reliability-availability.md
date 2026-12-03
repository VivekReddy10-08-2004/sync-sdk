# reliability-availability: Bounded failures and requests

**Branch:** `reliability-availability` · **Base:** `reliability-correctness` · **Roadmap phase:** Reliability hardening, phase 2

## Summary

Successful HTTP responses with invalid JSON, schemas, or acknowledgement IDs
now become retryable `ProtocolError`s without changing the outbox or cursor.
HTTP timeouts, interruptions, 408, 429, and 5xx responses share the existing
retry path; authentication and other permanent HTTP errors still stop and
surface. SQL connection invalidation, serialization failures, deadlocks, and
SQLite busy/locked failures are mapped to the same storage retry contract.

Generated retry hints are capped by `SyncClient.max_retry_after` (one hour by
default). The original delay and scheduling time are persisted so restart does
not erase backoff and a backward wall-clock adjustment cannot extend it
indefinitely. The in-process deadline uses a monotonic clock. Application
`not_before` values are unchanged.

The gateway rejects more than 1,000 mutations before opening a transaction.
The FastAPI integration enforces the same count and an 8 MiB request limit by
default, including bodies without `Content-Length`. Deployments should set a
matching or smaller limit in their reverse proxy.

## Compatibility

Existing router and client calls remain valid. `max_request_bytes` and
`max_retry_after` are optional keyword arguments. Older local databases need no
migration: the extra retry metadata uses the existing metadata table. Custom
stores without clock-safe retry metadata continue using their existing
`schedule_retry(attempts, retry_at)` implementation.

## Verification

Tests cover captive-portal HTML, invalid JSON/schema/acknowledgements, timeout
classification, bounded `Retry-After`, persisted retry state, backward-clock
correction, direct gateway limits, HTTP count/body limits, transaction
avoidance for rejected batches, and unchanged permanent-auth behavior.

## Not implemented

- Reverse-proxy configuration is deployment-owned and documented rather than
  changed by the SDK.
- Retry budgets keep mutations durable; no mutation is deleted or permanently
  failed when a connection-wide retry is exhausted.
- Snapshot recovery, retention pruning, relay ownership, and runtime
  partitioning remain separate milestones.

## Merge notes

Merge after `reliability-correctness`.
