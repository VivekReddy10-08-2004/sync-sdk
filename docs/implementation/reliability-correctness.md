# reliability-correctness: Verified replay identity and committed MongoDB reads

**Branch:** `reliability-correctness` · **Base:** `restore-epochs` · **Roadmap phase:** Reliability hardening, phase 1

## Summary

Processed mutations now store a versioned SHA-256 fingerprint of every field
that affects remote execution. An identical retry returns its saved result;
reuse by another client or with a different entity, record, operation, payload,
or base version raises `MutationIdentityConflict` before any write. MongoDB
authoritative feed, epoch, health, and relay-checkpoint reads use majority read
concern, and relay checkpoint writes use majority write concern.

## Compatibility and legacy policy

Migration `7c4e2a1f9d30` adds nullable `fingerprint_version` and `fingerprint`
columns. MongoDB adds the same fields to new processed-mutation documents.
Existing rows remain null because their original bodies are unavailable. A
legacy retry is accepted only when its stored `client_id` matches; its payload
cannot be verified and is never reconstructed. Transactions from custom
adapters that do not implement optional `MutationIdentityTracking` retain the
old ID-only behavior.

The fingerprint excludes `created_at` and local scheduling metadata because
neither changes remote execution. Canonical JSON sorts nested keys and includes
the client ID, entity, record ID, operation, payload, and base version.

## Verification

Tests cover identical retries, every semantic mismatch, cross-client reuse,
concurrent incompatible duplicates, canonical payload ordering, legacy replay,
legacy cross-client refusal, automatic metadata upgrades, and fingerprint
persistence. The live MongoDB workflow covers equivalent persistence and
majority read/write configuration.

## Not implemented

- Authenticated tenant identity is not available inside the generic gateway;
  host applications must still scope and authorize routes. The stored client
  identity is verified.
- Historical payload verification is impossible for pre-migration rows.
- Majority failover stepdown testing is added in the verification phase.

## Merge notes

Merge after `restore-epochs`. The Alembic revision follows `3f6a9c2e8b71`.
