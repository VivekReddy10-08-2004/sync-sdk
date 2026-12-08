# Security policy

## Supported versions

Security fixes are applied to the latest published minor release. Pre-1.0 public
APIs may change when a safe fix requires it.

## Report a vulnerability

Use GitHub's
[private vulnerability reporting](https://github.com/VivekReddy10-08-2004/sync-sdk/security/advisories/new).
Do not include credentials, production data, or an undisclosed vulnerability in
a public issue.

Include the affected version, deployment configuration, reproduction steps, and
expected impact. A maintainer will acknowledge the report and coordinate a fix
and disclosure.

## Application responsibilities

The host owns identity verification, business authorization, credential rotation,
TLS termination, migrations, backups, and infrastructure rate limits. The
reference gateway and Compose deployment are for trusted development access.

For remote single-scope use, authenticate and authorize the entire sync router
through host middleware or router dependencies. For a partitioned gateway, use
`create_sync_router(..., get_context=...)` to derive a trusted `SyncContext`
from the host's verified identity. A context grants access to the full scoped
feed and configured snapshot projection. Give callers a scope whose read
permissions cover that data. Keep partition feeds and relay credentials inside
trusted infrastructure, with least-privilege database roles and broker ACLs.

Configure the final HTTPS gateway URL and use a certificate-verifying HTTP
client. Plain HTTP is suitable for trusted development or in-process testing.
Keep query strings, request bodies, credentials and authorization headers out
of proxy access logs, application logs, and telemetry.

Use a private, host-owned directory for SQLite files, WAL and SHM files, and
backups. New SDK database and ownership files use restrictive POSIX modes.
Review permissions on existing files and apply device storage encryption where
required. The ordinary SQLite database stores plaintext.

Provide the optional diagnostics add-on with scoped credentials, trusted
model endpoints and read-only evidence bindings. Use a host egress policy
for approved destinations, including any private BYOM endpoint. Keep secrets in
host configuration and use environment-variable references in YAML. See the
[hardening review](docs/sync-sdk-security-hardening.md) for enforced controls
and qualification scope.
