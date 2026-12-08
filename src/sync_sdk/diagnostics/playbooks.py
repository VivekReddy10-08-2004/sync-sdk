"""Deterministic explanations for failures the SDK itself can recognize.

A playbook matches on the exact error type, code, or SDK message. Known
failures are explained without a model, at no cost, and identically every
time. Messages are matched after sanitization.
"""

import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass

from .incident import Incident
from .report import DiagnosticReport, Hypothesis

_DOCS = "https://github.com/VivekReddy10-08-2004/sync-sdk/blob/master/docs"


@dataclass(frozen=True)
class Playbook:
    id: str
    matches: Callable[[Incident], bool]
    cause: str
    next_steps: tuple[str, ...]
    evidence_ids: tuple[str, ...] = ("error",)
    impact: str = "Pending mutations remain in the outbox and will be retried."
    references: tuple[str, ...] = (f"{_DOCS}/contracts.md#failure-taxonomy",)

    def report(self, incident: Incident) -> DiagnosticReport:
        cited = [item for item in self.evidence_ids if item in incident.evidence()]
        return DiagnosticReport(
            incident_id=incident.incident_id,
            fingerprint=incident.fingerprint,
            source="playbook",
            playbook_id=self.id,
            summary=self.cause,
            observed_facts=incident.observed_facts(),
            root_cause_hypotheses=[
                Hypothesis(
                    hypothesis=self.cause,
                    evidence_ids=cited or ["error"],
                    certainty="likely",
                )
            ],
            impact=self.impact,
            suggested_next_steps=list(self.next_steps),
            references=list(self.references),
        )


def _message(*fragments: str) -> Callable[[Incident], bool]:
    return lambda incident: any(
        fragment in incident.error_message for fragment in fragments
    )


def _any(*checks: Callable[[Incident], bool]) -> Callable[[Incident], bool]:
    return lambda incident: any(check(incident) for check in checks)


# SDK tables missing entirely, or created before epochs (no epoch column), as
# SQLite, PostgreSQL, and MySQL report it.
_MISSING_SDK_TABLE = re.compile(
    r"no such table: (?:\w+\.)?sync_\w+"
    r"|relation \"(?:\w+\.)?sync_\w+\" does not exist"
    r"|Table '(?:\w+\.)?sync_\w+' doesn't exist"
    r"|no such column: (?:\w+\.)?sync_\w+\.epoch"
    r"|column (?:\w+\.)?sync_\w+\.epoch does not exist"
    r"|Unknown column '(?:\w+\.)?sync_\w+\.epoch'"
)


def _missing_sdk_table(incident: Incident) -> bool:
    return _MISSING_SDK_TABLE.search(incident.error_message) is not None


def _error_type(name: str) -> Callable[[Incident], bool]:
    return lambda incident: incident.error_type.rsplit(".", 1)[-1] == name


def _code(*codes: str) -> Callable[[Incident], bool]:
    return lambda incident: incident.error_code in codes


def _repeated(check: Callable[[Incident], bool]) -> Callable[[Incident], bool]:
    """``check`` on the third consecutive failed attempt or later."""
    return lambda incident: (
        check(incident) and incident.retry is not None and incident.retry.attempts >= 3
    )


def _http(*statuses: int) -> Callable[[Incident], bool]:
    codes = {f"http.{status}" for status in statuses}
    return lambda incident: incident.error_code in codes


DEFAULT_PLAYBOOKS: tuple[Playbook, ...] = (
    Playbook(
        id="metadata-not-initialized",
        matches=_any(
            _message(
                "Sync metadata is not initialized",
                "MongoDB sync metadata is not initialized",
            ),
            _missing_sdk_table,
        ),
        cause=(
            "The gateway database has no SDK metadata (tables, clock row, clock "
            "document, or database epoch)."
        ),
        next_steps=(
            (
                "Run initialize_sync_metadata(engine) for SQL, or "
                "MongoDBConfig.create_collections(database) for MongoDB, before "
                "serving traffic."
            ),
            "If you manage schema with Alembic, run `alembic upgrade head`.",
        ),
        impact="Every gateway batch fails until the metadata exists.",
    ),
    Playbook(
        id="history-expired",
        matches=_code("history_expired"),
        cause="The client's cursor is below the gateway's supported replay floor.",
        evidence_ids=("error", "error_code"),
        next_steps=(
            "Preserve the local SQLite database and its outbox.",
            "Recover from an authoritative snapshot for this scope.",
        ),
        impact="Incremental sync pauses until the client recovers.",
        references=(f"{_DOCS}/retention.md",),
    ),
    Playbook(
        id="snapshot-unavailable",
        matches=_error_type("SnapshotUnsupported"),
        cause="The gateway cannot provide a consistent snapshot for this recovery request.",
        next_steps=(
            "Check the adapter's snapshot support and confirm the configured projection.",
            "Preserve the local replica and outbox while investigating recovery options.",
        ),
        impact="The previously readable replica remains in place.",
        references=(f"{_DOCS}/hybrid-recovery.md",),
    ),
    Playbook(
        id="history-diverged",
        matches=_code(
            "epoch_changed",
            "cursor_ahead",
            "epoch_withdrawn",
            "scope_changed",
            "layout_changed",
        ),
        cause=(
            "The gateway's history or scope no longer matches the client's checkpoint."
        ),
        next_steps=(
            (
                "Confirm with the gateway operator whether the database was "
                "restored, and to which point."
            ),
            (
                "Do not delete the local database: it holds pending mutations "
                "that may need to be reconciled against the restored server."
            ),
            "Follow the client recovery procedure in docs/restores.md.",
        ),
        impact=(
            "Sync is stopped and stays stopped across restarts. Pending "
            "mutations, local records, and the cursor are kept unchanged."
        ),
        references=(f"{_DOCS}/restores.md",),
    ),
    Playbook(
        id="client-id-mismatch",
        matches=_message("Database belongs to a different client_id"),
        cause="A local SQLite file was opened with a different client_id.",
        next_steps=(
            "Use one local database file per client_id and remote dataset.",
            "Check how the application derives the file path and client_id.",
        ),
        impact="The store refused to open; nothing was read or written.",
    ),
    Playbook(
        id="mutation-id-reused",
        matches=_message("Cannot reuse a mutation_id with different content"),
        cause="The application enqueued a new body under an existing mutation ID.",
        next_steps=(
            (
                "Generate a new mutation ID for every new change; reuse an ID only "
                "to retry the identical mutation."
            ),
        ),
        impact="The new body was not stored; the original mutation is unchanged.",
    ),
    Playbook(
        id="acknowledgement-mismatch",
        matches=_message("Mutation acknowledgements do not match submitted batch"),
        cause="The gateway returned results that do not match the pushed batch.",
        next_steps=(
            (
                "Check that the gateway route returns one result per submitted "
                "mutation, with the same mutation IDs."
            ),
            "Check proxies or middleware that may alter the response body.",
        ),
        impact="No result was stored. The batch will be resent with the same IDs.",
    ),
    Playbook(
        id="invalid-feed-checkpoint",
        matches=_message(
            "Invalid change feed checkpoint", "Change sequences must strictly increase"
        ),
        cause="A pulled page broke the feed contract (cursor or sequence order).",
        next_steps=(
            (
                "Check that the gateway returns changes with sequence > cursor, in "
                "increasing order, and sets cursor to the last sequence."
            ),
            "Check whether the gateway database was restored or its clock reset.",
        ),
        impact="The page was not applied; the local checkpoint is unchanged.",
    ),
    Playbook(
        id="http-unauthorized",
        matches=_http(401, 403),
        cause="The gateway refused the client's credentials or permissions.",
        evidence_ids=("error", "error_code"),
        next_steps=(
            "Check the credentials the HTTP client sends and their expiry.",
            "Check the authorization rules of the gateway's dependency provider.",
        ),
        impact="Sync stops (no retry is scheduled); the outbox is unchanged.",
    ),
    Playbook(
        id="http-not-found",
        matches=_http(404),
        cause="The sync route was not found at the configured URL.",
        evidence_ids=("error", "error_code"),
        next_steps=(
            (
                "Check the HTTP client's base_url and the transport prefix "
                "(default /v1/sync) against where create_sync_router is mounted."
            ),
        ),
        impact="Sync stops (no retry is scheduled); the outbox is unchanged.",
    ),
    Playbook(
        id="http-contract-mismatch",
        matches=_http(422),
        cause="The gateway rejected the request body or query as invalid.",
        evidence_ids=("error", "error_code"),
        next_steps=(
            "Check that client and gateway use compatible SDK versions.",
            "Check that the request is sent to a Sync SDK route.",
        ),
        impact="Sync stops (no retry is scheduled); the outbox is unchanged.",
    ),
    Playbook(
        id="sqlite-write-contention",
        matches=_message("database is locked"),
        cause="SQLite could not take its write lock: concurrent writers contended.",
        next_steps=(
            "Use PostgreSQL for gateways with concurrent writers.",
            "For SQLite, run one gateway writer process.",
        ),
        impact=(
            "The batch rolled back with no partial writes; clients retry it "
            "with the same mutation IDs."
        ),
        references=(f"{_DOCS}/benchmarks.md",),
    ),
    Playbook(
        id="missing-storage-binding",
        matches=_message(
            "No storage binding for registered entity", "No MongoDB binding"
        ),
        cause="An entity is registered for validation but has no storage binding.",
        next_steps=(
            (
                "Register the entity's table or collection with the same config "
                "that builds the gateway."
            ),
        ),
        impact=(
            "The whole batch rolls back on every attempt, blocking later "
            "mutations (failure class F8)."
        ),
    ),
    # Reconnection storms. Symptoms overlap, so several may match at once.
    Playbook(
        id="gateway-overloaded",
        matches=_code("overloaded"),
        cause=(
            "The gateway's concurrency limit (max_concurrency) was full for "
            "longer than admission_timeout, so the request was rejected before "
            "any write."
        ),
        next_steps=(
            (
                "Compare sync.gateway.admission.rejected (scope=global) with "
                "sync.gateway.admission.wait: steady rejections mean too little "
                "capacity; bursts after an outage mean a reconnection storm."
            ),
            "Check that max_concurrency is at or below the database pool size.",
        ),
        impact="Nothing was applied; the client retries after the server's hint.",
        references=(f"{_DOCS}/operations.md",),
    ),
    Playbook(
        id="synchronized-retries",
        matches=_repeated(_code("overloaded", "tenant_overloaded")),
        cause=(
            "Repeated overload rejections for one client: rejected clients may "
            "be returning together and colliding again, or capacity is "
            "persistently too low."
        ),
        evidence_ids=("error", "retry"),
        next_steps=(
            (
                "Plot sync.gateway.admission.rejected over time: spikes spaced "
                "at the retry hint interval confirm synchronized retries; a flat "
                "high rate points to capacity instead."
            ),
            (
                "Confirm gateways and clients run versions with jittered "
                "overload hints (overload_retry_after)."
            ),
        ),
        impact="Pending mutations wait longer with each attempt; none are lost.",
        references=(f"{_DOCS}/contracts.md#failure-taxonomy",),
    ),
    Playbook(
        id="tenant-overloaded",
        matches=_code("tenant_overloaded"),
        cause=(
            "This tenant reached max_tenant_concurrency: its own requests are "
            "queued behind each other, while other tenants are still admitted."
        ),
        next_steps=(
            (
                "Compare sync.gateway.admission.rejected for scope=tenant and "
                "scope=global: tenant-only rejections mean one busy tenant, not "
                "an overloaded gateway."
            ),
            (
                "Raise max_tenant_concurrency only with evidence that the "
                "tenant's partition lock is not the bottleneck."
            ),
        ),
        impact="Nothing was applied; the client retries after the server's hint.",
        references=(f"{_DOCS}/operations.md",),
    ),
    Playbook(
        id="partition-lock-timeout",
        matches=_message("lock timeout", "Lock wait timeout exceeded"),
        cause=(
            "A write waited longer than lock_wait_timeout for its partition "
            "lock: another request for the same tenant (or, in single-partition "
            "mode, any request) held it, and the transaction was rolled back."
        ),
        next_steps=(
            (
                "Check sync.gateway.batch.duration for the tenant's batches: "
                "long batches hold the lock; consider smaller client batch_size."
            ),
            (
                "Check for many devices of one tenant reconnecting together; "
                "max_tenant_concurrency keeps them from holding global slots."
            ),
        ),
        impact="The transaction rolled back; the client retries the same batch.",
        references=(f"{_DOCS}/operations.md",),
    ),
)


def match_playbooks(
    incident: Incident, playbooks: Sequence[Playbook] = DEFAULT_PLAYBOOKS
) -> list[Playbook]:
    """Every playbook that matches, in order."""
    return [item for item in playbooks if item.matches(incident)]


def match_playbook(
    incident: Incident, playbooks: Sequence[Playbook] = DEFAULT_PLAYBOOKS
) -> Playbook | None:
    """Return the first playbook that matches, if any."""
    return next(iter(match_playbooks(incident, playbooks)), None)
