"""Durable local state. Transactions contain no network calls or await points."""

import json
import math
import sqlite3
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from pathlib import Path
from uuid import UUID

from .models import ChangeBatch, Mutation, MutationResult
from .ports import QueueFull
from .scheduling import (
    BlockedMutation,
    QueueItem,
    QueueSummary,
    SchedulingPolicy,
    classify,
    select_batch,
    stalled,
)

OUTBOX_SCHEMA_VERSION = 2

# Outbox statuses from which a mutation can never become applied.
_UNSATISFIABLE = frozenset({"conflict", "rejected", "cancelled"})

# Columns added to the 0.2.0 outbox by schema version 2, with their definitions.
_V2_COLUMNS = {
    "entity": "TEXT",
    "entity_id": "TEXT",
    "scope": "TEXT",
    "priority": "INTEGER NOT NULL DEFAULT 0",
    "not_before": "REAL NOT NULL DEFAULT 0",
    "enqueued_at": "REAL NOT NULL DEFAULT 0",
    "attempts": "INTEGER NOT NULL DEFAULT 0",
    "dispatch_count": "INTEGER NOT NULL DEFAULT 0",
    "last_dispatched_at": "REAL",
    "last_error": "TEXT",
}


class SQLiteStore:
    """Use one database per client and remote dataset; one sync worker per file.

    The outbox is scheduled, not only FIFO. ``pending()`` returns the mutations
    that are eligible now: causal order within a record, satisfied
    prerequisites, elapsed ``not_before`` times, and the optional ``policy``.
    With default enqueue options the order is exactly the enqueue order.
    """

    def __init__(
        self,
        path: str | Path,
        *,
        client_id: str,
        policy: SchedulingPolicy | None = None,
        max_pending: int | None = None,
        clock: Callable[[], float] = time.time,
    ):
        if max_pending is not None and max_pending < 1:
            raise ValueError("max_pending must be at least 1")
        self.db = sqlite3.connect(str(path))
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS outbox (
                position INTEGER PRIMARY KEY AUTOINCREMENT,
                mutation_id TEXT UNIQUE NOT NULL, body TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending', result TEXT
            );
            CREATE TABLE IF NOT EXISTS records (
                entity TEXT NOT NULL, entity_id TEXT NOT NULL,
                payload TEXT NOT NULL, version INTEGER NOT NULL,
                PRIMARY KEY(entity, entity_id)
            );
        """)
        with self.db:
            self.db.execute(
                "INSERT OR IGNORE INTO metadata VALUES ('client_id', ?)", (client_id,)
            )
        if self._get("client_id") != client_id:
            self.db.close()
            raise ValueError("Database belongs to a different client_id")
        self.client_id = client_id
        self.policy = policy or SchedulingPolicy()
        self.max_pending = max_pending
        self.clock = clock
        self._foreign_keys: dict[str, dict[str, str]] = {}
        try:
            self._migrate()
        except BaseException:
            self.db.close()
            raise

    def _migrate(self) -> None:
        """Upgrade a 0.2.0 outbox in one transaction.

        It also completes rows that 0.2.0 code wrote into an upgraded file,
        which lack the scheduling columns. With nothing to do it only reads.
        """
        version = int(self._get("outbox_schema", "1"))
        if version > OUTBOX_SCHEMA_VERSION:
            raise ValueError(
                "Database outbox was created by a newer SDK "
                f"(schema {version}; this SDK supports {OUTBOX_SCHEMA_VERSION})"
            )
        if version == OUTBOX_SCHEMA_VERSION and (
            self.db.execute("SELECT 1 FROM outbox WHERE entity IS NULL").fetchone()
            is None
        ):
            return
        self.db.execute("BEGIN IMMEDIATE")
        try:
            existing = {row[1] for row in self.db.execute("PRAGMA table_info(outbox)")}
            for column, definition in _V2_COLUMNS.items():
                if column not in existing:
                    self.db.execute(
                        f"ALTER TABLE outbox ADD COLUMN {column} {definition}"
                    )
            self.db.execute("""
                CREATE TABLE IF NOT EXISTS outbox_dependencies (
                    mutation_id TEXT NOT NULL,
                    depends_on TEXT NOT NULL,
                    PRIMARY KEY (mutation_id, depends_on)
                )
            """)
            self.db.execute(
                "CREATE INDEX IF NOT EXISTS outbox_dependencies_by_prerequisite "
                "ON outbox_dependencies (depends_on)"
            )
            self.db.execute(
                "CREATE INDEX IF NOT EXISTS outbox_by_status "
                "ON outbox (status, position)"
            )
            now = self.clock()
            rows = self.db.execute(
                "SELECT position, body FROM outbox WHERE entity IS NULL"
            ).fetchall()
            for position, body in rows:
                mutation = Mutation.model_validate_json(body)
                # 0.2.0 rows have no enqueue time; use now, not the epoch,
                # so aging does not jump them ahead of everything else.
                self.db.execute(
                    "UPDATE outbox SET entity=?, entity_id=?, scope=?, enqueued_at=? "
                    "WHERE position=?",
                    (
                        mutation.entity,
                        mutation.entity_id,
                        mutation.entity,
                        now,
                        position,
                    ),
                )
            self._set("outbox_schema", str(OUTBOX_SCHEMA_VERSION))
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def _get(self, key: str, default: str = "0") -> str:
        row = self.db.execute(
            "SELECT value FROM metadata WHERE key=?", (key,)
        ).fetchone()
        return row[0] if row else default

    def _set(self, key: str, value: str) -> None:
        self.db.execute("INSERT OR REPLACE INTO metadata VALUES (?, ?)", (key, value))

    @property
    def cursor(self) -> int:
        return int(self._get("cursor"))

    @property
    def retry_state(self) -> tuple[int, float]:
        return int(self._get("attempts")), float(self._get("retry_at"))

    def schedule_retry(self, attempts: int, retry_at: float) -> None:
        with self.db:
            self._set("attempts", str(attempts))
            self._set("retry_at", str(retry_at))

    def register_entity(self, *, name: str, foreign_keys: Mapping[str, str]) -> None:
        """Register scalar payload fields that reference another entity's ID."""
        if not name:
            raise ValueError("Entity name must be nonempty")
        normalized: dict[str, str] = {}
        for field, target in foreign_keys.items():
            entity, separator, target_field = target.rpartition(".")
            if not field or not entity or not separator or target_field not in {
                "id",
                "entity_id",
            }:
                raise ValueError(
                    "Foreign keys must map a payload field to '<entity>.id'"
                )
            normalized[field] = entity
        existing = self._foreign_keys.get(name)
        if existing is not None and existing != normalized:
            raise ValueError(f"Entity {name!r} is already registered differently")
        self._foreign_keys[name] = normalized

    def _infer_dependencies(self, mutation: Mutation) -> set[str]:
        inferred: set[str] = set()
        for field, entity in self._foreign_keys.get(mutation.entity, {}).items():
            value = mutation.payload.get(field)
            if value is None:
                continue
            entity_id = str(value)
            if self.db.execute(
                "SELECT 1 FROM records WHERE entity=? AND entity_id=?",
                (entity, entity_id),
            ).fetchone():
                continue
            rows = self.db.execute(
                "SELECT mutation_id, body FROM outbox WHERE entity=? AND entity_id=? "
                "AND status IN ('pending', 'quarantined') ORDER BY position",
                (entity, entity_id),
            )
            for mutation_id, body in rows:
                if Mutation.model_validate_json(body).operation == "create":
                    inferred.add(mutation_id)
                    break
        return inferred

    def enqueue(
        self,
        mutation: Mutation,
        *,
        depends_on: Iterable[UUID] = (),
        priority: int = 0,
        scope: str | None = None,
        not_before: float | None = None,
    ) -> None:
        """Commit a mutation and its scheduling options before returning.

        ``depends_on`` lists mutations that must be applied first; each must
        already be in this outbox, so dependency cycles cannot form.
        ``priority`` orders independent ready work (higher first). ``scope``
        groups work for ``SchedulingPolicy.max_per_scope`` and defaults to
        the entity name. ``not_before`` is a wall-clock time from the store's
        clock before which the mutation is not sent.

        Re-enqueuing an accepted mutation with identical content and options
        is a no-op, even when the outbox is full.
        """
        if mutation.client_id != self.client_id:
            raise ValueError("Mutation client_id does not match database")
        prerequisites = sorted({str(item) for item in depends_on})
        if str(mutation.mutation_id) in prerequisites:
            raise ValueError("A mutation cannot depend on itself")
        if isinstance(priority, bool) or not isinstance(priority, int):
            raise TypeError("priority must be an integer")
        scope = mutation.entity if scope is None else scope
        if not scope:
            raise ValueError("scope must be nonempty")
        not_before = 0.0 if not_before is None else float(not_before)
        if not math.isfinite(not_before):
            raise ValueError("not_before must be a finite timestamp")

        body = mutation.model_dump_json()
        mutation_id = str(mutation.mutation_id)
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            row = self.db.execute(
                "SELECT body, scope, priority, not_before FROM outbox "
                "WHERE mutation_id=?",
                (mutation_id,),
            ).fetchone()
            if row is not None:
                if row["body"] != body:
                    raise ValueError(
                        "Cannot reuse a mutation_id with different content"
                    )
                stored = sorted(
                    item[0]
                    for item in self.db.execute(
                        "SELECT depends_on FROM outbox_dependencies WHERE mutation_id=?",
                        (mutation_id,),
                    )
                )
                if (row["scope"], row["priority"], row["not_before"]) != (
                    scope,
                    priority,
                    not_before,
                ) or (
                    mutation.entity not in self._foreign_keys
                    and stored != prerequisites
                ) or not set(prerequisites).issubset(stored):
                    raise ValueError(
                        "Cannot reuse a mutation_id with different scheduling options"
                    )
                return

            prerequisites = sorted(
                set(prerequisites) | self._infer_dependencies(mutation)
            )

            for prerequisite in prerequisites:
                status = self.db.execute(
                    "SELECT status FROM outbox WHERE mutation_id=?", (prerequisite,)
                ).fetchone()
                if status is None:
                    raise ValueError(
                        f"Unknown prerequisite {prerequisite}; enqueue it first"
                    )
                if status[0] in _UNSATISFIABLE:
                    raise ValueError(
                        f"Prerequisite {prerequisite} is {status[0]} and will never "
                        "be applied"
                    )
            if self.max_pending is not None:
                unresolved = self.db.execute(
                    "SELECT COUNT(*) FROM outbox "
                    "WHERE status IN ('pending', 'quarantined')"
                ).fetchone()[0]
                if unresolved >= self.max_pending:
                    raise QueueFull(
                        f"Outbox holds {unresolved} unresolved mutations "
                        f"(limit {self.max_pending})"
                    )
            self.db.execute(
                "INSERT INTO outbox (mutation_id, body, entity, entity_id, scope, "
                "priority, not_before, enqueued_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    mutation_id,
                    body,
                    mutation.entity,
                    mutation.entity_id,
                    scope,
                    priority,
                    not_before,
                    self.clock(),
                ),
            )
            self.db.executemany(
                "INSERT INTO outbox_dependencies VALUES (?, ?)",
                [(mutation_id, prerequisite) for prerequisite in prerequisites],
            )

    def _load_pending(self) -> tuple[list[QueueItem], dict[UUID, str], set[UUID]]:
        """Return unresolved items, their bodies, and the applied prerequisites.

        Quarantined items are included because they still hold their record.
        """
        rows = self.db.execute(
            "SELECT position, mutation_id, body, entity, entity_id, scope, "
            "priority, not_before, enqueued_at, status FROM outbox "
            "WHERE status IN ('pending', 'quarantined') ORDER BY position"
        ).fetchall()
        dependencies: dict[UUID, set[UUID]] = {}
        applied: set[UUID] = set()
        for row in self.db.execute(
            "SELECT d.mutation_id, d.depends_on, p.status FROM outbox_dependencies d "
            "JOIN outbox m ON m.mutation_id = d.mutation_id "
            "JOIN outbox p ON p.mutation_id = d.depends_on "
            "WHERE m.status IN ('pending', 'quarantined')"
        ):
            prerequisite = UUID(row[1])
            dependencies.setdefault(UUID(row[0]), set()).add(prerequisite)
            if row[2] == "applied":
                applied.add(prerequisite)
        items: list[QueueItem] = []
        bodies: dict[UUID, str] = {}
        for row in rows:
            mutation_id = UUID(row["mutation_id"])
            bodies[mutation_id] = row["body"]
            items.append(
                QueueItem(
                    position=row["position"],
                    mutation_id=mutation_id,
                    domain=(row["entity"], row["entity_id"]),
                    scope=row["scope"],
                    priority=row["priority"],
                    not_before=row["not_before"],
                    enqueued_at=row["enqueued_at"],
                    depends_on=frozenset(dependencies.get(mutation_id, ())),
                    quarantined=row["status"] == "quarantined",
                )
            )
        return items, bodies, applied

    def pending(self, limit: int) -> list[Mutation]:
        """Return up to ``limit`` mutations that are eligible now, in send order."""
        items, bodies, applied = self._load_pending()
        if not items:
            return []
        selected = select_batch(
            items, now=self.clock(), limit=limit, applied=applied, policy=self.policy
        )
        return [
            Mutation.model_validate_json(bodies[item.mutation_id]) for item in selected
        ]

    def pending_count(self) -> int:
        """Count pending mutations, including deferred and blocked ones."""
        row = self.db.execute(
            "SELECT COUNT(*) FROM outbox WHERE status='pending'"
        ).fetchone()
        return int(row[0])

    def summary(self) -> QueueSummary:
        """Count outbox items by scheduling state."""
        items, _, applied = self._load_pending()
        states = classify(items, now=self.clock(), applied=applied)
        counts = dict.fromkeys(
            ("ready", "deferred", "blocked", "queued_behind", "quarantined"), 0
        )
        for state in states.values():
            counts[state] += 1
        held = stalled(items, applied=applied)
        dispatched = self.db.execute(
            "SELECT COUNT(*) FROM outbox WHERE status='pending' AND dispatch_count > 0"
        ).fetchone()[0]
        return QueueSummary(
            **counts,
            stalled=sum(
                item.mutation_id in held for item in items if not item.quarantined
            ),
            dispatched_unacknowledged=int(dispatched),
        )

    def blocked(self) -> list[BlockedMutation]:
        """List pending mutations whose prerequisites are not applied."""
        items, _, applied = self._load_pending()
        held = stalled(items, applied=applied)
        blocked: dict[UUID, dict[UUID, str]] = {}
        for row in self.db.execute(
            "SELECT d.mutation_id, d.depends_on, p.status FROM outbox_dependencies d "
            "JOIN outbox m ON m.mutation_id = d.mutation_id "
            "JOIN outbox p ON p.mutation_id = d.depends_on "
            "WHERE m.status = 'pending' AND p.status != 'applied' "
            "ORDER BY m.position, d.depends_on"
        ):
            blocked.setdefault(UUID(row[0]), {})[UUID(row[1])] = row[2]
        return [
            BlockedMutation(mutation_id, prerequisites, mutation_id in held)
            for mutation_id, prerequisites in blocked.items()
        ]

    def mark_dispatched(self, mutation_ids: Sequence[UUID]) -> None:
        """Record that these mutations are about to be sent (see DispatchTracking)."""
        now = self.clock()
        with self.db:
            self.db.executemany(
                "UPDATE outbox SET dispatch_count = dispatch_count + 1, "
                "last_dispatched_at = ? WHERE mutation_id = ? AND status = 'pending'",
                [(now, str(mutation_id)) for mutation_id in mutation_ids],
            )

    def defer(
        self, mutation_ids: Sequence[UUID], *, until: float, error: str | None = None
    ) -> int:
        """Hold pending mutations until ``until`` and count a per-item attempt.

        Use this for failures that belong to specific mutations rather than
        the connection. Later mutations for the same record wait too. Returns
        the number of mutations deferred.
        """
        if not math.isfinite(until):
            raise ValueError("until must be a finite timestamp")
        with self.db:
            cursor = self.db.executemany(
                "UPDATE outbox SET not_before = ?, attempts = attempts + 1, "
                "last_error = ? WHERE mutation_id = ? AND status = 'pending'",
                [(until, error, str(mutation_id)) for mutation_id in mutation_ids],
            )
        return cursor.rowcount

    def quarantine(self, mutation_id: UUID, *, reason: str) -> None:
        """Hold a pending mutation until it is released or cancelled.

        A quarantined mutation is kept, never sent, and still accepts a late
        result if an earlier attempt had committed. Mutations that depend on
        it, or follow it for the same record, wait.
        """
        if not reason:
            raise ValueError("A quarantine reason is required")
        self._transition(mutation_id, "pending", "quarantined", reason)

    def release(self, mutation_id: UUID) -> None:
        """Return a quarantined mutation to the schedule."""
        self._transition(mutation_id, "quarantined", "pending", None)

    def cancel(self, mutation_id: UUID) -> None:
        """Drop a mutation that was never sent.

        A mutation that was dispatched may already be committed, so it cannot
        be cancelled; resolve it by syncing or by a compensating mutation.
        Dependents of a cancelled mutation stay blocked.
        """
        with self.db:
            row = self.db.execute(
                "SELECT status, dispatch_count FROM outbox WHERE mutation_id=?",
                (str(mutation_id),),
            ).fetchone()
            if row is None:
                raise ValueError(f"Unknown mutation {mutation_id}")
            if row["status"] not in ("pending", "quarantined"):
                raise ValueError(
                    f"Mutation {mutation_id} is {row['status']} and cannot be cancelled"
                )
            if row["dispatch_count"]:
                raise ValueError(
                    f"Mutation {mutation_id} was dispatched and may have committed; "
                    "it cannot be cancelled"
                )
            self.db.execute(
                "UPDATE outbox SET status='cancelled' WHERE mutation_id=?",
                (str(mutation_id),),
            )

    def _transition(
        self, mutation_id: UUID, source: str, target: str, error: str | None
    ) -> None:
        with self.db:
            row = self.db.execute(
                "SELECT status FROM outbox WHERE mutation_id=?", (str(mutation_id),)
            ).fetchone()
            if row is None:
                raise ValueError(f"Unknown mutation {mutation_id}")
            if row["status"] != source:
                raise ValueError(
                    f"Mutation {mutation_id} is {row['status']}, not {source}"
                )
            self.db.execute(
                "UPDATE outbox SET status=?, last_error=? WHERE mutation_id=?",
                (target, error, str(mutation_id)),
            )

    def results(self) -> list[MutationResult]:
        rows = self.db.execute(
            "SELECT result FROM outbox WHERE result IS NOT NULL ORDER BY position"
        )
        return [MutationResult.model_validate_json(row[0]) for row in rows]

    def acknowledge(self, results: list[MutationResult]) -> None:
        """Persist gateway results; a result also settles a quarantined item."""
        with self.db:
            for result in results:
                self.db.execute(
                    "UPDATE outbox SET status=?, result=? WHERE mutation_id=? "
                    "AND status IN ('pending', 'quarantined')",
                    (result.status, result.model_dump_json(), str(result.mutation_id)),
                )

    def apply_page(self, page: ChangeBatch) -> None:
        """Validate progress, then commit the entire page and checkpoint atomically."""
        cursor = self.cursor
        for change in page.changes:
            if change.sequence <= cursor:
                raise ValueError("Change sequences must strictly increase")
            cursor = change.sequence
        if page.cursor != cursor or (page.has_more and not page.changes):
            raise ValueError("Invalid change feed checkpoint")
        with self.db:
            for change in page.changes:
                if change.operation == "delete":
                    self.db.execute(
                        "DELETE FROM records WHERE entity=? AND entity_id=?",
                        (change.entity, change.entity_id),
                    )
                else:
                    self.db.execute(
                        "INSERT OR REPLACE INTO records VALUES (?, ?, ?, ?)",
                        (
                            change.entity,
                            change.entity_id,
                            json.dumps(change.payload),
                            change.version,
                        ),
                    )
            self._set("cursor", str(page.cursor))

    def get_record(self, entity: str, entity_id: str) -> dict | None:
        row = self.db.execute(
            "SELECT payload, version FROM records WHERE entity=? AND entity_id=?",
            (entity, entity_id),
        ).fetchone()
        return {"payload": json.loads(row[0]), "version": row[1]} if row else None

    def close(self) -> None:
        self.db.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
