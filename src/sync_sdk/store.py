"""Durable local state. Transactions contain no network calls or await points."""

import asyncio
import hashlib
import json
import math
import os
import sqlite3
import sys
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from pathlib import Path
from threading import BoundedSemaphore
from typing import Literal
from uuid import UUID, uuid4

from .models import (
    ChangeBatch,
    Mutation,
    MutationHistory,
    MutationResult,
    SnapshotDescriptor,
    SnapshotPage,
    SnapshotRecord,
    snapshot_checksum,
)
from .ports import (
    QueueFull,
    RecoveryRequired,
    RecoveryState,
    RetryTiming,
    page_divergence,
)
from .scheduling import (
    BlockedMutation,
    MutationDiagnostic,
    QueueItem,
    QueueSummary,
    SchedulingPolicy,
    classify,
    effective_priorities,
    select_batch,
    stalled,
)

OUTBOX_SCHEMA_VERSION = 5
_RECOVERY_RECONCILIATION = "Recovery requires authoritative outcome reconciliation"
_OVERSIZED_UNSENT = "request_too_large: exceeds configured HTTP byte limit"
_MAX_SNAPSHOT_RECORDS = 100_000
_MAX_STAGED_SNAPSHOT_BYTES = 64 * 1024 * 1024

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


class StorageOwnershipError(RuntimeError):
    """Another SDK process owns this persistent client database."""


class _StoreOwnership:
    def __init__(self, database_path: Path):
        self.path = Path(f"{database_path}.owner.lock")
        self.file = os.fdopen(
            os.open(self.path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o600), "a+b"
        )
        try:
            if sys.platform == "win32":
                import msvcrt

                self.file.seek(0)
                if not self.file.read(1):
                    self.file.write(b"\0")
                    self.file.flush()
                self.file.seek(0)
                msvcrt.locking(self.file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(self.file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except (BlockingIOError, OSError) as error:
            self.file.close()
            raise StorageOwnershipError(
                f"SQLite client store is already owned: {database_path}"
            ) from error

    def close(self) -> None:
        if not self.file.closed:
            self.file.close()

    def __del__(self) -> None:
        self.close()


@dataclass(frozen=True)
class ForeignKey:
    """A registered relationship used for local dependency inference."""

    fields: tuple[str, ...]
    entity: str
    target_fields: tuple[str, ...] = ("id",)
    on_delete: Literal["restrict", "cascade", "set_null"] = "restrict"

    def __post_init__(self) -> None:
        if (
            not self.fields
            or len(self.fields) != len(self.target_fields)
            or not self.entity
            or any(not field for field in (*self.fields, *self.target_fields))
        ):
            raise ValueError(
                "Foreign keys require equally sized, nonempty source and target fields"
            )
        if self.on_delete not in {"restrict", "cascade", "set_null"}:
            raise ValueError("on_delete must be restrict, cascade, or set_null")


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
        tenant_id: str | None = None,
        policy: SchedulingPolicy | None = None,
        max_pending: int | None = None,
        clock: Callable[[], float] = time.time,
        _worker_enabled: bool = True,
        _enforce_ownership: bool = True,
    ):
        if max_pending is not None and max_pending < 1:
            raise ValueError("max_pending must be at least 1")
        raw_path = str(path)
        shared_memory = (
            raw_path.startswith("file:sync-sdk-") and "mode=memory" in raw_path
        )
        persistent_path = (
            Path(raw_path).expanduser().resolve()
            if raw_path != ":memory:" and not shared_memory
            else None
        )
        self._ownership = (
            _StoreOwnership(persistent_path)
            if persistent_path is not None and _enforce_ownership
            else None
        )
        self._connect_path = (
            f"file:sync-sdk-{uuid4()}?mode=memory&cache=shared"
            if raw_path == ":memory:"
            else str(persistent_path or raw_path)
        )
        self._connect_uri = raw_path == ":memory:" or shared_memory
        try:
            if persistent_path is not None:
                try:
                    fd = os.open(
                        persistent_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600
                    )
                except FileExistsError:
                    pass
                else:
                    os.close(fd)
            self.db = sqlite3.connect(self._connect_path, uri=self._connect_uri)
        except BaseException:
            if self._ownership is not None:
                self._ownership.close()
            raise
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
            if self._ownership is not None:
                self._ownership.close()
            raise ValueError("Database belongs to a different client_id")
        if tenant_id is not None:
            self.bind_tenant(tenant_id)
        self.client_id = client_id
        self.tenant_id = self._get("tenant_id", "") or None
        self.policy = policy or SchedulingPolicy()
        self.max_pending = max_pending
        self.clock = clock
        self._worker_enabled = _worker_enabled
        self._worker_store: SQLiteStore | None = None
        self._worker_slots = BoundedSemaphore(256)
        self._executor: ThreadPoolExecutor | None = None
        self._foreign_keys: dict[str, tuple[ForeignKey, ...]] = {}
        self._schema_versions: dict[str, int] = {}
        try:
            self._migrate()
            # An additive index also applies to existing stores with the current schema version.
            self.db.execute(
                "CREATE INDEX IF NOT EXISTS outbox_unresolved_by_record "
                "ON outbox (entity, entity_id) "
                "WHERE status IN ('pending', 'quarantined')"
            )
            self._load_schemas()
        except BaseException:
            self.db.close()
            if self._ownership is not None:
                self._ownership.close()
            raise
        if _worker_enabled:
            self._executor = ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="sync-sdk-sqlite"
            )

    def _run_worker(self, operation: str, args: tuple, kwargs: dict):
        if self._worker_store is None:
            self._worker_store = SQLiteStore(
                self._connect_path,
                client_id=self.client_id,
                tenant_id=self.tenant_id,
                policy=self.policy,
                max_pending=self.max_pending,
                clock=self.clock,
                _worker_enabled=False,
                _enforce_ownership=False,
            )
        if operation == "enqueue":
            self._worker_store._foreign_keys.clear()
            self._worker_store._schema_versions.clear()
            self._worker_store._load_schemas()
        target = getattr(self._worker_store, operation)
        return target(*args, **kwargs) if callable(target) else target

    async def run_async(
        self,
        operation: str,
        /,
        *args,
        _on_success: Callable[[], None] | None = None,
        **kwargs,
    ):
        """Run one complete store operation on the serialized worker connection."""
        if self._executor is None:
            if self._worker_enabled:
                raise RuntimeError("SQLite store is closed")
            result = getattr(self, operation)(*args, **kwargs)
            if _on_success is not None:
                _on_success()
            return result
        while not self._worker_slots.acquire(blocking=False):
            await asyncio.sleep(0.001)
        future = self._executor.submit(self._run_worker, operation, args, kwargs)

        def finished(completed):
            self._worker_slots.release()
            # A cancelled waiter can leave a successfully committed operation behind.
            if (
                _on_success is not None
                and not completed.cancelled()
                and completed.exception() is None
            ):
                _on_success()

        future.add_done_callback(finished)
        return await asyncio.shield(asyncio.wrap_future(future))

    def bind_tenant(self, tenant_id: str) -> None:
        """Permanently bind this local database to one authenticated tenant."""
        if not isinstance(tenant_id, str) or not tenant_id or "\x00" in tenant_id:
            raise ValueError("tenant_id must be a nonempty string without NUL bytes")
        with self.db:
            self.db.execute(
                "INSERT OR IGNORE INTO metadata VALUES ('tenant_id', ?)", (tenant_id,)
            )
        if self._get("tenant_id") != tenant_id:
            raise ValueError("Database belongs to a different tenant_id")
        self.tenant_id = tenant_id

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
        if (
            version == OUTBOX_SCHEMA_VERSION
            and self.db.execute("SELECT 1 FROM outbox WHERE entity IS NULL").fetchone()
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
            if "recovery_held" not in existing:
                self.db.execute(
                    "ALTER TABLE outbox ADD COLUMN recovery_held INTEGER NOT NULL DEFAULT 0"
                )
                self.db.execute(
                    "UPDATE outbox SET recovery_held=1 WHERE status='quarantined' AND ("
                    "last_error LIKE 'Recovery %' OR (dispatch_count > 0 AND EXISTS ("
                    "SELECT 1 FROM metadata WHERE key IN "
                    "('recovery_potential_data_loss', 'recovery_data_loss'))))"
                )
            self.db.execute("""
                CREATE TABLE IF NOT EXISTS outbox_dependencies (
                    mutation_id TEXT NOT NULL,
                    depends_on TEXT NOT NULL,
                    kind TEXT NOT NULL DEFAULT 'explicit',
                    PRIMARY KEY (mutation_id, depends_on)
                )
            """)
            dependency_columns = {
                row[1]
                for row in self.db.execute("PRAGMA table_info(outbox_dependencies)")
            }
            if "kind" not in dependency_columns:
                self.db.execute(
                    "ALTER TABLE outbox_dependencies "
                    "ADD COLUMN kind TEXT NOT NULL DEFAULT 'explicit'"
                )
            self.db.execute("""
                CREATE TABLE IF NOT EXISTS entity_schemas (
                    name TEXT PRIMARY KEY,
                    version INTEGER NOT NULL,
                    foreign_keys TEXT NOT NULL
                )
            """)
            self.db.execute("""
                CREATE TABLE IF NOT EXISTS snapshot_records (
                    entity TEXT NOT NULL,
                    entity_id TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    PRIMARY KEY(entity, entity_id)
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

    @property
    def retry_timing(self) -> RetryTiming | None:
        attempts, _ = self.retry_state
        delay = float(self._get("retry_delay"))
        scheduled_at = float(self._get("retry_scheduled_at"))
        if attempts < 1 or delay <= 0:
            return None
        return RetryTiming(attempts, scheduled_at, delay)

    def schedule_retry(
        self,
        attempts: int,
        retry_at: float,
        *,
        delay: float | None = None,
        scheduled_at: float | None = None,
    ) -> None:
        if attempts < 0 or retry_at < 0 or not math.isfinite(retry_at):
            raise ValueError("Retry state must be finite and non-negative")
        if delay is not None and (not math.isfinite(delay) or delay < 0):
            raise ValueError("Retry delay must be finite and non-negative")
        if scheduled_at is not None and not math.isfinite(scheduled_at):
            raise ValueError("Retry schedule time must be finite")
        with self.db:
            self._set("attempts", str(attempts))
            self._set("retry_at", str(retry_at))
            self._set(
                "retry_scheduled_at",
                str(
                    (self.clock() if scheduled_at is None else scheduled_at)
                    if attempts
                    else 0
                ),
            )
            self._set("retry_delay", str(delay or 0))

    def _load_schemas(self) -> None:
        for name, version, encoded in self.db.execute(
            "SELECT name, version, foreign_keys FROM entity_schemas"
        ):
            self._foreign_keys[name] = tuple(
                ForeignKey(
                    fields=tuple(item["fields"]),
                    entity=item["entity"],
                    target_fields=tuple(item["target_fields"]),
                    on_delete=item["on_delete"],
                )
                for item in json.loads(encoded)
            )
            self._schema_versions[name] = version

    @staticmethod
    def _normalize_entity_schema(
        name: str,
        foreign_keys: Mapping[str, str] | Sequence[ForeignKey],
        version: int,
    ) -> tuple[str, tuple[ForeignKey, ...], int, str]:
        if not name:
            raise ValueError("Entity name must be nonempty")
        if isinstance(version, bool) or not isinstance(version, int) or version < 1:
            raise ValueError("Schema version must be a positive integer")
        if isinstance(foreign_keys, Mapping):
            parsed: list[ForeignKey] = []
            for field, target in foreign_keys.items():
                entity, separator, target_field = target.rpartition(".")
                if (
                    not field
                    or not entity
                    or not separator
                    or target_field not in {"id", "entity_id"}
                ):
                    raise ValueError(
                        "Foreign keys must map a payload field to '<entity>.id'"
                    )
                parsed.append(ForeignKey((field,), entity, (target_field,)))
            normalized = tuple(parsed)
        else:
            normalized = tuple(foreign_keys)
            if not all(isinstance(item, ForeignKey) for item in normalized):
                raise TypeError("foreign_keys must contain ForeignKey values")
        if len({item.fields for item in normalized}) != len(normalized):
            raise ValueError(
                "An entity cannot register the same foreign-key fields twice"
            )
        encoded = json.dumps(
            [asdict(item) for item in normalized], sort_keys=True, separators=(",", ":")
        )
        return name, normalized, version, encoded

    def register_entities(
        self,
        entities: Iterable[tuple[str, Mapping[str, str] | Sequence[ForeignKey], int]],
    ) -> None:
        """Validate and persist a complete set of entity schemas atomically."""
        prepared = [self._normalize_entity_schema(*entity) for entity in entities]
        names = [name for name, _, _, _ in prepared]
        if len(set(names)) != len(names):
            raise ValueError("Entity names must be unique within a registration batch")
        if not prepared:
            return

        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            changed = []
            for name, normalized, version, encoded in prepared:
                row = self.db.execute(
                    "SELECT version, foreign_keys FROM entity_schemas WHERE name=?",
                    (name,),
                ).fetchone()
                if row is None:
                    changed.append((name, version, encoded))
                    continue
                existing = tuple(
                    ForeignKey(
                        fields=tuple(item["fields"]),
                        entity=item["entity"],
                        target_fields=tuple(item["target_fields"]),
                        on_delete=item["on_delete"],
                    )
                    for item in json.loads(row[1])
                )
                if existing == normalized and row[0] == version:
                    continue
                if version <= row[0]:
                    raise ValueError(
                        f"Entity {name!r} has schema version {row[0]}; "
                        "use a higher version for a migration"
                    )
                changed.append((name, version, encoded))
            self.db.executemany(
                "INSERT OR REPLACE INTO entity_schemas VALUES (?, ?, ?)", changed
            )

        for name, normalized, version, _ in prepared:
            self._foreign_keys[name] = normalized
            self._schema_versions[name] = version

    def register_entity(
        self,
        *,
        name: str,
        foreign_keys: Mapping[str, str] | Sequence[ForeignKey],
        version: int = 1,
    ) -> None:
        """Persist relationships; a higher version explicitly replaces a schema."""
        self.register_entities([(name, foreign_keys, version)])

    @staticmethod
    def _values(payload: Mapping, fields: Sequence[str]) -> tuple | None:
        values = tuple(payload.get(field) for field in fields)
        return None if any(value is None for value in values) else values

    @staticmethod
    def _target_values(mutation: Mutation, fields: Sequence[str]) -> tuple | None:
        if len(fields) == 1 and fields[0] in {"id", "entity_id"}:
            return (mutation.entity_id,)
        return SQLiteStore._values(mutation.payload, fields)

    @staticmethod
    def _reference_values(payload: Mapping, relation: ForeignKey) -> tuple | None:
        values = SQLiteStore._values(payload, relation.fields)
        if (
            values is not None
            and len(relation.target_fields) == 1
            and relation.target_fields[0] in {"id", "entity_id"}
        ):
            return (str(values[0]),)
        return values

    def _record_with_key(
        self, entity: str, fields: Sequence[str], values: tuple
    ) -> tuple[str, dict] | None:
        if len(fields) == 1 and fields[0] in {"id", "entity_id"}:
            row = self.db.execute(
                "SELECT entity_id, payload FROM records WHERE entity=? AND entity_id=?",
                (entity, str(values[0])),
            ).fetchone()
            return (row[0], json.loads(row[1])) if row else None
        for entity_id, payload in self.db.execute(
            "SELECT entity_id, payload FROM records WHERE entity=?", (entity,)
        ):
            decoded = json.loads(payload)
            if self._values(decoded, fields) == values:
                return entity_id, decoded
        return None

    def _pending_for_record(self, entity: str, entity_id: str):
        return self.db.execute(
            "SELECT mutation_id, body FROM outbox WHERE entity=? AND entity_id=? "
            "AND status IN ('pending', 'quarantined') ORDER BY position",
            (entity, entity_id),
        )

    def _forward_dependencies(self, mutation: Mutation) -> set[str]:
        inferred: set[str] = set()
        for relation in self._foreign_keys.get(mutation.entity, ()):
            values = self._reference_values(mutation.payload, relation)
            if values is None:
                continue
            local = self._record_with_key(
                relation.entity, relation.target_fields, values
            )
            by_id = relation.target_fields in (("id",), ("entity_id",))
            if by_id:
                candidates = self._pending_for_record(relation.entity, values[0])
            else:
                candidates = self.db.execute(
                    "SELECT mutation_id, body FROM outbox WHERE entity=? "
                    "AND status IN ('pending', 'quarantined') ORDER BY position",
                    (relation.entity,),
                )
            for mutation_id, body in candidates:
                target = Mutation.model_validate_json(body)
                target_values = self._target_values(target, relation.target_fields)
                same_record = local is not None and target.entity_id == local[0]
                if target.operation == "update" and not by_id:
                    current = self.get_record(relation.entity, target.entity_id)
                    if current is not None:
                        target_values = self._values(
                            {**current["payload"], **target.payload},
                            relation.target_fields,
                        )
                if target.operation == "delete" and (
                    target_values == values or same_record
                ):
                    raise ValueError(
                        f"{mutation.entity} references {relation.entity} "
                        f"{target.entity_id}, which has a pending deletion"
                    )
                if target.operation in {"create", "update"} and target_values == values:
                    if local is None:
                        inferred.add(mutation_id)
                    break
                if (
                    same_record
                    and target.operation == "update"
                    and target_values != values
                ):
                    raise ValueError(
                        f"{mutation.entity} references a key being changed by "
                        f"pending mutation {mutation_id}"
                    )
        return inferred

    def _reverse_delete_dependencies(self, mutation: Mutation) -> set[str]:
        if mutation.operation != "delete":
            return set()
        inferred: set[str] = set()
        local = self.get_record(mutation.entity, mutation.entity_id)
        parent_payload = {**(local or {}).get("payload", {}), **mutation.payload}
        for child_entity, relations in self._foreign_keys.items():
            for relation in relations:
                if (
                    relation.entity != mutation.entity
                    or relation.on_delete != "restrict"
                ):
                    continue
                parent_values = self._target_values(mutation, relation.target_fields)
                if parent_values is None:
                    parent_values = self._values(parent_payload, relation.target_fields)
                if parent_values is None:
                    continue
                child_ids = {
                    row[0]
                    for row in self.db.execute(
                        "SELECT entity_id FROM records WHERE entity=?", (child_entity,)
                    )
                }
                child_ids.update(
                    row[0]
                    for row in self.db.execute(
                        "SELECT DISTINCT entity_id FROM outbox WHERE entity=? "
                        "AND status IN ('pending', 'quarantined')",
                        (child_entity,),
                    )
                )
                for child_id in child_ids:
                    record = self.get_record(child_entity, child_id)
                    payload = (record or {}).get("payload")
                    cleanup: str | None = None
                    for mutation_id, body in self._pending_for_record(
                        child_entity, child_id
                    ):
                        child = Mutation.model_validate_json(body)
                        before = (
                            payload is not None
                            and self._reference_values(payload, relation)
                            == parent_values
                        )
                        if child.operation == "delete":
                            payload = None
                        elif child.operation == "create":
                            payload = child.payload
                        else:
                            payload = {**(payload or {}), **child.payload}
                        after = (
                            payload is not None
                            and self._reference_values(payload, relation)
                            == parent_values
                        )
                        if before and not after:
                            cleanup = mutation_id
                    if cleanup is not None:
                        inferred.add(cleanup)
        return inferred

    def _infer_dependencies(self, mutation: Mutation) -> set[str]:
        return self._forward_dependencies(mutation) | self._reverse_delete_dependencies(
            mutation
        )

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
        explicit = sorted({str(item) for item in depends_on})
        prerequisites = explicit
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
                stored_explicit = sorted(
                    item[0]
                    for item in self.db.execute(
                        "SELECT depends_on FROM outbox_dependencies "
                        "WHERE mutation_id=? AND kind='explicit'",
                        (mutation_id,),
                    )
                )
                if (row["scope"], row["priority"], row["not_before"]) != (
                    scope,
                    priority,
                    not_before,
                ) or stored_explicit != explicit:
                    raise ValueError(
                        "Cannot reuse a mutation_id with different scheduling options"
                    )
                return

            inferred = self._infer_dependencies(mutation) - set(explicit)
            prerequisites = sorted(set(explicit) | inferred)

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
                "INSERT INTO outbox_dependencies (mutation_id, depends_on, kind) "
                "VALUES (?, ?, ?)",
                [(mutation_id, prerequisite, "explicit") for prerequisite in explicit]
                + [
                    (mutation_id, prerequisite, "inferred")
                    for prerequisite in sorted(inferred)
                ],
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
        potential_loss = set(self.recovery_potential_data_loss)
        for row in self.db.execute(
            "SELECT d.mutation_id, d.depends_on, p.status FROM outbox_dependencies d "
            "JOIN outbox m ON m.mutation_id = d.mutation_id "
            "JOIN outbox p ON p.mutation_id = d.depends_on "
            "WHERE m.status IN ('pending', 'quarantined')"
        ):
            prerequisite = UUID(row[1])
            dependencies.setdefault(UUID(row[0]), set()).add(prerequisite)
            if row[2] == "applied" and row[1] not in potential_loss:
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

    def _sync_status(
        self,
    ) -> tuple[int, tuple[int, float], RecoveryState | None, RetryTiming | None]:
        return (
            self.pending_count(),
            self.retry_state,
            self.recovery_state,
            self.retry_timing,
        )

    def _prepare_dispatch(
        self,
        limit: int,
        fitting_prefix: Callable[[list[Mutation]], int] | None = None,
    ) -> tuple[list[Mutation], int, str | None, bool]:
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            batch = self.pending(limit)
            if not batch:
                return [], 0, None, False
            if fitting_prefix is not None:
                count = fitting_prefix(batch)
                if count == 0:
                    self._hold_oversized(batch[0].mutation_id, _OVERSIZED_UNSENT)
                    return [], 0, None, True
                batch = batch[:count]
            self._mark_dispatched([mutation.mutation_id for mutation in batch])
            return batch, self.cursor, self.epoch, False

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
        failures = self._failure_roots(items)
        dispatched = self.db.execute(
            "SELECT COUNT(*) FROM outbox WHERE status='pending' AND dispatch_count > 0"
        ).fetchone()[0]
        return QueueSummary(
            **counts,
            stalled=sum(
                item.mutation_id in held for item in items if not item.quarantined
            ),
            dependency_failed=sum(
                bool(failures.get(item.mutation_id))
                for item in items
                if not item.quarantined
            ),
            dispatched_unacknowledged=int(dispatched),
        )

    def storage_growth(self) -> dict[str, int]:
        """Return payload-free local retention counters; this never prunes data."""
        page_count = int(self.db.execute("PRAGMA page_count").fetchone()[0])
        page_size = int(self.db.execute("PRAGMA page_size").fetchone()[0])
        total, acknowledged = self.db.execute(
            "SELECT COUNT(*), COUNT(result) FROM outbox"
        ).fetchone()
        dependencies = self.db.execute(
            "SELECT COUNT(*) FROM outbox_dependencies"
        ).fetchone()[0]
        return {
            "database_bytes": page_count * page_size,
            "outbox_mutations": int(total),
            "acknowledged_mutations": int(acknowledged),
            "dependency_rows": int(dependencies),
        }

    def _failure_roots(
        self, items: Sequence[QueueItem]
    ) -> dict[UUID, dict[UUID, str | None]]:
        rows = self.db.execute(
            "SELECT mutation_id, status, result, last_error FROM outbox"
        ).fetchall()
        statuses = {UUID(row[0]): row[1] for row in rows}
        reasons: dict[UUID, str | None] = {}
        for row in rows:
            mutation_id = UUID(row[0])
            if row[2]:
                reasons[mutation_id] = MutationResult.model_validate_json(
                    row[2]
                ).message
            else:
                reasons[mutation_id] = row[3]
        predecessors = {item.mutation_id: set(item.depends_on) for item in items}
        previous: dict[tuple[str, str], UUID] = {}
        for item in sorted(items, key=lambda entry: entry.position):
            if item.domain in previous:
                predecessors[item.mutation_id].add(previous[item.domain])
            previous[item.domain] = item.mutation_id
        memo: dict[UUID, dict[UUID, str | None]] = {}

        def roots(mutation_id: UUID) -> dict[UUID, str | None]:
            if mutation_id in memo:
                return memo[mutation_id]
            found: dict[UUID, str | None] = {}
            for prerequisite in predecessors.get(mutation_id, ()):
                if statuses.get(prerequisite) in _UNSATISFIABLE:
                    found[prerequisite] = reasons.get(prerequisite)
                else:
                    found.update(roots(prerequisite))
            memo[mutation_id] = found
            return found

        for item in items:
            roots(item.mutation_id)
        return memo

    def blocked(self) -> list[BlockedMutation]:
        """List pending mutations whose prerequisites are not applied."""
        items, _, applied = self._load_pending()
        held = stalled(items, applied=applied)
        failures = self._failure_roots(items)
        blocked: dict[UUID, dict[UUID, str]] = {}
        potential_loss = set(self.recovery_potential_data_loss)
        for row in self.db.execute(
            "SELECT d.mutation_id, d.depends_on, p.status FROM outbox_dependencies d "
            "JOIN outbox m ON m.mutation_id = d.mutation_id "
            "JOIN outbox p ON p.mutation_id = d.depends_on "
            "WHERE m.status = 'pending' "
            "ORDER BY m.position, d.depends_on"
        ):
            if row[1] in potential_loss:
                blocked.setdefault(UUID(row[0]), {})[UUID(row[1])] = (
                    "recovery_unverified"
                )
            elif row[2] != "applied":
                blocked.setdefault(UUID(row[0]), {})[UUID(row[1])] = row[2]
        return [
            BlockedMutation(
                mutation_id,
                prerequisites,
                mutation_id in held,
                failures.get(mutation_id, {}),
            )
            for mutation_id, prerequisites in blocked.items()
        ]

    def diagnostics(self) -> list[MutationDiagnostic]:
        """Return payload-free scheduling and failure details for the outbox."""
        now = self.clock()
        items, _, applied = self._load_pending()
        states = classify(items, now=now, applied=applied)
        priorities = effective_priorities(items, now=now, policy=self.policy)
        failures = self._failure_roots(items)
        dependencies: dict[UUID, dict[str, set[UUID]]] = {}
        prerequisite_statuses: dict[UUID, dict[UUID, str]] = {}
        potential_loss = set(self.recovery_potential_data_loss)
        for row in self.db.execute(
            "SELECT d.mutation_id, d.depends_on, d.kind, p.status "
            "FROM outbox_dependencies d "
            "JOIN outbox p ON p.mutation_id=d.depends_on"
        ):
            mutation_id, prerequisite = UUID(row[0]), UUID(row[1])
            dependencies.setdefault(
                mutation_id, {"explicit": set(), "inferred": set()}
            )[row[2]].add(prerequisite)
            if row[1] in potential_loss:
                prerequisite_statuses.setdefault(mutation_id, {})[prerequisite] = (
                    "recovery_unverified"
                )
            elif row[3] != "applied":
                prerequisite_statuses.setdefault(mutation_id, {})[prerequisite] = row[3]
        result = []
        for row in self.db.execute(
            "SELECT mutation_id, entity, status, priority, attempts, dispatch_count, "
            "not_before, enqueued_at, last_error FROM outbox ORDER BY position"
        ):
            mutation_id = UUID(row[0])
            kinds = dependencies.get(
                mutation_id, {"explicit": set(), "inferred": set()}
            )
            result.append(
                MutationDiagnostic(
                    mutation_id=mutation_id,
                    status=row[2],
                    scheduling_state=(
                        "dependency_failed"
                        if failures.get(mutation_id)
                        else states.get(mutation_id, row[2])
                    ),
                    original_priority=row[3],
                    effective_priority=priorities.get(mutation_id, row[3]),
                    explicit_dependencies=frozenset(kinds["explicit"]),
                    inferred_dependencies=frozenset(kinds["inferred"]),
                    unresolved_prerequisites=prerequisite_statuses.get(mutation_id, {}),
                    dependency_failures=failures.get(mutation_id, {}),
                    attempts=row[4],
                    dispatch_count=row[5],
                    not_before=row[6],
                    enqueued_at=row[7],
                    waited_seconds=max(0.0, now - row[7]),
                    last_error=row[8],
                    schema_version=self._schema_versions.get(row[1]),
                )
            )
        return result

    def mark_dispatched(self, mutation_ids: Sequence[UUID]) -> None:
        """Record that these mutations are about to be sent (see DispatchTracking)."""
        with self.db:
            self._mark_dispatched(mutation_ids)

    def _mark_dispatched(self, mutation_ids: Sequence[UUID]) -> None:
        now = self.clock()
        self.db.executemany(
            "UPDATE outbox SET dispatch_count = dispatch_count + 1, "
            "last_dispatched_at = ? WHERE mutation_id = ? AND status = 'pending'",
            [(now, str(mutation_id)) for mutation_id in mutation_ids],
        )

    def _hold_oversized(self, mutation_id: UUID, reason: str) -> None:
        self.db.execute(
            "UPDATE outbox SET status='quarantined', last_error=? "
            "WHERE mutation_id=? AND status='pending'",
            (reason, str(mutation_id)),
        )

    def _hold_rejected_dispatch(self, mutation_id: UUID) -> None:
        with self.db:
            # Preserve any earlier dispatch uncertainty, including across restart.
            self._hold_oversized(
                mutation_id, "request_too_large: gateway returned HTTP 413"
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
            self.db.execute("BEGIN IMMEDIATE")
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
            self.db.execute("BEGIN IMMEDIATE")
            row = self.db.execute(
                "SELECT status, recovery_held FROM outbox WHERE mutation_id=?",
                (str(mutation_id),),
            ).fetchone()
            if row is None:
                raise ValueError(f"Unknown mutation {mutation_id}")
            if row["status"] != source:
                raise ValueError(
                    f"Mutation {mutation_id} is {row['status']}, not {source}"
                )
            if target == "pending" and row["recovery_held"]:
                raise ValueError(
                    "A recovery-held mutation cannot be released for replay"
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
                self._acknowledge_result(result)

    def _acknowledge_result(self, result: MutationResult) -> None:
        self.db.execute(
            "UPDATE outbox SET status=?, result=? WHERE mutation_id=? "
            "AND status IN ('pending', 'quarantined')",
            (result.status, result.model_dump_json(), str(result.mutation_id)),
        )

    @property
    def epoch(self) -> str | None:
        """The gateway database epoch this client syncs with; ``None`` until known.

        It is saved with the first page from an epoch-aware gateway, in the
        same transaction as that page's changes and cursor, and never changes
        afterwards.
        """
        return self._get("epoch", "") or None

    @property
    def recovery_state(self) -> RecoveryState | None:
        """The persisted divergence that stopped sync, or ``None``."""
        raw = self._get("recovery", "")
        return RecoveryState(**json.loads(raw)) if raw else None

    def require_recovery(self, error: RecoveryRequired) -> RecoveryState:
        """Persist that sync must stop until this client is recovered.

        The first detection is kept; later ones return it unchanged. Pending
        and quarantined mutations, local records, and the cursor are not
        touched, and ``enqueue()`` keeps working.
        """
        with self.db:
            existing = self.recovery_state
            if existing is not None:
                return existing
            state = RecoveryState.from_error(error, detected_at=self.clock())
            self._set("recovery", json.dumps(asdict(state)))
        return state

    def uncertain_mutations(self, limit: int) -> list[Mutation]:
        """Return transmitted mutations held for authoritative reconciliation."""
        if not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        rows = self.db.execute(
            "SELECT body FROM outbox WHERE status='quarantined' "
            "AND dispatch_count > 0 AND result IS NULL ORDER BY position LIMIT ?",
            (limit,),
        )
        return [Mutation.model_validate_json(row[0]) for row in rows]

    def reconcile_mutation(self, mutation: Mutation, history: MutationHistory) -> bool:
        """Settle one uncertain write only when its current-epoch effect is proven."""
        row = self.db.execute(
            "SELECT body, status FROM outbox WHERE mutation_id=?",
            (str(mutation.mutation_id),),
        ).fetchone()
        if row is None or row[0] != mutation.model_dump_json():
            raise ValueError("Mutation is not present with the original content")
        if row[1] != "quarantined":
            return False
        if history.state != "verified_result" or history.result is None:
            if history.state == "identity_conflict":
                with self.db:
                    self.db.execute(
                        "UPDATE outbox SET last_error=? WHERE mutation_id=?",
                        (
                            "Authoritative mutation identity conflict",
                            str(mutation.mutation_id),
                        ),
                    )
            return False
        if history.epoch != self.epoch:
            return False
        result = history.result
        if result.mutation_id != mutation.mutation_id:
            raise ValueError("History result names another mutation")
        if result.status == "applied":
            current = self.get_record(mutation.entity, mutation.entity_id)
            effect_present = (
                current is None
                if mutation.operation == "delete"
                else current is not None
                and result.server_version is not None
                and current["version"] >= result.server_version
            )
            if not effect_present:
                lost = set(self.recovery_potential_data_loss)
                lost.add(str(mutation.mutation_id))
                with self.db:
                    self._set("recovery_potential_data_loss", json.dumps(sorted(lost)))
                    self.db.execute(
                        "UPDATE outbox SET last_error=? WHERE mutation_id=?",
                        (
                            "Authoritative result exists but its effect is absent",
                            str(mutation.mutation_id),
                        ),
                    )
                return False
        with self.db:
            self._acknowledge_result(result)
            potential_loss = set(self.recovery_potential_data_loss)
            if str(mutation.mutation_id) in potential_loss:
                potential_loss.remove(str(mutation.mutation_id))
                self._set(
                    "recovery_potential_data_loss", json.dumps(sorted(potential_loss))
                )
        return True

    @property
    def recovery_potential_data_loss(self) -> tuple[str, ...]:
        """Latest acknowledged writes whose snapshot effects need investigation."""
        raw = self._get("recovery_potential_data_loss", "") or self._get(
            "recovery_data_loss", ""
        )
        return tuple(json.loads(raw)) if raw else ()

    @property
    def recovery_data_loss(self) -> tuple[str, ...]:
        """Backward-compatible alias for potential, not proven, data loss."""
        return self.recovery_potential_data_loss

    def begin_snapshot(
        self, descriptor: SnapshotDescriptor, projection: str
    ) -> tuple[str | None, int, bool]:
        """Start or restart crash-safe staging without changing readable records."""
        if self.recovery_state is None:
            raise ValueError("Snapshot recovery requires a persisted recovery state")
        if descriptor.projection != projection:
            raise ValueError("Snapshot projection does not match this client")
        if descriptor.record_count > _MAX_SNAPSHOT_RECORDS:
            raise ValueError("Snapshot exceeds the local record limit")
        if (
            self.partition_id is not None
            and descriptor.partition_id != self.partition_id
        ):
            raise ValueError("Snapshot partition does not match this local database")
        if (descriptor.partition_id is None) != (descriptor.layout_version is None):
            raise ValueError("Snapshot partition and layout must be provided together")
        encoded = descriptor.model_dump_json()
        with self.db:
            if self._get("snapshot_descriptor", "") == encoded:
                progress = json.loads(self._get("snapshot_progress", "{}"))
                count = int(
                    self.db.execute("SELECT COUNT(*) FROM snapshot_records").fetchone()[
                        0
                    ]
                )
                if "bytes" not in progress:
                    progress["bytes"] = sum(
                        len(
                            SnapshotRecord(
                                entity=entity,
                                entity_id=entity_id,
                                payload=json.loads(payload),
                                version=version,
                            )
                            .model_dump_json()
                            .encode()
                        )
                        for entity, entity_id, payload, version in self.db.execute(
                            "SELECT entity, entity_id, payload, version FROM snapshot_records"
                        )
                    )
                    self._set("snapshot_progress", json.dumps(progress))
                if progress["bytes"] > _MAX_STAGED_SNAPSHOT_BYTES:
                    raise ValueError("Snapshot exceeds the local staging byte limit")
                return progress.get("token"), count, bool(progress.get("complete"))
            self.db.execute("DELETE FROM snapshot_records")
            self._set("snapshot_descriptor", encoded)
            self._set(
                "snapshot_progress",
                json.dumps(
                    {"token": None, "complete": False, "last_key": None, "bytes": 0}
                ),
            )
        return None, 0, False

    def apply_snapshot_page(self, page: SnapshotPage) -> None:
        """Verify and atomically stage one page; duplicate records must be identical."""
        raw_descriptor = self._get("snapshot_descriptor", "")
        if not raw_descriptor:
            raise ValueError("No snapshot recovery is in progress")
        descriptor = SnapshotDescriptor.model_validate_json(raw_descriptor)
        progress = json.loads(self._get("snapshot_progress", "{}"))
        if descriptor.snapshot_id != page.snapshot_id:
            raise ValueError("Snapshot page belongs to another session")
        if progress.get("complete") or page.page_token != progress.get("token"):
            raise ValueError("Snapshot page token is not the expected token")
        staged_bytes = progress["bytes"] + sum(
            len(record.model_dump_json().encode()) for record in page.records
        )
        if staged_bytes > _MAX_STAGED_SNAPSHOT_BYTES:
            raise ValueError("Snapshot exceeds the local staging byte limit")
        if snapshot_checksum(page.records) != page.checksum:
            raise ValueError("Snapshot page checksum does not match its records")
        last_key = tuple(progress["last_key"]) if progress.get("last_key") else None
        with self.db:
            for record in page.records:
                key = (record.entity, record.entity_id)
                if last_key is not None and key <= last_key:
                    raise ValueError("Snapshot records must be globally key ordered")
                encoded = json.dumps(
                    record.payload,
                    allow_nan=False,
                    ensure_ascii=False,
                    separators=(",", ":"),
                    sort_keys=True,
                )
                existing = self.db.execute(
                    "SELECT payload, version FROM snapshot_records "
                    "WHERE entity=? AND entity_id=?",
                    key,
                ).fetchone()
                if existing is not None and tuple(existing) != (
                    encoded,
                    record.version,
                ):
                    raise ValueError(
                        "Snapshot repeated a record with different content"
                    )
                self.db.execute(
                    "INSERT OR IGNORE INTO snapshot_records VALUES (?, ?, ?, ?)",
                    (*key, encoded, record.version),
                )
                last_key = key
            self._set(
                "snapshot_progress",
                json.dumps(
                    {
                        "token": page.next_page_token,
                        "complete": page.next_page_token is None,
                        "last_key": last_key,
                        "bytes": staged_bytes,
                    }
                ),
            )

    def _snapshot_manifest(self) -> tuple[int, str]:
        digest = hashlib.sha256()
        digest.update(b"[")
        count = 0
        for entity, entity_id, payload, version in self.db.execute(
            "SELECT entity, entity_id, payload, version FROM snapshot_records "
            "ORDER BY entity, entity_id"
        ):
            if count:
                digest.update(b",")
            record = SnapshotRecord(
                entity=entity,
                entity_id=entity_id,
                payload=json.loads(payload),
                version=version,
            )
            digest.update(
                json.dumps(
                    record.model_dump(mode="json"),
                    allow_nan=False,
                    ensure_ascii=False,
                    separators=(",", ":"),
                    sort_keys=True,
                ).encode()
            )
            count += 1
        digest.update(b"]")
        return count, digest.hexdigest()

    def _revalidate_recovered_mutation(
        self, mutation: Mutation, exists: bool, version: int | None
    ) -> str | None:
        if mutation.operation == "create" and exists:
            return "Recovery conflict: record already exists"
        if mutation.operation in {"update", "delete"} and not exists:
            return "Recovery conflict: record no longer exists"
        if (
            version is not None
            and mutation.base_version is not None
            and version != mutation.base_version
        ):
            return "Recovery conflict: record version changed"
        return None

    def promote_snapshot(self, descriptor: SnapshotDescriptor) -> None:
        """Install a verified snapshot and safely classify queued work atomically."""
        stored = self._get("snapshot_descriptor", "")
        progress = json.loads(self._get("snapshot_progress", "{}"))
        if not stored or SnapshotDescriptor.model_validate_json(stored) != descriptor:
            raise ValueError("Snapshot descriptor does not match staged recovery")
        if not progress.get("complete"):
            raise ValueError("Snapshot staging is incomplete")
        count, checksum = self._snapshot_manifest()
        if (count, checksum) != (descriptor.record_count, descriptor.checksum):
            raise ValueError("Snapshot manifest does not match staged records")

        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            self.db.execute("DELETE FROM records")
            self.db.execute(
                "INSERT INTO records SELECT entity, entity_id, payload, version "
                "FROM snapshot_records"
            )
            self.db.execute(
                "UPDATE outbox SET status='quarantined', recovery_held=1, "
                "last_error=? WHERE status IN ('pending', 'quarantined') "
                "AND dispatch_count > 0 AND result IS NULL",
                (_RECOVERY_RECONCILIATION,),
            )
            pending = self.db.execute(
                "SELECT mutation_id, body FROM outbox WHERE dispatch_count=0 "
                "AND (status='pending' OR (status='quarantined' AND last_error=?)) "
                "ORDER BY position",
                (_OVERSIZED_UNSENT,),
            ).fetchall()
            projected: dict[tuple[str, str], tuple[bool, int | None]] = {}
            for mutation_id, body in pending:
                self.db.execute(
                    "DELETE FROM outbox_dependencies WHERE mutation_id=? "
                    "AND kind='inferred'",
                    (mutation_id,),
                )
                mutation = Mutation.model_validate_json(body)
                key = (mutation.entity, mutation.entity_id)
                if key not in projected:
                    record = self.get_record(*key)
                    projected[key] = (
                        (True, record["version"]) if record else (False, None)
                    )
                exists, version = projected[key]
                error = self._revalidate_recovered_mutation(mutation, exists, version)
                try:
                    inferred = () if error else self._infer_dependencies(mutation)
                except ValueError as conflict:
                    error, inferred = str(conflict), ()
                if error:
                    self.db.execute(
                        "UPDATE outbox SET status='quarantined', recovery_held=1, last_error=? "
                        "WHERE mutation_id=?",
                        (error, mutation_id),
                    )
                    continue
                # Snapshots omit delete tombstones, so some versions remain unknown.
                known_version = (
                    version if version is not None else mutation.base_version
                )
                projected[key] = (
                    mutation.operation != "delete",
                    known_version + 1 if known_version is not None else None,
                )
                self.db.executemany(
                    "INSERT OR IGNORE INTO outbox_dependencies "
                    "(mutation_id, depends_on, kind) VALUES (?, ?, 'inferred')",
                    [(mutation_id, prerequisite) for prerequisite in inferred],
                )

            latest: dict[tuple[str, str], tuple[str, str, str]] = {}
            for mutation_id, body, result_json in self.db.execute(
                "SELECT mutation_id, body, result FROM outbox "
                "WHERE status='applied' ORDER BY position"
            ):
                mutation = Mutation.model_validate_json(body)
                latest[(mutation.entity, mutation.entity_id)] = (
                    mutation_id,
                    body,
                    result_json,
                )
            potential_loss = set(self.recovery_potential_data_loss)
            for mutation_id, body, result_json in latest.values():
                mutation = Mutation.model_validate_json(body)
                result = MutationResult.model_validate_json(result_json)
                current = self.get_record(mutation.entity, mutation.entity_id)
                if (
                    (mutation.operation == "delete" and current is not None)
                    or (mutation.operation != "delete" and current is None)
                    or (
                        current is not None
                        and result.server_version is not None
                        and current["version"] < result.server_version
                    )
                ):
                    potential_loss.add(mutation_id)
            self._set(
                "recovery_potential_data_loss",
                json.dumps(sorted(potential_loss)) if potential_loss else "",
            )
            self.db.execute("DELETE FROM metadata WHERE key='recovery_data_loss'")
            self._set("epoch", descriptor.epoch)
            self._set("cursor", str(descriptor.high_water))
            if descriptor.partition_id is not None:
                self._set("partition_id", descriptor.partition_id)
                self._set("layout_version", str(descriptor.layout_version))
            self.db.execute("DELETE FROM metadata WHERE key='recovery'")
            self.db.execute(
                "DELETE FROM metadata WHERE key IN "
                "('snapshot_descriptor', 'snapshot_progress')"
            )
            self.db.execute("DELETE FROM snapshot_records")

    @property
    def partition_id(self) -> str | None:
        """The gateway partition this database's data belongs to; ``None`` if
        unpartitioned or not yet known. Saved with the first page from a
        partitioned gateway, atomically with it, and never changed: data and
        pending mutations of one tenant never silently mix with another's.
        """
        return self._get("partition_id", "") or None

    @property
    def layout_version(self) -> int | None:
        """The partition layout version saved with ``partition_id``."""
        value = self._get("layout_version", "")
        return int(value) if value else None

    def apply_page(self, page: ChangeBatch) -> None:
        """Validate a pulled page, then commit it, the cursor, and the epoch atomically.

        A page from a different history (another epoch, a withdrawn epoch, or
        a high-water mark below the saved cursor) or another partition scope
        persists ``RecoveryRequired`` and raises it without applying anything.
        The cursor is never reset.
        """
        state = self.recovery_state
        if state is not None:
            raise state.error()
        cursor = self.cursor
        divergence = page_divergence(
            page,
            epoch=self.epoch,
            cursor=cursor,
            partition_id=self.partition_id,
            layout_version=self.layout_version,
        )
        if divergence is not None:
            self.require_recovery(divergence)
            raise divergence
        adopt_epoch = page.epoch is not None and self.epoch is None
        adopt_scope = page.partition_id is not None and self.partition_id is None
        if adopt_scope and page.layout_version is None:
            raise ValueError("A partitioned page must carry its layout version")
        for change in page.changes:
            if change.sequence <= cursor:
                raise ValueError("Change sequences must strictly increase")
            cursor = change.sequence
        if (
            page.cursor != cursor
            or (page.has_more and not page.changes)
            or (page.high_water is not None and page.cursor > page.high_water)
        ):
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
            if adopt_epoch:
                assert page.epoch is not None
                self._set("epoch", page.epoch)
            if adopt_scope:
                assert page.partition_id is not None
                self._set("partition_id", page.partition_id)
                self._set("layout_version", str(page.layout_version))

    def get_record(self, entity: str, entity_id: str) -> dict | None:
        row = self.db.execute(
            "SELECT payload, version FROM records WHERE entity=? AND entity_id=?",
            (entity, entity_id),
        ).fetchone()
        return {"payload": json.loads(row[0]), "version": row[1]} if row else None

    def close(self) -> None:
        if self._executor is not None:
            if self._worker_store is not None:
                self._executor.submit(self._worker_store.close).result()
            self._executor.shutdown(wait=True)
            self._executor = None
        self.db.close()
        if self._ownership is not None:
            self._ownership.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
