"""Durable local state. Transactions contain no network calls or await points."""

import asyncio
import hashlib
import json
import math
import os
import sqlite3
import sys
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from pathlib import Path
from threading import BoundedSemaphore
from typing import Literal, NamedTuple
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
    DiagnosticPage,
    MutationDiagnostic,
    QueueItem,
    QueueSummary,
    SchedulingPolicy,
    classify,
    effective_priorities,
    select_batch,
    stalled,
)

OUTBOX_SCHEMA_VERSION = 6
_RECOVERY_RECONCILIATION = "Recovery requires authoritative outcome reconciliation"
_RECOVERY_ORDERING = "recovery_dependency_order: prerequisite follows the mutation"
_OVERSIZED_UNSENT = "request_too_large: exceeds configured HTTP byte limit"
_MAX_SNAPSHOT_RECORDS = 100_000
_MAX_STAGED_SNAPSHOT_BYTES = 64 * 1024 * 1024
_MAX_DIAGNOSTIC_ROWS = 2048
_MAX_DIAGNOSTIC_EDGES = 4096
_MAX_DIAGNOSTIC_CAUSES = 16
_MAX_DIAGNOSTIC_BYTES = 1024 * 1024

# Outbox statuses from which a mutation can never become applied.
_UNSATISFIABLE = frozenset({"conflict", "rejected", "cancelled"})
_COMPACTABLE_STATUSES = frozenset({"applied", "conflict", "rejected"})
_VALID_COMPACTED_OPERATIONS = frozenset({"create", "update", "delete"})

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


class OutboxIntegrityError(ValueError):
    """Outbox row state or compaction summary violates storage invariants."""


class OutboxDependencyError(OutboxIntegrityError):
    """An outbox dependency is missing or violates causal queue order."""

    code = "outbox_dependency_integrity"


class CompactionResult(NamedTuple):
    """Result of one bounded ``SQLiteStore.compact_acknowledged`` sweep."""

    rows_examined: int
    rows_compacted: int
    last_examined_position: int


def _verify_compaction_candidate(
    row: sqlite3.Row, potential_loss: set[str]
) -> tuple[bytes, str] | None:
    raw_body, raw_result = row["body"], row["result"]
    if not isinstance(raw_body, str) or not isinstance(raw_result, str):
        return None
    try:
        parsed_result = MutationResult.model_validate_json(raw_result)
    except ValueError:
        return None
    if (
        str(parsed_result.mutation_id) != row["mutation_id"]
        or parsed_result.status != row["status"]
    ):
        return None
    if row["status"] == "applied" and (
        parsed_result.server_version is None or row["mutation_id"] in potential_loss
    ):
        return None
    try:
        mutation = Mutation.model_validate_json(raw_body)
    except ValueError:
        return None
    if str(mutation.mutation_id) != row["mutation_id"] or (
        mutation.entity,
        mutation.entity_id,
    ) != (row["entity"], row["entity_id"]):
        return None
    return hashlib.sha256(raw_body.encode("utf-8")).digest(), mutation.operation


def _is_compacted_row(row: sqlite3.Row) -> bool:
    """Validate an outbox row's body and compaction summary columns."""
    mutation_id = row["mutation_id"]
    body = row["body"]
    compacted_body_sha256 = row["compacted_body_sha256"]
    compacted_operation = row["compacted_operation"]
    has_sha = compacted_body_sha256 is not None
    has_op = compacted_operation is not None
    if has_sha != has_op:
        raise OutboxIntegrityError(
            f"Outbox row {mutation_id} has a partial compaction summary"
        )
    if has_sha:
        if (
            not isinstance(compacted_body_sha256, (bytes, bytearray))
            or len(compacted_body_sha256) != 32
        ):
            raise OutboxIntegrityError(
                f"Outbox row {mutation_id} has invalid compacted_body_sha256"
            )
        if compacted_operation not in _VALID_COMPACTED_OPERATIONS:
            raise OutboxIntegrityError(
                f"Outbox row {mutation_id} has invalid compacted_operation: "
                f"{compacted_operation!r}"
            )
        if body != "":
            raise OutboxIntegrityError(
                f"Outbox row {mutation_id} has both a non-empty body and a "
                "compaction summary"
            )
        return True
    if not isinstance(body, str) or not body:
        raise OutboxIntegrityError(
            f"Outbox row {mutation_id} has an empty body without a compaction summary"
        )
    return False


def _require_unresolved_body(row: sqlite3.Row) -> str:
    """Return the full JSON body for an unresolved row or raise an integrity error."""
    if _is_compacted_row(row):
        raise OutboxIntegrityError(
            f"Unresolved outbox row {row['mutation_id']} cannot be compacted"
        )
    return row["body"]


def _matches_outbox_content(row: sqlite3.Row, mutation: Mutation, body: str) -> bool:
    if not _is_compacted_row(row):
        return row["body"] == body
    if row["status"] not in _COMPACTABLE_STATUSES:
        raise OutboxIntegrityError(
            f"Outbox row {row['mutation_id']} cannot be compacted in state {row['status']}"
        )
    if row["compacted_body_sha256"] != hashlib.sha256(body.encode("utf-8")).digest():
        return False
    if row["compacted_operation"] != mutation.operation:
        raise OutboxIntegrityError(
            f"Outbox row {row['mutation_id']} has compacted_operation "
            "inconsistent with compacted_body_sha256"
        )
    return True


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
            if "compacted_body_sha256" not in existing:
                self.db.execute(
                    "ALTER TABLE outbox ADD COLUMN compacted_body_sha256 BLOB"
                )
            if "compacted_operation" not in existing:
                self.db.execute(
                    "ALTER TABLE outbox ADD COLUMN compacted_operation TEXT"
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
                "SELECT position, mutation_id, body, compacted_body_sha256, "
                "compacted_operation FROM outbox WHERE entity IS NULL"
            ).fetchall()
            for row in rows:
                mutation = Mutation.model_validate_json(_require_unresolved_body(row))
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
                        row["position"],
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

    def _pending_mutations(
        self, entity: str, entity_id: str | None = None
    ) -> Iterator[tuple[str, Mutation]]:
        record_filter = " AND entity_id=?" if entity_id is not None else ""
        params = (entity, entity_id) if entity_id is not None else (entity,)
        rows = self.db.execute(
            "SELECT mutation_id, body, compacted_body_sha256, compacted_operation "
            f"FROM outbox WHERE entity=?{record_filter} "
            "AND status IN ('pending', 'quarantined') ORDER BY position",
            params,
        )
        for row in rows:
            yield (
                row["mutation_id"],
                Mutation.model_validate_json(_require_unresolved_body(row)),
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
            for mutation_id, target in self._pending_mutations(
                relation.entity, values[0] if by_id else None
            ):
                if target.mutation_id == mutation.mutation_id:
                    continue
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
                    for mutation_id, child in self._pending_mutations(
                        child_entity, child_id
                    ):
                        if child.mutation_id == mutation.mutation_id:
                            continue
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
                "SELECT mutation_id, status, body, compacted_body_sha256, compacted_operation, "
                "scope, priority, not_before FROM outbox WHERE mutation_id=?",
                (mutation_id,),
            ).fetchone()
            if row is not None:
                if not _matches_outbox_content(row, mutation, body):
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

    def _load_pending(self) -> tuple[list[QueueItem], set[UUID]]:
        """Return scheduling metadata and the applied prerequisites.

        Quarantined items are included because they still hold their record.
        """
        rows = self.db.execute(
            "SELECT position, mutation_id, entity, entity_id, scope, "
            "priority, not_before, enqueued_at, status, typeof(body) AS body_type, "
            "compacted_body_sha256 IS NOT NULL OR compacted_operation IS NOT NULL "
            "AS has_summary FROM outbox "
            "WHERE status IN ('pending', 'quarantined') ORDER BY position"
        ).fetchall()
        dependencies: dict[UUID, set[UUID]] = {}
        applied: set[UUID] = set()
        potential_loss = set(self.recovery_potential_data_loss)
        # Short-circuit SQLite's outbox-first join when there are no edges.
        for mutation, prerequisite, status, earlier, kind in self.db.execute(
            "SELECT d.mutation_id, d.depends_on, p.status, p.position < m.position, d.kind "
            "FROM outbox_dependencies d "
            "JOIN outbox m ON m.mutation_id = d.mutation_id "
            "LEFT JOIN outbox p ON p.mutation_id = d.depends_on "
            "WHERE m.status IN ('pending', 'quarantined') "
            "AND EXISTS (SELECT 1 FROM outbox_dependencies)"
        ):
            # Every edge, including implicit same-record order, points backward.
            # This also rules out cycles without traversing untrusted graph data.
            if not earlier:
                raise OutboxDependencyError(
                    "Outbox dependency must name an earlier row"
                )
            if kind not in ("explicit", "inferred"):
                raise OutboxDependencyError("Outbox dependency has an invalid kind")
            prerequisite_id = UUID(prerequisite)
            dependencies.setdefault(UUID(mutation), set()).add(prerequisite_id)
            if status == "applied" and prerequisite not in potential_loss:
                applied.add(prerequisite_id)
        items: list[QueueItem] = []
        for row in rows:
            if row["has_summary"] or row["body_type"] != "text":
                raise OutboxIntegrityError(
                    "Unresolved outbox row has invalid body metadata"
                )
            items.append(self._queue_item(row, dependencies))
        return items, applied

    @staticmethod
    def _queue_item(
        row: sqlite3.Row, dependencies: Mapping[UUID, set[UUID]]
    ) -> QueueItem:
        mutation_id = UUID(row["mutation_id"])
        return QueueItem(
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

    def pending(self, limit: int) -> list[Mutation]:
        """Return up to ``limit`` mutations that are eligible now, in send order."""
        if self.db.in_transaction:
            return self._select_pending(limit)
        with self.db:
            self.db.execute("BEGIN")
            return self._select_pending(limit)

    def _select_pending(self, limit: int) -> list[Mutation]:
        items, applied = self._load_pending()
        if not items:
            return []
        selected = select_batch(
            items, now=self.clock(), limit=limit, applied=applied, policy=self.policy
        )
        batch = []
        for start in range(0, len(selected), 500):
            chunk = selected[start : start + 500]
            placeholders = ",".join("?" for _ in chunk)
            rows = self.db.execute(
                "SELECT position, mutation_id, body, compacted_body_sha256, "
                f"compacted_operation FROM outbox WHERE position IN ({placeholders})",
                [item.position for item in chunk],
            )
            by_position = {row["position"]: row for row in rows}
            for item in chunk:
                row = by_position[item.position]
                try:
                    mutation = Mutation.model_validate_json(
                        _require_unresolved_body(row)
                    )
                except ValueError:
                    raise OutboxIntegrityError(
                        "Selected outbox row has an invalid body"
                    ) from None
                if (
                    mutation.mutation_id != item.mutation_id
                    or (mutation.entity, mutation.entity_id) != item.domain
                    or mutation.client_id != self.client_id
                ):
                    raise OutboxIntegrityError(
                        "Selected outbox row has mismatched identity"
                    )
                batch.append(mutation)
        return batch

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
        items, applied = self._load_pending()
        states = classify(items, now=self.clock(), applied=applied)
        counts = dict.fromkeys(
            ("ready", "deferred", "blocked", "queued_behind", "quarantined"), 0
        )
        for state in states.values():
            counts[state] += 1
        held = stalled(items, applied=applied)
        failures = self._failure_roots(items, first_only=True)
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

    def compact_acknowledged(
        self, max_rows: int = 100, after_position: int = 0
    ) -> CompactionResult:
        """Compact eligible terminal outbox payloads up to ``max_rows``.

        Returns ``CompactionResult(rows_examined, rows_compacted, last_examined_position)``.
        ``after_position`` and ``last_examined_position`` are a maintenance scan
        cursor only, independent of the server replay cursor.
        """
        if isinstance(max_rows, bool) or not isinstance(max_rows, int) or max_rows < 1:
            raise ValueError("max_rows must be an integer >= 1")
        if (
            isinstance(after_position, bool)
            or not isinstance(after_position, int)
            or after_position < 0
        ):
            raise ValueError("after_position must be an integer >= 0")

        rows_compacted = 0
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            candidates = self.db.execute(
                "SELECT mutation_id, position FROM outbox "
                "WHERE position > ? "
                "AND status IN ('applied', 'conflict', 'rejected') "
                "AND result IS NOT NULL "
                "AND compacted_body_sha256 IS NULL "
                "AND compacted_operation IS NULL "
                "ORDER BY position LIMIT ?",
                (after_position, max_rows),
            ).fetchall()
            if not candidates:
                return CompactionResult(0, 0, after_position)
            potential_loss = set(self.recovery_potential_data_loss)
            # Keep only the scan keys in memory and validate one full body at a time.
            for candidate_id, _ in candidates:
                row = self.db.execute(
                    "SELECT mutation_id, status, result, body, entity, entity_id "
                    "FROM outbox WHERE mutation_id=?",
                    (candidate_id,),
                ).fetchone()
                summary = _verify_compaction_candidate(row, potential_loss)
                if summary is None:
                    continue
                body_sha256, operation = summary
                cursor = self.db.execute(
                    "UPDATE outbox SET body='', compacted_body_sha256=?, "
                    "compacted_operation=? WHERE mutation_id=?",
                    (body_sha256, operation, candidate_id),
                )
                rows_compacted += cursor.rowcount
        return CompactionResult(len(candidates), rows_compacted, candidates[-1][1])

    async def compact_acknowledged_async(
        self, max_rows: int = 100, after_position: int = 0
    ) -> CompactionResult:
        """Run ``compact_acknowledged`` on the serialized SQLite worker connection."""
        return await self.run_async(
            "compact_acknowledged", max_rows=max_rows, after_position=after_position
        )

    def _failure_roots(
        self,
        items: Sequence[QueueItem],
        *,
        first_only: bool = False,
        terminal: Mapping[UUID, str | None] | None = None,
    ) -> dict[UUID, dict[UUID, str | None]]:
        if not any(item.depends_on for item in items):
            return {}
        if terminal is None:
            terminal = {
                UUID(row[0]): None
                for row in self.db.execute(
                    "SELECT DISTINCT p.mutation_id FROM outbox m "
                    "JOIN outbox_dependencies d ON d.mutation_id=m.mutation_id "
                    "JOIN outbox p ON p.mutation_id=d.depends_on "
                    "WHERE m.status IN ('pending', 'quarantined') "
                    "AND p.status IN ('conflict', 'rejected', 'cancelled')"
                )
            }
        cap = 1 if first_only else _MAX_DIAGNOSTIC_CAUSES + 1
        previous: dict[tuple[str, str], UUID] = {}
        memo: dict[UUID, dict[UUID, str | None]] = {}
        for item in items:
            predecessors = set(item.depends_on)
            if item.domain in previous:
                predecessors.add(previous[item.domain])
            previous[item.domain] = item.mutation_id
            found: dict[UUID, str | None] = {}
            for prerequisite in predecessors:
                if prerequisite in terminal:
                    found[prerequisite] = terminal[prerequisite]
                else:
                    for cause, reason in memo.get(prerequisite, {}).items():
                        found[cause] = reason
                        if len(found) == cap:
                            break
                if len(found) == cap:
                    break
            memo[item.mutation_id] = found
        return memo

    def blocked(
        self, *, limit: int = _MAX_DIAGNOSTIC_ROWS, after_position: int = 0
    ) -> DiagnosticPage[BlockedMutation]:
        """Return bounded direct blockers with the diagnostic page's coverage."""
        details = self.diagnostics(limit=limit, after_position=after_position)
        page = DiagnosticPage[BlockedMutation]()
        page.truncation_reasons = details.truncation_reasons
        page.next_position = details.next_position
        page.extend(
            BlockedMutation(
                row.mutation_id,
                row.unresolved_prerequisites,
                row.needs_resolution,
                row.dependency_failures,
            )
            for row in details
            if row.status == "pending" and row.unresolved_prerequisites
        )
        return page

    def diagnostics(
        self, *, limit: int = _MAX_DIAGNOSTIC_ROWS, after_position: int = 0
    ) -> DiagnosticPage[MutationDiagnostic]:
        """Return bounded diagnostic detail from one read-only SQLite snapshot."""
        if type(limit) is not int or not 1 <= limit <= _MAX_DIAGNOSTIC_ROWS:
            raise ValueError(f"limit must be between 1 and {_MAX_DIAGNOSTIC_ROWS}")
        if type(after_position) is not int or not 0 <= after_position <= 2**63 - 1:
            raise ValueError("after_position must be a nonnegative SQLite position")
        if self.db.in_transaction:
            return self._diagnostics(limit, after_position)
        with self.db:
            self.db.execute("BEGIN")
            return self._diagnostics(limit, after_position)

    def _diagnostics(
        self, limit: int, after_position: int
    ) -> DiagnosticPage[MutationDiagnostic]:
        from .diagnostics.sanitize import Sanitizer

        rows = self.db.execute(
            "SELECT position, mutation_id, substr(entity, 1, 257) AS entity, "
            "substr(entity_id, 1, 257) AS entity_id, substr(scope, 1, 257) AS scope, "
            "status, priority, attempts, dispatch_count, not_before, enqueued_at, "
            "substr(last_error, 1, 513) AS last_error, substr(result, 1, 2049) AS result "
            "FROM outbox WHERE position > ? ORDER BY position LIMIT ?",
            (after_position, limit + 1),
        ).fetchall()
        page = DiagnosticPage[MutationDiagnostic]()
        reasons: set[str] = set()
        if after_position:
            reasons.add("paged")
        if len(rows) > limit:
            rows.pop()
            reasons.add("record_limit")
            page.next_position = rows[-1]["position"]
        if not rows:
            page.truncation_reasons = tuple(sorted(reasons))
            return page

        loss = self.db.execute(
            "SELECT substr(value, 1, 65537) FROM metadata "
            "WHERE key IN ('recovery_potential_data_loss', 'recovery_data_loss') "
            "AND value!='' ORDER BY key DESC LIMIT 1"
        ).fetchone()
        if loss and len(loss[0]) > 65536:
            reasons.add("recovery_metadata_limit")
        potential_loss = (
            set(json.loads(loss[0])) if loss and len(loss[0]) <= 65536 else set()
        )
        if any(
            len(row[key] or "") > 256
            for row in rows
            for key in ("entity", "entity_id", "scope")
        ):
            reasons.add("label_limit")

        edges = self.db.execute(
            "SELECT d.mutation_id, d.depends_on, d.kind, p.status, p.position < m.position "
            "FROM outbox m CROSS JOIN outbox_dependencies d ON d.mutation_id=m.mutation_id "
            "LEFT JOIN outbox p ON p.mutation_id=d.depends_on "
            "WHERE m.position > ? AND m.position <= ? LIMIT ?",
            (after_position, rows[-1]["position"], _MAX_DIAGNOSTIC_EDGES + 1),
        ).fetchall()
        if len(edges) > _MAX_DIAGNOSTIC_EDGES:
            edges.pop()
            reasons.add("edge_limit")
        explicit: dict[UUID, set[UUID]] = {}
        inferred: dict[UUID, set[UUID]] = {}
        unresolved: dict[UUID, dict[UUID, str]] = {}
        dependencies: dict[UUID, set[UUID]] = {}
        applied: set[UUID] = set()
        for mutation, parent, kind, status, earlier in edges:
            if not earlier or kind not in ("explicit", "inferred"):
                raise OutboxDependencyError(
                    "Outbox dependency must name an earlier row with a valid kind"
                )
            mutation_id, prerequisite = UUID(mutation), UUID(parent)
            kinds = explicit if kind == "explicit" else inferred
            kinds.setdefault(mutation_id, set()).add(prerequisite)
            dependencies.setdefault(mutation_id, set()).add(prerequisite)
            if parent in potential_loss:
                unresolved.setdefault(mutation_id, {})[prerequisite] = (
                    "recovery_unverified"
                )
            elif status != "applied":
                unresolved.setdefault(mutation_id, {})[prerequisite] = status
            else:
                applied.add(prerequisite)

        sanitizer = Sanitizer(max_length=256)

        def clean(text: str | None) -> str | None:
            if text is None:
                return None
            cleaned = sanitizer.clean(text)
            if len(text) > sanitizer.max_length:
                reasons.add("message_limit")
            return cleaned

        now = self.clock()
        states: dict[UUID, str] = {}
        priorities: dict[UUID, int] = {}
        held: set[UUID] = set()
        failures: dict[UUID, dict[UUID, str | None]] = {}
        graph_complete = not reasons
        if graph_complete:
            items = [
                self._queue_item(row, dependencies)
                for row in rows
                if row["status"] in ("pending", "quarantined")
            ]
            terminal = {}
            for row in rows:
                if row["status"] in _UNSATISFIABLE:
                    raw = row["result"]
                    if raw and len(raw) > 2048:
                        reasons.add("message_limit")
                        message = None
                    else:
                        message = (
                            MutationResult.model_validate_json(raw).message
                            if raw
                            else row["last_error"]
                        )
                    terminal[UUID(row["mutation_id"])] = clean(message)
            states.update(classify(items, now=now, applied=applied))
            priorities = effective_priorities(items, now=now, policy=self.policy)
            held = stalled(items, applied=applied)
            failures = self._failure_roots(items, terminal=terminal)

        # Reserve room for page metadata and record delimiters in the JSON view.
        remaining = _MAX_DIAGNOSTIC_BYTES - 512
        last_position = after_position
        for row in rows:
            mutation_id = UUID(row["mutation_id"])
            causes = failures.get(mutation_id, {})
            if len(causes) > _MAX_DIAGNOSTIC_CAUSES:
                reasons.add("cause_limit")
                causes = dict(list(causes.items())[:_MAX_DIAGNOSTIC_CAUSES])
            diagnostic = MutationDiagnostic(
                mutation_id=mutation_id,
                status=row["status"],
                scheduling_state=(
                    "dependency_failed"
                    if causes
                    else states.get(
                        mutation_id,
                        "unavailable" if row["status"] == "pending" else row["status"],
                    )
                ),
                original_priority=row["priority"],
                effective_priority=priorities.get(mutation_id, row["priority"]),
                explicit_dependencies=frozenset(explicit.get(mutation_id, ())),
                inferred_dependencies=frozenset(inferred.get(mutation_id, ())),
                unresolved_prerequisites=unresolved.get(mutation_id, {}),
                dependency_failures=causes,
                attempts=row["attempts"],
                dispatch_count=row["dispatch_count"],
                not_before=row["not_before"],
                enqueued_at=row["enqueued_at"],
                waited_seconds=max(0.0, now - row["enqueued_at"]),
                last_error=clean(row["last_error"]),
                schema_version=self._schema_versions.get(row["entity"]),
                needs_resolution=mutation_id in held,
            )
            remaining -= page._record_bytes(diagnostic) + 2
            if remaining < 0:
                reasons.add("byte_limit")
                page.next_position = last_position
                break
            page.append(diagnostic)
            last_position = row["position"]
        page.truncation_reasons = tuple(sorted(reasons))
        return page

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
            "SELECT mutation_id, body, compacted_body_sha256, compacted_operation "
            "FROM outbox WHERE status='quarantined' "
            "AND dispatch_count > 0 AND result IS NULL ORDER BY position LIMIT ?",
            (limit,),
        ).fetchall()
        return [
            Mutation.model_validate_json(_require_unresolved_body(row)) for row in rows
        ]

    def reconcile_mutation(self, mutation: Mutation, history: MutationHistory) -> bool:
        """Settle one uncertain write only when its current-epoch effect is proven."""
        row = self.db.execute(
            "SELECT mutation_id, status, body, compacted_body_sha256, compacted_operation "
            "FROM outbox WHERE mutation_id=?",
            (str(mutation.mutation_id),),
        ).fetchone()
        if row is None or not _matches_outbox_content(
            row, mutation, mutation.model_dump_json()
        ):
            raise ValueError("Mutation is not present with the original content")
        if row["status"] != "quarantined":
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

    def _revalidate_recovered_mutation(self, mutation: Mutation) -> str | None:
        current = self.get_record(mutation.entity, mutation.entity_id)
        if mutation.operation == "create" and current is not None:
            return "Recovery conflict: record already exists"
        if mutation.operation in {"update", "delete"} and current is None:
            return "Recovery conflict: record no longer exists"
        if (
            current is not None
            and mutation.base_version is not None
            and current["version"] != mutation.base_version
        ):
            return "Recovery conflict: record version changed"
        return None

    def promote_snapshot(self, descriptor: SnapshotDescriptor) -> None:
        """Install a verified snapshot and safely classify queued work atomically."""
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            stored = self._get("snapshot_descriptor", "")
            progress = json.loads(self._get("snapshot_progress", "{}"))
            if (
                not stored
                or SnapshotDescriptor.model_validate_json(stored) != descriptor
            ):
                raise ValueError("Snapshot descriptor does not match staged recovery")
            if not progress.get("complete"):
                raise ValueError("Snapshot staging is incomplete")
            count, checksum = self._snapshot_manifest()
            if (count, checksum) != (descriptor.record_count, descriptor.checksum):
                raise ValueError("Snapshot manifest does not match staged records")
            items, _ = self._load_pending()
            positions = {str(item.mutation_id): item.position for item in items}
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
                "SELECT mutation_id, body, compacted_body_sha256, compacted_operation "
                "FROM outbox WHERE dispatch_count=0 "
                "AND (status='pending' OR (status='quarantined' AND last_error=?)) "
                "ORDER BY position",
                (_OVERSIZED_UNSENT,),
            ).fetchall()
            validated_records: set[tuple[str, str]] = set()
            for row in pending:
                mutation_id = row["mutation_id"]
                mutation = Mutation.model_validate_json(_require_unresolved_body(row))
                key = (mutation.entity, mutation.entity_id)
                # Later edits must see the authoritative outcomes of earlier writes.
                error = (
                    None
                    if key in validated_records
                    else self._revalidate_recovered_mutation(mutation)
                )
                try:
                    inferred = () if error else self._infer_dependencies(mutation)
                except OutboxIntegrityError:
                    raise
                except ValueError as conflict:
                    error, inferred = str(conflict), ()
                if any(
                    positions[parent] >= positions[mutation_id] for parent in inferred
                ):
                    error = _RECOVERY_ORDERING
                if error:
                    self.db.execute(
                        "UPDATE outbox SET status='quarantined', recovery_held=1, last_error=? "
                        "WHERE mutation_id=?",
                        (error, mutation_id),
                    )
                    continue
                validated_records.add(key)
                self.db.execute(
                    "DELETE FROM outbox_dependencies WHERE mutation_id=? "
                    "AND kind='inferred'",
                    (mutation_id,),
                )
                self.db.executemany(
                    "INSERT OR IGNORE INTO outbox_dependencies "
                    "(mutation_id, depends_on, kind) VALUES (?, ?, 'inferred')",
                    [(mutation_id, prerequisite) for prerequisite in inferred],
                )

            latest: dict[tuple[str, str], tuple[str, str, str]] = {}
            for row in self.db.execute(
                "SELECT mutation_id, entity, entity_id, body, "
                "compacted_body_sha256, compacted_operation, result "
                "FROM outbox WHERE status='applied' ORDER BY position"
            ):
                mutation_id, entity, entity_id = (
                    row["mutation_id"],
                    row["entity"],
                    row["entity_id"],
                )
                result_json = row["result"]
                if not result_json:
                    raise OutboxIntegrityError(
                        f"Applied outbox row {mutation_id} is missing saved result"
                    )
                if _is_compacted_row(row):
                    if entity is None or entity_id is None:
                        raise OutboxIntegrityError(
                            f"Compacted outbox row {mutation_id} is missing "
                            "record coordinates"
                        )
                    record_key = (entity, entity_id)
                    operation = row["compacted_operation"]
                else:
                    mutation = Mutation.model_validate_json(row["body"])
                    record_key = (mutation.entity, mutation.entity_id)
                    if (entity is not None or entity_id is not None) and (
                        entity,
                        entity_id,
                    ) != record_key:
                        raise OutboxIntegrityError(
                            f"Outbox row {mutation_id} has mismatched record "
                            "coordinates"
                        )
                    operation = mutation.operation
                latest[record_key] = (mutation_id, operation, result_json)
            potential_loss = set(self.recovery_potential_data_loss)
            for (entity, entity_id), (
                mutation_id,
                operation,
                result_json,
            ) in latest.items():
                result = MutationResult.model_validate_json(result_json)
                current = self.get_record(entity, entity_id)
                if (
                    (operation == "delete" and current is not None)
                    or (operation != "delete" and current is None)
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
