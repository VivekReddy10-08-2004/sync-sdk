"""MongoDB adapter for application collections and SDK sync metadata.

The adapter uses PyMongo's native asyncio API and multi-document transactions.
MongoDB must run as a replica set or sharded cluster. Registered payload fields
are written to application-owned collections; SDK state lives in prefixed
metadata collections in the same database.
"""

import asyncio
import math
import time
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, create_model
from pymongo import ReturnDocument
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.errors import (
    CollectionInvalid,
    ConnectionFailure,
    DuplicateKeyError,
    OperationFailure,
    PyMongoError,
)
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern

from ..compatibility import (
    MIGRATION_IN_PROGRESS,
    MIGRATION_READY,
    MINIMUM_GATEWAY_VERSION,
    SERVER_SCHEMA_VERSION,
    SchemaCompatibility,
    SchemaCompatibilityError,
    validate_schema_compatibility,
)
from ..events.ports import (
    CheckpointRegression,
    CoordinatedRelayCheckpointStore,
    RelayLease,
    RelayOwnershipLost,
    checkpoint_key,
)
from ..gateway import SyncGateway
from ..models import (
    MUTATION_FINGERPRINT_VERSION,
    Change,
    ChangeBatch,
    Mutation,
    MutationResult,
    mutation_fingerprint,
    new_epoch,
    validate_epoch,
    validate_partition_id,
)
from ..ports import (
    FeedHead,
    MutationHistoryEntry,
    MutationIdentity,
    MutationRejected,
    PartitionRef,
    RetryableError,
    TenantAuthorizationError,
)
from ..registry import ConflictPolicy, Entity, EntityRegistry, optimistic_version
from ..telemetry import PipelineTelemetry, safe_telemetry

Document = dict[str, Any]
_METADATA_SUFFIXES = (
    "clock",
    "versions",
    "processed_mutations",
    "change_log",
    "relay_leases",
    "relay_checkpoints",
    "schema_compatibility",
    # Partitioned mode; empty in single-partition databases.
    "layout",
    "partitions",
    "partition_versions",
    "partition_change_log",
)


def _collection_names(prefix: str) -> dict[str, str]:
    if not prefix or "\0" in prefix or prefix.startswith("system."):
        raise ValueError("MongoDB metadata prefix is invalid")
    return {suffix: f"{prefix}{suffix}" for suffix in _METADATA_SUFFIXES}


async def _ensure_collection(database: AsyncDatabase, name: str) -> None:
    if name in await database.list_collection_names():
        return
    try:
        await database.create_collection(name)
    except CollectionInvalid:
        # Another initializer may have created it after the list operation.
        pass


_METADATA_NOT_INITIALIZED = (
    "MongoDB sync metadata is not initialized: run "
    "MongoDBConfig.create_collections(database) before serving traffic"
)


def _clock_values(document: Document | None) -> tuple[int, str]:
    # ``epoch`` identifies the database's history. ``lock_epoch`` is unrelated:
    # a counter every transaction increments to force write conflicts.
    if document is None or not document.get("epoch"):
        raise RuntimeError(_METADATA_NOT_INITIALIZED)
    return int(document["sequence"]), str(document["epoch"])


_LAYOUT_NOT_INITIALIZED = (
    "MongoDB partitioned sync metadata is not initialized: run "
    "MongoDBConfig(partitioned=True).create_collections(database) first"
)


@asynccontextmanager
async def _majority_transaction(
    database: AsyncDatabase,
) -> AsyncIterator[AsyncClientSession]:
    try:
        async with database.client.start_session() as session:
            transaction = await session.start_transaction(
                read_concern=ReadConcern("snapshot"),
                write_concern=WriteConcern("majority"),
            )
            async with transaction:
                yield session
    except (ConnectionFailure, PyMongoError) as error:
        if (
            isinstance(error, ConnectionFailure)
            or error.has_error_label("TransientTransactionError")
            or error.has_error_label("UnknownTransactionCommitResult")
        ):
            raise RetryableError(
                str(error), reason="storage", retry_after=0.1
            ) from error
        raise


async def validate_mongodb_schema(
    database: AsyncDatabase,
    *,
    metadata_prefix: str = "sync_",
    partitioned: bool | None = False,
) -> SchemaCompatibility:
    """Validate persisted MongoDB metadata without modifying it."""
    names = _collection_names(metadata_prefix)
    document = await database[names["schema_compatibility"]].find_one({"_id": "schema"})
    if document is None:
        raise SchemaCompatibilityError(_METADATA_NOT_INITIALIZED)
    try:
        compatibility = SchemaCompatibility(
            schema_version=int(document["schema_version"]),
            minimum_gateway_version=str(document["minimum_gateway_version"]),
            migration_state=str(document["migration_state"]),
            deployment_mode=str(document["deployment_mode"]),
        )
    except (KeyError, TypeError, ValueError) as error:
        raise SchemaCompatibilityError(
            "MongoDB sync compatibility metadata is incomplete"
        ) from error
    expected = compatibility.deployment_mode == "partitioned"
    validate_schema_compatibility(
        compatibility, partitioned=expected if partitioned is None else partitioned
    )
    return compatibility


async def _validate_legacy_mongodb_metadata(
    database: AsyncDatabase, names: Mapping[str, str]
) -> None:
    existing = set(await database.list_collection_names())
    present = existing & set(names.values())
    if not present or names["schema_compatibility"] in present:
        return
    common = {names["versions"], names["processed_mutations"]}
    single = common | {names["clock"], names["change_log"]}
    partitioned = common | {
        names["layout"],
        names["partitions"],
        names["partition_versions"],
        names["partition_change_log"],
    }
    if not (single <= present or partitioned <= present):
        raise SchemaCompatibilityError(
            "Unrecognized or incomplete legacy MongoDB sync metadata"
        )


async def initialize_mongodb_metadata(
    database: AsyncDatabase,
    *,
    metadata_prefix: str = "sync_",
    partitioned: bool = False,
    max_partitions: int = 1024,
) -> None:
    """Create SDK collections and the clock document before serving traffic.

    Safe to run on every deployment. A clock document created by an earlier
    version gets an epoch; an existing epoch is never changed (use
    ``rotate_mongodb_epoch`` after a restore).

    ``partitioned=True`` prepares a new database for partitioned mode: a
    layout document (epoch, layout version 1, registry bound) instead of the
    single clock. A database never changes mode; initializing one that has the
    other mode's metadata raises ``ValueError``.
    """
    if isinstance(max_partitions, bool) or max_partitions < 1:
        raise ValueError("max_partitions must be a positive integer")
    names = _collection_names(metadata_prefix)
    await _validate_legacy_mongodb_metadata(database, names)
    for name in names.values():
        await _ensure_collection(database, name)
    mode = "partitioned" if partitioned else "single"
    compatibility = database[names["schema_compatibility"]].with_options(
        write_concern=WriteConcern("majority")
    )
    marker = await compatibility.find_one({"_id": "schema"})
    if marker is None:
        await compatibility.insert_one(
            {
                "_id": "schema",
                "schema_version": SERVER_SCHEMA_VERSION,
                "minimum_gateway_version": MINIMUM_GATEWAY_VERSION,
                "migration_state": MIGRATION_IN_PROGRESS,
                "deployment_mode": mode,
            }
        )
    else:
        if marker.get("migration_state") not in {
            MIGRATION_READY,
            MIGRATION_IN_PROGRESS,
        }:
            raise SchemaCompatibilityError("Unknown MongoDB migration state")
        try:
            persisted = SchemaCompatibility(
                schema_version=int(marker["schema_version"]),
                minimum_gateway_version=str(marker["minimum_gateway_version"]),
                migration_state=MIGRATION_READY,
                deployment_mode=str(marker["deployment_mode"]),
            )
        except (KeyError, TypeError, ValueError) as error:
            raise SchemaCompatibilityError(
                "MongoDB sync compatibility metadata is incomplete"
            ) from error
        # Every step below is idempotent, so a rerun leaves a ready database
        # ready: live gateways keep serving. An interrupted run stays migrating.
        validate_schema_compatibility(persisted, partitioned=partitioned)
    try:
        await database[names["partitions"]].create_index("tenant_id", unique=True)
        await database[names["partition_change_log"]].create_index(
            [("partition_id", 1), ("sequence", 1)], unique=True
        )
    except OperationFailure as error:
        # A conflicting index or duplicate values; never drop data to fix it.
        # Fail closed: without these unique indexes the registry is unsafe.
        await compatibility.update_one(
            {"_id": "schema"}, {"$set": {"migration_state": MIGRATION_IN_PROGRESS}}
        )
        raise SchemaCompatibilityError(
            "Cannot create a required MongoDB unique index: an existing index "
            "conflicts or existing documents hold duplicate values"
        ) from error
    clock = database[names["clock"]].with_options(
        write_concern=WriteConcern("majority")
    )
    layout = database[names["layout"]].with_options(
        write_concern=WriteConcern("majority")
    )
    has_clock = await clock.find_one({"_id": "clock"}) is not None
    has_layout = await layout.find_one({"_id": "layout"}) is not None
    if partitioned:
        if has_clock:
            raise ValueError(
                "This database already holds a single-partition history; "
                "partitioned mode is supported only for new databases"
            )
        await layout.update_one(
            {"_id": "layout"},
            {
                "$setOnInsert": {
                    "epoch": new_epoch(),
                    "layout_version": 1,
                    "max_partitions": max_partitions,
                    "lock_epoch": 0,
                }
            },
            upsert=True,
        )
    elif has_layout:
        raise ValueError(
            "This database is partitioned; initialize it with partitioned=True"
        )
    else:
        await clock.update_one(
            {"_id": "clock"},
            {"$setOnInsert": {"sequence": 0, "lock_epoch": 0, "epoch": new_epoch()}},
            upsert=True,
        )
        await clock.update_one(
            {"_id": "clock", "epoch": None}, {"$set": {"epoch": new_epoch()}}
        )
    partition_index = await database[names["partitions"]].index_information()
    change_index = await database[names["partition_change_log"]].index_information()
    if not any(
        index.get("key") == [("tenant_id", 1)] and index.get("unique") is True
        for index in partition_index.values()
    ) or not any(
        index.get("key") == [("partition_id", 1), ("sequence", 1)]
        and index.get("unique") is True
        for index in change_index.values()
    ):
        raise SchemaCompatibilityError("Required MongoDB indexes are incompatible")
    result = await compatibility.update_one(
        {"_id": "schema", "schema_version": SERVER_SCHEMA_VERSION},
        {"$set": {"migration_state": MIGRATION_READY}},
    )
    if result.matched_count != 1:
        raise SchemaCompatibilityError(
            "MongoDB schema version changed during migration"
        )
    await validate_mongodb_schema(
        database, metadata_prefix=metadata_prefix, partitioned=partitioned
    )


async def provision_mongodb_partition(
    database: AsyncDatabase,
    tenant_id: str,
    *,
    metadata_prefix: str = "sync_",
    partition_id: str | None = None,
) -> PartitionRef:
    """Explicitly give a tenant its partition, and return it.

    Idempotent, never reassigns or reuses a partition, and refuses beyond the
    registry bound. It writes the layout document in the same transaction, so
    it conflicts with a concurrent epoch rotation instead of escaping it, and
    the new partition starts with the current epoch.
    """
    if not isinstance(tenant_id, str) or not 1 <= len(tenant_id) <= 191:
        raise ValueError("tenant_id must contain 1 to 191 characters")
    requested = validate_partition_id(partition_id or f"p{uuid4().hex}")
    names = _collection_names(metadata_prefix)
    async with _majority_transaction(database) as session:
        layout = await database[names["layout"]].find_one_and_update(
            {"_id": "layout"},
            {"$inc": {"lock_epoch": 1}},
            return_document=ReturnDocument.AFTER,
            session=session,
        )
        if layout is None:
            raise RuntimeError(_LAYOUT_NOT_INITIALIZED)
        registry = database[names["partitions"]]
        existing = await registry.find_one({"tenant_id": tenant_id}, session=session)
        if existing is not None:
            if partition_id is not None and existing["_id"] != partition_id:
                raise ValueError("The tenant already has a different partition")
            return PartitionRef(str(existing["_id"]), int(existing["layout_version"]))
        if await registry.count_documents({}, session=session) >= int(
            layout["max_partitions"]
        ):
            raise ValueError(
                f"The partition registry is full ({layout['max_partitions']} partitions)"
            )
        if await registry.find_one({"_id": requested}, session=session) is not None:
            raise ValueError("The partition ID is already in use")
        await registry.insert_one(
            {
                "_id": requested,
                "tenant_id": tenant_id,
                "layout_version": int(layout["layout_version"]),
                "epoch": str(layout["epoch"]),
                "sequence": 0,
                "lock_epoch": 0,
                "created_at": datetime.now(UTC),
            },
            session=session,
        )
        return PartitionRef(requested, int(layout["layout_version"]))


async def rotate_mongodb_epoch(
    database: AsyncDatabase,
    *,
    metadata_prefix: str = "sync_",
    epoch: str | None = None,
) -> str:
    """Give the database a new epoch and return it.

    Run this after restoring the database from a backup or snapshot, and
    before any gateway, relay, or capture worker serves it again. Clients
    that synced with the previous epoch then stop with ``RecoveryRequired``.
    The update also increments ``lock_epoch``, so it conflicts with, and
    is serialized against, in-flight gateway transactions.

    In partitioned mode the layout document and every partition clock get the
    new epoch in one transaction. Partition writes modify their clock
    document, so they conflict with the rotation rather than committing under
    the old epoch; a failed rotation changes nothing.
    """
    replacement = new_epoch() if epoch is None else validate_epoch(epoch)
    names = _collection_names(metadata_prefix)
    if await database[names["layout"]].find_one({"_id": "layout"}) is not None:
        async with _majority_transaction(database) as session:
            previous = await database[names["layout"]].find_one_and_update(
                {"_id": "layout", "epoch": {"$ne": replacement}},
                {"$set": {"epoch": replacement}, "$inc": {"lock_epoch": 1}},
                session=session,
            )
            if previous is None:
                raise ValueError("The new epoch must differ from the current epoch")
            await database[names["partitions"]].update_many(
                {},
                {"$set": {"epoch": replacement}, "$inc": {"lock_epoch": 1}},
                session=session,
            )
        return replacement
    clock = database[names["clock"]].with_options(
        read_concern=ReadConcern("majority"), write_concern=WriteConcern("majority")
    )
    previous = await clock.find_one_and_update(
        {"_id": "clock", "epoch": {"$exists": True, "$nin": [None, replacement]}},
        {"$set": {"epoch": replacement}, "$inc": {"lock_epoch": 1}},
    )
    if previous is None:
        _clock_values(await clock.find_one({"_id": "clock"}))
        raise ValueError("The new epoch must differ from the current epoch")
    return replacement


class MongoDBBinding(Protocol):
    """Custom MongoDB entity mapping; all operations must use the session."""

    collection_name: str

    async def write(
        self,
        database: AsyncDatabase,
        session: AsyncClientSession,
        mutation: Mutation,
        version: int,
    ) -> None: ...


class MongoCollectionBinding:
    """Map selected payload fields to top-level MongoDB document fields."""

    def __init__(
        self,
        collection_name: str,
        *,
        fields: Mapping[str, str],
        parse_key: Callable[[str], Any] = str,
        value_decoders: Mapping[str, Callable[[Any], Any]] | None = None,
        tenant_field: str | None = None,
    ):
        """``tenant_field`` makes the collection tenant-scoped (partitioned mode).

        Documents then use ``_id: {"tenant_id": <tenant>, "id": <key>}``, so two
        tenants can use the same entity ID, and the tenant is also stored in
        the top-level ``tenant_field``. Both come from the trusted context.
        """
        if (
            not collection_name
            or "\0" in collection_name
            or collection_name.startswith("system.")
        ):
            raise ValueError("MongoDB collection name is invalid")
        if not fields:
            raise ValueError("At least one MongoDB payload field is required")
        if len(set(fields.values())) != len(fields):
            raise ValueError("Payload fields must map to distinct document fields")
        if any(
            not name or name == "_id" or name.startswith("$") or "." in name
            for name in fields.values()
        ):
            raise ValueError(
                "Mapped MongoDB fields must be top-level fields other than _id"
            )
        overrides = dict(value_decoders or {})
        if not set(overrides).issubset(fields):
            raise ValueError("value_decoders must refer to registered payload fields")
        if tenant_field is not None and (
            not tenant_field
            or tenant_field == "_id"
            or tenant_field.startswith("$")
            or "." in tenant_field
            or tenant_field in fields.values()
        ):
            raise ValueError("tenant_field must be a top-level non-payload field")
        self.tenant_field = tenant_field
        self.collection_name = collection_name
        self.fields = dict(fields)
        self.parse_key = parse_key
        self.value_decoders = overrides

    def encode_key(self, value: Any) -> str:
        encoded = str(value)
        self._decode_key(encoded)
        return encoded

    def _decode_key(self, entity_id: str) -> Any:
        try:
            value = self.parse_key(entity_id)
            if str(value) != entity_id:
                raise ValueError("Noncanonical key")
            return value
        except (ValueError, TypeError, OverflowError) as exc:
            raise MutationRejected(
                "Invalid entity ID; use the binding's encode_key()"
            ) from exc

    async def write(
        self,
        database: AsyncDatabase,
        session: AsyncClientSession,
        mutation: Mutation,
        version: int,
        *,
        tenant_id: str | None = None,
    ) -> None:
        del version
        if (self.tenant_field is None) != (tenant_id is None):
            raise ValueError(
                "A tenant-scoped binding needs a tenant; an unscoped one refuses it"
            )
        key = self._decode_key(mutation.entity_id)
        document_id = key if tenant_id is None else {"tenant_id": tenant_id, "id": key}
        collection = database[self.collection_name]
        if mutation.operation == "delete":
            await collection.delete_one({"_id": document_id}, session=session)
            return
        if set(mutation.payload) != set(self.fields):
            raise MutationRejected(
                "Payload must contain exactly the registered MongoDB fields"
            )
        try:
            values = {
                self.fields[field]: self.value_decoders.get(field, lambda item: item)(
                    value
                )
                for field, value in mutation.payload.items()
            }
        except (ValueError, TypeError, OverflowError) as exc:
            raise MutationRejected(
                "Payload value is incompatible with the registered MongoDB field"
            ) from exc
        if self.tenant_field is not None:
            values[self.tenant_field] = tenant_id
        await collection.update_one(
            {"_id": document_id}, {"$set": values}, upsert=True, session=session
        )


class MongoDBStore:
    """Transactional MongoDB implementation of the gateway storage contract.

    ``partitioned=True`` gives each provisioned tenant its own clock document
    and feed. Correctness across processes comes from transactional write
    conflicts on that document; the per-partition ``asyncio.Lock`` only queues
    writers of one process so they do not abort each other.
    """

    def __init__(
        self,
        database: AsyncDatabase,
        bindings: Mapping[str, MongoDBBinding],
        *,
        metadata_prefix: str = "sync_",
        telemetry: PipelineTelemetry | None = None,
        partitioned: bool = False,
    ):
        self.database = database.with_options(read_concern=ReadConcern("majority"))
        self.bindings = dict(bindings)
        self.metadata_prefix = metadata_prefix
        self.names = _collection_names(metadata_prefix)
        self.telemetry = safe_telemetry(telemetry)
        self.partitioned = partitioned
        mismatched = sorted(
            name
            for name, binding in self.bindings.items()
            if isinstance(binding, MongoCollectionBinding)
            and (binding.tenant_field is None) == partitioned
        )
        if mismatched:
            raise ValueError(
                f"Bindings {mismatched} must "
                + ("set tenant_field" if partitioned else "not set tenant_field")
            )
        self._writer_lock = asyncio.Lock()
        # shortcut: one lock per partition ever written by this process; the
        # registry is bounded by max_partitions, so this map is too.
        self._partition_locks: dict[str, asyncio.Lock] = {}

    async def validate_schema(self) -> SchemaCompatibility:
        return await validate_mongodb_schema(
            self.database,
            metadata_prefix=self.metadata_prefix,
            partitioned=self.partitioned,
        )

    async def partition_for(self, tenant_id: str) -> PartitionRef:
        if not self.partitioned:
            raise ValueError("partition_for() needs a partitioned store")
        document = await self.database[self.names["partitions"]].find_one(
            {"tenant_id": tenant_id}, projection={"layout_version": 1}
        )
        if document is None:
            raise TenantAuthorizationError("The tenant has no provisioned partition")
        return PartitionRef(str(document["_id"]), int(document["layout_version"]))

    async def partition_ids(
        self, limit: int = 1000, after: str | None = None
    ) -> list[str]:
        if not 1 <= limit <= 1000:
            raise ValueError("partition discovery limit must be between 1 and 1000")
        query = {} if after is None else {"_id": {"$gt": after}}
        documents = await (
            self.database[self.names["partitions"]]
            .find(query, projection={"_id": 1})
            .sort("_id", 1)
            .to_list(length=limit)
        )
        return [str(document["_id"]) for document in documents]

    @staticmethod
    def _attributes(operation: str, outcome: str) -> dict[str, str]:
        return {
            "db.system.name": "mongodb",
            "sync.storage.operation": operation,
            "sync.outcome": outcome,
        }

    @asynccontextmanager
    async def transaction(
        self, partition_id: str | None = None, *, tenant_id: str | None = None
    ):
        if self.partitioned != (partition_id is not None) or (
            (partition_id is None) != (tenant_id is None)
        ):
            raise ValueError(
                "A partitioned store needs a partition and tenant; "
                "a single-partition store takes neither"
            )
        clock_filter: Document
        if partition_id is None:
            writer_lock = self._writer_lock
            clock_name, clock_filter = self.names["clock"], {"_id": "clock"}
        else:
            writer_lock = self._partition_locks.setdefault(partition_id, asyncio.Lock())
            clock_name = self.names["partitions"]
            clock_filter = {"_id": partition_id, "tenant_id": tenant_id}
        started = time.perf_counter()
        outcome = "ok"
        with self.telemetry.span(
            "sync.storage.transaction", {"db.system.name": "mongodb"}
        ) as span:
            try:
                async with (
                    writer_lock,
                    self.database.client.start_session() as session,
                ):
                    transaction = await session.start_transaction(
                        read_concern=ReadConcern("snapshot"),
                        write_concern=WriteConcern("majority"),
                    )
                    async with transaction:
                        # Writing the clock document makes concurrent writers of
                        # this partition, and epoch rotation, conflict.
                        clock = await self.database[clock_name].find_one_and_update(
                            clock_filter,
                            {"$inc": {"lock_epoch": 1}},
                            return_document=ReturnDocument.AFTER,
                            session=session,
                        )
                        if clock is None and partition_id is not None:
                            raise TenantAuthorizationError(
                                "The tenant has no provisioned partition"
                            )
                        sequence, epoch = _clock_values(clock)
                        self.telemetry.record(
                            "sync.storage.lock_wait.duration",
                            (time.perf_counter() - started) * 1000,
                            {"db.system.name": "mongodb"},
                        )
                        yield _MongoDBTransaction(
                            self.database,
                            self.bindings,
                            self.names,
                            session,
                            sequence,
                            epoch,
                            partition_id=partition_id,
                            tenant_id=tenant_id,
                        )
            except (ConnectionFailure, PyMongoError) as exc:
                outcome = "error"
                self.telemetry.count(
                    "sync.storage.failures",
                    attributes=self._attributes("transaction", outcome),
                )
                if (
                    isinstance(exc, ConnectionFailure)
                    or exc.has_error_label("TransientTransactionError")
                    or exc.has_error_label("UnknownTransactionCommitResult")
                ):
                    raise RetryableError(
                        str(exc), reason="storage", retry_after=0.1
                    ) from exc
                raise
            except BaseException:
                outcome = "error"
                self.telemetry.count(
                    "sync.storage.failures",
                    attributes=self._attributes("transaction", outcome),
                )
                raise
            finally:
                attributes = self._attributes("transaction", outcome)
                self.telemetry.count("sync.storage.transactions", attributes=attributes)
                self.telemetry.record(
                    "sync.storage.transaction.duration",
                    (time.perf_counter() - started) * 1000,
                    attributes,
                )
                span.set_attribute("sync.outcome", outcome)

    async def get_changes(
        self, cursor: int, limit: int, *, partition_id: str | None = None
    ) -> ChangeBatch:
        if self.partitioned != (partition_id is not None):
            raise ValueError("A partitioned store reads one partition at a time")
        if partition_id is None:
            collection = self.database[self.names["change_log"]]
            query: Document = {"_id": {"$gt": cursor}}
            order = "_id"
        else:
            collection = self.database[self.names["partition_change_log"]]
            query = {"partition_id": partition_id, "sequence": {"$gt": cursor}}
            order = "sequence"
        started = time.perf_counter()
        outcome = "ok"
        try:
            documents = await (
                collection.find(query)
                .sort(order, 1)
                .limit(limit + 1)
                .to_list(length=limit + 1)
            )
            page = [Change.model_validate(document) for document in documents[:limit]]
            return ChangeBatch(
                cursor=page[-1].sequence if page else cursor,
                has_more=len(documents) > limit,
                changes=page,
            )
        except BaseException:
            outcome = "error"
            self.telemetry.count(
                "sync.storage.failures",
                attributes=self._attributes("pull", outcome),
            )
            raise
        finally:
            self.telemetry.record(
                "sync.storage.pull.duration",
                (time.perf_counter() - started) * 1000,
                self._attributes("pull", outcome),
            )

    async def feed_head(self, partition_id: str | None = None) -> FeedHead:
        """The database epoch and latest committed sequence.

        In partitioned mode one partition document holds both its sequence and
        the epoch it writes under, so they are read together.
        """
        if self.partitioned != (partition_id is not None):
            raise ValueError("A partitioned store reports one partition's head")
        if partition_id is None:
            sequence, epoch = _clock_values(
                await self.database[self.names["clock"]].find_one({"_id": "clock"})
            )
            return FeedHead(epoch=epoch, sequence=sequence)
        document = await self.database[self.names["partitions"]].find_one(
            {"_id": partition_id}
        )
        if document is None:
            raise TenantAuthorizationError("The tenant has no provisioned partition")
        sequence, epoch = _clock_values(document)
        return FeedHead(
            epoch=epoch,
            sequence=sequence,
            partition_id=partition_id,
            layout_version=int(document["layout_version"]),
        )

    async def mutation_history(self, mutation_id: UUID) -> MutationHistoryEntry | None:
        document = await self.database[self.names["processed_mutations"]].find_one(
            {"_id": str(mutation_id)},
            projection={
                "client_id": 1,
                "fingerprint_version": 1,
                "fingerprint": 1,
                "tenant_id": 1,
                "result": 1,
                "epoch": 1,
            },
        )
        if document is None:
            return None
        return MutationHistoryEntry(
            MutationIdentity(
                client_id=str(document["client_id"]),
                fingerprint_version=document.get("fingerprint_version"),
                fingerprint=document.get("fingerprint"),
                tenant_id=document.get("tenant_id"),
            ),
            MutationResult.model_validate(document["result"]),
            document.get("epoch"),
        )

    async def health_check(self) -> bool:
        started = time.perf_counter()
        outcome = "ok"
        try:
            response = await self.database.command("ping")
            name, key = ("layout", "layout") if self.partitioned else ("clock", "clock")
            clock = await self.database[self.names[name]].find_one(
                {"_id": key}, projection={"epoch": 1}
            )
            # Healthy only when the gateway can serve: clock and epoch set.
            healthy = (
                response.get("ok") == 1
                and clock is not None
                and bool(clock.get("epoch"))
            )
            if not healthy:
                outcome = "error"
            return healthy
        except (PyMongoError, OSError):
            outcome = "error"
            return False
        finally:
            self.telemetry.record(
                "sync.storage.health.duration",
                (time.perf_counter() - started) * 1000,
                self._attributes("health", outcome),
            )

    async def storage_growth(self) -> dict[str, int]:
        """Return server retention counters using majority-committed reads."""
        feed = "partition_change_log" if self.partitioned else "change_log"
        change_count, result_count, checkpoint_count = await asyncio.gather(
            self.database[self.names[feed]].count_documents({}),
            self.database[self.names["processed_mutations"]].count_documents({}),
            self.database[self.names["relay_checkpoints"]].count_documents({}),
        )
        return {
            "change_feed_entries": change_count,
            "processed_mutations": result_count,
            "relay_checkpoints": checkpoint_count,
        }


class MongoDBRelayCheckpoints(CoordinatedRelayCheckpointStore):
    """Durable event-relay progress in the ``<prefix>relay_checkpoints`` collection."""

    def __init__(self, database: AsyncDatabase, *, metadata_prefix: str = "sync_"):
        self.database = database.with_options(
            read_concern=ReadConcern("majority"),
            write_concern=WriteConcern("majority"),
        )
        self.metadata_prefix = metadata_prefix
        names = _collection_names(metadata_prefix)
        self.collection = self.database[names["relay_checkpoints"]]
        self.leases = self.database[names["relay_leases"]]
        self.clock = self.database[names["clock"]]
        self.layout = self.database[names["layout"]]

    @staticmethod
    def _lease_id(relay: str, partition_id: str) -> Document:
        return {"relay": relay, "partition_id": partition_id}

    @staticmethod
    def _timestamp(value: datetime) -> float:
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        return value.timestamp()

    @asynccontextmanager
    async def _transaction(self) -> AsyncIterator[AsyncClientSession]:
        await validate_mongodb_schema(
            self.database, metadata_prefix=self.metadata_prefix, partitioned=None
        )
        try:
            async with self.database.client.start_session() as session:
                transaction = await session.start_transaction(
                    read_concern=ReadConcern("snapshot"),
                    write_concern=WriteConcern("majority"),
                )
                async with transaction:
                    yield session
        except (ConnectionFailure, PyMongoError) as error:
            if (
                isinstance(error, ConnectionFailure)
                or error.has_error_label("TransientTransactionError")
                or error.has_error_label("UnknownTransactionCommitResult")
            ):
                raise RetryableError(
                    str(error), reason="storage", retry_after=0.1
                ) from error
            raise

    async def _clock_now(self, session: AsyncClientSession) -> tuple[str, datetime]:
        # Writing the clock (or, partitioned, the layout) document conflicts
        # with epoch rotation; partition writes never touch the layout.
        update = {
            "$inc": {"lock_epoch": 1},
            "$currentDate": {"relay_checked_at": True},
        }
        document = await self.clock.find_one_and_update(
            {"_id": "clock"},
            update,
            return_document=ReturnDocument.AFTER,
            session=session,
        )
        if document is None:
            document = await self.layout.find_one_and_update(
                {"_id": "layout"},
                update,
                return_document=ReturnDocument.AFTER,
                session=session,
            )
        if document is None:
            raise RuntimeError(_METADATA_NOT_INITIALIZED)
        _, epoch = _clock_values(document)
        checked_at = document.get("relay_checked_at")
        if not isinstance(checked_at, datetime):
            raise TypeError("MongoDB did not return its current time")
        return epoch, checked_at

    async def _require(
        self,
        session: AsyncClientSession,
        lease: RelayLease,
        epoch: str,
        now: datetime,
    ) -> None:
        if epoch != lease.database_epoch:
            raise RelayOwnershipLost(
                f"Relay {lease.relay} belongs to an obsolete database epoch"
            )
        document = await self.leases.find_one_and_update(
            {
                "_id": self._lease_id(lease.relay, lease.partition_id),
                "owner_id": lease.owner_id,
                "fencing_token": lease.fencing_token,
                "database_epoch": lease.database_epoch,
                "lease_expires_at": {"$gt": now},
            },
            {"$inc": {"lease_revision": 1}},
            return_document=ReturnDocument.AFTER,
            session=session,
        )
        if document is None:
            raise RelayOwnershipLost(
                f"Relay {lease.relay} no longer owns partition {lease.partition_id}"
            )

    async def _save_cursor(
        self,
        relay: str,
        cursor: int,
        *,
        session: AsyncClientSession | None = None,
    ) -> None:
        try:
            await self.collection.update_one(
                {"_id": relay, "cursor": {"$lte": cursor}},
                {"$set": {"cursor": cursor, "updated_at": datetime.now(UTC)}},
                upsert=True,
                session=session,
            )
        except DuplicateKeyError as error:
            raise CheckpointRegression(
                f"Relay {relay} checkpoint cannot move back to {cursor}"
            ) from error

    async def acquire(
        self,
        relay: str,
        owner_id: str,
        *,
        partition_id: str = "default",
        lease_seconds: float = 30.0,
    ) -> RelayLease | None:
        if (
            not relay
            or not owner_id
            or not partition_id
            or not math.isfinite(lease_seconds)
            or lease_seconds <= 0
        ):
            raise ValueError("Invalid relay lease request")
        async with self._transaction() as session:
            epoch, now = await self._clock_now(session)
            lease_id = self._lease_id(relay, partition_id)
            document = await self.leases.find_one({"_id": lease_id}, session=session)
            active = (
                document is not None
                and document.get("owner_id") is not None
                and document.get("database_epoch") == epoch
                and isinstance(document.get("lease_expires_at"), datetime)
                and document["lease_expires_at"] > now
            )
            if active:
                assert document is not None
                if document["owner_id"] != owner_id:
                    return None
                token = int(document["fencing_token"])
            else:
                token = int(document.get("fencing_token", 0) if document else 0) + 1
            expires = now + timedelta(seconds=lease_seconds)
            await self.leases.update_one(
                {"_id": lease_id},
                {
                    "$set": {
                        "owner_id": owner_id,
                        "fencing_token": token,
                        "database_epoch": epoch,
                        "lease_expires_at": expires,
                        "updated_at": now,
                    },
                    "$inc": {"lease_revision": 1},
                },
                upsert=True,
                session=session,
            )
            return RelayLease(
                relay,
                partition_id,
                owner_id,
                token,
                epoch,
                self._timestamp(expires),
            )

    async def renew(self, lease: RelayLease, *, lease_seconds: float) -> RelayLease:
        if not math.isfinite(lease_seconds) or lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive and finite")
        async with self._transaction() as session:
            epoch, now = await self._clock_now(session)
            await self._require(session, lease, epoch, now)
            expires = now + timedelta(seconds=lease_seconds)
            await self.leases.update_one(
                {
                    "_id": self._lease_id(lease.relay, lease.partition_id),
                    "owner_id": lease.owner_id,
                    "fencing_token": lease.fencing_token,
                },
                {
                    "$set": {"lease_expires_at": expires, "updated_at": now},
                    "$inc": {"lease_revision": 1},
                },
                session=session,
            )
            return RelayLease(
                lease.relay,
                lease.partition_id,
                lease.owner_id,
                lease.fencing_token,
                lease.database_epoch,
                self._timestamp(expires),
            )

    async def release(self, lease: RelayLease) -> None:
        async with self._transaction() as session:
            _, now = await self._clock_now(session)
            await self.leases.update_one(
                {
                    "_id": self._lease_id(lease.relay, lease.partition_id),
                    "owner_id": lease.owner_id,
                    "fencing_token": lease.fencing_token,
                    "database_epoch": lease.database_epoch,
                },
                {
                    "$set": {
                        "owner_id": None,
                        "lease_expires_at": now,
                        "updated_at": now,
                    },
                    "$inc": {"lease_revision": 1},
                },
                session=session,
            )

    async def validate(self, lease: RelayLease) -> None:
        async with self._transaction() as session:
            epoch, now = await self._clock_now(session)
            await self._require(session, lease, epoch, now)

    async def save_fenced(self, lease: RelayLease, cursor: int) -> None:
        async with self._transaction() as session:
            epoch, now = await self._clock_now(session)
            await self._require(session, lease, epoch, now)
            await self._save_cursor(
                checkpoint_key(lease.relay, lease.partition_id), cursor, session=session
            )

    async def load(self, relay: str) -> int:
        document = await self.collection.find_one({"_id": relay})
        return int(document["cursor"]) if document is not None else 0

    async def save(self, relay: str, cursor: int) -> None:
        await self._save_cursor(relay, cursor)


class _MongoDBTransaction:
    def __init__(
        self,
        database: AsyncDatabase,
        bindings: Mapping[str, MongoDBBinding],
        names: Mapping[str, str],
        session: AsyncClientSession,
        sequence: int,
        epoch: str,
        *,
        partition_id: str | None = None,
        tenant_id: str | None = None,
    ):
        self.database = database
        self.bindings = bindings
        self.names = names
        self.session = session
        self.sequence = sequence
        self.epoch = epoch
        self.high_water = sequence
        """Latest committed sequence when this transaction read the clock."""
        self.partition_id, self.tenant_id = partition_id, tenant_id

    def _row_id(self, entity: str, entity_id: str) -> Document:
        if self.partition_id is None:
            return {"entity": entity, "entity_id": entity_id}
        return {
            "partition_id": self.partition_id,
            "entity": entity,
            "entity_id": entity_id,
        }

    @property
    def _versions(self) -> Any:
        name = "versions" if self.partition_id is None else "partition_versions"
        return self.database[self.names[name]]

    async def get_result(self, mutation_id: UUID) -> MutationResult | None:
        document = await self.database[self.names["processed_mutations"]].find_one(
            {"_id": str(mutation_id)}, session=self.session
        )
        return (
            MutationResult.model_validate(document["result"])
            if document is not None
            else None
        )

    async def get_mutation_identity(self, mutation_id: UUID) -> MutationIdentity | None:
        document = await self.database[self.names["processed_mutations"]].find_one(
            {"_id": str(mutation_id)},
            projection={
                "client_id": 1,
                "fingerprint_version": 1,
                "fingerprint": 1,
                "tenant_id": 1,
            },
            session=self.session,
        )
        if document is None:
            return None
        return MutationIdentity(
            client_id=str(document["client_id"]),
            fingerprint_version=document.get("fingerprint_version"),
            fingerprint=document.get("fingerprint"),
            tenant_id=document.get("tenant_id"),
        )

    async def get_version(self, entity: str, entity_id: str) -> int:
        document = await self._versions.find_one(
            {"_id": self._row_id(entity, entity_id)}, session=self.session
        )
        return int(document["version"]) if document is not None else 0

    async def write(self, mutation: Mutation, version: int) -> None:
        binding = self.bindings.get(mutation.entity)
        if binding is None:
            raise ValueError(
                f"No MongoDB binding for registered entity: {mutation.entity}"
            )
        if self.tenant_id is None:
            await binding.write(self.database, self.session, mutation, version)
        else:
            custom: Any = binding
            await custom.write(
                self.database,
                self.session,
                mutation,
                version,
                tenant_id=self.tenant_id,
            )
        row_id = self._row_id(mutation.entity, mutation.entity_id)
        await self._versions.replace_one(
            {"_id": row_id},
            {"_id": row_id, "version": version},
            upsert=True,
            session=self.session,
        )

    async def append_change(self, mutation: Mutation, version: int) -> None:
        self.sequence += 1
        change = {
            "sequence": self.sequence,
            "entity": mutation.entity,
            "entity_id": mutation.entity_id,
            "operation": mutation.operation,
            "payload": mutation.payload,
            "version": version,
            "created_at": datetime.now(UTC),
            "epoch": self.epoch,
        }
        if self.partition_id is None:
            await self.database[self.names["change_log"]].insert_one(
                {"_id": self.sequence, **change}, session=self.session
            )
            await self.database[self.names["clock"]].update_one(
                {"_id": "clock"},
                {"$set": {"sequence": self.sequence}},
                session=self.session,
            )
            return
        await self.database[self.names["partition_change_log"]].insert_one(
            {"partition_id": self.partition_id, **change}, session=self.session
        )
        await self.database[self.names["partitions"]].update_one(
            {"_id": self.partition_id},
            {"$set": {"sequence": self.sequence}},
            session=self.session,
        )

    async def save_result(self, mutation: Mutation, result: MutationResult) -> None:
        document = {
            "_id": str(mutation.mutation_id),
            "client_id": mutation.client_id,
            "fingerprint_version": MUTATION_FINGERPRINT_VERSION,
            "fingerprint": mutation_fingerprint(mutation, tenant_id=self.tenant_id),
            "epoch": self.epoch,
            "result": result.model_dump(mode="json"),
            "processed_at": datetime.now(UTC),
        }
        if self.tenant_id is not None:
            document["tenant_id"] = self.tenant_id
        try:
            await self.database[self.names["processed_mutations"]].insert_one(
                document, session=self.session
            )
        except DuplicateKeyError as error:
            # Mutation IDs are global; another partition committed it first.
            raise RetryableError(
                "A concurrent request committed the same mutation ID",
                reason="storage",
                retry_after=0,
            ) from error


class MongoDBConfig:
    """Register MongoDB collections without performing database I/O."""

    def __init__(self, *, metadata_prefix: str = "sync_", partitioned: bool = False):
        self.metadata_prefix = metadata_prefix
        self.partitioned = partitioned
        self._metadata_names = set(_collection_names(metadata_prefix).values())
        self._bindings: dict[str, MongoCollectionBinding] = {}
        self._entities: dict[str, Entity] = {}

    def register_collection(
        self,
        name: str,
        collection_name: str,
        *,
        fields: Mapping[str, str] | None = None,
        schema: type[BaseModel] | None = None,
        parse_key: Callable[[str], Any] = str,
        value_decoders: Mapping[str, Callable[[Any], Any]] | None = None,
        conflict_policy: ConflictPolicy = optimistic_version,
        tenant_field: str | None = None,
    ) -> MongoCollectionBinding:
        if not name or len(name) > 191 or name in self._bindings:
            raise ValueError(
                "Entity names must be unique and contain 1 to 191 characters"
            )
        if self.partitioned != (tenant_field is not None):
            raise ValueError(
                "tenant_field is required in partitioned mode and not allowed "
                "without it"
            )
        if collection_name in self._metadata_names:
            raise ValueError("Sync metadata collections cannot store business data")
        if any(
            binding.collection_name == collection_name
            for binding in self._bindings.values()
        ):
            raise ValueError(
                "Register a MongoDB collection once to preserve one version history"
            )
        if fields is None:
            if schema is None:
                raise ValueError("Provide fields or a schema for a MongoDB collection")
            fields = {field: field for field in schema.model_fields}
        binding = MongoCollectionBinding(
            collection_name,
            fields=fields,
            parse_key=parse_key,
            value_decoders=value_decoders,
            tenant_field=tenant_field,
        )
        if schema is None:
            definitions: dict[str, Any] = {field: (Any, ...) for field in fields}
            schema = create_model(
                f"{name}Payload",
                __config__=ConfigDict(extra="forbid"),
                **definitions,
            )
        self._bindings[name] = binding
        self._entities[name] = Entity(name, schema, conflict_policy)
        return binding

    def build(
        self,
        database: AsyncDatabase,
        *,
        telemetry: PipelineTelemetry | None = None,
        max_concurrency: int | None = None,
        admission_timeout: float = 1.0,
        max_tenant_concurrency: int | None = None,
    ) -> SyncGateway:
        return SyncGateway(
            MongoDBStore(
                database,
                self._bindings,
                metadata_prefix=self.metadata_prefix,
                telemetry=telemetry,
                partitioned=self.partitioned,
            ),
            EntityRegistry(self._entities.values()),
            telemetry=telemetry,
            max_concurrency=max_concurrency,
            admission_timeout=admission_timeout,
            max_tenant_concurrency=max_tenant_concurrency,
        )

    async def create_collections(self, database: AsyncDatabase) -> None:
        """Create registered collections, SDK collections, and the clock."""
        for binding in self._bindings.values():
            await _ensure_collection(database, binding.collection_name)
        await initialize_mongodb_metadata(
            database,
            metadata_prefix=self.metadata_prefix,
            partitioned=self.partitioned,
        )
