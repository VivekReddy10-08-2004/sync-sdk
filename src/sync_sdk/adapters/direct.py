"""Embed the service without HTTP or a web framework."""

from typing import Any
from uuid import UUID

from ..models import (
    ChangeBatch,
    Mutation,
    MutationHistory,
    MutationResult,
    SnapshotDescriptor,
    SnapshotPage,
    SyncContext,
)
from ..ports import (
    RemoteStore,
    SnapshotUnsupported,
    supports_epochs,
    supports_mutation_history,
    supports_partitions,
    supports_snapshots,
)


class DirectTransport:
    """Call a ``RemoteStore`` in process.

    Epochs, cursors, and partition scopes are passed through when the remote
    store supports them (``SyncGateway`` does); otherwise it is called exactly
    as before. ``context`` is the trusted identity for a partitioned gateway:
    the embedding application establishes it once, from its own
    authentication, for this transport's whole lifetime.
    """

    def __init__(self, gateway: RemoteStore, *, context: SyncContext | None = None):
        self.gateway = gateway
        self.context = context
        self.supports_epochs = supports_epochs(gateway)
        self.supports_partitions = supports_partitions(gateway)
        self.supports_mutation_history = supports_mutation_history(gateway)
        self.supports_snapshots = supports_snapshots(gateway)
        if context is not None and not self.supports_partitions:
            raise ValueError("This gateway cannot enforce a sync context")

    def _scope(self, partition: str | None, layout: int | None) -> dict[str, Any]:
        if not self.supports_partitions:
            return {}
        return {"partition": partition, "layout": layout, "context": self.context}

    async def push(
        self,
        mutations: list[Mutation],
        *,
        epoch: str | None = None,
        cursor: int | None = None,
        partition: str | None = None,
        layout: int | None = None,
    ) -> list[MutationResult]:
        if self.supports_epochs:
            gateway: Any = self.gateway
            return await gateway.apply_mutations(
                mutations, epoch=epoch, cursor=cursor, **self._scope(partition, layout)
            )
        return await self.gateway.apply_mutations(mutations)

    async def pull(
        self,
        cursor: int,
        limit: int,
        *,
        epoch: str | None = None,
        partition: str | None = None,
        layout: int | None = None,
    ) -> ChangeBatch:
        if self.supports_epochs:
            gateway: Any = self.gateway
            return await gateway.get_changes(
                cursor, limit, epoch=epoch, **self._scope(partition, layout)
            )
        return await self.gateway.get_changes(cursor, limit)

    async def mutation_history(
        self,
        mutation_id: UUID,
        *,
        client_id: str,
        fingerprint_version: int,
        fingerprint: str,
        partition: str | None = None,
        layout: int | None = None,
    ) -> MutationHistory:
        if not self.supports_mutation_history:
            return MutationHistory(state="history_unavailable")
        gateway: Any = self.gateway
        return await gateway.mutation_history(
            mutation_id,
            client_id=client_id,
            fingerprint_version=fingerprint_version,
            fingerprint=fingerprint,
            **self._scope(partition, layout),
        )

    async def create_snapshot(
        self,
        projection: str,
        *,
        partition: str | None = None,
        layout: int | None = None,
    ) -> SnapshotDescriptor:
        if not self.supports_snapshots:
            raise SnapshotUnsupported()
        gateway: Any = self.gateway
        return await gateway.create_snapshot(
            projection, **self._scope(partition, layout)
        )

    async def read_snapshot(
        self,
        snapshot_id: str,
        page_token: str | None,
        limit: int,
        *,
        partition: str | None = None,
        layout: int | None = None,
    ) -> SnapshotPage:
        if not self.supports_snapshots:
            raise SnapshotUnsupported()
        gateway: Any = self.gateway
        return await gateway.read_snapshot(
            snapshot_id,
            page_token,
            limit,
            **self._scope(partition, layout),
        )

    async def close_snapshot(
        self,
        snapshot_id: str,
        *,
        partition: str | None = None,
        layout: int | None = None,
    ) -> None:
        if not self.supports_snapshots:
            raise SnapshotUnsupported()
        gateway: Any = self.gateway
        await gateway.close_snapshot(snapshot_id, **self._scope(partition, layout))
