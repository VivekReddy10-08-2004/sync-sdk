"""Embed the service without HTTP or a web framework."""

from typing import Any

from ..models import ChangeBatch, Mutation, MutationResult, SyncContext
from ..ports import RemoteStore, supports_epochs, supports_partitions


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
