"""Embed the service without HTTP or a web framework."""

from typing import Any

from ..models import ChangeBatch, Mutation, MutationResult
from ..ports import RemoteStore, supports_epochs


class DirectTransport:
    """Call a ``RemoteStore`` in process.

    Epochs and cursors are passed through when the remote store supports them
    (``SyncGateway`` does); otherwise it is called exactly as before.
    """

    def __init__(self, gateway: RemoteStore):
        self.gateway = gateway
        self.supports_epochs = supports_epochs(gateway)

    async def push(
        self,
        mutations: list[Mutation],
        *,
        epoch: str | None = None,
        cursor: int | None = None,
    ) -> list[MutationResult]:
        if self.supports_epochs:
            gateway: Any = self.gateway
            return await gateway.apply_mutations(mutations, epoch=epoch, cursor=cursor)
        return await self.gateway.apply_mutations(mutations)

    async def pull(
        self, cursor: int, limit: int, *, epoch: str | None = None
    ) -> ChangeBatch:
        if self.supports_epochs:
            gateway: Any = self.gateway
            return await gateway.get_changes(cursor, limit, epoch=epoch)
        return await self.gateway.get_changes(cursor, limit)
