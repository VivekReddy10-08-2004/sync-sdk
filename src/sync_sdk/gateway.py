"""Reusable mutation pipeline with no database or web framework imports."""

import time

from pydantic import ValidationError

from .models import (
    MUTATION_FINGERPRINT_VERSION,
    ChangeBatch,
    Mutation,
    MutationResult,
    mutation_fingerprint,
    validate_epoch,
)
from .ports import (
    EpochAwareStore,
    GatewayStore,
    GatewayTransaction,
    MutationIdentityConflict,
    MutationIdentityTracking,
    MutationRejected,
    RecoveryRequired,
)
from .registry import EntityRegistry
from .telemetry import PipelineTelemetry, safe_telemetry

MAX_MUTATIONS_PER_BATCH = 1000


def _check_history(
    *,
    client_epoch: str | None,
    cursor: int | None,
    server_epoch: str | None,
    high_water: int | None,
) -> None:
    """Raise ``RecoveryRequired`` if the client's view contradicts the database."""
    if client_epoch is not None:
        if server_epoch is None:
            raise RecoveryRequired("epoch_withdrawn", client_epoch=client_epoch)
        if client_epoch != server_epoch:
            raise RecoveryRequired(
                "epoch_changed",
                client_epoch=client_epoch,
                server_epoch=server_epoch,
                cursor=cursor,
                high_water=high_water,
            )
    if cursor is not None and high_water is not None and cursor > high_water:
        raise RecoveryRequired(
            "cursor_ahead",
            client_epoch=client_epoch,
            server_epoch=server_epoch,
            cursor=cursor,
            high_water=high_water,
        )


def _check_arguments(epoch: str | None, cursor: int | None) -> None:
    if epoch is not None:
        validate_epoch(epoch)
    if cursor is not None and (isinstance(cursor, bool) or cursor < 0):
        raise ValueError("cursor must be a non-negative integer")


class SyncGateway:
    supports_epochs = True
    """Accepts the client's ``epoch`` and ``cursor`` (see ``supports_epochs``)."""

    def __init__(
        self,
        store: GatewayStore,
        entities: EntityRegistry,
        *,
        telemetry: PipelineTelemetry | None = None,
    ):
        self.store, self.entities = store, entities
        self.telemetry = safe_telemetry(telemetry)

    async def apply_mutations(
        self,
        mutations: list[Mutation],
        *,
        epoch: str | None = None,
        cursor: int | None = None,
    ) -> list[MutationResult]:
        """Apply a batch atomically and return one result per mutation.

        ``epoch`` and ``cursor`` describe the history the client last synced
        with. When given, they are checked under the write lock before
        anything is applied: a different epoch, or a cursor beyond the latest
        committed change, raises ``RecoveryRequired`` and applies nothing.
        """
        if len(mutations) > MAX_MUTATIONS_PER_BATCH:
            raise ValueError(
                f"A mutation batch cannot exceed {MAX_MUTATIONS_PER_BATCH} items"
            )
        _check_arguments(epoch, cursor)
        started = time.perf_counter()
        results: list[MutationResult] = []
        outcome = "ok"
        with self.telemetry.span(
            "sync.gateway.apply", {"sync.batch.size": len(mutations)}
        ) as span:
            try:
                async with self.store.transaction() as transaction:
                    _check_history(
                        client_epoch=epoch,
                        cursor=cursor,
                        server_epoch=getattr(transaction, "epoch", None),
                        high_water=getattr(transaction, "high_water", None),
                    )
                    for mutation in mutations:
                        result, is_new = await self._apply_mutation(
                            transaction, mutation
                        )
                        if is_new:
                            await transaction.save_result(mutation, result)
                        results.append(result)
            except RecoveryRequired as error:
                outcome = "recovery_required"
                self.telemetry.count(
                    "sync.gateway.recovery_required",
                    attributes={"sync.recovery.reason": error.reason},
                )
                raise
            except Exception:
                outcome = "error"
                self.telemetry.count("sync.gateway.batch.failures")
                raise
            finally:
                self.telemetry.record(
                    "sync.gateway.batch.duration",
                    (time.perf_counter() - started) * 1000,
                    {"sync.outcome": outcome},
                )
                span.set_attribute("sync.outcome", outcome)

            for mutation, result in zip(mutations, results, strict=True):
                attributes = {
                    "sync.entity": mutation.entity,
                    "sync.operation": mutation.operation,
                    "sync.mutation.status": result.status,
                }
                self.telemetry.count("sync.gateway.mutations", attributes=attributes)
                span.add_event("sync.mutation.result", attributes)
                if result.status == "conflict":
                    self.telemetry.count(
                        "sync.gateway.conflicts",
                        attributes={"sync.entity": mutation.entity},
                    )
                elif result.status == "rejected":
                    self.telemetry.count(
                        "sync.gateway.failed_mutations",
                        attributes={
                            "sync.entity": mutation.entity,
                            "sync.mutation.status": result.status,
                        },
                    )
            return results

    async def _apply_mutation(
        self, transaction: GatewayTransaction, mutation: Mutation
    ) -> tuple[MutationResult, bool]:
        existing = await transaction.get_result(mutation.mutation_id)
        if existing is not None:
            if isinstance(transaction, MutationIdentityTracking):
                identity = await transaction.get_mutation_identity(
                    mutation.mutation_id
                )
                if identity is None or identity.client_id != mutation.client_id:
                    raise MutationIdentityConflict(mutation.mutation_id)
                if identity.fingerprint is not None and (
                    identity.fingerprint_version != MUTATION_FINGERPRINT_VERSION
                    or identity.fingerprint != mutation_fingerprint(mutation)
                ):
                    raise MutationIdentityConflict(mutation.mutation_id)
                if (
                    identity.fingerprint is None
                    and identity.fingerprint_version is not None
                ):
                    raise MutationIdentityConflict(mutation.mutation_id)
            return existing, False

        entity = self.entities.get(mutation.entity)
        rejection = None
        if entity is None:
            rejection = "Entity is not registered"
        else:
            try:
                mutation = entity.validate(mutation)
            except ValidationError:
                rejection = "Payload failed entity validation"

        if rejection:
            return (
                MutationResult(
                    mutation_id=mutation.mutation_id,
                    status="rejected",
                    message=rejection,
                ),
                True,
            )

        assert entity is not None
        version = await transaction.get_version(mutation.entity, mutation.entity_id)
        conflict = entity.conflict_policy(mutation, version)
        if conflict:
            return (
                MutationResult(
                    mutation_id=mutation.mutation_id,
                    status="conflict",
                    server_version=version,
                    message=conflict,
                ),
                True,
            )

        version += 1
        try:
            await transaction.write(mutation, version)
        except MutationRejected as error:
            return (
                MutationResult(
                    mutation_id=mutation.mutation_id,
                    status="rejected",
                    message=str(error),
                ),
                True,
            )

        await transaction.append_change(mutation, version)
        return (
            MutationResult(
                mutation_id=mutation.mutation_id,
                status="applied",
                server_version=version,
            ),
            True,
        )

    async def get_changes(
        self, cursor: int, limit: int = 100, *, epoch: str | None = None
    ) -> ChangeBatch:
        """Return committed changes after ``cursor``.

        With an epoch-aware store, the page carries the database ``epoch``
        and ``high_water`` mark, and the request is refused with
        ``RecoveryRequired`` if ``epoch`` differs from the database's or
        ``cursor`` is beyond the latest committed change. The cursor check
        applies even when the client sends no epoch.
        """
        if cursor < 0 or not 1 <= limit <= 1000:
            raise ValueError("Invalid cursor or page limit")
        _check_arguments(epoch, None)

        started = time.perf_counter()
        with self.telemetry.span(
            "sync.gateway.pull", {"sync.cursor": cursor, "sync.page.limit": limit}
        ) as span:
            try:
                page = await self.store.get_changes(cursor, limit)
                if isinstance(self.store, EpochAwareStore):
                    # Read after the page: the head only moves forward, so it
                    # covers every change in the page and labels it with the
                    # epoch current at the end of the read.
                    head = await self.store.feed_head()
                    _check_history(
                        client_epoch=epoch,
                        cursor=cursor,
                        server_epoch=head.epoch,
                        high_water=head.sequence,
                    )
                    page = page.model_copy(
                        update={"epoch": head.epoch, "high_water": head.sequence}
                    )
                else:
                    _check_history(
                        client_epoch=epoch,
                        cursor=None,
                        server_epoch=None,
                        high_water=None,
                    )
            except RecoveryRequired as error:
                self.telemetry.count(
                    "sync.gateway.recovery_required",
                    attributes={"sync.recovery.reason": error.reason},
                )
                raise
            except Exception:
                self.telemetry.count("sync.gateway.pull.failures")
                raise
            finally:
                self.telemetry.record(
                    "sync.gateway.pull.duration",
                    (time.perf_counter() - started) * 1000,
                )
            span.set_attribute("sync.changes.returned", len(page.changes))
            span.set_attribute("sync.has_more", page.has_more)
            self.telemetry.count("sync.gateway.changes.returned", len(page.changes))
            return page

    async def health_check(self) -> bool:
        return await self.store.health_check()
