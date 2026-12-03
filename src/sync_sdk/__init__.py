from .client import SyncClient, SyncReport
from .gateway import SyncGateway
from .models import Change, ChangeBatch, Mutation, MutationResult
from .ports import (
    AsyncStoreExecution,
    DispatchTracking,
    EpochAwareStore,
    FeedHead,
    GatewayStore,
    GatewayTransaction,
    LocalStore,
    MutationIdentity,
    MutationIdentityConflict,
    MutationIdentityTracking,
    MutationRejected,
    ProtocolError,
    QueueFull,
    RecoveryRequired,
    RecoveryState,
    RecoveryTracking,
    RetryableError,
    RetryTiming,
    RetryTimingTracking,
    SyncTransport,
)
from .registry import Entity, EntityRegistry
from .scheduling import (
    BlockedMutation,
    MutationDiagnostic,
    QueueSummary,
    SchedulingPolicy,
)
from .store import ForeignKey, SQLiteStore
from .telemetry import NoOpTelemetry, PipelineTelemetry

__all__ = [
    "AsyncStoreExecution",
    "BlockedMutation",
    "Change",
    "ChangeBatch",
    "DispatchTracking",
    "Entity",
    "EntityRegistry",
    "EpochAwareStore",
    "FeedHead",
    "ForeignKey",
    "GatewayStore",
    "GatewayTransaction",
    "LocalStore",
    "Mutation",
    "MutationDiagnostic",
    "MutationIdentity",
    "MutationIdentityConflict",
    "MutationIdentityTracking",
    "MutationRejected",
    "MutationResult",
    "NoOpTelemetry",
    "PipelineTelemetry",
    "ProtocolError",
    "QueueFull",
    "QueueSummary",
    "RecoveryRequired",
    "RecoveryState",
    "RecoveryTracking",
    "RetryTiming",
    "RetryTimingTracking",
    "RetryableError",
    "SQLiteStore",
    "SchedulingPolicy",
    "SyncClient",
    "SyncGateway",
    "SyncReport",
    "SyncTransport",
]


def main() -> None:
    print("Use SyncClient and SQLiteStore to connect to a sync gateway.")
