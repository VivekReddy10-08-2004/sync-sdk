from .client import SyncClient, SyncReport
from .gateway import SyncGateway
from .models import Change, ChangeBatch, Mutation, MutationResult, SyncContext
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
    PartitionedStore,
    PartitioningRequired,
    PartitionRef,
    PartitionTracking,
    ProtocolError,
    QueueFull,
    RecoveryRequired,
    RecoveryState,
    RecoveryTracking,
    RetryableError,
    RetryTiming,
    RetryTimingTracking,
    SyncTransport,
    TenantAuthorizationError,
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
    "PartitionRef",
    "PartitionTracking",
    "PartitionedStore",
    "PartitioningRequired",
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
    "SyncContext",
    "SyncGateway",
    "SyncReport",
    "SyncTransport",
    "TenantAuthorizationError",
]


def main() -> None:
    print("Use SyncClient and SQLiteStore to connect to a sync gateway.")
