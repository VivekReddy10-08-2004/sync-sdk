"""Persistent server-metadata compatibility contract."""

from dataclasses import dataclass
from importlib.metadata import version

from packaging.version import InvalidVersion, Version

SERVER_SCHEMA_VERSION = 1
PROTOCOL_VERSION = 1
GATEWAY_VERSION = version("offline-sync-sdk")
MINIMUM_GATEWAY_VERSION = GATEWAY_VERSION
MIGRATION_READY = "ready"
MIGRATION_IN_PROGRESS = "migrating"


class SchemaCompatibilityError(RuntimeError):
    """The gateway cannot safely operate on the persisted SDK metadata."""


@dataclass(frozen=True)
class SchemaCompatibility:
    schema_version: int
    minimum_gateway_version: str
    migration_state: str
    deployment_mode: str


def validate_schema_compatibility(
    compatibility: SchemaCompatibility,
    *,
    partitioned: bool,
    gateway_version: str = GATEWAY_VERSION,
) -> None:
    """Reject metadata this gateway cannot safely serve."""
    if compatibility.schema_version != SERVER_SCHEMA_VERSION:
        raise SchemaCompatibilityError(
            f"Unsupported sync metadata schema {compatibility.schema_version}; "
            f"this gateway supports {SERVER_SCHEMA_VERSION}"
        )
    if compatibility.migration_state != MIGRATION_READY:
        raise SchemaCompatibilityError(
            f"Sync metadata migration is {compatibility.migration_state!r}, not ready"
        )
    expected_mode = "partitioned" if partitioned else "single"
    if compatibility.deployment_mode != expected_mode:
        raise SchemaCompatibilityError(
            f"Sync metadata is not initialized for {expected_mode!r} deployment; "
            f"database mode is {compatibility.deployment_mode!r}"
        )
    try:
        current = Version(gateway_version)
        minimum = Version(compatibility.minimum_gateway_version)
    except InvalidVersion as error:
        raise SchemaCompatibilityError(
            "Sync metadata contains an invalid gateway version"
        ) from error
    if current < minimum:
        raise SchemaCompatibilityError(
            f"Gateway {current} is older than required version {minimum}"
        )
