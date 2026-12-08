"""Add durable PostgreSQL recovery snapshot sessions and retention pins.

Revision ID: f7b2d1c84a90
Revises: e4a1c9d72b30
"""

import sqlalchemy as sa
from alembic import op

revision = "f7b2d1c84a90"
down_revision = "e4a1c9d72b30"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "sync_snapshot_sessions",
        sa.Column("snapshot_id", sa.String(128), primary_key=True),
        sa.Column("partition_id", sa.String(64), nullable=True),
        sa.Column("projection", sa.String(128), nullable=False),
        sa.Column("epoch", sa.String(64), nullable=False),
        sa.Column("layout_version", sa.Integer(), nullable=True),
        sa.Column("high_water", sa.Integer(), nullable=False),
        sa.Column("record_count", sa.Integer(), nullable=False),
        sa.Column("checksum", sa.String(64), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_table(
        "sync_snapshot_records",
        sa.Column("snapshot_id", sa.String(128), primary_key=True),
        sa.Column("ordinal", sa.Integer(), primary_key=True),
        sa.Column("entity", sa.String(191), nullable=False),
        sa.Column("entity_id", sa.String(191), nullable=False),
        sa.Column("payload", sa.JSON(), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
    )
    op.create_table(
        "sync_retention_pins",
        sa.Column("snapshot_id", sa.String(128), primary_key=True),
        sa.Column("partition_id", sa.String(64), nullable=True),
        sa.Column("epoch", sa.String(64), nullable=False),
        sa.Column("cursor", sa.Integer(), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
    )


def downgrade():
    op.drop_table("sync_retention_pins")
    op.drop_table("sync_snapshot_records")
    op.drop_table("sync_snapshot_sessions")
