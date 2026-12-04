"""Add tenant partition metadata and processed-mutation tenants.

The partition tables stay empty in single-partition databases. Partitioned
mode is for new databases: this revision never converts an existing history.

Revision ID: 5e9c3b7a1d24
Revises: d2b8a6f4c901
"""

import sqlalchemy as sa
from alembic import op

revision = "5e9c3b7a1d24"
down_revision = "d2b8a6f4c901"
branch_labels = None
depends_on = None


def upgrade():
    with op.batch_alter_table("sync_processed_mutations") as batch:
        batch.add_column(sa.Column("tenant_id", sa.String(191), nullable=True))
    op.create_table(
        "sync_layout",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("epoch", sa.String(64), nullable=False),
        sa.Column("layout_version", sa.Integer(), nullable=False),
        sa.Column("max_partitions", sa.Integer(), nullable=False),
    )
    op.create_table(
        "sync_partitions",
        sa.Column("partition_id", sa.String(64), primary_key=True),
        sa.Column("tenant_id", sa.String(191), nullable=False, unique=True),
        sa.Column("layout_version", sa.Integer(), nullable=False),
        sa.Column("sequence", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_table(
        "sync_partition_versions",
        sa.Column("partition_id", sa.String(64), primary_key=True),
        sa.Column("entity", sa.String(191), primary_key=True),
        sa.Column("entity_id", sa.String(191), primary_key=True),
        sa.Column("version", sa.Integer(), nullable=False),
    )
    op.create_table(
        "sync_partition_change_log",
        sa.Column("partition_id", sa.String(64), primary_key=True),
        sa.Column("sequence", sa.Integer(), primary_key=True, autoincrement=False),
        sa.Column("entity", sa.String(191), nullable=False),
        sa.Column("entity_id", sa.String(191), nullable=False),
        sa.Column("operation", sa.String(16), nullable=False),
        sa.Column("payload", sa.JSON(), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("epoch", sa.String(64), nullable=False),
    )
    op.create_table(
        "sync_partition_capture_checkpoints",
        sa.Column("partition_id", sa.String(64), primary_key=True),
        sa.Column("entity", sa.String(191), primary_key=True),
        sa.Column("scanned_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_table(
        "sync_partition_captured_rows",
        sa.Column("partition_id", sa.String(64), primary_key=True),
        sa.Column("entity", sa.String(191), primary_key=True),
        sa.Column("entity_id", sa.String(191), primary_key=True),
        sa.Column("payload", sa.JSON(), nullable=False),
    )


def downgrade():
    # A partitioned database has no single-partition history to fall back to.
    if op.get_bind().scalar(sa.text("SELECT COUNT(*) FROM sync_layout")):
        raise RuntimeError("A partitioned database cannot be downgraded")
    op.drop_table("sync_partition_captured_rows")
    op.drop_table("sync_partition_capture_checkpoints")
    op.drop_table("sync_partition_change_log")
    op.drop_table("sync_partition_versions")
    op.drop_table("sync_partitions")
    op.drop_table("sync_layout")
    with op.batch_alter_table("sync_processed_mutations") as batch:
        batch.drop_column("tenant_id")
