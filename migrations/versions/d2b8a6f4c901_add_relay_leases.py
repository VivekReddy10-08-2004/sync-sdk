"""Add durable relay ownership leases and fencing tokens.

Revision ID: d2b8a6f4c901
Revises: 7c4e2a1f9d30
"""

import sqlalchemy as sa
from alembic import op

revision = "d2b8a6f4c901"
down_revision = "7c4e2a1f9d30"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "sync_relay_leases",
        sa.Column("relay", sa.String(191), primary_key=True),
        sa.Column("partition_id", sa.String(191), primary_key=True),
        sa.Column("owner_id", sa.String(191), nullable=True),
        sa.Column("fencing_token", sa.Integer(), nullable=False),
        sa.Column("database_epoch", sa.String(64), nullable=False),
        sa.Column("lease_expires_at", sa.Float(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )


def downgrade():
    op.drop_table("sync_relay_leases")
