"""Add durable progress for the post-commit event relay.

Revision ID: 9b3e7d4a2c15
Revises: 6f0d71d96d1a
"""

import sqlalchemy as sa
from alembic import op

revision = "9b3e7d4a2c15"
down_revision = "6f0d71d96d1a"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "sync_relay_checkpoints",
        sa.Column("relay", sa.String(191), primary_key=True),
        sa.Column("cursor", sa.Integer(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )


def downgrade():
    op.drop_table("sync_relay_checkpoints")
