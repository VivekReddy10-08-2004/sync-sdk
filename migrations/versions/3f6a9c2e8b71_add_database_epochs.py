"""Add database epochs to sync metadata and the change log.

Revision ID: 3f6a9c2e8b71
Revises: 9b3e7d4a2c15

The epoch identifies the database's history. This migration gives an existing
database its first epoch. It does not rotate epochs: after restoring a backup,
call ``rotate_sync_epoch(engine)`` before serving clients.
"""

from uuid import uuid4

import sqlalchemy as sa
from alembic import op

revision = "3f6a9c2e8b71"
down_revision = "9b3e7d4a2c15"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("sync_clock", sa.Column("epoch", sa.String(64), nullable=True))
    op.add_column("sync_change_log", sa.Column("epoch", sa.String(64), nullable=True))
    op.execute(
        sa.text("UPDATE sync_clock SET epoch = :epoch WHERE epoch IS NULL").bindparams(
            epoch=uuid4().hex
        )
    )


def downgrade():
    with op.batch_alter_table("sync_change_log") as batch:
        batch.drop_column("epoch")
    with op.batch_alter_table("sync_clock") as batch:
        batch.drop_column("epoch")
