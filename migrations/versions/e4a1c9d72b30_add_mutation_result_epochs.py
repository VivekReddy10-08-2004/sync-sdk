"""Record database epoch with processed mutation results.

Revision ID: e4a1c9d72b30
Revises: a72d904be183
"""

import sqlalchemy as sa
from alembic import op

revision = "e4a1c9d72b30"
down_revision = "a72d904be183"
branch_labels = None
depends_on = None


def upgrade():
    with op.batch_alter_table("sync_processed_mutations") as batch:
        batch.add_column(sa.Column("epoch", sa.String(64), nullable=True))


def downgrade():
    with op.batch_alter_table("sync_processed_mutations") as batch:
        batch.drop_column("epoch")
