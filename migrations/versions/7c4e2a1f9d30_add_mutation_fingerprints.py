"""Add mutation fingerprints for verified idempotent replay.

Revision ID: 7c4e2a1f9d30
Revises: 3f6a9c2e8b71

Existing rows stay NULL because their original mutation bodies are unavailable.
They can verify their stored client identity but not historical payload content.
"""

import sqlalchemy as sa
from alembic import op

revision = "7c4e2a1f9d30"
down_revision = "3f6a9c2e8b71"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "sync_processed_mutations",
        sa.Column("fingerprint_version", sa.Integer(), nullable=True),
    )
    op.add_column(
        "sync_processed_mutations",
        sa.Column("fingerprint", sa.String(64), nullable=True),
    )


def downgrade():
    with op.batch_alter_table("sync_processed_mutations") as batch:
        batch.drop_column("fingerprint")
        batch.drop_column("fingerprint_version")
