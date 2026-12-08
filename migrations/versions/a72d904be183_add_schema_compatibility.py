"""Add the server-metadata compatibility marker.

Revision ID: a72d904be183
Revises: 5e9c3b7a1d24
"""

import sqlalchemy as sa
from alembic import op

revision = "a72d904be183"
down_revision = "5e9c3b7a1d24"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "sync_schema_compatibility",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("schema_version", sa.Integer(), nullable=False),
        sa.Column("minimum_gateway_version", sa.String(64), nullable=False),
        sa.Column("migration_state", sa.String(32), nullable=False),
        sa.Column("deployment_mode", sa.String(32), nullable=False),
    )
    connection = op.get_bind()
    clock = connection.scalar(sa.text("SELECT COUNT(*) FROM sync_clock"))
    layout = connection.scalar(sa.text("SELECT COUNT(*) FROM sync_layout"))
    if bool(clock) == bool(layout):
        raise RuntimeError(
            "Cannot identify a complete single-partition or partitioned history"
        )
    connection.execute(
        sa.text(
            """
            INSERT INTO sync_schema_compatibility
                (id, schema_version, minimum_gateway_version,
                 migration_state, deployment_mode)
            VALUES
                (1, 1, '0.3.0a1', 'ready', :deployment_mode)
            """
        ),
        {"deployment_mode": "partitioned" if layout else "single"},
    )


def downgrade():
    op.drop_table("sync_schema_compatibility")
