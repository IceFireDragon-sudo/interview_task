"""Track failed payment message processing.

Revision ID: c92162af4c76
Revises: 8d923c0a74ee
"""

import sqlalchemy as sa
from alembic import op


revision = "c92162af4c76"
down_revision = "8d923c0a74ee"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "payments",
        sa.Column("processing_failures", sa.Integer(), nullable=False, server_default=sa.text("0")),
    )
    op.add_column("payments", sa.Column("processing_error", sa.String(1000), nullable=True))


def downgrade() -> None:
    op.drop_column("payments", "processing_error")
    op.drop_column("payments", "processing_failures")
