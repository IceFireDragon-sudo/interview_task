"""Track webhook delivery.

Revision ID: 8d923c0a74ee
Revises: a3e044be3c52
"""

from alembic import op
import sqlalchemy as sa


revision = "8d923c0a74ee"
down_revision = "a3e044be3c52"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "payments",
        sa.Column("webhook_attempts", sa.Integer(), nullable=False, server_default=sa.text("0")),
    )
    op.add_column(
        "payments",
        sa.Column("webhook_delivered", sa.Boolean(), nullable=False, server_default=sa.false()),
    )


def downgrade() -> None:
    op.drop_column("payments", "webhook_delivered")
    op.drop_column("payments", "webhook_attempts")
