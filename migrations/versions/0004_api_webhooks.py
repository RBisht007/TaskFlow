"""Add API key roles and webhook delivery attempt history.

Revision ID: 0004_api_webhooks
Revises: 0003_scheduled_dispatch
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0004_api_webhooks"
down_revision: str | None = "0003_scheduled_dispatch"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "api_keys",
        sa.Column("role", sa.String(20), server_default="viewer", nullable=False),
    )
    op.create_check_constraint(
        "valid_role",
        "api_keys",
        "role IN ('admin', 'operator', 'viewer')",
    )
    op.add_column("webhook_deliveries", sa.Column("locked_at", sa.DateTime(timezone=True)))
    op.create_index(
        "ix_webhook_deliveries_status_locked_at",
        "webhook_deliveries",
        ["status", "locked_at"],
    )
    op.create_table(
        "webhook_delivery_attempts",
        sa.Column("delivery_id", sa.Uuid(), nullable=False),
        sa.Column(
            "attempted_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column("response_status", sa.Integer(), nullable=True),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("duration_ms", sa.Integer(), nullable=False),
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.CheckConstraint("duration_ms >= 0", name="valid_duration"),
        sa.ForeignKeyConstraint(
            ["delivery_id"],
            ["webhook_deliveries.id"],
            name="fk_webhook_delivery_attempts_delivery_id_webhook_deliveries",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_webhook_delivery_attempts"),
    )
    op.create_index(
        "ix_webhook_delivery_attempts_delivery_attempted",
        "webhook_delivery_attempts",
        ["delivery_id", "attempted_at"],
    )


def downgrade() -> None:
    op.drop_index("ix_webhook_deliveries_status_locked_at", table_name="webhook_deliveries")
    op.drop_index(
        "ix_webhook_delivery_attempts_delivery_attempted",
        table_name="webhook_delivery_attempts",
    )
    op.drop_table("webhook_delivery_attempts")
    op.drop_column("webhook_deliveries", "locked_at")
    op.drop_constraint("valid_role", "api_keys", type_="check")
    op.drop_column("api_keys", "role")
