"""Add durable worker and outbox claim state.

Revision ID: 0002_reliability
Revises: 0001_initial
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0002_reliability"
down_revision: str | None = "0001_initial"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("jobs", sa.Column("locked_by", sa.String(200), nullable=True))
    op.add_column("jobs", sa.Column("locked_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column(
        "outbox_events", sa.Column("locked_at", sa.DateTime(timezone=True), nullable=True)
    )
    op.add_column("outbox_events", sa.Column("last_error", sa.Text(), nullable=True))
    op.create_index("ix_jobs_status_locked_at", "jobs", ["status", "locked_at"])
    op.create_index("ix_outbox_events_status_locked_at", "outbox_events", ["status", "locked_at"])


def downgrade() -> None:
    op.drop_index("ix_outbox_events_status_locked_at", table_name="outbox_events")
    op.drop_index("ix_jobs_status_locked_at", table_name="jobs")
    op.drop_column("outbox_events", "last_error")
    op.drop_column("outbox_events", "locked_at")
    op.drop_column("jobs", "locked_at")
    op.drop_column("jobs", "locked_by")
