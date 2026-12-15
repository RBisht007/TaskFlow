"""Track durable job dispatch for scheduler recovery.

Revision ID: 0003_scheduled_dispatch
Revises: 0002_reliability
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0003_scheduled_dispatch"
down_revision: str | None = "0002_reliability"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("jobs", sa.Column("dispatched_at", sa.DateTime(timezone=True)))
    op.create_index(
        "ix_jobs_queue_status_dispatched",
        "jobs",
        ["queue_name", "status", "dispatched_at"],
    )


def downgrade() -> None:
    op.drop_index("ix_jobs_queue_status_dispatched", table_name="jobs")
    op.drop_column("jobs", "dispatched_at")
