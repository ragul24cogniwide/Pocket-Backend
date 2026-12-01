"""Blocking people and reporting abuse (blocks.py)

Revision ID: 0003_blocks_reports
Revises: 0002_devices
Create Date: 2026-12-01

Two new tables. The app's startup (init_db's create_all) may already have created them, so each
is created only if it isn't there yet.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "0003_blocks_reports"
down_revision: Union[str, Sequence[str], None] = "0002_devices"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def _has_table(name: str) -> bool:
    return name in sa.inspect(op.get_bind()).get_table_names()


def upgrade() -> None:
    if not _has_table("user_blocks"):
        op.create_table(
            "user_blocks",
            sa.Column("id", sa.String(36), primary_key=True),
            sa.Column("blocker_id", sa.String(64), sa.ForeignKey("users.id", ondelete="CASCADE"), nullable=False),
            sa.Column("blocked_id", sa.String(64), sa.ForeignKey("users.id", ondelete="CASCADE"), nullable=False),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
            sa.UniqueConstraint("blocker_id", "blocked_id", name="uq_user_block"),
        )
        op.create_index("ix_user_blocks_blocker_id", "user_blocks", ["blocker_id"])
        op.create_index("ix_user_blocks_blocked_id", "user_blocks", ["blocked_id"])

    if not _has_table("abuse_reports"):
        op.create_table(
            "abuse_reports",
            sa.Column("id", sa.String(36), primary_key=True),
            sa.Column("reporter_id", sa.String(64), nullable=False),
            sa.Column("reported_user_id", sa.String(64), nullable=True),
            sa.Column("group_id", sa.String(64), nullable=True),
            sa.Column("reason", sa.String(40), nullable=False),
            sa.Column("details", sa.Text(), nullable=True),
            sa.Column("evidence", sa.Text(), nullable=True),
            sa.Column("status", sa.String(16), nullable=False),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        )
        op.create_index("ix_abuse_reports_reporter_id", "abuse_reports", ["reporter_id"])
        op.create_index("ix_abuse_reports_reported_user_id", "abuse_reports", ["reported_user_id"])
        op.create_index("ix_abuse_reports_created_at", "abuse_reports", ["created_at"])


def downgrade() -> None:
    op.drop_table("abuse_reports")
    op.drop_table("user_blocks")
