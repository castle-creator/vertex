"""Link sync attempts to jobs."""

from alembic import op
import sqlalchemy as sa


revision = "810075e70a98"
down_revision = "a0260c14a840"
branch_labels = None
depends_on = None


def upgrade():
    """Preserve historical and direct CLI attempts without job IDs."""
    op.add_column(
        "sync_attempts", sa.Column("sync_job_id", sa.Integer(), nullable=True)
    )
    op.create_index(
        "ix_sync_attempts_sync_job_id", "sync_attempts", ["sync_job_id"]
    )
    op.create_foreign_key(
        "fk_sync_attempts_sync_job_id", "sync_attempts", "sync_jobs",
        ["sync_job_id"], ["id"],
    )


def downgrade():
    """Remove job links while retaining the attempts."""
    op.drop_constraint(
        "fk_sync_attempts_sync_job_id", "sync_attempts", type_="foreignkey"
    )
    op.drop_index("ix_sync_attempts_sync_job_id", table_name="sync_attempts")
    op.drop_column("sync_attempts", "sync_job_id")
