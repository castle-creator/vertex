"""Create sync jobs."""

from alembic import op
import sqlalchemy as sa


revision = "a0260c14a840"
down_revision = "6a101200f18e"
branch_labels = None
depends_on = None


def upgrade():
    """Allow one running and one pending job per product."""
    op.create_table(
        "sync_jobs",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("shopify_product_id", sa.Text(), nullable=False),
        sa.Column("trigger_type", sa.Text(), nullable=False),
        sa.Column(
            "status", sa.Text(), server_default="pending", nullable=False
        ),
        sa.Column(
            "created_at", sa.DateTime(timezone=True),
            server_default=sa.func.now(), nullable=False,
        ),
        sa.CheckConstraint(
            "status IN ('pending', 'running', 'succeeded', 'failed')",
            name="ck_sync_jobs_status",
        ),
        sa.CheckConstraint(
            "trigger_type IN ('manual', 'webhook', 'scheduled')",
            name="ck_sync_jobs_trigger_type",
        ),
    )
    op.create_index(
        "uq_sync_jobs_active_product_status",
        "sync_jobs",
        ["shopify_product_id", "status"],
        unique=True,
        postgresql_where=sa.text("status IN ('pending', 'running')"),
    )


def downgrade():
    """Remove the job queue and its index."""
    op.drop_table("sync_jobs")
