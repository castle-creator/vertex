"""Hold jobs for retry or recovery."""

from alembic import op
import sqlalchemy as sa


revision = "bc0a1a64aaf5"
down_revision = "810075e70a98"
branch_labels = None
depends_on = None


def upgrade():
    """Reserve a product while its job waits for retry or recovery."""
    op.drop_constraint("ck_sync_jobs_status", "sync_jobs", type_="check")
    op.create_check_constraint(
        "ck_sync_jobs_status", "sync_jobs",
        "status IN ('pending', 'running', 'succeeded', 'failed', "
        "'retry_pending', 'recovery_pending')",
    )
    op.create_index(
        "uq_sync_jobs_blocking_product",
        "sync_jobs",
        ["shopify_product_id"],
        unique=True,
        postgresql_where=sa.text(
            "status IN ('running', 'retry_pending', 'recovery_pending')"
        ),
    )


def downgrade():
    """Refuse to lose waiting jobs that the previous schema cannot store."""
    op.drop_constraint("ck_sync_jobs_status", "sync_jobs", type_="check")
    op.create_check_constraint(
        "ck_sync_jobs_status", "sync_jobs",
        "status IN ('pending', 'running', 'succeeded', 'failed')",
    )
    op.drop_index("uq_sync_jobs_blocking_product", table_name="sync_jobs")
