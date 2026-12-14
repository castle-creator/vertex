"""SQLAlchemy models for Vertex's durable sync state."""

from datetime import datetime

from sqlalchemy import (
    CheckConstraint, DateTime, ForeignKey, Index, Text, func, text,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    """Collect the metadata for Vertex's database tables."""


BLOCKING_JOB_STATUSES = ("running", "retry_pending", "recovery_pending")


class SyncJob(Base):
    """One product refresh, with at most one queued successor."""

    __tablename__ = "sync_jobs"
    __table_args__ = (
        CheckConstraint(
            "trigger_type IN ('manual', 'webhook', 'scheduled')",
            name="ck_sync_jobs_trigger_type",
        ),
        CheckConstraint(
            "status IN ('pending', 'running', 'succeeded', 'failed', "
            "'retry_pending', 'recovery_pending')",
            name="ck_sync_jobs_status",
        ),
        Index(
            "uq_sync_jobs_active_product_status",
            "shopify_product_id", "status",
            unique=True,
            postgresql_where=text("status IN ('pending', 'running')"),
            sqlite_where=text("status IN ('pending', 'running')"),
        ),
        Index(
            "uq_sync_jobs_blocking_product",
            "shopify_product_id",
            unique=True,
            postgresql_where=text(
                "status IN ('running', 'retry_pending', 'recovery_pending')"
            ),
            sqlite_where=text(
                "status IN ('running', 'retry_pending', 'recovery_pending')"
            ),
        ),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    shopify_product_id: Mapped[str] = mapped_column(Text)
    trigger_type: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(Text, server_default="pending")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class SyncAttempt(Base):
    """Record one Shopify product sync execution and its outcome."""

    __tablename__ = "sync_attempts"
    __table_args__ = (
        CheckConstraint(
            "status IN ('running', 'succeeded', 'failed', "
            "'interrupted', 'outcome_unknown')",
            name="ck_sync_attempts_status",
        ),
        CheckConstraint(
            "(status = 'running' AND finished_at IS NULL) OR "
            "(status <> 'running' AND finished_at IS NOT NULL)",
            name="ck_sync_attempts_finish_matches_status",
        ),
        Index("ix_sync_attempts_shopify_product_id", "shopify_product_id"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    # Historical and direct CLI attempts have no queue job.
    sync_job_id: Mapped[int | None] = mapped_column(
        ForeignKey("sync_jobs.id", name="fk_sync_attempts_sync_job_id"),
        index=True,
    )
    shopify_product_id: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(Text, server_default="running")
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    # Recovery may set this when it records an interruption.
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    error_message: Mapped[str | None] = mapped_column(Text)
