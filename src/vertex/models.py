"""SQLAlchemy models for Vertex's durable sync state."""

from datetime import datetime

from sqlalchemy import CheckConstraint, DateTime, Index, Text, func
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    """Collect the metadata for Vertex's database tables."""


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
