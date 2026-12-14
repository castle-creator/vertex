"""Queue, claim and finalize product refreshes in PostgreSQL."""

from typing import NamedTuple

from sqlalchemy import Engine, func, select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session, aliased

from src.vertex.models import BLOCKING_JOB_STATUSES, SyncAttempt, SyncJob
from src.vertex.sync_attempts import SyncAttemptError


class JobClaim(NamedTuple):
    """Committed identifiers for one worker's product fetch."""

    job_id: int
    attempt_id: int
    shopify_product_id: str


def enqueue_sync_job(
    session: Session, shopify_product_id: str, trigger_type: str
) -> int:
    """Return the pending job ID in the caller's transaction.

    Pass a canonical Shopify product GID and the initiating trigger
    (manual, webhook or scheduled). Commit together with the source event.
    A running job may have fetched its input, so only pending jobs merge.
    """
    prefix = "gid://shopify/Product/"
    number = shopify_product_id.removeprefix(prefix)
    if not (
        shopify_product_id.startswith(prefix)
        and number.isascii() and number.isdecimal()
        and not number.startswith("0")
    ):
        raise ValueError("Expected a canonical Shopify product GID.")

    # Lock and return the pending row without changing its first trigger.
    statement = insert(SyncJob).values(
        shopify_product_id=shopify_product_id,
        trigger_type=trigger_type,
        status="pending",
    ).on_conflict_do_update(
        index_elements=["shopify_product_id", "status"],
        index_where=text("status IN ('pending', 'running')"),
        set_={"trigger_type": SyncJob.trigger_type},
    ).returning(SyncJob.id)
    return session.execute(statement).scalar_one()


def claim_sync_job(engine: Engine) -> JobClaim | None:
    """Commit one eligible job and its running attempt before any API call.

    Pass a PostgreSQL engine. Return None when no eligible row is available
    without waiting for another claimant. Database errors propagate and
    the transaction rolls back if either write fails.
    """
    if engine.dialect.name != "postgresql":
        raise ValueError("Job claiming requires PostgreSQL row locks.")

    # A waiting retry or recovery still owns the product's turn.
    active = aliased(SyncJob)
    blocked = select(active.id).where(
        active.shopify_product_id == SyncJob.shopify_product_id,
        active.status.in_(BLOCKING_JOB_STATUSES),
    ).exists()
    candidate = (
        select(SyncJob)
        .where(SyncJob.status == "pending", ~blocked)
        .order_by(SyncJob.created_at, SyncJob.id)
        .limit(1)
        .with_for_update(skip_locked=True)
    )
    with Session(engine) as session, session.begin():
        job = session.scalar(candidate)
        if job is None:
            return None

        job.status = "running"
        attempt = SyncAttempt(
            sync_job_id=job.id,
            shopify_product_id=job.shopify_product_id,
        )
        session.add(attempt)
        session.flush()
        claim = JobClaim(job.id, attempt.id, job.shopify_product_id)
    return claim


def finish_sync_job(
    engine: Engine,
    claim: JobClaim,
    attempt_status: str,
    error_message: str | None = None,
    *,
    retryable: bool = False,
) -> str:
    """Commit an attempt outcome and return the linked job's new status.

    Pass the claim returned by claim_sync_job and a safe diagnostic.
    Only known failures may be marked retryable. Uncertain writes and
    confirmed interruptions require recovery before another write.
    Stale or mismatched claims raise SyncAttemptError. Database errors
    propagate. Either failure rolls back both updates.
    """
    if retryable and attempt_status != "failed":
        raise ValueError("Only a failed attempt can request a retry.")
    if attempt_status in ("interrupted", "outcome_unknown"):
        job_status = "recovery_pending"
    elif attempt_status == "failed":
        job_status = "retry_pending" if retryable else "failed"
    elif attempt_status == "succeeded":
        job_status = "succeeded"
    else:
        raise ValueError("Expected a terminal attempt status.")

    finish_job = (
        update(SyncJob)
        .where(
            SyncJob.id == claim.job_id,
            SyncJob.shopify_product_id == claim.shopify_product_id,
            SyncJob.status == "running",
        )
        .values(status=job_status)
        .returning(SyncJob.id)
    )
    finish_attempt = (
        update(SyncAttempt)
        .where(
            SyncAttempt.id == claim.attempt_id,
            SyncAttempt.sync_job_id == claim.job_id,
            SyncAttempt.shopify_product_id == claim.shopify_product_id,
            SyncAttempt.status == "running",
        )
        .values(
            status=attempt_status,
            error_message=error_message,
            finished_at=func.now(),
        )
        .returning(SyncAttempt.id)
    )
    with Session(engine) as session, session.begin():
        if session.scalar(finish_job) is None:
            raise SyncAttemptError(f"No matching running job {claim.job_id}.")
        if session.scalar(finish_attempt) is None:
            raise SyncAttemptError(
                f"No matching running attempt {claim.attempt_id}."
            )
    return job_status
