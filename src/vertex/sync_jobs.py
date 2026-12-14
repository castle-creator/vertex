"""Queue product refreshes in PostgreSQL."""

from typing import NamedTuple

from sqlalchemy import Engine, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session, aliased

from src.vertex.models import SyncAttempt, SyncJob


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

    # A successor waits for the running job even after its row lock ends.
    active = aliased(SyncJob)
    already_running = select(active.id).where(
        active.shopify_product_id == SyncJob.shopify_product_id,
        active.status == "running",
    ).exists()
    candidate = (
        select(SyncJob)
        .where(SyncJob.status == "pending", ~already_running)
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
