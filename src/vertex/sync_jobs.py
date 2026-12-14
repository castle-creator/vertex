"""Queue product refreshes in PostgreSQL."""

from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from src.vertex.models import SyncJob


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
