"""Execute at most one pending Shopify product refresh."""

import requests
from sqlalchemy import Engine

from scripts.sync_catalog import (
    fetch_product, load_airtable_destination, sync_product,
)
from src.vertex.sync_attempts import AirtableWriteOutcomeUnknown
from src.vertex.sync_jobs import (
    JobClaim, claim_sync_job, fail_sync_job, finish_sync_job,
)


def run_one_sync_job(
    engine: Engine,
    shopify: requests.Session,
    airtable: requests.Session,
    *,
    apply: bool,
) -> tuple[JobClaim, str] | None:
    """Claim a job, sync its product and finalize the linked attempt.

    Args:
        engine (Engine): Vertex PostgreSQL engine.
        shopify (requests.Session): Caller-owned Shopify HTTP client.
        airtable (requests.Session): Separate caller-owned client whose
            authorization header is set during destination lookup.
        apply (bool): Explicit permission to claim and write to Airtable.

    Returns:
        tuple[JobClaim, str] | None: Claim and committed job status,
            or None if no pending job was eligible.

    Raises:
        ValueError: Apply permission is missing or the engine is invalid.
        SQLAlchemyError: A database operation failed.
        SyncAttemptError: The claim could not be finalized safely.
    """
    if apply is not True:
        raise ValueError("Worker execution requires --apply.")
    claim = claim_sync_job(engine)
    if claim is None:
        return None

    # The claim already committed the only attempt for this execution.
    print(
        f"Claimed job {claim.job_id}, attempt {claim.attempt_id}, "
        f"{claim.shopify_product_id}", flush=True,
    )
    operation = "shopify_read"
    try:
        product = fetch_product(shopify, claim.shopify_product_id)
        if product["id"] != claim.shopify_product_id:
            raise ValueError("Shopify returned a different product.")
        operation = "airtable_read"
        destination = load_airtable_destination(airtable)
        operation = "airtable_patch"
        sync_product(airtable, destination, product, apply=True)
    except (
        requests.RequestException, AirtableWriteOutcomeUnknown,
        KeyError, ValueError,
    ) as error:
        status = fail_sync_job(engine, claim, operation, error)
    else:
        # A failed commit cannot tell us whether a PATCH was saved.
        status = finish_sync_job(engine, claim, "succeeded")
    return claim, status
