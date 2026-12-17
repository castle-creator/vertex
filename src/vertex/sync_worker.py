"""Coordinate a single product refresh between two queue transactions.

The caller supplies the database engine, HTTP sessions and permission
to write. This module leaves command-line parsing to the caller.
"""

import requests
from sqlalchemy import Engine

from scripts.sync_catalog import (
    fetch_product, load_airtable_destination, sync_product,
)
from src.vertex.sync_attempts import (
    AirtableWriteOutcomeUnknown, ShopifyVariantError,
)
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

    Check permission before claiming. The claim commits the running
    job and its linked attempt before any HTTP request. Use the claimed
    Shopify product ID to fetch all variant pages, verify the product
    ID, read the Airtable schema and upsert the parent and variants.

    A normal return from sync_product() means the writes passed its
    checks. For a handled exception, fail_sync_job() classifies the
    operation and error. Both paths finalize the original claim in a
    separate transaction. A database error propagates to the caller.
    Earlier Airtable writes can survive a rollback.

    Args:
        engine (Engine): Vertex PostgreSQL engine.
        shopify (requests.Session): Caller-owned Shopify HTTP client.
        airtable (requests.Session): Separate caller-owned client whose
            authorization header is set during destination lookup.
        apply (bool): Permission to claim and write to Airtable.

    Returns:
        tuple[JobClaim, str] | None: The original claim and committed
            job status (succeeded, failed, retry_pending or
            recovery_pending). Return None without API calls when
            no pending job is eligible.

    Raises:
        ValueError: Missing apply permission or unsupported engine.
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
    except ShopifyVariantError as error:
        # Mapping rejected the Shopify data before any PATCH.
        status = fail_sync_job(engine, claim, "shopify_read", error)
    except (
        requests.RequestException, AirtableWriteOutcomeUnknown,
        KeyError, ValueError,
    ) as error:
        status = fail_sync_job(engine, claim, operation, error)
    else:
        # A failed commit cannot tell us whether a PATCH was saved.
        status = finish_sync_job(engine, claim, "succeeded")
    return claim, status
