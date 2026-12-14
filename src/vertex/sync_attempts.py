"""Persist the outcome of one product's Airtable sync."""

from contextlib import contextmanager

import requests
from sqlalchemy import func, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from src.vertex.models import SyncAttempt


class AirtableWriteOutcomeUnknown(RuntimeError):
    """A write may have reached Airtable without a conclusive response."""


class SyncAttemptError(RuntimeError):
    """Vertex could not save the attempt or its outcome."""


def _summarize_airtable_rejection(response):
    """Summarize a requests.Response from a rejected Airtable write."""
    summary = f"Airtable HTTP {response.status_code}"
    try:
        body = response.json()
    except (ValueError, RecursionError):
        return summary

    error = body.get("error") if isinstance(body, dict) else None
    if not isinstance(error, dict):
        return summary

    airtable_error_type = error.get("type")
    airtable_error_message = error.get("message")
    if isinstance(airtable_error_type, str) and airtable_error_type:
        summary += f" ({airtable_error_type})"
    if isinstance(airtable_error_message, str) and airtable_error_message:
        summary += f" - {airtable_error_message}"
    # PostgreSQL text requires valid UTF-8 and cannot contain NUL.
    summary = summary.replace("\x00", "\ufffd")
    return summary.encode("utf-8", errors="replace").decode("utf-8")


def start_sync_attempt(engine, shopify_product_id):
    """Commit a running attempt before any remote write.

    Args:
        engine (Engine): SQLAlchemy engine for the Vertex database.
        shopify_product_id (str): Global Shopify ID of the product.

    Returns:
        int: The committed PostgreSQL attempt ID.
    """
    try:
        with Session(engine) as session, session.begin():
            attempt = SyncAttempt(shopify_product_id=shopify_product_id)
            session.add(attempt)
            session.flush()
            attempt_id = attempt.id
    except SQLAlchemyError as error:
        raise SyncAttemptError(
            f"Could not record the sync attempt for {shopify_product_id}. "
            "Check DATABASE_URL and the applied migrations."
        ) from error
    return attempt_id


def finish_sync_attempt(engine, attempt_id, status, error_message=None):
    """Finish a direct CLI attempt. Queue claims use finish_sync_job().

    Args:
        engine (Engine): SQLAlchemy engine for the Vertex database.
        attempt_id (int): Primary key returned by start_sync_attempt().
        status (str): Terminal status allowed by the SyncAttempt model.
        error_message (str | None): Safe diagnostic summary, if available.

    Raises:
        SyncAttemptError: The attempt is linked, finished or unavailable.
    """
    statement = (
        update(SyncAttempt)
        .where(
            SyncAttempt.id == attempt_id,
            SyncAttempt.status == "running",
            SyncAttempt.sync_job_id.is_(None),
        )
        .values(
            status=status, finished_at=func.now(), error_message=error_message
        )
        .returning(SyncAttempt.id)
    )
    try:
        with Session(engine) as session, session.begin():
            if session.execute(statement).scalar_one_or_none() is None:
                raise SyncAttemptError(
                    f"No running direct sync attempt with ID {attempt_id}."
                )
    except SQLAlchemyError as error:
        raise SyncAttemptError(
            f"Could not record {status} for sync attempt {attempt_id}. "
            "Check the attempt in PostgreSQL before retrying."
        ) from error


@contextmanager
def record_sync_attempt(engine, shopify_product_id):
    """Record both sides of a write without holding a database transaction.

    Re-raise sync errors after recording their outcome. An abrupt process
    stop leaves the last committed state for later recovery.

    Args:
        engine (Engine): SQLAlchemy engine for the Vertex database.
        shopify_product_id (str): Global Shopify ID of the product.

    Yields:
        int: The ID of the attempt committed before the with-block begins.
    """
    attempt_id = start_sync_attempt(engine, shopify_product_id)
    try:
        yield attempt_id
    except AirtableWriteOutcomeUnknown as error:
        finish_sync_attempt(engine, attempt_id, "outcome_unknown", str(error))
        raise
    except Exception as error:
        message = type(error).__name__
        if (
            isinstance(error, requests.HTTPError)
            and error.response is not None
        ):
            message = _summarize_airtable_rejection(error.response)
        finish_sync_attempt(engine, attempt_id, "failed", message)
        raise
    else:
        finish_sync_attempt(engine, attempt_id, "succeeded")
