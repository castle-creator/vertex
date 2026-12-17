"""Persist the outcome of one product's Airtable sync."""

from contextlib import contextmanager
import os
from typing import NamedTuple

import requests
from sqlalchemy import func, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from src.vertex.models import SyncAttempt


class AirtableValidationError(ValueError):
    """A Vertex-authored diagnostic safe to store and show operators."""


class ShopifyVariantError(ValueError):
    """A safe diagnostic for invalid Shopify variant source fields."""


class AirtableWriteOutcomeUnknown(RuntimeError):
    """A write may have reached Airtable without a conclusive response."""


class SyncAttemptError(RuntimeError):
    """Vertex could not save the attempt or its outcome."""


class ShopifyGraphQLError(ValueError):
    """A Shopify query returned GraphQL errors, possibly with HTTP 200."""

    def __init__(self, errors):
        """Keep error codes separate from the human-readable message.

        Args:
            errors (object): Shopify errors array, normally dictionaries
                with a message and an optional extensions.code string.
        """
        self.codes = []
        items = errors if isinstance(errors, list) else []
        for item in items:
            details = item.get("extensions") if isinstance(item, dict) else {}
            code = details.get("code") if isinstance(details, dict) else None
            self.codes.append(code if isinstance(code, str) else None)
        super().__init__(f"Shopify GraphQL errors: {errors}")


class SyncFailure(NamedTuple):
    """Inputs for finish_sync_job after a remote operation fails."""

    attempt_status: str
    error_message: str
    retryable: bool


def _summarize_airtable_rejection(response):
    """Read the HTTP summary and structured type from one response.

    Args:
        response (requests.Response): Airtable HTTP rejection.

    Returns:
        tuple[str, str | None]: PostgreSQL-safe summary and error type.
    """
    summary = f"Airtable HTTP {response.status_code}"
    try:
        body = response.json()
    except (ValueError, RecursionError):
        return summary, None

    error = body.get("error") if isinstance(body, dict) else None
    if not isinstance(error, dict):
        return summary, None

    airtable_error_type = error.get("type")
    airtable_error_message = error.get("message")
    if isinstance(airtable_error_type, str) and airtable_error_type:
        summary += f" ({airtable_error_type})"
    if isinstance(airtable_error_message, str) and airtable_error_message:
        summary += f" - {airtable_error_message}"
    # PostgreSQL text requires valid UTF-8 and cannot contain NUL.
    summary = summary.replace("\x00", "\ufffd")
    summary = summary.encode("utf-8", errors="replace").decode("utf-8")
    for name in ("AIRTABLE_TOKEN", "SHOPIFY_CLIENT_SECRET", "DATABASE_URL"):
        secret = os.getenv(name)
        if secret:
            summary = summary.replace(secret, "[redacted]")
    if not isinstance(airtable_error_type, str):
        airtable_error_type = None
    return summary, airtable_error_type


def classify_sync_failure(operation: str, error: Exception) -> SyncFailure:
    """Classify a failed catalog operation before finalizing its claim.

    Args:
        operation (str): shopify_read, airtable_read or airtable_patch.
        error (Exception): Failure caught at that API boundary.

    Returns:
        SyncFailure: Attempt status, diagnostic and retry eligibility.
            A possible write must be checked before retrying.

    Raises:
        ValueError: Unknown operation.
    """
    if operation not in ("shopify_read", "airtable_read", "airtable_patch"):
        raise ValueError("Unknown sync operation.")
    patch = operation == "airtable_patch"
    shopify = operation == "shopify_read"
    if isinstance(error, (AirtableValidationError, ShopifyVariantError)):
        return SyncFailure("failed", str(error), False)
    if isinstance(error, AirtableWriteOutcomeUnknown):
        return SyncFailure("outcome_unknown", str(error), False)
    if isinstance(error, ShopifyGraphQLError):
        throttled = bool(error.codes) and all(
            code == "THROTTLED" for code in error.codes
        )
        reason = "THROTTLED" if throttled else "query rejected"
        return SyncFailure("failed", f"Shopify GraphQL: {reason}", throttled)

    message = f"{operation}: {type(error).__name__}"
    if isinstance(error, requests.HTTPError) and error.response is not None:
        response = error.response
        status = response.status_code
        code = None
        if shopify:
            message = f"Shopify HTTP {status}"
        else:
            message, code = _summarize_airtable_rejection(response)
        if patch and (status == 408 or status >= 500):
            return SyncFailure("outcome_unknown", message, False)
        retry = status in (408, 500, 502, 503, 504)
        if status == 429:
            retry = shopify or code == "TOO_MANY_REQUESTS"
        return SyncFailure("failed", message, retry)

    if isinstance(error, requests.ConnectTimeout):
        return SyncFailure("failed", message, True)
    if patch and isinstance(error, requests.RequestException):
        return SyncFailure("outcome_unknown", message, False)
    return SyncFailure("failed", message, isinstance(error, requests.Timeout))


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
        if isinstance(error, (AirtableValidationError, ShopifyVariantError)):
            message = str(error)
        if (
            isinstance(error, requests.HTTPError)
            and error.response is not None
        ):
            message, _ = _summarize_airtable_rejection(error.response)
        finish_sync_attempt(engine, attempt_id, "failed", message)
        raise
    else:
        finish_sync_attempt(engine, attempt_id, "succeeded")
