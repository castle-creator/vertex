"""Exercise attempt boundaries with an isolated in-memory database."""

import unittest
from unittest.mock import Mock

import requests
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from scripts.sync_catalog import upsert
from src.vertex.models import Base, SyncAttempt
from src.vertex.sync_attempts import (
    AirtableWriteOutcomeUnknown,
    SyncAttemptError,
    record_sync_attempt,
)


SHOPIFY_PRODUCT_ID = "gid://shopify/Product/123"


class SyncAttemptTests(unittest.TestCase):
    """Verify the outcome persisted at each execution boundary."""

    def setUp(self):
        """Create a fresh local test schema for one case."""
        self.engine = create_engine("sqlite://")
        self.addCleanup(self.engine.dispose)
        Base.metadata.create_all(self.engine)

    def read_attempt(self, attempt_id):
        """Read the persisted attempt using a separate session."""
        with Session(self.engine) as session:
            return session.get(SyncAttempt, attempt_id)

    def test_commits_running_before_work_and_succeeded_after(self):
        """The work sees a committed attempt and gets a terminal outcome."""
        with record_sync_attempt(
            self.engine, SHOPIFY_PRODUCT_ID
        ) as attempt_id:
            attempt = self.read_attempt(attempt_id)
            self.assertEqual(attempt.status, "running")
            self.assertIsNone(attempt.finished_at)

        attempt = self.read_attempt(attempt_id)
        self.assertEqual(attempt.status, "succeeded")
        self.assertIsNotNone(attempt.finished_at)

    def test_database_error_prevents_write_body_from_running(self):
        """Failure to start the attempt blocks write work."""
        engine_without_schema = create_engine("sqlite://")
        self.addCleanup(engine_without_schema.dispose)

        with (
            self.assertRaises(SyncAttemptError),
            record_sync_attempt(engine_without_schema, SHOPIFY_PRODUCT_ID),
        ):
            self.fail("Write work must wait for a committed attempt.")

    def test_records_http_rejection_without_storing_response_body(self):
        """A known rejection records its status and propagates the error."""
        airtable = Mock()
        response = requests.Response()
        response.status_code = 422
        airtable.patch.return_value = response

        with (
            self.assertRaises(requests.HTTPError),
            record_sync_attempt(self.engine, SHOPIFY_PRODUCT_ID) as attempt_id,
        ):
            upsert(
                airtable,
                "https://api.airtable.com/v0/test/products",
                "Shopify Product ID",
                [{"Shopify Product ID": SHOPIFY_PRODUCT_ID}],
            )

        attempt = self.read_attempt(attempt_id)
        self.assertEqual(attempt.status, "failed")
        self.assertEqual(attempt.error_message, "Airtable HTTP 422")
        self.assertIsNotNone(attempt.finished_at)

    def test_records_unconfirmed_patch_as_unknown(self):
        """A PATCH read timeout must not imply that Airtable did not write."""
        airtable = Mock()
        airtable.patch.side_effect = requests.ReadTimeout("test timeout")

        with (
            self.assertRaises(AirtableWriteOutcomeUnknown),
            record_sync_attempt(self.engine, SHOPIFY_PRODUCT_ID) as attempt_id,
        ):
            upsert(
                airtable,
                "https://api.airtable.com/v0/test/products",
                "Shopify Product ID",
                [{"Shopify Product ID": SHOPIFY_PRODUCT_ID}],
            )

        attempt = self.read_attempt(attempt_id)
        self.assertEqual(attempt.status, "outcome_unknown")
        self.assertIsNotNone(attempt.finished_at)

    def test_interruption_leaves_attempt_running_for_recovery(self):
        """A stop outside Exception handling retains the committed state."""
        with (
            self.assertRaises(KeyboardInterrupt),
            record_sync_attempt(self.engine, SHOPIFY_PRODUCT_ID) as attempt_id,
        ):
            raise KeyboardInterrupt

        attempt = self.read_attempt(attempt_id)
        self.assertEqual(attempt.status, "running")
        self.assertIsNone(attempt.finished_at)

    def test_upsert_distinguishes_response_details_from_missing_rows(self):
        """Equal counts still require checking Airtable response details."""
        rows_to_upsert = [{"Shopify Product ID": SHOPIFY_PRODUCT_ID}]
        saved_record = {"id": "recTest", "fields": rows_to_upsert[0]}
        cases = (
            (
                {"message": "partialSuccess"},
                [saved_record],
                ValueError,
                "only partially succeeded",
            ),
            (
                {"message": "cellsRedactedDueToLimitedPermissions"},
                [saved_record],
                AirtableWriteOutcomeUnknown,
                "reported an issue in response details",
            ),
            ({}, [], AirtableWriteOutcomeUnknown, "0 of 1 submitted rows"),
        )
        airtable = Mock()
        response = airtable.patch.return_value
        response.status_code = 200

        for details, records, error_type, message in cases:
            with self.subTest(message=message):
                response.json.return_value = {
                    "createdRecords": [],
                    "updatedRecords": [row["id"] for row in records],
                    "records": records,
                    "details": details,
                }
                with self.assertRaisesRegex(error_type, message):
                    upsert(
                        airtable,
                        "https://api.airtable.com/v0/test/products",
                        "Shopify Product ID",
                        rows_to_upsert,
                    )
