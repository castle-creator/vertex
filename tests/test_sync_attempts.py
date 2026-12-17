"""Exercise attempt boundaries with an isolated in-memory database."""

import unittest
from unittest.mock import Mock, patch

import requests
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from scripts.sync_catalog import preview_product, sync_product, upsert
from src.vertex.models import Base, SyncAttempt
from src.vertex.sync_attempts import (
    AirtableWriteOutcomeUnknown,
    ShopifyVariantError,
    SyncAttemptError,
    record_sync_attempt,
)


SHOPIFY_PRODUCT_ID = "gid://shopify/Product/123"
DESTINATION = ("products", "variants", {"ACTIVE"})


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

    def product_with_variant(self):
        variant = {
            "id": "gid://shopify/ProductVariant/1", "title": "Blue",
            "price": "10", "sku": None, "inventoryQuantity": None,
            "inventoryItem": None,
        }
        return {
            "id": SHOPIFY_PRODUCT_ID, "title": "Wax", "handle": "wax",
            "vendor": "Shop", "productType": "Wax", "status": "ACTIVE",
            "tags": [], "updatedAt": "2026-12-14T00:00:00Z",
            "variants": {"nodes": [variant]},
        }

    def test_invalid_variant_finishes_direct_attempt_before_patch(self):
        client = Mock()
        for key, value in (
            ("price", None), ("price", True), ("price", "NaN"),
            ("price", "1e999"), ("price", []), ("title", ""),
            ("inventoryItem", ["private"]), ("inventoryQuantity", {}),
            ("sku", []), ("inventoryItem", {"tracked": "false"}),
            ("inventoryItem", {"id": []}),
        ):
            product = self.product_with_variant()
            product["variants"]["nodes"][0][key] = value
            with (
                self.subTest(key=key, value=value),
                self.assertRaises(ShopifyVariantError) as caught,
                record_sync_attempt(self.engine, SHOPIFY_PRODUCT_ID) as uid,
            ):
                sync_product(client, DESTINATION, product, apply=True)
            attempt = self.read_attempt(uid)
            self.assertEqual(attempt.status, "failed")
            self.assertIsNotNone(attempt.finished_at)
            self.assertIsNone(attempt.sync_job_id)
            self.assertEqual(attempt.error_message, str(caught.exception))
            self.assertIn(key, attempt.error_message)
            client.patch.assert_not_called()

    def test_direct_apply_and_preview_use_the_same_parent_link(self):
        product = self.product_with_variant()
        nodes = product["variants"]["nodes"]
        nodes.append({
            **nodes[0], "id": "gid://shopify/ProductVariant/2",
            "price": "12.50", "inventoryQuantity": 0,
            "inventoryItem": {"tracked": True, "id": "item2"},
        })
        parent_id = "recNewParent"
        client = Mock()
        with (
            patch("scripts.sync_catalog.sleep"),
            patch("scripts.sync_catalog.upsert") as upsert_rows,
            record_sync_attempt(self.engine, SHOPIFY_PRODUCT_ID) as uid,
        ):
            def save(session, url, key, rows, **kwargs):
                if url == "products":
                    return [{"id": parent_id, "fields": rows[0]}]
                return [{"id": str(i), "fields": fields}
                        for i, fields in enumerate(rows)]

            upsert_rows.side_effect = save
            sync_product(client, DESTINATION, product)
            upsert_rows.assert_not_called()
            sync_product(client, DESTINATION, product, apply=True)
            parent, children = upsert_rows.call_args_list
            first, second = children.args[3]
            self.assertEqual(first["Product"], [parent_id])
            self.assertEqual(second["Product"], [parent_id])
            self.assertIsNone(first["SKU"])
            self.assertIsNone(first["Available Quantity"])
            self.assertIsNone(first["Shopify Inventory Item ID"])
            self.assertFalse(first["Inventory Tracked"])
            self.assertTrue(second["Inventory Tracked"])
            self.assertEqual(second["Price"], 12.5)
            products = {SHOPIFY_PRODUCT_ID: [{
                "id": parent_id, "fields": parent.args[3][0],
            }]}
            variants = {
                row["Shopify Variant ID"]: [{"fields": row, "id": str(i)}]
                for i, row in enumerate(children.args[3])
            }
            upsert_rows.reset_mock()
            self.assertEqual(
                preview_product(product, products, variants),
                ("UP TO DATE", []),
            )
            upsert_rows.assert_not_called()
        self.assertEqual(self.read_attempt(uid).status, "succeeded")

    def test_database_error_prevents_write_body_from_running(self):
        """Failure to start the attempt blocks write work."""
        engine_without_schema = create_engine("sqlite://")
        self.addCleanup(engine_without_schema.dispose)

        with (
            self.assertRaises(SyncAttemptError),
            record_sync_attempt(engine_without_schema, SHOPIFY_PRODUCT_ID),
        ):
            self.fail("Write work must wait for a committed attempt.")

    def test_records_http_rejection_from_structured_error(self):
        """Save Airtable's error details and propagate the rejection."""
        airtable = Mock()
        response = requests.Response()
        response.status_code = 422
        airtable.patch.return_value = response
        cases = (
            (
                b'{"error":{"type":"UNKNOWN_FIELD_NAME",'
                b'"message":"Unknown field: Test field","other":"ignored"}}',
                "Airtable HTTP 422 (UNKNOWN_FIELD_NAME) - "
                "Unknown field: Test field",
            ),
            (
                b'{"error":{"type":"ANOTHER_ERROR_TYPE"}}',
                "Airtable HTTP 422 (ANOTHER_ERROR_TYPE)",
            ),
            (
                b'{"error":{"message":"Detail supplied by Airtable"}}',
                "Airtable HTTP 422 - Detail supplied by Airtable",
            ),
            (
                br'{"error":{"message":"Invalid text \u0000\ud800"}}',
                "Airtable HTTP 422 - Invalid text \ufffd?",
            ),
            (
                b'{"error":{"type":[],"message":{}}}',
                "Airtable HTTP 422",
            ),
            (b'{"error":"UNKNOWN_FIELD_NAME"}', "Airtable HTTP 422"),
            (b"[]", "Airtable HTTP 422"),
            (b"", "Airtable HTTP 422"),
        )

        for body, expected_message in cases:
            with self.subTest(body=body):
                response._content = body
                with (
                    self.assertRaises(requests.HTTPError) as rejection,
                    record_sync_attempt(
                        self.engine, SHOPIFY_PRODUCT_ID
                    ) as attempt_id,
                ):
                    upsert(
                        airtable,
                        "https://api.airtable.com/v0/test/products",
                        "Shopify Product ID",
                        [{"Shopify Product ID": SHOPIFY_PRODUCT_ID}],
                    )

                attempt = self.read_attempt(attempt_id)
                self.assertIs(rejection.exception.response, response)
                self.assertEqual(attempt.status, "failed")
                self.assertEqual(attempt.error_message, expected_message)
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
