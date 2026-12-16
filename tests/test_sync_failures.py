"""Check retry eligibility without network requests."""

import unittest
from unittest.mock import Mock, patch

import requests

from scripts.sync_catalog import (
    load_airtable_destination, query_shopify, upsert,
)
from src.vertex.sync_attempts import (
    AirtableValidationError,
    AirtableWriteOutcomeUnknown,
    ShopifyGraphQLError,
    classify_sync_failure,
)


class DestinationTests(unittest.TestCase):
    def setUp(self):
        self.client = Mock(headers={})
        self.enterContext(patch("scripts.sync_catalog.os")).environ = {
            "AIRTABLE_TOKEN": "test", "AIRTABLE_BASE_ID": "base",
        }
        self.status = {
            "name": "Shopify Status", "type": "singleSelect",
            "options": {"choices": [{"name": "ACTIVE"}]},
        }
        self.link = {
            "name": "Product", "type": "multipleRecordLinks",
            "options": {"linkedTableId": "products"},
        }
        products = [
            {"name": name} for name in (
                "Shopify Product ID", "Product Title", "Vendor", "Tags",
                "Handle", "Product Type", "Shopify Updated At",
            )
        ]
        self.reciprocal = {
            "name": "Variants", "type": "multipleRecordLinks",
            "options": {"linkedTableId": "variants"},
        }
        self.products = {
            "name": "Products", "id": "products",
            "fields": products + [self.status, self.reciprocal],
        }
        self.variants = {
            "name": "Variants", "id": "variants",
            "fields": [self.link] + [{"name": name} for name in (
                "Shopify Variant ID", "Variant Name", "SKU", "Price",
                "Inventory Tracked", "Available Quantity",
                "Shopify Inventory Item ID",
            )],
        }
        self.schema = self.client.get.return_value.json
        self.schema.return_value = {"tables": [self.products, self.variants]}

    def check_error(self, expected):
        with self.assertRaises(AirtableValidationError) as caught:
            load_airtable_destination(self.client)
        failure = classify_sync_failure("airtable_read", caught.exception)
        self.assertIn(expected, failure.error_message)
        self.assertEqual(failure.attempt_status, "failed")
        self.assertFalse(failure.retryable)
        self.client.patch.assert_not_called()

    def test_valid_destination(self):
        root = "https://api.airtable.com/v0/base"
        self.assertEqual(load_airtable_destination(self.client), (
            root + "/products", root + "/variants", {"ACTIVE"},
        ))

    def test_missing_table_and_fields(self):
        self.variants["fields"].remove({"name": "Price"})
        self.check_error("Variants: Price")
        self.products["fields"].remove(self.status)
        self.check_error("Products: Shopify Status")
        self.schema.return_value["tables"].remove(self.products)
        self.check_error("table Products is missing")

    def test_invalid_links_and_status(self):
        self.reciprocal["options"]["linkedTableId"] = "wrong"
        self.check_error("Products.Variants must link to the Variants")
        self.link["type"] = "singleLineText"
        self.check_error("Variants.Product must link to the Products")
        self.status["type"] = "singleLineText"
        self.check_error("Products.Shopify Status")

    def test_malformed_schema(self):
        for payload in (None, {}, {"tables": [None]}, {"tables": 42}):
            with self.subTest(payload=payload):
                self.schema.return_value = payload
                self.check_error("malformed table metadata")
        self.schema.side_effect = requests.JSONDecodeError("bad", "x", 0)
        self.check_error("invalid JSON")


class FailureTests(unittest.TestCase):
    def test_permission_error_keeps_details_without_credentials(self):
        response = requests.Response()
        response.status_code = 403
        response._content = (
            b'{"error":{"type":"DENIED","message":"Access denied for abc123"},'
            b'"extra":"private"}'
        )
        error = requests.HTTPError("private URL", response=response)
        with patch("src.vertex.sync_attempts.os") as config:
            config.getenv.return_value = "abc123"
            failure = classify_sync_failure("airtable_read", error)
        self.assertEqual(failure.error_message, (
            "Airtable HTTP 403 (DENIED) - Access denied for [redacted]"
        ))
        self.assertFalse(failure.retryable)
        unknown = classify_sync_failure("airtable_read", ValueError("private"))
        self.assertEqual(unknown.error_message, "airtable_read: ValueError")

    def test_shopify_http_200_with_graphql_errors(self):
        throttle = {"extensions": {"code": "THROTTLED"}}
        denied = {"extensions": {"code": "ACCESS_DENIED"}}
        cases = (
            ([throttle], True),
            ([denied], False),
            ([throttle, denied], False),
            ([throttle, {"message": "unknown"}], False),
            ({"malformed": True}, False),
        )
        for errors, retry in cases:
            with self.subTest(errors=errors):
                client = Mock()
                response = client.post.return_value
                response.status_code = 200
                response.json.return_value = {"errors": errors}
                with self.assertRaises(ShopifyGraphQLError) as caught:
                    query_shopify(client, "test", {}, "query", {})
                result = classify_sync_failure(
                    "shopify_read", caught.exception
                )
                self.assertEqual(result.attempt_status, "failed")
                self.assertEqual(result.retryable, retry)

    def test_airtable_rate_limit_differs_from_billing_and_validation(self):
        cases = (
            (429, "TOO_MANY_REQUESTS", True),
            (429, "PUBLIC_API_BILLING_LIMIT_EXCEEDED", False),
            (429, "UNRECOGNIZED", False),
            (422, "UNKNOWN_FIELD_NAME", False),
        )
        for status, code, retry in cases:
            with self.subTest(code=code):
                response = requests.Response()
                response.status_code = status
                response._content = (
                    '{"error":{"type":"' + code + '"}}'
                ).encode()
                error = requests.HTTPError(response=response)
                result = classify_sync_failure("airtable_patch", error)
                self.assertEqual(result.attempt_status, "failed")
                self.assertEqual(result.retryable, retry)
                self.assertIn(code, result.error_message)

    def test_read_http_errors(self):
        for status, retry in ((403, False), (429, True), (503, True)):
            with self.subTest(status=status):
                response = requests.Response()
                response.status_code = status
                error = requests.HTTPError("private URL", response=response)
                result = classify_sync_failure("shopify_read", error)
                self.assertEqual(result.retryable, retry)
                self.assertEqual(
                    result.error_message, f"Shopify HTTP {status}"
                )

    def test_upsert_server_error_requires_recovery(self):
        client = Mock()
        client.patch.return_value.status_code = 503
        with self.assertRaises(AirtableWriteOutcomeUnknown) as caught:
            upsert(client, "test", "Shopify Product ID", [{"id": "1"}])
        result = classify_sync_failure("airtable_patch", caught.exception)
        self.assertEqual(result.attempt_status, "outcome_unknown")
        self.assertFalse(result.retryable)
        self.assertIn("503", result.error_message)

    def test_invalid_operation_is_rejected(self):
        with self.assertRaises(ValueError):
            classify_sync_failure("patch", requests.ReadTimeout())
