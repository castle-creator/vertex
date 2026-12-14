"""Check retry eligibility without network requests."""

import unittest
from unittest.mock import Mock

import requests

from scripts.sync_catalog import query_shopify, upsert
from src.vertex.sync_attempts import (
    AirtableWriteOutcomeUnknown,
    ShopifyGraphQLError,
    classify_sync_failure,
)


class FailureTests(unittest.TestCase):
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
