"""Mirror Shopify products and their variants into Airtable."""

import argparse
import math
import os
import sys
from contextlib import ExitStack
from datetime import datetime
from pathlib import Path
from time import sleep
from urllib.parse import quote

import requests
from dotenv import load_dotenv
from sqlalchemy.exc import SQLAlchemyError

# Allow repo-root imports when this script runs directly.
if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.check_database import create_database_engine
from src.vertex.sync_attempts import (
    AirtableValidationError,
    AirtableWriteOutcomeUnknown,
    ShopifyGraphQLError,
    ShopifyVariantError,
    SyncAttemptError,
    classify_sync_failure,
    record_sync_attempt,
)

REQUIRED_FIELDS = {
    "Products": (
        "Product Title", "Shopify Product ID", "Handle", "Vendor",
        "Product Type", "Shopify Status", "Tags", "Shopify Updated At",
        "Variants",
    ),
    "Variants": (
        "Variant Name", "Shopify Variant ID", "Product", "SKU", "Price",
        "Available Quantity", "Inventory Tracked", "Shopify Inventory Item ID",
    ),
}

PRODUCT_QUERY = """
query GetProduct($id: ID!, $first: Int!, $after: String) {
  product(id: $id) {
    id
    title
    handle
    vendor
    productType
    status
    tags
    updatedAt
    variants(first: $first, after: $after) {
      nodes {
        id
        title
        sku
        price
        inventoryQuantity
        inventoryItem {
            id
            tracked
        }
      }
      pageInfo {
        hasNextPage
        endCursor
      }
    }
  }
}
"""

CATALOG_QUERY = """
query GetCatalogPage($first: Int!, $after: String) {
  products(first: $first, after: $after, sortKey: ID) {
    nodes {
      id
      title
    }
    pageInfo {
      hasNextPage
      endCursor
    }
  }
}
"""


def shopify_connection(session):
    """Get the GraphQL URL and request headers for one read operation.

    Args:
        session (requests.Session): Shopify HTTP client.
    """
    shop = os.environ["SHOPIFY_SHOP"]
    shop_url = f"https://{shop}.myshopify.com"

    # Exchange app credentials for a token for this run.
    token = session.post(
        f"{shop_url}/admin/oauth/access_token",
        data={
            "grant_type": "client_credentials",
            "client_id": os.environ["SHOPIFY_CLIENT_ID"],
            "client_secret": os.environ["SHOPIFY_CLIENT_SECRET"],
        },
        timeout=20,
    )
    token.raise_for_status()
    return (
        f"{shop_url}/admin/api/2026-10/graphql.json",
        {"X-Shopify-Access-Token": token.json()["access_token"]},
    )


def query_shopify(session, url, headers, query, variables):
    """Execute a GraphQL query and return its data.

    Args:
        session (requests.Session): Shopify HTTP client.
        url (str): Shopify Admin GraphQL endpoint.
        headers (dict[str, str]): Request headers with the access token.
        query (str): GraphQL query document.
        variables (dict): Variable names mapped to JSON values.
    """
    response = session.post(
        url,
        headers=headers,
        json={"query": query, "variables": variables},
        timeout=20,
    )
    response.raise_for_status()

    # GraphQL can report errors even when the HTTP request succeeds.
    payload = response.json()
    if payload.get("errors"):
        raise ShopifyGraphQLError(payload["errors"])
    return payload["data"]


def next_cursor(connection, seen):
    """Return the next Shopify cursor, or None at the end.

    Args:
        connection (dict): GraphQL connection containing pageInfo.
        seen (set[str]): Cursors already visited, updated in place.
    """
    if not connection["pageInfo"]["hasNextPage"]:
        return None

    # Reject missing or repeated cursors to avoid re-reading a page.
    cursor = connection["pageInfo"]["endCursor"]
    if not cursor or cursor in seen:
        raise ValueError("Shopify returned no new cursor for the next page.")
    seen.add(cursor)
    return cursor


def iter_catalog_products(session, *, page_size=50, auth=None):
    """Yield product IDs and titles in Shopify catalog order.

    Args:
        session (requests.Session): Shopify HTTP client.
        page_size (int): Maximum nodes requested per page.
        auth (tuple[str, dict] | None): Shared GraphQL URL and headers.
    """
    url, headers = auth or shopify_connection(session)
    cursor = None
    seen = set()
    while True:
        data = query_shopify(
            session, url, headers, CATALOG_QUERY,
            {"first": page_size, "after": cursor},
        )
        connection = data["products"]
        yield from connection["nodes"]
        cursor = next_cursor(connection, seen)
        if cursor is None:
            return


def fetch_product(session, product_id, *, page_size=50, auth=None):
    """Return one product with all variant pages collected under nodes.

    Args:
        session (requests.Session): Shopify HTTP client.
        product_id (str): Shopify product GID.
        page_size (int): Maximum nodes requested per page.
        auth (tuple[str, dict] | None): Shared GraphQL URL and headers.
    """
    url, headers = auth or shopify_connection(session)
    cursor = None
    seen = set()
    variants = []
    while True:
        data = query_shopify(
            session, url, headers, PRODUCT_QUERY,
            {"id": product_id, "first": page_size, "after": cursor},
        )
        product = data["product"]
        if product is None:
            raise ValueError(f"Shopify product {product_id} was not found.")

        connection = product["variants"]
        variants.extend(connection["nodes"])
        cursor = next_cursor(connection, seen)
        if cursor is None:
            connection["nodes"] = variants
            return product


def upsert(
    airtable_session,
    table_url,
    shopify_id_field,
    rows_to_upsert,
    *,
    typecast=False,
    airtable_before_by_id=None,
):
    """PATCH an Airtable batch by Shopify ID.

    Args:
        airtable_session (requests.Session): Authenticated Airtable client.
        table_url (str): Record endpoint for the destination table.
        shopify_id_field (str): Destination column used to match rows.
        rows_to_upsert (list[dict[str, object]]): One dict per row. Keys
            are Airtable column names, including shopify_id_field. Values
            are JSON-serializable cell values, such as a string, number,
            boolean, None, or a list of record IDs for a linked field.
        typecast (bool): Allow Airtable to convert supplied cell values.
        airtable_before_by_id (dict[str, dict] | None): Airtable record
            ID to initial field values, or None to omit change reporting.

    Returns:
        list[dict]: The saved records, each with an Airtable ID and fields.

    Raises:
        requests.HTTPError: Airtable rejected the request.
        ValueError: Airtable reported partial success.
        AirtableWriteOutcomeUnknown: The response did not confirm the
            complete batch.
    """
    # Pace this process. Other clients still share the base limit.
    sleep(0.25)

    # A Shopify ID lets Airtable match or create the destination record.
    try:
        response = airtable_session.patch(
            table_url,
            json={
                "performUpsert": {"fieldsToMergeOn": [shopify_id_field]},
                "records": [{"fields": row} for row in rows_to_upsert],
                "typecast": typecast,
            },
            timeout=20,
        )
    except requests.ConnectTimeout:
        # A timeout establishing the connection precedes the PATCH.
        raise
    except (
        requests.Timeout,
        requests.ConnectionError,
        requests.exceptions.ChunkedEncodingError,
        requests.exceptions.ContentDecodingError,
    ) as error:
        # An interrupted connection or response can hide a saved write.
        raise AirtableWriteOutcomeUnknown(
            f"Airtable PATCH for {shopify_id_field} has no confirmed "
            f"response ({type(error).__name__})."
        ) from error

    # A timeout or server error leaves the write outcome uncertain.
    if response.status_code == 408 or response.status_code >= 500:
        raise AirtableWriteOutcomeUnknown(
            f"Airtable PATCH for {shopify_id_field} returned "
            f"HTTP {response.status_code}."
        )

    # Other HTTP errors report that Airtable rejected the request.
    response.raise_for_status()

    # A successful HTTP status still needs a readable upsert result.
    try:
        airtable_result = response.json()
    except requests.JSONDecodeError as error:
        raise AirtableWriteOutcomeUnknown(
            f"Airtable PATCH for {shopify_id_field} returned invalid JSON."
        ) from error

    response_keys = ("createdRecords", "updatedRecords", "records")
    if not isinstance(airtable_result, dict) or any(
        not isinstance(airtable_result.get(name), list)
        for name in response_keys
    ):
        raise AirtableWriteOutcomeUnknown(
            f"Airtable PATCH for {shopify_id_field} returned an incomplete "
            "result."
        )

    # Details can report a partial write or an issue with returned data.
    response_details = airtable_result.get("details")
    if response_details:
        if (
            isinstance(response_details, dict)
            and response_details.get("message") == "partialSuccess"
        ):
            raise AirtableValidationError(
                f"Airtable PATCH for {shopify_id_field} only partially "
                "succeeded."
            )
        raise AirtableWriteOutcomeUnknown(
            f"Airtable PATCH for {shopify_id_field} reported an issue "
            "in response details and could not confirm the batch."
        )

    # Compare the number of rows sent with the number Airtable returned.
    saved_records = airtable_result["records"]
    if len(saved_records) != len(rows_to_upsert):
        raise AirtableWriteOutcomeUnknown(
            f"Airtable PATCH for {shopify_id_field} returned "
            f"{len(saved_records)} of {len(rows_to_upsert)} submitted rows."
        )

    print(
        f"{shopify_id_field}: "
        f"{len(airtable_result['createdRecords'])} created, "
        f"{len(airtable_result['updatedRecords'])} matched"
    )
    if airtable_before_by_id is not None:
        report_upsert_changes(
            airtable_result, shopify_id_field, rows_to_upsert,
            airtable_before_by_id,
        )
    return saved_records


def _validate_airtable_schema(payload):
    """Check mapped fields and links before any product is written.

    Args:
        payload (object): Decoded Airtable metadata response containing
            a tables array with field definitions for each table.

    Returns:
        tuple[str, str, set[str]]: Product and variant table IDs and
            the allowed Shopify status names.

    Raises:
        AirtableValidationError: Incomplete or incompatible metadata.
    """
    try:
        if not isinstance(payload["tables"], list):
            raise TypeError("tables")
        tables = {table["name"]: table for table in payload["tables"]}
        fields = {}
        for name, required in REQUIRED_FIELDS.items():
            if name not in tables:
                raise AirtableValidationError(
                    f"Airtable table {name} is missing. Check its name "
                    "and base access."
                )
            table = tables[name]
            if (
                not isinstance(table["id"], str) or not table["id"]
                or not isinstance(table["fields"], list)
            ):
                raise AirtableValidationError(
                    f"Airtable returned invalid metadata for {name}."
                )
            fields[name] = {f["name"]: f for f in table["fields"]}
            missing = [key for key in required if key not in fields[name]]
            if missing:
                raise AirtableValidationError(
                    f"Restore missing Airtable fields in {name}: "
                    + ", ".join(missing)
                )

        status = fields["Products"]["Shopify Status"]
        if status["type"] != "singleSelect":
            raise AirtableValidationError(
                "Set Products.Shopify Status to Single select in Airtable."
            )
        choices = status["options"]["choices"]
        if not isinstance(choices, list) or not all(
            isinstance(choice["name"], str) for choice in choices
        ):
            raise AirtableValidationError(
                "Check the choices for Products.Shopify Status."
            )
        statuses = {choice["name"] for choice in choices}
        for source, field, target in (
            ("Variants", "Product", "Products"),
            ("Products", "Variants", "Variants"),
        ):
            link = fields[source][field]
            if (
                link.get("type") != "multipleRecordLinks"
                or link.get("options", {}).get("linkedTableId")
                != tables[target]["id"]
            ):
                raise AirtableValidationError(
                    f"{source}.{field} must link to the {target} table."
                )
    except (AttributeError, KeyError, TypeError) as error:
        raise AirtableValidationError(
            "Airtable returned incomplete or malformed table metadata. "
            "Check the base schema response."
        ) from error
    return tables["Products"]["id"], tables["Variants"]["id"], statuses


def load_airtable_destination(airtable):
    """Read table URLs and validate the destination before syncing.

    Args:
        airtable (requests.Session): Client updated with the base token.

    Returns:
        tuple[str, str, set[str]]: Product URL, variant URL and statuses.

    Raises:
        AirtableValidationError: Invalid destination or metadata.
        requests.RequestException: The metadata request failed.
    """
    # Check the destination schema before sending any writes.
    base_id = os.environ["AIRTABLE_BASE_ID"]
    token = os.environ["AIRTABLE_TOKEN"]
    airtable.headers["Authorization"] = f"Bearer {token}"
    schema = airtable.get(
        f"https://api.airtable.com/v0/meta/bases/{base_id}/tables",
        timeout=20,
    )
    schema.raise_for_status()
    try:
        payload = schema.json()
    except requests.JSONDecodeError as error:
        raise AirtableValidationError(
            "Airtable returned invalid JSON for the base schema."
        ) from error
    products_id, variants_id, statuses = _validate_airtable_schema(payload)
    base_url = f"https://api.airtable.com/v0/{base_id}"
    return (
        f"{base_url}/{quote(products_id)}",
        f"{base_url}/{quote(variants_id)}",
        statuses,
    )


def map_product_fields(product):
    """Build the Airtable field values for a Shopify product.

    Args:
        product (dict): Shopify product from fetch_product().
    """
    return {
        "Product Title": product["title"],
        "Shopify Product ID": product["id"],
        "Handle": product["handle"],
        "Vendor": product["vendor"],
        "Product Type": product["productType"],
        "Shopify Status": product["status"],
        "Tags": product["tags"],
        "Shopify Updated At": product["updatedAt"],
    }


def map_variant_fields(variant, position):
    """Prepare variant fields without the Airtable parent link.

    Args:
        variant (dict): Shopify node with id, title, sku, price,
            inventoryQuantity and a nullable inventoryItem object.
        position (int): One-based position across all variant pages.

    Returns:
        dict: New Airtable fields ready for a Product link.

    Raises:
        ShopifyVariantError: A required field is missing or invalid.
    """
    label = f"Shopify variant {position}"
    if not isinstance(variant, dict):
        raise ShopifyVariantError(f"{label} must be an object.")
    for key in ("id", "title", "sku", "price", "inventoryQuantity",
                "inventoryItem"):
        if key not in variant:
            raise ShopifyVariantError(f"{label} is missing {key}.")
    for key in ("id", "title"):
        if not isinstance(variant[key], str) or not variant[key].strip():
            raise ShopifyVariantError(f"{label} has invalid {key}.")

    raw_price = variant["price"]
    price_error = f"{label} price must be a finite number."
    if type(raw_price) not in (str, int, float):
        raise ShopifyVariantError(price_error)
    try:
        price = float(raw_price)
    except (ValueError, OverflowError):
        raise ShopifyVariantError(price_error) from None
    if not math.isfinite(price):
        raise ShopifyVariantError(price_error)

    if variant["sku"] is not None and not isinstance(variant["sku"], str):
        raise ShopifyVariantError(f"{label} has invalid sku.")
    quantity = variant["inventoryQuantity"]
    if quantity is not None and type(quantity) is not int:
        raise ShopifyVariantError(f"{label} has invalid inventoryQuantity.")
    inventory_item = variant["inventoryItem"]
    if inventory_item is None:
        inventory_item = {}
    if not isinstance(inventory_item, dict):
        raise ShopifyVariantError(f"{label} has invalid inventoryItem.")
    item_id = inventory_item.get("id")
    if item_id is not None and not isinstance(item_id, str):
        raise ShopifyVariantError(f"{label} has invalid inventoryItem.id.")
    tracked = inventory_item.get("tracked", False)
    if not isinstance(tracked, bool):
        raise ShopifyVariantError(
            f"{label} has invalid inventoryItem.tracked."
        )
    return {
        "Variant Name": variant["title"],
        "Shopify Variant ID": variant["id"],
        "SKU": variant["sku"],
        "Price": price,
        "Available Quantity": quantity,
        "Inventory Tracked": tracked,
        "Shopify Inventory Item ID": item_id,
    }


def index_airtable_records(airtable, url, key):
    """Read every Airtable page and group rows by Shopify ID.

    Args:
        airtable (requests.Session): Authenticated Airtable client.
        url (str): Airtable table endpoint.
        key (str): Field containing the Shopify product or variant GID.

    Returns:
        dict[str, list[dict]]: All matching rows grouped by Shopify ID.
    """
    records = {}
    offset = None
    seen_offsets = set()
    while True:
        params = {"offset": offset} if offset else {}
        sleep(0.25)
        response = airtable.get(url, params=params, timeout=20)
        response.raise_for_status()
        page = response.json()

        for record in page["records"]:
            shopify_id = record["fields"].get(key)
            if shopify_id:
                records.setdefault(shopify_id, []).append(record)

        offset = page.get("offset")
        if not offset:
            return records
        if offset in seen_offsets:
            raise ValueError("Airtable repeated a record pagination offset.")
        seen_offsets.add(offset)


def changed_fields(expected, actual):
    """Return mapped field names whose Airtable values differ.

    Args:
        expected (dict): Mapped Shopify values by Airtable field name.
        actual (dict): Existing Airtable fields, possibly missing blanks.
    """
    changes = []
    for name, value in expected.items():
        # Airtable omits empty text, lists, and unchecked checkboxes.
        current = actual.get(name)
        if value is None or value == "":
            matches = current is None or current == ""
        elif name == "Inventory Tracked":
            matches = actual.get(name, False) is value
        elif name == "Tags":
            matches = set(value) == set(current or [])
        elif name == "Shopify Updated At" and current:
            matches = datetime.fromisoformat(value) == datetime.fromisoformat(
                current
            )
        else:
            matches = current == value

        if not matches:
            changes.append(name)
    return changes


def report_upsert_changes(
    airtable_result, shopify_id_field, submitted_rows, airtable_before_by_id
):
    """Print changes for records confirmed by an Airtable PATCH.

    Args:
        airtable_result (dict): Parsed upsert result with record IDs.
        shopify_id_field (str): Airtable column used to match Shopify IDs.
        submitted_rows (list[dict]): Fields sent for each row in the PATCH.
        airtable_before_by_id (dict[str, dict]): Initial Airtable field
            values keyed by Airtable record ID.
    """
    created_ids = set(airtable_result["createdRecords"])
    submitted_by_shopify_id = {
        row[shopify_id_field]: row for row in submitted_rows
    }
    for airtable_row in airtable_result["records"]:
        airtable_id = airtable_row["id"]
        airtable_fields_after = airtable_row["fields"]
        shopify_id = airtable_fields_after[shopify_id_field]
        label = f"{shopify_id} ({airtable_id})"
        if airtable_id in created_ids:
            print(f"  Created {label}")
            continue

        airtable_fields_before = airtable_before_by_id.get(airtable_id)
        if airtable_fields_before is None:
            print(f"  Matched {label}: no earlier values available")
            continue

        # Airtable can leave empty values out of the returned fields.
        empty_values = {"Inventory Tracked": False, "Tags": []}
        submitted_fields = submitted_by_shopify_id[shopify_id]
        mapped_fields_after = {
            name: airtable_fields_after.get(name, empty_values.get(name))
            for name in submitted_fields
        }
        changed_names = changed_fields(
            mapped_fields_after, airtable_fields_before
        )
        if not changed_names:
            print(f"  Matched {label}: no field values changed")
            continue

        print(f"  Updated {label}")
        for name in changed_names:
            before = airtable_fields_before.get(name, empty_values.get(name))
            after = mapped_fields_after[name]
            print(f"    {name}: {before!r} -> {after!r}")


def preview_product(
    shopify_product,
    airtable_products_by_shopify_id,
    airtable_variants_by_shopify_id,
):
    """Compare one Shopify product and its current variants with Airtable.

    Args:
        shopify_product (dict): Product with all variants under nodes.
        airtable_products_by_shopify_id (dict[str, list[dict]]):
            Airtable product rows grouped by Shopify product GID.
        airtable_variants_by_shopify_id (dict[str, list[dict]]):
            Airtable variant rows grouped by Shopify variant GID.

    Returns:
        tuple[str, list[str]]: Preview status and differences.
    """
    shopify_product_id = shopify_product["id"]
    matching_product_rows = airtable_products_by_shopify_id.get(
        shopify_product_id, []
    )
    shopify_variants = shopify_product["variants"]["nodes"]

    # Report ambiguous matches before comparing any record values.
    duplicate_ids = [
        variant["id"] for variant in shopify_variants
        if len(airtable_variants_by_shopify_id.get(variant["id"], [])) > 1
    ]
    if len(matching_product_rows) > 1:
        duplicate_ids.insert(0, shopify_product_id)
    if duplicate_ids:
        return "DUPLICATE IDS", [", ".join(duplicate_ids)]
    if not matching_product_rows:
        details = ["Product would be created."]
        existing = sum(
            variant["id"] in airtable_variants_by_shopify_id
            for variant in shopify_variants
        )
        missing = len(shopify_variants) - existing
        details.append(f"Variants to create: {missing}")
        if existing:
            details.append(f"Existing variants to update and link: {existing}")
        return "NOT IN AIRTABLE", details

    # Compare the parent and variants using the same fields as apply.
    airtable_product_row = matching_product_rows[0]
    details = []
    changes = changed_fields(
        map_product_fields(shopify_product), airtable_product_row["fields"]
    )
    if changes:
        details.append(f"Product fields: {', '.join(changes)}")

    current_variant_row_ids = set()
    for position, variant in enumerate(shopify_variants, 1):
        matching_variant_rows = airtable_variants_by_shopify_id.get(
            variant["id"], []
        )
        label = f"{variant['title']} ({variant['id']})"
        if not matching_variant_rows:
            details.append(f"Missing variant: {label}")
            continue
        airtable_variant_row = matching_variant_rows[0]
        current_variant_row_ids.add(airtable_variant_row["id"])
        expected = map_variant_fields(variant, position)
        expected["Product"] = [airtable_product_row["id"]]
        changes = changed_fields(expected, airtable_variant_row["fields"])
        if changes:
            details.append(f"Variant {label}: {', '.join(changes)}")

    # Surface stale links that an upsert will leave in place.
    extra_links = set(airtable_product_row["fields"].get("Variants", []))
    extra_links -= current_variant_row_ids
    if extra_links:
        details.append(
            f"Extra linked variants left by apply: {len(extra_links)}"
        )

    return ("OUT OF DATE" if details else "UP TO DATE"), details


def sync_product(
    airtable,
    destination,
    shopify_product,
    *,
    apply=False,
    airtable_before_by_id=None,
):
    """Check status and prepare all variants before applying writes.

    The parent can remain saved if a later variant write fails.

    Args:
        airtable (requests.Session): Authenticated Airtable client.
        destination (tuple[str, str, set[str]]): Product URL, variant URL,
            and accepted statuses from load_airtable_destination().
        shopify_product (dict): Shopify product with all variant nodes.
        apply (bool): Send writes after validating the product status.
        airtable_before_by_id (dict[str, dict] | None): Airtable record
            ID to initial field values, or None to omit change reporting.

    Raises:
        ShopifyVariantError: Invalid variant data blocked the apply.
    """
    products_url, variants_url, statuses = destination
    variants = shopify_product["variants"]["nodes"]
    status = shopify_product["status"]
    if status not in statuses:
        label = "the current Shopify status"
        if status in ("ACTIVE", "ARCHIVED", "DRAFT", "UNLISTED"):
            label = status
        raise AirtableValidationError(
            f"Add {label} to the choices in Airtable Products.Shopify Status."
        )
    if not apply:
        return

    # A local mapping error must not leave a saved parent.
    variant_fields = [
        map_variant_fields(variant, position)
        for position, variant in enumerate(variants, 1)
    ]
    product_record, = upsert(
        airtable,
        products_url,
        "Shopify Product ID",
        [map_product_fields(shopify_product)],
        typecast=True,
        airtable_before_by_id=airtable_before_by_id,
    )
    parent_id = product_record["id"]

    # A linked-record field takes a list even for a single parent.
    for fields in variant_fields:
        fields["Product"] = [parent_id]
    if variant_fields:
        records = []

        # Airtable accepts up to ten records per batch write.
        for offset in range(0, len(variant_fields), 10):
            records.extend(upsert(
                airtable,
                variants_url,
                "Shopify Variant ID",
                variant_fields[offset:offset + 10],
                airtable_before_by_id=airtable_before_by_id,
            ))

        # Confirm the response contains all expected variants and links.
        expected = {variant["id"] for variant in variants}
        linked = {
            row["fields"]["Shopify Variant ID"]
            for row in records
            if row["fields"].get("Product") == [parent_id]
        }
        if linked != expected or len(records) != len(expected):
            raise AirtableValidationError(
                "Airtable did not return the expected linked variants."
            )
    print(f"Verified {len(variants)} variants linked to {parent_id}.")


def main():
    """Run a single-product or catalog preview or sync."""
    # Normalize the input before opening API sessions.
    parser = argparse.ArgumentParser(description=__doc__)
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument(
        "product_id", nargs="?", help="Shopify product GID or numeric ID"
    )
    target.add_argument(
        "--catalog", action="store_true", help="Process the full catalog"
    )
    parser.add_argument(
        "--apply", action="store_true", help="Write records to Airtable"
    )
    args = parser.parse_args()
    product_id = args.product_id
    if product_id is not None:
        prefix = "gid://shopify/Product/"
        numeric_id = product_id.removeprefix(prefix)
        if not numeric_id.isascii() or not numeric_id.isdecimal():
            parser.error("product_id must be a numeric ID or Shopify GID")
        product_id = f"{prefix}{numeric_id}"

    load_dotenv()
    with ExitStack() as resources:
        shopify = resources.enter_context(requests.Session())
        airtable = resources.enter_context(requests.Session())
        engine = create_database_engine() if args.apply else None
        if engine is not None:
            resources.callback(engine.dispose)

        # Snapshot Airtable for preview and write reports.
        destination = load_airtable_destination(airtable)
        products_url, variants_url, _ = destination
        airtable_products_by_shopify_id = index_airtable_records(
            airtable, products_url, "Shopify Product ID"
        )
        airtable_variants_by_shopify_id = index_airtable_records(
            airtable, variants_url, "Shopify Variant ID"
        )
        airtable_before_by_id = {}
        if args.apply:
            for records_by_shopify_id in (
                airtable_products_by_shopify_id,
                airtable_variants_by_shopify_id,
            ):
                for matching_rows in records_by_shopify_id.values():
                    for airtable_row in matching_rows:
                        airtable_before_by_id[airtable_row["id"]] = (
                            airtable_row["fields"]
                        )

        # Reuse one Shopify token across discovery and product fetches.
        auth = shopify_connection(shopify)
        if args.catalog:
            shopify_targets = iter_catalog_products(shopify, auth=auth)
        else:
            shopify_targets = [{"id": product_id}]

        # Process each target and print its preview or write result.
        completed = 0
        for item in shopify_targets:
            print(f"Processing {item['id']}")
            shopify_product = fetch_product(shopify, item["id"], auth=auth)
            count = len(shopify_product["variants"]["nodes"])
            summary = f"Shopify: {shopify_product['title']}, {count} variants"
            if args.apply:
                print(summary)
                shopify_id = shopify_product["id"]
                with record_sync_attempt(engine, shopify_id) as attempt_id:
                    print(f"Sync attempt {attempt_id}")
                    sync_product(
                        airtable,
                        destination,
                        shopify_product,
                        apply=True,
                        airtable_before_by_id=airtable_before_by_id,
                    )
                print(f"Sync attempt {attempt_id} succeeded.")
            else:
                status, details = preview_product(
                    shopify_product,
                    airtable_products_by_shopify_id,
                    airtable_variants_by_shopify_id,
                )
                print(f"{summary} [{status}]")
                for detail in details:
                    print(f"  {detail}")
                if shopify_product["status"] not in destination[2]:
                    print(
                        "  Apply blocked: Shopify status absent in Airtable."
                    )

            print()
            completed += 1

        if args.apply:
            print(f"Synced {completed} products.")
        else:
            print(f"Checked {completed} products. Use --apply to write.")


if __name__ == "__main__":
    try:
        main()
    except requests.HTTPError as error:
        response = error.response
        if response is not None and (response.url or "").startswith(
            "https://api.airtable.com/"
        ):
            operation = "airtable_read"
            if response.request and response.request.method == "PATCH":
                operation = "airtable_patch"
        else:
            operation = "shopify_read"
        raise SystemExit(
            classify_sync_failure(operation, error).error_message
        ) from None
    except ShopifyGraphQLError as error:
        raise SystemExit(
            classify_sync_failure("shopify_read", error).error_message
        ) from None
    except requests.RequestException as error:
        raise SystemExit(
            f"API connection failed: {type(error).__name__}"
        ) from None
    except SQLAlchemyError as error:
        raise SystemExit(
            f"Database setup failed ({type(error).__name__}). "
            "Check DATABASE_URL."
        ) from None
    except (
        AirtableWriteOutcomeUnknown, SyncAttemptError, KeyError, ValueError
    ) as error:
        raise SystemExit(str(error)) from None
