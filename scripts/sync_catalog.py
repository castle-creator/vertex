"""Mirror Shopify products and their variants into Airtable."""

import argparse
import os
from datetime import datetime
from time import sleep
from urllib.parse import quote

import requests
from dotenv import load_dotenv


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
    """Get the GraphQL URL and request headers for one read operation."""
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
    """Execute a GraphQL query and return its data."""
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
        raise ValueError(f"Shopify GraphQL errors: {payload['errors']}")
    return payload["data"]


def next_cursor(connection, seen):
    """Return the next Shopify cursor, or None at the end."""
    if not connection["pageInfo"]["hasNextPage"]:
        return None

    # Reject missing or repeated cursors to avoid re-reading a page.
    cursor = connection["pageInfo"]["endCursor"]
    if not cursor or cursor in seen:
        raise ValueError("Shopify returned no new cursor for the next page.")
    seen.add(cursor)
    return cursor


def iter_catalog_products(session, *, page_size=50, auth=None):
    """Yield product IDs and titles in Shopify catalog order."""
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
    """Return one product with all variant pages collected under nodes."""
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
    session, url, key, fields, *, typecast=False, airtable_before_by_id=None
):
    """PATCH an Airtable batch by Shopify ID and return the saved rows."""
    # Pace this process. Other clients still share the base limit.
    sleep(0.25)

    # A Shopify ID lets Airtable match or create the destination record.
    response = session.patch(
        url,
        json={
            "performUpsert": {"fieldsToMergeOn": [key]},
            "records": [{"fields": row} for row in fields],
            "typecast": typecast,
        },
        timeout=20,
    )
    response.raise_for_status()
    result = response.json()
    print(
        f"{key}: {len(result['createdRecords'])} created, "
        f"{len(result['updatedRecords'])} matched"
    )
    if airtable_before_by_id is not None:
        report_upsert_changes(result, key, fields, airtable_before_by_id)
    return result["records"]


def load_airtable_destination(airtable):
    """Read table URLs and validate the link used by variant writes."""
    # Check the destination schema before sending any writes.
    base_id = os.environ["AIRTABLE_BASE_ID"]
    token = os.environ["AIRTABLE_TOKEN"]
    airtable.headers["Authorization"] = f"Bearer {token}"
    schema = airtable.get(
        f"https://api.airtable.com/v0/meta/bases/{base_id}/tables",
        timeout=20,
    )
    schema.raise_for_status()
    tables = {table["name"]: table for table in schema.json()["tables"]}
    products, variant_table = tables["Products"], tables["Variants"]
    product_schema = {field["name"]: field for field in products["fields"]}
    variant_schema = {
        field["name"]: field for field in variant_table["fields"]
    }

    status_choices = product_schema["Shopify Status"]["options"]["choices"]
    statuses = {choice["name"] for choice in status_choices}

    link = variant_schema["Product"]
    if (
        link["type"] != "multipleRecordLinks"
        or link["options"]["linkedTableId"] != products["id"]
    ):
        raise ValueError(
            "Variants.Product must link to the Products table."
        )
    base_url = f"https://api.airtable.com/v0/{base_id}"
    return (
        f"{base_url}/{quote(products['id'])}",
        f"{base_url}/{quote(variant_table['id'])}",
        statuses,
    )


def map_product_fields(product):
    """Build the Airtable field values for a Shopify product."""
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


def map_variant_fields(variant, parent_id):
    """Build the Airtable field values for a linked Shopify variant."""
    inventory_item = variant["inventoryItem"] or {}
    return {
        "Variant Name": variant["title"],
        "Shopify Variant ID": variant["id"],
        "Product": [parent_id],
        "SKU": variant["sku"],
        "Price": float(variant["price"]),
        "Available Quantity": variant["inventoryQuantity"],
        "Inventory Tracked": inventory_item.get("tracked", False),
        "Shopify Inventory Item ID": inventory_item.get("id"),
    }


def index_airtable_records(airtable, url, key):
    """Read every Airtable page and group rows by Shopify ID."""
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
    """Return mapped field names whose Airtable values differ."""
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


def report_upsert_changes(result, key, submitted_rows, airtable_before_by_id):
    """Print changes for records confirmed by an Airtable PATCH."""
    created_ids = set(result["createdRecords"])
    submitted_by_shopify_id = {row[key]: row for row in submitted_rows}
    for airtable_row in result["records"]:
        airtable_id = airtable_row["id"]
        airtable_fields_after = airtable_row["fields"]
        shopify_id = airtable_fields_after[key]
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
    """Compare one Shopify product and its current variants with Airtable."""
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
    for variant in shopify_variants:
        matching_variant_rows = airtable_variants_by_shopify_id.get(
            variant["id"], []
        )
        label = f"{variant['title']} ({variant['id']})"
        if not matching_variant_rows:
            details.append(f"Missing variant: {label}")
            continue
        airtable_variant_row = matching_variant_rows[0]
        current_variant_row_ids.add(airtable_variant_row["id"])
        expected = map_variant_fields(variant, airtable_product_row["id"])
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
    airtable, destination, product, *, apply=False, airtable_before_by_id=None
):
    """Validate product status and optionally upsert linked Airtable rows.

    The parent can remain saved if a later variant write fails.
    """
    products_url, variants_url, statuses = destination
    variants = product["variants"]["nodes"]
    status = product["status"]
    if status not in statuses:
        raise ValueError(f"Shopify status {status} is absent in Airtable.")
    if not apply:
        return

    # Save the parent first to get the Airtable ID needed for the links.
    product_record, = upsert(
        airtable,
        products_url,
        "Shopify Product ID",
        [map_product_fields(product)],
        typecast=True,
        airtable_before_by_id=airtable_before_by_id,
    )
    parent_id = product_record["id"]

    # A linked-record field takes a list even for a single parent.
    variant_fields = [
        map_variant_fields(variant, parent_id) for variant in variants
    ]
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
            raise ValueError(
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
    with requests.Session() as shopify, requests.Session() as airtable:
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
                sync_product(
                    airtable, destination, shopify_product,
                    apply=True, airtable_before_by_id=airtable_before_by_id,
                )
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
        raise SystemExit(
            f"API returned HTTP {response.status_code}: {response.text}"
        ) from None
    except requests.RequestException as error:
        raise SystemExit(
            f"API connection failed: {type(error).__name__}"
        ) from None
    except (KeyError, ValueError) as error:
        raise SystemExit(str(error)) from None
