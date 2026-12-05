"""Mirror one Shopify product and its variants into Airtable."""

import argparse
import os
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
    if not connection["pageInfo"]["hasNextPage"]:
        return None

    # A missing or repeated cursor would prevent the loop from advancing.
    cursor = connection["pageInfo"]["endCursor"]
    if not cursor or cursor in seen:
        raise ValueError("Shopify returned no new cursor for the next page.")
    seen.add(cursor)
    return cursor


def iter_catalog_products(session, *, page_size=50):
    """Yield product IDs and titles in Shopify catalog order."""
    url, headers = shopify_connection(session)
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


def fetch_product(session, product_id, *, page_size=50):
    """Return one product with all variant pages collected under nodes."""
    url, headers = shopify_connection(session)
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


def upsert(session, url, key, fields, *, typecast=False):
    # Match by Shopify ID. Wrap each field dict in an Airtable record.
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
    return result["records"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("product_id", help="Shopify product GID or numeric ID")
    parser.add_argument(
        "--apply", action="store_true", help="Write records to Airtable"
    )
    args = parser.parse_args()
    product_id = args.product_id
    if product_id.isascii() and product_id.isdecimal():
        product_id = f"gid://shopify/Product/{product_id}"

    prefix = "gid://shopify/Product/"
    numeric_id = product_id.removeprefix(prefix)
    if (
        not product_id.startswith(prefix)
        or not numeric_id.isascii()
        or not numeric_id.isdecimal()
    ):
        parser.error("product_id must be a numeric ID or Shopify product GID")

    load_dotenv()
    with requests.Session() as shopify, requests.Session() as airtable:
        product = fetch_product(shopify, product_id)
        variants = product["variants"]["nodes"]
        print(f"Shopify: {product['title']}, {len(variants)} variants")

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
        status = product["status"]
        if status not in statuses:
            raise ValueError(f"Shopify status {status} is absent in Airtable.")

        link = variant_schema["Product"]
        if (
            link["type"] != "multipleRecordLinks"
            or link["options"]["linkedTableId"] != products["id"]
        ):
            raise ValueError(
                "Variants.Product must link to the Products table."
            )
        if not args.apply:
            print("Airtable schema checks passed. Use --apply to write.")
            return

        product_fields = {
            "Product Title": product["title"],
            "Shopify Product ID": product["id"],
            "Handle": product["handle"],
            "Vendor": product["vendor"],
            "Product Type": product["productType"],
            "Shopify Status": product["status"],
            "Tags": product["tags"],
            "Shopify Updated At": product["updatedAt"],
        }
        base_url = f"https://api.airtable.com/v0/{base_id}"

        # Save the parent first to get the Airtable ID needed for the links.
        product_record, = upsert(
            airtable,
            f"{base_url}/{quote(products['id'])}",
            "Shopify Product ID",
            [product_fields],
            typecast=True,
        )
        parent_id = product_record["id"]

        # A linked-record field takes a list even for a single parent.
        variant_fields = []
        for variant in variants:
            inventory_item = variant["inventoryItem"] or {}
            variant_fields.append({
                "Variant Name": variant["title"],
                "Shopify Variant ID": variant["id"],
                "Product": [parent_id],
                "SKU": variant["sku"],
                "Price": float(variant["price"]),
                "Available Quantity": variant["inventoryQuantity"],
                "Inventory Tracked": inventory_item.get("tracked", False),
                "Shopify Inventory Item ID": inventory_item.get("id"),
            })
        if variant_fields:
            variants_url = f"{base_url}/{quote(variant_table['id'])}"
            records = []

            # Airtable accepts up to ten records per batch write.
            for offset in range(0, len(variant_fields), 10):
                records.extend(upsert(
                    airtable,
                    variants_url,
                    "Shopify Variant ID",
                    variant_fields[offset:offset + 10],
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
