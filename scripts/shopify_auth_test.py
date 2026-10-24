import json
import os

import requests
from dotenv import load_dotenv


load_dotenv()

shop = os.getenv("SHOPIFY_SHOP")
client_id = os.getenv("SHOPIFY_CLIENT_ID")
client_secret = os.getenv("SHOPIFY_CLIENT_SECRET")

if not all((shop, client_id, client_secret)):
    raise SystemExit("Missing Shopify configuration in .env")

# URL to request an access token
url = f"https://{shop}.myshopify.com/admin/oauth/access_token"

response = requests.post(
    url,
    headers={
        "Content-Type": "application/x-www-form-urlencoded"
    },
    data={
        "grant_type": "client_credentials",
        "client_id": client_id,
        "client_secret": client_secret,
    },
    timeout=20
)

print("HTTP status:", response.status_code)

if response.ok:
    result = response.json()

    access_token = result["access_token"]

    print("Token received:", bool(result.get("access_token")))
    print("Scopes:", result.get("scope"))
    print("Expires in:", result.get("expires_in"), "seconds")

    graphql_url = (
        f"https://{shop}.myshopify.com"
        "/admin/api/2026-10/graphql.json"
    )

    query = """
    query InspectCatalog {
        products(first: 2, sortKey: TITLE) {
            nodes {
                id
                title
                handle
                vendor
                productType
                status
                tags
                updatedAt

                variants(first: 3) {
                    nodes {
                        id
                        title
                        sku
                        price
                        inventoryQuantity

                        inventoryItem {
                            id
                            tracked

                            inventoryLevels(first: 3) {
                                nodes {
                                    location {
                                        id
                                        name
                                    }
                                    quantities(names: ["available", "on_hand"]) {
                                        name
                                        quantity
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    """

    graphql_response = requests.post(
        graphql_url,
        headers={
            "Content-Type": "application/json",
            "X-Shopify-Access-Token": result["access_token"],
        },
        json={"query": query},
        timeout=20,
    )

    print("GraphQL HTTP status:", graphql_response.status_code)
    print(json.dumps(graphql_response.json(), indent=2))

else:
    print("Token request failed. Check the HTTP status.")
