import os
import requests
from dotenv import load_dotenv

load_dotenv()

token = os.getenv("AIRTABLE_TOKEN")
base_id = os.getenv("AIRTABLE_BASE_ID")

if not token or not base_id:
    raise SystemExit("Missing Airtable configuration")

url = f"https://api.airtable.com/v0/meta/bases/{base_id}/tables"

response = requests.get(
    url,
    headers={
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
    },
    timeout=20,
)

print("HTTP status:", response.status_code)
response.raise_for_status()

data = response.json()

for table in data["tables"]:
    print(f"\nTable: {table['name']}")
    print(f"ID: {table['id']}")

    for field in table["fields"]:
        print(f"  {field['name']}: {field['type']}")
