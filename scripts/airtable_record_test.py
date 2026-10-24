import os
import json
import requests
from dotenv import load_dotenv

load_dotenv()

token = os.getenv("AIRTABLE_TOKEN")
base_id = os.getenv("AIRTABLE_BASE_ID")

table_id = "tblOGGOSo9ZkCteds"

url = f"https://api.airtable.com/v0/{base_id}/{table_id}"

headers = {
    "Authorization": f"Bearer {token}",
    "Content-Type": "application/json",
}

response = requests.post(
    url,
    headers=headers,
    json={
        "fields": {
            "Name": "Vertex API Test",
            "Notes": "Created by Python",
        }
    },
    timeout=20,
)

print("Create status:", response.status_code)
response.raise_for_status()

record = response.json()
print(json.dumps(record, indent=2))

record_id = record["id"]

read_response = requests.get(
    f"{url}/{record_id}",
    headers=headers,
    timeout=20,
)

print("\nRead status:", read_response.status_code)
read_response.raise_for_status()
print(json.dumps(read_response.json(), indent=2))
