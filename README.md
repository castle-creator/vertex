# Vertex

Vertex is a Python integration that mirrors Shopify product data into
Airtable. Run it manually for one product or for a full catalog backfill.
It reads Shopify Admin GraphQL version `2026-10` and writes linked
`Products` and `Variants` records through Airtable's REST API.

The sync matches records by Shopify product and variant IDs. Airtable
creates missing records and updates existing matches. Vertex writes the
product first, then uses its Airtable record ID to link each variant.
Repeat runs resend the mapped fields.

The PostgreSQL queue supports registering jobs and running one pending
job on demand. The catalog CLI still runs directly. No background process
currently polls the queue, retries writes or receives webhooks.

See [Architecture](ARCHITECTURE.md) for the component map, data flows,
and design decisions.

## Setup

Use Python 3.13 and run these commands from the repository root in PowerShell.

```powershell
python -m venv vertexenv
.\vertexenv\Scripts\python.exe -m pip install -r requirements.txt
Copy-Item .env.example .env
```

Fill in the local `.env` file.

| Variable | Value |
|---|---|
| `SHOPIFY_SHOP` | Permanent shop subdomain, without `.myshopify.com` |
| `SHOPIFY_CLIENT_ID` | Shopify app client ID |
| `SHOPIFY_CLIENT_SECRET` | Shopify app client secret |
| `AIRTABLE_TOKEN` | Airtable personal access token for the destination base |
| `AIRTABLE_BASE_ID` | Destination Airtable base ID |
| `DATABASE_URL` | PostgreSQL URL for apply, database checks, and migrations |

Use a Shopify app and store in the same organization for the client
credentials flow. The app needs access to read products and inventory.
The Airtable token needs access to the base, schema read, and record read
and write permissions for the full sync. Keep credentials in `.env`.

### Airtable tables

Create the following tables and fields. The script looks up table IDs
from their names. Field names must match the names below.

| Table | Field type | Fields |
|---|---|---|
| Products | Single line text | Product Title (primary), Shopify Product ID, Handle, Vendor, Product Type |
| Products | Single select | Shopify Status, with choices matching the Shopify statuses to sync |
| Products | Multiple select | Tags |
| Products | Date with time | Shopify Updated At |
| Variants | Single line text | Variant Name (primary), Shopify Variant ID, SKU, Shopify Inventory Item ID |
| Variants | Number | Price, Available Quantity |
| Variants | Checkbox | Inventory Tracked |
| Variants | Link to another record | Product, linked to the Products table |

Name the reciprocal linked field on Products `Variants`. A product can
link to multiple variants. The product upsert enables Airtable typecasting
for Tags, which can add missing select choices when permitted.

Preview, direct apply and the worker check both table names, all listed
field names, the Shopify Status single-select choices and the two link
targets before writing. If a field is missing, check whether it was
renamed and restore the expected name or field definition above. Vertex
does not recreate schema fields. A direct CLI schema failure occurs
before opening an attempt. A worker has already claimed its attempt.

## Run a single-product sync

Replace `YOUR_PRODUCT_ID` with the numeric ID from a Shopify Admin product
URL or a full Shopify product GID such as `gid://shopify/Product/123`.

```powershell
.\vertexenv\Scripts\python.exe scripts/sync_catalog.py YOUR_PRODUCT_ID
```

This reads Shopify and Airtable and previews the product and its variants.
The report shows whether the product is missing, up to date, out of date,
or has duplicate IDs. It lists changed fields and missing variants.
Before using `--apply`, [configure PostgreSQL](#check-postgresql-connectivity)
and [apply the committed migrations](#apply-the-database-migrations).
Preview works without a database connection.

```powershell
.\vertexenv\Scripts\python.exe scripts/sync_catalog.py YOUR_PRODUCT_ID --apply
```

The write records a PostgreSQL attempt per product and prints its ID.
It reports created records, changed fields with their before and
after values, and matches whose fields stayed the same. The before values
come from the Airtable read at the start of the run. It verifies the variant
links in Airtable's response. Both apply and the worker read all variant
pages and prepare every variant before writing that product. A missing
field or invalid price stops the write. The diagnostic identifies the
field and the variant's position, counting from 1 across pages. A null
SKU, inventory quantity or inventory item is allowed. After the product
write, Vertex links and sends variants in batches of up to ten records.

## Run a catalog backfill

Run the read-only preview first. It reads both Airtable tables and
compares each Shopify product and its variants with their matching rows.
It also reports Shopify statuses that would block an Airtable write.

```powershell
.\vertexenv\Scripts\python.exe scripts/sync_catalog.py --catalog
```

Adding `--apply` upserts every selected product and its current variants,
including records the preview reported as up to date. The command stops on a
failure. Earlier writes can already be present. After resolving the error,
rerun the command to match existing rows by Shopify ID and fill in missing
rows. The backfill performs upserts only. Removal of stale destination
records is a future reconciliation feature.

```powershell
.\vertexenv\Scripts\python.exe scripts/sync_catalog.py --catalog --apply
```

## Run one queued product job

After configuring PostgreSQL and applying the migrations, use this
command to process at most one eligible pending job.

```powershell
.\vertexenv\Scripts\python.exe scripts/run_worker.py --apply
```

This command can write to Airtable. It requires `--apply` and has no
preview mode. It takes the oldest eligible job registered through
`enqueue_sync_job()`. The catalog CLI does not enqueue jobs. Avoid
running a direct apply for the same product while a worker is active.

The worker prints the job, attempt and product IDs before fetching
Shopify data. It exits with code 0 on success or when no job is eligible.
An idle run makes no API calls. A failed or waiting job returns code 1.
For a database error, check both rows and preview the product before
attempting any repair. An Airtable write can survive a failed commit.
The worker does not resume running or waiting jobs.

After finalization the worker writes a JSON log entry to standard error
with the job, attempt, product, initial trigger, outcome and any failure
reason. `retryable` indicates eligibility only. No retry is scheduled.
For a missing field, correct the table in Airtable, then use the catalog
preview to verify the schema and review outstanding differences. Check
the linked attempt's `error_message` in PostgreSQL if the log is unavailable.

## Check PostgreSQL connectivity

Set `DATABASE_URL` in the ignored local `.env`. For a local PostgreSQL
instance, use a URL of this form:

```dotenv
DATABASE_URL=postgresql+psycopg://vertex_app:ENCODED_PASSWORD@localhost:5432/vertex_sync
```

Use your actual host and port and URL-encode reserved characters in the
password. Then run:

```powershell
.\vertexenv\Scripts\python.exe scripts/check_database.py
```

The check prints the database, active role, and whether it can create
objects in the `public` schema. It runs a read-only SELECT.

## Apply the database migrations

After confirming that `DATABASE_URL` points to the dedicated Vertex
database, apply the committed migrations from the repository root:

```powershell
.\vertexenv\Scripts\python.exe -m alembic upgrade head
```

The migrations create `sync_attempts` and `sync_jobs`. Alembic tracks
the applied revision in `alembic_version`. Check the installed revision
and compare the database with the models after upgrading.

```powershell
.\vertexenv\Scripts\python.exe -m alembic current
.\vertexenv\Scripts\python.exe -m alembic check
```

Expect the current revision to show `(head)` and no new upgrade operations.

Apply mode requires this schema and commits a running attempt before
sending an Airtable PATCH. It records the outcome in a separate
transaction. Check the attempt ID in PostgreSQL if the run stops after
an error. A stopped process can leave its last committed state
as `running`.

## Verify the setup

A read-only catalog preview checks Shopify and Airtable connectivity and
shows which records differ. The PostgreSQL check above verifies the
database connection and the migration role's schema permission. These
checks use the configured services. To run the isolated tests from
the repository root, leave `VERTEX_TEST_POSTGRES` unset.

```powershell
.\vertexenv\Scripts\python.exe -m unittest discover -s tests -v
```

The attempt tests use in-memory SQLite. API failure tests simulate
Shopify and Airtable responses. Queue tests appear as skipped unless
explicitly enabled. To run the full suite, point `DATABASE_URL` at a
development PostgreSQL database where the role can create schemas. Each
queue test creates a unique schema, applies the migrations, reverses
them and drops the schema. From PowerShell run the following.

```powershell
$env:VERTEX_TEST_POSTGRES = "1"
.\vertexenv\Scripts\python.exe -m unittest discover -s tests -v
Remove-Item Env:VERTEX_TEST_POSTGRES
```

The full suite should finish with no failures or skips. It does not
contact Shopify or Airtable. Verify live writes separately using a
development store and base.

## Reading sync history

Direct CLI attempts have a null `sync_job_id`. Queue claims link each
attempt to a job. Jobs in `retry_pending` or `recovery_pending` block
later jobs for the same product. Resolve waiting jobs before downgrading
past the revision that introduced these statuses.

For an `outcome_unknown` attempt, preview the product again before
deciding whether to apply a repair. A timeout can follow a saved write.
The preview shows current differences and leaves the original attempt
unchanged. See [queue outcomes](ARCHITECTURE.md#product-job-queue).

## Roadmap

- Worker polling, durable record mappings, retries, and reconciliation
- Shopify webhook intake with FastAPI
- Approved Airtable-to-Shopify updates
