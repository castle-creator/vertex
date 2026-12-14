# Vertex architecture

Vertex provides a manually invoked Shopify-to-Airtable catalog sync. Apply mode records per-product attempts in PostgreSQL. Preview only reads Shopify and Airtable.

## Components

| Component | Responsibility |
|---|---|
| [Catalog CLI](scripts/sync_catalog.py) | Selects one product or the entire catalog. Reads Shopify and Airtable, maps source data, and previews or applies the sync. |
| Shopify Admin GraphQL | Supplies the store's product IDs, variants, and canonical values for the current sync direction. |
| Airtable REST API | Stores the product and variant mirror. Returns the record IDs used to link variants to products. |
| [Sync attempt model](src/vertex/models.py) | Defines the database record for one product sync execution and its outcome. |
| [Attempt persistence](src/vertex/sync_attempts.py) | Commits an attempt before its Airtable writes and records the final outcome in a separate transaction. |
| [Database connection check](scripts/check_database.py) | Provides the current SQLAlchemy engine setup and a read-only check of the configured database, login, and schema permissions. |
| [Alembic environment](migrations/env.py) | Connects to PostgreSQL, loads model metadata for schema comparison, and applies or renders committed revisions. |

The older API scripts under `scripts/` are manual probes. Use the commands in the [README](README.md) for normal setup and operation.

## Data flows

```mermaid
flowchart TD
    C["CLI: select product or catalog"] --> A["Read Airtable schema and rows"]
    A --> S["Fetch Shopify product and all variant pages"]
    S --> M["Map to Airtable fields"]
    M --> P["Preview: compare and report"]
    M --> B["Apply: commit a running PostgreSQL attempt"]
    B --> W["Upsert the Airtable product"]
    W --> V["Use the returned Airtable ID to upsert variants"]
    V --> R["Validate returned links and report changes"]
    R --> F["Commit the attempt outcome"]
```

**Preview.** The CLI groups Airtable rows by Shopify ID and compares them with the values apply would send. It reports missing records, drift, duplicate matching IDs, and extra linked variants. A preview performs reads only.

**Apply.** The CLI checks the destination schema and product status before writing. It upserts the parent by Shopify product ID, then upserts the variants by Shopify variant ID in batches of up to ten. The parent record ID goes into each variant's Airtable link field. The CLI verifies the links in Airtable's responses and stops on errors. Its before-and-after report compares the initial Airtable read with the response to each write. A concurrent edit can affect what that comparison shows.

**Attempt history.** The CLI commits a `running` row after fetching the product and before applying its writes. If the insert cannot commit, apply stops before that product's first PATCH. A second PostgreSQL transaction records `succeeded`, `failed`, or `outcome_unknown`. A known failure can follow a partial write. An inconclusive PATCH response can leave the remote outcome unknown. If the process stops before finalization, the last committed state remains `running`. The schema also allows `interrupted` for a confirmed stopped attempt. An application command to mark interruptions and manage recovery is planned.

For a confirmed Airtable HTTP rejection, `error_message` includes the HTTP status and any text in the response's structured `error.type` and `error.message` fields. When those details are unavailable, the summary contains the HTTP status alone.

## Invariants and boundaries

- A preview never writes to Shopify, Airtable, or PostgreSQL. Airtable writes require explicit `--apply`.
- Shopify IDs are stable external matching keys. Airtable record IDs identify the destination rows and are the values used in link fields.
- Each variant page must be fetched before writing that product. Each expected Airtable variant must reference the Airtable parent returned by the product upsert.
- Repeating the same set-value upsert with a unique match converges on the same records and mapped values. The CLI still sends requests for matched rows. This property does not deduplicate webhook deliveries.
- A successful Airtable write survives a later error in Vertex. A PostgreSQL rollback cannot undo it. The current sync does not delete stale rows or remove extra links.
- No PostgreSQL transaction stays open during the Airtable writes. An attempt whose outcome was already recorded cannot be finalized again.
- The attempt schema permits multiple rows for a Shopify product. A running row has no finish time. A recorded outcome has a finish time.

## Design decisions

### Match with Shopify IDs and link with Airtable IDs

Product titles and SKUs can change, and an SKU can be absent. Use the Shopify global ID as the external key for each record type. Using Airtable IDs as the source matching key would require a mapping before the first import. The trade-off is that the destination must keep Shopify IDs unique within each table. Preview surfaces duplicates for review.

### Separate preview from apply

An operator needs to inspect missing or changed fields before sending updates. Requiring `--apply` makes the write boundary explicit while both paths use the same mapping rules. Apply reads and processes the state available in that run. An earlier preview does not reserve records or freeze either system's data.

### Keep sync history in PostgreSQL

The Airtable catalog is a product mirror. Its current values cannot describe each attempt or why one stopped. Store attempt history in PostgreSQL so the application can distinguish separate runs for the same product. Separate commits around remote writes avoid keeping a database transaction open across HTTP requests. The trade-off is that a crash or lost response can leave an ambiguous outcome that recovery must investigate.

## Product job queue

[enqueue_sync_job()](src/vertex/sync_jobs.py) accepts a Shopify product GID and the first trigger (manual, webhook or scheduled). The caller owns the transaction. Concurrent requests for the same pending product return the same job ID and preserve the original trigger. A request after processing starts can create a pending successor because the running job may already have fetched Shopify data.

PostgreSQL permits one pending successor per product. A second partial unique index lets only one job for that product occupy any of `running`, `retry_pending` or `recovery_pending` at a time. Completed jobs remain in history.

[claim_sync_job()](src/vertex/sync_jobs.py) uses PostgreSQL `FOR UPDATE SKIP LOCKED` to claim the oldest available pending job, breaking ties by ID. It skips products with running work or a pending retry or recovery. The job becomes running and its linked attempt starts in one transaction. An insert failure rolls back both changes. The caller receives the job ID, attempt ID and product GID after commit, or `None` if no job is available. Shopify fetching belongs after that commit.

[finish_sync_job()](src/vertex/sync_jobs.py) checks that the job and attempt are both running and match the claim's IDs and product. It records the attempt's finish time and diagnostic and updates the job in one transaction. If either guard fails, neither record changes. The direct CLI finalizer only accepts unlinked attempts.

| Attempt outcome | Job status | What happens to a queued successor |
| --- | --- | --- |
| succeeded | succeeded | Eligible for claiming |
| failed | failed | Eligible for claiming |
| failed with `retryable=True` | retry_pending | Waits for the original job |
| interrupted or outcome_unknown | recovery_pending | Waits for recovery |

[fail_sync_job()](src/vertex/sync_jobs.py) passes the operation and exception to [classify_sync_failure()](src/vertex/sync_attempts.py) before finalization. The operation distinguishes a read from a potentially saved write.

| Failure | Decision |
| --- | --- |
| Connect timeout, read operation timeout, or read HTTP 408, 500, 502, 503 or 504 | Retry pending |
| Shopify HTTP 429 or a GraphQL response containing only THROTTLED errors | Retry pending |
| Airtable HTTP 429 with TOO_MANY_REQUESTS | Retry pending |
| Unconfirmed Airtable PATCH, including a read timeout, HTTP 408 or server error | Recovery pending |
| Validation errors, permission errors, billing limits or unrecognized rejections | Failed |

Mixed GraphQL errors do not qualify for automatic retry. A failure can follow an earlier successful write. These decisions apply to queue claims. Scheduling retries, inspecting uncertain writes and running the worker are still pending.

The row lock ends at commit. The running status keeps a successor waiting but cannot prove the original worker is alive. Worker execution, ownership checks and recovery are pending. The direct CLI still records unlinked attempts after fetching Shopify.

## Planned boundaries

FastAPI will receive authenticated Shopify webhooks and register events before background processing. Event claiming, retries, reconciliation, health endpoints, and approved Airtable-to-Shopify updates are planned. The approval trigger and editable fields are open design decisions.
