# PRD — Local Serverless Data Pipeline


## 1. Overview

A fully local, event-driven data ingestion pipeline that replicates a production-grade AWS serverless architecture using Docker Compose. No AWS account required. The pipeline ingests structured CSV data with schema validation driven by a separate JSON config layer.

### Core Principle

Two-phase design: **config first, data second.** A validation config must exist before a CSV file can be ingested. This decouples schema rules from code — adding a new file type requires only uploading a new JSON config, not deploying new code.

---

## 2. AWS Equivalence Map

| Local Component | AWS Equivalent | What It Does |
|---|---|---|
| MinIO | Amazon S3 | Object storage for configs and CSV files |
| RabbitMQ (AMQP) | Amazon SQS | Durable message queue between storage and compute |
| MinIO bucket notifications | S3 Event Notifications | Fires events on `ObjectCreated` without polling |
| config-worker (Python) | AWS Lambda | Phase 1 compute — config ingestion |
| data-worker (Python) | AWS Lambda | Phase 2 compute — CSV validation + DB insert |
| PostgreSQL | Amazon RDS (Postgres) | Persistent data store for configs, rows, audit |
| MailHog (SMTP) | Amazon SES | Email notifications for success and failure |
| DLX + DLQ (RabbitMQ) | SQS Dead Letter Queue | Captures messages that fail after max retries |

---

## 3. Full Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        LOCAL SERVERLESS PIPELINE                            │
│                                                                             │
│  OPERATOR                                                                   │
│     │                                                                       │
│     ├─── Upload JSON ──────▶ ┌─────────────────┐                           │
│     │                        │  configs-bucket  │  (MinIO)                 │
│     │                        └────────┬─────────┘                          │
│     │                                 │ ObjectCreated                       │
│     │                                 │ (PRIMARY AMQP notification)         │
│     │                                 ▼                                     │
│     │                        ┌─────────────────┐                           │
│     │                        │  config-exchange │  (RabbitMQ, direct)      │
│     │                        └────────┬─────────┘                          │
│     │                                 │ routing_key: config-uploads         │
│     │                                 ▼                                     │
│     │                        ┌─────────────────┐    ┌──────────────────┐   │
│     │                        │  config-uploads  │───▶│ config-uploads   │   │
│     │                        │  (main queue)    │    │ -dlq (on nack)   │   │
│     │                        └────────┬─────────┘    └──────────────────┘   │
│     │                                 │ consume                             │
│     │                                 ▼                                     │
│     │                        ┌─────────────────┐                           │
│     │                        │  config-worker   │  (Python, always-on)     │
│     │                        │                  │                           │
│     │                        │  1. Parse event  │                           │
│     │                        │  2. Download JSON│◀── MinIO (S3 API)        │
│     │                        │  3. Validate keys│                           │
│     │                        │  4. Upsert DB    │──▶ PostgreSQL             │
│     │                        │  5. Send email   │──▶ MailHog               │
│     │                        └─────────────────┘                           │
│     │                                                                       │
│     │                                                                       │
│     └─── Upload CSV ───────▶ ┌─────────────────┐                           │
│                               │   data-bucket   │  (MinIO)                 │
│                               └────────┬─────────┘                          │
│                                        │ ObjectCreated                       │
│                                        │ (SECONDARY AMQP notification)       │
│                                        ▼                                     │
│                               ┌─────────────────┐                           │
│                               │ingestion-exchange│  (RabbitMQ, direct)      │
│                               └────────┬─────────┘                          │
│                                        │ routing_key: ingestion-queue        │
│                                        ▼                                     │
│                               ┌─────────────────┐    ┌──────────────────┐   │
│                               │ ingestion-queue  │───▶│  ingestion-dlq   │   │
│                               │  (main queue)    │    │  (on nack)       │   │
│                               └────────┬─────────┘    └──────────────────┘   │
│                                        │ consume                             │
│                                        ▼                                     │
│                               ┌─────────────────┐                           │
│                               │   data-worker   │  (Python, always-on)     │
│                               │                 │                            │
│                               │  1. Parse event │                            │
│                               │  2. Download CSV│◀── MinIO (S3 API)         │
│                               │  3. Fetch config│◀── PostgreSQL             │
│                               │  4. File validate│                          │
│                               │  5. Field validate                          │
│                               │     │                                        │
│                               │  PASS ─────────▶ Create/truncate table     │
│                               │     │            Insert rows                │
│                               │     │            Write audit_log (success)  │
│                               │     │            Send email ──▶ MailHog     │
│                               │     │                                        │
│                               │  FAIL ─────────▶ Copy → data-bucket/error/ │
│                               │                  Write audit_log (failed)   │
│                               │                  Send email ──▶ MailHog     │
│                               └─────────────────┘                           │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘

                        ┌──────────────────────────────┐
                        │        PostgreSQL DB          │
                        │  ┌────────────────────────┐  │
                        │  │  validation_configs     │  │
                        │  │  (JSONB config store)   │  │
                        │  ├────────────────────────┤  │
                        │  │  <target_table>         │  │
                        │  │  (auto-created, typed)  │  │
                        │  ├────────────────────────┤  │
                        │  │  audit_log              │  │
                        │  │  (one row per CSV)      │  │
                        │  └────────────────────────┘  │
                        └──────────────────────────────┘
```

---

## 4. Service Topology

### 4.1 Startup Order (Docker Compose dependency chain)

```
rabbitmq (healthy)
    │
    └──▶ minio (healthy)  ←── depends on rabbitmq healthy
              │                (MinIO connects to RabbitMQ on start for AMQP targets)
              └──▶ minio-init (runs once, exits 0)
                        │
                        ├──▶ config-worker (stays running)
                        └──▶ data-worker   (stays running)

postgres (healthy)  ──▶ config-worker, data-worker
mailhog  (healthy)  ──▶ config-worker, data-worker
```

`minio-init` must complete successfully before either worker starts. This guarantees bucket event notifications are wired before workers begin consuming.

### 4.2 Service Details

| Service | Image | Restart Policy | Ports |
|---|---|---|---|
| rabbitmq | rabbitmq:3-management | — | 5672, 15672 |
| minio | minio/minio:latest | — | 9000, 9001 |
| postgres | postgres:16 | — | 5432 |
| mailhog | mailhog/mailhog:latest | — | 1025, 8025 |
| minio-init | python:3.11-slim | no | — |
| config-worker | local build | on-failure | — |
| data-worker | local build | on-failure | — |

---

## 5. Phase 1 — Config Ingestion

### Trigger
When a `.json` file is uploaded to `configs-bucket`, MinIO fires an `s3:ObjectCreated:*` event via the PRIMARY AMQP notification target to RabbitMQ.

### RabbitMQ Topology (Phase 1)

```
config-exchange (direct, durable)
    │
    ├── config-uploads (main queue, durable)
    │       x-dead-letter-exchange:    config-dlx
    │       x-dead-letter-routing-key: config-uploads-dlq
    │
config-dlx (direct, durable)
    │
    └── config-uploads-dlq (dead letter queue, durable)
```

### Processing Logic (config-worker)

1. **Parse MinIO event** — extract `bucket` and `key` from the JSON payload
2. **Filter** — skip non-`.json` files silently (ACK and move on)
3. **Download** — fetch the JSON file from MinIO via S3 API
4. **Structural validation** — check for required top-level keys:
   - `config_id` (string)
   - `file_prefix` (string) — used for CSV filename matching in Phase 2
   - `target_table` (string) — PostgreSQL table name to populate
   - `field_validation` (object) — field-level rules
5. **Upsert** — `INSERT ... ON CONFLICT (config_id) DO UPDATE` into `validation_configs`
6. **ACK** message
7. **Email** — success email with config summary, or rejection email on structural failure

### Config JSON Schema

```json
{
  "config_id":    "transactions",
  "description":  "Optional human-readable description",
  "file_prefix":  "demotransactions",
  "target_table": "transactions",
  "file_validation": {
    "required_columns": ["id", "amount", "currency"],
    "min_rows": 1,
    "max_rows": 1000000
  },
  "field_validation": {
    "id":       { "type": "integer",  "required": true },
    "amount":   { "type": "decimal",  "required": true },
    "currency": { "type": "string",   "required": true, "allowed_values": ["ngn", "ghs", "kes"] },
    "state":    { "type": "string",   "allowed_values": ["active", "inactive"] },
    "active":   { "type": "boolean" },
    "created":  { "type": "timestamp" }
  }
}
```

**Supported field types:**

| type | PostgreSQL type | Validation rule |
|---|---|---|
| `integer` | BIGINT | Must parse as `int` |
| `decimal` | NUMERIC | Must parse as `float` |
| `boolean` | BOOLEAN | Must be `true` or `false` (case-insensitive) |
| `timestamp` | TIMESTAMP | Must match `^\d{4}-\d{2}-\d{2}` |
| `string` | TEXT | No type check; `allowed_values` applied if set |

### Retry / DLQ Behaviour (Phase 1)

- Download failure or DB error → re-queue with `x-retry-count` header incremented
- After 3 attempts → `basic_nack` → message routed to `config-uploads-dlq` via DLX
- Structural validation failure → ACK immediately (bad config, no retry)
- Failure email sent to `admin@local.dev` before DLQ routing

---

## 6. Phase 2 — Data Ingestion

### Trigger
When a `.csv` file is uploaded to `data-bucket`, MinIO fires `s3:ObjectCreated:*` via the SECONDARY AMQP notification target.

### RabbitMQ Topology (Phase 2)

```
ingestion-exchange (direct, durable)
    │
    ├── ingestion-queue (main queue, durable)
    │       x-dead-letter-exchange:    ingestion-dlx
    │       x-dead-letter-routing-key: ingestion-dlq
    │
ingestion-dlx (direct, durable)
    │
    └── ingestion-dlq (dead letter queue, durable)
```

### Processing Logic (data-worker)

1. **Parse MinIO event** — extract `bucket` and `key`
2. **Filter** — skip non-`.csv` files silently (ACK)
3. **Download** — fetch CSV bytes from MinIO
4. **Config lookup** — query `validation_configs` for a row where:
   ```sql
   WHERE 'filename_without_extension' ILIKE file_prefix || '%'
   ORDER BY LENGTH(file_prefix) DESC LIMIT 1
   ```
   Example: `demotransactions_20260520.csv` matches prefix `demotransactions`.  
   If no config found → ingest without validation (auto-schema only).
5. **Parse CSV** — `csv.DictReader`, UTF-8-BOM safe
6. **File-level validation:**
   - Row count ≥ `min_rows`, ≤ `max_rows`
   - All `required_columns` present in CSV headers
7. **Field-level validation** (per row, stops at 20 errors):
   - `required` + non-empty check
   - Type check (integer / decimal / boolean / timestamp)
   - `allowed_values` check
8. **On validation failure:**
   - Copy original file to `data-bucket/error/<original_key>`
   - Write `audit_log` row with `status=failed`, errors recorded
   - Send failure email
   - ACK message (no retry — bad data is deterministic)
9. **On validation pass:**
   - `CREATE TABLE IF NOT EXISTS` with typed columns
   - `TRUNCATE` existing data (re-upload = full replace)
   - Batch insert all rows
   - Write `audit_log` row with `status=success`, `rows_inserted`
   - ACK message
   - Send success email

### Column Type Resolution

For each column in the CSV:
1. If column name is in `field_validation` and has `"type"` → use config type
2. Otherwise → auto-infer from all values in the column:

```
BOOLEAN   if all non-empty values are "true" / "false"
BIGINT    if all non-empty values parse as int
NUMERIC   if all non-empty values parse as float
TIMESTAMP if all non-empty values match ^\d{4}-\d{2}-\d{2}
TEXT      fallback
```

Empty values become SQL `NULL` regardless of type.

### Retry / DLQ Behaviour (Phase 2)

- **Validation failure** (file or field) → ACK immediately, no retry. Bad data will not self-heal.
- **Infrastructure failure** (download error, DB insert crash) → retry up to 3 times
- After 3 infrastructure failures → `basic_nack` → `ingestion-dlq`
- DLQ email sent before routing

---

## 7. MinIO Event Notification Wiring

MinIO connects directly to RabbitMQ at startup via two named AMQP targets defined in environment variables:

| Target | env prefix | Exchange | Routing Key | Bucket |
|---|---|---|---|---|
| PRIMARY | `MINIO_NOTIFY_AMQP_*_PRIMARY` | `config-exchange` | `config-uploads` | `configs-bucket` |
| SECONDARY | `MINIO_NOTIFY_AMQP_*_SECONDARY` | `ingestion-exchange` | `ingestion-queue` | `data-bucket` |

Both targets use:
- Exchange type: `direct`
- Delivery mode: `2` (persistent)
- Durable: `on`

`minio-init` runs once at startup to create the buckets and register `s3:ObjectCreated:*` notifications on each bucket pointing to the correct ARN:
- `arn:minio:sqs::PRIMARY:amqp` → `configs-bucket`
- `arn:minio:sqs::SECONDARY:amqp` → `data-bucket`

---

## 8. PostgreSQL Schema

### `validation_configs`
Stores all ingested config files. One row per `config_id`. Re-uploading the same config → upsert, not duplicate.

```sql
CREATE TABLE validation_configs (
    id           SERIAL PRIMARY KEY,
    config_id    TEXT UNIQUE NOT NULL,
    file_prefix  TEXT NOT NULL,
    target_table TEXT NOT NULL,
    config       JSONB NOT NULL,
    created_at   TIMESTAMP DEFAULT NOW(),
    updated_at   TIMESTAMP DEFAULT NOW()
);
CREATE INDEX idx_validation_configs_prefix ON validation_configs (file_prefix);
```

---

### `<target_table>` (e.g. `transactions`)
Auto-created by data-worker on first successful CSV ingestion. Schema is derived from config `field_validation` types + auto-inference for any unlisted columns. On re-upload of the same file → `TRUNCATE` then full re-insert (no append).

---

### `audit_log`
One row written per CSV file processed, regardless of outcome.

```sql
CREATE TABLE audit_log (
    id                SERIAL PRIMARY KEY,
    filename          TEXT NOT NULL,
    bucket            TEXT NOT NULL,
    config_id         TEXT,
    target_table      TEXT,
    status            TEXT NOT NULL,   -- 'success' | 'failed'
    rows_inserted     INT,
    validation_errors TEXT,            -- newline-separated error list
    error_message     TEXT,            -- exception string if infrastructure error
    processed_at      TIMESTAMP DEFAULT NOW()
);
```

---

## 9. Email Notifications

All emails go to `admin@local.dev`, viewable at http://localhost:8025 (MailHog).

| Trigger | Subject |
|---|---|
| Config ingested (new) | `[Pipeline] ✓ Config created: <config_id>` |
| Config updated (re-upload) | `[Pipeline] ✓ Config updated: <config_id>` |
| Config rejected (bad structure) | `[Pipeline] ✗ Config rejected: <filename>` |
| Config → DLQ (infra failure) | `[Pipeline] ✗ Config FAILED → DLQ: <filename>` |
| CSV ingested successfully | `[Pipeline] ✓ Data ingested: <filename>` |
| CSV validation failed | `[Pipeline] ✗ File/Field validation failed: <filename>` |
| CSV → DLQ (infra failure) | `[Pipeline] ✗ FAILED → DLQ: <filename>` |

Email body includes: filename, config_id, target_table, row/column counts, error list.  
Email failure is non-fatal — logged as a warning, processing continues.

---

## 10. Error Handling

| Scenario | Expected Behaviour |
|---|---|
| Non-JSON uploaded to configs-bucket | Silently ACK, skip |
| Non-CSV uploaded to data-bucket | Silently ACK, skip |
| Config missing required keys | ACK + rejection email, no retry |
| CSV missing required columns | ACK + copy to `error/` + audit_log(failed) + email |
| CSV row fails type or allowed_values check | ACK + copy to `error/` + audit_log(failed) + email |
| CSV uploaded without a matching config | Ingest with auto-schema, no field validation |
| DB connection failure | Retry up to 3 times, then DLQ |
| MinIO download failure | Retry up to 3 times, then DLQ |
| Worker crash | Docker `restart: on-failure` auto-restarts |
| RabbitMQ connection drops | Workers reconnect in loop with 5s backoff |

---

## 11. Access Points

| Interface | URL | Credentials |
|---|---|---|
| MinIO UI | http://localhost:9001 | minioadmin / minioadmin |
| MinIO S3 API | http://localhost:9000 | minioadmin / minioadmin |
| RabbitMQ Management UI | http://localhost:15672 | guest / guest |
| MailHog Web UI | http://localhost:8025 | none |
| PostgreSQL | localhost:5432 | admin / admin / pipeline_db |
