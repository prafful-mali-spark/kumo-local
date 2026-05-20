# Local Serverless Data Pipeline

Fully local AWS-equivalent **two-phase event-driven** data pipeline. No AWS account needed.

---

## AWS Equivalents

| Local Service | AWS Equivalent | Role |
|---|---|---|
| MinIO | Amazon S3 | Object / file storage |
| RabbitMQ | Amazon SQS + SNS | Message queue + dead-letter |
| config-worker | AWS Lambda | Phase 1 — config ingestion |
| data-worker | AWS Lambda | Phase 2 — data ingestion + validation |
| PostgreSQL | Amazon RDS | Relational database |
| MailHog | Amazon SES | Email notifications |

---

## Two-Phase Pipeline Architecture

```
PHASE 1 — Config Ingestion
─────────────────────────────────────────────────────────
Upload JSON → configs-bucket
        │
        ▼
MinIO fires ObjectCreated event ──────── PRIMARY AMQP target
        │                                config-exchange → config-uploads queue
        ▼
config-worker consumes message
        │
        ├── Validates required keys (config_id, file_prefix, target_table, field_validation)
        ├── Upserts into validation_configs (PostgreSQL JSONB)
        └── Sends success/failure email via MailHog


PHASE 2 — Data Ingestion
─────────────────────────────────────────────────────────
Upload CSV → data-bucket
        │
        ▼
MinIO fires ObjectCreated event ──────── SECONDARY AMQP target
        │                                ingestion-exchange → ingestion-queue
        ▼
data-worker consumes message
        │
        ├── Looks up config: WHERE filename ILIKE file_prefix || '%'
        ├── File-level validation  (required columns, min/max rows)
        ├── Field-level validation (types, required, allowed_values)
        │
        ├── PASS ──▶ CREATE TABLE (auto-schema from config types)
        │            TRUNCATE + INSERT all rows
        │            Write audit_log (status=success)
        │            Send success email
        │
        └── FAIL ──▶ Copy file → data-bucket/error/
                     Write audit_log (status=failed, errors listed)
                     Send failure email


DLQ (both workers)
─────────────────────────────────────────────────────────
Message fails MAX_RETRIES (3) times
        │
        └──▶ config-uploads-dlq  /  ingestion-dlq
             (inspect via RabbitMQ UI → localhost:15672)
```

---

## Services & Ports

| Service | URL | Credentials |
|---|---|---|
| MinIO UI | http://localhost:9001 | minioadmin / minioadmin |
| MinIO API | http://localhost:9000 | minioadmin / minioadmin |
| RabbitMQ UI | http://localhost:15672 | guest / guest |
| MailHog UI | http://localhost:8025 | — |
| PostgreSQL | localhost:5432 | admin / admin / pipeline_db |

---

## Buckets

| Bucket | Purpose |
|---|---|
| `configs-bucket` | Upload JSON config files here (Phase 1 trigger) |
| `data-bucket` | Upload CSV data files here (Phase 2 trigger) |
| `processed-files` | Reserved for future use |

---

## PostgreSQL Tables

### `validation_configs` — stores ingested configs
| Column | Type | Description |
|---|---|---|
| id | SERIAL | PK |
| config_id | TEXT UNIQUE | Identifier (e.g. `transactions`) |
| file_prefix | TEXT | Prefix matched against CSV filename |
| target_table | TEXT | Table to create/populate |
| config | JSONB | Full config JSON |
| created_at | TIMESTAMP | First ingested |
| updated_at | TIMESTAMP | Last updated |

### `<target_table>` — auto-created per config (e.g. `transactions`)
Column types come from `field_validation` in the config. Unknown columns are type-inferred (BOOLEAN → BIGINT → NUMERIC → TIMESTAMP → TEXT).

### `audit_log` — one row per CSV processed
| Column | Type | Description |
|---|---|---|
| id | SERIAL | PK |
| filename | TEXT | CSV filename |
| bucket | TEXT | Source bucket |
| config_id | TEXT | Matched config |
| target_table | TEXT | Table written to |
| status | TEXT | `success` or `failed` |
| rows_inserted | INT | Rows written |
| validation_errors | TEXT | Errors if failed |
| error_message | TEXT | Exception if any |
| processed_at | TIMESTAMP | When processed |

---

## Step-by-Step Testing Guide

### 0. Start the stack
```bash
cd local-pipeline
docker compose up --build
# Wait ~30-60s for all services to be healthy
# Watch logs:
docker compose logs -f
```

---

### 1. Phase 1 — Upload config

```bash
# Via AWS CLI (brew install awscli if needed)
aws --endpoint-url http://localhost:9000 \
    --no-sign-request \
    s3 cp configs/transactions_config.json s3://configs-bucket/transactions_config.json
```

**OR** via MinIO UI:
1. Open http://localhost:9001 → login: `minioadmin` / `minioadmin`
2. Click **configs-bucket** → Upload → select `configs/transactions_config.json`

**Verify config ingested:**
```bash
docker exec -it postgres psql -U admin -d pipeline_db \
  -c "SELECT config_id, file_prefix, target_table, updated_at FROM validation_configs;"
```
Expected: row with `config_id=transactions`, `file_prefix=demotransactions`.

Check email → http://localhost:8025

---

### 2. Phase 2 — Upload CSV

```bash
aws --endpoint-url http://localhost:9000 \
    --no-sign-request \
    s3 cp /path/to/demotransactions_202605191332.csv \
       s3://data-bucket/demotransactions_202605191332.csv
```

**OR** via MinIO UI → **data-bucket** → Upload CSV.

**Verify data ingested:**
```bash
# Row count
docker exec -it postgres psql -U admin -d pipeline_db \
  -c "SELECT COUNT(*) FROM transactions;"

# Column schema
docker exec -it postgres psql -U admin -d pipeline_db \
  -c "\d transactions"

# Audit log
docker exec -it postgres psql -U admin -d pipeline_db \
  -c "SELECT filename, status, rows_inserted, processed_at FROM audit_log;"

# Sample data
docker exec -it postgres psql -U admin -d pipeline_db \
  -c "SELECT id, name, amount, currency, aasm_state FROM transactions LIMIT 5;"
```
Expected: 100 rows in `transactions`, audit_log `status=success`.

Check email → http://localhost:8025

---

### 3. Check validation failures

If a file fails validation it is NOT inserted. Instead:
- File copied to `data-bucket/error/` in MinIO
- `audit_log` row has `status=failed`
- Failure email sent

```bash
# List error files in MinIO
aws --endpoint-url http://localhost:9000 --no-sign-request \
    s3 ls s3://data-bucket/error/

# See what failed and why
docker exec -it postgres psql -U admin -d pipeline_db \
  -c "SELECT filename, validation_errors FROM audit_log WHERE status='failed';"
```

---

### 4. Check DLQ

Worker crashes on same message 3 times → message lands in DLQ.

1. Open http://localhost:15672 (guest / guest)
2. **Queues** tab → look for `config-uploads-dlq` or `ingestion-dlq`
3. Click queue → **Get messages** to inspect payload

---

### 5. Useful commands

```bash
# Tail worker logs
docker compose logs -f config-worker
docker compose logs -f data-worker

# Restart a worker
docker compose restart data-worker

# Re-wire MinIO events (if minio-init failed earlier)
docker compose up minio-init

# Full reset — destroys all volumes/data
docker compose down -v && docker compose up --build

# Open postgres shell
docker exec -it postgres psql -U admin -d pipeline_db
```

---

## Config JSON Format

```json
{
  "config_id":    "transactions",
  "description":  "Optional description",
  "file_prefix":  "demotransactions",
  "target_table": "transactions",
  "file_validation": {
    "required_columns": ["id", "amount", "currency"],
    "min_rows": 1,
    "max_rows": 1000000
  },
  "field_validation": {
    "id":       { "type": "integer",   "required": true },
    "amount":   { "type": "decimal",   "required": true },
    "currency": { "type": "string",    "required": true, "allowed_values": ["ngn", "ghs"] },
    "state":    { "type": "string",    "allowed_values": ["active", "inactive"] },
    "active":   { "type": "boolean" },
    "created":  { "type": "timestamp" }
  }
}
```

**Supported types:** `integer`, `decimal`, `boolean`, `timestamp`, `string`

Columns in CSV **not** listed in `field_validation` get auto-inferred types.

---

## Transactions Config — Field Reference

Key validated fields for `demotransactions*.csv`:

| Field | Type | Required | Allowed Values |
|---|---|---|---|
| id | integer | yes | — |
| name | string | yes | — |
| amount | decimal | yes | — |
| currency | string | yes | ngn, ghs, kes, usd, eur, gbp |
| aasm_state | string | yes | successful, failed, pending, processing, reversed |
| created_at | timestamp | yes | — |
| client_id | integer | — | — |
| fee | decimal | — | — |
| transmitted | boolean | — | — |
| suspect | boolean | — | — |
| reversed | boolean | — | — |
| account_type | string | — | Bank, Mobile |
| payment_gateway | string | — | nibsspay, moneywave, fundgate, manual, gaps |

All other columns (116 total) get auto-type-inferred from CSV values.
