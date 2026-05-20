# Local AWS Data Pipeline

Fully local AWS-equivalent event-driven data pipeline. No AWS account needed.

---

## AWS Equivalents

| Local Service | AWS Equivalent | Role |
|---|---|---|
| MinIO | Amazon S3 | Object / file storage |
| RabbitMQ | Amazon SQS | Message queue |
| Worker (Python) | AWS Lambda | Event-driven compute |
| PostgreSQL | Amazon RDS | Relational database |

---

## How the Pipeline Works (Full Flow)

```
You drop a file into MinIO (UI or CLI)
         │
         ▼
① MinIO detects ObjectCreated ──────────── automatic, no code needed
         │
         ▼
② MinIO publishes to RabbitMQ ──────────── exchange: minio-events
         │                                 routing key: file-uploads
         ▼
③ Worker consumes message ──────────────── always running, like Lambda
         │
         ├─── CSV file? ──────────────────▶ ④ Auto-create PostgreSQL table
         │                                      from CSV headers
         │                                  ⑤ Infer column types
         │                                      (BIGINT / NUMERIC / BOOLEAN /
         │                                       TIMESTAMP / TEXT)
         │                                  ⑥ Insert all rows
         │                                  ⑦ Upload JSON summary → MinIO
         │                                      processed-files bucket
         │
         └─── Text file? ─────────────────▶ ④ Uppercase all content
                                            ⑤ Count words + characters
                                            ⑥ Upload result → MinIO
                                                processed-files bucket
         │
         ▼
⑧ Save metadata row → PostgreSQL processed_files table
⑨ ACK message → RabbitMQ removes it from queue
```

---

## What Is Stored in PostgreSQL

### Table 1: `processed_files` — pipeline metadata (every file)

Created automatically on worker startup.

| Column | Type | Description |
|---|---|---|
| `id` | SERIAL | Auto-increment primary key |
| `original_filename` | TEXT | Name of the uploaded file |
| `input_bucket` | TEXT | Source MinIO bucket (`raw-uploads`) |
| `output_bucket` | TEXT | Result MinIO bucket (`processed-files`) |
| `output_filename` | TEXT | Name of result file in processed-files |
| `file_type` | TEXT | `csv` or `text` |
| `row_count` | INT | CSV only — number of data rows |
| `column_count` | INT | CSV only — number of columns |
| `table_name` | TEXT | CSV only — auto-created table name |
| `word_count` | INT | Text only — word count |
| `char_count` | INT | Text only — character count |
| `processed_at` | TIMESTAMP | When processing completed |

### Table 2: `<filename>` — auto-created per CSV upload

Each CSV upload creates its own table named after the file (e.g. `demotransactions_202605191332`).

- Column names taken directly from CSV headers
- Types inferred automatically from all values:

| Inferred Type | Rule |
|---|---|
| `BOOLEAN` | All values are `true` or `false` |
| `BIGINT` | All values are whole numbers |
| `NUMERIC` | All values are decimals |
| `TIMESTAMP` | All values match `YYYY-MM-DD HH:MM` pattern |
| `TEXT` | Everything else (default) |

Example — `demotransactions_202605191332.csv` creates table with 116 columns:
```
id              → BIGINT
amount          → NUMERIC
created_at      → TIMESTAMP
transmitted     → BOOLEAN
aasm_state      → TEXT
...116 total columns, 100 rows
```

---

## Quick Start

```bash
# 1. Start all services
cd local-pipeline
docker-compose up --build

# Wait until worker log shows:
#   Waiting for MinIO events on queue 'file-uploads'…

# 2. Upload a file (three options — pick any one)

# Option A — MinIO Web UI (easiest, no script needed)
#   Open http://localhost:9001 → login minioadmin/minioadmin
#   Click raw-uploads → Upload → drag & drop your file

# Option B — uploader script
source .venv/bin/activate   # first time: python3 -m venv .venv && pip install -r uploader/requirements.txt
python uploader/uploader.py ./myfile.csv

# Option C — AWS CLI
aws s3 cp myfile.csv s3://raw-uploads/ \
  --endpoint-url http://localhost:9000 \
  --no-sign-request
```

---

## Verification Commands

### Check PostgreSQL — pipeline metadata

```bash
# See all processed files
docker-compose exec postgres psql -U admin -d pipeline_db \
  -c "SELECT id, original_filename, file_type, row_count, column_count, table_name, processed_at FROM processed_files;"
```

### Check PostgreSQL — CSV data table

```bash
# List all tables in the database
docker-compose exec postgres psql -U admin -d pipeline_db -c "\dt"

# See auto-created schema (all columns + inferred types)
docker-compose exec postgres psql -U admin -d pipeline_db \
  -c "\d demotransactions_202605191332"

# Query the CSV data
docker-compose exec postgres psql -U admin -d pipeline_db \
  -c "SELECT id, name, amount, currency, aasm_state, created_at FROM demotransactions_202605191332 LIMIT 10;"

# Count rows
docker-compose exec postgres psql -U admin -d pipeline_db \
  -c "SELECT COUNT(*) FROM demotransactions_202605191332;"

# Interactive psql shell
docker-compose exec postgres psql -U admin -d pipeline_db
```

### Check MinIO — processed output files

```bash
# List files in processed-files bucket
docker-compose exec minio sh -c "
  mc alias set local http://localhost:9000 minioadmin minioadmin --quiet &&
  mc ls local/processed-files
"

# View JSON summary of a processed CSV
docker-compose exec minio sh -c "
  mc alias set local http://localhost:9000 minioadmin minioadmin --quiet &&
  mc cat local/processed-files/result_demotransactions_202605191332.json
"
```

### Check RabbitMQ — queue health

```bash
# Should show: file-uploads | 0 messages | 1 consumer
docker-compose exec rabbitmq rabbitmqctl list_queues name messages consumers
```

### Check worker logs

```bash
docker-compose logs -f worker
```

### Check all service health

```bash
docker-compose ps
# All should be: healthy or running
# minio-init should be: exited (0)
```

---

## Web UIs

| Service | URL | Login |
|---|---|---|
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| RabbitMQ Management | http://localhost:15672 | guest / guest |

---

## Service Startup Order

```
RabbitMQ (healthy)
       │
       ▼
MinIO (healthy) ── connects to RabbitMQ for AMQP event notifications
PostgreSQL (healthy)
       │
       ▼
minio-init ── creates buckets + configures event notification → exits 0
       │
       ▼
Worker ── waits for all three services → starts consuming queue
```

---

## Tear Down

```bash
docker-compose down        # stop, keep data (volumes persist)
docker-compose down -v     # stop + wipe all data (MinIO + Postgres)
```

---

## Project Structure

```
local-pipeline/
├── docker-compose.yml        # 5 services, health checks, AMQP env vars
├── worker/
│   ├── worker.py             # CSV auto-schema + text processing
│   ├── Dockerfile            # python:3.11-slim
│   └── requirements.txt
├── uploader/
│   ├── uploader.py           # optional CLI upload helper
│   └── requirements.txt
└── init/
    └── init_minio.py         # creates buckets + wires MinIO → RabbitMQ events
```
