"""
Worker — consumes MinIO events, processes files, stores results.

CSV files  → auto-create PostgreSQL table from headers, insert all rows
Text files → uppercase + word/char count
"""

import csv as csv_lib
import io
import json
import logging
import os
import re
import time
from urllib.parse import unquote_plus

import boto3
import pika
import psycopg2
from botocore.client import Config
from botocore.exceptions import ClientError

# ── Logging ──────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT",  "minio:9000")
MINIO_ACCESS   = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET   = os.getenv("MINIO_SECRET_KEY", "minioadmin")
RABBITMQ_URL   = os.getenv("RABBITMQ_URL",     "amqp://guest:guest@rabbitmq:5672/")
POSTGRES_URL   = os.getenv("POSTGRES_URL",     "postgresql://admin:admin@postgres:5432/pipeline_db")

OUTPUT_BUCKET  = "processed-files"
QUEUE_NAME     = "file-uploads"
EXCHANGE_NAME  = "minio-events"   # named exchange — RabbitMQ blocks default exchange


# ── Clients / startup ─────────────────────────────────────────────────────────

def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=f"http://{MINIO_ENDPOINT}",
        aws_access_key_id=MINIO_ACCESS,
        aws_secret_access_key=MINIO_SECRET,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def wait_for_minio(retries=20, delay=3):
    for attempt in range(1, retries + 1):
        try:
            client = get_s3_client()
            client.list_buckets()
            log.info("MinIO ready.")
            return client
        except Exception as exc:
            log.warning("MinIO not ready (%d/%d): %s", attempt, retries, exc)
            time.sleep(delay)
    raise RuntimeError("MinIO unreachable.")


def wait_for_postgres(retries=20, delay=3):
    for attempt in range(1, retries + 1):
        try:
            conn = psycopg2.connect(POSTGRES_URL)
            log.info("PostgreSQL ready.")
            return conn
        except Exception as exc:
            log.warning("Postgres not ready (%d/%d): %s", attempt, retries, exc)
            time.sleep(delay)
    raise RuntimeError("PostgreSQL unreachable.")


def wait_for_rabbitmq(retries=20, delay=3):
    params = pika.URLParameters(RABBITMQ_URL)
    params.heartbeat = 60
    params.blocked_connection_timeout = 30
    for attempt in range(1, retries + 1):
        try:
            conn = pika.BlockingConnection(params)
            log.info("RabbitMQ ready.")
            return conn
        except Exception as exc:
            log.warning("RabbitMQ not ready (%d/%d): %s", attempt, retries, exc)
            time.sleep(delay)
    raise RuntimeError("RabbitMQ unreachable.")


def ensure_schema(conn):
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS processed_files (
                id                SERIAL PRIMARY KEY,
                original_filename TEXT NOT NULL,
                input_bucket      TEXT NOT NULL,
                output_bucket     TEXT NOT NULL,
                output_filename   TEXT NOT NULL,
                word_count        INT,
                char_count        INT,
                processed_at      TIMESTAMP DEFAULT NOW()
            )
        """)
        # Add CSV-specific columns (safe for existing installs)
        for col, definition in [
            ("row_count",    "INT"),
            ("column_count", "INT"),
            ("table_name",   "TEXT"),
            ("file_type",    "TEXT DEFAULT 'text'"),
        ]:
            cur.execute(
                f"ALTER TABLE processed_files ADD COLUMN IF NOT EXISTS {col} {definition}"
            )
    conn.commit()
    log.info("Schema ready.")


# ── CSV processing ────────────────────────────────────────────────────────────

def sanitize_identifier(name: str) -> str:
    """Convert any string to a safe lowercase PostgreSQL identifier."""
    name = name.strip().lower()
    name = re.sub(r"[^a-z0-9_]", "_", name)
    name = re.sub(r"_+", "_", name).strip("_")
    if not name or name[0].isdigit():
        name = "col_" + name
    return name or "col"


def infer_pg_type(values: list) -> str:
    """
    Infer PostgreSQL column type from a list of sample string values.
    Empty strings are treated as NULL and skipped.
    Priority: BOOLEAN > BIGINT > NUMERIC > TIMESTAMP > TEXT
    """
    non_empty = [v.strip() for v in values if v.strip()]
    if not non_empty:
        return "TEXT"

    # Boolean — only "true"/"false" (exact, case-insensitive)
    if all(v.lower() in ("true", "false") for v in non_empty):
        return "BOOLEAN"

    # Integer
    try:
        [int(v) for v in non_empty]
        return "BIGINT"
    except ValueError:
        pass

    # Numeric / decimal
    try:
        [float(v) for v in non_empty]
        return "NUMERIC"
    except ValueError:
        pass

    # Timestamp (YYYY-MM-DD HH:MM or YYYY-MM-DDTHH:MM)
    ts_re = re.compile(r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}")
    if all(ts_re.match(v) for v in non_empty):
        return "TIMESTAMP"

    return "TEXT"


def process_csv(content: bytes, filename: str, s3_client, pg_conn):
    """
    Parse CSV → create PostgreSQL table named after the file → insert all rows.
    Returns (table_name, row_count, column_count, output_filename).
    """
    table_name = sanitize_identifier(filename.rsplit(".", 1)[0])
    log.info("Target table: '%s'", table_name)

    # Decode — handle optional UTF-8 BOM
    text   = content.decode("utf-8-sig", errors="replace")
    reader = csv_lib.DictReader(io.StringIO(text))
    rows   = list(reader)

    if not rows:
        raise ValueError("CSV file is empty.")

    original_cols = list(reader.fieldnames)
    safe_cols     = [sanitize_identifier(c) for c in original_cols]

    log.info("CSV: %d rows × %d columns", len(rows), len(original_cols))

    # Collect all values per column for type inference
    col_values = {orig: [row.get(orig, "") for row in rows] for orig in original_cols}
    col_types  = {
        safe_cols[i]: infer_pg_type(col_values[original_cols[i]])
        for i in range(len(original_cols))
    }

    log.info("Inferred types: %s", col_types)

    with pg_conn.cursor() as cur:
        # Create table — all column names quoted to handle reserved words
        col_defs   = ", ".join(f'"{c}" {t}' for c, t in col_types.items())
        create_sql = f'CREATE TABLE IF NOT EXISTS "{table_name}" ({col_defs})'
        cur.execute(create_sql)
        log.info("Table '%s' ready.", table_name)

        # Truncate on re-upload so data stays fresh
        cur.execute(
            "SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = %s)",
            (table_name,),
        )
        cur.execute(f'TRUNCATE TABLE "{table_name}"')
        log.info("Truncated existing rows (re-upload).")

        # Batch insert
        col_list    = ", ".join(f'"{c}"' for c in safe_cols)
        placeholders = ", ".join(["%s"] * len(safe_cols))
        insert_sql  = f'INSERT INTO "{table_name}" ({col_list}) VALUES ({placeholders})'

        batch = []
        for row in rows:
            values = []
            for i, orig_col in enumerate(original_cols):
                raw  = row.get(orig_col, "").strip()
                typ  = col_types[safe_cols[i]]
                if raw == "":
                    values.append(None)
                elif typ == "BOOLEAN":
                    values.append(raw.lower() == "true")
                else:
                    values.append(raw)
            batch.append(tuple(values))

        cur.executemany(insert_sql, batch)
        log.info("Inserted %d rows into '%s'.", len(batch), table_name)

    pg_conn.commit()

    # Build summary JSON for MinIO processed-files bucket
    output_filename = f"result_{filename.rsplit('.', 1)[0]}.json"
    summary = {
        "source_file":    filename,
        "table_name":     table_name,
        "row_count":      len(rows),
        "column_count":   len(safe_cols),
        "columns":        {c: col_types[c] for c in safe_cols},
    }
    s3_client.put_object(
        Bucket=OUTPUT_BUCKET,
        Key=output_filename,
        Body=json.dumps(summary, indent=2).encode(),
        ContentType="application/json",
    )
    log.info("Summary uploaded → s3://%s/%s", OUTPUT_BUCKET, output_filename)

    return table_name, len(rows), len(safe_cols), output_filename


# ── Text processing ───────────────────────────────────────────────────────────

def process_text(content: bytes, filename: str, s3_client):
    """Uppercase content, count words/chars, upload result. Returns (output_filename, word_count, char_count)."""
    text      = content.decode("utf-8", errors="replace")
    processed = text.upper().encode("utf-8")

    output_filename = f"result_{filename}"
    s3_client.put_object(
        Bucket=OUTPUT_BUCKET,
        Key=output_filename,
        Body=io.BytesIO(processed),
        ContentType="text/plain",
    )
    log.info("Uploaded result → s3://%s/%s", OUTPUT_BUCKET, output_filename)
    return output_filename, len(text.split()), len(text)


# ── Event parsing ─────────────────────────────────────────────────────────────

def parse_minio_event(body: bytes):
    """
    Parse MinIO native S3 notification.
    Returns (filename, bucket) or None if event should be skipped.
    """
    payload    = json.loads(body)
    event_name = payload.get("EventName", "")

    if not event_name.startswith("s3:ObjectCreated"):
        log.info("Skipping non-create event: %s", event_name)
        return None

    records = payload.get("Records", [])
    if not records:
        log.warning("No Records in event.")
        return None

    record   = records[0]
    filename = unquote_plus(record["s3"]["object"]["key"])
    bucket   = record["s3"]["bucket"]["name"]
    return filename, bucket


# ── Message handler ───────────────────────────────────────────────────────────

def handle_message(ch, method, _props, body, s3, pg_conn):
    log.info("Event received: %s", body.decode()[:300])

    try:
        result = parse_minio_event(body)
    except (json.JSONDecodeError, KeyError) as exc:
        log.error("Bad message format: %s", exc)
        ch.basic_ack(delivery_tag=method.delivery_tag)
        return

    if result is None:
        ch.basic_ack(delivery_tag=method.delivery_tag)
        return

    filename, input_bucket = result
    log.info("File: s3://%s/%s", input_bucket, filename)

    # ── Download ──────────────────────────────────────────────────────────────
    try:
        response = s3.get_object(Bucket=input_bucket, Key=filename)
        content  = response["Body"].read()
        log.info("Downloaded %d bytes.", len(content))
    except ClientError as exc:
        log.error("Download failed: %s", exc)
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        return

    # ── Branch: CSV vs text ───────────────────────────────────────────────────
    is_csv         = filename.lower().endswith(".csv")
    output_filename = None
    metadata       = {}

    try:
        if is_csv:
            log.info("Detected CSV — creating table and inserting rows.")
            table_name, row_count, col_count, output_filename = process_csv(
                content, filename, s3, pg_conn
            )
            metadata = {
                "file_type":     "csv",
                "row_count":     row_count,
                "column_count":  col_count,
                "table_name":    table_name,
                "word_count":    None,
                "char_count":    None,
            }
        else:
            log.info("Detected text — uppercasing.")
            output_filename, word_count, char_count = process_text(content, filename, s3)
            metadata = {
                "file_type":  "text",
                "word_count": word_count,
                "char_count": char_count,
                "row_count":  None,
                "column_count": None,
                "table_name": None,
            }
    except Exception as exc:
        log.error("Processing failed: %s", exc)
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        return

    # ── Save metadata ─────────────────────────────────────────────────────────
    try:
        if pg_conn.closed:
            raise psycopg2.OperationalError("connection closed")
        with pg_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO processed_files
                    (original_filename, input_bucket, output_bucket, output_filename,
                     word_count, char_count, row_count, column_count, table_name, file_type)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    filename, input_bucket, OUTPUT_BUCKET, output_filename,
                    metadata["word_count"], metadata["char_count"],
                    metadata["row_count"],  metadata["column_count"],
                    metadata["table_name"], metadata["file_type"],
                ),
            )
        pg_conn.commit()
        log.info("Metadata saved to processed_files.")
    except psycopg2.Error as exc:
        log.error("Postgres write failed: %s", exc)
        pg_conn.rollback()

    ch.basic_ack(delivery_tag=method.delivery_tag)
    log.info("Done: %s", filename)

    if is_csv:
        log.info(
            "Query data: SELECT * FROM \"%s\" LIMIT 10;",
            metadata["table_name"],
        )


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    log.info("Worker starting…")

    s3      = wait_for_minio()
    pg_conn = wait_for_postgres()
    ensure_schema(pg_conn)

    while True:
        try:
            mq_conn = wait_for_rabbitmq()
            channel = mq_conn.channel()

            # Declare exchange MinIO publishes to
            channel.exchange_declare(
                exchange=EXCHANGE_NAME,
                exchange_type="direct",
                durable=True,
            )
            # Declare queue and bind it to the exchange with routing key
            channel.queue_declare(queue=QUEUE_NAME, durable=True)
            channel.queue_bind(
                queue=QUEUE_NAME,
                exchange=EXCHANGE_NAME,
                routing_key=QUEUE_NAME,
            )
            channel.basic_qos(prefetch_count=1)

            channel.basic_consume(
                queue=QUEUE_NAME,
                on_message_callback=lambda ch, method, props, body: handle_message(
                    ch, method, props, body, s3, pg_conn
                ),
            )

            log.info("Waiting for MinIO events on queue '%s'…", QUEUE_NAME)
            channel.start_consuming()

        except (pika.exceptions.AMQPConnectionError, pika.exceptions.ChannelClosedByBroker) as exc:
            log.error("RabbitMQ lost: %s. Reconnecting…", exc)
            time.sleep(5)

        except KeyboardInterrupt:
            log.info("Worker stopped.")
            break

        except Exception as exc:
            log.error("Unexpected error: %s. Restarting…", exc)
            time.sleep(5)


if __name__ == "__main__":
    main()
