"""
Data Worker — Phase 2
Consumes ingestion-queue, validates CSV against config from Phase 1,
inserts data into target PostgreSQL table, writes audit log.

Equivalent to AWS Lambda triggered by S3 ObjectCreated on data-bucket.

Flow:
  1. Parse MinIO event → filename
  2. Match filename prefix → fetch config from validation_configs
  3. Download CSV from MinIO
  4. File-level validation  (required columns, row count)
  5. Field-level validation (type, required, allowed_values)
  6. Pass → create table + insert rows + audit log (success) + email
  7. Fail → copy to data-bucket/error/ + audit log (failure) + email
  8. Retries up to MAX_RETRIES, then DLQ
"""

import csv as csv_lib
import io
import json
import logging
import os
import re
import smtplib
import time
from datetime import datetime, timezone
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from urllib.parse import unquote_plus

import boto3
import pika
import psycopg2
from botocore.client import Config
from botocore.exceptions import ClientError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [data-worker] [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT",  "minio:9000")
MINIO_ACCESS   = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET   = os.getenv("MINIO_SECRET_KEY", "minioadmin")
RABBITMQ_URL   = os.getenv("RABBITMQ_URL",     "amqp://guest:guest@rabbitmq:5672/")
POSTGRES_URL   = os.getenv("POSTGRES_URL",     "postgresql://admin:admin@postgres:5432/pipeline_db")
SMTP_HOST      = os.getenv("SMTP_HOST",        "mailhog")
SMTP_PORT      = int(os.getenv("SMTP_PORT",    "1025"))
NOTIFY_FROM    = os.getenv("NOTIFY_FROM",      "pipeline@local.dev")
NOTIFY_TO      = os.getenv("NOTIFY_TO",        "admin@local.dev")

QUEUE_NAME    = "ingestion-queue"
EXCHANGE_NAME = "ingestion-exchange"
DLX_NAME      = "ingestion-dlx"
DLQ_NAME      = "ingestion-dlq"
MAX_RETRIES   = 3

DATA_BUCKET  = "data-bucket"
ERROR_PREFIX = "error/"


# ── Clients ───────────────────────────────────────────────────────────────────

def get_s3():
    return boto3.client(
        "s3",
        endpoint_url=f"http://{MINIO_ENDPOINT}",
        aws_access_key_id=MINIO_ACCESS,
        aws_secret_access_key=MINIO_SECRET,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def wait_for(name, factory, test, retries=20, delay=3):
    for i in range(1, retries + 1):
        try:
            obj = factory()
            test(obj)
            log.info("%s ready.", name)
            return obj
        except Exception as exc:
            log.warning("%s not ready (%d/%d): %s", name, i, retries, exc)
            time.sleep(delay)
    raise RuntimeError(f"{name} unreachable.")


def wait_for_minio():
    s3 = get_s3()
    return wait_for("MinIO", get_s3, lambda c: c.list_buckets())


def wait_for_postgres():
    return wait_for("PostgreSQL", lambda: psycopg2.connect(POSTGRES_URL), lambda c: c.cursor().execute("SELECT 1"))


def wait_for_rabbitmq():
    params = pika.URLParameters(RABBITMQ_URL)
    params.heartbeat = 60
    return wait_for("RabbitMQ", lambda: pika.BlockingConnection(params), lambda c: None)


def ensure_schema(conn):
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS audit_log (
                id               SERIAL PRIMARY KEY,
                filename         TEXT NOT NULL,
                bucket           TEXT NOT NULL,
                config_id        TEXT,
                target_table     TEXT,
                status           TEXT NOT NULL,
                rows_inserted    INT,
                validation_errors TEXT,
                error_message    TEXT,
                processed_at     TIMESTAMP DEFAULT NOW()
            )
        """)
    conn.commit()
    log.info("Schema ready.")


# ── Email ─────────────────────────────────────────────────────────────────────

def send_email(subject: str, body: str):
    try:
        msg = MIMEMultipart()
        msg["Subject"] = subject
        msg["From"]    = NOTIFY_FROM
        msg["To"]      = NOTIFY_TO
        msg.attach(MIMEText(body, "plain"))
        with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=5) as smtp:
            smtp.sendmail(NOTIFY_FROM, [NOTIFY_TO], msg.as_string())
        log.info("Email sent: %s", subject)
    except Exception as exc:
        log.warning("Email failed (non-fatal): %s", exc)


# ── Config lookup ─────────────────────────────────────────────────────────────

def fetch_config(conn, filename: str) -> dict | None:
    """
    Find a config whose file_prefix matches the start of the filename.
    e.g. filename='demotransactions_202605.csv' matches prefix='demotransactions'
    """
    base = filename.lower().rsplit(".", 1)[0]  # strip extension
    with conn.cursor() as cur:
        cur.execute(
            "SELECT config FROM validation_configs WHERE %s ILIKE file_prefix || '%%' ORDER BY LENGTH(file_prefix) DESC LIMIT 1",
            (base,),
        )
        row = cur.fetchone()
    return row[0] if row else None


# ── Validation ────────────────────────────────────────────────────────────────

def validate_file_level(rows: list, fieldnames: list, cfg: dict) -> list:
    """Check row count and required columns."""
    errors = []
    fv = cfg.get("file_validation", {})

    min_rows = fv.get("min_rows", 1)
    max_rows = fv.get("max_rows", 10_000_000)
    if len(rows) < min_rows:
        errors.append(f"Too few rows: {len(rows)} (min {min_rows})")
    if len(rows) > max_rows:
        errors.append(f"Too many rows: {len(rows)} (max {max_rows})")

    required_cols = fv.get("required_columns", [])
    actual_cols   = set(fieldnames)
    missing       = set(required_cols) - actual_cols
    if missing:
        errors.append(f"Missing required columns: {sorted(missing)}")

    return errors


def validate_field_level(rows: list, cfg: dict) -> list:
    """Check type, required, allowed_values per field rule — stop at 20 errors."""
    field_rules = cfg.get("field_validation", {})
    errors      = []

    for row_num, row in enumerate(rows, 1):
        if len(errors) >= 20:
            errors.append("…(truncated, too many errors)")
            break
        for field, rules in field_rules.items():
            value = row.get(field, "").strip() if row.get(field) is not None else ""

            if rules.get("required") and not value:
                errors.append(f"Row {row_num}: '{field}' is required but empty")
                continue

            if not value:
                continue

            ftype = rules.get("type", "string")
            if ftype == "integer":
                try:
                    int(value)
                except ValueError:
                    errors.append(f"Row {row_num}: '{field}'='{value}' not an integer")
            elif ftype == "decimal":
                try:
                    float(value)
                except ValueError:
                    errors.append(f"Row {row_num}: '{field}'='{value}' not a decimal")
            elif ftype == "boolean":
                if value.lower() not in ("true", "false"):
                    errors.append(f"Row {row_num}: '{field}'='{value}' not boolean (true/false)")
            elif ftype == "timestamp":
                if not re.match(r"^\d{4}-\d{2}-\d{2}", value):
                    errors.append(f"Row {row_num}: '{field}'='{value}' not a valid date")

            allowed = rules.get("allowed_values")
            if allowed and value not in allowed:
                errors.append(f"Row {row_num}: '{field}'='{value}' not in {allowed}")

    return errors


# ── Table creation + insertion ────────────────────────────────────────────────

def sanitize_id(name: str) -> str:
    name = re.sub(r"[^a-z0-9_]", "_", name.strip().lower())
    return ("col_" + name) if name and name[0].isdigit() else name or "col"


def infer_pg_type(values: list) -> str:
    non_empty = [v.strip() for v in values if v.strip()]
    if not non_empty:
        return "TEXT"
    if all(v.lower() in ("true", "false") for v in non_empty):
        return "BOOLEAN"
    try:
        [int(v) for v in non_empty]; return "BIGINT"
    except ValueError: pass
    try:
        [float(v) for v in non_empty]; return "NUMERIC"
    except ValueError: pass
    if all(re.match(r"^\d{4}-\d{2}-\d{2}", v) for v in non_empty):
        return "TIMESTAMP"
    return "TEXT"


def config_type_to_pg(field_type: str) -> str:
    return {"integer": "BIGINT", "decimal": "NUMERIC", "boolean": "BOOLEAN",
            "timestamp": "TIMESTAMP", "string": "TEXT"}.get(field_type, "TEXT")


def create_and_insert(conn, rows: list, fieldnames: list, cfg: dict) -> int:
    """Create target table (from config types + auto-detection) and insert all rows."""
    table_name  = sanitize_id(cfg["target_table"])
    field_rules = cfg.get("field_validation", {})
    safe_cols   = [sanitize_id(c) for c in fieldnames]

    # Determine column types: prefer config-defined, fall back to auto-detect
    col_types = {}
    for i, orig_col in enumerate(fieldnames):
        safe = safe_cols[i]
        if orig_col in field_rules and "type" in field_rules[orig_col]:
            col_types[safe] = config_type_to_pg(field_rules[orig_col]["type"])
        else:
            col_types[safe] = infer_pg_type([r.get(orig_col, "") for r in rows])

    with conn.cursor() as cur:
        col_defs = ", ".join(f'"{c}" {t}' for c, t in col_types.items())
        cur.execute(f'CREATE TABLE IF NOT EXISTS "{table_name}" ({col_defs})')
        cur.execute(f'TRUNCATE TABLE "{table_name}"')

        col_list     = ", ".join(f'"{c}"' for c in safe_cols)
        placeholders = ", ".join(["%s"] * len(safe_cols))
        insert_sql   = f'INSERT INTO "{table_name}" ({col_list}) VALUES ({placeholders})'

        batch = []
        for row in rows:
            values = []
            for i, orig_col in enumerate(fieldnames):
                raw = row.get(orig_col, "").strip()
                typ = col_types[safe_cols[i]]
                if not raw:
                    values.append(None)
                elif typ == "BOOLEAN":
                    values.append(raw.lower() == "true")
                else:
                    values.append(raw)
            batch.append(tuple(values))

        cur.executemany(insert_sql, batch)
    conn.commit()
    log.info("Inserted %d rows into '%s'.", len(batch), table_name)
    return len(batch)


# ── Audit log ─────────────────────────────────────────────────────────────────

def write_audit(conn, filename, bucket, config_id, target_table, status,
                rows_inserted=None, validation_errors=None, error_message=None):
    try:
        with conn.cursor() as cur:
            cur.execute(
                """INSERT INTO audit_log
                   (filename, bucket, config_id, target_table, status,
                    rows_inserted, validation_errors, error_message)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
                (filename, bucket, config_id, target_table, status,
                 rows_inserted,
                 "\n".join(validation_errors) if validation_errors else None,
                 error_message),
            )
        conn.commit()
    except psycopg2.Error as exc:
        log.error("Audit log write failed: %s", exc)
        conn.rollback()


# ── Error file copy ───────────────────────────────────────────────────────────

def copy_to_error(s3, bucket: str, key: str, content: bytes):
    error_key = ERROR_PREFIX + key.lstrip("/")
    try:
        s3.put_object(Bucket=bucket, Key=error_key, Body=io.BytesIO(content))
        log.info("Error copy → s3://%s/%s", bucket, error_key)
    except ClientError as exc:
        log.warning("Could not copy to error/: %s", exc)


# ── Event parsing ─────────────────────────────────────────────────────────────

def parse_event(body: bytes):
    payload = json.loads(body)
    if not payload.get("EventName", "").startswith("s3:ObjectCreated"):
        return None
    records = payload.get("Records", [])
    if not records:
        return None
    r = records[0]
    return unquote_plus(r["s3"]["object"]["key"]), r["s3"]["bucket"]["name"]


# ── Message handler ───────────────────────────────────────────────────────────

def get_retry_count(props) -> int:
    return int((props.headers or {}).get("x-retry-count", 0))


def handle_message(ch, method, props, body, s3, pg_conn):
    retry = get_retry_count(props)
    log.info("Data event received (attempt %d/%d)", retry + 1, MAX_RETRIES)

    # Parse event
    try:
        result = parse_event(body)
    except Exception as exc:
        log.error("Bad event: %s", exc)
        ch.basic_ack(delivery_tag=method.delivery_tag)
        return
    if result is None:
        ch.basic_ack(delivery_tag=method.delivery_tag)
        return

    key, bucket = result
    filename    = key.split("/")[-1]   # strip raw/ prefix if present

    if not filename.lower().endswith(".csv"):
        log.info("Skipping non-CSV: %s", filename)
        ch.basic_ack(delivery_tag=method.delivery_tag)
        return

    log.info("Processing: s3://%s/%s", bucket, key)

    # Download file
    try:
        resp    = s3.get_object(Bucket=bucket, Key=key)
        content = resp["Body"].read()
    except ClientError as exc:
        log.error("Download failed: %s", exc)
        _retry_or_dlq(ch, method, body, retry, filename)
        return

    # Fetch validation config
    cfg = fetch_config(pg_conn, filename)
    if cfg is None:
        log.warning("No config found for '%s' — processing without validation.", filename)
        # Still ingest the file, just no field-level validation
        cfg = {
            "config_id":   "auto",
            "target_table": sanitize_id(filename.rsplit(".", 1)[0]),
            "file_prefix": "",
            "field_validation": {},
            "file_validation":  {},
        }

    config_id    = cfg.get("config_id", "unknown")
    target_table = cfg.get("target_table", sanitize_id(filename.rsplit(".", 1)[0]))

    # Parse CSV
    text      = content.decode("utf-8-sig", errors="replace")
    reader    = csv_lib.DictReader(io.StringIO(text))
    rows      = list(reader)
    fieldnames = list(reader.fieldnames or [])

    # File-level validation
    file_errors = validate_file_level(rows, fieldnames, cfg)
    if file_errors:
        log.error("File validation failed: %s", file_errors)
        copy_to_error(s3, bucket, key, content)
        write_audit(pg_conn, filename, bucket, config_id, target_table,
                    "failed", validation_errors=file_errors)
        send_email(
            f"[Pipeline] ✗ File validation failed: {filename}",
            f"File:    {filename}\nConfig:  {config_id}\n\nErrors:\n" + "\n".join(file_errors),
        )
        ch.basic_ack(delivery_tag=method.delivery_tag)
        return

    # Field-level validation
    field_errors = validate_field_level(rows, cfg)
    if field_errors:
        log.error("Field validation failed (%d errors)", len(field_errors))
        copy_to_error(s3, bucket, key, content)
        write_audit(pg_conn, filename, bucket, config_id, target_table,
                    "failed", validation_errors=field_errors)
        send_email(
            f"[Pipeline] ✗ Field validation failed: {filename}",
            f"File:    {filename}\nConfig:  {config_id}\n"
            f"Errors ({len(field_errors)}):\n" + "\n".join(field_errors[:20]),
        )
        ch.basic_ack(delivery_tag=method.delivery_tag)
        return

    # Validation passed — create table + insert
    try:
        rows_inserted = create_and_insert(pg_conn, rows, fieldnames, cfg)
    except Exception as exc:
        log.error("Insert failed: %s", exc)
        pg_conn.rollback()
        write_audit(pg_conn, filename, bucket, config_id, target_table,
                    "failed", error_message=str(exc))
        _retry_or_dlq(ch, method, body, retry, filename)
        return

    write_audit(pg_conn, filename, bucket, config_id, target_table,
                "success", rows_inserted=rows_inserted)

    ch.basic_ack(delivery_tag=method.delivery_tag)

    send_email(
        f"[Pipeline] ✓ Data ingested: {filename}",
        f"File:          {filename}\n"
        f"Config:        {config_id}\n"
        f"Target table:  {target_table}\n"
        f"Rows inserted: {rows_inserted}\n"
        f"Columns:       {len(fieldnames)}\n",
    )
    log.info("Done: %s → table '%s' (%d rows)", filename, target_table, rows_inserted)


def _retry_or_dlq(ch, method, body, retry, filename):
    to_dlq = retry >= MAX_RETRIES - 1
    if not to_dlq:
        ch.basic_publish(
            exchange=EXCHANGE_NAME, routing_key=QUEUE_NAME, body=body,
            properties=pika.BasicProperties(
                delivery_mode=2, headers={"x-retry-count": retry + 1}
            ),
        )
        log.warning("Re-queued for retry %d/%d.", retry + 1, MAX_RETRIES)
        ch.basic_ack(delivery_tag=method.delivery_tag)
    else:
        log.error("Max retries — sending to DLQ.")
        send_email(f"[Pipeline] ✗ FAILED → DLQ: {filename}",
                   f"File exhausted {MAX_RETRIES} retries. Check DLQ: {DLQ_NAME}")
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    log.info("Data worker starting…")
    s3      = wait_for_minio()
    pg_conn = wait_for_postgres()
    ensure_schema(pg_conn)

    while True:
        try:
            mq = wait_for_rabbitmq()
            ch = mq.channel()

            ch.exchange_declare(exchange=EXCHANGE_NAME, exchange_type="direct", durable=True)
            ch.exchange_declare(exchange=DLX_NAME,      exchange_type="direct", durable=True)
            ch.queue_declare(queue=DLQ_NAME, durable=True)
            ch.queue_bind(queue=DLQ_NAME, exchange=DLX_NAME, routing_key=DLQ_NAME)
            ch.queue_declare(
                queue=QUEUE_NAME, durable=True,
                arguments={"x-dead-letter-exchange": DLX_NAME, "x-dead-letter-routing-key": DLQ_NAME},
            )
            ch.queue_bind(queue=QUEUE_NAME, exchange=EXCHANGE_NAME, routing_key=QUEUE_NAME)
            ch.basic_qos(prefetch_count=1)

            ch.basic_consume(
                queue=QUEUE_NAME,
                on_message_callback=lambda ch, m, p, b: handle_message(ch, m, p, b, s3, pg_conn),
            )
            log.info("Waiting for data events on '%s'…", QUEUE_NAME)
            ch.start_consuming()

        except (pika.exceptions.AMQPConnectionError, pika.exceptions.ChannelClosedByBroker) as exc:
            log.error("RabbitMQ lost: %s. Reconnecting…", exc)
            time.sleep(5)
        except KeyboardInterrupt:
            break
        except Exception as exc:
            log.error("Unexpected: %s. Restarting…", exc)
            time.sleep(5)


if __name__ == "__main__":
    main()
