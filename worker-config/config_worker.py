"""
Config Worker — Phase 1
Consumes config-uploads queue, parses JSON config files, upserts into
validation_configs table (JSONB). Sends email on success/failure.

Equivalent to AWS Lambda triggered by S3 ObjectCreated on configs-bucket.

Expected JSON config format:
{
  "config_id":   "transactions",
  "description": "Transaction data rules",
  "file_prefix": "demotransactions",
  "target_table": "transactions",
  "file_validation": {
    "required_columns": ["id", "amount", "currency"],
    "min_rows": 1,
    "max_rows": 1000000
  },
  "field_validation": {
    "id":     {"type": "integer", "required": true},
    "amount": {"type": "decimal",  "required": true},
    "currency": {"type": "string", "allowed_values": ["ngn", "ghs", "kes"]}
  }
}
"""

import json
import logging
import os
import smtplib
import time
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
    format="%(asctime)s [config-worker] [%(levelname)s] %(message)s",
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

QUEUE_NAME    = "config-uploads"
EXCHANGE_NAME = "config-exchange"
MAX_RETRIES   = 3

REQUIRED_CONFIG_KEYS = {"config_id", "file_prefix", "target_table", "field_validation"}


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


def wait_for_minio(retries=20, delay=3):
    for attempt in range(1, retries + 1):
        try:
            c = get_s3()
            c.list_buckets()
            log.info("MinIO ready.")
            return c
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
            CREATE TABLE IF NOT EXISTS validation_configs (
                id           SERIAL PRIMARY KEY,
                config_id    TEXT UNIQUE NOT NULL,
                file_prefix  TEXT NOT NULL,
                target_table TEXT NOT NULL,
                config       JSONB NOT NULL,
                created_at   TIMESTAMP DEFAULT NOW(),
                updated_at   TIMESTAMP DEFAULT NOW()
            )
        """)
        # Index for fast prefix lookups during data ingestion
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_validation_configs_prefix
            ON validation_configs (file_prefix)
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


# ── Config processing ─────────────────────────────────────────────────────────

def validate_config_structure(cfg: dict) -> list:
    """Return list of structural errors in config JSON."""
    errors = []
    missing = REQUIRED_CONFIG_KEYS - set(cfg.keys())
    if missing:
        errors.append(f"Missing required keys: {missing}")
    if "field_validation" in cfg and not isinstance(cfg["field_validation"], dict):
        errors.append("field_validation must be an object")
    if "file_validation" in cfg and not isinstance(cfg["file_validation"], dict):
        errors.append("file_validation must be an object")
    return errors


def upsert_config(conn, cfg: dict):
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO validation_configs (config_id, file_prefix, target_table, config)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (config_id) DO UPDATE SET
                file_prefix  = EXCLUDED.file_prefix,
                target_table = EXCLUDED.target_table,
                config       = EXCLUDED.config,
                updated_at   = NOW()
            RETURNING id, (xmax = 0) AS inserted
        """, (cfg["config_id"], cfg["file_prefix"], cfg["target_table"], json.dumps(cfg)))
        row = cur.fetchone()
    conn.commit()
    return "created" if row[1] else "updated"


# ── Event parsing ─────────────────────────────────────────────────────────────

def parse_event(body: bytes):
    payload    = json.loads(body)
    event_name = payload.get("EventName", "")
    if not event_name.startswith("s3:ObjectCreated"):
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
    log.info("Config event received (attempt %d/%d)", retry + 1, MAX_RETRIES)

    try:
        result = parse_event(body)
    except Exception as exc:
        log.error("Bad event format: %s", exc)
        ch.basic_ack(delivery_tag=method.delivery_tag)
        return

    if result is None:
        ch.basic_ack(delivery_tag=method.delivery_tag)
        return

    filename, bucket = result
    if not filename.lower().endswith(".json"):
        log.info("Skipping non-JSON file: %s", filename)
        ch.basic_ack(delivery_tag=method.delivery_tag)
        return

    log.info("Processing config: s3://%s/%s", bucket, filename)

    # Download config JSON
    try:
        resp    = s3.get_object(Bucket=bucket, Key=filename)
        content = resp["Body"].read()
        cfg     = json.loads(content)
    except (ClientError, json.JSONDecodeError) as exc:
        log.error("Download/parse failed: %s", exc)
        _handle_failure(ch, method, body, retry, filename, str(exc))
        return

    # Validate structure
    errors = validate_config_structure(cfg)
    if errors:
        msg = f"Config validation failed: {errors}"
        log.error(msg)
        send_email(f"[Pipeline] ✗ Config rejected: {filename}", f"File: {filename}\n\nErrors:\n" + "\n".join(errors))
        ch.basic_ack(delivery_tag=method.delivery_tag)
        return

    # Upsert to PostgreSQL
    try:
        action = upsert_config(pg_conn, cfg)
        log.info("Config '%s' %s in validation_configs.", cfg["config_id"], action)
    except psycopg2.Error as exc:
        log.error("DB upsert failed: %s", exc)
        pg_conn.rollback()
        _handle_failure(ch, method, body, retry, filename, str(exc))
        return

    ch.basic_ack(delivery_tag=method.delivery_tag)

    send_email(
        f"[Pipeline] ✓ Config {action}: {cfg['config_id']}",
        f"Config file:   {filename}\n"
        f"Config ID:     {cfg['config_id']}\n"
        f"File prefix:   {cfg['file_prefix']}\n"
        f"Target table:  {cfg['target_table']}\n"
        f"Status:        {action}\n"
        f"Fields defined: {len(cfg.get('field_validation', {}))}\n",
    )
    log.info("Done: %s", filename)


def _handle_failure(ch, method, body, retry, filename, reason):
    to_dlq = retry >= MAX_RETRIES - 1
    if not to_dlq:
        ch.basic_publish(
            exchange=EXCHANGE_NAME,
            routing_key=QUEUE_NAME,
            body=body,
            properties=pika.BasicProperties(
                delivery_mode=2,
                headers={"x-retry-count": retry + 1},
            ),
        )
        log.warning("Re-queued config for retry %d/%d.", retry + 1, MAX_RETRIES)
        ch.basic_ack(delivery_tag=method.delivery_tag)
    else:
        log.error("Max retries — sending config to DLQ.")
        send_email(f"[Pipeline] ✗ Config FAILED → DLQ: {filename}", f"Reason: {reason}\nRetries: {MAX_RETRIES}")
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    log.info("Config worker starting…")
    s3      = wait_for_minio()
    pg_conn = wait_for_postgres()
    ensure_schema(pg_conn)

    while True:
        try:
            mq   = wait_for_rabbitmq()
            ch   = mq.channel()

            ch.exchange_declare(exchange=EXCHANGE_NAME, exchange_type="direct", durable=True)
            # DLQ setup
            ch.exchange_declare(exchange="config-dlx", exchange_type="direct", durable=True)
            ch.queue_declare(queue="config-uploads-dlq", durable=True)
            ch.queue_bind(queue="config-uploads-dlq", exchange="config-dlx", routing_key="config-uploads-dlq")
            # Main queue with DLX
            ch.queue_declare(
                queue=QUEUE_NAME, durable=True,
                arguments={"x-dead-letter-exchange": "config-dlx", "x-dead-letter-routing-key": "config-uploads-dlq"},
            )
            ch.queue_bind(queue=QUEUE_NAME, exchange=EXCHANGE_NAME, routing_key=QUEUE_NAME)
            ch.basic_qos(prefetch_count=1)

            ch.basic_consume(
                queue=QUEUE_NAME,
                on_message_callback=lambda ch, m, p, b: handle_message(ch, m, p, b, s3, pg_conn),
            )
            log.info("Waiting for config events on '%s'…", QUEUE_NAME)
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
