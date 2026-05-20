"""
MinIO initializer — runs once at stack startup.
Creates all buckets and wires two event notification targets:
  PRIMARY   → configs-bucket  → config-worker
  SECONDARY → data-bucket     → data-worker
"""

import os
import time

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError
from minio import Minio
from minio.notificationconfig import NotificationConfig, QueueConfig

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT",  "minio:9000")
MINIO_ACCESS   = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET   = os.getenv("MINIO_SECRET_KEY", "minioadmin")

BUCKETS = ["configs-bucket", "data-bucket", "processed-files"]

# ARN identifiers must match MINIO_NOTIFY_AMQP_ENABLE_<IDENTIFIER> in docker-compose
CONFIG_ARN    = "arn:minio:sqs::PRIMARY:amqp"
INGESTION_ARN = "arn:minio:sqs::SECONDARY:amqp"


def get_boto3_client():
    return boto3.client(
        "s3",
        endpoint_url=f"http://{MINIO_ENDPOINT}",
        aws_access_key_id=MINIO_ACCESS,
        aws_secret_access_key=MINIO_SECRET,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def get_minio_client():
    return Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS, secret_key=MINIO_SECRET, secure=False)


def wait_for_minio(retries=15, delay=3):
    for attempt in range(1, retries + 1):
        try:
            c = get_boto3_client()
            c.list_buckets()
            print("[init] MinIO reachable.")
            return c
        except Exception as exc:
            print(f"[init] Waiting for MinIO ({attempt}/{retries}): {exc}")
            time.sleep(delay)
    raise RuntimeError("MinIO not reachable.")


def ensure_bucket(client, bucket):
    try:
        client.head_bucket(Bucket=bucket)
        print(f"[init] Bucket '{bucket}' already exists.")
    except ClientError as exc:
        if exc.response["Error"]["Code"] in ("404", "NoSuchBucket"):
            client.create_bucket(Bucket=bucket)
            print(f"[init] Created bucket '{bucket}'.")
        else:
            raise


def configure_events(mc: Minio):
    # configs-bucket → PRIMARY ARN → config-worker
    mc.set_bucket_notification(
        "configs-bucket",
        NotificationConfig(
            queue_config_list=[
                QueueConfig(["s3:ObjectCreated:*"], queue=CONFIG_ARN)
            ]
        ),
    )
    print("[init] Event: configs-bucket → PRIMARY (config-worker)")

    # data-bucket → SECONDARY ARN → data-worker
    mc.set_bucket_notification(
        "data-bucket",
        NotificationConfig(
            queue_config_list=[
                QueueConfig(["s3:ObjectCreated:*"], queue=INGESTION_ARN)
            ]
        ),
    )
    print("[init] Event: data-bucket → SECONDARY (data-worker)")


def main():
    print("[init] Starting MinIO initializer…")
    client = wait_for_minio()
    for bucket in BUCKETS:
        ensure_bucket(client, bucket)
    configure_events(get_minio_client())
    print("[init] Done — both pipeline phases are wired.")


if __name__ == "__main__":
    main()
