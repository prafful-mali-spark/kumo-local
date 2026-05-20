"""
MinIO initializer — runs once at stack startup.
1. Creates raw-uploads and processed-files buckets
2. Wires ObjectCreated events on raw-uploads → RabbitMQ queue file-uploads
   (fully event-driven: no uploader needs to publish manually)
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

BUCKETS       = ["raw-uploads", "processed-files"]
INPUT_BUCKET  = "raw-uploads"

# ARN format: arn:minio:sqs::<IDENTIFIER>:amqp
# IDENTIFIER must match the suffix in MINIO_NOTIFY_AMQP_ENABLE_<IDENTIFIER>
AMQP_ARN = "arn:minio:sqs::PRIMARY:amqp"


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
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS,
        secret_key=MINIO_SECRET,
        secure=False,
    )


def wait_for_minio(retries: int = 15, delay: int = 3):
    for attempt in range(1, retries + 1):
        try:
            client = get_boto3_client()
            client.list_buckets()
            print(f"[init] MinIO reachable.")
            return client
        except Exception as exc:
            print(f"[init] Waiting for MinIO (attempt {attempt}/{retries}): {exc}")
            time.sleep(delay)
    raise RuntimeError("MinIO not reachable after retries.")


def ensure_bucket(client, bucket: str) -> None:
    try:
        client.head_bucket(Bucket=bucket)
        print(f"[init] Bucket '{bucket}' already exists.")
    except ClientError as exc:
        if exc.response["Error"]["Code"] in ("404", "NoSuchBucket"):
            client.create_bucket(Bucket=bucket)
            print(f"[init] Created bucket '{bucket}'.")
        else:
            raise


def configure_event_notification() -> None:
    """
    Subscribe raw-uploads ObjectCreated events to the AMQP target.
    MinIO will publish a message to RabbitMQ queue 'file-uploads' on every upload.
    """
    mc = get_minio_client()

    config = NotificationConfig(
        queue_config_list=[
            QueueConfig(
                queue=AMQP_ARN,
                events=["s3:ObjectCreated:*"],
                config_id="pipeline-event",
            )
        ]
    )

    mc.set_bucket_notification(INPUT_BUCKET, config)
    print(f"[init] Event notification configured: {INPUT_BUCKET} → AMQP → file-uploads queue.")


def main() -> None:
    print("[init] Starting MinIO initializer…")
    client = wait_for_minio()

    for bucket in BUCKETS:
        ensure_bucket(client, bucket)

    configure_event_notification()
    print("[init] Done — pipeline is fully event-driven.")


if __name__ == "__main__":
    main()
