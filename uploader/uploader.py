"""
Uploader — drops a file into MinIO raw-uploads bucket.
That's it. MinIO automatically fires an event to RabbitMQ.
No manual message publishing needed.

Usage:
    python uploader.py ./myfile.txt   # upload specific file
    python uploader.py                # auto-create + upload a sample file
"""

import os
import sys
import tempfile
from datetime import datetime

import boto3
from botocore.client import Config

# ── Config (use localhost when running outside Docker) ────────────────────────

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT",  "localhost:9000")
MINIO_ACCESS   = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET   = os.getenv("MINIO_SECRET_KEY", "minioadmin")

INPUT_BUCKET = "raw-uploads"


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=f"http://{MINIO_ENDPOINT}",
        aws_access_key_id=MINIO_ACCESS,
        aws_secret_access_key=MINIO_SECRET,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def upload_file(file_path: str) -> str:
    """Upload file to MinIO. MinIO fires RabbitMQ event automatically."""
    s3       = get_s3_client()
    filename = os.path.basename(file_path)

    print(f"[uploader] Uploading '{filename}' → s3://{INPUT_BUCKET}/{filename}")
    with open(file_path, "rb") as fh:
        s3.put_object(
            Bucket=INPUT_BUCKET,
            Key=filename,
            Body=fh,
            ContentType="text/plain",
        )
    print(f"[uploader] Upload complete.")
    return filename


def create_sample_file() -> str:
    ts      = datetime.now().strftime("%Y%m%d_%H%M%S")
    content = f"""Sample pipeline file — generated {ts}

The quick brown fox jumps over the lazy dog.
AWS equivalent services used in this pipeline:
  MinIO      → Amazon S3       (object storage)
  RabbitMQ   → Amazon SQS     (message queue)
  Worker     → AWS Lambda     (serverless compute)
  PostgreSQL → Amazon RDS     (relational database)

This file will be processed by the worker:
word count and character count will be computed,
and the content will be uppercased.
"""
    tmp = tempfile.NamedTemporaryFile(
        mode="w",
        prefix=f"sample_{ts}_",
        suffix=".txt",
        delete=False,
    )
    tmp.write(content)
    tmp.flush()
    print(f"[uploader] Created sample file: {tmp.name}")
    return tmp.name


def main() -> None:
    if len(sys.argv) > 1:
        file_path = sys.argv[1]
        if not os.path.isfile(file_path):
            print(f"[uploader] ERROR: File not found: {file_path}", file=sys.stderr)
            sys.exit(1)
    else:
        print("[uploader] No file argument — generating sample file.")
        file_path = create_sample_file()

    filename = upload_file(file_path)

    # MinIO auto-fires the event — no publish_message() needed
    print(f"\n[uploader] '{filename}' uploaded.")
    print(f"           MinIO will auto-publish event → RabbitMQ → Worker.")
    print(f"           Check worker logs: docker-compose logs -f worker")
    print(f"           Query results:     docker-compose exec postgres psql -U admin -d pipeline_db -c 'SELECT * FROM processed_files;'")


if __name__ == "__main__":
    main()
