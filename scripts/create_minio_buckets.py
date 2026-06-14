#!/usr/bin/env python3
"""
create_minio_buckets.py
-----------------------
Creates the required MinIO buckets for the lakehouse pipeline
if they do not already exist.

Usage:
    python scripts/create_minio_buckets.py

Environment variables (with defaults):
    MINIO_ENDPOINT          http://localhost:9000
    MINIO_ROOT_USER         minioadmin
    MINIO_ROOT_PASSWORD     minioadmin123
"""

import os
import sys
import logging

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

# ─────────────────────────────────────────────
# Configuration
# ─────────────────────────────────────────────
MINIO_ENDPOINT     = os.getenv("MINIO_ENDPOINT",       "http://localhost:9000")
MINIO_ACCESS_KEY   = os.getenv("MINIO_ROOT_USER",      "minioadmin")
MINIO_SECRET_KEY   = os.getenv("MINIO_ROOT_PASSWORD",  "minioadmin123")

BUCKETS = [
    "ibge-bronze",
    "ibge-silver",
    "ibge-gold",
    "ibge-checkpoints",
]

# ─────────────────────────────────────────────
# Logging
# ─────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger(__name__)


def get_s3_client() -> boto3.client:
    """Return a boto3 S3 client configured for MinIO."""
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(
            signature_version="s3v4",
            connect_timeout=10,
            retries={"max_attempts": 3},
        ),
        region_name="us-east-1",
        use_ssl=False,
        verify=False,
    )


def bucket_exists(client: boto3.client, bucket_name: str) -> bool:
    """Return True if the bucket already exists."""
    try:
        client.head_bucket(Bucket=bucket_name)
        return True
    except ClientError as exc:
        error_code = int(exc.response["Error"]["Code"])
        if error_code == 404:
            return False
        raise


def create_bucket(client: boto3.client, bucket_name: str) -> None:
    """Create a bucket; no-op if it already exists."""
    if bucket_exists(client, bucket_name):
        logger.info("Bucket '%s' already exists — skipping.", bucket_name)
        return

    client.create_bucket(Bucket=bucket_name)
    logger.info("✅ Bucket '%s' created successfully.", bucket_name)

    # Apply a lifecycle policy: move objects older than 365 days to cold tier
    lifecycle_config = {
        "Rules": [
            {
                "ID": f"{bucket_name}-lifecycle",
                "Status": "Enabled",
                "Filter": {"Prefix": ""},
                "Expiration": {"Days": 3650},   # 10-year retention
                "NoncurrentVersionExpiration": {"NoncurrentDays": 90},
            }
        ]
    }
    try:
        client.put_bucket_lifecycle_configuration(
            Bucket=bucket_name,
            LifecycleConfiguration=lifecycle_config,
        )
        logger.info("Lifecycle policy applied to '%s'.", bucket_name)
    except ClientError as exc:
        # Lifecycle config not critical — log and continue
        logger.warning(
            "Could not apply lifecycle to '%s': %s", bucket_name, exc
        )


def main() -> None:
    logger.info("Connecting to MinIO at %s", MINIO_ENDPOINT)
    client = get_s3_client()

    # Verify connectivity
    try:
        client.list_buckets()
        logger.info("Connection to MinIO successful.")
    except Exception as exc:
        logger.error("Cannot connect to MinIO: %s", exc)
        sys.exit(1)

    errors = []
    for bucket in BUCKETS:
        try:
            create_bucket(client, bucket)
        except Exception as exc:
            logger.error("Failed to create bucket '%s': %s", bucket, exc)
            errors.append(bucket)

    if errors:
        logger.error("Failed buckets: %s", errors)
        sys.exit(1)

    logger.info("All buckets ready: %s", BUCKETS)


if __name__ == "__main__":
    main()
