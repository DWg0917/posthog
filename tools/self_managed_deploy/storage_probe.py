"""Verify the S3 route, fresh writes, bytewise listing and all configured readers from the web container."""

import os
import time
import logging
import argparse
import ipaddress
from typing import Any
from uuid import uuid4

logger = logging.getLogger(__name__)
BUCKETS = ("ai-blobs", "posthog", "posthog-files")


def client(endpoint: str) -> Any:
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name=os.environ["OBJECT_STORAGE_REGION"],
        aws_access_key_id=os.environ["OBJECT_STORAGE_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["OBJECT_STORAGE_SECRET_ACCESS_KEY"],
        config=Config(
            connect_timeout=3,
            read_timeout=12,
            retries={"mode": "standard", "total_max_attempts": 4},
            s3={"addressing_style": "path"},
        ),
    )


def list_keys(reader: Any, bucket: str, prefix: str, count: int) -> list[str]:
    keys: list[str] = []
    options: dict[str, Any] = {"Bucket": bucket, "Prefix": prefix, "MaxKeys": 2}
    for _ in range(count + 1):
        page = reader.list_objects_v2(**options)
        keys.extend(obj["Key"] for obj in page.get("Contents", []))
        if not page["IsTruncated"]:
            return keys
        options["ContinuationToken"] = page["NextContinuationToken"]
    raise RuntimeError(f"{bucket} listing did not finish")


def check_bucket(writer: Any, readers: list[Any], bucket: str) -> None:
    prefix = f"ha-probe/{uuid4().hex}/"
    started = time.monotonic()
    objects: dict[str, bytes] = {}
    try:
        for suffix in ("abc-", "Abc", "_", "Z", "a0"):
            key = prefix + suffix
            body = os.urandom(2048)
            objects[key] = body
            writer.put_object(Bucket=bucket, Key=key, Body=body)
        for index, reader in enumerate(readers, 1):
            for key, body in objects.items():
                response = reader.get_object(Bucket=bucket, Key=key)
                if response["Body"].read() != body:
                    raise RuntimeError(f"{bucket} returned different bytes on reader {index}")
            if list_keys(reader, bucket, prefix, len(objects)) != sorted(objects):
                raise RuntimeError(f"{bucket} paginated listing on reader {index} is missing keys or out of byte order")
    finally:
        for key in objects:
            writer.delete_object(Bucket=bucket, Key=key)
    if list_keys(writer, bucket, prefix, 0):
        raise RuntimeError(f"{bucket} still lists test objects after deletion")
    logger.info(
        "%s passed write, %d reads per object, listing and removal in %.1fs",
        bucket,
        len(readers),
        time.monotonic() - started,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reader", action="append", type=ipaddress.IPv4Address, default=[])
    args = parser.parse_args()
    if any(
        not addr.is_private or addr.is_loopback or addr.is_link_local or addr.is_unspecified or addr.is_reserved
        for addr in args.reader
    ):
        parser.error("Supply private data node addresses only.")
    if os.environ.get("OBJECT_STORAGE_ENDPOINT") != "http://seaweedfs-router:8333":
        parser.error("Run this probe inside a self-managed web container using the SeaweedFS router.")
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    writer = client(os.environ["OBJECT_STORAGE_ENDPOINT"])
    readers = [writer, *(client(f"http://{addr}:8333") for addr in args.reader)]
    for bucket in BUCKETS:
        check_bucket(writer, readers, bucket)


if __name__ == "__main__":
    main()
