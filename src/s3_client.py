"""Reusable boto3 S3 client supporting AWS S3 and LocalStack endpoints."""

from __future__ import annotations

import os
from typing import List, Optional

import boto3
from botocore.exceptions import ClientError


class S3StorageClient:
    """Thin wrapper around boto3 S3 for lakehouse landing/curated zones."""

    def __init__(
        self,
        endpoint_url: Optional[str] = None,
        region_name: Optional[str] = None,
    ) -> None:
        self.endpoint_url = endpoint_url or os.getenv("AWS_ENDPOINT_URL")
        self.region_name = region_name or os.getenv("AWS_DEFAULT_REGION", "us-east-1")
        self.client = boto3.client(
            "s3",
            endpoint_url=self.endpoint_url,
            region_name=self.region_name,
        )

    def ensure_bucket(self, bucket: str) -> None:
        """Create the bucket if it does not already exist."""
        try:
            self.client.head_bucket(Bucket=bucket)
        except ClientError:
            params = {"Bucket": bucket}
            if self.region_name != "us-east-1":
                params["CreateBucketConfiguration"] = {
                    "LocationConstraint": self.region_name
                }
            self.client.create_bucket(**params)

    def upload_file(self, local_path: str, bucket: str, key: str) -> str:
        """Upload a local file to S3 and return its s3:// URI."""
        self.client.upload_file(local_path, bucket, key)
        return f"s3://{bucket}/{key}"

    def download_file(self, bucket: str, key: str, local_path: str) -> str:
        """Download an S3 object to a local path."""
        os.makedirs(os.path.dirname(local_path) or ".", exist_ok=True)
        self.client.download_file(bucket, key, local_path)
        return local_path

    def put_bytes(self, bucket: str, key: str, data: bytes) -> str:
        """Write raw bytes to an S3 key."""
        self.client.put_object(Bucket=bucket, Key=key, Body=data)
        return f"s3://{bucket}/{key}"

    def list_keys(self, bucket: str, prefix: str = "") -> List[str]:
        """List all object keys under a prefix."""
        paginator = self.client.get_paginator("list_objects_v2")
        keys: List[str] = []
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                keys.append(obj["Key"])
        return keys
