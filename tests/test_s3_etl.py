"""Unit & integration tests for S3StorageClient and PySpark transform logic."""

from __future__ import annotations

import os
import sys

import boto3
import pytest
from moto import mock_aws

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.s3_client import S3StorageClient


@mock_aws
def test_s3_client_bucket_and_roundtrip(tmp_path):
    bucket = "test-retail-lakehouse"
    client = S3StorageClient(region_name="us-east-1")
    client.ensure_bucket(bucket)

    sample_file = tmp_path / "orders.csv"
    sample_file.write_text("order_id,quantity,unit_price\nO-1,2,100.0\n", encoding="utf-8")

    uri = client.upload_file(str(sample_file), bucket, "landing/orders.csv")
    assert uri == f"s3://{bucket}/landing/orders.csv"

    keys = client.list_keys(bucket, prefix="landing/")
    assert keys == ["landing/orders.csv"]

    out_file = tmp_path / "downloaded.csv"
    client.download_file(bucket, "landing/orders.csv", str(out_file))
    assert out_file.read_text(encoding="utf-8") == sample_file.read_text(encoding="utf-8")


@mock_aws
def test_s3_client_put_bytes_idempotent():
    bucket = "test-idempotent-bucket"
    client = S3StorageClient(region_name="us-east-1")
    client.ensure_bucket(bucket)
    # Calling ensure_bucket twice should not raise
    client.ensure_bucket(bucket)

    client.put_bytes(bucket, "curated/part-0.parquet", b"dummy-parquet-bytes")
    s3 = boto3.client("s3", region_name="us-east-1")
    obj = s3.get_object(Bucket=bucket, Key="curated/part-0.parquet")
    assert obj["Body"].read() == b"dummy-parquet-bytes"


def test_pyspark_transform_if_available():
    pyspark = pytest.importorskip("pyspark")
    from src.etl_pipeline import build_spark, transform_orders

    assert pyspark is not None
    spark = build_spark("test-transform")
    try:
        rows = [
            ("O-1", "2026-01-15", "2", "100.0", "10.0"),
            ("O-1", "2026-01-15", "2", "100.0", "10.0"),  # duplicate
            ("O-2", "2026-02-20", "1", "250.0", None),
        ]
        df = spark.createDataFrame(
            rows, ["order_id", "order_date", "quantity", "unit_price", "discount_pct"]
        )
        out = {r["order_id"]: r for r in transform_orders(df).collect()}
        assert len(out) == 2
        assert out["O-1"]["revenue"] == 180.0
        assert out["O-1"]["order_month"] == 1
        assert out["O-2"]["revenue"] == 250.0
        assert out["O-2"]["order_month"] == 2
    finally:
        spark.stop()
