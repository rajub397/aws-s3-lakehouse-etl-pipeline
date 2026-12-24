"""PySpark ETL: S3 landing CSV -> deduplicated, partitioned Parquet curated zone."""

from __future__ import annotations

import os
from typing import Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def build_spark(app_name: str = "aws-s3-lakehouse-etl") -> SparkSession:
    """Build a local or S3A-capable SparkSession."""
    endpoint = os.getenv("AWS_ENDPOINT_URL")
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.enabled", "false")
    )
    if endpoint:
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", endpoint)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config(
                "spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem",
            )
        )
    return builder.getOrCreate()


def transform_orders(df: DataFrame) -> DataFrame:
    """Clean, deduplicate, and derive partition columns idempotently."""
    return (
        df.dropDuplicates(["order_id"])
        .withColumn("order_date", F.to_date(F.col("order_date")))
        .withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("unit_price", F.col("unit_price").cast("double"))
        .withColumn("discount_pct", F.coalesce(F.col("discount_pct").cast("double"), F.lit(0.0)))
        .withColumn(
            "revenue",
            F.round(
                F.col("quantity") * F.col("unit_price") * (F.lit(1.0) - F.col("discount_pct") / F.lit(100.0)),
                2,
            ),
        )
        .withColumn("order_year", F.year(F.col("order_date")))
        .withColumn("order_month", F.month(F.col("order_date")))
        .filter(F.col("order_id").isNotNull() & F.col("order_date").isNotNull())
    )


def run_pipeline(input_path: str, output_path: str) -> Tuple[int, int]:
    """Read raw CSV, transform to curated partitioned Parquet, return (raw, curated) counts."""
    spark = build_spark()
    try:
        raw_df = spark.read.option("header", "true").csv(input_path)
        raw_count = raw_df.count()
        curated_df = transform_orders(raw_df)
        curated_count = curated_df.count()
        (
            curated_df.write.mode("overwrite")
            .partitionBy("order_year", "order_month")
            .parquet(output_path)
        )
        return raw_count, curated_count
    finally:
        spark.stop()


if __name__ == "__main__":
    bucket = os.getenv("S3_BUCKET", "retail-lakehouse")
    src = os.getenv("INPUT_PATH", f"s3a://{bucket}/landing/orders.csv")
    dst = os.getenv("OUTPUT_PATH", f"s3a://{bucket}/curated/orders/")
    raw_n, cur_n = run_pipeline(src, dst)
    print(f"ETL complete: raw={raw_n}, curated={cur_n}, output={dst}")
