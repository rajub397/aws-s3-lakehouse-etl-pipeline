# AWS S3 Lakehouse ETL Pipeline

Containerized PySpark ETL pipeline that reads raw CSV data from an S3 landing zone (AWS S3 or LocalStack), deduplicates and enriches records idempotently, and writes partitioned Parquet outputs to a curated S3 zone.

## Architecture
`Raw CSV (s3a://<bucket>/landing/)` -> `PySpark Transform (dedup + revenue + year/month partition)` -> `Curated Parquet (s3a://<bucket>/curated/)`

## Quick Start (Docker + LocalStack)
```bash
docker compose up --build
```

## Local Testing
```bash
pip install -r requirements.txt
pytest -v
```
