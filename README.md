# AWS S3 Lakehouse ETL Pipeline

![Python](https://img.shields.io/badge/Python-3.13-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-ETL-E25A1C?logo=apachespark&logoColor=white)
![AWS S3](https://img.shields.io/badge/AWS_S3-LocalStack-FF9900?logo=amazons3&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Pytest](https://img.shields.io/badge/Tested_with-pytest-0A9EDC?logo=pytest&logoColor=white)

A containerized **PySpark ETL pipeline** that ingests raw CSV data from an S3 landing zone (**AWS S3** or **LocalStack**), applies deduplication and revenue enrichment idempotently, and writes partitioned **Parquet** datasets to a curated S3 zone.

---

## Architecture

```mermaid
flowchart LR
    A[Raw CSV<br/>s3a://bucket/landing/] --> B[PySpark ETL<br/>src/etl_pipeline.py]
    B --> C[Deduplication &<br/>Revenue Enrichment]
    C --> D[Dynamic Partitioning<br/>year / month]
    D --> E[Curated Parquet<br/>s3a://bucket/curated/]
    F[boto3 Client<br/>src/s3_client.py] -.-> A
    F -.-> E
```

---

## Key Engineering Features

- **Idempotent Re-runs:** Uses deduplication and `year`/`month` dynamic partition overwrites so retrying a failed batch does not duplicate records in the curated zone.
- **Pluggable S3 Storage Layer:** Encapsulates `boto3` bucket and object operations in `src/s3_client.py`, making it seamless to swap between **LocalStack** (local dev) and **AWS S3**.
- **Columnar Curated Zone:** Outputs partitioned **Parquet** files optimized for downstream analytics engines (Athena, Trino, Spark SQL).
- **Containerized Environment:** Reproducible PySpark + LocalStack setup via `Dockerfile` and `docker-compose.yml`.
- **Automated Testing & CI:** Unit and S3 roundtrip tests using `pytest` and `moto`, wired into **GitHub Actions** (`.github/workflows/ci.yml`).

---

## Project Structure

```text
aws-s3-lakehouse-etl-pipeline/
├── .github/workflows/
│   └── ci.yml              # GitHub Actions: pytest & Docker build
├── src/
│   ├── s3_client.py        # boto3 S3 abstraction (AWS / LocalStack)
│   └── etl_pipeline.py     # PySpark landing-to-curated Parquet ETL
├── tests/
│   └── test_s3_etl.py      # pytest + moto S3 roundtrip & idempotency tests
├── Dockerfile              # PySpark ETL container image
├── docker-compose.yml      # LocalStack S3 + ETL orchestration
├── requirements.txt        # Python dependencies
└── .gitignore
```

---

## Quick Start (Docker + LocalStack)

Spin up the local S3 environment and run the containerized ETL pipeline:

```bash
docker compose up --build
```

---

## Local Testing (Without Docker)

Run the S3 client roundtrip and idempotency test suite locally using `moto` (the PySpark transform test skips automatically if PySpark is not installed locally):

```bash
pip install -r requirements.txt
pytest -v
```

---

## Tech Stack

| Layer | Tools |
| :--- | :--- |
| **Compute / ETL** | PySpark, Python |
| **Object Storage** | AWS S3, LocalStack, `boto3` |
| **Storage Format** | Raw CSV -> Partitioned Parquet |
| **Containers & CI** | Docker, Docker Compose, GitHub Actions |
| **Testing** | `pytest`, `moto` |
