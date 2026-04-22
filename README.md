# Medallion Lakehouse Pipeline

A production-style **Bronze → Silver → Gold** lakehouse pipeline built with **PySpark**, **Delta Lake**, and **Great Expectations**.

## Architecture

```
Raw Sources (CSV/JSON)
        │
        ▼
┌─────────────────┐
│   BRONZE LAYER  │  Raw ingestion with metadata (_ingested_at, _source_file)
│   Delta Tables  │  Schema evolution enabled, no transformations
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│   SILVER LAYER  │  Cleansed, typed, deduplicated, CDC upsert via Delta MERGE
│   Delta Tables  │  Great Expectations data quality gate
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│    GOLD LAYER   │  Business aggregations: Customer 360, Daily Revenue
│   Delta Tables  │  Optimized with Z-ORDER for fast BI queries
└─────────────────┘
```

## Tech Stack

| Layer | Technology |
|---|---|
| Processing | PySpark 3.5 |
| Storage Format | Delta Lake 3.0 |
| Data Quality | Great Expectations |
| Orchestration | Apache Airflow / Databricks Workflows |
| Cloud Target | Azure Data Lake Gen2 / AWS S3 |

## Project Structure

```
src/
├── bronze/
│   └── ingest_raw_data.py       # Raw ingestion with metadata tagging
├── silver/
│   ├── transform_customers.py   # Customer cleansing + CDC upsert
│   └── transform_orders.py      # Orders validation + CDC upsert
├── gold/
│   ├── build_customer_360.py    # Customer 360 with segmentation
│   └── build_revenue_metrics.py # Daily revenue aggregations
├── quality/
│   └── run_expectations.py      # Great Expectations data quality checks
└── utils/
    ├── spark_session.py          # Reusable SparkSession factory
    └── delta_helpers.py          # Delta MERGE, OPTIMIZE, VACUUM helpers
```

## Key Features

- **Schema Evolution** — Bronze layer auto-captures new source fields via `mergeSchema`
- **CDC Upsert** — Silver layer uses Delta `MERGE` to handle inserts and updates correctly
- **Data Quality Gate** — Great Expectations blocks Gold writes if Silver quality checks fail
- **Customer Segmentation** — Gold layer derives Platinum/Gold/Silver/Bronze segments by lifetime value
- **Performance** — Gold tables are Z-ORDERed on `customer_id` to speed up BI queries

## Quick Start

```bash
pip install -r requirements.txt

# Run full pipeline
python -m src.bronze.ingest_raw_data
python -m src.silver.transform_customers
python -m src.silver.transform_orders
python -m src.quality.run_expectations
python -m src.gold.build_customer_360
python -m src.gold.build_revenue_metrics
```
