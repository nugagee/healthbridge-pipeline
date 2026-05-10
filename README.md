# HealthBridge Data Pipeline
### PostgreSQL → S3 → AWS Glue → AWS Athena

> **Confidential engagement.** Client identity is protected under NDA. All architecture decisions, code patterns, and engineering documentation contained here are the work of the consultant.

---

## Table of Contents

- [HealthBridge Data Pipeline](#healthbridge-data-pipeline)
    - [PostgreSQL → S3 → AWS Glue → AWS Athena](#postgresql--s3--aws-glue--aws-athena)
  - [Table of Contents](#table-of-contents)
  - [1. Project Overview](#1-project-overview)
    - [Project Objectives](#project-objectives)
  - [2. Architecture](#2-architecture)
  - [3. Stack \& Rationale](#3-stack--rationale)
    - [Why two S3 zones?](#why-two-s3-zones)
  - [4. Project Structure](#4-project-structure)
  - [5. Prerequisites](#5-prerequisites)
  - [6. Environment Setup](#6-environment-setup)
  - [7. AWS Infrastructure Setup](#7-aws-infrastructure-setup)
    - [S3 bucket](#s3-bucket)
    - [Glue database](#glue-database)
    - [IAM roles — three roles, minimum permissions each](#iam-roles--three-roles-minimum-permissions-each)
  - [8. Pipeline Modules](#8-pipeline-modules)
    - [`src/db_connector.py`](#srcdb_connectorpy)
    - [`src/extractor.py`](#srcextractorpy)
    - [`src/transformer.py`](#srctransformerpy)
    - [`src/catalog.py`](#srccatalogpy)
    - [`src/athena.py`](#srcathenapy)
    - [`src/validator.py`](#srcvalidatorpy)
  - [9. Running the Pipeline](#9-running-the-pipeline)
  - [10. Data Quality \& Validation](#10-data-quality--validation)
  - [11. Athena Analytics Queries](#11-athena-analytics-queries)
  - [12. Pipeline Design Decisions](#12-pipeline-design-decisions)
  - [13. Common Errors \& Fixes](#13-common-errors--fixes)
    - [`'Engine' object has no attribute 'cursor'`](#engine-object-has-no-attribute-cursor)
    - [`AccessDenied` on S3 ListObjects](#accessdenied-on-s3-listobjects)
    - [`KeyError: 'year'` in Parquet write](#keyerror-year-in-parquet-write)
    - [Athena full table scan despite partition filter](#athena-full-table-scan-despite-partition-filter)
    - [Duplicate key violation on Supabase insert](#duplicate-key-violation-on-supabase-insert)
  - [14. Week-by-Week Delivery Log](#14-week-by-week-delivery-log)

---

## 1. Project Overview

A confidential healthcare diagnostics provider operating across West Africa processes thousands of patient records daily across five operational domains:

- Patient records and medical history
- Laboratory test results across multiple diagnostic categories
- Appointment scheduling across multi-site diagnostic centers
- Billing and insurance claims processing
- Diagnostic center operations and performance tracking

**Business challenge:** All analytical workloads were running directly against the PostgreSQL application database — creating performance bottlenecks on a live clinical system, restricting data access for analysts and ML engineers, and creating growing compliance exposure as data volumes scaled.

**Solution:** A cloud-native AWS data lake that completely decouples analytical workloads from the transactional system, enabling scalable, governed, serverless querying without touching the source database after extraction.

### Project Objectives

| Objective | Outcome |
|-----------|---------|
| Extract from PostgreSQL into S3 landing zone | Six tables extracted as partitioned CSV |
| Transform raw data into optimised Parquet | Typed, cleaned, partitioned by year/month |
| Enable SQL querying via Athena | Six analytical queries validated |
| Automate via Airflow | Full DAG orchestration |
| Data quality validation | Row counts, nulls, duplicates checked |

---

## 2. Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│                         SOURCE LAYER                              │
│                                                                    │
│   PostgreSQL (Supabase)                                           │
│   ├── patient_table                                                │
│   ├── center_table                                                 │
│   ├── appointment_table                                            │
│   ├── payment_table                                                │
│   ├── test_table                                                   │
│   └── test_result_table                                            │
└───────────────────────────┬──────────────────────────────────────┘
                            │ SQLAlchemy + psycopg2
                            ▼
┌──────────────────────────────────────────────────────────────────┐
│                      ORCHESTRATION LAYER                           │
│                                                                    │
│   Apache Airflow (Docker)                                         │
│   DAG: healthbridge_pipeline                                      │
│   Schedule: Daily @ 02:00 UTC                                     │
│   Tasks: extract → transform → catalog → validate                 │
└───────────────────────────┬──────────────────────────────────────┘
                            │
                            ▼
┌──────────────────────────────────────────────────────────────────┐
│                       EXTRACTION LAYER                             │
│                                                                    │
│   Python + AWS Wrangler                                           │
│   Read tables via pd.read_sql() → write CSV to S3 landing        │
└───────────┬──────────────────────────────────────────────────────┘
            │                              │
            ▼                              ▼
┌───────────────────────┐    ┌─────────────────────────┐
│  S3 — LANDING ZONE    │    │   S3 — PROCESSED ZONE   │
│                       │    │                         │
│  landing/{table}/     │───►│  processed/{table}/     │
│  extraction_date=     │    │  year=YYYY/month=MM/    │
│  YYYY-MM-DD/          │    │  *.snappy.parquet       │
│  {table}.csv          │    │                         │
│                       │    │  Columnar · Compressed  │
│  Write-once           │    │  Partition-prunable     │
│  Immutable            │    │                         │
└───────────────────────┘    └────────────┬────────────┘
                                          │
                                          ▼
┌──────────────────────────────────────────────────────────────────┐
│                        CATALOG LAYER                               │
│                                                                    │
│   AWS Glue Data Catalog                                           │
│   Database: healthbridge_catalog                                  │
│   ├── patient_table       (8 cols · year/month · created_at)    │
│   ├── center_table        (5 cols · year/month · created_at)    │
│   ├── appointment_table (5 cols · year/month · appointment_date) │
│   ├── payment_table       (6 cols · year/month · payment_date)  │
│   ├── test_table          (4 cols · year/month · extraction run)│
│   └── test_result_table   (7 cols · year/month · test_date)    │
│                                                                    │
│   Registration: wr.s3.store_parquet_metadata() — synchronous     │
└───────────────────────────┬──────────────────────────────────────┘
                            │
                            ▼
┌──────────────────────────────────────────────────────────────────┐
│                       ANALYTICS LAYER                              │
│                                                                    │
│   AWS Athena (serverless SQL)                                     │
│   Output: s3://healthbridge-data-lake/athena-results/             │
│                                                                    │
│   Queries:                                                         │
│   ├── Daily diagnostic volume                                     │
│   ├── Top test categories                                         │
│   ├── Revenue by diagnostic center                                │
│   ├── Monthly patient visit trends                                │
│   ├── Payments by method and status                               │
│   └── Partition filter performance validation                     │
└──────────────────────────────────────────────────────────────────┘
```

---

## 3. Stack & Rationale

| Component | Tool | Why |
|-----------|------|-----|
| Source database | PostgreSQL (Supabase) | Existing application database — not modified |
| Orchestration | Apache Airflow (Docker) | Code-driven DAGs, auditable, retryable |
| Extraction | Python + SQLAlchemy | Standard ORM with connection pooling |
| S3 upload | AWS Wrangler | Handles multipart upload and type inference |
| Storage | Amazon S3 | Decoupled storage, scales infinitely |
| Format | Parquet (Snappy) | Columnar, compressed — Athena charges per TB scanned |
| Catalog | AWS Glue | Schema registry and partition metadata for Athena |
| Registration | `wr.s3.store_parquet_metadata()` | Synchronous — no async crawler dependency |
| Analytics | AWS Athena | Serverless SQL, no warehouse to provision |
| Secrets | `.env` + AWS named profiles | Credentials never hardcoded |

### Why two S3 zones?

| Zone | Purpose | Mutability | Format |
|------|---------|------------|--------|
| `landing/` | Raw extract from PostgreSQL | Immutable — write once | CSV |
| `processed/` | Cleaned, typed, optimised | Overwrite by partition | Parquet (Snappy) |

The landing zone is the recovery point. If a transformation produces incorrect output, the pipeline reprocesses from landing without re-querying the live clinical database.

---

## 4. Project Structure

```
healthbridge-pipeline/
│
├── src/                          # Core pipeline modules
│   ├── __init__.py
│   ├── db_connector.py           # PostgreSQL connection + extraction
│   ├── extractor.py              # CSV upload to S3 landing zone
│   ├── transformer.py            # CSV → Parquet, cleaning, partitioning
│   ├── catalog.py                # AWS Glue catalog registration
│   ├── athena.py                 # Athena query runner
│   ├── validator.py              # Row count + null/duplicate checks
│   └── schema.py                 # Column types + partition config
│
├── scripts/
│   ├── run_pipeline.py           # Full end-to-end runner
│   ├── athena_queries.py         # Analytical query functions
│   ├── athena_queries.sql        # Raw SQL for Athena console
│   └── validate_catalog.py       # Glue catalog validation
│
├── config/
│   └── settings.py               # All config loaded from environment
│
├── dags/
│   └── healthbridge_dag.py       # Airflow DAG definition
│
├── docs/
│   ├── architecture.md           # Architecture decisions
│   └── data_dictionary.md        # Table and column definitions
│
├── .env                          # Secrets — never committed
├── .gitignore
├── requirements.txt
└── README.md
```

---

## 5. Prerequisites

- Python 3.10+
- Docker Desktop (for Airflow)
- AWS CLI configured with a named profile
- PostgreSQL access credentials
- AWS account with S3, Glue, and Athena permissions

---

## 6. Environment Setup

```bash
# Clone the repository
git clone https://github.com/your-username/healthbridge-pipeline.git
cd healthbridge-pipeline

# Create and activate virtual environment
python -m venv venv
source venv/bin/activate          # Mac/Linux
venv\Scripts\activate             # Windows

# Install dependencies
pip install -r requirements.txt
```

Create your `.env` file — never commit this:

```bash
# PostgreSQL
DB_HOST=your_supabase_host.supabase.co
DB_PORT=5432
DB_NAME=postgres
DB_USER=postgres
DB_PASSWORD=your_password

# AWS
AWS_PROFILE=healthbridge
AWS_REGION=eu-west-1
S3_BUCKET=healthbridge-data-lake-olajide
S3_LANDING_PREFIX=landing/
S3_PROCESSED_PREFIX=processed/
ATHENA_OUTPUT=s3://healthbridge-data-lake-olajide/athena-results/
```

Configure AWS CLI named profile:

```bash
aws configure --profile healthbridge
```

---

## 7. AWS Infrastructure Setup

### S3 bucket

```bash
aws s3api create-bucket \
  --bucket healthbridge-data-lake-olajide \
  --region eu-west-1 \
  --create-bucket-configuration LocationConstraint=eu-west-1

aws s3api put-public-access-block \
  --bucket healthbridge-data-lake-olajide \
  --public-access-block-configuration \
    "BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true"

aws s3api put-bucket-versioning \
  --bucket healthbridge-data-lake-olajide \
  --versioning-configuration Status=Enabled
```

### Glue database

```bash
aws glue create-database \
  --database-input '{"Name": "healthbridge_catalog"}' \
  --profile healthbridge
```

### IAM roles — three roles, minimum permissions each

| Role | S3 Access | Purpose |
|------|-----------|---------|
| `healthbridge-pipeline-user` | PutObject on `landing/` | Airflow extraction |
| `healthbridge-transform-user` | GetObject `landing/` + PutObject `processed/` | Transformation |
| `healthbridge-analytics-user` | GetObject `processed/` + Athena + Glue read | Analyst access |

---

## 8. Pipeline Modules

### `src/db_connector.py`
Owns all PostgreSQL connection logic. Key pattern for SQLAlchemy 2.0+:
```python
with engine.connect() as connection:
    df = pd.read_sql(f"SELECT * FROM {table_name}", con=connection)
```

### `src/extractor.py`
Iterates over source tables, uploads as CSV to S3 landing zone.
Path pattern: `landing/{table}/extraction_date=YYYY-MM-DD/{table}.csv`

### `src/transformer.py`
Four-step cleaning pipeline:
1. `remove_duplicates()` — exact duplicate rows removed and logged
2. `cast_columns()` — driven by `schema.py`, uses `errors="coerce"` throughout
3. `handle_nulls()` — logs null percentages, drops only null primary key rows
4. `add_partition_columns()` — derives `year` and `month` before the Parquet write

### `src/catalog.py`
Synchronous Glue registration via `wr.s3.store_parquet_metadata()`.
No crawler required — table is queryable immediately after function returns.

### `src/athena.py`
Reusable query runner via `wr.athena.read_sql_query()`.
Returns results as a pandas DataFrame.

### `src/validator.py`
Three-layer row count validation: PostgreSQL → Landing → Athena processed.
Plus null and duplicate checks via Athena SQL against the processed layer.

---

## 9. Running the Pipeline

```bash
# Full end-to-end
python -m scripts.run_pipeline

# Individual steps
python -m src.extractor
python -m src.transformer
python -m src.catalog
python -m src.validator
python -m scripts.athena_queries
```

Expected final output:
```
  Duration          : 47s
  Tables extracted  : 6
  Tables transformed: 6
  Catalog failures  : 0
  Count mismatches  : 0
  Quality warnings  : 0
  Overall status    : SUCCESS
```

---

## 10. Data Quality & Validation

| Check | Expected behaviour |
|-------|--------------------|
| PostgreSQL == Landing | Must match exactly |
| Landing == Processed (Athena count) | Must match unless you relax the validator; catches stale Glue/Athena counts |
| Null primary key | Must be zero |
| Duplicate primary key | Must be zero |
| Column null percentages | Logged and surfaced for review |

---

## 11. Athena Analytics Queries

| Query | Tables | Purpose |
|-------|--------|---------|
| Daily diagnostic volume | `appointment_table` | Daily patient throughput |
| Top test categories | `test_result_table`, `test_table`, `appointment_table` | Highest-volume test types |
| Revenue by diagnostic center | `payment_table`, `appointment_table`, `center_table` | Site financial performance |
| Monthly patient visit trends | `appointment_table` | Seasonal patterns (uses `year` / `month` partitions) |
| Partition filter test | `test_result_table` | Validate partition pruning |
| Payments by method and status | `payment_table` | Method and status breakdown |

**Confirming partition pruning:** After running the partition filter query, check **Data scanned** in Athena query details. A correctly partitioned table scans only the specified year/month files — not the full table.

---

## 12. Pipeline Design Decisions

| Decision | Rationale |
|----------|-----------|
| `errors="coerce"` throughout type casting | One bad value should not halt a full clinical pipeline run |
| Partition columns injected before Parquet write | `wr.s3.to_parquet()` requires them in the DataFrame — cannot be retrofitted |
| `store_parquet_metadata()` over Glue Crawler | Synchronous — no async timing dependency in Airflow DAG |
| `overwrite_partitions` mode | Daily runs only replace affected partitions, not the entire table |
| Named AWS CLI profiles | Credentials scoped and never accidentally committed |
| Two S3 zones | Different access profiles, retention policies, and risk exposure |
| SQLAlchemy `engine.connect()` | 2.0 breaking change — bare Engine no longer accepted by `pd.read_sql()` |

---

## 13. Common Errors & Fixes

### `'Engine' object has no attribute 'cursor'`
SQLAlchemy 2.0 breaking change.
```python
# Fix: pass explicit connection
with engine.connect() as connection:
    df = pd.read_sql(query, con=connection)
```

### `AccessDenied` on S3 ListObjects
IAM policy ARN references wrong bucket name.
```bash
aws s3 ls --profile healthbridge    # confirm exact bucket name
# Then update policy with corrected ARN
```

### `KeyError: 'year'` in Parquet write
`add_partition_columns()` not called before `wr.s3.to_parquet()`.

### Athena full table scan despite partition filter
Table not registered with partition metadata. Re-run `src/catalog.py`.

### Duplicate key violation on Supabase insert
```sql
TRUNCATE TABLE table_name RESTART IDENTITY CASCADE;
```

---

## 14. Week-by-Week Delivery Log

| Day | Task | Status |
|-----|------|--------|
| Day 1 | Project setup & architecture | Complete |
| Day 2 | Infrastructure provisioning | Complete |
| Day 3 | Data extraction | Complete |
| Day 4 | Data transformation | Complete |
| Day 5 | AWS Glue integration | Complete |
| Day 6 | Athena query layer | Complete |
| Day 7 | Data quality & optimisation | Complete |
| Day 8 | Documentation | Complete |
| Day 9 | Airflow DAG orchestration | Upcoming |
| Day 10 | Final delivery & handover | Upcoming |

---

*Built for a confidential healthcare diagnostics client — West Africa*
*Stack: Python · AWS S3 · AWS Glue · AWS Athena · Apache Airflow · PostgreSQL*