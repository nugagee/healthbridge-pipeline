# src/validator.py
import boto3
import pandas as pd
import awswrangler as wr
from loguru import logger
from datetime import datetime

from config.settings import (
    S3_BUCKET,
    S3_LANDING_PREFIX,
    S3_PROCESSED_PREFIX,
    AWS_PROFILE,
    AWS_REGION,
    ATHENA_OUTPUT,
)
from src.db_connector import get_engine
from src.schema import TABLE_SCHEMAS

GLUE_DATABASE = "healthbridge_catalog"


def get_boto_session() -> boto3.Session:
    return boto3.Session(
        profile_name=AWS_PROFILE,
        region_name=AWS_REGION,
    )


# ─────────────────────────────────────────────
# 1. Row count validation: PostgreSQL vs S3
# ─────────────────────────────────────────────


def get_postgres_row_count(table_name: str) -> int:
    """Get exact row count from PostgreSQL source."""
    engine = get_engine()
    try:
        with engine.connect() as conn:
            result = conn.execute(f"SELECT COUNT(*) FROM {table_name}")
            count = result.scalar()
            logger.info(f"  PostgreSQL [{table_name}]: {count:,} rows")
            return count
    finally:
        engine.dispose()


def get_s3_landing_row_count(
    table_name: str,
    extraction_date: str,
    boto_session: boto3.Session,
) -> int:
    """Count rows in the S3 landing CSV for a given extraction date."""
    path = (
        f"s3://{S3_BUCKET}/{S3_LANDING_PREFIX}"
        f"{table_name}/extraction_date={extraction_date}/"
        f"{table_name}.csv"
    )
    try:
        df = wr.s3.read_csv(path=path, boto3_session=boto_session)
        count = len(df)
        logger.info(f"  S3 landing  [{table_name}]: {count:,} rows")
        return count
    except Exception as e:
        logger.error(f"  Could not read landing CSV for {table_name}: {e}")
        return -1


def get_athena_row_count(
    table_name: str,
    boto_session: boto3.Session,
) -> int:
    """Count rows in the processed Parquet table via Athena."""
    try:
        df = wr.athena.read_sql_query(
            sql=f"SELECT COUNT(*) AS row_count FROM {table_name}",
            database=GLUE_DATABASE,
            s3_output=ATHENA_OUTPUT,
            boto3_session=boto_session,
            ctas_approach=False,
        )
        count = int(df["row_count"].iloc[0])
        logger.info(f"  Athena proc [{table_name}]: {count:,} rows")
        return count
    except Exception as e:
        logger.error(f"  Athena count failed for {table_name}: {e}")
        return -1


def validate_row_counts(extraction_date: str) -> list[dict]:
    """
    Compare row counts across all three layers for every table.
    Returns a list of validation results.
    """
    boto_session = get_boto_session()
    results = []

    logger.info("=" * 60)
    logger.info("Row Count Validation: PostgreSQL → Landing → Processed")
    logger.info("=" * 60)

    for table in TABLE_SCHEMAS.keys():
        logger.info(f"\nValidating: {table}")

        pg_count = get_postgres_row_count(table)
        landing_count = get_s3_landing_row_count(table, extraction_date, boto_session)
        athena_count = get_athena_row_count(table, boto_session)

        # Landing must exactly match PostgreSQL
        landing_match = landing_count == pg_count

        # Processed (Athena) must match landing: same row count after transform.
        # (Loose upper-bound checks hide stale Glue partitions, e.g. 60 vs 5,000 rows.)
        if athena_count < 0:
            processed_ok = False
        elif landing_count < 0:
            processed_ok = False
        else:
            processed_ok = athena_count == landing_count

        status = "PASS" if (landing_match and processed_ok) else "FAIL"

        result = {
            "table": table,
            "postgres_count": pg_count,
            "landing_count": landing_count,
            "processed_count": athena_count,
            "landing_match": landing_match,
            "processed_ok": processed_ok,
            "status": status,
        }
        results.append(result)

        if status == "PASS":
            logger.success(
                f"  PASS — PG:{pg_count:,} | "
                f"Landing:{landing_count:,} | "
                f"Processed:{athena_count:,}"
            )
        else:
            logger.error(
                f"  FAIL — PG:{pg_count:,} | "
                f"Landing:{landing_count:,} | "
                f"Processed:{athena_count:,}"
            )

    return results


# ─────────────────────────────────────────────
# 2. Null and duplicate checks
# ─────────────────────────────────────────────


def check_nulls_and_duplicates(
    table_name: str,
    boto_session: boto3.Session,
) -> dict:
    """
    Run null and duplicate checks against the processed Parquet
    table via Athena. Returns a summary dict.
    """
    pk_col = list(TABLE_SCHEMAS[table_name].keys())[0]

    # Null check on primary key
    null_sql = f"""
        SELECT COUNT(*) AS null_pk_count
        FROM {table_name}
        WHERE {pk_col} IS NULL
           OR CAST({pk_col} AS VARCHAR) = 'None'
           OR CAST({pk_col} AS VARCHAR) = ''
    """

    # Duplicate check on primary key
    dup_sql = f"""
        SELECT COUNT(*) AS duplicate_count
        FROM (
            SELECT {pk_col}, COUNT(*) AS cnt
            FROM {table_name}
            GROUP BY {pk_col}
            HAVING COUNT(*) > 1
        ) duplicates
    """

    # Null percentage per column
    columns = list(TABLE_SCHEMAS[table_name].keys())
    null_pct_parts = ", ".join(
        [
            f"ROUND(100.0 * SUM(CASE WHEN {c} IS NULL THEN 1 ELSE 0 END) "
            f"/ COUNT(*), 2) AS {c}_null_pct"
            for c in columns
            if c in [col for col in columns]
        ]
    )
    null_pct_sql = f"SELECT {null_pct_parts} FROM {table_name}"

    try:
        null_df = wr.athena.read_sql_query(
            sql=null_sql,
            database=GLUE_DATABASE,
            s3_output=ATHENA_OUTPUT,
            boto3_session=boto_session,
            ctas_approach=False,
        )
        dup_df = wr.athena.read_sql_query(
            sql=dup_sql,
            database=GLUE_DATABASE,
            s3_output=ATHENA_OUTPUT,
            boto3_session=boto_session,
            ctas_approach=False,
        )
        null_pct_df = wr.athena.read_sql_query(
            sql=null_pct_sql,
            database=GLUE_DATABASE,
            s3_output=ATHENA_OUTPUT,
            boto3_session=boto_session,
            ctas_approach=False,
        )

        null_pk_count = int(null_df["null_pk_count"].iloc[0])
        dup_count = int(dup_df["duplicate_count"].iloc[0])

        status = "PASS" if (null_pk_count == 0 and dup_count == 0) else "WARN"

        if status == "PASS":
            logger.success(
                f"  {table_name}: null PKs={null_pk_count} · " f"duplicates={dup_count}"
            )
        else:
            logger.warning(
                f"  {table_name}: null PKs={null_pk_count} · " f"duplicates={dup_count}"
            )

        # Log column-level null percentages
        for col in null_pct_df.columns:
            pct = null_pct_df[col].iloc[0]
            if pct and float(pct) > 0:
                logger.warning(f"    {col}: {pct}% nulls")

        return {
            "table": table_name,
            "null_pk_count": null_pk_count,
            "dup_count": dup_count,
            "null_pcts": null_pct_df.to_dict(orient="records"),
            "status": status,
        }

    except Exception as e:
        logger.error(f"  Quality check failed for {table_name}: {e}")
        return {
            "table": table_name,
            "status": "ERROR",
            "error": str(e),
        }


def run_quality_checks() -> list[dict]:
    """Run null and duplicate checks across all tables."""
    boto_session = get_boto_session()
    results = []

    logger.info("=" * 60)
    logger.info("Null & Duplicate Quality Checks — Processed Layer")
    logger.info("=" * 60)

    for table in TABLE_SCHEMAS.keys():
        logger.info(f"\nChecking: {table}")
        result = check_nulls_and_duplicates(table, boto_session)
        results.append(result)

    return results
