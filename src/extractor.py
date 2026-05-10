# src/extractor.py
import os
import boto3
import awswrangler as wr
from datetime import datetime
from loguru import logger
from src.db_connector import get_table_as_dataframe
from config.settings import (
    S3_BUCKET,
    S3_LANDING_PREFIX,
    AWS_REGION,
    AWS_PROFILE,
)

# Source tables to extract
SOURCE_TABLES = [
    "patient_table",
    "center_table",
    "appointment_table",
    "payment_table",
    "test_table",
    "test_result_table",
]


def get_s3_path(table_name: str, extraction_date: str) -> str:
    """
    Build the S3 landing path with date partitioning.
    e.g. s3://healthbridge-data-lake-olajide/landing/patients/extraction_date=2024-01-15/
    """
    return (
        f"s3://{S3_BUCKET}/{S3_LANDING_PREFIX}"
        f"{table_name}/extraction_date={extraction_date}/"
    )


def upload_to_landing(table_name: str, extraction_date: str) -> dict:
    """
    Extract one table from PostgreSQL and upload as CSV to S3 landing zone.
    Returns a summary dict with table name, row count, and S3 path.
    """
    boto_session = boto3.Session(profile_name=AWS_PROFILE, region_name=AWS_REGION)

    try:
        # Extract from PostgreSQL
        df = get_table_as_dataframe(table_name)

        if df.empty:
            logger.warning(f"{table_name} returned 0 rows — skipping upload.")
            return {"table": table_name, "rows": 0, "status": "skipped"}

        # Build S3 path
        s3_path = get_s3_path(table_name, extraction_date)
        file_path = f"{s3_path}{table_name}.csv"

        # Upload CSV to S3 landing zone
        wr.s3.to_csv(
            df=df,
            path=file_path,
            index=False,
            boto3_session=boto_session,
        )

        logger.success(f"Uploaded {table_name} → {file_path} ({len(df)} rows)")

        return {
            "table": table_name,
            "rows": len(df),
            "s3_path": file_path,
            "status": "success",
        }

    except Exception as e:
        logger.error(f"Failed to process {table_name}: {e}")
        return {"table": table_name, "rows": 0, "status": "failed", "error": str(e)}


def run_extraction() -> list[dict]:
    """
    Run extraction for all source tables.
    Returns a list of result summaries.
    """
    extraction_date = datetime.utcnow().strftime("%Y-%m-%d")
    logger.info(f"Starting extraction run for date: {extraction_date}")

    results = []
    for table in SOURCE_TABLES:
        result = upload_to_landing(table, extraction_date)
        results.append(result)

    # Print summary
    logger.info("=" * 50)
    logger.info("Extraction Summary")
    logger.info("=" * 50)
    for r in results:
        if r["status"] == "success":
            logger.success(f"  {r['table']:<25} {r['rows']:>6} rows → {r['s3_path']}")
        elif r["status"] == "skipped":
            logger.warning(f"  {r['table']:<25} skipped (empty table)")
        else:
            logger.error(f"  {r['table']:<25} FAILED — {r.get('error', '')}")

    return results


if __name__ == "__main__":
    run_extraction()
