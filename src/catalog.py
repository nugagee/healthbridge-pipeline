# src/catalog.py
import boto3
import awswrangler as wr
from loguru import logger

from config.settings import (
    S3_BUCKET,
    S3_PROCESSED_PREFIX,
    AWS_REGION,
    AWS_PROFILE,
    GLUE_STORE_MODE,
)
from src.schema import TABLE_SCHEMAS

GLUE_DATABASE = "healthbridge_catalog"


def get_boto_session() -> boto3.Session:
    return boto3.Session(
        profile_name=AWS_PROFILE,
        region_name=AWS_REGION,
    )


def register_table(table_name: str, boto_session: boto3.Session) -> dict:
    """
    Read Parquet metadata from S3 processed zone and register
    the table in the Glue Data Catalog.
    """
    s3_path = f"s3://{S3_BUCKET}/{S3_PROCESSED_PREFIX}{table_name}/"

    logger.info(f"Registering: {table_name} → {s3_path}")

    try:
        # store_parquet_metadata infers schema from Parquet files
        # and writes the table definition to Glue
        if GLUE_STORE_MODE == "append":
            logger.debug(
                "  GLUE_STORE_MODE=append (no partition delete). "
                "If counts look wrong, drop the table in Glue once or use overwrite + glue:BatchDeletePartition."
            )
        columns_types, partitions_types, partitions_values = (
            wr.s3.store_parquet_metadata(
                path=s3_path,
                database=GLUE_DATABASE,
                table=table_name,
                dataset=True,
                mode=GLUE_STORE_MODE,
                boto3_session=boto_session,
            )
        )

        logger.success(f"  Registered: {table_name}")
        logger.info(f"  Columns    : {list(columns_types.keys())}")
        logger.info(f"  Partitions : {list(partitions_types.keys())}")
        logger.info(f"  Partition values found: {len(partitions_values)}")

        return {
            "table": table_name,
            "status": "success",
            "columns": columns_types,
            "partitions": partitions_types,
            "partition_values": partitions_values,
        }

    except Exception as e:
        logger.error(f"  Failed to register {table_name}: {e}")
        return {
            "table": table_name,
            "status": "failed",
            "error": str(e),
        }


def run_catalog_registration() -> list[dict]:
    """Register all processed tables into the Glue Data Catalog."""
    boto_session = get_boto_session()
    tables = list(TABLE_SCHEMAS.keys())
    results = []

    logger.info(f"Starting Glue catalog registration for {len(tables)} tables")
    logger.info(f"Database: {GLUE_DATABASE}")
    logger.info(f"Region: {AWS_REGION} · store_parquet_metadata mode: {GLUE_STORE_MODE}")
    logger.info("=" * 55)

    for table in tables:
        result = register_table(table, boto_session)
        results.append(result)

    # Summary
    logger.info("=" * 55)
    logger.info("Catalog Registration Summary")
    logger.info("=" * 55)

    for r in results:
        if r["status"] == "success":
            col_count = len(r.get("columns", {}))
            part_count = len(r.get("partitions", {}))
            logger.success(
                f"  {r['table']:<25} "
                f"{col_count} columns · "
                f"{part_count} partition keys"
            )
        else:
            logger.error(f"  {r['table']:<25} FAILED — {r.get('error', '')}")

    return results


if __name__ == "__main__":
    run_catalog_registration()
