# scripts/validate_catalog.py
import boto3
import awswrangler as wr
from loguru import logger
from config.settings import AWS_PROFILE, AWS_REGION
from src.schema import TABLE_SCHEMAS

GLUE_DATABASE = "healthbridge_catalog"


def validate_catalog():
    boto_session = boto3.Session(
        profile_name=AWS_PROFILE,
        region_name=AWS_REGION,
    )

    logger.info(f"Validating Glue catalog: {GLUE_DATABASE}")
    logger.info("=" * 55)

    for table in TABLE_SCHEMAS.keys():
        try:
            # Read schema from Glue
            df_schema = wr.catalog.get_table_types(
                database=GLUE_DATABASE,
                table=table,
                boto3_session=boto_session,
            )

            # Read partitions from Glue
            partitions = wr.catalog.get_parquet_partitions(
                database=GLUE_DATABASE,
                table=table,
                boto3_session=boto_session,
            )

            logger.success(f"  {table}")
            logger.info(f"    Columns    : {list(df_schema.keys())}")
            logger.info(f"    Partitions : {len(partitions)} partition(s) found")

        except Exception as e:
            logger.error(f"  {table} — validation failed: {e}")

    logger.info("=" * 55)
    logger.info("Validation complete.")


if __name__ == "__main__":
    validate_catalog()
