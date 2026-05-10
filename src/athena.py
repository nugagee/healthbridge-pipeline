# src/athena.py
import boto3
import awswrangler as wr
import pandas as pd
from loguru import logger
from config.settings import AWS_PROFILE, AWS_REGION, ATHENA_OUTPUT

GLUE_DATABASE = "healthbridge_catalog"


def get_boto_session() -> boto3.Session:
    return boto3.Session(
        profile_name=AWS_PROFILE,
        region_name=AWS_REGION,
    )


def run_query(sql: str, description: str = "") -> pd.DataFrame:
    """
    Execute a SQL query against Athena and return results as a DataFrame.
    Logs query description, row count, and column names.
    """
    boto_session = get_boto_session()

    if description:
        logger.info(f"Running: {description}")
    logger.info(f"SQL: {sql.strip()}")

    try:
        df = wr.athena.read_sql_query(
            sql=sql,
            database=GLUE_DATABASE,
            s3_output=ATHENA_OUTPUT,
            boto3_session=boto_session,
            ctas_approach=False,  # standard query, not CTAS
        )
        logger.success(f"  Returned {len(df)} rows · columns: {list(df.columns)}")
        return df

    except Exception as e:
        logger.error(f"  Query failed: {e}")
        raise
