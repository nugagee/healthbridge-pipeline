# src/transformer.py
import boto3
import pandas as pd
import awswrangler as wr
from datetime import datetime
from loguru import logger
from typing import Optional

from config.settings import (
    S3_BUCKET,
    S3_LANDING_PREFIX,
    S3_PROCESSED_PREFIX,
    S3_PROCESSED_WRITE_MODE,
    AWS_REGION,
    AWS_PROFILE,
)
from src.schema import TABLE_SCHEMAS, PARTITION_COLUMNS


# ─────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────


def get_boto_session() -> boto3.Session:
    return boto3.Session(
        profile_name=AWS_PROFILE,
        region_name=AWS_REGION,
    )


def _landing_prefix(table_name: str) -> str:
    return f"s3://{S3_BUCKET}/{S3_LANDING_PREFIX}{table_name}/"


def get_latest_extraction_date(
    table_name: str, boto_session: boto3.Session
) -> Optional[str]:
    """
    Find the latest available extraction_date partition for a table.
    Looks for S3 prefixes like: .../<table>/extraction_date=YYYY-MM-DD/
    """
    base = _landing_prefix(table_name)
    try:
        dirs = wr.s3.list_directories(path=base, boto3_session=boto_session)
    except Exception as e:
        logger.warning(f"Could not list landing directories for {table_name}: {e}")
        return None

    dates = []
    for d in dirs or []:
        marker = "extraction_date="
        if marker not in d:
            continue
        part = d.split(marker, 1)[1].strip("/").split("/", 1)[0]
        try:
            datetime.strptime(part, "%Y-%m-%d")
        except ValueError:
            continue
        dates.append(part)

    return max(dates) if dates else None


def read_csv_from_landing(
    table_name: str,
    extraction_date: str,
    boto_session: boto3.Session,
) -> pd.DataFrame:
    """Read the raw CSV from the S3 landing zone."""
    path = (
        f"s3://{S3_BUCKET}/{S3_LANDING_PREFIX}"
        f"{table_name}/extraction_date={extraction_date}/"
        f"{table_name}.csv"
    )
    logger.info(f"Reading from landing: {path}")
    df = wr.s3.read_csv(path=path, boto3_session=boto_session)
    logger.info(f"  Loaded {len(df)} rows, {len(df.columns)} columns")
    return df


# ─────────────────────────────────────────────
# Cleaning
# ─────────────────────────────────────────────


def remove_duplicates(df: pd.DataFrame, table_name: str) -> pd.DataFrame:
    before = len(df)
    df = df.drop_duplicates()
    removed = before - len(df)
    if removed:
        logger.warning(f"  Removed {removed} duplicate rows from {table_name}")
    return df


def cast_columns(df: pd.DataFrame, table_name: str) -> pd.DataFrame:
    """Cast columns to the types defined in TABLE_SCHEMAS."""
    schema = TABLE_SCHEMAS.get(table_name, {})
    for col, dtype in schema.items():
        if col not in df.columns:
            logger.warning(
                f"  Column '{col}' not found in {table_name} — skipping cast"
            )
            continue
        try:
            if dtype == "datetime":
                df[col] = pd.to_datetime(df[col], errors="coerce")
            elif dtype == "float":
                df[col] = pd.to_numeric(df[col], errors="coerce")
            elif dtype == "bool":
                df[col] = df[col].map(
                    {
                        "true": True,
                        "false": False,
                        "1": True,
                        "0": False,
                        True: True,
                        False: False,
                    }
                )
            elif dtype == "str":
                df[col] = df[col].astype(str).str.strip()
                df[col] = df[col].replace({"nan": None, "None": None, "": None})
        except Exception as e:
            logger.warning(f"  Could not cast {col} to {dtype}: {e}")
    return df


def handle_nulls(df: pd.DataFrame, table_name: str) -> pd.DataFrame:
    """Log null counts per column. Drop rows only where primary key is null."""
    null_counts = df.isnull().sum()
    null_cols = null_counts[null_counts > 0]
    if not null_cols.empty:
        logger.warning(f"  Null counts in {table_name}:")
        for col, count in null_cols.items():
            logger.warning(f"    {col}: {count} nulls")

    # Drop rows where the first column (assumed primary key) is null
    pk = df.columns[0]
    before = len(df)
    df = df.dropna(subset=[pk])
    dropped = before - len(df)
    if dropped:
        logger.warning(f"  Dropped {dropped} rows with null primary key ({pk})")
    return df


def add_partition_columns(
    df: pd.DataFrame, table_name: str, fallback_date: str
) -> pd.DataFrame:
    """Add year and month partition columns derived from the table's date column."""
    date_col = PARTITION_COLUMNS.get(table_name)

    if date_col and date_col in df.columns:
        df["year"] = (
            pd.to_datetime(df[date_col], errors="coerce")
            .dt.year.astype("Int64")
            .astype(str)
        )
        df["month"] = (
            pd.to_datetime(df[date_col], errors="coerce")
            .dt.month.astype("Int64")
            .astype(str)
            .str.zfill(2)
        )
    else:
        # No date column — fall back to extraction date
        dt = datetime.strptime(fallback_date, "%Y-%m-%d")
        df["year"] = str(dt.year)
        df["month"] = str(dt.month).zfill(2)

    logger.info(
        f"  Partition columns added — year/month from: {date_col or 'extraction_date'}"
    )
    return df


def clean_dataframe(
    df: pd.DataFrame, table_name: str, extraction_date: str
) -> pd.DataFrame:
    """Run the full cleaning pipeline on a DataFrame."""
    logger.info(f"Cleaning {table_name}...")
    df = remove_duplicates(df, table_name)
    df = cast_columns(df, table_name)
    df = handle_nulls(df, table_name)
    df = add_partition_columns(df, table_name, extraction_date)
    logger.success(f"  Cleaned {table_name}: {len(df)} rows remaining")
    return df


# ─────────────────────────────────────────────
# Write to processed zone
# ─────────────────────────────────────────────


def write_parquet_to_processed(
    df: pd.DataFrame,
    table_name: str,
    boto_session: boto3.Session,
) -> str:
    """Write cleaned DataFrame as partitioned Parquet to the processed zone."""
    s3_path = f"s3://{S3_BUCKET}/{S3_PROCESSED_PREFIX}{table_name}/"

    if S3_PROCESSED_WRITE_MODE == "overwrite_partitions":
        logger.debug(
            "  S3 write mode overwrite_partitions requires s3:DeleteObject on processed/* "
            "(otherwise set S3_PROCESSED_WRITE_MODE=append)."
        )

    wr.s3.to_parquet(
        df=df,
        path=s3_path,
        dataset=True,  # enables partitioning
        partition_cols=["year", "month"],  # Hive-style partitions
        mode=S3_PROCESSED_WRITE_MODE,
        boto3_session=boto_session,
        sanitize_columns=True,  # normalises column names for Glue/Athena
    )

    logger.success(f"  Written to: {s3_path}")
    return s3_path


# ─────────────────────────────────────────────
# Main run
# ─────────────────────────────────────────────


def transform_table(table_name: str, extraction_date: str) -> dict:
    """Full transformation for a single table: read → clean → write Parquet."""
    boto_session = get_boto_session()
    try:
        # If you run transformation on a day you didn't extract, fall back to the
        # latest available extraction_date partition for that table.
        if not extraction_date:
            extraction_date = get_latest_extraction_date(table_name, boto_session)
            if not extraction_date:
                raise FileNotFoundError(
                    f"No extraction_date partitions found under {_landing_prefix(table_name)}"
                )

        df = read_csv_from_landing(table_name, extraction_date, boto_session)
        df = clean_dataframe(df, table_name, extraction_date)
        s3_path = write_parquet_to_processed(df, table_name, boto_session)

        return {
            "table": table_name,
            "rows": len(df),
            "s3_path": s3_path,
            "status": "success",
        }
    except Exception as e:
        # Common case: extractor ran on a different date than today's UTC date.
        if "No files Found on:" in str(e) and extraction_date:
            latest = get_latest_extraction_date(table_name, boto_session)
            if latest and latest != extraction_date:
                logger.warning(
                    f"{table_name}: no files for {extraction_date}; retrying latest available: {latest}"
                )
                try:
                    df = read_csv_from_landing(table_name, latest, boto_session)
                    df = clean_dataframe(df, table_name, latest)
                    s3_path = write_parquet_to_processed(df, table_name, boto_session)
                    return {
                        "table": table_name,
                        "rows": len(df),
                        "s3_path": s3_path,
                        "status": "success",
                    }
                except Exception as e2:
                    e = e2

        logger.error(f"Transformation failed for {table_name}: {e}")
        return {
            "table": table_name,
            "rows": 0,
            "status": "failed",
            "error": str(e),
        }


def write_parquet_optimised(
    df: pd.DataFrame,
    table_name: str,
    boto_session: boto3.Session,
) -> str:
    """
    Write Parquet with optimised file sizes.
    Targets ~128MB per file — the optimal size for Athena reads.
    Uses Snappy compression for the best speed/size balance.
    """
    s3_path = f"s3://{S3_BUCKET}/{S3_PROCESSED_PREFIX}{table_name}/"

    # Estimate rows per 128MB based on DataFrame memory usage
    mem_bytes = df.memory_usage(deep=True).sum()
    rows = len(df)
    target_bytes = 128 * 1024 * 1024  # 128 MB

    if mem_bytes > 0:
        rows_per_file = max(10_000, int((target_bytes / mem_bytes) * rows))
    else:
        rows_per_file = 500_000

    logger.info(
        f"  Writing {table_name}: {rows:,} rows · "
        f"~{mem_bytes / 1024 / 1024:.1f}MB in memory · "
        f"{rows_per_file:,} rows/file target"
    )

    wr.s3.to_parquet(
        df=df,
        path=s3_path,
        dataset=True,
        partition_cols=["year", "month"],
        mode="overwrite_partitions",
        compression="snappy",  # best speed/size balance
        max_rows_by_file=rows_per_file,  # controls output file size
        boto3_session=boto_session,
        sanitize_columns=True,
    )

    logger.success(f"  Optimised Parquet written → {s3_path}")
    return s3_path


def run_transformation(extraction_date: Optional[str] = None) -> list[dict]:
    """Run transformation for all tables."""
    # If extraction_date is not provided, each table will automatically fall back
    # to the latest available extraction_date partition in S3.

    logger.info(f"Starting transformation run for: {extraction_date}")

    tables = list(TABLE_SCHEMAS.keys())
    results = []

    for table in tables:
        result = transform_table(table, extraction_date)
        results.append(result)

    # Summary
    logger.info("=" * 55)
    logger.info("Transformation Summary")
    logger.info("=" * 55)
    for r in results:
        if r["status"] == "success":
            logger.success(f"  {r['table']:<25} {r['rows']:>6} rows → {r['s3_path']}")
        else:
            logger.error(f"  {r['table']:<25} FAILED — {r.get('error', '')}")

    return results


if __name__ == "__main__":
    run_transformation()
