# scripts/run_pipeline.py
from datetime import datetime
from loguru import logger

from src.extractor import run_extraction
from src.transformer import run_transformation
from src.catalog import run_catalog_registration
from src.validator import validate_row_counts, run_quality_checks


def run_pipeline():
    start_time = datetime.utcnow()
    extraction_date = start_time.strftime("%Y-%m-%d")

    logger.info("=" * 60)
    logger.info("HealthBridge Data Pipeline — Full Run")
    logger.info(f"Extraction date : {extraction_date}")
    logger.info(f"Start time      : {start_time.strftime('%H:%M:%S UTC')}")
    logger.info("=" * 60)

    # ── Step 1: Extract ──────────────────────────────────────
    logger.info("\n▶ STEP 1: Extraction (PostgreSQL → S3 Landing)")
    extract_results = run_extraction()
    extract_failures = [r for r in extract_results if r["status"] != "success"]
    if extract_failures:
        logger.error(f"  {len(extract_failures)} extraction(s) failed — aborting.")
        return

    # ── Step 2: Transform ────────────────────────────────────
    logger.info("\n▶ STEP 2: Transformation (Landing CSV → Processed Parquet)")
    transform_results = run_transformation(extraction_date)
    transform_failures = [r for r in transform_results if r["status"] != "success"]
    if transform_failures:
        logger.error(
            f"  {len(transform_failures)} transformation(s) failed — aborting."
        )
        return

    # ── Step 3: Catalog ──────────────────────────────────────
    logger.info("\n▶ STEP 3: Glue Catalog Registration")
    catalog_results = run_catalog_registration()
    catalog_failures = [r for r in catalog_results if r["status"] != "success"]
    if catalog_failures:
        logger.warning(f"  {len(catalog_failures)} catalog registration(s) failed.")

    # ── Step 4: Row count validation ─────────────────────────
    logger.info("\n▶ STEP 4: Row Count Validation (PG → Landing → Processed)")
    count_results = validate_row_counts(extraction_date)
    count_failures = [r for r in count_results if r["status"] == "FAIL"]

    # ── Step 5: Quality checks ───────────────────────────────
    logger.info("\n▶ STEP 5: Null & Duplicate Quality Checks")
    quality_results = run_quality_checks()
    quality_warnings = [r for r in quality_results if r["status"] in ("WARN", "ERROR")]

    # ── Final report ─────────────────────────────────────────
    end_time = datetime.utcnow()
    duration = (end_time - start_time).seconds

    logger.info("\n" + "=" * 60)
    logger.info("Pipeline Run — Final Report")
    logger.info("=" * 60)
    logger.info(f"  Duration         : {duration}s")
    logger.info(f"  Tables extracted : {len(extract_results)}")
    logger.info(f"  Tables transformed: {len(transform_results)}")
    logger.info(f"  Catalog failures : {len(catalog_failures)}")
    logger.info(f"  Count mismatches : {len(count_failures)}")
    logger.info(f"  Quality warnings : {len(quality_warnings)}")

    if count_failures:
        logger.error("\n  Row count mismatches:")
        for r in count_failures:
            logger.error(
                f"    {r['table']}: "
                f"PG={r['postgres_count']:,} | "
                f"Landing={r['landing_count']:,} | "
                f"Processed={r['processed_count']:,}"
            )

    if quality_warnings:
        logger.warning("\n  Quality warnings:")
        for r in quality_warnings:
            logger.warning(
                f"    {r['table']}: "
                f"null PKs={r.get('null_pk_count', '?')} · "
                f"duplicates={r.get('dup_count', '?')}"
            )

    overall = (
        "SUCCESS"
        if not count_failures and not quality_warnings and not catalog_failures
        else "COMPLETED WITH WARNINGS"
    )
    logger.info(f"\n  Overall status   : {overall}")
    logger.info("=" * 60)


if __name__ == "__main__":
    run_pipeline()
