# scripts/athena_queries.py
"""
Prebuilt analytical queries for HealthBridge Diagnostics.
Each function runs a query and returns a DataFrame.
"""
from src.athena import run_query
from loguru import logger


# ─────────────────────────────────────────────────────────────
# 1. Daily diagnostic volume
# ─────────────────────────────────────────────────────────────
def query_daily_diagnostic_volume() -> None:
    sql = """
        SELECT
            DATE(appointment_date)      AS appointment_day,
            COUNT(appointment_id)       AS total_appointments,
            COUNT(DISTINCT patient_id)  AS unique_patients,
            COUNT(DISTINCT center_id)   AS centers_active
        FROM appointment_table
        WHERE status = 'completed'
        GROUP BY DATE(appointment_date)
        ORDER BY appointment_day DESC
        LIMIT 30
    """
    df = run_query(sql, "Daily diagnostic volume (last 30 days)")
    logger.info(f"\n{df.to_string(index=False)}")
    return df


# ─────────────────────────────────────────────────────────────
# 2. Top-performing test categories
# ─────────────────────────────────────────────────────────────
def query_top_test_categories() -> None:
    sql = """
        SELECT
            t.test_name,
            COUNT(tr.result_id)              AS total_tests,
            COUNT(DISTINCT a.patient_id)     AS unique_patients,
            SUM(CASE WHEN tr.result_status = 'completed' THEN 1 ELSE 0 END) AS completed,
            SUM(CASE WHEN tr.result_status = 'pending'   THEN 1 ELSE 0 END) AS pending
        FROM test_result_table tr
        JOIN test_table t ON tr.test_id = t.test_id
        JOIN appointment_table a ON tr.appointment_id = a.appointment_id
        GROUP BY t.test_name
        ORDER BY total_tests DESC
        LIMIT 10
    """
    df = run_query(sql, "Top 10 test categories by volume")
    logger.info(f"\n{df.to_string(index=False)}")
    return df


# ─────────────────────────────────────────────────────────────
# 3. Revenue by diagnostic center
# ─────────────────────────────────────────────────────────────
def query_revenue_by_center() -> None:
    # payment_table has no appointment_id — attribute each patient's payments to one
    # representative center derived from their appointments (MIN(center_id)).
    sql = """
        SELECT
            pc.center_id,
            c.center_name,
            c.city,
            c.state                         AS region,
            COUNT(p.payment_id)             AS total_transactions,
            ROUND(SUM(p.amount), 2)       AS total_revenue,
            ROUND(AVG(p.amount), 2)        AS avg_bill_amount,
            SUM(CASE WHEN p.payment_status = 'paid'
                THEN 1 ELSE 0 END)         AS paid_count,
            SUM(CASE WHEN p.payment_status = 'pending'
                THEN 1 ELSE 0 END)          AS pending_count
        FROM payment_table p
        INNER JOIN (
            SELECT patient_id, MIN(center_id) AS center_id
            FROM appointment_table
            GROUP BY patient_id
        ) pc ON p.patient_id = pc.patient_id
        INNER JOIN center_table c ON pc.center_id = c.center_id
        GROUP BY pc.center_id, c.center_name, c.city, c.state
        ORDER BY total_revenue DESC
    """
    df = run_query(sql, "Revenue by diagnostic center")
    logger.info(f"\n{df.to_string(index=False)}")
    return df


# ─────────────────────────────────────────────────────────────
# 4. Patient visit trends (monthly)
# ─────────────────────────────────────────────────────────────
def query_patient_visit_trends() -> None:
    sql = """
        SELECT
            year,
            month,
            COUNT(appointment_id)       AS total_visits,
            COUNT(DISTINCT patient_id)  AS unique_patients,
            SUM(CASE WHEN status = 'completed'  THEN 1 ELSE 0 END) AS completed,
            SUM(CASE WHEN status = 'cancelled'  THEN 1 ELSE 0 END) AS cancelled,
            SUM(CASE WHEN status = 'no_show'    THEN 1 ELSE 0 END) AS no_shows
        FROM appointment_table
        GROUP BY year, month
        ORDER BY year DESC, month DESC
    """
    df = run_query(sql, "Monthly patient visit trends")
    logger.info(f"\n{df.to_string(index=False)}")
    return df


# ─────────────────────────────────────────────────────────────
# 5. Partition filter validation (performance test)
# ─────────────────────────────────────────────────────────────
def query_partition_filter_test(year: str, month: str) -> None:
    """
    Demonstrates partition pruning — Athena scans only the
    specified year/month partition rather than the full table.
    """
    sql = f"""
        SELECT
            COUNT(*)            AS row_count,
            MIN(test_date)      AS earliest_result,
            MAX(test_date)      AS latest_result
        FROM test_result_table
        WHERE year  = '{year}'
          AND month = '{month}'
    """
    df = run_query(
        sql, f"Partition filter test — test_result_table year={year} month={month}"
    )
    logger.info(f"\n{df.to_string(index=False)}")
    return df


# ─────────────────────────────────────────────────────────────
# 6. Insurance claim analysis
# ─────────────────────────────────────────────────────────────
def query_insurance_claims() -> None:
    sql = """
        SELECT
            payment_method,
            payment_status,
            COUNT(payment_id)       AS total_records,
            ROUND(SUM(amount), 2)   AS total_amount,
            ROUND(AVG(amount), 2)   AS avg_amount
        FROM payment_table
        GROUP BY payment_method, payment_status
        ORDER BY payment_method, total_amount DESC
    """
    df = run_query(sql, "Payments by method and status")
    logger.info(f"\n{df.to_string(index=False)}")
    return df


# ─────────────────────────────────────────────────────────────
# Run all queries
# ─────────────────────────────────────────────────────────────
def run_all_queries():
    from datetime import datetime

    logger.info("=" * 60)
    logger.info("HealthBridge Analytics Query Suite")
    logger.info("=" * 60)

    query_daily_diagnostic_volume()
    query_top_test_categories()
    query_revenue_by_center()
    query_patient_visit_trends()

    # Partition test — adjust year/month to match your data
    current_year = str(datetime.utcnow().year)
    current_month = str(datetime.utcnow().month).zfill(2)
    query_partition_filter_test(current_year, current_month)

    query_insurance_claims()

    logger.info("=" * 60)
    logger.info("All queries complete.")


if __name__ == "__main__":
    run_all_queries()
