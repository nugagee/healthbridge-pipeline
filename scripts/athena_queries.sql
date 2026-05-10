-- scripts/athena_queries.sql
-- HealthBridge Diagnostics — Athena analytical query library
-- Database: healthbridge_catalog
-- Glue tables mirror extractor/transformer names (e.g. test_result_table, not lab_results).

-- ────────────────────────────────────────────
-- 1. Daily diagnostic volume
-- ────────────────────────────────────────────
SELECT
    DATE(appointment_date)      AS appointment_day,
    COUNT(appointment_id)       AS total_appointments,
    COUNT(DISTINCT patient_id)  AS unique_patients,
    COUNT(DISTINCT center_id)   AS centers_active
FROM appointment_table
WHERE status = 'completed'
GROUP BY DATE(appointment_date)
ORDER BY appointment_day DESC
LIMIT 30;


-- ────────────────────────────────────────────
-- 2. Top test categories by volume
-- ────────────────────────────────────────────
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
LIMIT 10;


-- ────────────────────────────────────────────
-- 3. Revenue by diagnostic center
-- payment_table has no appointment_id — one center per patient from appointments.
-- ────────────────────────────────────────────
SELECT
    pc.center_id,
    c.center_name,
    c.city,
    c.state                         AS region,
    COUNT(p.payment_id)             AS total_transactions,
    ROUND(SUM(p.amount), 2)         AS total_revenue,
    ROUND(AVG(p.amount), 2)          AS avg_bill_amount,
    SUM(CASE WHEN p.payment_status = 'paid' THEN 1 ELSE 0 END)     AS paid_count,
    SUM(CASE WHEN p.payment_status = 'pending' THEN 1 ELSE 0 END) AS pending_count
FROM payment_table p
INNER JOIN (
    SELECT patient_id, MIN(center_id) AS center_id
    FROM appointment_table
    GROUP BY patient_id
) pc ON p.patient_id = pc.patient_id
INNER JOIN center_table c ON pc.center_id = c.center_id
GROUP BY pc.center_id, c.center_name, c.city, c.state
ORDER BY total_revenue DESC;


-- ────────────────────────────────────────────
-- 4. Monthly patient visit trends
-- ────────────────────────────────────────────
SELECT
    year, month,
    COUNT(appointment_id)       AS total_visits,
    COUNT(DISTINCT patient_id)  AS unique_patients,
    SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) AS completed,
    SUM(CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END) AS cancelled
FROM appointment_table
GROUP BY year, month
ORDER BY year DESC, month DESC;


-- ────────────────────────────────────────────
-- 5. Partition filter test (performance validation)
-- ────────────────────────────────────────────
SELECT
    COUNT(*)            AS row_count,
    MIN(test_date)      AS earliest_result,
    MAX(test_date)      AS latest_result
FROM test_result_table
WHERE year  = '2026'
  AND month = '01';


-- ────────────────────────────────────────────
-- 6. Payments by method and status
-- ────────────────────────────────────────────
SELECT
    payment_method,
    payment_status,
    COUNT(payment_id)       AS total_records,
    ROUND(SUM(amount), 2)   AS total_amount,
    ROUND(AVG(amount), 2)    AS avg_amount
FROM payment_table
GROUP BY payment_method, payment_status
ORDER BY payment_method, total_amount DESC;
