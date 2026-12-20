-- Reporting queries over the Gold Delta tables (Spark SQL dialect; views are registered by src/reporting/run_reports.py).
-- Each block starts with "-- name: <id>" and ends with a semicolon.

-- name: encounters_by_month_class
SELECT year_month, encounter_class, COUNT(*) AS encounters, COUNT(DISTINCT patient_id) AS patients
FROM fact_encounter
GROUP BY year_month, encounter_class
ORDER BY year_month, encounter_class;

-- name: patients_by_age_group_gender
SELECT age_group, gender, COUNT(*) AS patients, SUM(CASE WHEN is_deceased THEN 1 ELSE 0 END) AS deceased
FROM dim_patient
GROUP BY age_group, gender
ORDER BY age_group, gender;

-- name: top_observation_types
SELECT description, units, COUNT(*) AS observations, COUNT(value_numeric) AS numeric_values,
       ROUND(AVG(value_numeric), 2) AS avg_value, ROUND(MIN(value_numeric), 2) AS min_value, ROUND(MAX(value_numeric), 2) AS max_value
FROM fact_observation
GROUP BY description, units
ORDER BY observations DESC
LIMIT 15;

-- name: medication_status_summary
SELECT CASE WHEN is_active THEN 'active (no stop date)' ELSE 'stopped' END AS status,
       COUNT(*) AS medication_records, ROUND(SUM(totalcost), 2) AS total_cost
FROM fact_medication
GROUP BY is_active
ORDER BY status;

-- name: provider_workload_top10
SELECT p.provider_name, p.speciality, p.organization_name, COUNT(*) AS encounters
FROM fact_encounter e JOIN dim_provider p ON e.provider_id = p.provider_id
GROUP BY p.provider_name, p.speciality, p.organization_name
ORDER BY encounters DESC
LIMIT 10;

-- name: data_quality_summary
-- Latest silver-layer log row per entity (run logs live in control/pipeline_run_logs).
SELECT entity, rows_in AS total_rows, rows_accepted AS accepted_rows, rows_rejected AS rejected_rows,
       rows_superseded AS superseded_rows, rows_out AS silver_rows
FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY entity ORDER BY logged_at DESC) AS rn
      FROM pipeline_run_logs WHERE layer = 'silver' AND status = 'SUCCESS')
WHERE rn = 1
ORDER BY entity;

-- name: rejects_by_reason
SELECT entity, reject_reason, COUNT(*) AS rows
FROM quarantine_all
GROUP BY entity, reject_reason
ORDER BY entity, rows DESC;
