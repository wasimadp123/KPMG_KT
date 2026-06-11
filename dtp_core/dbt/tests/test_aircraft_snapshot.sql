-- Test script for aircraft snapshot which also logs test results to our test_log table
-- Note: run in snowflake, not dbt

INSERT INTO DTP_STAGING.ODMP.TEST_LOG (
    uuid,
    snapshot_name,
    table_name,
    table_type,
    test_status,
    failure_reason
)
WITH
    -- Test 1: Find duplicate registration numbers (current records only)
    unique_registration AS (
        SELECT Registration, count(*) AS rec_count
        FROM DTP_DATAMART.FLIGHT.aircraft_d
        WHERE DBT_VALID_TO IS NULL
        GROUP BY Registration
        HAVING COUNT(*) > 1
    ),

    -- Test 2: Find rows where registration number is null (current records only)
    null_registration AS (
        SELECT count(*) AS rec_count
        FROM DTP_DATAMART.FLIGHT.aircraft_d
        WHERE Registration IS NULL AND DBT_VALID_TO IS NULL
    ),

    -- Combine failures into descriptive rows
    failures AS (
        SELECT concat('Aircraft_D has (' , cast(sum(rec_count) AS string) ,') records with duplicate Registrations') AS failure_detail FROM unique_registration
        UNION ALL
        SELECT concat('Aircraft_D has (' , cast(sum(rec_count) AS string) ,') records with Null registration number') AS failure_detail FROM null_registration WHERE rec_count > 0
    )

-- Insert summary result
SELECT
    UUID_STRING() AS uuid,
    'aircraft_snapshot' AS snapshot_name,
    'Aircraft_D' AS table_name,
    'dimension' AS table_type,
    CASE WHEN COUNT(DISTINCT failure_detail) > 0 THEN 'fail' ELSE 'pass' END AS test_status,
    LISTAGG(DISTINCT failure_detail, ', ') AS failure_reason
FROM failures
WHERE EXISTS (SELECT 1 FROM failures);

