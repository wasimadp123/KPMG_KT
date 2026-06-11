-- Test script for aircraft types snapshot which also logs test results to our test_log table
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
    -- Test 1: Find duplicate ACT3+ACT5 combinations (current records only)
    duplicate_combinations AS (
        SELECT 
            CONCAT(COALESCE(ACT3, 'NULL'), '|', COALESCE(ACT5, 'NULL')) AS natural_key,
            COUNT(*) AS rec_count
        FROM DTP_DATAMART.FLIGHT.aircraft_type_d
        WHERE DBT_VALID_TO IS NULL
        GROUP BY CONCAT(COALESCE(ACT3, 'NULL'), '|', COALESCE(ACT5, 'NULL'))
        HAVING COUNT(*) > 1
    ),
 
    -- Test 2: Find rows where both ACT3 and ACT5 codes are simultaneously null (current records only)
    both_codes_null AS (
        SELECT COUNT(*) AS rec_count
        FROM DTP_DATAMART.FLIGHT.aircraft_type_d
        WHERE ACT3 IS NULL AND ACT5 IS NULL AND DBT_VALID_TO IS NULL
    ),
 
    -- Combine failures into descriptive rows
    failures AS (
        SELECT CONCAT('Aircraft_Type_D has (', CAST(SUM(rec_count) AS STRING), ') records with duplicate ACT3+ACT5 combinations') AS failure_detail FROM duplicate_combinations
        UNION ALL
        SELECT CONCAT('Aircraft_Type_D has (', CAST(SUM(rec_count) AS STRING), ') records with both ACT3 and ACT5 codes null') AS failure_detail FROM both_codes_null WHERE rec_count > 0
    )
 
-- Insert summary result
SELECT
    UUID_STRING() AS uuid,
    'aircraft_types_snapshot' AS snapshot_name,
    'Aircraft_Type_D' AS table_name,
    'dimension' AS table_type,
    CASE WHEN COUNT(DISTINCT failure_detail) > 0 THEN 'fail' ELSE 'pass' END AS test_status,
    LISTAGG(DISTINCT failure_detail, ', ') AS failure_reason
FROM failures
WHERE EXISTS (SELECT 1 FROM failures); 