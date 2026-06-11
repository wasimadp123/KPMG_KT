-- Test script for city snapshot which also logs test results to our test_log table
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
    -- Test 1: Find duplicate city codes (current records only)
    unique_city_code AS (
        SELECT City_Code, count(*) rec_count
        FROM DTP_DATAMART.FLIGHT.l1_city_d
        WHERE DBT_VALID_TO IS NULL
        GROUP BY City_Code
        HAVING COUNT(*) > 1
    ),

    -- Test 2: Find null city codes (current records only)
    null_city_code AS (
        SELECT count(*) rec_count
        FROM DTP_DATAMART.FLIGHT.l1_city_d
        WHERE City_Code IS NULL AND DBT_VALID_TO IS NULL
    ),
 
    -- Combine failures into descriptive rows
    failures AS (
        SELECT concat('L1_City_D has (' , cast(sum(rec_count) AS string) , ') records with duplicate city codes') AS failure_detail FROM unique_city_code
        UNION ALL
        SELECT concat('L1_City_D has (' , cast(sum(rec_count) AS string) , ') records with null city codes') AS failure_detail FROM null_city_code WHERE rec_count > 0
    )
 
-- Insert summary result
SELECT
    UUID_STRING() AS uuid,
    'city_snapshot' AS snapshot_name,
    'L1_City_D' AS table_name,
    'dimension' AS table_type,
    CASE WHEN COUNT(DISTINCT failure_detail) > 0 THEN 'fail' ELSE 'pass' END AS test_status,
    LISTAGG(DISTINCT failure_detail, ', ') AS failure_reason
FROM failures
WHERE EXISTS (SELECT 1 FROM failures);


