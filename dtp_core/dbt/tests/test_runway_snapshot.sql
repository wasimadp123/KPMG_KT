-- Test script for runway snapshot which also logs test results to our test_log table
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
    -- Test 1: Find duplicate runway name + airport combinations (composite natural key, current records only)
    unique_runway_name_airport AS (
        SELECT Runway_Name, Airport, count(*) rec_count
        FROM DTP_DATAMART.FLIGHT.l3_runway_d
        WHERE DBT_VALID_TO IS NULL
        GROUP BY Runway_Name, Airport
        HAVING COUNT(*) > 1
    ),

    -- Test 2: Find null values in composite natural key (Runway_Name + Airport, current records only)
    null_natural_key AS (
        SELECT count(*) rec_count
        FROM DTP_DATAMART.FLIGHT.l3_runway_d
        WHERE (Runway_Name IS NULL OR Airport IS NULL) AND DBT_VALID_TO IS NULL
    ),
 
    -- Combine failures into descriptive rows
    failures AS (
        SELECT concat('L3_Runway_D has (' , cast(sum(rec_count) AS string) , ') records with duplicate Runway_Name + Airport combinations') AS failure_detail FROM unique_runway_name_airport
        UNION ALL
        SELECT concat('L3_Runway_D has (' , cast(sum(rec_count) AS string) , ') records with null values in natural key (Runway_Name or Airport)') AS failure_detail FROM null_natural_key WHERE rec_count > 0
    )
 
-- Insert summary result
SELECT
    UUID_STRING() AS uuid,
    'runway_snapshot' AS snapshot_name,
    'L3_Runway_D' AS table_name,
    'dimension' AS table_type,
    CASE WHEN COUNT(DISTINCT failure_detail) > 0 THEN 'fail' ELSE 'pass' END AS test_status,
    LISTAGG(DISTINCT failure_detail, ', ') AS failure_reason
FROM failures
WHERE EXISTS (SELECT 1 FROM failures);


