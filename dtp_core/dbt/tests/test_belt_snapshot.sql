-- Test script for belt snapshot which also logs test results to our test_log table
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
    -- Test 1: Find duplicate belt name + terminal combinations (composite natural key, current records only)
    unique_belt_terminal AS (
        SELECT Belt_Name, Terminal, count(*) rec_count
        FROM DTP_DATAMART.FLIGHT.l4_belt_d
        WHERE DBT_VALID_TO IS NULL
        GROUP BY Belt_Name, Terminal
        HAVING COUNT(*) > 1
    ),

    -- Test 2: Find null values in composite natural key (Belt_Name + Terminal, current records only)
    null_natural_key AS (
        SELECT count(*) rec_count
        FROM DTP_DATAMART.FLIGHT.l4_belt_d
        WHERE (Belt_Name IS NULL OR Terminal IS NULL) AND DBT_VALID_TO IS NULL
    ),
 
    -- Combine failures into descriptive rows
    failures AS (
        SELECT concat('L4_Belt_D has (' , cast(sum(rec_count) AS string) , ') records with duplicate belt name + terminal combinations') AS failure_detail FROM unique_belt_terminal
        UNION ALL
        SELECT concat('L4_Belt_D has (' , cast(sum(rec_count) AS string) , ') records with null values in natural key (Belt_Name or Terminal)') AS failure_detail FROM null_natural_key WHERE rec_count > 0
    )
 
-- Insert summary result
SELECT
    UUID_STRING() AS uuid,
    'belt_snapshot' AS snapshot_name,
    'L4_Belt_D' AS table_name,
    'dimension' AS table_type,
    CASE WHEN COUNT(DISTINCT failure_detail) > 0 THEN 'fail' ELSE 'pass' END AS test_status,
    LISTAGG(DISTINCT failure_detail, ', ') AS failure_reason
FROM failures
WHERE EXISTS (SELECT 1 FROM failures);


