-- Test script for terminal snapshot which also logs test results to our test_log table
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
    -- Test 1: Find duplicate terminal code + airport combinations (composite natural key, current records only)
    unique_terminal_code_airport AS (
        SELECT Terminal_Code, Airport, count(*) rec_count
        FROM DTP_DATAMART.FLIGHT.l3_terminal_d
        WHERE DBT_VALID_TO IS NULL
        GROUP BY Terminal_Code, Airport
        HAVING COUNT(*) > 1
    ),

    -- Test 2: Find null values in composite natural key (Terminal_Code + Airport, current records only)
    null_natural_key AS (
        SELECT count(*) rec_count
        FROM DTP_DATAMART.FLIGHT.l3_terminal_d
        WHERE (Terminal_Code IS NULL OR Airport IS NULL) AND DBT_VALID_TO IS NULL
    ),
 
    -- Combine failures into descriptive rows
    failures AS (
        SELECT concat('L3_Terminal_D has (' , cast(sum(rec_count) AS string) , ') records with duplicate terminal code + airport combinations') AS failure_detail FROM unique_terminal_code_airport
        UNION ALL
        SELECT concat('L3_Terminal_D has (' , cast(sum(rec_count) AS string) , ') records with null values in natural key (Terminal_Code or Airport)') AS failure_detail FROM null_natural_key WHERE rec_count > 0
    )
 
-- Insert summary result
SELECT
    UUID_STRING() AS uuid,
    'terminal_snapshot' AS snapshot_name,
    'L3_Terminal_D' AS table_name,
    'dimension' AS table_type,
    CASE WHEN COUNT(DISTINCT failure_detail) > 0 THEN 'fail' ELSE 'pass' END AS test_status,
    LISTAGG(DISTINCT failure_detail, ', ') AS failure_reason
FROM failures
WHERE EXISTS (SELECT 1 FROM failures);


