-- Test script for gate snapshot which also logs test results to our test_log table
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
    -- Test 1: Find duplicate gate codes within the same airport (natural key violation, current records only)
    unique_gate_airport AS (
        SELECT Gate_Code, Airport, count(*) rec_count
        FROM DTP_DATAMART.FLIGHT.l4_gate_d
        WHERE DBT_VALID_TO IS NULL
        GROUP BY Gate_Code, Airport
        HAVING COUNT(*) > 1
    ),

    -- Test 2: Find null gate codes or airports (natural key components, current records only)
    null_gate_natural_key AS (
        SELECT count(*) rec_count
        FROM DTP_DATAMART.FLIGHT.l4_gate_d
        WHERE (Gate_Code IS NULL OR Airport IS NULL) AND DBT_VALID_TO IS NULL
    ),
 
    -- Combine failures into descriptive rows
    failures AS (
        SELECT concat('L4_Gate_D has (' , cast(sum(rec_count) AS string) , ') records with duplicate Gate_Code+Airport combinations') AS failure_detail FROM unique_gate_airport
        UNION ALL
        SELECT concat('L4_Gate_D has (' , cast(sum(rec_count) AS string) , ') records with null gate codes or airports') AS failure_detail FROM null_gate_natural_key WHERE rec_count > 0
    )
 
-- Insert summary result
SELECT
    UUID_STRING() AS uuid,
    'gate_snapshot' AS snapshot_name,
    'L4_Gate_D' AS table_name,
    'dimension' AS table_type,
    CASE WHEN COUNT(DISTINCT failure_detail) > 0 THEN 'fail' ELSE 'pass' END AS test_status,
    LISTAGG(DISTINCT failure_detail, ', ') AS failure_reason
FROM failures
WHERE EXISTS (SELECT 1 FROM failures);


