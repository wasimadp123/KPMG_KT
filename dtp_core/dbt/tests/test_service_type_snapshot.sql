-- Test script for service type dimension which also logs test results to our test_log table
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
    -- Test 1: Find duplicate service type code + airport combinations (current records only)
    unique_service_type_airport AS (
        SELECT Service_Type_Code, Airport, count(*) rec_count
        FROM DTP_DATAMART.FLIGHT.service_type_d
        GROUP BY Service_Type_Code, Airport
        HAVING COUNT(*) > 1
    ),

    -- Test 2: Find null service type codes (current records only)
    null_service_type_code AS (
        SELECT count(*) rec_count
        FROM DTP_DATAMART.FLIGHT.service_type_d
        WHERE Service_Type_Code IS NULL
    ),

    -- Test 3: Find null airports (current records only)
    null_airport AS (
        SELECT count(*) rec_count
        FROM DTP_DATAMART.FLIGHT.service_type_d
        WHERE Airport IS NULL
    ),
 
    -- Combine failures into descriptive rows
    failures AS (
        SELECT concat('Service_Type_D has (', cast(sum(rec_count) AS string), ') records with duplicate Service_Type_Code + Airport combinations') AS failure_detail 
        FROM unique_service_type_airport
        WHERE EXISTS (SELECT 1 FROM unique_service_type_airport)
        
        UNION ALL
        
        SELECT concat('Service_Type_D has (', cast(rec_count AS string), ') records with null Service_Type_Code') AS failure_detail 
        FROM null_service_type_code 
        WHERE rec_count > 0
        
        UNION ALL
        
        SELECT concat('Service_Type_D has (', cast(rec_count AS string), ') records with null Airport') AS failure_detail 
        FROM null_airport 
        WHERE rec_count > 0
    )
 
-- Insert summary result
SELECT
    UUID_STRING() AS uuid,
    'service_type_d' AS snapshot_name,
    'Service_Type_D' AS table_name,
    'dimension' AS table_type,
    CASE WHEN COUNT(DISTINCT failure_detail) > 0 THEN 'fail' ELSE 'pass' END AS test_status,
    LISTAGG(DISTINCT failure_detail, ', ') AS failure_reason
FROM failures
WHERE EXISTS (SELECT 1 FROM failures);

