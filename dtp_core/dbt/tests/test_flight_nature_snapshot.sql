-- Test script for flight nature snapshot which also logs test results to our test_log table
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
    -- Test 1: Find duplicate flight natures (flight nature code+desc+subtype, current records only)
    unique_flight_nature AS (
        SELECT Flight_Nature_Code, Flight_Nature_Desc, SubType, count(*) rec_count
        FROM DTP_DATAMART.FLIGHT.flight_nature_d
        WHERE DBT_VALID_TO IS NULL
        GROUP BY Flight_Nature_Code, Flight_Nature_Desc, SubType
        HAVING COUNT(*) > 1
    ),

    -- Test 2: Find flight natures with any null components (current records only)
    null_flight_nature AS (
        SELECT count(*) rec_count
        FROM DTP_DATAMART.FLIGHT.flight_nature_d
        WHERE (Flight_Nature_Code IS NULL OR Flight_Nature_Desc IS NULL OR SubType IS NULL) AND DBT_VALID_TO IS NULL
    ),
 
    -- Combine failures into descriptive rows
    failures AS (
        SELECT concat('Flight_Nature_D has (' , cast(sum(rec_count) AS string) , ') records with duplicate flight natures') AS failure_detail FROM unique_flight_nature
        UNION ALL
        SELECT concat('Flight_Nature_D has (' , cast(sum(rec_count) AS string) , ') records with null flight nature components') AS failure_detail FROM null_flight_nature WHERE rec_count > 0
    )
 
-- Insert summary result
SELECT
    UUID_STRING() AS uuid,
    'flight_nature_snapshot' AS snapshot_name,
    'Flight_Nature_D' AS table_name,
    'dimension' AS table_type,
    CASE WHEN COUNT(DISTINCT failure_detail) > 0 THEN 'fail' ELSE 'pass' END AS test_status,
    LISTAGG(DISTINCT failure_detail, ', ') AS failure_reason
FROM failures
WHERE EXISTS (SELECT 1 FROM failures);


