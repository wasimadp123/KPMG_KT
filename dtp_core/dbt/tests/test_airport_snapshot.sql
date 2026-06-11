-- Test script for airport snapshot which also logs test results to our test_log table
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
    -- Test 1: Find duplicate IATA codes (excluding NULLs, current records only)
    unique_iata AS (
        SELECT IATA_Code, count(*) rec_count
        FROM DTP_DATAMART.FLIGHT.l2_airport_d
        WHERE IATA_Code IS NOT NULL AND DBT_VALID_TO IS NULL
        GROUP BY IATA_Code
        HAVING COUNT(*) > 1
    ),

    -- Test 2: Find duplicate ICAO codes (excluding NULLs, current records only)
    unique_icao AS (
        SELECT ICAO_Code, count(*) rec_count
        FROM DTP_DATAMART.FLIGHT.l2_airport_d
        WHERE ICAO_Code IS NOT NULL AND DBT_VALID_TO IS NULL
        GROUP BY ICAO_Code
        HAVING COUNT(*) > 1
    ),

    -- Test 3: Find rows where both IATA and ICAO codes are simultaneously null (current records only)
    both_codes_null AS (
        SELECT count(*) rec_count
        FROM DTP_DATAMART.FLIGHT.l2_airport_d
        WHERE IATA_Code IS NULL AND ICAO_Code IS NULL AND DBT_VALID_TO IS NULL
    ),

    -- Combine failures into descriptive rows
    failures AS (
        SELECT concat('L2_Airport_D has (', cast(sum(rec_count) AS string), ') records with duplicate IATA codes') AS failure_detail FROM unique_iata
        UNION ALL
        SELECT concat('L2_Airport_D has (', cast(sum(rec_count) AS string), ') records with duplicate ICAO codes') AS failure_detail FROM unique_icao
        UNION ALL
        SELECT concat('L2_Airport_D has (', cast(sum(rec_count) AS string), ') records with both IATA and ICAO codes null') AS failure_detail FROM both_codes_null WHERE rec_count > 0
    )

-- Insert summary result
SELECT
    UUID_STRING() AS uuid,
    'airport_snapshot' AS snapshot_name,
    'L2_Airport_D' AS table_name,
    'dimension' AS table_type,
    CASE WHEN COUNT(DISTINCT failure_detail) > 0 THEN 'fail' ELSE 'pass' END AS test_status,
    LISTAGG(DISTINCT failure_detail, ', ') AS failure_reason
FROM failures
WHERE EXISTS (SELECT 1 FROM failures);
