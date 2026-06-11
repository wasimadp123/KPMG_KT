DROP VIEW IF EXISTS DTP_SEMANTIC.FLIGHT_LOAD.DESTINATION_DB_UNION_V; 

CREATE OR REPLACE VIEW DTP_SEMANTIC.FLIGHT_LOAD.DESTINATION_DB_V(
  AIRPORT,
  CITY,
  "COUNTRY CODE",
  COUNTRY,
  "DESTINATION IATA",
  "DISCHARGED PAX",
  "DISCHARGED CARGO",
  "DNATA NAME",
  ID,
  "LAST UPDATED TIMESTAMP",
  "MONTH",
  REGION,
  "TOTAL CARGO",
  "TOTAL PAX",
  "TRANSIT PAX",
  "UPLIFTED CARGO",
  "UPLIFTED PAX",
  "YEAR"
) COPY GRANTS AS
WITH base AS (
  SELECT
    DATE_TRUNC('month', t."ACTUAL DATETIME"::TIMESTAMP_NTZ) AS month_dt,
    EXTRACT(YEAR FROM t."ACTUAL DATETIME"::TIMESTAMP_NTZ)::NUMBER(4, 0) AS yr,
    TRIM(COALESCE(t."AIRPORT"::VARCHAR, '')) AS airport,
    'Unknown' AS dnata_name,
    CASE
      WHEN LEFT(UPPER(TRIM(COALESCE(t."DIRECTION"::VARCHAR, ''))), 1) = 'A'
        THEN TRIM(COALESCE(t."ORIGIN_IATA"::VARCHAR, ''))
      ELSE TRIM(COALESCE(t."DESTINATION_IATA"::VARCHAR, ''))
    END AS destination_iata,
    CASE
      WHEN LEFT(UPPER(TRIM(COALESCE(t."DIRECTION"::VARCHAR, ''))), 1) = 'D'
        THEN COALESCE(t."TOTALPAX_FINAL"::NUMBER, t."TOTAL PAX"::NUMBER, 0)
      ELSE 0
    END AS uplifted_pax_row,
    CASE
      WHEN LEFT(UPPER(TRIM(COALESCE(t."DIRECTION"::VARCHAR, ''))), 1) = 'A'
        THEN COALESCE(t."TOTALPAX_FINAL"::NUMBER, t."TOTAL PAX"::NUMBER, 0)
      ELSE 0
    END AS discharged_pax_row,
    COALESCE(t."TOTALPAX_FINAL"::NUMBER, t."TOTAL PAX"::NUMBER, 0) AS total_pax_row,
    CASE
      WHEN UPPER(TRIM(COALESCE(t."AIRPORT"::VARCHAR, ''))) = 'DXB'
        THEN COALESCE(t."TRANSIT PAX"::NUMBER, 0)
      WHEN UPPER(TRIM(COALESCE(t."AIRPORT"::VARCHAR, ''))) = 'DWC'
        THEN 0::NUMBER
      ELSE COALESCE(t."TRANSIT PAX"::NUMBER, 0)
    END AS transit_pax_row,
    0::NUMBER(38, 0) AS uplifted_cargo_row,
    0::NUMBER(38, 0) AS discharged_cargo_row,
    REGEXP_REPLACE(
      UPPER(TRIM(COALESCE(t."COUNTRY"::VARCHAR, 'UNKNOWN'))),
      '[^ -~]',
      ''
    ) AS country_norm,
    TRIM(COALESCE(t."CITY"::VARCHAR, '')) AS city,
    TRIM(COALESCE(t."REGION"::VARCHAR, '')) AS region_raw
  FROM DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_DASHBOARD_V t
  WHERE t."ACTUAL DATETIME" IS NOT NULL
    AND t."NATURE" LIKE 'P%'
),
step1 AS (
  SELECT
    b.month_dt,
    b.yr,
    b.airport,
    b.dnata_name,
    b.destination_iata,
    b.uplifted_pax_row,
    b.discharged_pax_row,
    b.total_pax_row,
    b.transit_pax_row,
    b.uplifted_cargo_row,
    b.discharged_cargo_row,
    COALESCE(NULLIF(TRIM(b.city), ''), 'UNKNOWN') AS city_final,
    COALESCE(NULLIF(TRIM(b.country_norm), ''), 'UNKNOWN') AS country_final,
    COALESCE(NULLIF(TRIM(r."2018 REGION"), ''), NULLIF(TRIM(b.region_raw), ''), 'UNKNOWN') AS region_final,
    COALESCE(NULLIF(TRIM(c."COUNTRYCODE"), ''), 'UNKNOWN') AS country_code_final
  FROM base b
  LEFT JOIN DTP_STAGING.TRAFFIC.REGION_LOOKUP r
    ON b.country_norm = r.COUNTRY
  LEFT JOIN DTP_STAGING.TRAFFIC.COUNTRY_CODE_LOOKUP c
    ON b.country_norm = UPPER(TRIM(COALESCE(c.COUNTRY::VARCHAR, '')))
),
flight_load_agg AS (
  SELECT
    s.dnata_name AS "DNATA NAME",
    s.destination_iata AS "DESTINATION IATA",
    s.month_dt AS "MONTH",
    SUM(s.uplifted_pax_row) AS "UPLIFTED PAX",
    SUM(s.discharged_pax_row) AS "DISCHARGED PAX",
    SUM(s.transit_pax_row) AS "TRANSIT PAX",
    SUM(s.total_pax_row) AS "TOTAL PAX",
    SUM(s.uplifted_cargo_row) AS "UPLIFTED CARGO",
    SUM(s.discharged_cargo_row) AS "DISCHARGED CARGO",
    SUM(s.uplifted_cargo_row + s.discharged_cargo_row) AS "TOTAL CARGO",
    s.city_final AS "CITY",
    s.country_final AS "COUNTRY",
    s.region_final AS "REGION",
    s.airport AS "AIRPORT",
    s.yr AS "YEAR",
    s.country_code_final AS "COUNTRY CODE"
  FROM step1 s
  GROUP BY
    s.dnata_name,
    s.destination_iata,
    s.month_dt,
    s.city_final,
    s.country_final,
    s.region_final,
    s.airport,
    s.yr,
    s.country_code_final
)
SELECT
  fl."AIRPORT",
  fl."CITY",
  fl."COUNTRY CODE",
  fl."COUNTRY",
  fl."DESTINATION IATA",
  fl."DISCHARGED PAX",
  fl."DISCHARGED CARGO",
  fl."DNATA NAME",
  CAST(NULL AS NUMBER) AS "ID",
  CAST(NULL AS TIMESTAMP_NTZ) AS "LAST UPDATED TIMESTAMP",
  fl."MONTH",
  fl."REGION",
  fl."TOTAL CARGO",
  fl."TOTAL PAX",
  fl."TRANSIT PAX",
  fl."UPLIFTED CARGO",
  fl."UPLIFTED PAX",
  fl."YEAR"
FROM flight_load_agg fl
WHERE fl."YEAR" >= 2025
UNION ALL
SELECT
  "AIRPORT",
  "CITY",
  "COUNTRY CODE",
  "COUNTRY",
  "DESTINATION IATA",
  "DISCHARGED  PAX",
  "DISCHARGED CARGO",
  "DNATA NAME",
  "ID",
  "LAST UPDATED TIMESTAMP",
  "MONTH",
  "REGION",
  "TOTAL CARGO",
  "TOTAL PAX",
  "TRANSIT PAX",
  "UPLIFTED CARGO",
  "UPLIFTED PAX",
  "YEAR"
FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.TRAFFIC.DESTINATIONDB
WHERE YEAR <= 2024;

GRANT SELECT ON VIEW DTP_SEMANTIC.FLIGHT_LOAD.DESTINATION_DB_V TO ROLE ROLE_BT_DATA_CHAMPION;

GRANT SELECT ON VIEW DTP_SEMANTIC.FLIGHT_LOAD.DESTINATION_DB_V TO ROLE ROLE_FORECASTING_ANALYST;
