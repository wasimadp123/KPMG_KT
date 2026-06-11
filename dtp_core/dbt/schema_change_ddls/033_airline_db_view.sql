drop  view if exists DTP_SEMANTIC.FLIGHT_LOAD.AIRLINE_DB_UNION_V; 


CREATE OR REPLACE VIEW DTP_SEMANTIC.FLIGHT_LOAD.AIRLINE_DB_V(
  "DNATA NAME",
  "AIRLINE ICAO",
  "DATE",
  "UPLIFTED PAX",
  "DISCHARGED PAX",
  "TRANSIT PAX",
  "TOTAL PAX",
  "UPLIFTED CARGO",
  "DISCHARGED CARGO",
  "TOTAL CARGO",
  COUNTRY,
  REGION,
  "AIRLINE NAME",
  TERMINAL,
  AIRPORT,
  "YEAR",
  "LAST UPDATED TIMESTAMP",
  ID
) COPY GRANTS AS
WITH base AS (
  SELECT
    TRIM(COALESCE(t."AIRPORT"::VARCHAR, '')) AS airport_raw,
    DATE_TRUNC('month', t."ACTUAL DATETIME"::TIMESTAMP_NTZ) AS dt_month,
    EXTRACT(YEAR FROM t."ACTUAL DATETIME"::TIMESTAMP_NTZ)::NUMBER(4, 0) AS yr,
    'Unknown' AS dnata_name,
    TRIM(COALESCE(t."AIRLINE_ICAO"::VARCHAR, '')) AS airline_icao,
    TRIM(COALESCE(t."AIRLINE NAME"::VARCHAR, '')) AS airline_name,
    REGEXP_REPLACE(
      UPPER(TRIM(COALESCE(t."AIRLINE COUNTRY"::VARCHAR, 'UNKNOWN'))),
      '[^ -~]',
      ''
    ) AS country_final,
    CASE
      WHEN TRIM(UPPER(COALESCE(t."AIRPORT"::VARCHAR, ''))) = 'DXB'
        THEN COALESCE(t."TERMINAL"::VARCHAR, '')
      WHEN TRIM(UPPER(COALESCE(t."AIRPORT"::VARCHAR, ''))) = 'DWC'
        THEN '0'
      ELSE COALESCE(t."TERMINAL"::VARCHAR, '')
    END AS terminal_val,
    CASE
      WHEN TRIM(UPPER(COALESCE(t."DIRECTION"::VARCHAR, ''))) = 'D'
        THEN COALESCE(t."TOTALPAX_FINAL"::NUMBER, t."TOTAL PAX"::NUMBER, 0)
      ELSE 0
    END AS uplifted_pax_row,
    CASE
      WHEN TRIM(UPPER(COALESCE(t."DIRECTION"::VARCHAR, ''))) = 'A'
        THEN COALESCE(t."TOTALPAX_FINAL"::NUMBER, t."TOTAL PAX"::NUMBER, 0)
      ELSE 0
    END AS discharged_pax_row,
    0::NUMBER(38, 0) AS uplifted_cargo_row,
    0::NUMBER(38, 0) AS discharged_cargo_row,
    CASE
      WHEN TRIM(UPPER(COALESCE(t."AIRPORT"::VARCHAR, ''))) = 'DXB'
        THEN COALESCE(t."TRANSIT PAX"::NUMBER, 0)
      WHEN TRIM(UPPER(COALESCE(t."AIRPORT"::VARCHAR, ''))) = 'DWC'
        THEN 0::NUMBER
      ELSE COALESCE(t."TRANSIT PAX"::NUMBER, 0)
    END AS transit_pax_row,
    COALESCE(t."TOTALPAX_FINAL"::NUMBER, t."TOTAL PAX"::NUMBER, 0) AS total_pax_row
  FROM DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_DASHBOARD_V t
  WHERE t."ACTUAL DATETIME" IS NOT NULL
    AND t."NATURE" LIKE 'P%'
),
step1 AS (
  SELECT
    b.airport_raw,
    b.dt_month,
    b.yr,
    b.dnata_name,
    b.airline_icao,
    b.airline_name,
    b.country_final,
    b.terminal_val,
    b.uplifted_pax_row,
    b.discharged_pax_row,
    b.uplifted_cargo_row,
    b.discharged_cargo_row,
    b.transit_pax_row,
    b.total_pax_row,
    r."2018 REGION" AS region_2018
  FROM base b
  LEFT JOIN DTP_STAGING.TRAFFIC.REGION_LOOKUP r
    ON b.country_final = r.COUNTRY
),
flight_load_agg AS (
  SELECT
    s.dnata_name AS "DNATA NAME",
    s.airline_icao AS "AIRLINE ICAO",
    s.dt_month AS "DATE",
    SUM(s.uplifted_pax_row) AS "UPLIFTED PAX",
    SUM(s.discharged_pax_row) AS "DISCHARGED PAX",
    SUM(s.transit_pax_row) AS "TRANSIT PAX",
    SUM(s.total_pax_row) AS "TOTAL PAX",
    SUM(s.uplifted_cargo_row) AS "UPLIFTED CARGO",
    SUM(s.discharged_cargo_row) AS "DISCHARGED CARGO",
    SUM(s.uplifted_cargo_row + s.discharged_cargo_row) AS "TOTAL CARGO",
    COALESCE(NULLIF(TRIM(s.country_final), ''), 'UNKNOWN') AS "COUNTRY",
    s.region_2018 AS "REGION",
    s.airline_name AS "AIRLINE NAME",
    s.terminal_val AS "TERMINAL",
    s.airport_raw AS "AIRPORT",
    s.yr AS "YEAR"
  FROM step1 s
  GROUP BY
    s.dnata_name,
    s.airline_icao,
    s.dt_month,
    s.country_final,
    s.region_2018,
    s.airline_name,
    s.terminal_val,
    s.airport_raw,
    s.yr
)
SELECT
  fl.*,
  CAST(NULL AS TIMESTAMP_NTZ) AS "LAST UPDATED TIMESTAMP",
  CAST(NULL AS NUMBER) AS "ID"
FROM flight_load_agg fl
WHERE fl."YEAR" >= 2025
UNION ALL
SELECT *
FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.TRAFFIC.AIRLINEDB
WHERE YEAR <= 2024;

GRANT SELECT ON VIEW DTP_SEMANTIC.FLIGHT_LOAD.AIRLINE_DB_V TO ROLE ROLE_BT_DATA_CHAMPION;

GRANT SELECT ON VIEW DTP_SEMANTIC.FLIGHT_LOAD.AIRLINE_DB_V TO ROLE ROLE_FORECASTING_ANALYST;