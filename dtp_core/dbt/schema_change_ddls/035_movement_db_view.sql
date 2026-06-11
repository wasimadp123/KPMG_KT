DROP VIEW IF EXISTS DTP_SEMANTIC.FLIGHT_LOAD.MOVEMENT_DB_UNION_V; 

CREATE OR REPLACE VIEW DTP_SEMANTIC.FLIGHT_LOAD.MOVEMENT_DB_V(
  DIRECTION,
  "DATE",
  "AIRLINE IATA",
  "AIRLINE ICAO",
  "AIRLINE NAME",
  "AIRCRAFT ICAO",
  "AIRCRAFT CATEGORY",
  APC,
  TERMINAL,
  "NATURE TYPE",
  AIRPORT,
  MOVEMENTS,
  "CAPA SEATS",
  "ACL SEATS",
  "LDM SEATS",
  "SEATS FINAL",
  "TOTAL PAX",
  "LAST UPDATED TIMESTAMP",
  ID
) COPY GRANTS AS
WITH aircraft_lookup_dedup AS (
  SELECT
    TRIM(COALESCE(a.ICAO::VARCHAR, '')) AS ac_icao,
    a.DESCRIPTION AS aircraft_category,
    a.APC AS apc
  FROM DTP_STAGING.TRAFFIC.AIRCRAFT_LOOKUP a
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY TRIM(COALESCE(a.ICAO::VARCHAR, ''))
    ORDER BY COALESCE(a.ID, 0) DESC
  ) = 1
),
nature_lookup AS (
  SELECT
    TRIM(COALESCE(n."NATURE CODE"::VARCHAR, '')) AS nature_code,
    TRIM(COALESCE(n.TYPE::VARCHAR, '')) AS nature_type
  FROM DTP_STAGING.TRAFFIC.UFIS_NATURE_CODES n
),
step1 AS (
  SELECT
    DATE_TRUNC('day', t."ACTUAL DATETIME"::TIMESTAMP_NTZ) AS dt_day,
    TRIM(COALESCE(t."DIRECTION"::VARCHAR, '')) AS direction,
    TRIM(COALESCE(t."NATURE"::VARCHAR, '')) AS nature_code,
    TRIM(COALESCE(t."AIRCRAFT_ICAO"::VARCHAR, '')) AS aircraft_icao,
    TRIM(COALESCE(t."AIRLINE_IATA"::VARCHAR, '')) AS airline_iata,
    TRIM(COALESCE(t."AIRLINE_ICAO"::VARCHAR, '')) AS airline_icao,
    TRIM(COALESCE(t."AIRLINE NAME"::VARCHAR, '')) AS airline_name,
    TRIM(COALESCE(t."AIRPORT"::VARCHAR, '')) AS airport,
    COALESCE(a.aircraft_category, 'UNKNOWN') AS aircraft_category,
    a.apc AS apc,
    CASE
      WHEN UPPER(TRIM(t."AIRPORT"::VARCHAR)) = 'DWC'
        THEN CASE WHEN LEFT(TRIM(t."NATURE"::VARCHAR), 1) = 'P' THEN 1 ELSE 0 END
      ELSE t."TERMINAL"
    END AS terminal_val,
    COALESCE(NULLIF(n.nature_type, ''), 'UNKNOWN') AS nature_type,
    1 AS movement_row,
    COALESCE(t."CAPA SEATS"::NUMBER, 0) AS capa_seats_row,
    COALESCE(t."ACL_SEATS"::NUMBER, 0) AS acl_seats_row,
    COALESCE(t."NOOF SEATS"::NUMBER, 0) AS ldm_seats_row,
    COALESCE(t."SEATS_FINAL"::NUMBER, 0) AS seats_final_row,
    COALESCE(t."TOTALPAX_FINAL"::NUMBER, t."TOTAL PAX"::NUMBER, 0) AS total_pax_row
  FROM DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_DASHBOARD_V t
  LEFT JOIN aircraft_lookup_dedup a
    ON TRIM(COALESCE(t."AIRCRAFT_ICAO"::VARCHAR, '')) = a.ac_icao
  LEFT JOIN nature_lookup n
    ON TRIM(COALESCE(t."NATURE"::VARCHAR, '')) = n.nature_code
  WHERE t."ACTUAL DATETIME" IS NOT NULL
),
flight_load_agg AS (
  SELECT
    s.direction AS "DIRECTION",
    s.dt_day AS "DATE",
    s.airline_iata AS "AIRLINE IATA",
    s.airline_icao AS "AIRLINE ICAO",
    s.airline_name AS "AIRLINE NAME",
    s.aircraft_icao AS "AIRCRAFT ICAO",
    s.aircraft_category AS "AIRCRAFT CATEGORY",
    s.apc AS "APC",
    s.terminal_val AS "TERMINAL",
    s.nature_type AS "NATURE TYPE",
    s.airport AS "AIRPORT",
    COUNT(s.movement_row) AS "MOVEMENTS",
    SUM(s.capa_seats_row) AS "CAPA SEATS",
    SUM(s.acl_seats_row) AS "ACL SEATS",
    SUM(s.ldm_seats_row) AS "LDM SEATS",
    SUM(s.seats_final_row) AS "SEATS FINAL",
    SUM(s.total_pax_row) AS "TOTAL PAX"
  FROM step1 s
  GROUP BY
    s.direction,
    s.dt_day,
    s.airline_iata,
    s.airline_icao,
    s.airline_name,
    s.aircraft_icao,
    s.aircraft_category,
    s.apc,
    s.terminal_val,
    s.nature_type,
    s.airport
)
SELECT
  mag."DIRECTION",
  mag."DATE",
  mag."AIRLINE IATA",
  mag."AIRLINE ICAO",
  mag."AIRLINE NAME",
  mag."AIRCRAFT ICAO",
  CASE
    WHEN UPPER(mag."AIRCRAFT CATEGORY") IN ('UNKNOWN', 'UNKNOWN ') THEN 'Unknown'
    WHEN UPPER(mag."AIRCRAFT CATEGORY") = 'GYROCOPTER' THEN 'Gyrocopter'
    WHEN UPPER(mag."AIRCRAFT CATEGORY") IN ('LANDPLANE', 'LANDPLANE', 'LANDPLANE ') THEN 'Landplane'
    WHEN UPPER(mag."AIRCRAFT CATEGORY") = 'HELICOPTER' THEN 'Helicopter'
    WHEN UPPER(mag."AIRCRAFT CATEGORY") = 'AIRSHOW FLIGHTS' THEN 'Airshow Flights'
    ELSE mag."AIRCRAFT CATEGORY"
  END AS "AIRCRAFT CATEGORY",
  mag."APC",
  mag."TERMINAL",
  mag."NATURE TYPE",
  mag."AIRPORT",
  mag."MOVEMENTS",
  mag."CAPA SEATS",
  mag."ACL SEATS",
  mag."LDM SEATS",
  mag."SEATS FINAL",
  mag."TOTAL PAX",
  CAST(NULL AS TIMESTAMP_NTZ) AS "LAST UPDATED TIMESTAMP",
  CAST(NULL AS NUMBER) AS "ID"
FROM flight_load_agg mag
WHERE YEAR(mag."DATE") >= 2025
UNION ALL
SELECT
  h."DIRECTION",
  h."DATE",
  h."AIRLINE IATA",
  h."AIRLINE ICAO",
  h."AIRLINE NAME",
  h."AIRCRAFT ICAO",
  CASE
    WHEN UPPER(h."AIRCRAFT CATEGORY") IN ('UNKNOWN', 'UNKNOWN ') THEN 'Unknown'
    WHEN UPPER(h."AIRCRAFT CATEGORY") = 'GYROCOPTER' THEN 'Gyrocopter'
    WHEN UPPER(h."AIRCRAFT CATEGORY") IN ('LANDPLANE', 'LANDPLANE', 'LANDPLANE ') THEN 'Landplane'
    WHEN UPPER(h."AIRCRAFT CATEGORY") = 'HELICOPTER' THEN 'Helicopter'
    WHEN UPPER(h."AIRCRAFT CATEGORY") = 'AIRSHOW FLIGHTS' THEN 'Airshow Flights'
    ELSE h."AIRCRAFT CATEGORY"
  END AS "AIRCRAFT CATEGORY",
  h."APC",
  h."TERMINAL",
  h."NATURE TYPE",
  h."AIRPORT",
  h."MOVEMENTS",
  h."CAPA SEATS",
  h."ACL SEATS",
  h."LDM SEATS",
  h."SEATS FINAL",
  h."TOTAL PAX",
  h."LAST UPDATED TIMESTAMP",
  h."ID"
FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.TRAFFIC.MOVEMENTSDB h
WHERE YEAR(h."DATE") <= 2024;



GRANT SELECT ON VIEW DTP_SEMANTIC.FLIGHT_LOAD.MOVEMENT_DB_V TO ROLE ROLE_BT_DATA_CHAMPION;

GRANT SELECT ON VIEW DTP_SEMANTIC.FLIGHT_LOAD.MOVEMENT_DB_V TO ROLE ROLE_FORECASTING_ANALYST;