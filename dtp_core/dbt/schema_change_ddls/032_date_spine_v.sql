create or replace view DTP_SEMANTIC.CORPORATE_KPI.DATE_SPINE(
	CALENDAR_DATE,
	CALENDAR_YEAR,
	CALENDAR_QUARTER,
	CALENDAR_MONTH,
	MONTH_NAME,
	DAY_OF_MONTH,
	DAY_OF_WEEK,
	DAY_NAME,
	IS_WEEKEND,
	WEEK_OF_YEAR,
	SEASON_KEY,
	SEASON_CODE,
	SEASON,
	SEASON_YEAR_NUM
) as
WITH bounds AS (
 SELECT
  COALESCE(MIN(s.season_start::DATE), DATE '2000-01-01') AS start_date,
  GREATEST(
   COALESCE(MAX(s.season_end::DATE), CURRENT_DATE()),
   CURRENT_DATE()
  ) AS end_date
 FROM DTP_DATAMART.ACL.SEASON_D s
 WHERE s.dbt_valid_to IS NULL
),
spine AS (
 SELECT DATEADD(DAY, SEQ4(), b.start_date) AS calendar_date
 FROM TABLE(GENERATOR(ROWCOUNT => 25000)) g
 CROSS JOIN bounds b
 WHERE calendar_date <= b.end_date
),
seasons AS (
 SELECT
  s.season_key,
  s.season_code,
  s.season_type,
  s.year_num,
  s.season_start,
  s.season_end
 FROM DTP_DATAMART.ACL.SEASON_D s
 WHERE s.dbt_valid_to IS NULL
)
SELECT
 s.calendar_date,
 EXTRACT(YEAR FROM s.calendar_date)     AS calendar_year,
 EXTRACT(QUARTER FROM s.calendar_date)   AS calendar_quarter,
 EXTRACT(MONTH FROM s.calendar_date)     AS calendar_month,
 TRIM(TO_CHAR(s.calendar_date, 'MMMM'))  AS month_name,
 EXTRACT(DAY FROM s.calendar_date)       AS day_of_month,
 DAYOFWEEK(s.calendar_date)              AS day_of_week,
 TRIM(TO_CHAR(s.calendar_date, 'Day'))  AS day_name,
 IFF(DAYOFWEEK(s.calendar_date) IN (0, 6), TRUE, FALSE) AS is_weekend,
 WEEK(s.calendar_date)                    AS week_of_year,
 se.season_key,
 se.season_code,
 se.season_type                          AS season,
 se.year_num                             AS season_year_num
FROM spine s
LEFT JOIN seasons se
  ON s.calendar_date >= se.season_start::DATE
 AND s.calendar_date <= se.season_end::DATE
QUALIFY ROW_NUMBER() OVER (
 PARTITION BY s.calendar_date
 ORDER BY se.season_key
) = 1
;
