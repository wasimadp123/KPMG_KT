{{
    config(
        materialized='ephemeral'
    )
}}

-- is_incremental() always returns false in ephemeral models, so we use a
-- count-based check against the downstream repository table instead.
{%- set _is_incremental = false -%}
{%- set _historical_start_date_query -%}
    SELECT MIN(DATE(actual_time_dubai)) as min_date
    FROM {{ source('DTP_SEMANTIC_FLIGHT_LOAD', 'FLIGHT_LOAD_V') }}
    WHERE actual_time_dubai IS NOT NULL
{%- endset -%}
{%- if execute -%}
    {%- set results = run_query(_historical_start_date_query) -%}
    {%- if results and results.columns[0].values() -%}
        {%- set _historical_start_date = results.columns[0].values()[0] -%}
    {%- else -%}
        {%- set _historical_start_date = '1900-01-01' -%}
    {%- endif -%}
{%- else -%}
    {%- set _historical_start_date = '1900-01-01' -%}
{%- endif -%}
{%- if execute and not flags.FULL_REFRESH -%}
    {%- set parent_relation = adapter.get_relation(
        database='DTP_DATAMART',
        schema='CORPORATE_KPI',
        identifier='KPI_REPOSITORY_F'
    ) -%}
    {%- if parent_relation is not none -%}
        {%- set count_query -%}
            SELECT COUNT(*) AS cnt
            from {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_REPOSITORY_F') }}
            WHERE KPI_ID IN ( SELECT distinct KPI_ID FROM {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_TYPES_D') }}
                              where KPI_TYPE_TECHNICAL = 'Corporate KPI'
            )
        {%- endset -%}
        {%- set results = run_query(count_query) -%}
        {%- if results and results.columns[0].values()[0] > 0 -%}
            {%- set _is_incremental = true -%}
        {%- endif -%}
    {%- endif -%}
{%- endif %}

WITH

ts_date_range AS (
    {% if _is_incremental %}
        -- Incremental: Find the smallest max event_date among KPIs and process from there
        SELECT MIN(max_event_date) + 1 AS start_date,
               DATEADD(day, -1, CURRENT_DATE()) AS end_date
        FROM (
            SELECT KPI_ID, MAX(event_date) AS max_event_date
            FROM {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_REPOSITORY_F') }}
            WHERE KPI_ID IN (
                -- Daily KPIs (used to drive the incremental window)
                SELECT distinct KPI_ID FROM {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_TYPES_D') }}
                where KPI_TYPE_TECHNICAL = 'Corporate KPI' and frequency_of_updation = 'Daily'
                -- Monthly KPIs are excluded here so they don't drag the start_date back
                -- 'KPI0070', 'KPI0024', 'KPI0079', 'KPI0081', 'KPI0037', 'KPI0003'
            )
            GROUP BY KPI_ID
        )
    {% else %}
        -- Historical: Start from 2022 when table doesn't exist or count = 0
        SELECT
            '{{ _historical_start_date }}'::DATE AS start_date,
            DATEADD(day, -1, CURRENT_DATE()) AS end_date

    {% endif %}
),

ts_date_spine AS (
    SELECT DATEADD(day, SEQ4(), (SELECT start_date FROM ts_date_range)) AS event_date
    FROM TABLE(GENERATOR(ROWCOUNT => 10000))
    WHERE event_date <= (SELECT end_date FROM ts_date_range)
),

seasons_ref AS (
    SELECT
        season_code,
        season_type,
        year_num,
        season_start::DATE AS season_start,
        season_end::DATE   AS season_end,
        ROW_NUMBER() OVER (ORDER BY season_start) AS season_seq
    FROM {{ ref('season_d') }}
    WHERE dbt_valid_to IS NULL
),

date_with_season AS (
    SELECT
        d.event_date,
        cur.season_start  AS cur_season_start,
        cur.season_type   AS cur_season_type,
        cur.year_num      AS cur_year_num,
        cur.season_seq    AS cur_season_seq,
        prev.season_start AS prev_season_start,
        prev.season_end   AS prev_season_end,
        yoy.season_start  AS yoy_season_start,
        yoy.season_end    AS yoy_season_end
    FROM ts_date_spine d
    LEFT JOIN seasons_ref cur
      ON d.event_date BETWEEN cur.season_start AND cur.season_end
    LEFT JOIN seasons_ref prev
      ON prev.season_seq = cur.season_seq - 1
    LEFT JOIN seasons_ref yoy
      ON yoy.season_type = cur.season_type
     AND yoy.year_num    = cur.year_num - 1
)

-- ── 1. Daily ────────────────────────────────────────────────
SELECT d.event_date,
       'Daily'   AS time_grain,
       'Actual'  AS Period_Type,
       d.event_date AS start_date,
       d.event_date AS end_date
FROM ts_date_spine d

UNION ALL
SELECT d.event_date,
       'Daily',
       'PreviousPeriod',
       DATEADD(day, -1, d.event_date) AS start_date,
       DATEADD(day, -1, d.event_date) AS end_date
FROM ts_date_spine d

UNION ALL
SELECT d.event_date,
       'Daily',
       'PreviousYear',
       DATEADD(year, -1, d.event_date) AS start_date,
       DATEADD(year, -1, d.event_date) AS end_date
FROM ts_date_spine d

-- ── 2. Month To Date ────────────────────────────────────────
UNION ALL
SELECT d.event_date,
       'Month_To_Date',
       'Actual',
       DATE_TRUNC('MONTH', d.event_date) AS start_date,
       d.event_date                       AS end_date
FROM ts_date_spine d

UNION ALL
SELECT d.event_date,
       'Month_To_Date',
       'PreviousPeriod',
       DATE_TRUNC('MONTH', DATEADD(month, -1, d.event_date)) AS start_date,
       DATEADD(month, -1, d.event_date)                       AS end_date
FROM ts_date_spine d

UNION ALL
SELECT d.event_date,
       'Month_To_Date',
       'PreviousYear',
       DATE_TRUNC('MONTH', DATEADD(year, -1, d.event_date)) AS start_date,
       DATEADD(year, -1, d.event_date)                       AS end_date
FROM ts_date_spine d

-- ── 3. Quarter To Date ──────────────────────────────────────
UNION ALL
SELECT d.event_date,
       'Quarter_To_Date',
       'Actual',
       DATE_TRUNC('QUARTER', d.event_date) AS start_date,
       d.event_date                         AS end_date
FROM ts_date_spine d

UNION ALL
SELECT d.event_date,
       'Quarter_To_Date',
       'PreviousPeriod',
       DATE_TRUNC('QUARTER', DATEADD(quarter, -1, d.event_date)) AS start_date,
       DATEADD(quarter, -1, d.event_date)                         AS end_date
FROM ts_date_spine d

UNION ALL
SELECT d.event_date,
       'Quarter_To_Date',
       'PreviousYear',
       DATE_TRUNC('QUARTER', DATEADD(year, -1, d.event_date)) AS start_date,
       DATEADD(year, -1, d.event_date)                         AS end_date
FROM ts_date_spine d

-- ── 4. Year To Date ─────────────────────────────────────────
UNION ALL
SELECT d.event_date,
       'Year_To_Date',
       'Actual',
       DATE_TRUNC('YEAR', d.event_date) AS start_date,
       d.event_date                      AS end_date
FROM ts_date_spine d

UNION ALL
SELECT d.event_date,
       'Year_To_Date',
       'PreviousPeriod',
       DATE_TRUNC('YEAR', DATEADD(year, -1, d.event_date)) AS start_date,
       DATEADD(year, -1, d.event_date)                      AS end_date
FROM ts_date_spine d

UNION ALL
SELECT d.event_date,
       'Year_To_Date',
       'PreviousYear',
       DATE_TRUNC('YEAR', DATEADD(year, -1, d.event_date)) AS start_date,
       DATEADD(year, -1, d.event_date)                      AS end_date
FROM ts_date_spine d

-- ── 5. Weekly – Last Complete Week ──────────────────────────
-- Window is Mon–Sun. DATE_TRUNC('WEEK') returns the Monday of the current week,
-- so end = that Monday - 1 day (Sunday) and start = that Monday - 7 days (previous Monday).
UNION ALL
SELECT d.event_date,
       'Weekly_Last_Complete_Week',
       'Actual',
       DATE_TRUNC('WEEK', DATEADD(day, -7, d.event_date))  AS start_date,
       DATE_TRUNC('WEEK', d.event_date) - INTERVAL '1 day' AS end_date
FROM ts_date_spine d

UNION ALL
SELECT d.event_date,
       'Weekly_Last_Complete_Week',
       'PreviousPeriod',
       DATE_TRUNC('WEEK', DATEADD(day, -14, d.event_date))               AS start_date,
       DATE_TRUNC('WEEK', DATEADD(day, -7, d.event_date)) - INTERVAL '1 day' AS end_date
FROM ts_date_spine d

UNION ALL
-- Apply DATEADD(year, -1) to the Actual window boundaries to get the same calendar week one year back.
SELECT d.event_date,
       'Weekly_Last_Complete_Week',
       'PreviousYear',
       DATEADD(year, -1, DATE_TRUNC('WEEK', DATEADD(day, -7, d.event_date)))  AS start_date,
       DATEADD(year, -1, DATE_TRUNC('WEEK', d.event_date)) - INTERVAL '1 day' AS end_date
FROM ts_date_spine d

-- ── 6. Monthly – Last Complete Month ────────────────────────
UNION ALL
SELECT d.event_date,
       'Monthly_Last_Complete_Month',
       'Actual',
       DATE_TRUNC('MONTH', DATEADD(month, -1, d.event_date)) AS start_date,
       LAST_DAY(DATEADD(month, -1, d.event_date))             AS end_date
FROM ts_date_spine d

UNION ALL
SELECT d.event_date,
       'Monthly_Last_Complete_Month',
       'PreviousPeriod',
       DATE_TRUNC('MONTH', DATEADD(month, -2, d.event_date)) AS start_date,
       LAST_DAY(DATEADD(month, -2, d.event_date))             AS end_date
FROM ts_date_spine d

UNION ALL
SELECT d.event_date,
       'Monthly_Last_Complete_Month',
       'PreviousYear',
       DATE_TRUNC('MONTH', DATEADD(year, -1, DATEADD(month, -1, d.event_date))) AS start_date,
       LAST_DAY(DATEADD(year, -1, DATEADD(month, -1, d.event_date)))             AS end_date
FROM ts_date_spine d

-- ── 7. Quarterly – Last Complete Quarter ────────────────────
-- LAST_DAY() returns the last day of the month, not the quarter.
-- Use DATE_TRUNC('QUARTER', event_date) - 1 day to get the true quarter boundary.
UNION ALL
SELECT d.event_date,
       'Quarterly_Last_Complete_Quarter',
       'Actual',
       DATE_TRUNC('QUARTER', DATEADD(quarter, -1, d.event_date))  AS start_date,
       DATE_TRUNC('QUARTER', d.event_date) - INTERVAL '1 day'     AS end_date
FROM ts_date_spine d

UNION ALL
SELECT d.event_date,
       'Quarterly_Last_Complete_Quarter',
       'PreviousPeriod',
       DATE_TRUNC('QUARTER', DATEADD(quarter, -2, d.event_date))               AS start_date,
       DATE_TRUNC('QUARTER', DATEADD(quarter, -1, d.event_date)) - INTERVAL '1 day' AS end_date
FROM ts_date_spine d

UNION ALL
SELECT d.event_date,
       'Quarterly_Last_Complete_Quarter',
       'PreviousYear',
       DATE_TRUNC('QUARTER', DATEADD(year, -1, DATEADD(quarter, -1, d.event_date)))      AS start_date,
       DATEADD(year, -1, DATE_TRUNC('QUARTER', d.event_date)) - INTERVAL '1 day'         AS end_date
FROM ts_date_spine d

-- ── 8. Half Year – Last Complete Half Year ──────────────────
-- For H1 dates (months 1-6):  last complete = H2 of the previous year
-- For H2 dates (months 7-12): last complete = H1 of the current year
UNION ALL
SELECT d.event_date,
       'Half_Year_Last_Complete_Half_Year',
       'Actual',
       CASE WHEN MONTH(d.event_date) <= 6
            THEN DATE_TRUNC('YEAR', DATEADD(year, -1, d.event_date)) + INTERVAL '6 months'
            ELSE DATE_TRUNC('YEAR', d.event_date)
       END AS start_date,
       CASE WHEN MONTH(d.event_date) <= 6
            THEN DATE_TRUNC('YEAR', d.event_date) - INTERVAL '1 day'
            ELSE DATE_TRUNC('YEAR', d.event_date) + INTERVAL '6 months' - INTERVAL '1 day'
       END AS end_date
FROM ts_date_spine d

UNION ALL
SELECT d.event_date,
       'Half_Year_Last_Complete_Half_Year',
       'PreviousPeriod',
       CASE WHEN MONTH(d.event_date) <= 6
            THEN DATE_TRUNC('YEAR', DATEADD(year, -1, d.event_date))
            ELSE DATE_TRUNC('YEAR', DATEADD(year, -1, d.event_date)) + INTERVAL '6 months'
       END AS start_date,
       CASE WHEN MONTH(d.event_date) <= 6
            THEN DATE_TRUNC('YEAR', DATEADD(year, -1, d.event_date)) + INTERVAL '6 months' - INTERVAL '1 day'
            ELSE DATE_TRUNC('YEAR', d.event_date) - INTERVAL '1 day'
       END AS end_date
FROM ts_date_spine d

UNION ALL
SELECT d.event_date,
       'Half_Year_Last_Complete_Half_Year',
       'PreviousYear',
       CASE WHEN MONTH(d.event_date) <= 6
            THEN DATE_TRUNC('YEAR', DATEADD(year, -2, d.event_date)) + INTERVAL '6 months'
            ELSE DATE_TRUNC('YEAR', DATEADD(year, -1, d.event_date))
       END AS start_date,
       CASE WHEN MONTH(d.event_date) <= 6
            THEN DATE_TRUNC('YEAR', DATEADD(year, -1, d.event_date)) - INTERVAL '1 day'
            ELSE DATE_TRUNC('YEAR', DATEADD(year, -1, d.event_date)) + INTERVAL '6 months' - INTERVAL '1 day'
       END AS end_date
FROM ts_date_spine d

-- ── 9. Season To Date ─────────────────────────────────────
UNION ALL
SELECT dws.event_date,
       'Season_To_Date' AS time_grain,
       'Actual'         AS Period_Type,
       dws.cur_season_start AS start_date,
       dws.event_date       AS end_date
FROM date_with_season dws
WHERE dws.cur_season_start IS NOT NULL

UNION ALL
SELECT dws.event_date,
       'Season_To_Date',
       'PreviousPeriod',
       dws.prev_season_start AS start_date,
       dws.prev_season_end   AS end_date
FROM date_with_season dws
WHERE dws.prev_season_start IS NOT NULL

UNION ALL
SELECT dws.event_date,
       'Season_To_Date',
       'PreviousYear',
       dws.yoy_season_start AS start_date,
       dws.yoy_season_end   AS end_date
FROM date_with_season dws
WHERE dws.yoy_season_start IS NOT NULL
