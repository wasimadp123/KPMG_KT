{{
    config(
        materialized='incremental',
        unique_key='hash(concat(urno, to_varchar(snapshot_date)))',
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        database='DTP_STAGING',
        schema='LOGS',
        alias='AFTTAB_SEASONS_SNAPSHOTS_DWC'
    )
}}
--This comment is for testing -Afsal
-- Daily snapshot using season logic: 
-- Winter: last Sun of Oct to last Sat of Mar
-- Summer: last Sun of Mar to last Sat of Oct

WITH run AS (
    SELECT CURRENT_DATE() AS run_date
),

cal AS (
    SELECT
        run_date,
        YEAR(run_date) AS yr,
        YEAR(run_date) - 1 AS yr_prev,
        YEAR(run_date) + 1 AS yr_next
    FROM run
),

month_bounds AS (
    SELECT
        c.run_date,
        LAST_DAY(DATE_FROM_PARTS(c.yr,      10, 1)) AS oct_end_this,
        LAST_DAY(DATE_FROM_PARTS(c.yr,       3, 1)) AS mar_end_this,
        LAST_DAY(DATE_FROM_PARTS(c.yr_prev,  3, 1)) AS mar_end_prev,
        LAST_DAY(DATE_FROM_PARTS(c.yr_next,  3, 1)) AS mar_end_next
    FROM cal c
),

week_bounds AS (
    SELECT
        m.run_date,
        -- Snowflake DAYOFWEEK: Sunday=0 ... Saturday=6
        DATEADD(day, -MOD(DAYOFWEEK(m.oct_end_this) - 0 + 7, 7), m.oct_end_this) AS last_sun_oct_this,
        DATEADD(day, -MOD(DAYOFWEEK(m.oct_end_this) - 6 + 7, 7), m.oct_end_this) AS last_sat_oct_this,
        DATEADD(day, -MOD(DAYOFWEEK(m.mar_end_this) - 0 + 7, 7), m.mar_end_this) AS last_sun_mar_this,
        DATEADD(day, -MOD(DAYOFWEEK(m.mar_end_this) - 6 + 7, 7), m.mar_end_this) AS last_sat_mar_this,
        DATEADD(day, -MOD(DAYOFWEEK(m.mar_end_prev) - 0 + 7, 7), m.mar_end_prev) AS last_sun_mar_prev,
        DATEADD(day, -MOD(DAYOFWEEK(m.mar_end_next) - 6 + 7, 7), m.mar_end_next) AS last_sat_mar_next
    FROM month_bounds m
),

season_frame AS (
    SELECT
        w.run_date,
        CASE WHEN w.run_date BETWEEN w.last_sun_mar_this AND w.last_sat_oct_this THEN 1 ELSE 0 END AS in_summer_this,
        w.last_sun_mar_this, 
        w.last_sat_mar_this,
        w.last_sun_mar_prev, 
        w.last_sat_mar_next,
        w.last_sun_oct_this, 
        w.last_sat_oct_this
    FROM week_bounds w
),

season_logic AS (
    SELECT
        /* current season window */
        CASE
            WHEN s.in_summer_this = 1 THEN s.last_sun_mar_this
            WHEN s.run_date >= s.last_sun_oct_this THEN s.last_sun_oct_this
            ELSE DATEADD(year, -1, s.last_sun_oct_this)
        END AS cur_start,
        CASE
            WHEN s.in_summer_this = 1 THEN s.last_sat_oct_this
            WHEN s.run_date >= s.last_sun_oct_this THEN s.last_sat_mar_next
            ELSE s.last_sat_mar_this
        END AS cur_end,
        /* next season window */
        CASE
            WHEN s.in_summer_this = 1 THEN s.last_sun_oct_this
            WHEN s.run_date >= s.last_sun_oct_this THEN DATEADD(year, 1, s.last_sun_mar_this)
            ELSE s.last_sun_mar_this
        END AS next_start,
        CASE
            WHEN s.in_summer_this = 1 THEN s.last_sat_mar_next
            WHEN s.run_date >= s.last_sun_oct_this THEN DATEADD(year, 1, s.last_sat_oct_this)
            ELSE s.last_sat_oct_this
        END AS next_end,
        /* codes based on season start year YY */
        CASE WHEN s.in_summer_this = 1 THEN 'S' ELSE 'W' END
            || TO_CHAR(
                CASE
                    WHEN s.in_summer_this = 1 THEN s.last_sun_mar_this
                    WHEN s.run_date >= s.last_sun_oct_this THEN s.last_sun_oct_this
                    ELSE DATEADD(year, -1, s.last_sun_oct_this)
                END, 'YY') AS cur_seas_code,
        CASE WHEN s.in_summer_this = 1 THEN 'W' ELSE 'S' END
            || TO_CHAR(
                CASE
                    WHEN s.in_summer_this = 1 THEN s.last_sun_oct_this
                    WHEN s.run_date >= s.last_sun_oct_this THEN DATEADD(year, 1, s.last_sun_mar_this)
                    ELSE s.last_sun_mar_this
                END, 'YY') AS next_seas_code
    FROM season_frame s
),

afttab_cte AS (
    SELECT
        afttab.* -- Select all columns from your table
        FROM
            (
                SELECT
                    afttab.*,
                    ROW_NUMBER() OVER (PARTITION BY URNO ORDER BY lstu DESC) as rn
                FROM
                    dubaiairports_dlhprod_dtp_staging_share.odmp_dwc_dbo.afttab
                    where _fivetran_deleted = 'FALSE'
            ) AS afttab
        WHERE
            rn = 1
),


src AS (
    SELECT
        t.*,
        TO_DATE(SUBSTR(CASE WHEN t.ADID = 'A' THEN t.STOA ELSE t.STOD END, 1, 10)) AS flight_dt
    FROM  afttab_cte t
),

windowed AS (
    SELECT
        s.*,                                    -- includes flight_dt exactly once
        f.cur_start      AS season_cur_start,
        f.cur_end        AS season_cur_end,
        f.next_start     AS season_next_start,
        f.next_end       AS season_next_end,
        f.cur_seas_code  AS season_cur_code,
        f.next_seas_code AS season_next_code
    FROM src s
    CROSS JOIN season_logic f
    WHERE s.flight_dt BETWEEN f.cur_start AND f.next_end
)

SELECT
    w.*,
    CURRENT_DATE AS snapshot_date
FROM windowed w

