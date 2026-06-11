{{
  config(
    materialized='incremental',
    unique_key='urno',
    incremental_strategy='merge',
    on_schema_change='ignore',
    database='DTP_STAGING',
    schema='TEMP',
    alias='EK_FZ_INCR_LIST'
  )
}}

-- Model 1: Exact replication of UPDATE logic from procedure
-- UPDATE dtp_staging.temp.ek_fz_incr_list AS a SET a.inc_flag = 'Y' 
-- FROM dtp_staging.temp.ek_fz_incr_list_vw AS b WHERE match conditions AND a.email_date <> b.email_date

WITH source_view AS (
    SELECT *
    FROM dtp_staging.temp.ek_fz_incr_list_vw
),
all_existing_records AS (
    SELECT *
    FROM dtp_staging.temp.ek_fz_incr_list
),
updated_records AS (
    SELECT 
        a.flight_number,
        a.date_time,
        a.direction,
        a.f_source,
        a.hopo,
        a.urno,
        a.email_date,
        'Y' AS inc_flag
    FROM all_existing_records a
    INNER JOIN source_view b
        ON a.flight_number = b.flight_number
        AND a.date_time = b.date_time
        AND a.direction = b.direction
        AND a.f_source = b.f_source
        AND a.hopo = b.hopo
        AND b.email_date <> a.email_date -- condition from procedure
)

SELECT * FROM updated_records
