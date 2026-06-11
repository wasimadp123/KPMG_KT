{{
  config(
    materialized='incremental',
    unique_key='urno',
    incremental_strategy='merge',
    on_schema_change='ignore',
    database='DTP_STAGING',
    schema='TEMP',
    alias='Ek_Fz_Incr_List'
  )
}}

-- Model 2: Exact replication of INSERT logic from procedure
-- INSERT INTO dtp_staging.temp.ek_fz_incr_list SELECT b.*, 'Y' as incr_flag
-- FROM ek_fz_incr_list a RIGHT JOIN ek_fz_incr_list_vw b ON conditions WHERE a.flight_number is null

WITH source_view AS (
    SELECT *
    FROM dtp_staging.temp.ek_fz_incr_list_vw
),
existing_records AS (
    SELECT 
        flight_number,
        date_time,
        direction,
        f_source,
        hopo,
        urno,
        email_date,
        inc_flag
    FROM dtp_staging.temp.ek_fz_incr_list
),
new_records AS (
    -- RIGHT JOIN logic from procedure
    SELECT 
        b.flight_number,
        b.date_time,
        b.direction,
        b.f_source,
        b.hopo,
        b.urno,
        b.email_date,
        'Y' AS inc_flag  -- 'Y' as incr_flag from procedure
    FROM existing_records a 
    RIGHT JOIN source_view b
        ON a.flight_number = b.flight_number 
        AND a.date_time = b.date_time 
        AND a.direction = b.direction
    WHERE a.flight_number IS NULL  -- condition from procedure
)

SELECT * FROM new_records
