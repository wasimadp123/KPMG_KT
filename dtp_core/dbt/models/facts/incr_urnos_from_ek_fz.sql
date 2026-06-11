{{
  config(
    materialized='incremental',
    unique_key='urno',
    incremental_strategy='merge',
    on_schema_change='ignore',
    alias='INCR_URNOS'
  )
}}

-- Model 3: Exact replication of URNO INSERT logic from procedure
-- INSERT INTO dtp_datamart.flight.incr_urnos SELECT urno, hopo, null 
-- FROM dtp_staging.temp.ek_fz_incr_list WHERE inc_flag = 'Y'

WITH flagged_records AS (
    SELECT 
        urno,
        hopo
    FROM dtp_staging.temp.ek_fz_incr_list
    WHERE inc_flag = 'Y'  -- Exact condition from procedure
)

SELECT 
    urno,
    hopo,
    NULL as flight_movement_sk  -- Exact: null as third column from procedure
FROM flagged_records
