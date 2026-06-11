{{
  config(
    materialized='incremental',
    unique_key='log_timestamp',
    incremental_strategy='merge',
    on_schema_change='ignore',
    database='DTP_DATAMART',
    schema='LOGS',
    alias='PREHOOK_LOGS',
    pre_hook='DELETE FROM dtp_datamart.flight.flight_load_f AS A USING dtp_datamart.flight.incr_urnos AS B WHERE A.flight_movement_sk = B.flight_movement_sk'
  )
}}

-- Flight Load F Flush Model
-- Replicates: DELETE FROM flight_load_f USING incr_urnos WHERE flight_movement_sk matches
-- Logs operation to centralized DTP_DATAMART.LOGS.PREHOOK_LOGS table

WITH record_count AS (
    SELECT COUNT(*) AS records_in_incr_urnos
    FROM dtp_datamart.flight.incr_urnos
    WHERE flight_movement_sk IS NOT NULL  -- Only count records that would affect flight_load_f
)

SELECT 
    CURRENT_TIMESTAMP AS log_timestamp,
    'flight_load_f_flush' AS model_name,
    'FLUSH' AS operation_type,
    'dtp_datamart.flight.flight_load_f' AS target_table,
    records_in_incr_urnos AS records_affected,
    CASE 
        WHEN records_in_incr_urnos > 0 THEN 'SUCCESS'
        ELSE 'INFO'
    END AS operation_status,
    'DELETE flight_load_f records using incr_urnos flight_movement_sk join' AS details
FROM record_count
