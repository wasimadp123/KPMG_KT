{{
  config(
    materialized='incremental',
    unique_key='log_timestamp',
    incremental_strategy='merge',
    on_schema_change='ignore',
    database='DTP_DATAMART',
    schema='LOGS',
    alias='prehook_logs',
    pre_hook='DELETE FROM dtp_datamart.flight.Flight_Movement_F AS A USING dtp_datamart.flight.incr_urnos AS B WHERE A."URNO" = B.urno AND A."Airport" = B.hopo'
  )
}}

-- Flight Movement Flush Model
-- Replicates: DELETE FROM Flight_Movement_F USING incr_urnos WHERE conditions match
-- Logs operation to centralized DTP_DATAMART.LOGS.PREHOOK_LOGS table

WITH record_count AS (
    SELECT COUNT(*) AS records_in_incr_urnos
    FROM dtp_datamart.flight.incr_urnos
)

SELECT 
    CURRENT_TIMESTAMP AS log_timestamp,
    'flight_movement_flush' AS model_name,
    'FLUSH' AS operation_type,
    'dtp_datamart.flight.Flight_Movement_F' AS target_table,
    records_in_incr_urnos AS records_affected,
    CASE 
        WHEN records_in_incr_urnos > 0 THEN 'SUCCESS'
        ELSE 'INFO'
    END AS operation_status,
    'DELETE Flight_Movement_F records using incr_urnos join conditions' AS details
FROM record_count