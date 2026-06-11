{{
  config(
    materialized='incremental',
    unique_key='log_timestamp',
    incremental_strategy='merge',
    on_schema_change='ignore',
    database='DTP_DATAMART',
    schema='LOGS',
    alias='prehook_Logs',
    pre_hook='DELETE FROM dtp_semantic.flight_events.flight_events_t AS A USING dtp_datamart.flight.incr_urnos AS B WHERE A.urno = B.urno AND A.airport = B.hopo'
  )
}}

-- Flight Events T Flush Model
-- Replicates: DELETE FROM flight_events_t USING incr_urnos WHERE urno and airport match
-- Logs operation to centralized DTP_DATAMART.LOGS.PREHOOK_LOGS table

WITH record_count AS (
    SELECT COUNT(*) AS records_in_incr_urnos
    FROM dtp_datamart.flight.incr_urnos
)

SELECT 
    CURRENT_TIMESTAMP AS log_timestamp,
    'flight_events_t_flush' AS model_name,
    'FLUSH' AS operation_type,
    'dtp_semantic.flight_events.flight_events_t' AS target_table,
    records_in_incr_urnos AS records_affected,
    CASE 
        WHEN records_in_incr_urnos > 0 THEN 'SUCCESS'
        ELSE 'INFO'
    END AS operation_status,
    'DELETE flight_events_t records using incr_urnos urno and airport join' AS details
FROM record_count
