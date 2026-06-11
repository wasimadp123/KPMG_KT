{{
  config(
    materialized='incremental',
    unique_key='log_timestamp',
    incremental_strategy='merge',
    on_schema_change='ignore',
    database='DTP_DATAMART',
    schema='LOGS',
    alias='PREHOOK_logs',
    pre_hook="UPDATE dtp_datamart.flight.flight_movement_f SET update_flag = 'No' WHERE update_flag = 'Yes'"
  )
}}

-- Flight Movement F Reset Model
-- Replicates: UPDATE flight_movement_f SET update_flag = 'No' WHERE update_flag = 'Yes'
-- Logs operation to centralized DTP_DATAMART.LOGS.PREHOOK_LOGS table

WITH record_count AS (
    SELECT COUNT(*) AS records_with_yes_flag
    FROM dtp_datamart.flight.flight_movement_f
    WHERE update_flag = 'Yes'  -- Count records that would be affected
)

SELECT 
    CURRENT_TIMESTAMP AS log_timestamp,
    'flight_movement_f_reset' AS model_name,
    'RESET' AS operation_type,
    'dtp_datamart.flight.flight_movement_f' AS target_table,
    records_with_yes_flag AS records_affected,
    CASE 
        WHEN records_with_yes_flag > 0 THEN 'SUCCESS'
        ELSE 'INFO'
    END AS operation_status,
    'UPDATE flight_movement_f SET update_flag = No WHERE update_flag = Yes' AS details
FROM record_count
