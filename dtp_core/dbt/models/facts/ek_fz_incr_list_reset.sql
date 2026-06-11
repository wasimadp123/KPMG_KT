{{
  config(
    materialized='incremental',
    unique_key='log_timestamp',
    incremental_strategy='merge',
    on_schema_change='ignore',
    database='DTP_DATAMART',
    schema='LOGS',
    alias='prehook_LOGS',
    pre_hook="UPDATE dtp_staging.temp.ek_fz_incr_list SET inc_flag = 'N' WHERE inc_flag = 'Y'"
  )
}}

-- EK FZ Incremental List Reset Model
-- Replicates: UPDATE ek_fz_incr_list SET inc_flag = 'N' WHERE inc_flag = 'Y'
-- Logs operation to centralized DTP_DATAMART.LOGS.PREHOOK_LOGS table

WITH record_count AS (
    SELECT COUNT(*) AS records_with_y_flag
    FROM dtp_staging.temp.ek_fz_incr_list
    WHERE inc_flag = 'Y'  -- Count records that would be affected
)

SELECT 
    CURRENT_TIMESTAMP AS log_timestamp,
    'ek_fz_incr_list_reset' AS model_name,
    'RESET' AS operation_type,
    'dtp_staging.temp.ek_fz_incr_list' AS target_table,
    records_with_y_flag AS records_affected,
    CASE 
        WHEN records_with_y_flag > 0 THEN 'SUCCESS'
        ELSE 'INFO'
    END AS operation_status,
    'UPDATE ek_fz_incr_list SET inc_flag = N WHERE inc_flag = Y' AS details
FROM record_count
