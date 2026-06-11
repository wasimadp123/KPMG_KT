{{
    config(
        materialized='incremental',
        unique_key='URNO',
        incremental_strategy='delete+insert',
        on_schema_change='ignore',
        database='DTP_STAGING',
        schema='TEMP',
        pre_hook = 'TRUNCATE TABLE IF EXISTS DTP_STAGING.TEMP.EK_FZ_INCR_LIST'
    )
}}

-- ek_fz_incr_list - Truncate and Load Strategy (without dropping)

WITH source_data AS (
    select *
    , 'N' as inc_flag
    from dtp_staging.temp.ek_fz_incr_list_vw
)

SELECT * FROM source_data
