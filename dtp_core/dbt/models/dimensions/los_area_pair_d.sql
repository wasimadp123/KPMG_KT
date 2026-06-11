{{
    config(
        materialized='table',
        full_refresh=true,
        on_schema_change='ignore',
        database='DTP_DATAMART',
        schema = 'XOVIS'
    )
}}
 
 
with staging_snapshot as (
    select *,
            ROW_NUMBER() OVER (PARTITION BY area_name_xovis, queue_name
            ORDER BY dbt_valid_from asc) as rn
    from {{ ref('los_area_pair_snapshot_staging') }}
),
time_gaps AS (
    SELECT
        *,
        LAG(dbt_valid_to) OVER (
            PARTITION BY area_name_xovis, queue_name
            ORDER BY dbt_valid_from asc) AS prev_valid_to
    FROM staging_snapshot
)
 
select 
        area_name_xovis,
        queue_name,
        area_category,
        area_sub_category,
        product_channel,
        process_area,
        case when rn = 1 and DBT_VALID_FROM <> cast('1900-01-01 00:00:00.000' AS TIMESTAMP_NTZ )  then  cast('1900-01-01 00:00:00.000' AS TIMESTAMP_NTZ )
             when prev_valid_to is not null and prev_valid_to <> DBT_VALID_FROM then prev_valid_to
             else DBT_VALID_FROM end as DBT_VALID_FROM,
        DBT_VALID_TO,
        DBT_SCD_ID,
        DBT_UPDATED_AT,
from time_gaps