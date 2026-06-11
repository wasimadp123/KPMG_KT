{{
    config(
        materialized='table',
        full_refresh=true,
        on_schema_change='fail',
        database='DTP_DATAMART',
        schema='UNIFIEDCHECKIN'
    )
}}


with updated_fz_data as (
    select uci.PAX_ID_SK, 'FZDCS' as data_source
    from DTP_DATAMART.UNIFIEDCHECKIN.UNIFIED_CHECK_IN_F uci 
    inner join {{ ref('FZDCS_Deduplication') }}  fz on uci.PAX_ID_SK = fz.PAX_ID_SK  
    where uci.data_source = 'FZDCS' and uci.extraction_time <> fz.extraction_time
),
added_fz_data as (
    select fz.PAX_ID_SK, 'FZDCS' as data_source
    from  {{ ref('FZDCS_Deduplication') }}  fz 
    left join DTP_DATAMART.UNIFIEDCHECKIN.UNIFIED_CHECK_IN_F  uci  on fz.PAX_ID_SK = uci.PAX_ID_SK 
    where uci.PAX_ID_SK is null 
    --and uci.data_source = 'FZDCS' -- this is not required here
),
ek_daily_data as (
    select PAX_ID_SK, 'EKMACS' as data_source
    from {{ ref('EKMACS_Deduplication') }} 
    where update_flag = 'Y'
)

select * from updated_fz_data
union 
select * from added_fz_data
union
select * from ek_daily_data