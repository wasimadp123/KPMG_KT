{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='KPI_ID',
        database='DTP_DATAMART',
        schema='CORPORATE_KPI',
        alias='kpi_calculation_engine_control_f',
        on_schema_change='fail',
    )
}}

{%- if execute and flags.FULL_REFRESH -%}
  {% do run_query("TRUNCATE TABLE IF EXISTS DTP_DATAMART.CORPORATE_KPI.KPI_REPOSITORY_F") %}
{%- endif -%}

--- Airflow : proposed state -  in the state over 5 days sending the reminder (DQ labs?)
with kpi_catalog as (
    select KPI_ID, KPI_NAME, KPI_STATUS, FREQUENCY_OF_UPDATION, POLARITY 
    from {{ ref('kpi_catalog_snapshot') }} 
    where DBT_VALID_TO is null and KPI_STATUS in ('Draft', 'Active') 
),

kpis as (
    select KPI_ID, max(LOAD_DATE) as last_update_date
    from {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_REPOSITORY_F') }}
    group by KPI_ID
),

-- Snapshot-based monthly KPIs: KPI0070, KPI0024, KPI0079, KPI0081, KPI0037, KPI0003
-- Trigger is based on snapshot freshness, not calendar month elapsed
snapshot_freshness as (
    select coalesce(max(SNAPSHOT_TS), '1900-01-01') as latest_snapshot_ts
    from {{ source('DTP_SEMANTIC_FLIGHT_LOAD', 'FLIGHT_LOAD_SNAPSHOT') }}
)

select kc.KPI_ID,
       kc.KPI_NAME,
       kc.KPI_STATUS,
       kc.FREQUENCY_OF_UPDATION,
       kc.POLARITY,
       k.last_update_date,
       case when k.last_update_date is null then 1
            when kc.FREQUENCY_OF_UPDATION = 'Daily'  and DATEDIFF('day',  k.last_update_date, CURRENT_TIMESTAMP) >= 1 then 1
            when kc.FREQUENCY_OF_UPDATION = 'Weekly' and DATEDIFF('day',  k.last_update_date, CURRENT_TIMESTAMP) >= 7 then 1
            -- Snapshot-driven monthly KPIs: fire only when a newer snapshot exists
            when kc.FREQUENCY_OF_UPDATION = 'Monthly'
                 and kc.KPI_ID in (select distinct KPI_ID from {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_TYPES_D') }}
                                    where KPI_TYPE_BUSINESS = 'Pax Count KPI' and frequency_of_updation = 'Monthly')
                 and sf.latest_snapshot_ts > k.last_update_date then 1
            -- Live monthly KPIs: fire when at least one calendar month has elapsed
            when kc.FREQUENCY_OF_UPDATION = 'Monthly'
                 and kc.KPI_ID not in (select distinct KPI_ID from {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_TYPES_D') }}
                                       where KPI_TYPE_BUSINESS = 'Pax Count KPI' and frequency_of_updation = 'Monthly')
                 and DATEDIFF('month', k.last_update_date, CURRENT_TIMESTAMP) = 1 then 1
            when kc.FREQUENCY_OF_UPDATION = 'Yearly' and DATEDIFF('year',  k.last_update_date, CURRENT_TIMESTAMP) = 1 then 1
       else 0 end as kpi_calculation_indicator,
       CURRENT_TIMESTAMP as LOAD_DATE
from kpi_catalog kc
left join kpis k on kc.KPI_ID = k.KPI_ID
cross join snapshot_freshness sf

