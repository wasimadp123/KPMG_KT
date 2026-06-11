{{
   config(
        materialized='incremental',
        unique_key='hash(concat(area_name_xovis,queue_name,time_grain,date_time,event_date,kpi_name,terminal))',
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        database='DTP_SEMANTIC',
        schema='PASSENGER_FLOW',
        alias='PASSENGER_FLOW_KPI_T',
        snowflake_copy_grants = True
   )
}}
 
with pax_flow_kpis as (
  select
    KPI_ID,
    KPI_STATUS,
    EVENT_DATE ,
    TRY_TO_TIMESTAMP(KPI_DIMENSIONS:Date_Time::STRING)     AS DATE_TIME ,
    KPI_DIMENSIONS:Area_Name_Xovis::STRING                          AS AREA_NAME_XOVIS,
    KPI_DIMENSIONS:Queue_Name::STRING                              AS QUEUE_NAME,
    KPI_DIMENSIONS:Terminal::STRING                          AS TERMINAL,
    KPI_DIMENSIONS:Concourse::STRING                   AS CONCOURSE,
    KPI_DIMENSIONS:Direction::STRING                     AS DIRECTION,
    KPI_DIMENSIONS:Area_Category::STRING                           AS AREA_CATEGORY,
    KPI_DIMENSIONS:Area_Sub_Category::STRING                        AS AREA_SUB_CATEGORY,
    KPI_DIMENSIONS:Product_Channel::STRING                  AS PRODUCT_CHANNEL,
    KPI_NAME,
    TIME_GRAIN ,
    NUMERATOR ,
    DENOMINATOR,
    LOAD_DATE 
  FROM {{ ref('kpi_repository_f') }} krc
  where KPI_ID IN (
          select distinct KPI_ID from {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_TYPES_D') }}
          where  kpi_type_business = 'Passenger Flow KPI' 
            )
  {% if is_incremental() %}
  AND CAST(krc.LOAD_DATE AS DATE) >
      (SELECT COALESCE(MAX(LOAD_DATE), DATE '1900-01-01') FROM {{ this }})
  {% endif %}
)
select * from pax_flow_kpis