{{
   config(
        materialized='incremental',
        unique_key= 'UNIQUE_ID',
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        database='DTP_SEMANTIC',
        schema='CHECKIN_PERFORMANCE',
        snowflake_copy_grants = True
   )
}}

with uci_data as (
    select
        HASH(
            CONCAT(
                TIME_GRAIN,
                TO_VARCHAR(TRY_TO_TIMESTAMP(NULLIF(KPI_DIMENSIONS:Time_Bucket::STRING, ''))),
                KPI_NAME,
                COALESCE(NULLIF(KPI_DIMENSIONS:Desk_Id::STRING, ''), ''),
                COALESCE(NULLIF(KPI_DIMENSIONS:Staff_Id::STRING, ''), ''),
                COALESCE(NULLIF(KPI_DIMENSIONS:Checkin_Channel::STRING, ''), ''),
                COALESCE(NULLIF(KPI_DIMENSIONS:Flight_Number::STRING, ''), ''),
                COALESCE(NULLIF(KPI_DIMENSIONS:Destination_Iata::STRING, ''), ''),
                COALESCE(TO_VARCHAR(TRY_TO_TIMESTAMP(NULLIF(KPI_DIMENSIONS:Scheduled_Time_Of_Departure::STRING, ''))), '')
            )
        ) as UNIQUE_ID,
        EVENT_DATE,
        TIME_GRAIN,
        TRY_TO_TIMESTAMP(NULLIF(KPI_DIMENSIONS:Time_Bucket::STRING, '')) AS TIME_BUCKET,
        KPI_ID,
        KPI_NAME,
        KPI_STATUS,
        NULLIF(KPI_DIMENSIONS:Desk_Id::STRING, '') AS DESK_ID,
        NULLIF(KPI_DIMENSIONS:Staff_Id::STRING, '') AS STAFF_ID,
        NULLIF(KPI_DIMENSIONS:Identifier::STRING, '') AS IDENTIFIER,
        NULLIF(KPI_DIMENSIONS:Checkin_Channel::STRING, '') AS CHECKIN_CHANNEL,
        NULLIF(KPI_DIMENSIONS:Terminal::STRING, '') AS TERMINAL,
        fwa.area_workstation_id as AREA_GROUP,
        NULLIF(KPI_DIMENSIONS:Flight_Number::STRING, '') AS FLIGHT_NUMBER,
        NULLIF(KPI_DIMENSIONS:Destination_Iata::STRING, '') AS DESTINATION_IATA,
        NULLIF(KPI_DIMENSIONS:City::STRING, '') AS CITY,
        NULLIF(KPI_DIMENSIONS:Country::STRING, '') AS COUNTRY,
        TRY_TO_TIMESTAMP(NULLIF(KPI_DIMENSIONS:Scheduled_Time_Of_Departure::STRING, '')) AS SCHEDULED_TIME_OF_DEPARTURE,
        NULLIF(KPI_DIMENSIONS:Product_Category::STRING, '') AS PRODUCT_CATEGORY,
        NULLIF(KPI_DIMENSIONS:Complex_Destination::STRING, '') AS COMPLEX_DESTINATION,
        NULL::STRING AS QUEUE_NAME_XOVIS,
        NULL::STRING AS LEVEL_OF_SERVICE,
        NUMERATOR,
        DENOMINATOR,
        LOAD_DATE
    from {{ ref('kpi_repository_f') }}
    left join {{ source('DTP_DATAMART_UNIFIEDCHECKIN', 'FZDCS_WORKSTATION_AREA_D') }} fwa
        on NULLIF(KPI_DIMENSIONS:Area_Group_Id_Scd::STRING, '') = fwa.DBT_SCD_ID
    where kpi_id in (select distinct KPI_ID from {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_TYPES_D') }}
                     where KPI_TYPE_TECHNICAL = 'Check-in Performance KPI')
),
lookup_data as 
(
select distinct area_name_xovis, area_workstation_id 
from  {{ source('DTP_DATAMART_UNIFIEDCHECKIN', 'FZDCS_WORKSTATION_AREA_D') }} 
where area_name_xovis is not null
),
xovis_data as (
    select
       HASH(
            COALESCE(NULLIF(KPI_DIMENSIONS:Area_Name_Xovis::STRING, ''), ''),
            COALESCE(NULLIF(KPI_DIMENSIONS:Queue_Name::STRING, ''), ''),
            COALESCE(time_grain, ''),
            COALESCE(TO_VARCHAR(TRY_TO_TIMESTAMP(NULLIF(KPI_DIMENSIONS:Date_Time::STRING, '')), 'YYYY-MM-DD HH24:MI:SS.FF'), ''),
            COALESCE(TO_VARCHAR(event_date, 'YYYY-MM-DD'), ''),
            COALESCE(kpi_name, ''),
            COALESCE(NULLIF(KPI_DIMENSIONS:Terminal::STRING, ''), ''),
            COALESCE(NULLIF(KPI_DIMENSIONS:"Level Of Service"::STRING, ''), '')
        ) AS UNIQUE_ID,
        EVENT_DATE,
        TIME_GRAIN,
        TRY_TO_TIMESTAMP(NULLIF(KPI_DIMENSIONS:Date_Time::STRING, '')) AS TIME_BUCKET,
        KPI_ID,
        KPI_NAME,
        KPI_STATUS,
        NULL::STRING AS DESK_ID,
        NULL::STRING AS STAFF_ID,
        NULL::STRING AS IDENTIFIER,
        NULL::STRING AS CHECKIN_CHANNEL,
        KPI_DIMENSIONS:Terminal::STRING AS TERMINAL,
        lu.AREA_WORKSTATION_ID  as AREA_GROUP,
        NULL::STRING AS FLIGHT_NUMBER,
        NULL::STRING AS DESTINATION_IATA,
        NULL::STRING AS CITY,
        NULL::STRING AS COUNTRY,
        NULL::TIMESTAMP AS SCHEDULED_TIME_OF_DEPARTURE,
        NULL::STRING AS PRODUCT_CATEGORY,
        NULL::STRING AS COMPLEX_DESTINATION,
        KPI_DIMENSIONS:Queue_Name::STRING as   QUEUE_NAME_XOVIS,
        KPI_DIMENSIONS:"Level Of Service"::STRING AS LEVEL_OF_SERVICE,
        NUMERATOR,
        DENOMINATOR,
        LOAD_DATE
    from {{ ref('kpi_repository_f') }}  xovis
    LEFT JOIN lookup_data lu
    ON xovis.KPI_DIMENSIONS:Area_Name_Xovis = lu.area_name_xovis
    where kpi_id in (select distinct KPI_ID from {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_TYPES_D') }}
                     where KPI_TYPE_TECHNICAL = 'Passenger Flow KPI' and kpi_type_business = 'Check-in Performance KPI')
    and TIME_GRAIN NOT IN ('30 MIN')
    and ( lower(KPI_DIMENSIONS:Queue_Name::STRING) like '%flydubai%' or lu.AREA_WORKSTATION_ID  = 'T2 CI Area 1')
),

fact_data as (
    select * from uci_data
    union all
    select * from xovis_data
)

select *
from fact_data
{% if is_incremental() %}
where CAST(LOAD_DATE AS DATE) >= (
    select COALESCE(MAX(CAST(LOAD_DATE AS DATE)), DATE '1900-01-01')
    from {{ this }}
)
{% endif %}