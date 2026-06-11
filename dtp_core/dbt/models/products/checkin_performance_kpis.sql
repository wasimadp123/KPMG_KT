{{
   config(
        materialized='incremental',
        unique_key= 'UNIQUE_ID',
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        database='DTP_SEMANTIC',
        schema='CHECKIN_PERFORMANCE'
   )
}}

  select 
    UNIQUE_ID ,
    DATE ,
    GRAIN ,
    TIME_BUCKET ,
    KPI_NAME ,
    DESK_ID ,
    STAFF_ID ,
    IDENTIFIER ,
    CHECKIN_CHANNEL ,
    TERMINAL ,
    fwa.area_workstation_id as  AREA_GROUP,
    FLIGHT_NUMBER ,
    DESTINATION_IATA ,
    CITY ,
    COUNTRY ,
    SCHEDULED_TIME_OF_DEPARTURE ,
    PRODUCT_CATEGORY ,
    COMPLEX_DESTINATION ,
    NUMERATOR ,
    DENOMINATOR ,
    LOAD_DATE 
  FROM {{ ref('checkin_performance_kpis_f') }} cip 
  LEFT JOIN {{source('DTP_DATAMART_UNIFIEDCHECKIN', 'FZDCS_WORKSTATION_AREA_D')}} fwa
  ON cip.AREA_GROUP_SCD_ID = fwa.DBT_SCD_ID
  {% if is_incremental() %}
  AND CAST(cip.LOAD_DATE AS DATE) >=
      (SELECT COALESCE(MAX(LOAD_DATE), DATE '1900-01-01') FROM {{ this }})
  {% endif %}