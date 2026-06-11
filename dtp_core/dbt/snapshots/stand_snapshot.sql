{% snapshot l4_stand_d %}

{{
    config(
      target_schema='FLIGHT',
      target_database='DTP_DATAMART',
      unique_key="concat(coalesce(stand_code, 'NULL'), '|', coalesce(Airport, 'NULL'))",
      strategy='check',
      check_cols=['Stand_Type'],
      invalidate_hard_deletes=True,
    )
}}

-- dummy comment

with source_data
as
(
    select max(URNO) URNO
        , (select dbt_scd_id from {{ ref('l2_airport_d') }} where iata_code = 'DXB' and (data_source is null or data_source = 'MDM') and dbt_valid_to is null order by dbt_valid_from desc limit 1) as Airport_SK
        , pnam as stand_code
        , max(MXAC) as Size_Code
        , max(ZONE) as ZONE
        , max(BRGS) as Bridge_Status
        , max(FULS) as Fuel_Pit_Status
        , max(GPUS) as GPU_Status
        , max(TAXI) as Taxiway
        , max(ACGR) as Aircraft_Group
        , max(term) as Terminal
        , max(LLNG) as Longitude
        , max(LLAT) as Latitude
        , max(STTY) as Stand_Type
        , max(ACUS) as ACU_Status
        , max(null) as Gate
        , max(LBEA) as Bearing_Angle
        , max(null) as Orientation
        , max(null) as Concourse
        , max(null) Apron
        , max('DXB') Airport
    from  {{ source('ODMP_DXB_DBO', 'MDM_PARKING_STANDS') }}
    WHERE PNAM IS NOT NULL
    group by 2,3
    union all
    select max(URNO) URNO
        , (select dbt_scd_id from {{ ref('l2_airport_d') }} where iata_code = 'DWC' and (data_source is null or data_source = 'MDM') and dbt_valid_to is null order by dbt_valid_from desc limit 1) as Airport_SK
        , pnam as stand_code
        , max(MXAC) as Size_Code
        , max(ZONE) as ZONE
        , max(BRGS) as Bridge_Status
        , max(FULS) as Fuel_Pit_Status
        , max(GPUS) as GPU_Status
        , max(TAXI) as Taxiway
        , max(ACGR) as Aircraft_Group
        , max(term) as Terminal
        , max(LLNG) as Longitude
        , max(LLAT) as Latitude
        , max(STTY) as Stand_Type
        , max(ACUS) as ACU_Status
        , max(null) as Gate
        , max(LBEA) as Bearing_Angle
        , max(null) as Orientation
        , max(null) as Concourse
        , max(null) Apron
        , max('DWC') Airport
    from  {{ source('ODMP_DWC_DBO', 'PSTTAB') }}
    WHERE PNAM IS NOT NULL
    group by 2,3
)

SELECT * FROM source_data

{% endsnapshot %} 
