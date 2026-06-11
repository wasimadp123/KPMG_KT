{% snapshot aircraft_d %}

{{
    config(
      target_schema='FLIGHT',
      target_database='DTP_DATAMART',
      unique_key='Registration',
      strategy='check',
      check_cols=['No_Seats', 'Mtow'],
      invalidate_hard_deletes=True,
    )
}}

with dxb
as
(

    select REGN
        , max(alc2) alc2
        , max(alc3) alc3 
        , max(cast(coalesce(MTOW,0) as int)) as MTOW 
        , max(coalesce(seab, 0) + coalesce(seae, 0) + coalesce(seaf, 0) + coalesce(sea2, 0)) as seats
        , max(a._fivetran_id) as dbt_scd_id
    from  {{ source('ODMP_DXB_DBO', 'MDM_AIRCRAFTS') }} a 
    where rdel is null and _fivetran_deleted = 'FALSE'
    group by 1
), dwc
as
(
    select REGN
        , NULL alc2
        , NULL alc3 
        , max(cast(coalesce(MTOW,0) as int)) as MTOW 
        , max(coalesce(seab, 0) + coalesce(seae, 0) + coalesce(seaf, 0)) as seats
        , max(a._fivetran_id) as dbt_scd_id
    from  {{ source('ODMP_DWC_DBO', 'ACRTAB') }} a 
    where rdel is null and _fivetran_deleted = 'FALSE'
    group by 1,2,3
), dwcmdxb
as
(
    select dwc.REGN
        , dwc.alc2
        , dwc.alc3 
        , dwc.MTOW 
        , dwc.seats
        , dwc.dbt_scd_id
    from dwc left join dxb
    on dwc.REGN = dxb.REGN
    where dxb.REGN is null
), combined_aircrafts AS (
    select REGN
        , alc2
        , alc3 
        , MTOW 
        , case when seats = 0 then null else seats end seats
        , dbt_scd_id 
    from dwcmdxb
    union 
    select REGN
        , alc2
        , alc3 
        , MTOW 
        , case when seats = 0 then null else seats end seats
        , dbt_scd_id  
    from dxb 
),

-- Step 4: Join the deduplicated aircrafts with additional tables (airlines, aircraft types)
source_data AS (
    SELECT
        -- a.URNO,
        -- join with airlines snapshot for Airline_SK
        b.DBT_SCD_ID AS Airline_SK,
        -- a.ACT3 AS IATA_Code,
        -- a.ACT5 AS ICAO_Code,
        -- join with aircraft types snapshot for additional columns required
        NULL AS Body_Type,
        a.REGN AS Registration,
        NULL AS Engine_Type,
        NULL AS Height,
        NULL AS Aircraft_Length, -- replaced "Length" due to compilation error (reserved word)
        NULL AS Wingspan,
        a.seats AS No_Seats,
        NULL AS Owner,
        NULL AS No_Seats_Y,
        NULL AS No_Seats_J,
        NULL AS No_Seats_F,
        NULL AS Serial_No,
        a.MTOW AS Mtow,
        a.seats AS Nose
    FROM combined_aircrafts a
    LEFT JOIN {{ ref('airline_d') }} b on coalesce(a.alc2, '') = coalesce(b.iata_code, '') and coalesce(a.alc3, '') = coalesce(b.icao_code, '') and b.dbt_valid_to is null
 
    -- NOTE: using "ref" creates a dependency on aircraft_types_d and airlines_snapshot, so running dbt snapshot will always run those snapshots first before aircraft_snapshot (this script)
)
 
-- Step 5: Final output for the snapshot to consume
SELECT *
FROM source_data

{% endsnapshot %} 
