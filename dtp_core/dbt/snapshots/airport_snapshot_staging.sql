{% snapshot airport_snapshot_staging %}

{{
    config(
      alias='l2_airport_d_staging',
      target_schema='SNAPSHOTS',
      target_database='DTP_STAGING',
      unique_key="concat(coalesce(IATA_Code, 'NULL'), '|', coalesce(ICAO_Code, 'NULL'))",
      strategy='check',
      check_cols=['Airport_Name'],
      invalidate_hard_deletes= false
    )
}}


with dxb as
(
    select UPPER(TRIM(apc3)) as iata, UPPER(TRIM(apc4)) as icao, max(coalesce(apfn, '')) as airport_name
    from  {{ source('ODMP_DXB_DBO', 'MDM_AIRPORTS') }} a 
    where rdel is null and _fivetran_deleted = 'FALSE'
    group by 1,2
), 
dwc as
(
    select UPPER(TRIM(apc3)) as iata, UPPER(TRIM(apc4)) as icao, max(coalesce(apfn, '')) as airport_name
    from  {{ source('ODMP_DWC_DBO', 'APTTAB') }} a 
    where rdel is null and _fivetran_deleted = 'FALSE'
    group by 1,2
), 
dwcmdxb as
(
    select dwc.iata, dwc.icao, dwc.airport_name
    from dwc left join dxb on coalesce(dwc.iata, '') = coalesce(dxb.iata, '') and coalesce(dwc.icao, '') = coalesce(dxb.icao, '')
    where dxb.airport_name is null
), 
aft as (
    select  distinct UPPER(TRIM(org3)) as iata_code, UPPER(TRIM(org4)) as icao_code
    from  {{ source('ODMP_DWC_DBO', 'AFTTAB') }}
    where COALESCE(org3, org4) IS NOT NULL
    union 
    select distinct UPPER(TRIM(org3)) as iata_code, UPPER(TRIM(org4)) as icao_code
    from {{ source('ODMP_DXB_CDC_DBO', 'AFTTAB') }}
    where COALESCE(org3, org4) IS NOT NULL
), 
aft_include as (
    select * from aft 
    except 
    select distinct  iata as iata_code, icao as icao_code from dxb
    except
    select distinct  iata as iata_code, icao as icao_code from dwcmdxb
    except 
    select distinct iata_code,  icao_code from DTP_STAGING.SNAPSHOTS.L2_AIRPORT_D_STAGING
), 
combined_source AS (
    select null URNO
        , null City_SK
        , iata APC3
        , icao APC4
        , airport_name APFN
        , airport_name APFN_AR
        , null APTT
        , null TZON
        , null TZONE
        , 'MDM' as data_source
    from dwcmdxb
    union
    select null URNO
        , null City_SK
        , iata APC3
        , icao APC4
        , airport_name APFN
        , airport_name APFN_AR
        , null APTT
        , null TZON
        , null TZONE
        , 'APTTAB' as data_source
    from dxb
    union
    select null URNO
        , null City_SK
        , iata_code as APC3
        , icao_code as APC4
        , null  APFN
        , null APFN_AR
        , null APTT
        , null TZON
        , null TZONE
        , 'AFTTAB' as data_source
    from aft_include
),

source_data AS (
    SELECT
        a.URNO,
        a.City_SK,
        a.APC3 AS IATA_Code,
        a.APC4 AS ICAO_Code,
        a.APFN AS Airport_Name,
        a.APFN_AR AS Airport_Name_Arabic,
        a.APTT AS Classification,
        a.TZON AS Timezone_UTC_Offset,
        a.TZONE AS Timezone,
        a.data_source
    FROM combined_source a
)

-- Step 6: Final output for dbt snapshot
SELECT * FROM source_data

{% endsnapshot %} 