{% snapshot airlines_snapshot_staging %}

{{
    config(
        alias='airline_d_staging',
        target_schema='SNAPSHOTS',
        target_database='DTP_STAGING',
        unique_key="concat(coalesce(IATA_Code, 'NULL'), '|', coalesce(ICAO_Code, 'NULL'))",
        strategy='check',
        check_cols=['airline_name'],
        invalidate_hard_deletes=false
    )
}}

WITH afttab_rec AS (
    SELECT DISTINCT
        UPPER(TRIM(alc2)) AS alc2,
        UPPER(TRIM(alc3)) AS alc3
    FROM {{ source('ODMP_DXB_CDC_DBO', 'AFTTAB') }}

    UNION

    SELECT DISTINCT
        UPPER(TRIM(alc2)) AS alc2,
        UPPER(TRIM(alc3)) AS alc3
    FROM {{ source('ODMP_DWC_DBO', 'AFTTAB') }}
),
dxb AS (
    SELECT
      distinct  UPPER(TRIM(alc2)) as alc2, UPPER(TRIM(alc3)) as alc3, MAX(COALESCE(alfn, '')) AS alfn
    FROM  {{ source('ODMP_DXB_DBO', 'MDM_AIRLINES') }}
    GROUP BY 1, 2
),
dwc AS (
    SELECT
      distinct  UPPER(TRIM(alc2)) as alc2, UPPER(TRIM(alc3)) as alc3, MAX(COALESCE(alfn, '')) AS alfn
    FROM {{ source('ODMP_DWC_DBO', 'ALTTAB') }}
    GROUP BY 1, 2
),
dwcmdxb AS (
    SELECT
        dwc.alc2,
        dwc.alc3,
        dwc.alfn
    FROM dwc
    LEFT JOIN dxb
        ON COALESCE(dwc.alc2, '') = COALESCE(dxb.alc2, '')
       AND COALESCE(dwc.alc3, '') = COALESCE(dxb.alc3, '')
    WHERE dxb.alfn IS NULL
),
airline_dim_rec AS (
    SELECT UPPER(TRIM(IATA_Code)) as iata_code, UPPER(TRIM(ICAO_Code)) as icao_code,  UPPER(TRIM(Airline_Name)) as airline_name
    FROM DTP_STAGING.SNAPSHOTS.AIRLINE_D_Staging
),
chk_1_with_source AS (
    SELECT * FROM afttab_rec
    EXCEPT
    (
        SELECT alc2, alc3 FROM dxb
        UNION
        SELECT alc2, alc3 FROM dwcmdxb
    )
),
chk_2_with_airline_dim AS (
    SELECT * FROM chk_1_with_source
    EXCEPT
    SELECT iata_code, icao_code FROM airline_dim_rec
),
alfn_include as (
SELECT
    NULL as URNO,
    a.alc2 AS iata_code,
    a.alc3 AS icao_code,
    b.alfn AS airline_name,
    b.alfn as Airline_Name_Arabic,
    NULL AS Terminal,
    NULL AS PhoneNo,
    NULL AS Airport,
    NULL AS Country,
    NULL AS Founded_In,
    NULL AS Classification
FROM chk_2_with_airline_dim a
LEFT JOIN (
    SELECT alc2, alc3, alfn FROM dxb
    UNION ALL
    SELECT alc2, alc3, alfn FROM dwcmdxb
) b
    ON COALESCE(a.alc2, '') = COALESCE(b.alc2, '')
   AND COALESCE(a.alc3, '') = COALESCE(b.alc3, '')
),
combined_source as 
(
select * , 'AFTTAB' as data_source
from alfn_include 
union  
(
SELECT
    NULL as URNO,
    alc2 AS iata_code,
    alc3 AS icao_code,
    alfn AS airline_name,
    alfn as Airline_Name_Arabic,
    NULL AS Terminal,
    NULL AS PhoneNo,
    NULL AS Airport,
    NULL AS Country,
    NULL AS Founded_In,
    NULL AS Classification,
    'MDM' as data_source
from dxb
union
SELECT
    NULL as URNO,
    alc2 AS iata_code,
    alc3 AS icao_code,
    alfn AS airline_name,
    alfn as Airline_Name_Arabic,
    NULL AS Terminal,
    NULL AS PhoneNo,
    NULL AS Airport,
    NULL AS Country,
    NULL AS Founded_In,
    NULL AS Classification,
    'ALTTAB' as data_source
from dwcmdxb
)),
source_data AS (
SELECT
    a.URNO,
    a.iata_code,
    a.icao_code,
    a.airline_name,
    a.Airline_Name_Arabic,
    a.Terminal,
    a.PhoneNo,
    a.Airport,
    a.Country,
    a.Founded_In,
    a.Classification,
    a.data_source
    FROM combined_source a
)
SELECT * FROM source_data

{% endsnapshot %}