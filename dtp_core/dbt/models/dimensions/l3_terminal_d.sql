{{
    config(
        materialized='table',
        full_refresh=true,
        on_schema_change='fail'
    )
}}

-- Terminals Dimension - Truncate and Load Strategy

SELECT
    a.URNO,
    (select dbt_scd_id from {{ ref('l2_airport_d') }} where IATA_CODE = 'DXB' and (data_source is null or data_source = 'MDM') and dbt_valid_to is null order by dbt_valid_from desc limit 1) AS Airport_SK,
    a.TERM AS Terminal_Code,
    a.ENAM AS Terminal_Name,
    'DXB' AS Airport,
    md5(concat('DXB Terminal', a.ENAM)) as dbt_scd_id,
    current_date() as dbt_updated_at,
    current_date() as dbt_valid_from,
    null as dbt_valid_to
FROM {{ source('ODMP_DXB_DBO', 'MDM_TERMINALS') }} a
WHERE a.TERM IS NOT NULL  
union all
select NULL as URNO
    , (select dbt_scd_id from {{ ref('l2_airport_d') }} where IATA_CODE = 'DWC' and (data_source is null or data_source = 'MDM') and dbt_valid_to is null order by dbt_valid_from desc limit 1) as airport_Sk
    , '0' as Terminal_Code
    , 'DWC Terminal' as Terminal_Name
    , 'DWC' as Airport
    , md5('DWC Terminal') as dbt_scd_id
    , current_date() as dbt_updated_at
    , current_date() as dbt_valid_from
    , null as dbt_valid_to
