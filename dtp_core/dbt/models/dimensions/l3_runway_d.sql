{{
    config(
        materialized='table',
        full_refresh=true,
        on_schema_change='fail'
    )
}}

-- Runway Dimension - Truncate and Load Strategy

with dxb
as
(
    select (select dbt_scd_id from {{ ref('l2_airport_d') }} where iata_code = 'DXB' and (data_source is null or data_source = 'MDM') and dbt_valid_to is null order by dbt_valid_from desc limit 1) as hopo
        , rnum, rnam , 'DXB' as airport, max(RTYP) as RTYP, max(a._fivetran_id) as dbt_scd_id
    from  {{ source('ODMP_DXB_DBO', 'MDM_RUNWAYS') }} a 
    where rdel is null and _fivetran_deleted = 'FALSE'
    group by 1,2,3,4
), dwc 
as
(
    select (select dbt_scd_id from {{ ref('l2_airport_d') }} where iata_code = 'DWC' and (data_source is null or data_source = 'MDM') and dbt_valid_to is null order by dbt_valid_from desc limit 1) as hopo
        , rnum, rnam , 'DWC' as airport, max(RTYP) as RTYP, max(a._fivetran_id) as dbt_scd_id
    from  {{ source('ODMP_DWC_DBO', 'RWYTAB') }} a 
    where rdel is null and _fivetran_deleted = 'FALSE'
    group by 1,2,3,4
), dwcmdxb
as
(
    select dwc.hopo, dwc.rnum, dwc.rnam, dwc.airport, dwc.RTYP, dwc.dbt_scd_id
    from dwc left join dxb on coalesce(dwc.rnam, '') = coalesce(dxb.rnam, '') 
    where dxb.dbt_scd_id is null
), combined
as
(
    select hopo as airport_sk
        , rnum as runway_code
        , rnam as runway_name
        , RTYP as runway_type
        , airport as airport
        , dbt_scd_id as dbt_scd_id
        , current_date() as dbt_updated_at
        , current_date() as dbt_valid_from
        , null as dbt_valid_to
    from dwcmdxb
    union
    select hopo as airport_sk
        , rnum as runway_code
        , rnam as runway_name
        , RTYP as runway_type
        , airport as airport
        , dbt_scd_id as dbt_scd_id
        , current_date() as dbt_updated_at
        , current_date() as dbt_valid_from
        , null as dbt_valid_to
    from dxb 
)

select *
from combined 
