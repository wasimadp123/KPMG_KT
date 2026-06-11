{{
    config(
        materialized='table',
        full_refresh=true,
        on_schema_change='fail'
    )
}}

-- City Dimension - Truncate and Load Strategy
--test to check logic is working--

WITH source_data AS (
    select urno, ccde, city, city as c_arab, ctry_zone, ctry, rgon, md5(concat(f_id, urno)) as dbt_scid, current_date() as u_at, current_date() as v_from, null as v_to
    from 
    (
        select ccde, city, city as c_arab, max(upper(left(ctry,3))) as ctry_zone, max(ctry) as ctry, max(rgon) as rgon, max(_fivetran_id) as f_id, max(urno) as urno
        FROM {{ source('ODMP_DXB_DBO', 'MDM_AIRPORTS') }}
        group by 1,2,3
    ) a
)

SELECT * FROM source_data
