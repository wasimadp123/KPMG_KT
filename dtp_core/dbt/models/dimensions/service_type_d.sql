{{
    config(
        materialized='table',
        full_refresh=true,
        on_schema_change='fail'
    )
}}

-- Service Type Dimension - Truncate and Load Strategy

WITH combined_source AS (
    SELECT 
        URNO,
        STYP,
        SNAM,
        'DXB' AS HOPO
    FROM {{ source('ODMP_DXB_DBO', 'MDM_SERVICE_TYPES') }}
    
    UNION
    
    SELECT 
        URNO,
        STYP,
        SNAM,
        'DWC' AS HOPO
    FROM {{ source('ODMP_DWC_DBO', 'STYTAB') }}
),

source_data AS (
    SELECT
        URNO,
        STYP AS Service_Type_Code,
        SNAM AS Service_Type,
        HOPO AS Airport,
        CURRENT_TIMESTAMP() AS Load_Timestamp
    FROM combined_source
    WHERE STYP IS NOT NULL  -- Filter out records with null natural key components
),

acl_iata_codes AS (
    SELECT 
        s.URNO,
        s.Service_Type_Code,
        s.Service_Type,
        s.Airport,
        s.Load_Timestamp,
        l.DA_DESCRIPTION AS Nature_Description
    FROM source_data s
    LEFT JOIN {{ source('ACL_LOOKUPS', 'IATA_NATURE_CODE') }} l 
        ON s.Service_Type_Code = l.TYOP
)

SELECT * 
FROM acl_iata_codes
