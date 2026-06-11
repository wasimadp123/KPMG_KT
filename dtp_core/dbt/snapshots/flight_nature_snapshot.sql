{% snapshot flight_nature_d %}

{{
    config(
      target_schema='FLIGHT',
      target_database='DTP_DATAMART',
      unique_key="concat(coalesce(Flight_Nature_Code, 'NULL'), '|', coalesce(Flight_Nature_Desc, 'NULL'), '|', coalesce(SubType, 'NULL'))",
      strategy='check',
      check_cols=['Flight_Nature_Code', 'Flight_Nature_Desc', 'SubType'],
      invalidate_hard_deletes=True,
    )
}}

-- For this snapshot, we will deduplicate rows with the same TTYP, TNAM, STYP combinations by taking most recent LSTU
-- and we will filter for non deleted, valid rows as usual

-- Step 0: Combine data from both sources
WITH combined_source AS (
    SELECT 
        URNO,
        TTYP,
        TNAM,
        STYP,
        RDEL,
        VATO,
        VAFR,
        LSTU
    FROM {{ source('ODMP_DXB_DBO', 'MDM_FLIGHT_NATURES') }}
    
    UNION
    
    SELECT 
        URNO,
        TTYP,
        TNAM,
        STYP,
        RDEL,
        VATO,
        VAFR,
        LSTU
    FROM {{ source('ODMP_DWC_DBO', 'NATTAB') }}
),

-- Step 1: Filter and rank records based on Flight Nature group (TTYP, TNAM, STYP)
ranked_flight_natures AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY TTYP, TNAM, STYP -- Deduplication key
            ORDER BY LSTU DESC, URNO DESC -- Most recent comes first, added URNO tie-breaker
        ) AS rn
    FROM combined_source
    WHERE RDEL IS NULL AND VATO IS NULL AND VAFR IS NOT NULL 
      AND TTYP IS NOT NULL AND TNAM IS NOT NULL AND STYP IS NOT NULL  -- Filter out records with null natural key components
),

-- Step 2: Keep only the top-ranked (most recent) row per deduplication group
source_data AS (
    SELECT
        URNO,
        TTYP AS Flight_Nature_Code,
        TNAM AS Flight_Nature_Desc,
        STYP AS SubType
    FROM ranked_flight_natures
    WHERE rn = 1
)

-- Step 3: Final output to snapshot
SELECT * FROM source_data

{% endsnapshot %} 
