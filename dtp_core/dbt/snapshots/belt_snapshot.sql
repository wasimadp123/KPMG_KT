{% snapshot l4_belt_d %}

{{
    config(
      target_schema='FLIGHT',
      target_database='DTP_DATAMART',
      unique_key="concat(coalesce(Belt_Name, 'NULL'), '|', coalesce(Airport, 'NULL'))",
      strategy='check',
      check_cols=['Terminal'],
      invalidate_hard_deletes=True,
    )
}}

with combined_source 
as
(
    select max(URNO) as urno
        , BNAM as Belt_Name
        , max(TERM) as term
        , max('DXB') as airport
    from  {{ source('ODMP_DXB_DBO', 'MDM_BELTS') }}
    group by 2
    union all
    select max(URNO) as urno
        , BNAM as Belt_Name
        , max(TERM) as term
        , max('DWC') as airport
    from  {{ source('ODMP_DWC_DBO', 'BLTTAB') }}
    group by 2
),source_data AS (
   select   a.urno
        , tm.DBT_SCD_ID AS Terminal_SK
        , a.Belt_Name
        , a.term as Terminal
        , a.airport as Airport
    from combined_source a left join {{ ref('l3_terminal_d') }} tm
    on a.term = tm.terminal_code and a.airport = tm.airport AND tm.DBT_VALID_TO IS NULL
)

SELECT * FROM source_data

{% endsnapshot %} 
