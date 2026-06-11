{% snapshot l4_gate_d %}

{{
    config(
      target_schema='FLIGHT',
      target_database='DTP_DATAMART',
      unique_key="concat(coalesce(Gate_Code, 'NULL'), '|', coalesce(Airport, 'NULL'))",
      strategy='check',
      check_cols=['Gate_Type'],
      invalidate_hard_deletes=True,
    )
}}

with combined_source 
as
(
    select max(urno) as urno
        , max(term) term
        , gnam as Gate_Code
        , max(null) as Concourse
        , max(GTID) as Gate_ID
        , max(GTYP) as Gate_Type
        , max(BUSG) as Bus_Gate_Available
        , max('DXB') as airport
    from  {{ source('ODMP_DXB_DBO', 'MDM_GATES') }}
    group by 3
    union all
    select max(urno) as urno
        , max(term) term
        , gnam as Gate_Code
        , max(null) as Concourse
        , max(GTID) as Gate_ID
        , max(GTYP) as Gate_Type
        , max(BUSG) as Bus_Gate_Available
        , max('DWC') as airport
    from  {{ source('ODMP_DWC_DBO', 'GATTAB') }}
    group by 3
), source_data AS (
    SELECT
        a.urno
        , b.dbt_scd_id as Terminal_SK
        , a.Gate_Code
        , a.Concourse
        , a.Gate_ID
        , a.Gate_Type
        , a.Bus_Gate_Available
        , a.airport
    FROM combined_source a
    LEFT JOIN {{ ref('l3_terminal_d') }} b on a.term = b.terminal_code and a.airport = b.airport AND b.DBT_VALID_TO IS NULL
)

SELECT * FROM source_data

{% endsnapshot %} 
