{% snapshot aircraft_type_d %}

{{
    config(
      target_schema='FLIGHT',
      target_database='DTP_DATAMART',
      unique_key="concat(coalesce(ACT3, 'NULL'), '|', coalesce(ACT5, 'NULL'))",
      strategy='check',
      check_cols=['SEAT'],
      invalidate_hard_deletes=True,
    )
}}

-- this dimention is used to capture the seats from MDM via act3 and act5

with dxb
as
(
    select act3
        , act5
        , max(acfn) as acbt -- aircraft name
        , max(coalesce(acws, 0)) as acws
        , max(coalesce(seat, 0)) as seat
    from {{ source('ODMP_DXB_DBO', 'MDM_AIRCRAFT_TYPES') }} a 
    where _fivetran_deleted = 'FALSE'
    group by 1,2
), dwc
as
(
    select act3
        , act5
        , max(acfn) as acbt -- aircraft name
        , max(coalesce(acws, 0)) as acws
        , max(coalesce(seat, 0)) as seat
    from {{ source('ODMP_DWC_DBO', 'ACTTAB') }} a 
    where _fivetran_deleted = 'FALSE'
    group by 1,2
), dwc_m_dxb
As
(
    select dwc.act3
        , dwc.act5
        , dwc.acbt -- aircraft name
        , dwc.acws
        , dwc.seat
    from dwc left join dxb
    on coalesce(dwc.act3, '') = coalesce(dxb.act3, '') and coalesce(dwc.act5, '') = coalesce(dxb.act5, '')
    where dxb.seat is null
),

latest_aircraft_types AS (
    select * from dwc_m_dxb
    union 
    select * from dxb
)

-- Final output for the snapshot
SELECT *
FROM latest_aircraft_types

{% endsnapshot %} 