{{
    config(
        materialized='table',
        full_refresh=true,
        on_schema_change='fail'
    )
}}

-- truncate and load dtp_datamart.flight.incr_urnos

with dxb_movement
as
(
    select * from DTP_DATAMART.FLIGHT.FLIGHT_MOVEMENT_F where "Airport" = 'DXB'
), dwc_movement
as
(
    select * from DTP_DATAMART.FLIGHT.FLIGHT_MOVEMENT_F where "Airport" = 'DWC'
), dwc_afttab
as
(
    SELECT
       afttab.* -- Select all columns from your table
        FROM
           (
               SELECT
                   A.*,
                   ROW_NUMBER() OVER (PARTITION BY URNO ORDER BY lstu DESC) as rn
               FROM {{ source('ODMP_DWC_DBO', 'AFTTAB') }} A
               where rdel is null and _fivetran_deleted = 'False'
           ) AS afttab
        WHERE
           rn = 1
), added_urnos
as
(
    select a.urno, 'DXB' as hopo, null as Flight_Movement_SK
    from {{ source('ODMP_DXB_CDC_DBO', 'AFTTAB') }} A left join dxb_movement b
    on a.urno = b.urno
    where b.urno is null
    and cast(case when A.ADID = 'A' then A.STOA else A.STOD end as date) >= '2022-06-30' and a.rdel is null and a._fivetran_deleted = 'False'
    union all
    select a.urno, 'DWC' as hopo, null as Flight_Movement_SK
    from dwc_afttab A left join dwc_movement b
    on a.urno = b.urno
    where b.urno is null
    and cast(case when A.ADID = 'A' then A.STOA else A.STOD end as date) >= '2022-06-30' and a.rdel is null and a._fivetran_deleted = 'False'
), updated_urnos
as
(
    select a.urno, 'DXB' as hopo, b."Flight_Movement_SK" as Flight_Movement_SK
    from {{ source('ODMP_DXB_CDC_DBO', 'AFTTAB') }} A join dxb_movement b
    on a.urno = b.urno
    where coalesce(b.lstu, cast('2000-01-01' as datetime)) <> a.lstu
    union all
    select a.urno, 'DWC' as hopo, b."Flight_Movement_SK" as Flight_Movement_SK
    from dwc_afttab A join dwc_movement b
    on a.urno = b.urno
    where coalesce(b.lstu, cast('2000-01-01' as datetime)) <> a.lstu
    union 
    select f.urno, f."Airport" as hopo, f."Flight_Movement_SK" as Flight_Movement_SK
    from DTP_DATAMART.FLIGHT.FLIGHT_MOVEMENT_F f
    left join {{ source('DTP_DATAMART_FLIGHT', 'OPERATIONAL_STATUS_D') }} o on f."Flight_Operational_Status_SK" = o.operational_status_sk
    where f."Flight_Scheduled_Time" >= TO_TIMESTAMP_NTZ(TO_VARCHAR(CURRENT_DATE -1 ) || ' 00:00:00') 
    and f."Flight_Scheduled_Time"  <= TO_TIMESTAMP_NTZ(TO_VARCHAR(CURRENT_DATE) || ' 00:00:00') and o.operational_status_code in ('N', 'X')
),
loatab_dxb_urno as (
    select flnu , max(lstu) as latest_time from {{ source('ODMP_DXB_CDC_DBO', 'LOATAB') }} group by 1 
),
loatab_dwc_urno as (
    select flnu , max(lstu) as latest_time from {{ source('ODMP_DWC_DBO', 'LOATAB') }} group by 1
),
loatab_updated_urnos as (
    select a.urno, 'DXB' as hopo, b."Flight_Movement_SK" as Flight_Movement_SK
    from {{ source('ODMP_DXB_CDC_DBO', 'AFTTAB') }} A 
    join dxb_movement b on a.urno = b.urno
    join loatab_dxb_urno c on c.flnu = b.urno and c.latest_time >= a.lstu
    where b.AIRLINE_GROUP = 'OAL'
    union all
    select a.urno, 'DWC' as hopo, b."Flight_Movement_SK" as Flight_Movement_SK
    from dwc_afttab A 
    join dwc_movement b on a.urno = b.urno
    join loatab_dwc_urno c on c.flnu = b.urno and c.latest_time >= a.lstu
    where b.AIRLINE_GROUP = 'OAL'
),
 max_dates AS (
    SELECT
        LEAST(
            CONVERT_TIMEZONE('UTC','Asia/Dubai',cast((SELECT MAX(_fivetran_synced) FROM  {{ source('ODMP', 'DANS_SET')}}) AS TIMESTAMP_NTZ)),
            (SELECT MAX("Load_Date") FROM DTP_DATAMART.FLIGHT.FLIGHT_MOVEMENT_F)
        ) AS cutoff_ts
),dans_update
as (
    select distinct dans.urno, dans.hopo, f."Flight_Movement_SK" as Flight_Movement_SK
    from {{ source('ODMP', 'DANS_SET') }}  dans
    inner join DTP_DATAMART.FLIGHT.FLIGHT_MOVEMENT_F f on f."Airport" = dans.hopo and f.urno = dans.urno
    where dans._fivetran_synced >= (select to_date(max(cutoff_ts)) from max_dates ) 
)

select * from added_urnos
union 
select * from updated_urnos
union 
select * from dans_update
union 
select * from loatab_updated_urnos