{{
    config(
        materialized='table',
        full_refresh=true,
        on_schema_change='fail'
    )
}}

with modl as 

(
    select a.urno,a.scheduled_time_utc,a.flight_number,a.aircraft_registration, a.seat_count, total_passengers
    from DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_T a 
),capa as

(
    select * from DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.CAPA.CAPA_SEAT_LOOKUP 
    qualify row_number() over (partition by ac_reg order by ac_reg) = 1
), fm_dup
as
(
    select "URNO", "Airport", count(*) records_count
    from dtp_datamart.flight.flight_movement_f
    group by 1,2
    having count(*) > 1
), fl_dup
as
(
    select urno, airport, count(*) records_count
    from dtp_semantic.flight_load.flight_load_t
    group by 1,2
    having count(*) > 1
), fe_dup
as
(
    select urno, airport, count(*) records_count
    from dtp_semantic.flight_events.flight_events_t
    group by 1,2
    having count(*) > 1
)

select 'Flight Movement Duplication' as test_type, count(*) as records_count, case when count(*) = 0 then 'PASSED' else 'FAILED' end as test_status
from fm_dup
union all
select 'Flight Load Duplication' as test_type, count(*) as records_count, case when count(*) = 0 then 'PASSED' else 'FAILED' end as test_status
from fl_dup
union all
select 'Flight Events Duplication' as test_type, count(*) as records_count, case when count(*) = 0 then 'PASSED' else 'FAILED' end as test_status
from fe_dup
union all
select 'Capa Seats Check' as test_type, count(*) as records_count, case when count(*) = 0 then 'PASSED' else 'FAILED' end as test_status
from modl a left join capa as b on a.aircraft_registration=b.ac_reg
where seat_count=0 and coalesce(b.seats,0) <> 0 and coalesce(total_passengers,0) <= coalesce(b.seats,0) and left(scheduled_time_utc,7) > '2023-06'