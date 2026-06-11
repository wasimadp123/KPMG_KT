create or replace view DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_ROTATION_METRICS copy grants 
as (
with tows_count as (
    select airport,
           rotation_id,
           count(*) as total_tows_in_rotation
    from  DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T 
    where flight_direction not in ('A', 'D')
    group by airport, rotation_id
),
arrival_features as (
    select airport,
           rotation_id,
           flight_number as arrival_flight_number,
           service_type_code as arrival_service_type_code,
           flight_nature_code as arrival_flight_nature_code,
           terminal as arrival_terminal,
           actual_inblock_time_aibt_dubai,
           estimated_inblock_time_eibt_dubai,
           scheduled_inblock_time_sibt_dubai
    from DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T 
    where flight_direction = 'A'
),
departure_features as (
    select airport,
           rotation_id,
           flight_number as departure_flight_number,
           service_type_code as departure_service_type_code,
           flight_nature_code as departure_flight_nature_code,
           terminal as departure_terminal,
           actual_offblock_time_aobt_dubai,
           estimated_offblock_time_eobt_dubai,
           scheduled_offblock_time_sobt_dubai
    from DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T
    where flight_direction = 'D'
),

rkeys as (
    select airport,
           rotation_id 
    from DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T 
    group by  airport, rotation_id
)
select r.*,
       coalesce( tow.total_tows_in_rotation,0) as  total_tows_in_rotation,
       arrival_flight_number,
       departure_flight_number,
       case when (arrival_service_type_code is null and departure_service_type_code is null) then null 
            else concat(coalesce(arrival_service_type_code,''), '-', coalesce(departure_service_type_code,'')) end  as service_type_pair,
       case when (arrival_flight_nature_code is null and departure_flight_nature_code is null) then null 
            else concat(coalesce(arrival_flight_nature_code,''), '-', coalesce(departure_flight_nature_code,'')) end as nature_pair,
       case when (arrival_terminal is null and departure_terminal is null) then null 
            else concat(coalesce(arrival_terminal,''), '-', coalesce(departure_terminal,'')) end as terminal_pair,
       round(datediff(SECOND, a.actual_inblock_time_aibt_dubai, coalesce(de.actual_offblock_time_aobt_dubai, (SELECT MAX(LOAD_DATE) FROM DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T )) )/60.0,6) as total_actual_ground_duration_mins,
       round(datediff(SECOND, a.estimated_inblock_time_eibt_dubai, coalesce(de.estimated_offblock_time_eobt_dubai,(SELECT MAX(LOAD_DATE) FROM DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T )))/60.0,6) as total_estimated_ground_duration_mins,
       round(datediff(SECOND, a.scheduled_inblock_time_sibt_dubai, coalesce(de.scheduled_offblock_time_sobt_dubai, (SELECT MAX(LOAD_DATE) FROM DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T )))/60.0,6) as total_scheduled_ground_duration_mins
from rkeys r
left join tows_count tow on r.airport = tow.airport and r.rotation_id = tow.rotation_id 
left join arrival_features a on r.airport = a.airport and r.rotation_id = a.rotation_id     
left join departure_features de on r.airport = de.airport and r.rotation_id = de.rotation_id
);







