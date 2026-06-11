-- add rkey column

alter table dtp_semantic.flight_events.flight_events_t add column rkey int;
alter table dtp_semantic.flight_events.flight_events_t add column terminal_pair varchar(30);
alter table dtp_semantic.flight_events.flight_events_t add column arrival_urno int;
alter table dtp_semantic.flight_events.flight_events_t add column departure_urno int;
ALTER TABLE dtp_semantic.flight_events.flight_events_t DROP COLUMN RUNWAY_EXIT_TIME;

-- historical load procedure
CREATE OR REPLACE PROCEDURE DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T_LOAD_HISTORY()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS 
begin
truncate table dtp_semantic.flight_events.flight_events_t;

insert into dtp_semantic.flight_events.flight_events_t
with f_events
as
(
    select f."Flight_Movement_SK"
        , f."Event_Code"
        , f."Event_Desc"
        , f."Timestamp_Code"
        , f."Timestamp_Type_Desc" as TIMESTAMP_TYPE_DESC
        , f."Data_Source"
        , f."Event_Timestamp" as "Event_Timestamp"
        , f."Load_Date" as "Load_Date"
    from dtp_datamart.flight.flight_events_f f 
), events_pvt
as
(
    SELECT
        "Flight_Movement_SK",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Established on final'
           THEN "Event_Timestamp" END) AS "Established on final",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Estimated landing time (ELDT)'
           THEN "Data_Source" END) AS "ELDT_Data_Source",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual in-block time (AIBT)'
           THEN "Data_Source" END) AS "AIBT_Data_Source",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Estimated off-block time (EOBT)'
           THEN "Data_Source" END) AS "EOBT_Data_Source",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Estimated in-block time (EIBT)'
           THEN "Data_Source" END) AS "EIBT_Data_Source",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual off-block time (AOBT)'
           THEN "Data_Source" END) AS "AOBT_Data_Source",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual in-block time (AIBT)'
           THEN "Event_Timestamp" END) AS "Actual in-block time (AIBT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Scheduled take off time (STOT)'
           THEN "Event_Timestamp" END) AS "Scheduled take off time (STOT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Target off-block time (TOBT)'
           THEN "Event_Timestamp" END) AS "Target off-block time (TOBT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual take-off time (ATOT)'
           THEN "Event_Timestamp" END) AS "Actual take-off time (ATOT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Estimated off-block time (EOBT)'
           THEN "Event_Timestamp" END) AS "Estimated off-block time (EOBT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Scheduled in-block time (SIBT)'
           THEN "Event_Timestamp" END) AS "Scheduled in-block time (SIBT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual start up approval time (ASAT)'
           THEN "Event_Timestamp" END) AS "Actual start up approval time (ASAT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Taxi clearance issuance time'
           THEN "Event_Timestamp" END) AS "Taxi clearance issuance time",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Estimated landing time (ELDT)'
           THEN "Event_Timestamp" END) AS "Estimated landing time (ELDT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Scheduled off-block time (SOBT)'
           THEN "Event_Timestamp" END) AS "Scheduled off-block time (SOBT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual off-block time (AOBT)'
           THEN "Event_Timestamp" END) AS "Actual off-block time (AOBT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Estimated take-off time (ETOT)'
           THEN "Event_Timestamp" END) AS "Estimated take-off time (ETOT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Target Start up approval time (TSAT)'
           THEN "Event_Timestamp" END) AS "Target Start up approval time (TSAT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Calculated take off time (CTOT)'
           THEN "Event_Timestamp" END) AS "Calculated take off time (CTOT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual landing time (ALDT)'
           THEN "Event_Timestamp" END) AS "Actual landing time (ALDT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Estimated Taxi end time'
           THEN "Event_Timestamp" END) AS "Estimated Taxi end time",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Taxi clearance request time'
           THEN "Event_Timestamp" END) AS "Taxi clearance request time",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual start up request time (ASRT)'
           THEN "Event_Timestamp" END) AS "Actual start up request time (ASRT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Request to take off time (RTOT)'
           THEN "Event_Timestamp" END) AS "Request to take off time (RTOT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Estimated in-block time (EIBT)' and "Event_Timestamp" is not null 
           THEN "Event_Timestamp" END) AS "Estimated in-block time (EIBT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Runway exit time'
           THEN "Event_Timestamp" END) AS "Runway exit time",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Taxi start time'
           THEN "Event_Timestamp" END) AS "Taxi start time",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Taxi end time'
           THEN "Event_Timestamp" END) AS "Taxi end time",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Runway entry time'
           THEN "Event_Timestamp" END) AS "Runway entry time",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Estimated Taxi Out Time (EXOT)'
           THEN "Event_Timestamp" END) AS "Estimated Taxi Out Time (EXOT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual Taxi Out Time (AXOT)'
           THEN "Event_Timestamp" END) AS "Actual Taxi Out Time (AXOT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Estimated Taxi In Time (EXIT)'
           THEN "Event_Timestamp" END) AS "Estimated Taxi In Time (EXIT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual Taxi In Time (AXIT)'
           THEN "Event_Timestamp" END) AS "Actual Taxi In Time (AXIT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual ready to depart time (potential)'
           THEN "Event_Timestamp" END) AS "Actual ready to depart time (potential)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Target take-off time (TTOT)'
           THEN "Event_Timestamp" END) AS "Target take-off time (TTOT)"
        --,"Load_Date"
    FROM f_events
    GROUP BY
        "Flight_Movement_SK"
        --,"Load_Date"
), flight_rkey 
as 
(
    select fm."Airport", fm."Rotation_ID" as rkey, fm.urno as arrival_urno, fm2.urno as departure_urno, fm."Terminal_SK" as arrival_terminal, fm2."Terminal_SK" as departure_terminal from
    (select "Airport", "Rotation_ID", urno, "Terminal_SK" from DTP_DATAMART.FLIGHT.FLIGHT_MOVEMENT_F  where "Movement_Type"='A') fm
    left join 
    (select "Airport", "Rotation_ID", urno, "Terminal_SK" from DTP_DATAMART.FLIGHT.FLIGHT_MOVEMENT_F  where "Movement_Type"='D') fm2
    on fm."Airport"=fm2."Airport" and fm."Rotation_ID"=fm2."Rotation_ID" order by 2
), final_events
As
(
    select FM."Airport"
        , AL.IATA_CODE as "Airline IATA"
        , AL.ICAO_CODE as "Airline ICAO"
        , AL.AIRLINE_NAME as "Airline Name"
        , FM."Flight_Number" as "Flight number"
        , FM."Callsign" as "Flight Callsign"
        , FM.urno as "URNO"
        , FR.TTYP as flight_nature_code
        , FR.TNAM as "Flight Nature"
        , ST.SERVICE_TYPE_CODE as "Service Type Code"
        , ST.SERVICE_TYPE as "Service Type"
        , fm."Movement_Type" as "Movement Type"
        , case when FM."Movement_Type" = 'D' then air.IATA_CODE else air2.iata_code end as "Origin/Destination IATA"
        , case when FM."Movement_Type" = 'D' then air.icao_code else air2.icao_code end as "Origin/Destination ICAO"
        , las_act3 as "Aircraft type - IATA"
        , las_act5 as "Aircraft type - ICAO"
        , las_regn As "Aircraft registration"
        , case when FM."Movement_Type" = 'D' then gd.gate_code else null end as "Departure Gate"
        , tr.terminal_code as "Terminal"
        , tr.terminal_name
        , std.stand_code as "Stand"
        , con.concourse as "Concourse"
        , rn.runway_name as "Runway"
        , FM."Rotation_ID" as "Rotation Key"
        , FM."Flight_Scheduled_Time"
        , FM."Flight_Actual_Time"
        , F."Established on final"
        , F."Estimated landing time (ELDT)"
        , F."ELDT_Data_Source"
        , F."Actual landing time (ALDT)"
        , F."Scheduled in-block time (SIBT)"
        , F."Estimated in-block time (EIBT)"
        , F."EIBT_Data_Source"
        , F."Actual in-block time (AIBT)"
        , F."AIBT_Data_Source"
        , coalesce(F."Actual start up request time (ASRT)", CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(fm.dans_asrt, 23) || ' +00:00')) AS TIMESTAMP_LTZ) ) as "Actual start up request time (ASRT)"
        , F."Target Start up approval time (TSAT)"
        , coalesce(F."Actual start up approval time (ASAT)", CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(fm.dans_asat, 23) || ' +00:00')) AS TIMESTAMP_LTZ)) as "Actual start up approval time (ASAT)"
        , F."Scheduled off-block time (SOBT)"
        , F."Estimated off-block time (EOBT)"
        , F."EOBT_Data_Source"
        , F."Target off-block time (TOBT)"
        , F."Actual off-block time (AOBT)"
        , F."AOBT_Data_Source"
        , F."Calculated take off time (CTOT)"
        , F."Request to take off time (RTOT)"
        , F."Scheduled take off time (STOT)"
        , F."Estimated take-off time (ETOT)"
        , F."Target take-off time (TTOT)"
        , F."Actual take-off time (ATOT)"
        , od.operational_status_code as "Operational Status"
        , FM."Runway_Exit_Location"
        , FM."Runway_Entry_Location"
        , FM."Runway_Exit_Time" as "Runway exit time"
        , F."Taxi clearance request time"
        , F."Taxi clearance issuance time"
        , F."Taxi start time"
        , F."Estimated Taxi end time"
        , F."Taxi end time"
        , FM."Runway_Entry_Time" as "Runway entry time"
        , FM.Edge_Case_Ind as "Flag for edge case"
        , FM."Estimated Taxi Out Time (EXOT)" as "Estimated Taxi Out Time (EXOT)"
        , FM."Actual Taxi Out Time (AXOT)" as "Actual Taxi Out Time (AXOT)"
        , FM."Estimated Taxi In Time (EXIT)" as"Estimated Taxi In Time (EXIT)"
        , FM."Actual Taxi In Time (AXIT)" as "Actual Taxi In Time (AXIT)"
        , fm.div_status as diverted_flag
        , FM."Diversion_Status"
        , FM."Diversion_Station"
        , FM."Landing_Clearance_Issued"
        , FM."Missed_Approach_Time"
        , FM.WAKE_CATEGORY as "Wake Category"
        , FM."Delay_Code" as "Delay Code"
        , FM."Approach_Type"
        , FM."Route"
        , FM."Standard_Arrival_Route"
        , F."Actual ready to depart time (potential)"
        , case when od.operational_status_code = 'X' Then FM."Cancellation_Time" else null end as "Cancellation_Time"
        , FM."Load_Date"
    from DTP_DATAMART.FLIGHT.Flight_Movement_F FM left Join events_pvt F on FM."Flight_Movement_SK" = F."Flight_Movement_SK"
    left join DTP_DATAMART.FLIGHT.AIRLINE_D AL on AL.DBT_SCD_ID = FM."Airline_SK" 
    left join DTP_DATAMART.FLIGHT.SERVICE_TYPE_D ST on FM."Service_Type_SK" = ST.service_type_code
    left join dtp_datamart.flight.L2_AIRPORT_D air on fm."Destination_SK" = air.dbt_scd_id
    left join dtp_datamart.flight.L2_AIRPORT_D air2 on fm."Origin_SK" = air2.dbt_scd_id
    left join dtp_datamart.flight.aircraft_d AR on FM."Aircraft_SK" = AR.DBT_SCD_ID
    left join dtp_datamart.flight.aircraft_type_d ad on fm.aircaft_type_sk = ad.dbt_scd_id
    left join dtp_datamart.flight.flight_natures_new_d fr on FM."Flight_Nature_SK" = fr.TTYP
    left join dtp_datamart.flight.l4_gate_d gd on FM."Gate_SK" = gd.dbt_scd_id
    left join dtp_datamart.flight.operational_status_d od on od.operational_status_sk = FM."Flight_Operational_Status_SK"
    left join dtp_datamart.flight.l3_terminal_d tr on tr.dbt_scd_id = FM."Terminal_SK"
    left join dtp_datamart.flight.l4_stand_d std on std.dbt_scd_id = FM."Stand_SK"
    left join dtp_staging.odmp.concourse_to_gate_mapping con on std.stand_code = con.stand 
    left join dtp_datamart.flight.l3_runway_d rn on rn.dbt_scd_id = FM."Runway_SK" 
)
select distinct F."Airport" as airport
    , "Airline IATA" as airline_IATA
    , "Airline ICAO" as airline_ICAO
    , "Airline Name" as airline_name
    , "Flight number" as flight_number
    , "Flight Callsign" as flight_callsign
    , F."URNO" as URNO
    , flight_nature_code
    , "Flight Nature" as flight_nature 
    , "Service Type Code" as service_type_code
    , "Service Type" as service_type
    , "Movement Type" as flight_direction
    , "Origin/Destination IATA" as flight_origin_destination_IATA
    , "Origin/Destination ICAO" as flight_origin_destination_ICAO
    , "Operational Status" as operational_status 
    , m."Flight_Scheduled_Time" as BLOCK_SCHEDULE_TIME_DUBAI
    , m."Flight_Actual_Time" as BLOCK_ACTUAL_TIME_DUBAI
    , "Flag for edge case" as edge_case_flag
    , "Aircraft type - IATA" as aircraft_type_IATA
    , "Aircraft type - ICAO" as aircraft_type_ICAO
    , "Aircraft registration" as aircraft_registration
    , upper("Wake Category") as wake_category
    , "Departure Gate" as departure_gate
    , case when m."Airport" = 'DXB' then right("Terminal", 1) else f.terminal_name end as terminal
    , "Stand" as stand
    , "Concourse" as STAND_CONCOURSE_APRON
    , "Runway" as runway
    , "Rotation Key" as rotation_id
    , F.diverted_flag
    , F."Diversion_Status" as diversion_status
    , F."Diversion_Station" as diversion_station
    , "Delay Code" as delay_code
    , coalesce(F."Established on final", m.established_on_final) as established_on_final_tmoa_DUBAI
    , F."Approach_Type" as approach_type
    , F."Route" as route
    , F."Standard_Arrival_Route" as instrument_flight_procedure_sid_star
    , F."Landing_Clearance_Issued" as landing_clearance_issued_lacl_DUBAI
    , F."Missed_Approach_Time" as missed_approach_time_miss_DUBAI
    , coalesce(F."Estimated landing time (ELDT)", m.estimated_landing_time_eldt) as estimated_landing_time_eldt_DUBAI
    , case when F."Estimated landing time (ELDT)" is null and m.estimated_landing_time_eldt is not null then 'AFTTAB' else F."ELDT_Data_Source" end as source_for_eldt
    , coalesce(F."Actual landing time (ALDT)", m.actual_landing_time_aldt) as actual_landing_time_aldt_DUBAI
    , F."Runway_Exit_Location" as runway_exit_location
    , F."Runway exit time" as runway_exit_time
    , CAST(F."Estimated Taxi In Time (EXIT)" AS int) as estimated_taxi_in_time_exit
    , CAST(F."Actual Taxi In Time (AXIT)" AS int) as actual_taxi_in_time_axit
    , coalesce(F."Scheduled in-block time (SIBT)", m.scheduled_in_block_time_sibt) as scheduled_inblock_time_sibt_dubai
    , coalesce(F."Estimated in-block time (EIBT)", m.estimated_in_block_time_eibt) as estimated_inblock_time_eibt_dubai
    , case when F."Estimated in-block time (EIBT)" is null and m.estimated_in_block_time_eibt is not null then 'AFTTAB' else F."EIBT_Data_Source" end as source_for_eibt
    , coalesce(F."Actual in-block time (AIBT)", m.actual_in_block_time_aibt) as actual_inblock_time_aibt_dubai
    , case when F."Actual in-block time (AIBT)" is null and m.actual_in_block_time_aibt is not null then 'AFTTAB' else F."AIBT_Data_Source" end as source_for_aibt
    , F."Actual ready to depart time (potential)" as actual_ready_to_depart_time_ardt_dubai
    , F."Actual start up request time (ASRT)" as actual_start_up_request_time_asrt_dubai
    , F."Target Start up approval time (TSAT)" as target_start_up_approval_time_tsat_dubai
    , F."Actual start up approval time (ASAT)" as actual_start_up_approval_time_asat_dubai
    , coalesce(F."Scheduled off-block time (SOBT)", m.scheduled_off_block_time_sobt) as scheduled_offblock_time_sobt_dubai
    , coalesce(F."Estimated off-block time (EOBT)", m.estimated_off_block_time_eobt) as estimated_offblock_time_eobt_dubai
    , case when F."Estimated off-block time (EOBT)" is null and m.estimated_off_block_time_eobt is not null then 'AFTTAB' else F."EOBT_Data_Source" end as source_for_eobt
    , coalesce(F."Target off-block time (TOBT)", m.target_off_block_time_tobt) as target_offblock_time_tobt_dubai
    , coalesce(F."Actual off-block time (AOBT)", m.actual_off_block_time_aobt) as actual_offblock_time_aobt_dubai
    , case when F."Actual off-block time (AOBT)" is null and m.actual_off_block_time_aobt is not null then 'AFTTAB' else F."AOBT_Data_Source" end as source_for_aobt
    , F."Taxi clearance request time" as taxi_clearance_request_time_tacr_dubai
    , F."Taxi clearance issuance time" as taxi_clearance_issuance_time_taci_dubai
    , F."Taxi start time" as TAXI_START_TIME_dubai
    , F."Estimated Taxi end time" as estimated_taxi_end_time_dubai
    , F."Taxi end time" as taxi_end_time_dubai
    , CAST(F."Estimated Taxi Out Time (EXOT)" AS int) as estimated_taxi_out_time_exot
    , CAST(F."Actual Taxi Out Time (AXOT)" AS int) as actual_taxi_out_time_axot
    , F."Runway_Entry_Location" as runway_entry_location
    , F."Runway entry time" as runway_entry_time_dubai
    , F."Calculated take off time (CTOT)" as calculated_take_off_time_ctot_dubai
    , F."Request to take off time (RTOT)" as request_to_take_off_time_rtot_dubai
    , F."Scheduled take off time (STOT)" as scheduled_take_off_time_stot_dubai
    , F."Estimated take-off time (ETOT)" as estimated_take_off_time_etot_dubai
    , F."Target take-off time (TTOT)" as target_take_off_time_ttot_dubai
    , F."Actual take-off time (ATOT)" as actual_take_off_time_atot_dubai
    , F."Cancellation_Time" as time_of_cancellation_dubai
    , cast(F."Load_Date" as TIMESTAMP_LTZ) as load_date
    , fr.rkey
    , concat(t1.terminal_code,'-',t2.terminal_code) as terminal_pair
    , fr.arrival_urno
    , fr.departure_urno
from final_events f join dtp_datamart.flight.flight_movement_f m
on f."Airport" = m."Airport" and F."URNO" = m.urno
left join flight_rkey fr on fr."Airport"=m."Airport" and fr.rkey=m."Rotation_ID"
left join DTP_DATAMART.FLIGHT.L3_TERMINAL_D t1 on t1.dbt_scd_id=fr.arrival_terminal
left join DTP_DATAMART.FLIGHT.L3_TERMINAL_D t2 on t2.dbt_scd_id=fr.departure_terminal
WHERE 
  "Operational Status" <> 'S'
  AND (
    -- For status = 'O'
    (
      "Operational Status" = 'O'
      AND (
        -- scheduled yesterday
        CAST(F."Flight_Scheduled_Time" AS DATE) <= CURRENT_DATE - 1
        -- or scheduled today with actual yesterday
        OR (
          CAST(F."Flight_Scheduled_Time" AS DATE) <= CURRENT_DATE
          AND CAST(F."Flight_Actual_Time"    AS DATE) <= CURRENT_DATE - 1
        )
        -- or scheduled yesterday with actual today
        OR (
          CAST(F."Flight_Scheduled_Time" AS DATE) <= CURRENT_DATE - 1
          AND CAST(F."Flight_Actual_Time"    AS DATE) <= CURRENT_DATE
        )
      )
    )
    OR
    -- For status = 'T', only yesterday’s schedule and must have an actual time
    (
      "Operational Status" = 'T'
      AND CAST(F."Flight_Scheduled_Time" AS DATE) <= CURRENT_DATE - 1
      AND F."Flight_Actual_Time" IS NOT NULL
    )
    OR
    -- For status = 'N' or 'X', only yesterday’s schedule (actual may be anything)
    (
      "Operational Status" not IN ('O','S', 'T')
      AND CAST(F."Flight_Scheduled_Time" AS DATE) <= CURRENT_DATE - 1
    )
  );
end

-- reflect on utc view (IMPORTANT: please reapply permissions on this view since we have added a new column)

create or replace view DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_UTC 
 as
select AIRPORT,
AIRLINE_IATA,
AIRLINE_ICAO,
AIRLINE_NAME,
FLIGHT_NUMBER,
FLIGHT_CALLSIGN,
URNO,
FLIGHT_NATURE_CODE,
FLIGHT_NATURE,
SERVICE_TYPE_CODE,
SERVICE_TYPE,
FLIGHT_DIRECTION,
FLIGHT_ORIGIN_DESTINATION_IATA,
FLIGHT_ORIGIN_DESTINATION_ICAO,
OPERATIONAL_STATUS,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(BLOCK_SCHEDULE_TIME_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as BLOCK_SCHEDULE_TIME_utc,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(BLOCK_ACTUAL_TIME_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as BLOCK_ACTUAL_TIME_utc,
EDGE_CASE_FLAG,
AIRCRAFT_TYPE_IATA,
AIRCRAFT_TYPE_ICAO,
AIRCRAFT_REGISTRATION,
WAKE_CATEGORY,
DEPARTURE_GATE,
TERMINAL,
STAND,
STAND_CONCOURSE_APRON,
RUNWAY,
ROTATION_ID,
DIVERTED_FLAG,
DIVERSION_STATUS,
DIVERSION_STATION,
DELAY_CODE,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(ESTABLISHED_ON_FINAL_TMOA_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as ESTABLISHED_ON_FINAL_TMOA_utc,
APPROACH_TYPE,
ROUTE,
INSTRUMENT_FLIGHT_PROCEDURE_SID_STAR,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(LANDING_CLEARANCE_ISSUED_LACL_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as LANDING_CLEARANCE_ISSUED_LACL_utc,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(MISSED_APPROACH_TIME_MISS_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as MISSED_APPROACH_TIME_MISS_utc,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(ESTIMATED_LANDING_TIME_ELDT_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as ESTIMATED_LANDING_TIME_ELDT_utc,
SOURCE_FOR_ELDT,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(ACTUAL_LANDING_TIME_ALDT_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as ACTUAL_LANDING_TIME_ALDT_utc,
RUNWAY_EXIT_LOCATION,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(RUNWAY_EXIT_TIME_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as RUNWAY_EXIT_TIME_utc,
cast(ESTIMATED_TAXI_IN_TIME_EXIT as int) as ESTIMATED_TAXI_IN_TIME_EXIT,
cast(ACTUAL_TAXI_IN_TIME_AXIT as int) as ACTUAL_TAXI_IN_TIME_AXIT,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(SCHEDULED_INBLOCK_TIME_SIBT_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as SCHEDULED_INBLOCK_TIME_SIBT_UTC,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(ESTIMATED_INBLOCK_TIME_EIBT_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as ESTIMATED_INBLOCK_TIME_EIBT_utc,
SOURCE_FOR_EIBT,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(ACTUAL_INBLOCK_TIME_AIBT_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as ACTUAL_INBLOCK_TIME_AIBT_utc,
SOURCE_FOR_AIBT,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(ACTUAL_READY_TO_DEPART_TIME_ARDT_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as ACTUAL_READY_TO_DEPART_TIME_ARDT_utc,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(ACTUAL_START_UP_REQUEST_TIME_ASRT_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as ACTUAL_START_UP_REQUEST_TIME_ASRT_utc,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(TARGET_START_UP_APPROVAL_TIME_TSAT_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as TARGET_START_UP_APPROVAL_TIME_TSAT_utc,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(ACTUAL_START_UP_APPROVAL_TIME_ASAT_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as ACTUAL_START_UP_APPROVAL_TIME_ASAT_utc,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(SCHEDULED_OFFBLOCK_TIME_SOBT_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as SCHEDULED_OFFBLOCK_TIME_SOBT_utc,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(ESTIMATED_OFFBLOCK_TIME_EOBT_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as ESTIMATED_OFFBLOCK_TIME_EOBT_utc,
SOURCE_FOR_EOBT,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(TARGET_OFFBLOCK_TIME_TOBT_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as TARGET_OFFBLOCK_TIME_TOBT_utc,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(ACTUAL_OFFBLOCK_TIME_AOBT_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as ACTUAL_OFFBLOCK_TIME_AOBT_utc,
SOURCE_FOR_AOBT,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(TAXI_CLEARANCE_REQUEST_TIME_TACR_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as TAXI_CLEARANCE_REQUEST_TIME_TACR_utc,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(TAXI_CLEARANCE_ISSUANCE_TIME_TACI_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as TAXI_CLEARANCE_ISSUANCE_TIME_TACI_utc,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(TAXI_START_TIME_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as TAXI_START_TIME_utc,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(ESTIMATED_TAXI_END_TIME_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as ESTIMATED_TAXI_END_TIME_utc,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(TAXI_END_TIME_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as TAXI_END_TIME_utc,
cast(ESTIMATED_TAXI_OUT_TIME_EXOT as int) as ESTIMATED_TAXI_OUT_TIME_EXOT,
cast(ACTUAL_TAXI_OUT_TIME_AXOT as int) as ACTUAL_TAXI_OUT_TIME_AXOT,
RUNWAY_ENTRY_LOCATION,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(RUNWAY_ENTRY_TIME_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as RUNWAY_ENTRY_TIME_utc,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(CALCULATED_TAKE_OFF_TIME_CTOT_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as CALCULATED_TAKE_OFF_TIME_CTOT_utc,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(REQUEST_TO_TAKE_OFF_TIME_RTOT_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as REQUEST_TO_TAKE_OFF_TIME_RTOT_utc,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(SCHEDULED_TAKE_OFF_TIME_STOT_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as SCHEDULED_TAKE_OFF_TIME_STOT_utc,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(ESTIMATED_TAKE_OFF_TIME_ETOT_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as ESTIMATED_TAKE_OFF_TIME_ETOT_utc,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(TARGET_TAKE_OFF_TIME_TTOT_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as TARGET_TAKE_OFF_TIME_TTOT_utc,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(ACTUAL_TAKE_OFF_TIME_ATOT_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as ACTUAL_TAKE_OFF_TIME_ATOT_utc,
dateadd(hour, -4,CAST(TO_TIMESTAMP_TZ(LEFT(TIME_OF_CANCELLATION_DUBAI, 23) || ' +00:00') AS TIMESTAMP_TZ)) as TIME_OF_CANCELLATION_utc,
LOAD_DATE,
rkey,
terminal_pair,
arrival_urno,
departure_urno,
from dtp_semantic.flight_events.flight_events_t;