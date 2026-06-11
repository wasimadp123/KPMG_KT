{{
   config(
        materialized='incremental',
        unique_key= 'hash(concat(airport,urno))',
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        database='DTP_SEMANTIC',
        schema='FLIGHT_EVENTS',
        pre_hook =  'DELETE FROM DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T t
                     WHERE NOT EXISTS (SELECT 1 FROM DTP_DATAMART.FLIGHT.FLIGHT_MOVEMENT_F f WHERE t.airport = f."Airport" AND t.urno = f."URNO") '
   )
}}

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
    from {{ ref('flight_events_f') }} f 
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
), rkey_update 
As (
   select distinct f."Rotation_ID", f."Airport"
   from {{ ref('incr_urnos') }} r
   inner join {{ ref('flight_movement_f') }} f
   on r.hopo = f."Airport" and r.urno = f.urno
),final_events
As
(
    select distinct FM."Airport"
        , AL.IATA_CODE as "Airline IATA"
        , AL.ICAO_CODE as "Airline ICAO"
        , AL.AIRLINE_NAME as "Airline Name"
        , FM."Flight_Number" as "Flight number"
        , FM."Callsign" as "Flight Callsign"
        , FM.urno as "URNO"
        , case when FM."Movement_Type" in ('A', 'D') then FR.TTYP else null end as flight_nature_code
        , case when FM."Movement_Type" in ('A', 'D') then FR.TNAM else null end as "Flight Nature"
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
        , FM.airline_group
        , FM.stand_from
        , FM.stand_to
        , ad.acws
        , conf.concourse as stand_from_concourse_apron
        , cont.concourse as stand_to_concourse_apron
    from {{ ref('flight_movement_f') }} FM left Join events_pvt F on FM."Flight_Movement_SK" = F."Flight_Movement_SK"
    left join {{ ref('airline_d') }} AL on AL.DBT_SCD_ID = FM."Airline_SK" 
    left join {{ ref('service_type_d') }} ST on FM."Service_Type_SK" = ST.service_type_code
    left join {{ ref('l2_airport_d') }} air on fm."Destination_SK" = air.dbt_scd_id
    left join {{ ref('l2_airport_d') }} air2 on fm."Origin_SK" = air2.dbt_scd_id
    left join {{ ref('aircraft_d') }} AR on FM."Aircraft_SK" = AR.DBT_SCD_ID
    left join {{ ref('aircraft_type_d') }} ad on fm.aircaft_type_sk = ad.dbt_scd_id
    left join {{ source('DTP_DATAMART_FLIGHT', 'FLIGHT_NATURES_NEW_D') }} fr on FM."Flight_Nature_SK" = fr.TTYP
    left join {{ ref('l4_gate_d') }} gd on FM."Gate_SK" = gd.dbt_scd_id
    left join {{ source('DTP_DATAMART_FLIGHT', 'OPERATIONAL_STATUS_D') }} od on od.operational_status_sk = FM."Flight_Operational_Status_SK"
    left join {{ ref('l3_terminal_d') }} tr on tr.dbt_scd_id = FM."Terminal_SK"
    left join {{ ref('l4_stand_d') }} std on std.dbt_scd_id = FM."Stand_SK"
    left join {{ ref('concourse_to_gate_mapping') }} con on std.stand_code = con.stand and std.airport = con.airport and con.DBT_VALID_TO is null
    left join {{ ref('concourse_to_gate_mapping') }} conf on FM.stand_from = conf.stand and FM."Airport" = conf.airport and conf.DBT_VALID_TO is null
    left join {{ ref('concourse_to_gate_mapping') }} cont on FM.stand_to = cont.stand and FM."Airport" = cont.airport and cont.DBT_VALID_TO is null
    left join {{ ref('l3_runway_d') }} rn on rn.dbt_scd_id = FM."Runway_SK" 
    inner join rkey_update ky on ky."Rotation_ID" = FM."Rotation_ID" and  ky."Airport" = FM."Airport"
), final_events_fe 
as (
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
    , case when F."Airport" = 'DXB' then right("Terminal", 1) else terminal_name end as terminal
    , case when F."Movement Type" in ('A', 'D') then F."Stand" else null end as stand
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
    , case when F."Movement Type" = 'A' then coalesce(F."Estimated landing time (ELDT)", m.estimated_landing_time_eldt) else null end as estimated_landing_time_eldt_DUBAI
    , case when F."Estimated landing time (ELDT)" is null and m.estimated_landing_time_eldt is not null then 'AFTTAB' else F."ELDT_Data_Source" end as source_for_eldt
    , case when F."Movement Type" = 'A' then coalesce(F."Actual landing time (ALDT)", m.actual_landing_time_aldt) else null end as actual_landing_time_aldt_DUBAI
    , F."Runway_Exit_Location" as runway_exit_location
    , F."Runway exit time" as runway_exit_time_dubai
    , CAST(F."Estimated Taxi In Time (EXIT)" AS int) as estimated_taxi_in_time_exit
    , CAST(F."Actual Taxi In Time (AXIT)" AS int) as actual_taxi_in_time_axit
    , case when F."Movement Type" = 'D' then null else coalesce(F."Scheduled in-block time (SIBT)", m.scheduled_in_block_time_sibt) end as scheduled_inblock_time_sibt_dubai
    , case when F."Movement Type" = 'D' then null else coalesce(F."Estimated in-block time (EIBT)", m.estimated_in_block_time_eibt) end as estimated_inblock_time_eibt_dubai
    , case when F."Estimated in-block time (EIBT)" is null and m.estimated_in_block_time_eibt is not null then 'AFTTAB' else F."EIBT_Data_Source" end as source_for_eibt
    , case when F."Movement Type" = 'D' then null else coalesce(F."Actual in-block time (AIBT)", m.actual_in_block_time_aibt) end as actual_inblock_time_aibt_dubai
    , case when F."Actual in-block time (AIBT)" is null and m.actual_in_block_time_aibt is not null then 'AFTTAB' else F."AIBT_Data_Source" end as source_for_aibt
    , F."Actual ready to depart time (potential)" as actual_ready_to_depart_time_ardt_dubai
    , F."Actual start up request time (ASRT)" as actual_start_up_request_time_asrt_dubai
    , F."Target Start up approval time (TSAT)" as target_start_up_approval_time_tsat_dubai
    , F."Actual start up approval time (ASAT)" as actual_start_up_approval_time_asat_dubai
    , case when F."Movement Type" = 'A' then null else coalesce(F."Scheduled off-block time (SOBT)", m.scheduled_off_block_time_sobt) end as scheduled_offblock_time_sobt_dubai
    , case when F."Movement Type" = 'A' then null else coalesce(F."Estimated off-block time (EOBT)", m.estimated_off_block_time_eobt) end as estimated_offblock_time_eobt_dubai
    , case when F."Estimated off-block time (EOBT)" is null and m.estimated_off_block_time_eobt is not null then 'AFTTAB' else F."EOBT_Data_Source" end as source_for_eobt
    , case when F."Movement Type" = 'A' then null else coalesce(F."Target off-block time (TOBT)", m.target_off_block_time_tobt) end as target_offblock_time_tobt_dubai
    , case when F."Movement Type" = 'A' then null else coalesce(F."Actual off-block time (AOBT)", m.actual_off_block_time_aobt) end as actual_offblock_time_aobt_dubai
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
    , case when F."Movement Type" = 'D' then F."Calculated take off time (CTOT)" else null end as calculated_take_off_time_ctot_dubai
    , case when F."Movement Type" = 'D' then F."Request to take off time (RTOT)" else null end as request_to_take_off_time_rtot_dubai
    , case when F."Movement Type" = 'D' then F."Scheduled take off time (STOT)" else null end as scheduled_take_off_time_stot_dubai
    , case when F."Movement Type" = 'D' then coalesce(F."Estimated take-off time (ETOT)", m.estimated_take_off_time_etot) else null end as estimated_take_off_time_etot_dubai
    , case when F."Movement Type" = 'D' then F."Target take-off time (TTOT)" else null end as target_take_off_time_ttot_dubai
    , case when F."Movement Type" = 'D' then coalesce(F."Actual take-off time (ATOT)", m.actual_take_off_time_atot) else null end as actual_take_off_time_atot_dubai
    , F."Cancellation_Time" as time_of_cancellation_dubai
    , cast(F."Load_Date" as TIMESTAMP_LTZ) as load_date
    , f.airline_group
    , f.stand_from
    , f.stand_to
    , f.stand_from_concourse_apron
    , f.stand_to_concourse_apron
    , case when F."Movement Type" = 'A' then coalesce(F."Actual off-block time (AOBT)", m.actual_off_block_time_aobt) else null end as outstation_actual_offblock_time_aobt
    , case when F."Movement Type" = 'A' then coalesce(F."Estimated off-block time (EOBT)", m.estimated_off_block_time_eobt) else null end as outstation_estimated_offblock_time_eobt
    , case when F."Movement Type" = 'A' then coalesce(F."Scheduled off-block time (SOBT)", m.scheduled_off_block_time_sobt) else null end as outstation_scheduled_offblock_time_sobt
    , case when F."Movement Type" = 'A' then coalesce(F."Actual take-off time (ATOT)", m.actual_take_off_time_atot) else null end as outstation_actual_take_off_time_atot
    , case when F."Movement Type" = 'A' then coalesce(F."Estimated take-off time (ETOT)", m.estimated_take_off_time_etot) else null end as outstation_estimated_take_off_time_etot
    , case when F."Movement Type" = 'D' then coalesce(F."Estimated landing time (ELDT)", m.estimated_landing_time_eldt) else null end as outstation_estimated_landing_time_eldt
    , case when F."Movement Type" = 'D' then coalesce(F."Actual landing time (ALDT)", m.actual_landing_time_aldt) else null end as outstation_actual_landing_time_aldt
    , case when F."Movement Type" = 'D' then coalesce(F."Actual in-block time (AIBT)", m.actual_in_block_time_aibt) else null end as outstation_actual_inblock_time_aibt
    , case when F."Movement Type" = 'D' then coalesce(F."Estimated in-block time (EIBT)", m.estimated_in_block_time_eibt) else null end as outstation_estimated_inblock_time_eibt
    , case when F."Movement Type" = 'D' then coalesce(F."Scheduled in-block time (SIBT)", m.scheduled_in_block_time_sibt) else null end as outstation_scheduled_inblock_time_sibt
    , case when F.acws >= 0 and F.acws < 15 then 'A'
           when F.acws >= 15 and F.acws < 24 then 'B'
           when F.acws >= 24 and F.acws < 36 then 'C'
           when F.acws >= 36 and F.acws < 52 then 'D'
           when F.acws >= 52 and F.acws < 65 then 'E'
           when F.acws >= 65 and F.acws < 80 then 'F'
           when F.acws >= 80 then 'F+' else null end as aircraft_icao_size_code
   , case when F."Movement Type" = 'D' then scheduled_offblock_time_sobt_dubai else lead(scheduled_offblock_time_sobt_dubai, 1 ,null) over  (partition by F."Airport", "Rotation Key"  order by actual_inblock_time_aibt_dubai, F."Movement Type") end as scheduled_stand_occupancy_end_time
   , case when F."Movement Type" = 'D' then estimated_offblock_time_eobt_dubai else lead(estimated_offblock_time_eobt_dubai, 1 ,null) over  (partition by F."Airport", "Rotation Key"  order by actual_inblock_time_aibt_dubai, F."Movement Type") end as estimated_stand_occupancy_end_time
   , case when F."Movement Type" = 'D' then actual_offblock_time_aobt_dubai else lead(actual_offblock_time_aobt_dubai, 1 ,null) over  (partition by F."Airport", "Rotation Key"  order by actual_inblock_time_aibt_dubai, F."Movement Type") end as actual_stand_occupancy_end_time
from final_events f left join {{ ref('flight_movement_f') }} m
on f."Airport" = m."Airport" and F."URNO" = m.urno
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
  )
) 
SELECT *
      ,row_number() over (partition by airport, rotation_id order by actual_inblock_time_aibt_dubai, flight_direction)  as event_sequence 
      ,case when flight_direction = 'D' then null else round(datediff(SECOND, actual_inblock_time_aibt_dubai, actual_stand_occupancy_end_time)/60, 6) end as actual_on_stand_time_mins
      ,case when flight_direction = 'D' then null else round(datediff(SECOND, estimated_inblock_time_eibt_dubai, estimated_stand_occupancy_end_time)/60, 6) end as estimated_on_stand_time_mins
      ,case when flight_direction = 'D' then null else round(datediff(SECOND, scheduled_inblock_time_sibt_dubai, scheduled_stand_occupancy_end_time)/60, 6) end as scheduled_on_stand_time_mins
      ,case when flight_direction in ('A', 'D') then null else round(datediff(SECOND, actual_offblock_time_aobt_dubai, actual_inblock_time_aibt_dubai)/60, 6) end as actual_tow_duration_mins 
      ,case when flight_direction in ('A', 'D') then null else round(datediff(SECOND, estimated_offblock_time_eobt_dubai, estimated_inblock_time_eibt_dubai)/60, 6) end as estimated_tow_duration_mins
      ,case when flight_direction in ('A', 'D') then null else round(datediff(SECOND, scheduled_offblock_time_sobt_dubai, scheduled_inblock_time_sibt_dubai)/60, 6) end as scheduled_tow_duration_mins
      ,round(datediff(SECOND, MAX(CASE WHEN flight_direction = 'A' THEN actual_inblock_time_aibt_dubai ELSE NULL END ) OVER (PARTITION BY airport, rotation_id), MAX(CASE WHEN flight_direction = 'D' THEN actual_offblock_time_aobt_dubai ELSE NULL END ) OVER (PARTITION BY airport, rotation_id))/60,6) as total_actual_ground_duration_mins
      ,round(datediff(SECOND, MAX(CASE WHEN flight_direction = 'A' THEN estimated_inblock_time_eibt_dubai ELSE NULL END ) OVER (PARTITION BY airport, rotation_id), MAX(CASE WHEN flight_direction = 'D' THEN estimated_offblock_time_eobt_dubai ELSE NULL END ) OVER (PARTITION BY airport, rotation_id))/60,6) as total_estimated_ground_duration_mins
      ,round(datediff(SECOND, MAX(CASE WHEN flight_direction = 'A' THEN scheduled_inblock_time_sibt_dubai ELSE NULL END ) OVER (PARTITION BY airport, rotation_id), MAX(CASE WHEN flight_direction = 'D' THEN scheduled_offblock_time_sobt_dubai ELSE NULL END ) OVER (PARTITION BY airport, rotation_id))/60,6) as total_scheduled_ground_duration_mins
      ,case when flight_direction = 'D' then null else  lead(flight_direction, 1 ,null) over  (partition by airport, rotation_id order by actual_inblock_time_aibt_dubai, flight_direction) end as FOLLOWING_EVENT
FROM final_events_fe
