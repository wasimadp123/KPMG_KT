{{
  config(
    materialized='incremental',
    unique_key='PAX_ID_SK',
    incremental_strategy='delete+insert',
    on_schema_change='ignore', 
    database='DTP_DATAMART',
    schema='UNIFIEDCHECKIN'
  )
}}

with fz_work_station as (
  select *, 
         SPLIT_PART(work_station_ids, ',', 1) as WORKSTATION_ID
  from {{ ref('FZDCS_Deduplication') }}
), 
fe as (
  select distinct 
         "Flight_Scheduled_Time" as Flight_Scheduled_Time,
         "Terminal_SK" as Terminal_SK,
        REPLACE(CASE WHEN REGEXP_LIKE(RIGHT("Flight_Number", 1), '[A-Za-z]') THEN LEFT("Flight_Number", LENGTH("Flight_Number") - 1) 
                      ELSE "Flight_Number" END, ' ', '') as flight_number
  from {{ ref('flight_movement_f') }}    
  where "Movement_Type"= 'D'
),
fz_data as (
    select pax_id as PAX_ID,
            null as pax_name,
            pnr as pnr_id,
            concat('FZ ', case when length(flight) <3 then LPAD(flight, 3, '0') else flight end ) as flight_number,
            arr as DESTINATION_IATA,
            CONVERT_TIMEZONE('Asia/Dubai', 'UTC', TIMESTAMP_NTZ_FROM_PARTS(flight_date::DATE, CAST(std_lt AS TIME)::TIME)) as SCHEDULED_DEPARTURE_TIME_UTC,
            TIMESTAMP_NTZ_FROM_PARTS(flight_date::DATE, CAST(std_lt AS TIME)::TIME) as SCHEDULED_DEPARTURE_TIME_DUBAI,
            trm.terminal_code as terminal,
            fz.identifier  as CHECK_IN_METHOD_CODE,
            null as ssk_unit_no,
            null as SSK_PROCESS_START_TIME_DUBAI,
            null as SSK_PROCESS_END_TIME_DUBAI,
            fz.WORK_STATION_ID as WORKSTATION_NO,
            case when area.AREA_WORKSTATION_ID = 'Transfer Desk' then 'Transfer' else 'Departure' end as PAX_JOURNEY_TYPE,
            null as CHECKIN_START_TIME_DUBAI,
            null as CHECKIN_END_TIME_DUBAI,
            null as BAG_COUNT,
            null as TOTAL_WEIGHT_BAGGAGE_KG,
            checkin_agent_username as CHECKIN_AGENT_ID,
            null as BOARDING_TIME_UTC,
            null as GROUP_CHECKIN_CODE,
            null as visa_check_required,
            null as PAX_SEAT_CLASS,
            null as SKYWARDS_TIER,
            null as SPECIAL_SERVICES_REQUESTS,
            null as pax_age,
            null as pax_gender,
            null as PAX_NATIONALITY,
            null as PAX_PASSPORT_ISSUE_COUNTRY,
            null as PAX_RESIDENCE_COUNTRY,
            null as BOOKING_STATUS,
            null as transfer_detail,
            'FZDCS' as data_source,
            CURRENT_TIMESTAMP() as Load_Date,
            fz.PAX_ID_SK,
            cast(fz.email_date as TIMESTAMP_NTZ) as extraction_time,
            null as urno,
            CHECKIN_TIME_LOCAL_TIME as BOARDING_PASS_PRINT_TIME_GST,
            concat(concat('FZ ', case when length(flight) <3 then LPAD(flight, 3, '0') else flight end ), '-', flight_date::DATE, '-', pax_id) as UNIQUE_KEY,
            null as BOARDING_TIME_GST 
    from fz_work_station fz
    inner join {{ref('pax_id_incr')}} p on fz.PAX_ID_SK = p.PAX_ID_SK and p.data_source = 'FZDCS'
    left join {{ source('DTP_DATAMART_UNIFIEDCHECKIN', 'FZDCS_WORKSTATION_AREA_D') }} area on fz.WORKSTATION_ID = area.WORKSTATION_ID
    and area.dbt_valid_to is null 
    left join fe f on f.flight_number = replace( concat('FZ ', case when length(flight) <3 then LPAD(flight, 3, '0') else flight end ), ' ', '')
    and abs(datediff(minute, TIMESTAMP_NTZ_FROM_PARTS(flight_date::DATE, CAST(std_lt AS TIME)::TIME),  Flight_Scheduled_Time)) = 0
    left join {{ ref('l3_terminal_d') }} trm on f.Terminal_SK = trm.dbt_scd_id
),
ek_daily as (
        select pax_ref_num as PAX_ID,
            null as pax_name,
            null as pnr_id,
            concat(alc2, ' ', case when length(cast(fltn as int)) <3 then LPAD(TO_VARCHAR(cast(fltn as int)), 3, '0') else TO_VARCHAR(cast(fltn as int)) end)  as flight_number,
            DES3 as DESTINATION_IATA,
            CONVERT_TIMEZONE('Asia/Dubai','UTC',f."Flight_Scheduled_Time") AS SCHEDULED_DEPARTURE_TIME_UTC,
            f."Flight_Scheduled_Time" AS SCHEDULED_DEPARTURE_TIME_DUBAI,
            trm.terminal_code as terminal,
            CHKIN_METHOD as CHECK_IN_METHOD_CODE,
            null as ssk_unit_no,
            null as SSK_PROCESS_START_TIME_DUBAI,
            null as SSK_PROCESS_END_TIME_DUBAI,
            null as WORKSTATION_NO,
            case when org3 = 'DXB' and (ifltn <> fltn and ifltn is not null) then 'Transfer'
                 when transit_ind is not null then 'Transit'
                 else 'Departure' end as PAX_JOURNEY_TYPE,
            TRY_TO_TIMESTAMP(CHKIN_START_TIME, 'DDMONYYYYHH24MI') as CHECKIN_START_TIME_DUBAI,
            TRY_TO_TIMESTAMP(CHKIN_END_TIME, 'DDMONYYYYHH24MI') as CHECKIN_END_TIME_DUBAI,
            CAST(BAG_PIECES  as NUMBER(10,0)) as BAG_COUNT,
            CAST(BAG_WGT as NUMBER(10,2)) as TOTAL_WEIGHT_BAGGAGE_KG,
            null as CHECKIN_AGENT_ID,
            CONVERT_TIMEZONE( 'Asia/Dubai', 'UTC', TRY_TO_TIMESTAMP(BOARDING_TIME, 'DDMONYYYYHH24MI')) as BOARDING_TIME_UTC,
            GROUP_CODE as GROUP_CHECKIN_CODE,
            null as visa_check_required,
            TRAVEL_CLASS as PAX_SEAT_CLASS,
            PAX_SKYWARD_TIERLVL as SKYWARDS_TIER,
            SSR_INFO as SPECIAL_SERVICES_REQUESTS,
            try_to_decimal(PAX_AGE) as pax_age,
            GENDER as pax_gender,
            NATIONALITY as PAX_NATIONALITY,
            passport_issue_ctry as PAX_PASSPORT_ISSUE_COUNTRY,
            passport_residence_ctry as PAX_RESIDENCE_COUNTRY,
            booking_status as BOOKING_STATUS,
            null as transfer_detail,
            'EKMACS' as data_source,
            CURRENT_TIMESTAMP() as Load_Date,
            ek.PAX_ID_SK,
            CAST( CONVERT_TIMEZONE( 'UTC', 'Asia/Dubai',cdat) as TIMESTAMP_NTZ)  as extraction_time,
            CAST(uaft AS VARCHAR(255)) as urno,
            null as BOARDING_PASS_PRINT_TIME_GST,
            concat(flight_number, '-', uaft, '-', pax_ref_num) as UNIQUE_KEY,
            TRY_TO_TIMESTAMP(BOARDING_TIME, 'DDMONYYYYHH24MI') as BOARDING_TIME_GST 
    from {{ ref('EKMACS_Deduplication') }}  ek
    inner join {{ref('pax_id_incr')}} p on  ek.PAX_ID_SK = p.PAX_ID_SK and p.data_source = 'EKMACS'
    left join {{ ref('flight_movement_f') }} f on ek.uaft = f.urno and f."Airport" = 'DXB' 
    left join {{ ref('l3_terminal_d') }} trm on f."Terminal_SK" = trm.dbt_scd_id
    where ek.org3 = 'DXB' and CONVERT_TIMEZONE('Asia/Dubai','UTC',f."Flight_Scheduled_Time") >= '2023-01-01'
) 

select * from fz_data
union all 
select * from ek_daily