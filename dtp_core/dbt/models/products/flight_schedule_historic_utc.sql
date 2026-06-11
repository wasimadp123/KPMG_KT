{{
   config(
        materialized='incremental',
        unique_key='hash(concat(date_downloaded,servicenumber,scheduleddatetime_utc,airport))',
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        database='DTP_SEMANTIC',
        schema='ACL',
        alias='ACL_FLIGHT_SCHEDULES_HISTORIC_UTC_T'
)
}}

select
b.date_downloaded as schedule_snapshot_date,
null as urno,
trim(REGEXP_REPLACE(b.servicenumber, '[A-Za-z]+$', '')) as flight_number,
trim(REGEXP_SUBSTR(b.servicenumber, '[A-Za-z]$')) as operational_suffix,
b.a_d as flight_direction,
b.lastedit as last_edit_datetime_acl,
b.ac as aircraft_type_iata,
null as action_code,
null as operational_status,
CASE
    WHEN b.servicenumber NOT LIKE '% %' THEN NULL
    ELSE SUBSTR(b.servicenumber, 1, 2)
END AS airline_iata,
b.clearcode as clear_code,
b.freq as days_of_operation,
b.airport as home_airport_iata,
b.l_n as last_next_airport_iata,
b.o_d as org_dest_airport_iata,
b.t_r_days as overnight_count,
b.reqtime as requested_time,
b.scheduleddatetime_utc as scheduled_datetime,
b.time as scheduled_time,
b.season as season,
b.seat as seat_count,
b.tyop as service_type_iata,
b.startdate as slot_series_start_date,
b.enddate as slot_series_end_date,
b.term as terminal,
trim(REGEXP_REPLACE(b.tround_serv_no, '[A-Za-z]+$', '')) as turnaround_flight_number,
trim(REGEXP_SUBSTR(b.tround_serv_no, '[A-Za-z]$')) as turnaround_operational_suffix,
null as original_scheduled_time,
null as turnaround_id,
null as turnaround_flight_scheduled_time,
CASE WHEN b.a_d = 'A' THEN WEEK(b.scheduleddatetime_utc) WHEN b.a_d = 'D' THEN WEEK(b.scheduleddatetime_utc) END AS week_number,
null as AIRCRAFT_TYPE_ICAO,
null as aircraft_size_code_icao,
null as airline_country,
null  as AIRLINE_ICAO,
null as airline_name,
null as last_next_airport_icao,
null as last_next_airport_country,
null as ORG_DEST_AIRPORT_ICAO,
null as org_dest_airport_name,
null as org_dest_city,
null as org_dest_country,
null as org_dest_region,
null as SCHEDULE_FILE_UNIQUE_IDENTIFIER,
null as rkey,
null as FLIGHT_SERVICE_TYPE_CATEGORY,
null as SCHEDULE_RECORD_SEQUENCE_NUMBER,
null as SEQUENCE_CONTINUOUS_SEGMENT_ID,
CURRENT_TIMESTAMP as load_date
from {{ source('ACL_SEASONAL_SCHEDULES_DBO','ACL_SEASONAL_SCHEDULES')}} b
where date_downloaded < '2025-10-01' and airport = 'DXB'
QUALIFY date_downloaded = MAX(date_downloaded) 
        OVER (PARTITION BY DATE_TRUNC('month', date_downloaded ))
union all 
select
b.date_downloaded as schedule_snapshot_date,
null as urno,
trim(REGEXP_REPLACE(b.servicenumber, '[A-Za-z]+$', '')) as flight_number,
trim(REGEXP_SUBSTR(b.servicenumber, '[A-Za-z]$')) as operational_suffix,
b.a_d as flight_direction,
b.lastedit as last_edit_datetime_acl,
b.ac as aircraft_type_iata,
null as action_code,
null as operational_status,
CASE
    WHEN b.servicenumber NOT LIKE '% %' THEN NULL
    ELSE SUBSTR(b.servicenumber, 1, 2)
END AS airline_iata,
b.clearcode as clear_code,
b.freq as days_of_operation,
b.airport as home_airport_iata,
b.l_n as last_next_airport_iata,
b.o_d as org_dest_airport_iata,
b.t_r_days as overnight_count,
b.reqtime as requested_time,
b.scheduleddatetime_utc as scheduled_datetime,
b.time as scheduled_time,
b.season as season,
b.seat as seat_count,
b.tyop as service_type_iata,
b.startdate as slot_series_start_date,
b.enddate as slot_series_end_date,
b.term as terminal,
trim(REGEXP_REPLACE(b.tround_serv_no, '[A-Za-z]+$', '')) as turnaround_flight_number,
trim(REGEXP_SUBSTR(b.tround_serv_no, '[A-Za-z]$')) as turnaround_operational_suffix,
null as original_scheduled_time,
null as turnaround_id,
null as turnaround_flight_scheduled_time,
CASE WHEN b.a_d = 'A' THEN WEEK(b.scheduleddatetime_utc) WHEN b.a_d = 'D' THEN WEEK(b.scheduleddatetime_utc) END AS week_number,
null as AIRCRAFT_TYPE_ICAO,
null as aircraft_size_code_icao,
null as airline_country,
null  as AIRLINE_ICAO,
null as airline_name,
null as last_next_airport_icao,
null as last_next_airport_country,
null as ORG_DEST_AIRPORT_ICAO,
null as org_dest_airport_name,
null as org_dest_city,
null as org_dest_country,
null as org_dest_region,
null as SCHEDULE_FILE_UNIQUE_IDENTIFIER,
null as rkey,
null as FLIGHT_SERVICE_TYPE_CATEGORY,
null as SCHEDULE_RECORD_SEQUENCE_NUMBER,
null as SEQUENCE_CONTINUOUS_SEGMENT_ID,
CURRENT_TIMESTAMP as load_date
from {{ source('ACL_SEASONAL_SCHEDULES_DBO','ACL_SEASONAL_SCHEDULES')}} b
where date_downloaded < '2025-11-01' and airport = 'DWC'
QUALIFY date_downloaded = MAX(date_downloaded) 
        OVER (PARTITION BY DATE_TRUNC('month', date_downloaded ))