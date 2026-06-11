{{
   config(
        materialized='incremental',
        unique_key='hash(concat(schedule_snapshot_date,schedule_record_sequence_number,flight_direction,SCHEDULE_FILE_UNIQUE_IDENTIFIER,aircraft_type_iata,home_airport_iata,sequence_continuous_segment_id))',
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        database='DTP_SEMANTIC',
        schema='ACL',
        alias='ACL_SEASON_SCHEDULE_UTC_T',
   )
}}

SELECT
    a.schedule_snapshot_date,
    a.flight_number,
    a.operational_suffix,
    a.scheduled_time,
    a.requested_time,
    a.clear_code,
    a.action_code,
    a.slot_series_start_date,
    a.slot_series_end_date,
    a.flight_direction ,
    a.days_of_operation,
    a.aircraft_type_iata,
    a.seat_count,
    a.terminal,
    case when a.home_airport_iata = 'DXB' then CAST(COALESCE(c.week_freq, 1) as INT) else CAST(COALESCE(b.week_freq, 1) as INT) end AS weekly_frequency,
    a.service_type_iata,
    a.org_dest_airport_iata,
    a.last_next_airport_iata,
    a.turnaround_flight_number,
    a.overnight_count,
    a.last_edit_datetime_acl,
    a.season,
    a.home_airport_iata,
    a.SCHEDULE_FILE_UNIQUE_IDENTIFIER,
    a.schedule_record_sequence_number,
    a.sequence_continuous_segment_id,
    CURRENT_TIMESTAMP as load_date
from {{ source('ACL_SEMANTIC','ACL_FLIGHT_SCHEDULE_UTC_T')}} a
left join {{ source('ACL','ACL_DWC_F')}} b on a.schedule_snapshot_date = b.schedule_load_date and a.urno = b.urno and a.home_airport_iata = 'DWC'
left join {{ source('ACL','ACL_DXB_F')}} c on a.schedule_snapshot_date = c.schedule_load_date and a.urno = c.urno and a.home_airport_iata = 'DXB'
WHERE a.schedule_record_sequence_number IS NOT NULL
{% if is_incremental() %}
  AND a.schedule_snapshot_date >
      COALESCE(
          (SELECT MAX(schedule_snapshot_date) FROM {{ this }}),
          DATE '1900-01-01'
      )
{% endif %}
QUALIFY 
    ROW_NUMBER() OVER (
        PARTITION BY a.SCHEDULE_FILE_UNIQUE_IDENTIFIER, a.schedule_record_sequence_number, 
a.sequence_continuous_segment_id,
a.flight_direction, 
a.schedule_snapshot_date,
a.aircraft_type_iata,
a.home_airport_iata
       ORDER BY a.seat_count DESC   
  ) = 1