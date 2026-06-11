{{
   config(
        materialized='incremental',
        unique_key='hash(concat(schedule_snapshot_date,urno,home_airport_iata))',
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        database='DTP_SEMANTIC',
        schema='ACL',
        alias='ACL_FLIGHT_SCHEDULES_MONHTLY_LOAD_UTC_T'
)
}}
 
SELECT
    a.schedule_snapshot_date,
    a.URNO,
    a.HOME_AIRPORT_IATA,
    a.FLIGHT_DIRECTION,
    a.FLIGHT_NUMBER,
    a.OPERATIONAL_SUFFIX,
    a.LAST_EDIT_DATETIME_ACL,
    a.AIRCRAFT_TYPE_IATA,
    a.ACTION_CODE,
    a.operational_status,
    a.AIRLINE_IATA,
    a.CLEAR_CODE,
    a.DAYS_OF_OPERATION,
    a.LAST_NEXT_AIRPORT_IATA,
    a.ORG_DEST_AIRPORT_IATA,
    a.overnight_count,
    a.REQUESTED_TIME,
    a.SCHEDULED_DATETIME,
    a.SCHEDULED_TIME,
    a.SEASON,
    a.SEAT_COUNT,
    a.SERVICE_TYPE_IATA,
    a.SLOT_SERIES_START_DATE,
    a.SLOT_SERIES_END_DATE,
    a.TERMINAL,
    a.TURNAROUND_FLIGHT_NUMBER,
    a.TURNAROUND_OPERATIONAL_SUFFIX,
    a.ORIGINAL_SCHEDULED_DATETIME,
    a.TURNAROUND_FLIGHT_URNO,
    a.TURNAROUND_FLIGHT_SCHEDULED_DATETIME,
    a.SCHEDULED_WEEK_NUMBER,
    a.AIRCRAFT_TYPE_ICAO,
    a.AIRCRAFT_SIZE_CODE_ICAO,
    a.AIRLINE_COUNTRY,
    a.AIRLINE_ICAO,
    a.AIRLINE_NAME,
    a.LAST_NEXT_AIRPORT_ICAO,
    a.LAST_NEXT_AIRPORT_COUNTRY,
    a.ORG_DEST_AIRPORT_ICAO,
    a.ORG_DEST_AIRPORT_NAME,
    a.ORG_DEST_CITY,
    a.ORG_DEST_COUNTRY,
    a.ORG_DEST_REGION,
    a.SCHEDULE_FILE_UNIQUE_IDENTIFIER,
    a.RKEY,
    a.FLIGHT_SERVICE_TYPE_CATEGORY,
    a.SCHEDULE_RECORD_SEQUENCE_NUMBER,
    a.sequence_continuous_segment_id,
    CURRENT_TIMESTAMP AS load_date
FROM {{ source('ACL_SEMANTIC','ACL_FLIGHT_SCHEDULE_UTC_T')}} a
WHERE
    -- last Friday of the month logic
    schedule_snapshot_date =
        DATEADD(
            day,
            -MOD(DAYOFWEEK(LAST_DAY(schedule_snapshot_date)) - 6 + 7, 7),
            LAST_DAY(schedule_snapshot_date)
        )
 
{% if is_incremental() %}
AND DATE_TRUNC('month', schedule_snapshot_date) >
    COALESCE(
        (
            SELECT MAX(DATE_TRUNC('month', schedule_snapshot_date))
            FROM {{ this }}
        ),
        DATE '1900-01-01'
    )
{% endif %}
 