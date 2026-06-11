{{
   config(
        materialized='incremental',
        unique_key='hash(concat(schedule_snapshot_date,urno,home_airport_iata))',
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        database='DTP_SEMANTIC',
        schema='ACL',
        alias='ACL_FLIGHT_SCHEDULE_UTC_T'
)
}}

with latest_updates_dxb as (
    select *
    from {{ source('ACL','ACL_DXB_F') }}
    {% if is_incremental() %}
      where schedule_load_date > (
          select coalesce(max(schedule_snapshot_date), '1900-01-01'::date)
          from {{ this }}
          where home_airport_iata = 'DXB'
      )
    {% endif %}
),

latest_updates_dwc as (
    select *
    from {{ source('ACL','ACL_DWC_F') }}
    {% if is_incremental() %}
      where schedule_load_date > (
          select coalesce(max(schedule_snapshot_date), '1900-01-01'::date)
          from {{ this }}
          where home_airport_iata = 'DWC'
      )
    {% endif %}
),
check_acl as (
select
 a.schedule_load_date,
 a.urno,
 a.flight_number_without_suffix as flight_number,
 a.operational_suffix,
 a.direction as flight_direction,
 a.acl_last_updated as LAST_EDIT_DATETIME_ACL,
 a.aircraft_type_iata,
 a.action_code,
 a.ftyp as operational_status,
 a.airline_iata,
 a.clear_code,
 a.days_of_operation,
 a.home_airport_iata,
 a.last_next_airport_iata,
 a.org_dest_airport_iata,
 a.overnighting_count,
 a.requested_time,
 a.scheduled_datetime,
 a.scheduled_time,
 a.season_dim as season,
 a.seats as SEAT_COUNT,
 a.service_type_iata,
 a.slot_series_start_date,
 a.slot_series_end_date,
 a.terminal,
 a.turnaround_flight_number_schedules as turnaround_flight_number,
 a.TURNAROUND_OPERATIONAL_SUFFIX,
 a.original_scheduled_datetime,
 a.turnaround_id_schedules as TURNAROUND_FLIGHT_URNO,
 a.turnaround_flight_scheduled_time_schedules as turnaround_flight_scheduled_datetime,
 a.week_number as SCHEDULED_WEEK_NUMBER,
 a.aircraft_type_icao_afttab as AIRCRAFT_TYPE_ICAO,
 coalesce(a.aircraft_size_code_icao,a.aircraft_icao_size_code_dim) as aircraft_size_code_icao,
 a.airline_country,
 coalesce(a.airline_icao_afttab,a.airline_icao_sk_dim) as AIRLINE_ICAO,
 a.airline_name,
 a.last_next_airport_icao as last_next_airport_icao, 
 a.last_next_airport_country,
 a.org_dest_airport_icao_schedules as ORG_DEST_AIRPORT_ICAO,
 a.ORG_DEST_AIRPORT_NAME,
 a.org_dest_city,
 a.org_dest_country,
 a.org_dest_region,
 a.schedule_files_urno as SCHEDULE_FILE_UNIQUE_IDENTIFIER,
 a.rkey,
 a.flight_service_type_category,
 a.seqn as schedule_record_sequence_number
from latest_updates_dxb a
where schedule_files_urno is not null and direction <> 'B' and ftyp <> 'Z'
union all 
select
 a.schedule_load_date,
 a.urno,
 a.flight_number_without_suffix as flight_number,
 a.operational_suffix,
 a.direction as flight_direction,
 a.acl_last_updated as LAST_EDIT_DATETIME_ACL,
 a.aircraft_type_iata,
 a.action_code,
 a.ftyp as operational_status,
 a.airline_iata,
 a.clear_code,
 a.days_of_operation,
 a.home_airport_iata,
 a.last_next_airport_iata,
 a.org_dest_airport_iata,
 a.overnighting_count,
 a.requested_time,
 a.scheduled_datetime,
 a.scheduled_time,
 a.season_dim as season,
 a.seats as SEAT_COUNT,
 a.service_type_iata,
 a.slot_series_start_date,
 a.slot_series_end_date,
 a.terminal,
 a.turnaround_flight_number_schedules as turnaround_flight_number,
 a.TURNAROUND_OPERATIONAL_SUFFIX,
 a.original_scheduled_datetime,
 a.turnaround_id_schedules as TURNAROUND_FLIGHT_URNO,
 a.turnaround_flight_scheduled_time_schedules as turnaround_flight_scheduled_datetime,
 a.week_number as SCHEDULED_WEEK_NUMBER,
 a.aircraft_type_icao_afttab as AIRCRAFT_TYPE_ICAO,
 coalesce(a.aircraft_size_code_icao,a.aircraft_icao_size_code_dim) as aircraft_size_code_icao,
 a.airline_country,
 coalesce(a.airline_icao_afttab,a.airline_icao_sk_dim) as AIRLINE_ICAO,
 a.airline_name,
 a.last_next_airport_icao as last_next_airport_icao, 
 a.last_next_airport_country,
 a.org_dest_airport_icao_schedules as ORG_DEST_AIRPORT_ICAO,
 a.ORG_DEST_AIRPORT_NAME,
 a.org_dest_city,
 a.org_dest_country,
 a.org_dest_region,
 a.schedule_files_urno as SCHEDULE_FILE_UNIQUE_IDENTIFIER,
 a.rkey,
 a.flight_service_type_category,
 a.seqn as schedule_record_sequence_number
from latest_updates_dwc a 
where schedule_files_urno is not null and direction <> 'B' and ftyp <> 'Z'
),
final_rec as (
select * from check_acl a where schedule_load_date > '2025-10-20' 
),
dup_groups AS (
    SELECT
        home_airport_iata,
        season,
        schedule_load_date,
        SCHEDULE_FILE_UNIQUE_IDENTIFIER,
        schedule_record_sequence_number,
        flight_direction,
        TO_DATE(scheduled_datetime) AS scheduled_date
    FROM final_rec
    WHERE schedule_record_sequence_number IS NOT NULL
    GROUP BY
        home_airport_iata,
        season,
        schedule_load_date,
        SCHEDULE_FILE_UNIQUE_IDENTIFIER,
        schedule_record_sequence_number,
        flight_direction,
        TO_DATE(scheduled_datetime)
    HAVING COUNT(*) > 1
),
ranked_records AS (
    SELECT
        t.season,
        t.schedule_load_date,
        t.home_airport_iata,
        t.SCHEDULE_FILE_UNIQUE_IDENTIFIER,
        t.schedule_record_sequence_number,
        t.flight_direction,
        TO_DATE(t.scheduled_datetime) AS scheduled_date,
        t.urno,
        t.flight_number,
        t.operational_suffix,
        t.operational_status,
        t.LAST_EDIT_DATETIME_ACL,

        ROW_NUMBER() OVER (
            PARTITION BY
                t.home_airport_iata,
                t.season,
                t.schedule_load_date,
                t.SCHEDULE_FILE_UNIQUE_IDENTIFIER,
                t.schedule_record_sequence_number,
                t.flight_direction,
                TO_DATE(t.scheduled_datetime)
            ORDER BY
                CASE WHEN t.operational_status = 'O' THEN 1 ELSE 2 END,
                t.LAST_EDIT_DATETIME_ACL DESC
        ) AS rn
    FROM final_rec t
    INNER JOIN dup_groups d
        ON  t.season = d.season
        AND t.schedule_load_date = d.schedule_load_date
        AND t.SCHEDULE_FILE_UNIQUE_IDENTIFIER = d.SCHEDULE_FILE_UNIQUE_IDENTIFIER
        AND t.schedule_record_sequence_number = d.schedule_record_sequence_number
        AND t.flight_direction = d.flight_direction
        AND TO_DATE(t.scheduled_datetime) = d.scheduled_date
        AND t.home_airport_iata = d.home_airport_iata
),
deleted_rec as (
SELECT
    home_airport_iata,
    season,
    schedule_load_date,
    SCHEDULE_FILE_UNIQUE_IDENTIFIER,
    schedule_record_sequence_number,
    flight_direction,
    scheduled_date,
    urno,
    flight_number,
    operational_suffix,
    operational_status,
    LAST_EDIT_DATETIME_ACL
FROM ranked_records
QUALIFY rn = 2
),
total_rec_after_dedup AS (
    SELECT f.*
    FROM final_rec f
    WHERE NOT EXISTS (
        SELECT 1
        FROM deleted_rec d
        WHERE f.urno = d.urno
          AND f.schedule_load_date = d.schedule_load_date
          and f.home_airport_iata = d.home_airport_iata
    )
),
check_acl2 AS (
    SELECT *,
           TO_DATE(scheduled_datetime) AS flight_dt,
           TO_DATE(
               LAG(scheduled_datetime) OVER (
                   PARTITION BY
                       schedule_load_date,
                       schedule_file_unique_identifier,
                       schedule_record_sequence_number,
                       flight_direction,
                       home_airport_iata,
                       aircraft_type_iata
                   ORDER BY scheduled_datetime
               )
           ) AS prev_flight_dt
    FROM total_rec_after_dedup a
), 
drive_expected AS (
    SELECT 
        b.schedule_load_date,
        b.urno,
        b.home_airport_iata,
        b.flight_direction,
        b.aircraft_type_iata,
        MAX(b.flight_dt - f.value::INT) AS expected_prev_flight_dt
    FROM check_acl2 b
    LEFT JOIN LATERAL FLATTEN(
        INPUT => ARRAY_CONSTRUCT(1,2,3,4,5,6,7)
    ) f
        ON SUBSTR(
            b.days_of_operation,
            DAYOFWEEKISO(b.flight_dt - f.value::INT),
            1
        ) <> '0'
    GROUP BY
        b.schedule_load_date,
        b.urno,
        b.home_airport_iata,
        b.flight_direction,
        b.aircraft_type_iata
),
identified_breaks as
(
SELECT
        b.*,
        c.expected_prev_flight_dt,
        SUM(
            CASE
                WHEN b.prev_flight_dt IS NULL THEN 1
                WHEN b.prev_flight_dt <> c.expected_prev_flight_dt THEN 1
                ELSE 0
            END
        ) OVER (
            PARTITION BY
                b.schedule_load_date,
                b.schedule_file_unique_identifier,
                b.schedule_record_sequence_number,
                b.flight_direction,
                b.home_airport_iata,
                b.aircraft_type_iata
            ORDER BY b.flight_dt
            ROWS UNBOUNDED PRECEDING
        ) AS split_number,
        CASE
            WHEN b.prev_flight_dt IS NULL THEN 1
            WHEN b.prev_flight_dt <> c.expected_prev_flight_dt THEN 1
            ELSE 0
        END AS is_break
    FROM check_acl2 b
    JOIN drive_expected c
      ON b.schedule_load_date = c.schedule_load_date
     AND b.urno = c.urno
     AND b.home_airport_iata = c.home_airport_iata
     AND b.flight_direction = c.flight_direction
),
overall_records as (
select 
    SCHEDULE_LOAD_DATE as schedule_snapshot_date,
    URNO,
    HOME_AIRPORT_IATA,
    FLIGHT_DIRECTION,
    FLIGHT_NUMBER,
    OPERATIONAL_SUFFIX,
    LAST_EDIT_DATETIME_ACL,
    AIRCRAFT_TYPE_IATA,
    ACTION_CODE,
    operational_status,
    AIRLINE_IATA,
    CLEAR_CODE,
    DAYS_OF_OPERATION,
    LAST_NEXT_AIRPORT_IATA,
    ORG_DEST_AIRPORT_IATA,
    OVERNIGHTING_COUNT as overnight_count,
    REQUESTED_TIME,
    SCHEDULED_DATETIME,
    SCHEDULED_TIME,
    SEASON,
    SEAT_COUNT,
    SERVICE_TYPE_IATA,
    MIN(scheduled_datetime) OVER (PARTITION BY schedule_load_date,schedule_file_unique_identifier,SCHEDULE_RECORD_SEQUENCE_NUMBER,SPLIT_NUMBER,flight_direction,home_airport_iata,aircraft_type_iata) AS SLOT_SERIES_START_DATE,
    MAX(scheduled_datetime) OVER (PARTITION BY schedule_load_date,schedule_file_unique_identifier,SCHEDULE_RECORD_SEQUENCE_NUMBER,SPLIT_NUMBER,flight_direction,home_airport_iata,aircraft_type_iata) AS SLOT_SERIES_END_DATE,
    TERMINAL,
    TURNAROUND_FLIGHT_NUMBER,
    TURNAROUND_OPERATIONAL_SUFFIX,
    ORIGINAL_SCHEDULED_DATETIME,
    TURNAROUND_FLIGHT_URNO,
    TURNAROUND_FLIGHT_SCHEDULED_DATETIME,
    SCHEDULED_WEEK_NUMBER,
    AIRCRAFT_TYPE_ICAO,
    AIRCRAFT_SIZE_CODE_ICAO,
    AIRLINE_COUNTRY,
    AIRLINE_ICAO,
    AIRLINE_NAME,
    LAST_NEXT_AIRPORT_ICAO,
    LAST_NEXT_AIRPORT_COUNTRY,
    ORG_DEST_AIRPORT_ICAO,
    ORG_DEST_AIRPORT_NAME,
    ORG_DEST_CITY,
    ORG_DEST_COUNTRY,
    ORG_DEST_REGION,
    SCHEDULE_FILE_UNIQUE_IDENTIFIER,
    RKEY,
    FLIGHT_SERVICE_TYPE_CATEGORY,
    SCHEDULE_RECORD_SEQUENCE_NUMBER,
    split_number as sequence_continuous_segment_id
from identified_breaks
)
select s.* , CURRENT_TIMESTAMP as load_date from overall_records s
LEFT JOIN {{ source('ACL','SEASON_D')}} f on s.season = f.season_code and f.dbt_valid_to is null 
where (s.SCHEDULED_DATETIME <= f.season_end) and (s.schedule_snapshot_date <= to_date(f.season_end))
