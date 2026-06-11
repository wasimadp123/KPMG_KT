{{
  config(
    materialized='incremental',
    unique_key='hash(concat(airport,urno, interval_start, interval_end))',
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns',
    database='DTP_SEMANTIC',
    schema='FLIGHT_EVENTS',
    pre_hook = ['DELETE FROM DTP_SEMANTIC.FLIGHT_EVENTS.AIRCRAFT_ON_STAND_USAGE as tt
                USING (SELECT DISTINCT airport,rotation_id 
                        FROM DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T AS aog 
                        INNER JOIN DTP_DATAMART.FLIGHT.INCR_URNOS AS ir on aog.urno = ir.urno and aog.airport = ir.hopo) as ss 
                WHERE tt.airport = ss.airport and  tt.rotation_id = ss.rotation_id',
                'DELETE FROM DTP_SEMANTIC.FLIGHT_EVENTS.AIRCRAFT_ON_STAND_USAGE as tt
                USING (SELECT DISTINCT airport,rotation_id 
                        FROM DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T 
                        Where stand_to is not null and actual_inblock_time_aibt_dubai is not null and actual_stand_occupancy_end_time is null) as ss 
                WHERE tt.airport = ss.airport and  tt.rotation_id = ss.rotation_id'
                ]
  )
}}

with arrival_features as (
    select distinct airport,
           rotation_id,
           flight_number as arrival_flight_number,
           service_type_code as arrival_service_type_code,
           flight_nature_code as arrival_flight_nature_code,
           terminal as arrival_terminal
    from  {{ ref('flight_events_t') }}
    where flight_direction = 'A'
),
departure_features as (
    select distinct airport,
           rotation_id,
           flight_number as departure_flight_number,
           service_type_code as departure_service_type_code,
           flight_nature_code as departure_flight_nature_code,
           terminal as departure_terminal
    from {{ ref('flight_events_t') }}
    where flight_direction = 'D'
),
max_date as (
    select MAX(LOAD_DATE) as load_date
    from {{ ref('flight_events_t') }}
),
rkey_update 
As (
   select distinct f."Rotation_ID" as ROTATION_ID, f."Airport" as airport
   from {{ ref('incr_urnos') }} r
   inner join {{ ref('flight_movement_f') }} f
   on r.hopo = f."Airport" and r.urno = f.urno
   union 
   select distinct rotation_id, airport 
   from {{ ref('flight_events_t') }}
   where stand_to is not null and actual_inblock_time_aibt_dubai is not null and actual_stand_occupancy_end_time is null
),
stand_intervals AS (
    SELECT
        aog.ROTATION_ID,
        aog.urno,
        aog.airport,
        aog.flight_number,
        aog.flight_direction,
        aog.airline_group,
        aog.aircraft_type_iata,
        aog.aircraft_type_icao,
        aog.aircraft_registration,
        aog.aircraft_icao_size_code,
        aog.stand,
        aog.stand_concourse_apron,
        aog.stand_from,
        aog.stand_from_concourse_apron,
        aog.stand_to,
        aog.stand_to_concourse_apron,
        st.size_code as stand_to_size_code,
        null as stand_to_location,
        scheduled_inblock_time_sibt_dubai as scheduled_stand_occupancy_start_time ,
        scheduled_stand_occupancy_end_time,
        actual_inblock_time_aibt_dubai as actual_stand_occupancy_start_time,
        actual_stand_occupancy_end_time,
        a.arrival_flight_nature_code as arrival_flight_nature,
        d.departure_flight_nature_code as departure_flight_nature,
        a.arrival_terminal,
        d.departure_terminal,
        cast(aog.load_date as TIMESTAMP_NTZ) as load_date
    FROM {{ ref('flight_events_t') }} aog 
    inner join rkey_update ir on ir.ROTATION_ID = aog.ROTATION_ID and ir.airport = aog.airport
    left join {{ ref('l4_stand_d') }} st on aog.stand_to = st.stand_code and aog.airport = st.airport
    left join arrival_features a on aog.airport = a.airport and aog.rotation_id = a.rotation_id
    left join departure_features d on aog.airport = d.airport and aog.rotation_id = d.rotation_id
    WHERE stand_to IS NOT NULL
      AND actual_inblock_time_aibt_dubai IS NOT NULL and operational_status not in ('N', 'X')
),
 
/* ---------- 2) Clip to analysis window & keep positive intervals ---------- */
intervals_clipped AS (
    SELECT
        s.*,
        LEAST(actual_stand_occupancy_start_time,  scheduled_stand_occupancy_start_time ) AS start_ts,
        GREATEST(coalesce(actual_stand_occupancy_end_time,m.load_date), coalesce(scheduled_stand_occupancy_end_time,m.load_date))  AS end_ts,
        'COMBINED' AS interval_type
    FROM stand_intervals s, max_date m
    UNION ALL
    SELECT
        s.*,
        s.scheduled_stand_occupancy_start_time as start_ts, 
        coalesce(s.scheduled_stand_occupancy_end_time, m.load_date)  AS end_ts,
        'SCHEDULED' AS interval_type
    FROM stand_intervals s , max_date m
    UNION ALL
    SELECT
        s.*,
        s.actual_stand_occupancy_start_time as start_ts,
        coalesce(s.actual_stand_occupancy_end_time, m.load_date)  AS end_ts,
        'ACTUAL' AS interval_type
    FROM stand_intervals s, max_date m
),
 
/* ---------- 3) Convert to 5-min index (start-inclusive / end-exclusive) ---------- */
indexed AS (
    SELECT
        *,
        FLOOR(DATEDIFF('minute', '1970-01-01'::TIMESTAMP_NTZ, start_ts) / 5)     AS idx_start,
        FLOOR((DATEDIFF('minute', '1970-01-01'::TIMESTAMP_NTZ, end_ts) - 1) / 5) AS idx_end
    FROM intervals_clipped
    WHERE end_ts > start_ts
),
indexed_valid AS (
    SELECT * FROM indexed WHERE idx_end >= idx_start
),
 
/* ---------- 4) Expand EXACTLY the needed buckets per interval ---------- */
bucketized AS (
    SELECT
        DATEADD('minute', 5 * g.value, '1970-01-01'::TIMESTAMP_NTZ)                      AS interval_start,
        DATEADD('minute', 5, DATEADD('minute', 5 * g.value, '1970-01-01'::TIMESTAMP_NTZ)) AS interval_end,
        i.*,
        HASH(i.airport, i.urno, interval_start, interval_end) AS bucket_key
        FROM indexed_valid i
    -- value runs from idx_start .. idx_end (inclusive)
    JOIN LATERAL FLATTEN(
        INPUT => ARRAY_GENERATE_RANGE(i.idx_start, i.idx_end + 1)  -- end is exclusive
    ) g
),
all_bucketized as ( 
    select  interval_start,
            interval_end,
            flight_number,
            flight_direction,
            rotation_id,
            urno,
            airport,
            airline_group,
            aircraft_type_iata,
            aircraft_type_icao,
            aircraft_registration,
            aircraft_icao_size_code,
            stand,
            stand_concourse_apron,
            stand_from,
            stand_from_concourse_apron,
            stand_to,
            stand_to_concourse_apron,
            stand_to_size_code,
            stand_to_location,
            scheduled_stand_occupancy_start_time ,
            scheduled_stand_occupancy_end_time,
            actual_stand_occupancy_start_time,
            actual_stand_occupancy_end_time,
            arrival_flight_nature,
            departure_flight_nature,
            arrival_terminal,
            departure_terminal,
            MAX(IFF(interval_type = 'SCHEDULED', 1, 0)) OVER (PARTITION BY bucket_key) AS schedule_flag,
            MAX(IFF(interval_type = 'ACTUAL', 1, 0)) OVER (PARTITION BY bucket_key) AS actual_flag,
            load_date
    from bucketized
    QUALIFY interval_type = 'COMBINED'
)

select * from all_bucketized
where schedule_flag = 1  or actual_flag = 1 --  remove the combination of 0 & 0