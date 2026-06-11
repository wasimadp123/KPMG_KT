{{
    config(
        materialized='ephemeral'
    )
}}


{%- set _is_incremental = false -%}
{%- set _historical_start_date_query -%}
    SELECT MIN(DATE(actual_time_dubai)) as min_date
    FROM {{ source('DTP_SEMANTIC_FLIGHT_LOAD', 'FLIGHT_LOAD_V') }}
    WHERE actual_time_dubai IS NOT NULL
{%- endset -%}
{%- if execute -%}
    {%- set results = run_query(_historical_start_date_query) -%}
    {%- if results and results.columns[0].values() -%}
        {%- set _historical_start_date = results.columns[0].values()[0] -%}
    {%- else -%}
        {%- set _historical_start_date = '1900-01-01' -%}
    {%- endif -%}
{%- else -%}
    {%- set _historical_start_date = '1900-01-01' -%}
{%- endif -%}
{%- if execute and not flags.FULL_REFRESH -%}
    {%- set parent_relation = adapter.get_relation(
        database='DTP_DATAMART',
        schema='CORPORATE_KPI',
        identifier='KPI_REPOSITORY_F'
    ) -%}
    {%- if parent_relation is not none -%}
        {%- set count_query -%}
            SELECT COUNT(*) AS cnt
            from {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_REPOSITORY_F') }}
            WHERE KPI_ID IN (SELECT distinct KPI_ID FROM  {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_TYPES_D') }}
                             where KPI_TYPE_TECHNICAL = 'Corporate KPI'
            )
        {%- endset -%}
        {%- set results = run_query(count_query) -%}
        {%- if results and results.columns[0].values()[0] > 0 -%}
            {%- set _is_incremental = true -%}
        {%- endif -%}
    {%- endif -%}
{%- endif %}

-- Start of SQL query
WITH

date_range AS (
    {% if _is_incremental %}
        -- Incremental: Find the smallest max event_date among KPIs and process from there
        SELECT MIN(max_event_date) + 1 AS start_date,
               DATEADD(day, -1, CURRENT_DATE()) AS end_date
        FROM (
            SELECT KPI_ID, MAX(event_date) AS max_event_date
            FROM {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_REPOSITORY_F') }}
            WHERE KPI_ID IN (
                -- Daily KPIs (used to drive the incremental window)
                SELECT distinct KPI_ID FROM  {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_TYPES_D') }}
                where KPI_TYPE_TECHNICAL = 'Corporate KPI' and frequency_of_updation = 'Daily'
                -- Monthly KPIs are excluded here so they don't drag the start_date back
                -- 'KPI0070', 'KPI0024', 'KPI0079', 'KPI0081', 'KPI0037', 'KPI0003'
            )
            GROUP BY KPI_ID
        )
    {% else %}
        -- Historical: Start from 2022 when table doesn't exist or count = 0
        SELECT 
            '{{ _historical_start_date }}'::DATE AS start_date,
            DATEADD(day, -1, CURRENT_DATE()) AS end_date
    {% endif %}
),

pax_count_base AS (
    SELECT
        v.ACTUAL_TIME_DUBAI::DATE AS flight_date,
        v.AIRPORT AS Airport,
        v.TERMINAL AS Terminal,
        v.AIRLINE_GROUP AS airline_group,
        v.FLIGHT_DIRECTION AS flight_direction,
        v.FLIGHT_NATURE_CODE AS flight_nature_code,
        v.FLIGHT_NATURE AS flight_nature,
        v.COUNTRY AS country,
        v.TOTAL_PASSENGERS AS TOTAL_PASSENGERS,
        v.DIRECT_PASSENGERS AS DIRECT_PASSENGERS,
        v.TRANSFER_PASSENGERS AS TRANSFER_PASSENGERS,
        v.TRANSIT_PASSENGERS AS TRANSIT_PASSENGERS,
        v.SEAT_COUNT AS SEAT_COUNT
    FROM {{ source('DTP_SEMANTIC_FLIGHT_LOAD', 'FLIGHT_LOAD_V') }} v
    WHERE 1=1
    AND v.OPERATIONAL_STATUS = 'O' 
    AND v.FLIGHT_NATURE_CODE LIKE 'P%'  -- Passenger Scheduled
    {% if _is_incremental %}
        -- For incremental: need 730 days back from the earliest date we're processing
        AND v.ACTUAL_TIME_DUBAI::DATE >= DATEADD(day, -730, (SELECT start_date FROM date_range))
        AND v.ACTUAL_TIME_DUBAI::DATE <= (SELECT end_date FROM date_range)
    {% else %}
        AND v.ACTUAL_TIME_DUBAI::DATE BETWEEN (SELECT start_date FROM date_range)
                                           AND (SELECT end_date FROM date_range)
    {% endif %}
),

-- Same grain and selection as pax_count_base; facts from latest snapshot row per movement
pax_count_monthly_snapshot_base AS (
    SELECT
        s.ACTUAL_TIME_DUBAI::DATE AS flight_date,
        s.AIRPORT AS Airport,
        s.TERMINAL AS Terminal,
        s.AIRLINE_GROUP AS airline_group,
        s.FLIGHT_DIRECTION AS flight_direction,
        s.FLIGHT_NATURE_CODE AS flight_nature_code,
        s.FLIGHT_NATURE AS flight_nature,
        s.COUNTRY AS country,
        CAST(s.TOTAL_PASSENGERS AS NUMBER(38,0)) AS TOTAL_PASSENGERS,
        CAST(s.DIRECT_PASSENGERS AS NUMBER(38,0)) AS DIRECT_PASSENGERS,
        CAST(s.TRANSFER_PASSENGERS AS NUMBER(38,0)) AS TRANSFER_PASSENGERS,
        CAST(s.TRANSIT_PASSENGERS AS NUMBER(38,0)) AS TRANSIT_PASSENGERS,
        CAST(s.SEAT_COUNT AS NUMBER(38,0)) AS SEAT_COUNT
    FROM {{ source('DTP_SEMANTIC_FLIGHT_LOAD', 'FLIGHT_LOAD_SNAPSHOT') }} s
    WHERE s.OPERATIONAL_STATUS = 'O'
      AND s.FLIGHT_NATURE_CODE LIKE 'P%'
      AND s.ACTUAL_TIME_DUBAI IS NOT NULL
    {% if _is_incremental %}
        AND s.ACTUAL_TIME_DUBAI::DATE >= DATEADD(day, -730, (SELECT start_date FROM date_range))
        AND s.ACTUAL_TIME_DUBAI::DATE <= (SELECT end_date FROM date_range)
    {% else %}
        AND s.ACTUAL_TIME_DUBAI::DATE BETWEEN (SELECT start_date FROM date_range)
                                               AND (SELECT end_date FROM date_range)
    {% endif %}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY s.URNO, s.AIRPORT, s.ACTUAL_TIME_DUBAI::DATE
        ORDER BY s.SNAPSHOT_TS DESC NULLS LAST, s.LOAD_DATE DESC NULLS LAST
    ) = 1
),

ops_base AS (
    SELECT
        block_schedule_time_dubai::DATE AS block_schedule_time,
        Airport, 
        Terminal,
        STAND_CONCOURSE_APRON, 
        AIRLINE_GROUP, 
        flight_direction, 
        FLIGHT_NATURE, 
        flight_nature_code,
        AIRLINE_IATA, 
        AIRCRAFT_TYPE_IATA,
        CASE WHEN flight_direction = 'A' AND ABS(DATEDIFF('minute', scheduled_inblock_time_sibt_dubai, actual_inblock_time_aibt_dubai)) < 15 THEN 1 
             WHEN flight_direction = 'D' AND ABS(DATEDIFF('minute', scheduled_offblock_time_sobt_dubai, actual_offblock_time_aobt_dubai)) < 15 THEN 1
             ELSE 0 END AS on_time_check,
        1 AS total_flight
    FROM {{ ref('flight_events_t') }}
    WHERE operational_status = 'O' 
      AND flight_direction IN ('A', 'D')
    {% if _is_incremental %}
        -- For incremental: need 730 days back from the earliest date we're processing
        AND block_schedule_time_dubai::DATE >= DATEADD(day, -730, (SELECT start_date FROM date_range))
        AND block_schedule_time_dubai::DATE <= (SELECT end_date FROM date_range)
    {% else %}
        AND block_schedule_time_dubai::DATE BETWEEN (SELECT start_date FROM date_range)
                                                AND (SELECT end_date FROM date_range)
    {% endif %}
),

runway_movements_base AS (
    SELECT
        block_schedule_time_dubai::DATE AS block_schedule_time,
        Airport, 
        Terminal,
        STAND_CONCOURSE_APRON, 
        AIRLINE_GROUP, 
        flight_direction, 
        FLIGHT_NATURE, 
        flight_nature_code,
        AIRLINE_IATA, 
        AIRCRAFT_TYPE_IATA,
        runway,
        urno,
        1 AS total_movement
    FROM {{ ref('flight_events_t') }}
    WHERE operational_status IN ('O', 'B', 'Z') 
      AND flight_direction IN ('A', 'D')
    {% if _is_incremental %}
        -- For incremental: need 730 days back from the earliest date we're processing
        AND block_schedule_time_dubai::DATE >= DATEADD(day, -730, (SELECT start_date FROM date_range))
        AND block_schedule_time_dubai::DATE <= (SELECT end_date FROM date_range)
    {% else %}
        AND block_schedule_time_dubai::DATE BETWEEN (SELECT start_date FROM date_range)
                                                AND (SELECT end_date FROM date_range)
    {% endif %}
),

pier_service_base AS (
    SELECT
        v.ACTUAL_TIME_DUBAI::DATE AS flight_date,
        v.AIRPORT AS Airport,
        v.TERMINAL AS Terminal,
        v.CONCOURSE AS Concourse,
        v.AIRLINE_GROUP AS airline_group,
        v.AIRLINE_IATA AS airline_iata,
        v.AIRCRAFT_TYPE_IATA AS aircraft_type_iata,
        v.FLIGHT_NATURE_CODE AS flight_nature_code,
        v.FLIGHT_NATURE AS flight_nature,
        v.TOTAL_PASSENGERS AS total_passengers,
        v.STAND_TYPE AS stand_type,
        v.COUNTRY AS country,
        -- Calculate passengers on contact stands (numerator)
        CASE 
            WHEN v.STAND_TYPE = 'contact' 
            THEN v.TOTAL_PASSENGERS 
            ELSE 0 
        END AS contact_stand_passengers,
        -- Total passengers for all stand types (denominator)
        v.TOTAL_PASSENGERS AS total_passengers_all_stands
    FROM {{ source('DTP_SEMANTIC_FLIGHT_LOAD', 'FLIGHT_LOAD_V') }} v
    WHERE 1=1
        -- Selection Criteria: Passenger flights (Nature code = Passenger flights)
        AND v.FLIGHT_NATURE_CODE LIKE 'P%'  -- Passenger Scheduled
        -- Selection Criteria: Operational status = O (operational flights)
        AND v.OPERATIONAL_STATUS = 'O'
        AND v.TOTAL_PASSENGERS >= 0

    {% if _is_incremental %}
        -- For incremental: need 730 days back from the earliest date we're processing
        AND v.ACTUAL_TIME_DUBAI::DATE >= DATEADD(day, -730, (SELECT start_date FROM date_range))
        AND v.ACTUAL_TIME_DUBAI::DATE <= (SELECT end_date FROM date_range)
    {% else %}
        AND v.ACTUAL_TIME_DUBAI::DATE BETWEEN (SELECT start_date FROM date_range)
                                           AND (SELECT end_date FROM date_range)
    {% endif %}
),

-- Monthly A/C runway movements: row count by Airport, Terminal, Airline_Group, Direction, Flight nature
monthly_ac_runway_movements_base AS (
    SELECT
        v.ACTUAL_TIME_DUBAI::DATE AS flight_date,
        v.AIRPORT AS Airport,
        v.TERMINAL AS Terminal,
        v.AIRLINE_GROUP AS airline_group,
        v.FLIGHT_DIRECTION AS flight_direction,
        v.FLIGHT_NATURE AS flight_nature,
        v.FLIGHT_NATURE_CODE AS flight_nature_code,
        1 AS movement_count
    FROM {{ source('DTP_SEMANTIC_FLIGHT_LOAD', 'FLIGHT_LOAD_V') }} v
    WHERE v.ACTUAL_TIME_DUBAI IS NOT NULL
    {% if _is_incremental %}
        AND v.ACTUAL_TIME_DUBAI::DATE >= DATEADD(day, -730, (SELECT start_date FROM date_range))
        AND v.ACTUAL_TIME_DUBAI::DATE <= (SELECT end_date FROM date_range)
    {% else %}
        AND v.ACTUAL_TIME_DUBAI::DATE BETWEEN (SELECT start_date FROM date_range)
                                           AND (SELECT end_date FROM date_range)
    {% endif %}
),

valid_loaded_dates AS (
    SELECT DISTINCT ACTUAL_TIME_DUBAI::DATE AS flight_date
    FROM {{ source('DTP_SEMANTIC_FLIGHT_LOAD', 'FLIGHT_LOAD_V') }}
    WHERE ACTUAL_TIME_DUBAI IS NOT NULL
    {% if _is_incremental %}
      AND ACTUAL_TIME_DUBAI::DATE >= DATEADD(day, -730, (SELECT start_date FROM date_range))
      AND ACTUAL_TIME_DUBAI::DATE <= (SELECT end_date FROM date_range)
    {% else %}
      AND ACTUAL_TIME_DUBAI::DATE BETWEEN (SELECT start_date FROM date_range) AND (SELECT end_date FROM date_range)
    {% endif %}
    UNION
    SELECT DISTINCT block_schedule_time_dubai::DATE AS flight_date
    FROM {{ ref('flight_events_t') }}
    WHERE block_schedule_time_dubai IS NOT NULL
    {% if _is_incremental %}
      AND block_schedule_time_dubai::DATE >= DATEADD(day, -730, (SELECT start_date FROM date_range))
      AND block_schedule_time_dubai::DATE <= (SELECT end_date FROM date_range)
    {% else %}
      AND block_schedule_time_dubai::DATE BETWEEN (SELECT start_date FROM date_range) AND (SELECT end_date FROM date_range)
    {% endif %}
),

period_completeness AS (
    SELECT 
        ts.event_date,
        ts.time_grain,
        ts.Period_Type,
        COUNT(vld.flight_date) AS available_days,
        DATEDIFF(day, MAX(ts.start_date), MAX(ts.end_date)) + 1 AS required_days
    FROM {{ ref('kpi_time_series_d') }} ts
    LEFT JOIN valid_loaded_dates vld
        ON vld.flight_date BETWEEN ts.start_date AND ts.end_date
    GROUP BY 1, 2, 3
),

kpi_catalog_lookup AS (
    SELECT 
        kpi_id,
        kpi_name,
        kpi_status,
        polarity
    FROM {{ ref('kpi_calculation_engine_control_f') }}
    where kpi_calculation_indicator = 1
    and kpi_id in (
        SELECT distinct KPI_ID FROM  {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_TYPES_D') }}
        where KPI_TYPE_TECHNICAL = 'Corporate KPI'
    )
),

pax_kpi AS (
    SELECT 
        ts.event_date,
        b.Airport,
        b.Terminal,
        b.airline_group,
        b.flight_direction,
        b.flight_nature_code,
        b.flight_nature,
        b.country,
        ts.time_grain,
        ts.Period_Type,
        f.value:kpi_id::STRING AS KPI_id,
        f.value:numerator::NUMBER AS numerator,
        f.value:denominator::NUMBER AS denominator,
        CURRENT_TIMESTAMP() AS load_date
    FROM pax_count_base b
    JOIN {{ ref('kpi_time_series_d') }} ts
      ON b.flight_date BETWEEN ts.start_date AND ts.end_date,
         LATERAL FLATTEN(input => ARRAY_CONSTRUCT(
             OBJECT_CONSTRUCT('kpi_id','KPI0069', 'numerator',TOTAL_PASSENGERS, 'denominator',0),
             OBJECT_CONSTRUCT('kpi_id','KPI0023', 'numerator',DIRECT_PASSENGERS, 'denominator',0),
             OBJECT_CONSTRUCT('kpi_id','KPI0078', 'numerator',TRANSFER_PASSENGERS, 'denominator',0),
             OBJECT_CONSTRUCT('kpi_id','KPI0080', 'numerator',TRANSIT_PASSENGERS, 'denominator',0),
             OBJECT_CONSTRUCT('kpi_id','KPI0036', 'numerator',TOTAL_PASSENGERS, 'denominator',SEAT_COUNT)
         )) f
),

-- Catalog monthly passenger/load KPIs (snapshot base): MTD, QTD, YTD, last complete month/quarter/half-year.
-- Excludes Daily and Weekly. QTD/YTD omit PreviousPeriod per reporting spec (only Actual + PreviousYear).
pax_kpi_monthly AS (
    SELECT 
        ts.event_date,
        b.Airport,
        b.Terminal,
        b.airline_group,
        b.flight_direction,
        b.flight_nature_code,
        b.flight_nature,
        b.country,
        ts.time_grain,
        ts.Period_Type,
        f.value:kpi_id::STRING AS KPI_id,
        f.value:numerator::NUMBER AS numerator,
        f.value:denominator::NUMBER AS denominator,
        CURRENT_TIMESTAMP() AS load_date
    FROM pax_count_monthly_snapshot_base b
    JOIN {{ ref('kpi_time_series_d') }} ts
      ON b.flight_date BETWEEN ts.start_date AND ts.end_date
     AND ts.time_grain IN (
            'Month_To_Date',
            'Quarter_To_Date',
            'Year_To_Date',
            'Monthly_Last_Complete_Month',
            'Quarterly_Last_Complete_Quarter',
            'Half_Year_Last_Complete_Half_Year'
        )
     AND NOT (
            ts.time_grain IN ('Quarter_To_Date', 'Year_To_Date')
            AND ts.Period_Type = 'PreviousPeriod'
        ),
         LATERAL FLATTEN(input => ARRAY_CONSTRUCT(
             OBJECT_CONSTRUCT('kpi_id','KPI0070', 'numerator',TOTAL_PASSENGERS, 'denominator',0),
             OBJECT_CONSTRUCT('kpi_id','KPI0024', 'numerator',DIRECT_PASSENGERS, 'denominator',0),
             OBJECT_CONSTRUCT('kpi_id','KPI0079', 'numerator',TRANSFER_PASSENGERS, 'denominator',0),
             OBJECT_CONSTRUCT('kpi_id','KPI0081', 'numerator',TRANSIT_PASSENGERS, 'denominator',0),
             OBJECT_CONSTRUCT('kpi_id','KPI0037', 'numerator',TOTAL_PASSENGERS, 'denominator',SEAT_COUNT)
         )) f
),

monthly_ac_runway_movements_kpi AS (
    SELECT
        ts.event_date,
        b.Airport,
        b.Terminal,
        b.airline_group,
        b.flight_direction,
        b.flight_nature,
        b.flight_nature_code,
        ts.time_grain,
        ts.Period_Type,
        f.value:kpi_id::STRING AS KPI_id,
        f.value:numerator::NUMBER AS numerator,
        f.value:denominator::NUMBER AS denominator,
        CURRENT_TIMESTAMP() AS load_date
    FROM monthly_ac_runway_movements_base b
    JOIN {{ ref('kpi_time_series_d') }} ts
      ON b.flight_date BETWEEN ts.start_date AND ts.end_date
     AND ts.time_grain IN (
            'Month_To_Date',
            'Quarter_To_Date',
            'Year_To_Date',
            'Monthly_Last_Complete_Month',
            'Quarterly_Last_Complete_Quarter',
            'Half_Year_Last_Complete_Half_Year'
        )
     AND NOT (
            ts.time_grain IN ('Quarter_To_Date', 'Year_To_Date')
            AND ts.Period_Type = 'PreviousPeriod'
        ),
         LATERAL FLATTEN(input => ARRAY_CONSTRUCT(
             OBJECT_CONSTRUCT('kpi_id','KPI0003', 'numerator', b.movement_count, 'denominator', 0)
         )) f
),

ops_kpi AS (
    SELECT
        ts.event_date,
        b.Airport,
        b.Terminal,
        b.STAND_CONCOURSE_APRON,
        b.AIRLINE_GROUP AS airline_group,
        b.flight_direction,
        b.FLIGHT_NATURE,
        b.flight_nature_code,
        b.AIRLINE_IATA,
        b.AIRCRAFT_TYPE_IATA,
        ts.time_grain,
        ts.Period_Type,
        f.value:kpi_id::STRING AS KPI_id,
        f.value:numerator::NUMBER AS numerator,
        f.value:denominator::NUMBER AS denominator,
        CURRENT_TIMESTAMP() AS load_date
    FROM ops_base b
    JOIN {{ ref('kpi_time_series_d') }} ts
       ON b.block_schedule_time BETWEEN ts.start_date AND ts.end_date,
         LATERAL FLATTEN(input => ARRAY_CONSTRUCT(
             OBJECT_CONSTRUCT('kpi_id','KPI0061', 'numerator',on_time_check, 'denominator',total_flight)
         )) f
),

runway_movements_kpi AS (
    SELECT
        ts.event_date,
        b.Airport,
        b.Terminal,
        b.STAND_CONCOURSE_APRON,
        b.AIRLINE_GROUP AS airline_group,
        b.flight_direction,
        b.FLIGHT_NATURE,
        b.flight_nature_code,
        b.AIRLINE_IATA,
        b.AIRCRAFT_TYPE_IATA,
        b.runway,
        ts.time_grain,
        ts.Period_Type,
        f.value:kpi_id::STRING AS KPI_id,
        f.value:numerator::NUMBER AS numerator,
        f.value:denominator::NUMBER AS denominator,
        CURRENT_TIMESTAMP() AS load_date
    FROM runway_movements_base b
    JOIN {{ ref('kpi_time_series_d') }} ts
       ON b.block_schedule_time BETWEEN ts.start_date AND ts.end_date,
         LATERAL FLATTEN(input => ARRAY_CONSTRUCT(
             OBJECT_CONSTRUCT('kpi_id','KPI0002', 'numerator',total_movement, 'denominator',1)
         )) f
),

pier_service_kpi AS (
    SELECT
        ts.event_date,
        b.Airport,
        b.Terminal,
        b.Concourse,
        b.airline_group,
        b.airline_iata,
        b.aircraft_type_iata,
        b.flight_nature_code,
        b.flight_nature,
        b.country,
        ts.time_grain,
        ts.Period_Type,
        f.value:kpi_id::STRING AS KPI_id,
        f.value:numerator::NUMBER AS numerator,
        f.value:denominator::NUMBER AS denominator,
        CURRENT_TIMESTAMP() AS load_date
    FROM pier_service_base b
    JOIN {{ ref('kpi_time_series_d') }} ts
      ON b.flight_date BETWEEN ts.start_date AND ts.end_date,
         LATERAL FLATTEN(input => ARRAY_CONSTRUCT(
             OBJECT_CONSTRUCT('kpi_id','KPI0045', 'numerator', contact_stand_passengers, 'denominator', total_passengers_all_stands)
         )) f
)

, unioned_metrics AS (
SELECT  
    kc.KPI_id,
    kc.kpi_name,
    pk.event_date, 
    OBJECT_CONSTRUCT(
    'Airport', COALESCE(pk.Airport, ''),
    'Terminal', COALESCE(pk.Terminal, ''),
    'Airline_Group', COALESCE(pk.airline_group, ''),
    'Flight_Direction', COALESCE(pk.flight_direction, ''),
    'Flight_Nature_Code', COALESCE(pk.flight_nature_code, ''),
    'Flight_Nature', COALESCE(pk.flight_nature, ''),
    'Country', COALESCE(pk.country, '')
) AS KPI_dimensions,
    kc.kpi_status,
    kc.polarity,
    pk.time_grain,
    pk.Period_Type,
    pk.load_date,
    SUM(pk.numerator) AS numerator,
    CASE WHEN kc.kpi_id IN ('KPI0036') 
         THEN SUM(pk.denominator)
         ELSE 1 END AS denominator    
FROM kpi_catalog_lookup kc
LEFT JOIN pax_kpi pk ON kc.KPI_id = pk.KPI_id
WHERE pk.KPI_id IS NOT NULL
GROUP BY 1,2,3,4,5,6,7,8,9

UNION ALL

SELECT  
    kc.KPI_id,
    kc.kpi_name,
    pm.event_date, 
    OBJECT_CONSTRUCT(
    'Airport', COALESCE(pm.Airport, ''),
    'Terminal', COALESCE(pm.Terminal, ''),
    'Airline_Group', COALESCE(pm.airline_group, ''),
    'Flight_Direction', COALESCE(pm.flight_direction, ''),
    'Flight_Nature_Code', COALESCE(pm.flight_nature_code, ''),
    'Flight_Nature', COALESCE(pm.flight_nature, ''),
    'Country', COALESCE(pm.country, '')
) AS KPI_dimensions,
    kc.kpi_status,
    kc.polarity,
    pm.time_grain,
    pm.Period_Type,
    pm.load_date,
    SUM(pm.numerator) AS numerator,
    CASE WHEN kc.kpi_id IN ('KPI0037') 
         THEN SUM(pm.denominator)
         ELSE 1 END AS denominator    
FROM kpi_catalog_lookup kc
LEFT JOIN pax_kpi_monthly pm ON kc.KPI_id = pm.KPI_id
WHERE pm.KPI_id IS NOT NULL
GROUP BY 1,2,3,4,5,6,7,8,9

UNION ALL

SELECT  
    kc.KPI_id,
    kc.kpi_name,
    mrm.event_date, 
    OBJECT_CONSTRUCT(
    'Airport', COALESCE(mrm.Airport, ''),
    'Terminal', COALESCE(mrm.Terminal, ''),
    'Airline_Group', COALESCE(mrm.airline_group, ''),
    'Flight_Direction', COALESCE(mrm.flight_direction, ''),
    'Flight_Nature', COALESCE(mrm.flight_nature, ''),
    'Flight_Nature_Code', COALESCE(mrm.flight_nature_code, '')
) AS KPI_dimensions,
    kc.kpi_status,
    kc.polarity,
    mrm.time_grain,
    mrm.Period_Type,
    mrm.load_date,
    SUM(mrm.numerator) AS numerator,
    1 AS denominator
FROM kpi_catalog_lookup kc
LEFT JOIN monthly_ac_runway_movements_kpi mrm ON kc.KPI_id = mrm.KPI_id
WHERE mrm.KPI_id IS NOT NULL
GROUP BY 1,2,3,4,5,6,7,8,9

UNION ALL

SELECT 
    kc.KPI_id,
    kc.kpi_name,
    ok.event_date, 
    OBJECT_CONSTRUCT(
    'Airport', COALESCE(ok.Airport, ''),
    'Terminal', COALESCE(ok.Terminal, ''),
    'Stand_Concourse_Apron', COALESCE(ok.STAND_CONCOURSE_APRON, ''),
    'Airline_Group', COALESCE(ok.Airline_Group, ''),
    'Flight_Direction', COALESCE(ok.flight_direction, ''),
    'Flight_Nature', COALESCE(ok.FLIGHT_NATURE, ''),
    'Flight_Nature_Code', COALESCE(ok.flight_nature_code, ''),
    'Airline_IATA', COALESCE(ok.AIRLINE_IATA, ''),
    'Aircraft_Type_IATA', COALESCE(ok.AIRCRAFT_TYPE_IATA, '')
     ) AS KPI_dimensions,
    kc.kpi_status,
    kc.polarity,
    ok.time_grain,
    ok.Period_Type,
    ok.load_date,
    SUM(ok.numerator) AS numerator,
    CASE WHEN kc.kpi_id IN ('KPI0061') 
         THEN SUM(ok.denominator)
         ELSE 1 END AS denominator     
FROM kpi_catalog_lookup kc
LEFT JOIN ops_kpi ok ON kc.KPI_id = ok.KPI_id
WHERE ok.KPI_id IS NOT NULL
GROUP BY 1,2,3,4,5,6,7,8,9

UNION ALL

SELECT 
    kc.KPI_id,
    kc.kpi_name,
    rk.event_date, 
    OBJECT_CONSTRUCT(
    'Airport', COALESCE(rk.Airport, ''),
    'Terminal', COALESCE(rk.Terminal, ''),
    'Stand_Concourse_Apron', COALESCE(rk.STAND_CONCOURSE_APRON, ''),
    'Airline_Group', COALESCE(rk.Airline_Group, ''),
    'Flight_Direction', COALESCE(rk.flight_direction, ''),
    'Flight_Nature', COALESCE(rk.FLIGHT_NATURE, ''),
    'Flight_Nature_Code', COALESCE(rk.flight_nature_code, ''),
    'Airline_IATA', COALESCE(rk.AIRLINE_IATA, ''),
    'Aircraft_Type_IATA', COALESCE(rk.AIRCRAFT_TYPE_IATA, ''),
    'Runway', COALESCE(rk.runway, '')
     ) AS KPI_dimensions,
    kc.kpi_status,
    kc.polarity,
    rk.time_grain,
    rk.Period_Type,
    rk.load_date,
    SUM(rk.numerator) AS numerator,
    CASE WHEN kc.kpi_id IN ('KPI0002') 
         THEN SUM(rk.denominator) 
         ELSE 1 END AS denominator     
FROM kpi_catalog_lookup kc
LEFT JOIN runway_movements_kpi rk ON kc.KPI_id = rk.KPI_id
WHERE rk.KPI_id IS NOT NULL
GROUP BY 1,2,3,4,5,6,7,8,9

UNION ALL

SELECT 
    kc.KPI_id,
    kc.kpi_name,
    psk.event_date, 
    OBJECT_CONSTRUCT(
        'Airport', COALESCE(psk.Airport, ''),
        'Terminal', COALESCE(psk.Terminal, ''),
        'Concourse', COALESCE(psk.Concourse, ''),
        'Airline_Group', COALESCE(psk.airline_group, ''),
        'Airline_IATA', COALESCE(psk.airline_iata, ''),
        'Aircraft_Type_IATA', COALESCE(psk.aircraft_type_iata, ''),
        'Flight_Nature_Code', COALESCE(psk.flight_nature_code, ''),
        'Flight_Nature', COALESCE(psk.flight_nature, ''),
        'Country', COALESCE(psk.country, '')
    ) AS KPI_dimensions,
    kc.kpi_status,
    kc.polarity,
    psk.time_grain,
    psk.Period_Type,
    psk.load_date,
    SUM(psk.numerator) AS numerator,
    CASE WHEN kc.kpi_id IN ('KPI0045') 
         THEN SUM(psk.denominator)
         ELSE 1 END AS denominator
FROM kpi_catalog_lookup kc
LEFT JOIN pier_service_kpi psk ON kc.KPI_id = psk.KPI_id
WHERE psk.KPI_id IS NOT NULL
GROUP BY 1,2,3,4,5,6,7,8,9
)
SELECT 
    m.KPI_id,
    m.kpi_name,
    m.event_date,
    m.KPI_dimensions,
    m.kpi_status,
    m.polarity,
    m.time_grain,
    m.Period_Type,
    m.load_date,
    CASE WHEN pc.available_days >= pc.required_days THEN m.numerator ELSE NULL END AS numerator,
    CASE WHEN pc.available_days >= pc.required_days THEN m.denominator ELSE NULL END AS denominator
FROM unioned_metrics m
LEFT JOIN period_completeness pc
    ON m.event_date = pc.event_date
   AND m.time_grain = pc.time_grain
   AND m.Period_Type = pc.Period_Type
