{{
  config(
    materialized='incremental',
    unique_key="hash(concat(event_date::string, kpi_id::string, coalesce(Airport, ''), coalesce(Terminal, ''), coalesce(Stand_Concourse_Apron, ''), coalesce(Runway, ''), coalesce(airline_group, ''), coalesce(flight_direction, ''), coalesce(FLIGHT_NATURE, ''), coalesce(FLIGHT_NATURE_CODE, ''), coalesce(AIRLINE_IATA, ''), coalesce(AIRCRAFT_TYPE_IATA, ''), coalesce(KPI_name, ''), coalesce(time_grain, '')))",
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns',
    database='DTP_SEMANTIC',
    schema='CORPORATE_KPI',
    alias='ops_kpi_t'
  )
}}

WITH base AS (
    SELECT  event_date,
            kpi_id,
            kpi_status,
            polarity,
            KPI_dimensions:Airport::STRING           AS Airport,
            KPI_dimensions:Terminal::STRING          AS Terminal,
            KPI_dimensions:Stand_Concourse_Apron::STRING AS Stand_Concourse_Apron,
            KPI_dimensions:Runway::STRING            AS Runway,
            KPI_dimensions:Airline_Group::STRING     AS airline_group,
            KPI_dimensions:Flight_Direction::STRING  AS flight_direction,
            KPI_dimensions:Flight_Nature::STRING      AS FLIGHT_NATURE,
            KPI_dimensions:Flight_Nature_Code::STRING AS FLIGHT_NATURE_CODE,
            KPI_dimensions:Airline_IATA::STRING       AS AIRLINE_IATA,
            KPI_dimensions:Aircraft_Type_IATA::STRING AS AIRCRAFT_TYPE_IATA,
            KPI_name,
            time_grain,
            Period_Type,
            CAST(load_date AS DATE)                  AS load_date,
            numerator,
            denominator
    FROM {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_REPOSITORY_F') }}
    WHERE kpi_id IN (
        select distinct KPI_ID from {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_TYPES_D') }}
        where  kpi_type_business = 'OPS KPI'
    )
    {% if is_incremental() %}
    AND CAST(load_date AS DATE) > (SELECT COALESCE(MAX(load_date), '1900-01-01') FROM {{ this }})
    {% endif %}
),
aggregated_pre AS (
    SELECT  event_date,
            kpi_id,
            kpi_status,
            polarity,
            Airport,
            Terminal,
            Stand_Concourse_Apron,
            Runway,
            airline_group,
            flight_direction,
            FLIGHT_NATURE,
            FLIGHT_NATURE_CODE,
            AIRLINE_IATA,
            AIRCRAFT_TYPE_IATA,
            KPI_name,
            time_grain,
            MAX(load_date)                               AS load_date,
            SUM(CASE WHEN Period_Type = 'Actual'         THEN numerator   END) AS Actual_Numerator,
            CASE
                WHEN kpi_id = 'KPI0061' THEN
                    SUM(CASE WHEN Period_Type = 'Actual'         THEN denominator END)
                WHEN COUNT_IF(Period_Type = 'Actual') > 0 THEN
                    1
            END AS actual_denom_raw,
            SUM(CASE WHEN Period_Type = 'PreviousPeriod' THEN numerator   END) AS PreviousPeriod_Numerator,
            CASE
                WHEN kpi_id = 'KPI0061' THEN
                    SUM(CASE WHEN Period_Type = 'PreviousPeriod' THEN denominator END)
                WHEN COUNT_IF(Period_Type = 'PreviousPeriod') > 0 THEN
                    1
            END AS previous_period_denom_raw,
            SUM(CASE WHEN Period_Type = 'PreviousYear'   THEN numerator   END) AS PreviousYear_Numerator,
            CASE
                WHEN kpi_id = 'KPI0061' THEN
                    SUM(CASE WHEN Period_Type = 'PreviousYear'   THEN denominator END)
                WHEN COUNT_IF(Period_Type = 'PreviousYear') > 0 THEN
                    1
            END AS previous_year_denom_raw
    FROM base
    GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16
),
aggregated AS (
    SELECT
        event_date,
        kpi_id,
        kpi_status,
        polarity,
        Airport,
        Terminal,
        Stand_Concourse_Apron,
        Runway,
        airline_group,
        flight_direction,
        FLIGHT_NATURE,
        FLIGHT_NATURE_CODE,
        AIRLINE_IATA,
        AIRCRAFT_TYPE_IATA,
        KPI_name,
        time_grain,
        load_date,
        Actual_Numerator,
        COALESCE(NULLIF(actual_denom_raw, 0), 1) AS Actual_Denominator,
        PreviousPeriod_Numerator,
        COALESCE(NULLIF(previous_period_denom_raw, 0), 1) AS PreviousPeriod_Denominator,
        PreviousYear_Numerator,
        COALESCE(NULLIF(previous_year_denom_raw, 0), 1) AS PreviousYear_Denominator
    FROM aggregated_pre
)

-- KPI0003 (monthly A/C runway from corporate_kpi): for last-complete and MTD/QTD/YTD, keep one row
-- per bucket (latest event_date / load_date per dimension). One row per calendar month for MTD/QTD/YTD.
-- KPI0061 and KPI0002 pass through unchanged.
SELECT *
FROM aggregated
WHERE kpi_id not in ( select distinct KPI_ID from {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_TYPES_D') }}
                      where KPI_TYPE_BUSINESS = 'OPS KPI' and frequency_of_updation = 'Monthly') 
   OR time_grain NOT IN (
        'Monthly_Last_Complete_Month',
        'Quarterly_Last_Complete_Quarter',
        'Half_Year_Last_Complete_Half_Year',
        'Month_To_Date',
        'Quarter_To_Date',
        'Year_To_Date'
    )
UNION ALL
SELECT *
FROM (
    SELECT *
    FROM aggregated
    WHERE kpi_id in ( select distinct KPI_ID from {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_TYPES_D') }}
                        where KPI_TYPE_BUSINESS = 'OPS KPI' and frequency_of_updation = 'Monthly') 
      AND time_grain IN (
            'Monthly_Last_Complete_Month',
            'Quarterly_Last_Complete_Quarter',
            'Half_Year_Last_Complete_Half_Year',
            'Month_To_Date',
            'Quarter_To_Date',
            'Year_To_Date'
        )
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY
            kpi_id,
            kpi_status,
            polarity,
            Airport,
            Terminal,
            Stand_Concourse_Apron,
            Runway,
            airline_group,
            flight_direction,
            FLIGHT_NATURE,
            FLIGHT_NATURE_CODE,
            AIRLINE_IATA,
            AIRCRAFT_TYPE_IATA,
            KPI_name,
            time_grain,
            CASE time_grain
                WHEN 'Monthly_Last_Complete_Month' THEN
                    (EXTRACT(YEAR FROM event_date) * 100) + EXTRACT(MONTH FROM event_date)
                WHEN 'Quarterly_Last_Complete_Quarter' THEN
                    (EXTRACT(YEAR FROM event_date) * 10) + EXTRACT(QUARTER FROM event_date)
                WHEN 'Half_Year_Last_Complete_Half_Year' THEN
                    (EXTRACT(YEAR FROM event_date) * 2) + (CASE WHEN EXTRACT(MONTH FROM event_date) <= 6 THEN 0 ELSE 1 END)
                WHEN 'Month_To_Date' THEN
                    (EXTRACT(YEAR FROM event_date) * 100) + EXTRACT(MONTH FROM event_date)
                WHEN 'Quarter_To_Date' THEN
                    (EXTRACT(YEAR FROM event_date) * 100) + EXTRACT(MONTH FROM event_date)
                WHEN 'Year_To_Date' THEN
                    (EXTRACT(YEAR FROM event_date) * 100) + EXTRACT(MONTH FROM event_date)
            END
        ORDER BY event_date DESC, load_date DESC
    ) = 1
)
