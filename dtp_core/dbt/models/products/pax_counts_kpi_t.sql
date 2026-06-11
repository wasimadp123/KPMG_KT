{{
  config(
    materialized='incremental',
    unique_key="hash(concat(event_date::string, kpi_id::string, coalesce(Airport, ''), coalesce(Terminal, ''), coalesce(airline_group, ''), coalesce(flight_direction, ''), coalesce(Country, ''), coalesce(Concourse, ''), coalesce(AIRLINE_IATA, ''), coalesce(AIRCRAFT_TYPE_IATA, ''), coalesce(FLIGHT_NATURE_CODE, ''), coalesce(FLIGHT_NATURE, ''), coalesce(KPI_name, ''), coalesce(time_grain, '')))",
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns',
    database='DTP_SEMANTIC',
    schema='CORPORATE_KPI',
    alias='pax_counts_kpi_t'
  )
}}

WITH base AS (
    SELECT  event_date,
            kpi_id,
            kpi_status,
            polarity,
            KPI_dimensions:Airport::STRING           AS Airport,
            KPI_dimensions:Terminal::STRING          AS Terminal,
            KPI_dimensions:Airline_Group::STRING     AS airline_group,
            KPI_dimensions:Flight_Direction::STRING  AS flight_direction,
            KPI_dimensions:Country::STRING           AS Country,
            KPI_dimensions:Concourse::STRING         AS Concourse,
            KPI_dimensions:Airline_IATA::STRING      AS AIRLINE_IATA,
            KPI_dimensions:Aircraft_Type_IATA::STRING AS AIRCRAFT_TYPE_IATA,
            KPI_dimensions:Flight_Nature_Code::STRING AS FLIGHT_NATURE_CODE,
            KPI_dimensions:Flight_Nature::STRING      AS FLIGHT_NATURE,
            KPI_name,
            time_grain,
            Period_Type,
            CAST(load_date AS DATE)                  AS load_date,
            numerator,
            denominator
    FROM {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_REPOSITORY_F') }}
    WHERE kpi_id IN (
            select distinct KPI_ID from {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_TYPES_D') }}
            where  kpi_type_business = 'Pax Count KPI' 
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
            airline_group,
            flight_direction,
            Country,
            Concourse,
            AIRLINE_IATA,
            AIRCRAFT_TYPE_IATA,
            FLIGHT_NATURE_CODE,
            FLIGHT_NATURE,
            KPI_name,
            time_grain,
            MAX(load_date)                               AS load_date,
            SUM(CASE WHEN Period_Type = 'Actual'         THEN numerator   END) AS Actual_Numerator,
            CASE
                WHEN kpi_id IN ('KPI0036', 'KPI0037', 'KPI0045') THEN
                    SUM(CASE WHEN Period_Type = 'Actual'         THEN denominator END)
                WHEN COUNT_IF(Period_Type = 'Actual') > 0 THEN
                    1
            END AS actual_denom_raw,
            SUM(CASE WHEN Period_Type = 'PreviousPeriod' THEN numerator   END) AS PreviousPeriod_Numerator,
            CASE
                WHEN kpi_id IN ('KPI0036', 'KPI0037', 'KPI0045') THEN
                    SUM(CASE WHEN Period_Type = 'PreviousPeriod' THEN denominator END)
                WHEN COUNT_IF(Period_Type = 'PreviousPeriod') > 0 THEN
                    1
            END AS previous_period_denom_raw,
            SUM(CASE WHEN Period_Type = 'PreviousYear'   THEN numerator   END) AS PreviousYear_Numerator,
            CASE
                WHEN kpi_id IN ('KPI0036', 'KPI0037', 'KPI0045') THEN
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
        airline_group,
        flight_direction,
        Country,
        Concourse,
        AIRLINE_IATA,
        AIRCRAFT_TYPE_IATA,
        FLIGHT_NATURE_CODE,
        FLIGHT_NATURE,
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

-- Split into (1) pass-through unchanged vs (2) one row per bucket for monthly snapshot KPIs.
-- Pass through if NOT (monthly_five AND deduped_grain):
--   • Daily / FLIGHT_LOAD_V KPIs (KPI0069 etc.): all time_grains and event_dates unchanged.
--   • monthly_five with Daily, Weekly_Last_Complete_Week, Season_To_Date, etc.: full spine unchanged.
-- Second branch: monthly_five AND (last-complete three OR MTD/QTD/YTD) — QUALIFY keeps the latest
-- event_date per partition (one row per calendar month for MTD/QTD/YTD; one per last-complete bucket as before).
SELECT *
FROM aggregated
WHERE kpi_id NOT IN (
        select distinct KPI_ID from {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_TYPES_D') }}
        where KPI_TYPE_BUSINESS = 'Pax Count KPI' and frequency_of_updation = 'Monthly'
    )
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
    WHERE kpi_id IN (
            select distinct KPI_ID from {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_TYPES_D') }}
            where KPI_TYPE_BUSINESS = 'Pax Count KPI' and frequency_of_updation = 'Monthly'
        )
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
            airline_group,
            flight_direction,
            Country,
            Concourse,
            AIRLINE_IATA,
            AIRCRAFT_TYPE_IATA,
            FLIGHT_NATURE_CODE,
            FLIGHT_NATURE,
            KPI_name,
            time_grain,
            /* Bucket key (NUMBER) — last-complete: logical period; MTD/QTD/YTD: one row per calendar month. */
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
