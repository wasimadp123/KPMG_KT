{{
    config(
        materialized='incremental',
        database='DTP_DATAMART',
        schema='CORPORATE_KPI',
        alias='kpi_repository_f',
        unique_key=['event_date', 'KPI_dimensions', 'kpi_id', 'KPI_name', 'time_grain', 'Period_Type'],
        incremental_strategy='delete+insert',
        on_schema_change='ignore'
    )
}}


SELECT
    kpi_id,
    kpi_name,
    event_date,
    kpi_dimensions,
    kpi_status,
    polarity,
    time_grain,
    period_type,
    numerator,
    denominator,
    load_date
FROM {{ ref('corporate_kpi') }}

UNION ALL

SELECT
    kpi_id,
    kpi_name,
    event_date,
    kpi_dimensions,
    kpi_status,
    polarity,
    time_grain,
    period_type,
    numerator,
    denominator,
    load_date
FROM {{ ref('checkin_performance_kpi') }}

UNION ALL

SELECT
    kpi_id,
    kpi_name,
    event_date,
    kpi_dimensions,
    kpi_status,
    polarity,
    time_grain,
    period_type,
    numerator,
    denominator,
    load_date
FROM {{ ref('passenger_flow_kpi') }}