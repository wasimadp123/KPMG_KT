{{
  config(
    materialized='incremental',
    unique_key='dt',
    incremental_strategy='merge',
    on_schema_change='ignore',
    database='DTP_STAGING',
    schema='LOGS',
    alias='records_increments'
  )
}}

-- Incremental Run Log Model
-- Exact replication: INSERT INTO records_increments SELECT current_timestamp, counts...
-- This model logs the final state after incremental processing is complete

SELECT 
    CURRENT_TIMESTAMP AS dt,
    (SELECT COUNT(*) FROM dtp_datamart.flight.flight_movement_f) AS flight_movement_rec_count,
    (SELECT COUNT(*) FROM dtp_datamart.flight.flight_load_f) AS flight_load_rec_count,
    (SELECT COUNT(*) FROM dtp_datamart.flight.flight_events_f) AS flight_events_rec_count,
    (SELECT COUNT(*) FROM dtp_semantic.flight_load.flight_load_t) AS flight_load_t_rec_count,
    (SELECT COUNT(*) FROM dtp_semantic.flight_events.flight_events_t) AS flight_events_t_rec_count
