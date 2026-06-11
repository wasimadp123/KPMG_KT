{{
    config(
        materialized='table',
        full_refresh=true,
        on_schema_change='fail'
    )
}}

-- dtp_datamart.flight.Operational_Status_D - lookup table

select '1'as operational_status_sk, 'O' as operational_status_code, 'Operational' as operational_status_desc union all 
select '2'as operational_status_sk, 'X' as operational_status_code, 'Cancelled' as operational_status_desc union all 
select '3'as operational_status_sk, 'N' as operational_status_code, 'Non-Operational' as operational_status_desc union all 
select '4'as operational_status_sk, 'S' as operational_status_code, 'Scheduled' as operational_status_desc union all 
select '5'as operational_status_sk, 'T' as operational_status_code, 'Towing' as operational_status_desc union all 
select '6'as operational_status_sk, 'B' as operational_status_code, 'Taxi Return' as operational_status_desc union all 
select '7'as operational_status_sk, 'Z' as operational_status_code, 'Air-Return' as operational_status_desc union all 
select '8'as operational_status_sk, 'D' as operational_status_code, 'Delayed (arrival)' as operational_status_desc
