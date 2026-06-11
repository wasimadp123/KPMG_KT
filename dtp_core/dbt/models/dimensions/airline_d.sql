{{
    config(
        materialized='table',
        full_refresh=true,
        on_schema_change='ignore',
        database='DTP_DATAMART',
        schema = 'FLIGHT'
    )
}}
 
 
with staging_snapshot as (
    select *,
            ROW_NUMBER() OVER (PARTITION BY IATA_Code, ICAO_Code
            ORDER BY dbt_valid_from asc) as rn
    from {{ ref('airlines_snapshot_staging') }}
),
time_gaps AS (
    SELECT
        *,
        LAG(dbt_valid_to) OVER (
            PARTITION BY iata_code, icao_code
            ORDER BY dbt_valid_from asc) AS prev_valid_to
    FROM staging_snapshot
)
 
select URNO,
        IATA_Code,
        ICAO_Code,
        Airline_Name,
        Airline_Name_Arabic,
        Terminal,
        PhoneNo,
        Airport,
        Country,
        Founded_In,
        Classification,
        case when rn = 1 and DBT_VALID_FROM <> cast('1900-01-01 00:00:00.000' AS TIMESTAMP_NTZ )  then  cast('1900-01-01 00:00:00.000' AS TIMESTAMP_NTZ )
             when prev_valid_to is not null and prev_valid_to <> DBT_VALID_FROM then prev_valid_to
             else DBT_VALID_FROM end as DBT_VALID_FROM,
        DBT_VALID_TO,
        DBT_SCD_ID,
        DBT_UPDATED_AT,
        data_source
from time_gaps