{{
    config(
        materialized='table',
        full_refresh=true,
        on_schema_change='fail'
    )
}}

-- DTP_DATAMART.FLIGHT.FLIGHT_NATURES_NEW_D - lookup table

select 'ME' as TTYP, 'EFS handled Military Flights' TNAM union all 
select 'VP' as TTYP, 'VIP - Non Chargeable' TNAM union all 
select 'EJ' as TTYP, 'Execujet Flight' TNAM union all 
select 'GA' as TTYP, 'General Aviation' TNAM union all 
select 'EXPO' as TTYP, 'EXPO AIRSHOW & SKYDIVE ACTIVIT' TNAM union all 
select 'PE' as TTYP, 'Passenger Extra' TNAM union all 
select 'JX' as TTYP, 'Jetex Executive Aviation' TNAM union all 
select 'TS' as TTYP, 'Technical Stop' TNAM union all 
select 'AS' as TTYP, 'Airshow Flights' TNAM union all 
select 'TF' as TTYP, 'Test Flight' TNAM union all 
select 'TA' as TTYP, 'Training Aircraft' TNAM union all 
select 'CA' as TTYP, 'Cargo Adhoc' TNAM union all 
select null as TTYP, null TNAM union all 
select 'CC' as TTYP, 'Cargo Charter' TNAM union all 
select 'TG' as TTYP, 'Touch and Go' TNAM union all 
select 'MI' as TTYP, 'Military Flight' TNAM union all 
select 'JA' as TTYP, 'Jet Aviation Flights' TNAM union all 
select 'PS' as TTYP, 'Passenger Scheduled' TNAM union all 
select 'FR' as TTYP, 'Freighter' TNAM union all 
select 'VC' as TTYP, 'VIP - Chargeable' TNAM union all 
select 'SR' as TTYP, 'Search & Rescue' TNAM union all 
select 'FE' as TTYP, 'Ferry Flight' TNAM union all 
select 'ND' as TTYP, 'New Delivery of Aircraft' TNAM union all 
select 'MB' as TTYP, 'MEBAA Exhibition' TNAM union all 
select 'CE' as TTYP, 'Cargo Extra' TNAM union all 
select 'CB' as TTYP, 'Calibration Flight' TNAM union all 
select 'PC' as TTYP, 'Passenger Charter' TNAM union all 
select 'FU' as TTYP, 'DC Aviation Al Futtaim' TNAM union all 
select 'PA' as TTYP, 'Passenger Adhoc' TNAM union all 
select 'AG' as TTYP, 'Aerogulf' TNAM union all 
select 'CS' as TTYP, 'Cargo Scheduled' TNAM union all 
select 'CT' as TTYP, 'Cargo Technical' TNAM union all 
select 'MS' as TTYP, 'Passenger/Cargo Combi flight' TNAM union all 
select 'AF' as TTYP, 'Ambulance Flight' TNAM union all 
select 'T' as TTYP, 'T' TNAM union all 
select 'HF' as TTYP, 'Haj Flight' TNAM union all 
select 'CI' as TTYP, 'Cargo Integrator' TNAM union all 
select 'FA' as TTYP, 'Falcon Aviation' TNAM union all 
select 'UF' as TTYP, 'Umrah Flight' TNAM union all 
select 'EF' as TTYP, 'Executive Flight' TNAM 