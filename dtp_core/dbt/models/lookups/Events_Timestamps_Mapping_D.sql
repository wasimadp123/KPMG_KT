{{
    config(
        materialized='table',
        full_refresh=true,
        on_schema_change='fail'
    )
}}

-- DTP_DATAMART.flight.Events_Timestamps_Mapping_D - lookup table

select 'TMOA' timestamp_attribute, 'Actual' timestamp_code, 'Established on final' timestamp_desc, 'EF' event_code, 'Established on Final' event_desc union all 
select 'ELDT' timestamp_attribute, 'Estimate' timestamp_code, 'Estimated landing time (ELDT)' timestamp_desc, 'LD' event_code, 'Landing' event_desc union all 
select 'ALDT' timestamp_attribute, 'Actual' timestamp_code, 'Actual landing time (ALDT)' timestamp_desc, 'LD' event_code, 'Landing' event_desc union all 
select 'SIBT' timestamp_attribute, 'Schedule' timestamp_code, 'Scheduled in-block time (SIBT)' timestamp_desc, 'IB' event_code, 'In-Block' event_desc union all 
select 'EIBT' timestamp_attribute, 'Estimate' timestamp_code, 'Estimated in-block time (EIBT)' timestamp_desc, 'IB' event_code, 'In-Block' event_desc union all 
select 'AIBT' timestamp_attribute, 'Actual' timestamp_code, 'Actual in-block time (AIBT)' timestamp_desc, 'IB' event_code, 'In-Block' event_desc union all 
select 'ONBL' timestamp_attribute, 'Actual' timestamp_code, 'Actual in-block time (AIBT)' timestamp_desc, 'IB' event_code, 'In-Block' event_desc union all 
select 'ASRT' timestamp_attribute, 'Actual' timestamp_code, 'Actual start up request time (ASRT)' timestamp_desc, 'PA' event_code, 'Start/Push Approval' event_desc union all 
select 'TSAT' timestamp_attribute, 'Target' timestamp_code, 'Target Start up approval time (TSAT)' timestamp_desc, 'PA' event_code, 'Start/Push Approval' event_desc union all 
select 'ASAT' timestamp_attribute, 'Actual' timestamp_code, 'Actual start up approval time (ASAT)' timestamp_desc, 'PA' event_code, 'Start/Push Approval' event_desc union all 
select 'SOBT' timestamp_attribute, 'Schedule' timestamp_code, 'Scheduled off-block time (SOBT)' timestamp_desc, 'OB' event_code, 'Off-Block' event_desc union all 
select 'EOBT' timestamp_attribute, 'Estimate' timestamp_code, 'Estimated off-block time (EOBT)' timestamp_desc, 'OB' event_code, 'Off-Block' event_desc union all 
select 'TOBT' timestamp_attribute, 'Target' timestamp_code, 'Target off-block time (TOBT)' timestamp_desc, 'OB' event_code, 'Off-Block' event_desc union all 
select 'AOBT' timestamp_attribute, 'Actual' timestamp_code, 'Actual off-block time (AOBT)' timestamp_desc, 'OB' event_code, 'Off-Block' event_desc union all 
select 'OFBL' timestamp_attribute, 'Actual' timestamp_code, 'Actual off-block time (AOBT)' timestamp_desc, 'OB' event_code, 'Off-Block' event_desc union all 
select 'CTOT' timestamp_attribute, 'Calculated' timestamp_code, 'Calculated take off time (CTOT)' timestamp_desc, 'TO' event_code, 'Taxi-Out' event_desc union all 
select 'RTOT' timestamp_attribute, 'Request' timestamp_code, 'Request to take off time (RTOT)' timestamp_desc, 'TO' event_code, 'Taxi-Out' event_desc union all 
select 'STOT' timestamp_attribute, 'Schedule' timestamp_code, 'Scheduled take off time (STOT)' timestamp_desc, 'TO' event_code, 'Taxi-Out' event_desc union all 
select 'ETOT' timestamp_attribute, 'Estimate' timestamp_code, 'Estimated take-off time (ETOT)' timestamp_desc, 'TO' event_code, 'Taxi-Out' event_desc union all 
select 'TTOT' timestamp_attribute, 'Target' timestamp_code, 'Target take-off time (TTOT)' timestamp_desc, 'TO' event_code, 'Taxi-Out' event_desc union all 
select 'ATOT' timestamp_attribute, 'Actual' timestamp_code, 'Actual take-off time (ATOT)' timestamp_desc, 'TO' event_code, 'Taxi-Out' event_desc union all 
select 'TACR' timestamp_attribute, 'Actual' timestamp_code, 'Taxi clearance request time' timestamp_desc, 'TSA' event_code, 'Taxi Start Approval' event_desc union all 
select 'TACI' timestamp_attribute, 'Actual' timestamp_code, 'Taxi clearance issuance time' timestamp_desc, 'TSA' event_code, 'Taxi Start Approval' event_desc union all 
select 'ASTT' timestamp_attribute, 'Actual' timestamp_code, 'Taxi start time' timestamp_desc, 'HP' event_code, 'Holding Point (Location / Entry Time / Duration of Holding)' event_desc union all 
select 'EETT' timestamp_attribute, 'Estimate' timestamp_code, 'Estimated Taxi end time' timestamp_desc, 'HP' event_code, 'Holding Point (Location / Entry Time / Duration of Holding)' event_desc union all 
select 'AETT' timestamp_attribute, 'Actual' timestamp_code, 'Taxi end time' timestamp_desc, 'HP' event_code, 'Holding Point (Location / Entry Time / Duration of Holding)' event_desc
