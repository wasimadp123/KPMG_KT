truncate table DTP_DATAMART.flight.Events_Timestamps_Mapping_D;

insert into DTP_DATAMART.flight.Events_Timestamps_Mapping_D
select 'TMOA' ta, 'Actual' tc, 'Established on final' td, 'EF' ec, 'Established on Final' ed union all 
select 'ELDT' ta, 'Estimate' tc, 'Estimated landing time (ELDT)' td, 'LD' ec, 'Landing' ed union all 
select 'ALDT' ta, 'Actual' tc, 'Actual landing time (ALDT)' td, 'LD' ec, 'Landing' ed union all 
select 'SIBT' ta, 'Schedule' tc, 'Scheduled in-block time (SIBT)' td, 'IB' ec, 'In-Block' ed union all 
select 'EIBT' ta, 'Estimate' tc, 'Estimated in-block time (EIBT)' td, 'IB' ec, 'In-Block' ed union all 
select 'AIBT' ta, 'Actual' tc, 'Actual in-block time (AIBT)' td, 'IB' ec, 'In-Block' ed union all 
select 'ONBL' ta, 'Actual' tc, 'Actual in-block time (AIBT)' td, 'IB' ec, 'In-Block' ed union all 
select 'ASRT' ta, 'Actual' tc, 'Actual start up request time (ASRT)' td, 'PA' ec, 'Start/Push Approval' ed union all 
select 'TSAT' ta, 'Target' tc, 'Target Start up approval time (TSAT)' td, 'PA' ec, 'Start/Push Approval' ed union all 
select 'ASAT' ta, 'Actual' tc, 'Actual start up approval time (ASAT)' td, 'PA' ec, 'Start/Push Approval' ed union all 
select 'SOBT' ta, 'Schedule' tc, 'Scheduled off-block time (SOBT)' td, 'OB' ec, 'Off-Block' ed union all 
select 'EOBT' ta, 'Estimate' tc, 'Estimated off-block time (EOBT)' td, 'OB' ec, 'Off-Block' ed union all 
select 'TOBT' ta, 'Target' tc, 'Target off-block time (TOBT)' td, 'OB' ec, 'Off-Block' ed union all 
select 'AOBT' ta, 'Actual' tc, 'Actual off-block time (AOBT)' td, 'OB' ec, 'Off-Block' ed union all 
select 'OFBL' ta, 'Actual' tc, 'Actual off-block time (AOBT)' td, 'OB' ec, 'Off-Block' ed union all 
select 'CTOT' ta, 'Calculated' tc, 'Calculated take off time (CTOT)' td, 'TO' ec, 'Taxi-Out' ed union all 
select 'RTOT' ta, 'Request' tc, 'Request to take off time (RTOT)' td, 'TO' ec, 'Taxi-Out' ed union all 
select 'STOT' ta, 'Schedule' tc, 'Scheduled take off time (STOT)' td, 'TO' ec, 'Taxi-Out' ed union all 
select 'ETOT' ta, 'Estimate' tc, 'Estimated take-off time (ETOT)' td, 'TO' ec, 'Taxi-Out' ed union all 
select 'TTOT' ta, 'Target' tc, 'Target take-off time (TTOT)' td, 'TO' ec, 'Taxi-Out' ed union all 
select 'ATOT' ta, 'Actual' tc, 'Actual take-off time (ATOT)' td, 'TO' ec, 'Taxi-Out' ed union all 
select 'TACR' ta, 'Actual' tc, 'Taxi clearance request time' td, 'TSA' ec, 'Taxi Start Approval' ed union all 
select 'TACI' ta, 'Actual' tc, 'Taxi clearance issuance time' td, 'TSA' ec, 'Taxi Start Approval' ed union all 
select 'ASTT' ta, 'Actual' tc, 'Taxi start time' td, 'HP' ec, 'Holding Point (Location / Entry Time / Duration of Holding)' ed union all 
select 'EETT' ta, 'Estimate' tc, 'Estimated Taxi end time' td, 'HP' ec, 'Holding Point (Location / Entry Time / Duration of Holding)' ed union all 
select 'AETT' ta, 'Actual' tc, 'Taxi end time' td, 'HP' ec, 'Holding Point (Location / Entry Time / Duration of Holding)' ed;


-- DTP_DATAMART.FLIGHT.FLIGHT_NATURES_NEW_D
truncate table DTP_DATAMART.FLIGHT.FLIGHT_NATURES_NEW_D;
insert into DTP_DATAMART.FLIGHT.FLIGHT_NATURES_NEW_D
with ds
as
(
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
)
select distinct a.TTYP, 'No Name' as TNAM from dubaiairports_dlhprod_dtp_staging_share.odmp_dxb_cdc_dbo.afttab a left join ds on a.ttyp = ds.ttyp
where ds.ttyp is null and a.ttyp is not null
union all 
select * from ds
union all
select null as TTYP, null TNAM;

--
-- we need to load dtp_staging.odmp.concourse_to_gate_mapping also
--

