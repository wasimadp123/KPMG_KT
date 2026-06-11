-- 1st execute this
CREATE OR REPLACE PROCEDURE DTP_DATAMART.FLIGHT.FLIGHT_MOVEMENT_LOAD_HISTORY()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS 
begin
truncate table dtp_staging.temp.ek_fz_incr_list;

insert into dtp_staging.temp.ek_fz_incr_list
select *
    , 'N' as inc_flag
from dtp_staging.temp.ek_fz_incr_list_vw;

truncate table dtp_datamart.flight.flight_movement_f;
insert into dtp_datamart.flight.flight_movement_f
with capa_cte
as
(
    select ac_reg regn_C
        , seats
    from dtp_staging.capa.capa_seat_lookup 
    qualify row_number() over (partition by ac_reg order by cast(concat('01-', substr(month,0,3),'-', concat('20',right(month,2))) as date) desc) = 1
), htab_cte
as
(
    select 'DXB' as hopo, urno
        , max(CASE WHEN fieldname = 'FTYP' and newvalue = 'X' and updatedon is not null THEN updatedon ELSE null END) as Cancellation_Time
        , max(CASE WHEN fieldname = 'REMP' and newvalue = 'DIV' and updatedon is not null THEN updatedon ELSE null END) as div_value
    from dtp_staging.odmp_h00tab_dxb_api.h_00_tab
    where _fivetran_deleted = 'FALSE'
    group by 1,2
    union all
    select 'DWC' as hopo, urno
        , max(CASE WHEN fieldname = 'FTYP' and newvalue = 'X' and updatedon is not null THEN updatedon ELSE null END) as Cancellation_Time
        , max(CASE WHEN fieldname = 'REMP' and newvalue = 'DIV' and updatedon is not null THEN updatedon ELSE null END) as div_value
    from dtp_staging.odmp_h00tab_dwc_api.h_00_tab
    where _fivetran_deleted = 'FALSE'
    group by 1,2
),uni_airlines
as
(
    select IATA_code, icao_code, airline_name, max(dbt_scd_id) as dbt_scd_id
    from  DTP_DATAMART.FLIGHT.airline_d
    where dbt_valid_to is null
    group by 1,2,3
), data_st_dxb
As
(
   select distinct -- flight_movement_f_seq.nextval as "Flight_Movement_SK"
        'DXB' As "Airport"
        ,A.URNO As "URNO"
        ,d.dbt_scd_id as "Airline_SK"
        ,r.dbt_scd_id as "Aircraft_SK"
        , ad.dbt_scd_id as aircaft_type_sk
        , a.regn las_regn
        , A.act3 as las_act3
        , A.act5 as las_act5
        ,LA.DBT_SCD_ID as "Origin_SK"
        ,LF.DBT_SCD_ID as "Destination_SK"
        ,fot.operational_status_sk as "Flight_Operational_Status_SK"
        ,FU.ttyp as "Flight_Nature_SK"
        ,sp.service_type_code as "Service_Type_SK"
        ,tm.dbt_scd_id as "Terminal_SK"
        , case when A.ADID = 'A' then sdn.dbt_scd_id
            when A.ADID = 'D' then sd.dbt_scd_id
            else coalesce(sdn.dbt_scd_id, sd.dbt_scd_id) end as "Stand_SK"
        ,gt.dbt_scd_id as "Gate_SK"
        , case  when ADID = 'A' then ly.dbt_scd_id
            when adid = 'D' then lyd.dbt_scd_id
            else ly.dbt_scd_id end as "Runway_SK"
        ,bdt.dbt_scd_id as "Belt_SK"
        ,lmo.dbt_scd_id as "VIA_SK"
        ,A.CSGN As "Callsign"
        --, REGEXP_REPLACE(A.FLNO, '\\\\\\\\s*' || A.FLNS || '$', '') As "Flight_Number"
        , A.FLNO as "Flight_Number"
        , A.FLNS as Flight_Number_ident
        , case when A.FLNO like 'EK%' Then 'EK' When A.FLNO like 'FZ%' Then 'FZ' ELse 'OAL' end as airline_group
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(case when A.ADID = 'A' then A.STOA else A.STOD end, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as "Flight_Scheduled_Time"
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(case when A.ADID = 'A' then A.AIBT else A.AOBT end, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as "Flight_Actual_Time"
        ,A.ADID As "Movement_Type"
        ,cast(A.nose as int) as "Seats"
        ,cast(capa.seats as int) as capa_seats
        ,dans.approach_type as "Approach_Type"
        ,A.REMP as "Diversion_Status"
        ,A.DIVR as "Diversion_Station"
        ,case when A.ADID = 'A' and dans.dir = 'A' then dans.rwy_point else null end as "Runway_Exit_Location"
        ,case when A.ADID = 'D' and dans.dir = 'D' then dans.rwy_point else null end As "Runway_Entry_Location"
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(case when A.ADID = 'A' and dans.dir = 'A' then dans.rwy_time else null end, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as "Runway_Exit_Time"
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(case when A.ADID = 'D' and dans.dir = 'D' then dans.rwy_time else null end, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as "Runway_Entry_Time"
        ,coalesce(LY.RUNWAY_NAME, dans.runway) as RUNWAY_NAME
        ,eft.LACL as "Landing_Clearance_Issued"
        ,cast(eft.miss as TIMESTAMP_LTZ) as "Missed_Approach_Time"
        ,upper(coalesce(eft.wake, dans.wake)) as wake_category
        ,A.RKEY As "Rotation_ID"
        ,coalesce(A.DCD1, A.DCD2) As "Delay_Code"
        , dans.route as "Route"
        , dans.star_sid as "Standard_Arrival_Route"
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(h0.cancellation_time, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as "Cancellation_Time"
        ,cast(A.EXOT as int) As "Estimated Taxi Out Time (EXOT)"
        ,cast(A.AXOT as int) As "Actual Taxi Out Time (AXOT)"
        ,cast(A.EXIT as int) As "Estimated Taxi In Time (EXIT)"
        ,cast(A.AXIT as int) As "Actual Taxi In Time (AXIT)"
        ,case when a.schedule_files_urno is not null then 'Planned' else 'Unplanned' end as pln
        , case when ADID = 'D' and FTYP = 'B' then 'Ground/Taxi Return'
            when ADID='D' and FTYP= 'Z' then 'Air Return'
            When ADID='A' and eft.miss is not null then 'Missed approach'
            Else NULL end as Edge_Case_Ind
        , 'No' as recon_flag
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.tmoa, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as established_on_final
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.eldt, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Estimated_landing_time_ELDT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.aldt, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Actual_landing_time_ALDT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.sibt, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Scheduled_in_block_time_SIBT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.eibt, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Estimated_in_block_time_EIBT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.aibt, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Actual_in_block_time_AIBT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.sobt, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Scheduled_off_block_time_SOBT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.eobt, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Estimated_off_block_time_EOBT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.tobt, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Target_off_block_time_TOBT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.aobt, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Actual_off_block_time_AOBT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.etot, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Estimated_take_off_time_ETOT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.atot, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Actual_take_off_time_ATOT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.TACR, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Taxi_clearance_request_time
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.TACI, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Taxi_clearance_issuance_time
        , dans.asat as dans_asat
        , dans.asrt as dans_asrt
        , case when h0.div_value is null then 'No' else 'Yes' end as div_status
        , a.lstu
    from dtp_staging.odmp_dxb_cdc_dbo.afttab A 
    left join htab_cte h0 on A.urno = h0.urno and h0.hopo = 'DXB' and A._fivetran_deleted = 'FALSE'
    left join dtp_staging.odmp_dxb_cdc_dbo.efptab eft on A.urno = eft.uaft and eft._fivetran_deleted = 'FALSE'
    left join capa_cte capa on capa.regn_c = a.regn
    left join dtp_staging.odmp.dans_set dans on a.urno = dans.urno and dans.hopo = 'DXB'
    left join dtp_datamart.flight.airline_d d on coalesce(a.alc2,'') = coalesce(D.IATA_CODE,'') and coalesce(a.alc3,'') = coalesce(d.ICAO_CODE, '') and dbt_valid_to is null
    left join dtp_datamart.flight.aircraft_d r on trim(a.regn) = r.registration and r.dbt_valid_to is null
    left join dtp_datamart.flight.aircraft_type_d ad on coalesce(A.act3, '') = coalesce(ad.act3, '') and coalesce(A.act5, '') = coalesce(ad.act5, '') and ad.dbt_valid_to is null
    left join DTP_DATAMART.FLIGHT.L2_AIRPORT_D LA on coalesce(A.org3, '') = coalesce(LA.IATA_CODE, '') and coalesce(A.org4, '') = coalesce(LA.ICAO_CODE, '') 
        and la.dbt_valid_to is null
    left join DTP_DATAMART.flight.L2_Airport_D LF on coalesce(A.DES3, '') = coalesce(LF.IATA_CODE, '') and coalesce(A.DES4, '') = coalesce(LF.ICAO_CODE, '') 
        and lf.dbt_valid_to is null
    left join dtp_datamart.flight.flight_natures_new_d FU on A.TTYP = FU.TTYP 
    left join dtp_datamart.flight.Operational_Status_D fot on fot.operational_status_code = A.FTYP  
    left join DTP_DATAMART.flight.service_type_d sp on A.STYP = sp.service_type_code and sp.airport = 'DXB'
    left join DTP_DATAMART.flight.L3_RUNWAY_D LY on A.RWYA = LY.RUNWAY_NAME and LY.AIRPORT= 'DXB' and ly.dbt_valid_to is null
    left join DTP_DATAMART.flight.L3_RUNWAY_D LYD on A.RWYD = LYD.RUNWAY_NAME and LYD.AIRPORT= 'DXB' and lyd.dbt_valid_to is null
    left join dtp_datamart.flight.l3_terminal_d tm on tm.terminal_code = A.stev and tm.dbt_valid_to is null
    left join dtp_datamart.flight.l4_stand_d sd on sd.stand_code = A.PSTD and sd.airport = 'DXB' and sd.dbt_valid_to is null
    left join dtp_datamart.flight.l4_stand_d sdn on sdn.stand_code = A.PSTA and sdn.airport = 'DXB' and sdn.dbt_valid_to is null
    left join dtp_datamart.flight.l4_gate_d gt on lower(gt.gate_code) = lower(A.GTD1) and gt.airport = 'DXB' and gt.dbt_valid_to is null
    left join dtp_datamart.flight.l4_belt_d bdt on bdt.belt_name = A.BLT1 and A.stev = left(bdt.terminal,1) and bdt.airport = 'DXB' and bdt.dbt_valid_to is null
    left join dtp_datamart.flight.l2_airport_d lmo on coalesce(lmo.iata_code, '') = coalesce(A.via3, '') and coalesce(lmo.icao_code, '') = coalesce(a.via4, '') and lmo.dbt_valid_to is null
    where cast(case when A.ADID = 'A' then A.STOA else A.STOD end as date) >= '2022-06-30' 
 ), data_st_dwc
As
(
    with efptab_cte
    as
    (
        SELECT
       efptab.* -- Select all columns from your table
        FROM
           (
               SELECT
                   efptab.*,
                   ROW_NUMBER() OVER (PARTITION BY URNO ORDER BY lstu DESC) as rn
               FROM
                   dtp_staging.odmp_dwc_dbo.efptab
                   where _fivetran_deleted = 'FALSE'
           ) AS efptab
        WHERE
           rn = 1
    ), aftaab_cte
    As
    (
        SELECT
           afttab.* -- Select all columns from your table
            FROM
               (
                   SELECT
                       afttab.*,
                       ROW_NUMBER() OVER (PARTITION BY URNO ORDER BY lstu DESC) as rn
                   FROM
                       dtp_staging.odmp_dwc_dbo.afttab 
                       where _fivetran_deleted = 'FALSE'
               ) AS afttab
            WHERE
               rn = 1
    )
   select distinct -- flight_movement_f_seq.nextval as "Flight_Movement_SK"
        'DWC' As "Airport"
        ,A.URNO As "URNO"
        ,d.dbt_scd_id as "Airline_SK"
        ,r.dbt_scd_id as "Aircraft_SK"
        , ad.dbt_scd_id as aircraft_type_sk
        , a.regn
        , A.act3 as las_act3
        , A.act5 as las_act5
        ,LA.DBT_SCD_ID as "Origin_SK"
        ,LF.DBT_SCD_ID as "Destination_SK"
        ,fot.operational_status_sk as "Flight_Operational_Status_SK"
        ,FU.ttyp as "Flight_Nature_SK"
        ,sp.service_type_code as "Service_Type_SK"
        ,'6fbe1a7528559031e6178263ff945972' as "Terminal_SK"
        ,coalesce(sd.dbt_scd_id, sdn.dbt_scd_id) as "Stand_SK"
        ,gt.dbt_scd_id as "Gate_SK"
        , case  when ADID = 'A' then ly.dbt_scd_id
            when adid = 'D' then lyd.dbt_scd_id
            else ly.dbt_scd_id end as "Runway_SK"
        ,bdt.dbt_scd_id as "Belt_SK"
        ,lmo.dbt_scd_id as "VIA_SK"
        ,A.CSGN As "Callsign" 
        , A.FLNO as "Flight_Number"
        , A.FLNS as Flight_Number_ident
        , case when A.FLNO like 'EK%' Then 'EK' When A.FLNO like 'FZ%' Then 'FZ' ELse 'OAL' end as airline_group
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(case when A.ADID = 'A' then A.STOA else A.STOD end, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as "Flight_Scheduled_Time"
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(case when A.ADID = 'A' then A.AIBT else A.AOBT end, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as "Flight_Actual_Time"
        ,A.ADID As "Movement_Type"
        ,cast(A.NOSE as int) as "Seats"
        , cast(capa.seats as int) as capa_seats
        ,dans.approach_type as "Approach_Type"
        ,A.REMP as "Diversion_Status"
        ,A.DIVR as "Diversion_Station"
        ,case when A.ADID = 'A' and dans.dir = 'A' then dans.rwy_point else null end as "Runway_Exit_Location"
        ,case when A.ADID = 'D' and dans.dir = 'D' then dans.rwy_point else null end As "Runway_Entry_Location"
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(case when A.ADID = 'A' and dans.dir = 'A' then dans.rwy_time else null end, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as "Runway_Exit_Time"
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(case when A.ADID = 'D' and dans.dir = 'D' then dans.rwy_time else null end, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as "Runway_Entry_Time"
        ,coalesce(LY.RUNWAY_NAME, dans.runway) as RUNWAY_NAME
        ,eft.LACL as "Landing_Clearance_Issued"
        ,eft.miss as "Missed_Approach_Time"
        ,upper(coalesce(eft.wake, dans.wake)) as wake_category
        ,A.RKEY As "Rotation_ID"
        ,coalesce(A.DCD1, A.DCD2) As "Delay_Code"
        , dans.route as "Route"
        , dans.star_sid as "Standard_Arrival_Route"
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(h0.cancellation_time, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as "Cancellation_Time"
        ,cast(A.EXOT as int) As "Estimated Taxi Out Time (EXOT)"
        ,cast(A.AXOT as int) As "Actual Taxi Out Time (AXOT)"
        ,cast(A.EXIT as int) As "Estimated Taxi In Time (EXIT)"
        ,cast(A.AXIT as int) As "Actual Taxi In Time (AXIT)"
        ,case when a.schedule_files_urno is not null then 'Planned' else 'Unplanned' end as pln
        , case when ADID = 'D' and FTYP = 'B' then 'Ground/Taxi Return'
            when ADID='D' and FTYP= 'Z' then 'Air Return'
            When ADID='A' and eft.miss is not null then 'Missed approach'
            Else NULL end as Edge_Case_Ind
        , 'No' as recon_flag
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.tmoa, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as established_on_final
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.eldt, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Estimated_landing_time_ELDT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.aldt, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Actual_landing_time_ALDT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.sibt, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Scheduled_in_block_time_SIBT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.eibt, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Estimated_in_block_time_EIBT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.aibt, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Actual_in_block_time_AIBT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.sobt, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Scheduled_off_block_time_SOBT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.eobt, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Estimated_off_block_time_EOBT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.tobt, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Target_off_block_time_TOBT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.aobt, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Actual_off_block_time_AOBT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.etot, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Estimated_take_off_time_ETOT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.atot, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Actual_take_off_time_ATOT
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.TACR, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Taxi_clearance_request_time
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(a.TACI, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as Taxi_clearance_issuance_time
        , dans.asat as dans_asat
        , dans.asrt as dans_asrt
        , case when h0.div_value is null then 'No' else 'Yes' end as div_status
        , a.lstu
    from aftaab_cte A 
    left join htab_cte h0 on A.urno = h0.urno and h0.hopo = 'DWC'
    left join efptab_cte eft on A.urno = eft.uaft
    left join dtp_datamart.flight.airline_d d on coalesce(a.alc2, '') = coalesce(D.IATA_CODE, '') and coalesce(a.alc3, '') = coalesce(d.ICAO_CODE, '') and dbt_valid_to is null 
    left join dtp_datamart.flight.aircraft_d r on a.regn = r.registration and r.dbt_valid_to is null
    left join capa_cte capa on capa.regn_c = a.regn
    left join dtp_staging.odmp.dans_set dans on a.urno = dans.urno and dans.hopo = 'DWC'
    left join dtp_datamart.flight.aircraft_type_d ad on coalesce(A.act3, '') = coalesce(ad.act3, '') and coalesce(A.act5, '') = coalesce(ad.act5, '') and ad.dbt_valid_to is null
    left join DTP_DATAMART.FLIGHT.L2_AIRPORT_D LA on coalesce(A.org3, '') = coalesce(LA.IATA_CODE, '') and coalesce(A.org4, '') = coalesce(LA.ICAO_CODE, '') 
        and la.dbt_valid_to is null
    left join DTP_DATAMART.flight.L2_Airport_D LF on coalesce(A.DES3, '') = coalesce(LF.IATA_CODE, '') and coalesce(A.DES4, '') = coalesce(LF.ICAO_CODE, '') 
        and lf.dbt_valid_to is null
    left join dtp_datamart.flight.flight_natures_new_d FU on A.TTYP = FU.TTYP 
    left join dtp_datamart.flight.Operational_Status_D fot on fot.operational_status_code = A.FTYP
    left join DTP_DATAMART.flight.service_type_d sp on A.STYP = sp.service_type_code and sp.airport = 'DWC'
    left join DTP_DATAMART.flight.L3_RUNWAY_D LY on A.RWYA = LY.RUNWAY_NAME and LY.AIRPORT= 'DWC' and LY.dbt_valid_to is null
    left join DTP_DATAMART.flight.L3_RUNWAY_D LYD on A.RWYD = LYD.RUNWAY_NAME and LYD.AIRPORT= 'DWC' and LYD.dbt_valid_to is null
    left join dtp_datamart.flight.l3_terminal_d tm on tm.terminal_code = A.stev and tm.dbt_valid_to is null
    left join dtp_datamart.flight.l4_stand_d sd on sd.stand_code = A.PSTD and sd.airport = 'DWC' and sd.dbt_valid_to is null
    left join dtp_datamart.flight.l4_stand_d sdn on sdn.stand_code = A.PSTA and sdn.airport = 'DWC' and sdn.dbt_valid_to is null
    left join dtp_datamart.flight.l4_gate_d gt on lower(gt.gate_code) = lower(A.GTD1) and gt.airport = 'DWC' and gt.dbt_valid_to is null
    left join dtp_datamart.flight.l4_belt_d bdt on bdt.belt_name = A.BLT1 and bdt.airport = 'DWC' and bdt.dbt_valid_to is null
    left join dtp_datamart.flight.l2_airport_d lmo on coalesce(lmo.iata_code, '') = coalesce(A.via3, '') and coalesce(lmo.icao_code, '') = coalesce(a.via4, '') and lmo.dbt_valid_to is null
    where cast(case when A.ADID = 'A' then A.STOA else A.STOD end as date) >= '2022-06-30' 
 ), final_cte
 As
 (
    select * from data_st_dxb
    union all
    select * from data_st_dwc
 )
select hash(concat("Airport", "URNO", "Flight_Scheduled_Time")) as "Flight_Movement_SK"
    , final_cte.*
    , current_timestamp as "Load_Date"  
    , 'No' as update_flag
from final_cte;
End

-- 2nd execute this 

CREATE OR REPLACE PROCEDURE DTP_DATAMART.FLIGHT.FLIGHT_LOAD_LOAD_HISTORY()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS 
begin
truncate table dtp_datamart.flight.flight_load_f;

insert into dtp_datamart.flight.flight_load_f
with ar_cnx AS (
  SELECT 
    UPXL, 
    'DXB' as hopo,
    SUM(COALESCE(TRNF_PTM, 0)) AS PTM_First_Transfer_Pax,
    SUM(COALESCE(trne_ptm, 0)) AS PTM_economy_Transfer_Pax,
    SUM(COALESCE(trnb_ptm, 0)) AS PTM_business_Transfer_Pax,
    SUM(COALESCE(TRNF_PTM, 0)) + SUM(COALESCE(trne_ptm, 0)) + SUM(COALESCE(trnb_ptm, 0)) as PTM_total_Transfer_Pax
  FROM dtp_staging.odmp_dxb_dbo.cnxtab
  where _fivetran_deleted = 'FALSE'
  GROUP BY 1,2
), dep_cnx AS (
  SELECT 
    UCNX, 
    'DXB' as hopo,
    SUM(COALESCE(TRNF_PTM, 0)) AS PTM_First_Transfer_Pax,
    SUM(COALESCE(trne_ptm, 0)) AS PTM_economy_Transfer_Pax,
    SUM(COALESCE(trnb_ptm, 0)) AS PTM_business_Transfer_Pax,
    SUM(COALESCE(TRNF_PTM, 0)) + SUM(COALESCE(trne_ptm, 0)) + SUM(COALESCE(trnb_ptm, 0)) as PTM_total_Transfer_Pax
  FROM dtp_staging.odmp_dxb_dbo.cnxtab
  where _fivetran_deleted = 'FALSE'
  GROUP BY 1,2
), lotab_dxb_cte
As
(
    select flnu
        , max(CASE WHEN trim(TYPE) = 'PAX' and STYP = 'T' and DSSN = 'LDM' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as passengers_total_ldm
        , max(CASE WHEN DSSN = 'LDM' and trim(TYPE) = 'PAX' and SSST = 'A' and coalesce(Apc3,'')='' and trim(styp)='' and trim(sstp)='' THEN valu ELSE 0 END) as adult_passengers_total_ldm
        , max(CASE WHEN trim(TYPE) = 'PAX' and STYP = 'C' and DSSN = 'LDM' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as children_passengers_total_ldm
        , max(CASE WHEN trim(TYPE) = 'PAX' and STYP = 'I' and DSSN = 'LDM' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as infants_passengers_total_ldm
        , sum(CASE WHEN TYPE = 'PAX' and STYP = 'T' and DSSN = 'USR' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as passengers_total_user
        , sum(CASE WHEN TYPE = 'PAX' and STYP = 'F' and DSSN = 'USR' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as passengers_first_class_total_user
        , sum(CASE WHEN TYPE = 'PAX' and STYP = 'B' and DSSN = 'USR' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as passengers_business_total_user
        , sum(CASE WHEN TYPE = 'PAX' and STYP = 'E' and DSSN = 'USR' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as passengers_economy_total_user
        , sum(CASE WHEN TYPE = 'PAX' and STYP = 'T' and DSSN = 'USR' and SSTP = 'T' THEN valu ELSE 0 END) as passengers_transfer_user
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'S' and trim(SSTP) = 'T' and trim(SSST) = '1' THEN valu ELSE 0 END) as passengers_transfer_1_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'S' and trim(SSTP) = 'T' and trim(SSST) = '2' THEN valu ELSE 0 END) as passengers_transfer_2_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'F' and trim(SSTP) = 'T' and trim(SSST) = '1' THEN valu ELSE 0 END) as passengers_first_class_transfer_1_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'F' and trim(SSTP) = 'T' and trim(SSST) = '2' THEN valu ELSE 0 END) as passengers_first_class_transfer_2_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'B' and trim(SSTP) = 'T' and trim(SSST) = '1' THEN valu ELSE 0 END) as passengers_business_transfer_1_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'B' and trim(SSTP) = 'T' and trim(SSST) = '2' THEN valu ELSE 0 END) as passengers_business_transfer_2_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'E' and trim(SSTP) = 'T' and trim(SSST) = '1' THEN valu ELSE 0 END) as passengers_economy_transfer_1_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'E' and trim(SSTP) = 'T' and trim(SSST) = '2' THEN valu ELSE 0 END) as passengers_economy_transfer_2_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'S' and trim(SSST) = '' THEN valu ELSE 0 END) as passengers_direct_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'F' and trim(SSST) = '' THEN valu ELSE 0 END) as passengers_direct_first_class_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'B' and trim(SSST) = '' THEN valu ELSE 0 END) as passengers_direct_business_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'E' and trim(SSST) = '' THEN valu ELSE 0 END) as passengers_direct_economy_psc
        , max(CASE WHEN trim(TYPE) = 'PAX' and STYP = 'F' and DSSN = 'LDM' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as passengers_first_class_ldm
        , max(CASE WHEN trim(TYPE) = 'PAX' and STYP = 'B' and DSSN = 'LDM' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as passengers_business_class_ldm
        , max(CASE WHEN trim(TYPE) = 'PAX' and STYP = 'E' and DSSN = 'LDM' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as passengers_economy_class_ldm
        , max(CASE WHEN trim(TYPE) = 'LOA' and STYP = 'C' and DSSN = 'LDM' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as cargo_we_ldm
        , max(CASE WHEN trim(TYPE) = 'LOA' and STYP = 'B' and DSSN = 'LDM' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as bag_we_ldm
        , max(CASE WHEN trim(TYPE) = 'LOA' and STYP = 'B' and trim(SSTP) = 'N' and DSSN = 'LDM' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as bag_pi_ldm
        , max(CASE WHEN trim(TYPE) = 'LOA' and STYP = 'M' and DSSN = 'LDM' THEN valu ELSE 0 END) as mail_we_ldm
    from dtp_staging.odmp_dxb_cdc_dbo.loatab
    where _fivetran_deleted = 'FALSE'
    group by 1
), flight_load_dxb
As
(
    select distinct f."Flight_Movement_SK" as Flight_Movement_SK
        , od.operational_status_code as operational_status
        , a.regn as aftaab_regn
        , cast(a.paxi as int) as Passengers_Transit_AFTAAB
        , cast(a.paxt as int) as Passengers_Total_AFTTAB
        , cast(a.pax1 as int) as Passengers_First_Class_AFTTAB
        , cast(a.pax2 as int) as Passengers_Business_Class_AFTTAB
        , cast(a.pax3 as int) as Passengers_Economy_Class_AFTTAB
        , cast(l.passengers_first_class_ldm as int) as Passengers_First_Class_LDM
        , cast(l.passengers_business_class_ldm as int) passengers_business_class_ldm
        , cast(l.passengers_economy_class_ldm as int) passengers_economy_class_ldm
        , cast(l.passengers_total_user as int) as passengers_total_ptm
        , cast(l.passengers_total_ldm as int) as Passengers_Total_LDM
        , cast(l.adult_passengers_total_ldm as int) adult_passengers_total_ldm 
        , cast(l.children_passengers_total_ldm as int) children_passengers_total_ldm
        , cast(l.infants_passengers_total_ldm as int) infants_passengers_total_ldm
        , cast(case when f."Movement_Type" = 'A' then arc.PTM_total_Transfer_Pax else dep.PTM_total_Transfer_Pax end as int) as Passengers_Transfer_AFTTAB
        , cast(case when f."Movement_Type" = 'A' then arc.PTM_total_Transfer_Pax else dep.PTM_total_Transfer_Pax end as int) as Passengers_Transfer_ptm
        , coalesce(cast(l.passengers_transfer_1_psc as int), 0) + coalesce(cast(l.passengers_transfer_2_psc as int), 0) as passengers_transfer_psc
        , coalesce(cast(l.passengers_first_class_transfer_1_psc as int), 0) + coalesce(cast(l.passengers_first_class_transfer_2_psc as int), 0) as passengers_first_class_transfer_psc
        , coalesce(cast(l.passengers_business_transfer_1_psc as int), 0) + coalesce(cast(passengers_business_transfer_2_psc as int), 0) as passengers_business_transfer_psc
        , coalesce(cast(l.passengers_economy_transfer_1_psc as int), 0) + coalesce(cast(passengers_economy_transfer_2_psc as int), 0) as passengers_economy_transfer_psc
        , cast(l.passengers_direct_psc as int) passengers_direct_psc
        , cast(l.passengers_direct_first_class_psc as int) passengers_direct_first_class_psc
        , cast(l.passengers_direct_business_psc as int) passengers_direct_business_psc
        , cast(l.passengers_direct_economy_psc as int) passengers_direct_economy_psc
        , cast(l.passengers_total_user as int) passengers_total_user
        , cast(l.passengers_transfer_user as int) passengers_transfer_user
        , cast(l.passengers_first_class_total_user as int) passengers_first_class_total_user
        , cast(l.passengers_business_total_user as int) passengers_business_total_user
        , cast(l.passengers_economy_total_user as int) passengers_economy_total_user
        , cast(case when f."Movement_Type" = 'A' then arc.PTM_First_Transfer_Pax else dep.PTM_First_Transfer_Pax end as int) as PTM_First_Transfer_Pax
        , cast(case when f."Movement_Type" = 'A' then arc.PTM_economy_Transfer_Pax else dep.PTM_economy_Transfer_Pax end as int) as PTM_economy_Transfer_Pax
        , cast(case when f."Movement_Type" = 'A' then arc.PTM_business_Transfer_Pax else dep.PTM_business_Transfer_Pax end as int) as PTM_business_Transfer_Pax
        , cast(ek.j_total as int) as ek_business_total_passengers
        , cast(ek.f_total as int) as ek_first_total_passengers
        , cast(ek.w_total as int) as ek_premium_total_passengers
        , cast(ek.y_total as int) as ek_economy_total_passengers
        , cast(ek.total_pax as int) as ek_total_passengers
        , cast(ek.Direct_Pax as int) as ek_direct_passengers
        , cast(ek.transfer_pax as int) as ek_transfer_passengers
        , cast(ek.f_connecting as int) as ek_first_transfer_passengers
        , cast(ek.j_connecting as int) as ek_business_transfer_passengers
        , cast(ek.w_connecting as int) as ek_premium_transfer_passengers
        , cast(ek.y_connecting as int) as ek_economy_transfer_passengers
        , cast(ek.total_capacity as int) as ek_seats
        , cast(ek.F_Capacity as int) as ek_first_seats
        , cast(ek.J_Capacity as int) as ek_business_seats
        , cast(ek.Y_Capacity as int) as ek_economy_seats
        , cast(ek.W_Capacity as int) as ek_premium_seats
        , cast(fz.total_capacity as int) as fz_seats
        , cast(fz.J_Capacity as int) as fz_business_Seats
        , cast(fz.Y_Capacity as int) as fz_economy_seats
        , cast(fz.j_total as int) as fz_business_total_passengers
        , cast(fz.y_total as int) as fz_economy_total_passengers
        , cast(fz.total_pax as int) as fz_total_passengers
        , cast(fz.j_connecting as int) as fz_business_transfer_passengers
        , cast(fz.y_connecting as int) as fz_economy_transfer_passengers
        , cast(fz.transfer_pax as int) as fz_transfer_passengers
        , cast(fz.Direct_Pax as int) as fz_Direct_Pax
        , cast(ek.f_local as int) as ek_first_direct_pax
        , cast(ek.j_local as int) as ek_busines_direct_pax
        , cast(ek.y_local as int) as ek_economy_direct_pax
        , cast(ek.w_local as int) as ek_premium_direct_pax
        , cast(fz.j_local as int) as fz_busines_direct_pax
        , cast(fz.y_local as int) as fz_economy_direct_pax
        , cast(f."Seats" as int) as Seat_capacity
        , cast(f.capa_seats as int) as capa_seats
        , cast(ek.w_local as int) as ek_premium_direct
        , cast(ek.w_total as int) as ek_premium_total
        , cast(ek.w_connecting as int) as ek_premium_transfer
        , cast(a.bagn as int) as Baggage_Pieces_aftaab
        , cast(l.bag_pi_ldm as int) as Baggage_Pieces_ldm
        , cast(l.cargo_we_ldm as int) as Cargo_Weight
        , cast(l.bag_we_ldm as int) as Baggage_Weight_LDM
        , cast(l.mail_we_ldm as int) as Mail_Weight
        , cast(coalesce(coalesce(ad.seat, ar.no_seats), '0') as int) as seat_capacity_mdm
        , cast(ar.no_seats_f as int) as Seat_capacity_first_class_MDM
        , cast(ar.no_seats_j as int) as Seat_capacity_business_class_MDM
        , cast(ar.no_seats_y as int) as Seat_capacity_economy_class_MDM
        , case when a.schedule_files_urno is not null then 'Planned' else 'Unplanned' end as Planned_vs_NonPlanned
        , f."Load_Date" as load_date
    from dtp_staging.odmp_dxb_cdc_dbo.afttab a join dtp_datamart.flight.flight_movement_f f on f."Airport" = 'DXB' and a.urno = f.urno and a._fivetran_deleted = 'FALSE'
    left join lotab_dxb_cte l on l.flnu = f.urno
    left join ar_cnx arc on a.urno = arc.UPXL
    left join dep_cnx dep on a.urno = dep.UCNX
    left join dtp_datamart.flight.aircraft_d ar on f."Aircraft_SK" = ar.dbt_scd_id
    left join dtp_datamart.flight.aircraft_type_d ad on f.aircaft_type_sk = ad.dbt_scd_id
    left join dtp_datamart.flight.operational_status_d od on od.operational_status_sk = f."Flight_Operational_Status_SK" 
    left join dtp_staging.odmp.fz_flight_pax_data fz on REGEXP_REPLACE(concat('FZ', ' ', fz.flight_number),'^(\\\\\\\\S+) 0*([0-9]+).*','\\\\\\\\1 \\\\\\\\2') = 
        REGEXP_REPLACE(F."Flight_Number",'^(\\\\\\\\S+) 0*([0-9]+).*','\\\\\\\\1 \\\\\\\\2')
        -- and left(fz.date_time,13) = left(F."Flight_Scheduled_Time", 13) 
        and left(F."Flight_Number", 2) = 'FZ'
        and TO_CHAR(DATE_TRUNC('HOUR', cast(CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(fz.date_time, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as datetime)),'YYYY-MM-DD HH24') =
          TO_CHAR(DATE_TRUNC('HOUR', cast(F."Flight_Scheduled_Time" as datetime)),'YYYY-MM-DD HH24')
    left join dtp_staging.odmp.ek_flight_pax_data ek on 
    TO_CHAR(CAST(ek.date_time AS TIMESTAMP_NTZ),'DD/MM/YYYY HH24')
      || ' '
      || REGEXP_SUBSTR(ek.flight_number, '^[A-Za-z]+')
      || ' '
      || NULLIF(LTRIM(REGEXP_SUBSTR(ek.flight_number, '[0-9]+'),'0'), '')
    = 
    TO_CHAR(CAST(F."Flight_Scheduled_Time" AS TIMESTAMP_NTZ),'DD/MM/YYYY HH24')
      || ' '
      || REGEXP_SUBSTR(f."Flight_Number", '^[A-Za-z]+')
      || ' '
      || NULLIF(LTRIM(REGEXP_SUBSTR(f."Flight_Number", '[0-9]+'),'0'), '')
    where od.operational_status_code = 'O' and f."Movement_Type" in ('A','D')
), lotab_dwc_cte
As
(
    select flnu
        , max(CASE WHEN trim(TYPE) = 'PAX' and STYP = 'T' and DSSN = 'LDM' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as passengers_total_ldm
        , max(CASE WHEN DSSN = 'LDM' and trim(TYPE) = 'PAX' and SSST = 'A' and coalesce(Apc3,'')='' and trim(styp)='' and trim(sstp)='' THEN valu ELSE 0 END) as adult_passengers_total_ldm
        , max(CASE WHEN trim(TYPE) = 'PAX' and STYP = 'C' and DSSN = 'LDM' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as children_passengers_total_ldm
        , max(CASE WHEN trim(TYPE) = 'PAX' and STYP = 'I' and DSSN = 'LDM' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as infants_passengers_total_ldm
        , sum(CASE WHEN TYPE = 'PAX' and STYP = 'T' and DSSN = 'USR' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as passengers_total_user
        , sum(CASE WHEN TYPE = 'PAX' and STYP = 'F' and DSSN = 'USR' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as passengers_first_class_total_user
        , sum(CASE WHEN TYPE = 'PAX' and STYP = 'B' and DSSN = 'USR' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as passengers_business_total_user
        , sum(CASE WHEN TYPE = 'PAX' and STYP = 'E' and DSSN = 'USR' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as passengers_economy_total_user
        , sum(CASE WHEN TYPE = 'PAX' and STYP = 'T' and DSSN = 'USR' and SSTP = 'T' THEN valu ELSE 0 END) as passengers_transfer_user
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'S' and trim(SSTP) = 'T' and trim(SSST) = '1' THEN valu ELSE 0 END) as passengers_transfer_1_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'S' and trim(SSTP) = 'T' and trim(SSST) = '2' THEN valu ELSE 0 END) as passengers_transfer_2_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'F' and trim(SSTP) = 'T' and trim(SSST) = '1' THEN valu ELSE 0 END) as passengers_first_class_transfer_1_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'F' and trim(SSTP) = 'T' and trim(SSST) = '2' THEN valu ELSE 0 END) as passengers_first_class_transfer_2_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'B' and trim(SSTP) = 'T' and trim(SSST) = '1' THEN valu ELSE 0 END) as passengers_business_transfer_1_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'B' and trim(SSTP) = 'T' and trim(SSST) = '2' THEN valu ELSE 0 END) as passengers_business_transfer_2_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'E' and trim(SSTP) = 'T' and trim(SSST) = '1' THEN valu ELSE 0 END) as passengers_economy_transfer_1_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'E' and trim(SSTP) = 'T' and trim(SSST) = '2' THEN valu ELSE 0 END) as passengers_economy_transfer_2_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'S' and trim(SSST) = '' THEN valu ELSE 0 END) as passengers_direct_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'F' and trim(SSST) = '' THEN valu ELSE 0 END) as passengers_direct_first_class_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'B' and trim(SSST) = '' THEN valu ELSE 0 END) as passengers_direct_business_psc
        , sum(CASE WHEN trim(TYPE) = 'PSC' and trim(STYP) = 'E' and trim(SSST) = '' THEN valu ELSE 0 END) as passengers_direct_economy_psc
        , max(CASE WHEN trim(TYPE) = 'PAX' and STYP = 'F' and DSSN = 'LDM' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as passengers_first_class_ldm
        , max(CASE WHEN trim(TYPE) = 'PAX' and STYP = 'B' and DSSN = 'LDM' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as passengers_business_class_ldm
        , max(CASE WHEN trim(TYPE) = 'PAX' and STYP = 'E' and DSSN = 'LDM' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as passengers_economy_class_ldm
        , max(CASE WHEN trim(TYPE) = 'LOA' and STYP = 'C' and DSSN = 'LDM' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as cargo_we_ldm
        , max(CASE WHEN trim(TYPE) = 'LOA' and STYP = 'B' and DSSN = 'LDM' and trim(coalesce(SSTP,'')) = '' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as bag_we_ldm
        , max(CASE WHEN trim(TYPE) = 'LOA' and STYP = 'B' and trim(SSTP) = 'N' and DSSN = 'LDM' and trim(coalesce(APC3,'')) = '' THEN valu ELSE 0 END) as bag_pi_ldm
        , max(CASE WHEN trim(TYPE) = 'LOA' and STYP = 'M' and DSSN = 'LDM' THEN valu ELSE 0 END) as mail_we_ldm
    from dtp_staging.odmp_dwc_dbo.loatab
    where _fivetran_deleted = 'FALSE'
    group by 1
), flight_load_dwc
As
(
    with aftaab_cte
    As
    (
        SELECT
           afttab.* -- Select all columns from your table
            FROM
               (
                   SELECT
                       afttab.*,
                       ROW_NUMBER() OVER (PARTITION BY URNO ORDER BY lstu DESC) as rn
                   FROM
                       dtp_staging.odmp_dwc_dbo.afttab
                       where _fivetran_deleted = 'FALSE'
               ) AS afttab
            WHERE
               rn = 1
    )
    select distinct f."Flight_Movement_SK" as Flight_Movement_SK
        , od.operational_status_code as operational_status
        , a.regn as aftaab_regn
        , cast(a.paxi as int) as Passengers_Transit_AFTAAB
        , cast(a.paxt as int) as Passengers_Total_AFTTAB
        , cast(a.pax1 as int) as Passengers_First_Class_AFTTAB
        , cast(a.pax2 as int) as Passengers_Business_Class_AFTTAB
        , cast(a.pax3 as int) as Passengers_Economy_Class_AFTTAB
        , cast(l.passengers_first_class_ldm as int) as Passengers_First_Class_LDM
        , cast(l.passengers_business_class_ldm as int) passengers_business_class_ldm
        , cast(l.passengers_economy_class_ldm as int) passengers_economy_class_ldm
        , cast(l.passengers_total_user as int) as passengers_total_ptm
        , cast(l.passengers_total_ldm as int) as Passengers_Total_LDM
        , cast(l.adult_passengers_total_ldm as int) adult_passengers_total_ldm 
        , cast(l.children_passengers_total_ldm as int) children_passengers_total_ldm
        , cast(l.infants_passengers_total_ldm as int) infants_passengers_total_ldm
        , cast(a.paxf as int) as Passengers_Transfer_AFTTAB
        , cast(a.paxf as int) as Passengers_Transfer_ptm
        , coalesce(cast(l.passengers_transfer_1_psc as int), 0) + coalesce(cast(l.passengers_transfer_2_psc as int), 0) as passengers_transfer_psc
        , coalesce(cast(l.passengers_first_class_transfer_1_psc as int), 0) + coalesce(cast(l.passengers_first_class_transfer_2_psc as int), 0) as passengers_first_class_transfer_psc
        , coalesce(cast(l.passengers_business_transfer_1_psc as int), 0) + coalesce(cast(passengers_business_transfer_2_psc as int), 0) as passengers_business_transfer_psc
        , coalesce(cast(l.passengers_economy_transfer_1_psc as int), 0) + coalesce(cast(passengers_economy_transfer_2_psc as int), 0) as passengers_economy_transfer_psc
        , cast(l.passengers_direct_psc as int) passengers_direct_psc
        , cast(l.passengers_direct_first_class_psc as int) passengers_direct_first_class_psc
        , cast(l.passengers_direct_business_psc as int) passengers_direct_business_psc
        , cast(l.passengers_direct_economy_psc as int) passengers_direct_economy_psc
        , cast(l.passengers_total_user as int) passengers_total_user
        , cast(l.passengers_transfer_user as int) passengers_transfer_user
        , cast(l.passengers_first_class_total_user as int) passengers_first_class_total_user
        , cast(l.passengers_business_total_user as int) passengers_business_total_user
        , cast(l.passengers_economy_total_user as int) passengers_economy_total_user
        , 0 as PTM_First_Transfer_Pax
        , 0 as PTM_economy_Transfer_Pax
        , 0 as PTM_business_Transfer_Pax
        , cast(ek.j_total as int) as ek_business_total_passengers
        , cast(ek.f_total as int) as ek_first_total_passengers
        , cast(ek.w_total as int) as ek_premium_total_passengers
        , cast(ek.y_total as int) as ek_economy_total_passengers
        , cast(ek.total_pax as int) as ek_total_passengers
        , cast(ek.Direct_Pax as int) as ek_direct_passengers
        , cast(ek.transfer_pax as int) as ek_transfer_passengers
        , cast(ek.f_connecting as int) as ek_first_transfer_passengers
        , cast(ek.j_connecting as int) as ek_business_transfer_passengers
        , cast(ek.w_connecting as int) as ek_premium_transfer_passengers
        , cast(ek.y_connecting as int) as ek_economy_transfer_passengers
        , cast(ek.total_capacity as int) as ek_seats
        , cast(ek.F_Capacity as int) as ek_first_seats
        , cast(ek.J_Capacity as int) as ek_business_seats
        , cast(ek.Y_Capacity as int) as ek_economy_seats
        , cast(ek.W_Capacity as int) as ek_premium_seats
        , cast(fz.total_capacity as int) as fz_seats
        , cast(fz.J_Capacity as int) as fz_business_Seats
        , cast(fz.Y_Capacity as int) as fz_economy_seats
        , cast(fz.j_total as int) as fz_business_total_passengers
        , cast(fz.y_total as int) as fz_economy_total_passengers
        , cast(fz.total_pax as int) as fz_total_passengers
        , cast(fz.j_connecting as int) as fz_business_transfer_passengers
        , cast(fz.y_connecting as int) as fz_economy_transfer_passengers
        , cast(fz.transfer_pax as int) as fz_transfer_passengers
        , cast(fz.Direct_Pax as int) as fz_Direct_Pax
        , cast(ek.f_local as int) as ek_first_direct_pax
        , cast(ek.j_local as int) as ek_busines_direct_pax
        , cast(ek.y_local as int) as ek_economy_direct_pax
        , cast(ek.w_local as int) as ek_premium_direct_pax
        , cast(fz.j_local as int) as fz_busines_direct_pax
        , cast(fz.y_local as int) as fz_economy_direct_pax
        , cast(f."Seats" as int) as Seat_capacity
        , cast(f.capa_seats as int) as capa_seats
        , cast(ek.w_local as int) as ek_premium_direct
        , cast(ek.w_total as int) as ek_premium_total
        , cast(ek.w_connecting as int) as ek_premium_transfer
        , cast(a.bagn as int) as Baggage_Pieces_aftaab
        , cast(l.bag_pi_ldm as int) as Baggage_Pieces_ldm
        , cast(l.cargo_we_ldm as int) as Cargo_Weight
        , cast(l.bag_we_ldm as int) as Baggage_Weight_LDM
        , cast(l.mail_we_ldm as int) as Mail_Weight
        , cast(coalesce(coalesce(ad.seat, ar.no_seats), '0') as int) as seat_capacity_mdm
        , cast(ar.no_seats_f as int) as Seat_capacity_first_class_MDM
        , cast(ar.no_seats_j as int) as Seat_capacity_business_class_MDM
        , cast(ar.no_seats_y as int) as Seat_capacity_economy_class_MDM
        , case when a.schedule_files_urno is not null then 'Planned' else 'Unplanned' end as Planned_vs_NonPlanned
        , f."Load_Date" as load_date
    from aftaab_cte a join dtp_datamart.flight.flight_movement_f f on f."Airport" = 'DWC' and a.urno = f.urno
    left join lotab_dwc_cte l on l.flnu = f.urno
    left join dtp_datamart.flight.aircraft_d ar on f."Aircraft_SK" = ar.dbt_scd_id
    left join dtp_datamart.flight.aircraft_type_d ad on f.aircaft_type_sk = ad.dbt_scd_id
    left join dtp_datamart.flight.operational_status_d od on od.operational_status_sk = f."Flight_Operational_Status_SK" 
    left join dtp_staging.odmp.fz_flight_pax_data fz on REGEXP_REPLACE(concat('FZ', ' ', fz.flight_number),'^(\\\\\\\\S+) 0*([0-9]+).*','\\\\\\\\1 \\\\\\\\2') = 
        REGEXP_REPLACE(F."Flight_Number",'^(\\\\\\\\S+) 0*([0-9]+).*','\\\\\\\\1 \\\\\\\\2')
        -- and left(fz.date_time,13) = left(F."Flight_Scheduled_Time", 13) 
        and left(F."Flight_Number", 2) = 'FZ'
        and TO_CHAR(DATE_TRUNC('HOUR', cast(CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(fz.date_time, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as datetime)),'YYYY-MM-DD HH24') =
          TO_CHAR(DATE_TRUNC('HOUR', cast(F."Flight_Scheduled_Time" as datetime)),'YYYY-MM-DD HH24')
    left join dtp_staging.odmp.ek_flight_pax_data ek on 
    TO_CHAR(CAST(ek.date_time AS TIMESTAMP_NTZ),'DD/MM/YYYY HH24')
      || ' '
      || REGEXP_SUBSTR(ek.flight_number, '^[A-Za-z]+')
      || ' '
      || NULLIF(LTRIM(REGEXP_SUBSTR(ek.flight_number, '[0-9]+'),'0'), '')
    = 
    TO_CHAR(CAST(F."Flight_Scheduled_Time" AS TIMESTAMP_NTZ),'DD/MM/YYYY HH24')
      || ' '
      || REGEXP_SUBSTR(f."Flight_Number", '^[A-Za-z]+')
      || ' '
      || NULLIF(LTRIM(REGEXP_SUBSTR(f."Flight_Number", '[0-9]+'),'0'), '')
    where od.operational_status_code = 'O' and f."Movement_Type" in ('A','D')
)
select * from flight_load_dwc
union
select * From flight_load_dxb;
End

-- then this 
CREATE OR REPLACE PROCEDURE DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_T_LOAD_HISTORY()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS 
begin
truncate table dtp_semantic.flight_load.flight_load_t;

insert into dtp_semantic.flight_load.flight_load_t
with calc_cte
As
(
    select distinct FM."Airport"
        , AL.IATA_CODE as "Airline IATA"
        , AL.ICAO_CODE as "Airline ICAO"
        , AL.AIRLINE_NAME as "Airline Name"
        , FM.airline_group as "Airline group"
        , FM."Flight_Number" as "Flight number"
        , FM."Callsign" as "Flight Callsign"
        , FM.urno as "URNO"
        , FM."Rotation_ID" as "Rotation ID"
        , FR.TTYP as "Flight Nature Code"
        , FR.TNAM as "Flight Nature"
        , ST.service_type as "Service Type"
        , FM.pln as planned_vs_unplanned_flight
        , fm.recon_flag as reconciliation_flag
        , FM."Movement_Type" as "Flight Direction - Arrival/Departure"
        , air2.iata_code as "Flights Origin - IATA"
        , air2.icao_code as "Flights Origin - ICAO"
        , air.iata_code as "Flight Destination - IATA"
        , air.icao_code as "Flight Destination - ICAO"
        , air3.iata_code as "Via IATA"
        , air3.icao_code as "Via ICAO"
        , case when FM."Movement_Type" = 'A' then air2.IATA_CODE when FM."Movement_Type" = 'D' then air.iata_code else null end as "O/D"
        , F.operational_status as "Operational Status"
        , FM."Flight_Scheduled_Time" as "Scheduled time"
        , FM."Flight_Actual_Time" as "Actual time"
        , las_act3 as "Aircraft type - IATA"
        , las_act5 as "Aircraft type - ICAO"
        , las_regn As "Aircraft registration"
        , f.seat_capacity_mdm as aircraft_seats
        , f.capa_seats
        , f.ek_seats
        , f.fz_seats
        , AR.MTOW as "Aircraft config - MTOW"
        , F.Seat_capacity as seats_count
        , CASE
            WHEN FM.airline_group = 'OAL' Then
              CASE
                WHEN passengers_total_ldm       IS NOT NULL 
                 AND passengers_total_ldm       <> 0
                 AND (Passengers_Transfer_ptm      IS NULL 
                      OR passengers_total_ldm    >  Passengers_Transfer_ptm)
                  THEN passengers_total_ldm
        
                WHEN passengers_direct_psc   IS NOT NULL
                  OR passengers_transfer_psc IS NOT NULL
                  THEN COALESCE(passengers_direct_psc,0)
                       + COALESCE(passengers_transfer_psc,0)
        
                ELSE passengers_total_user
              END
        
            WHEN FM.airline_group = 'EK' Then
              CASE
                WHEN ek_total_passengers IS NOT NULL THEN ek_total_passengers
                WHEN passengers_total_ldm       IS NOT NULL 
                 AND passengers_total_ldm       <> 0     THEN passengers_total_ldm
                ELSE passengers_total_user
              END
        
            WHEN FM.airline_group = 'FZ' Then
              CASE
                WHEN fz_total_passengers IS NOT NULL THEN fz_total_passengers
                WHEN passengers_total_ldm       IS NOT NULL 
                 AND passengers_total_ldm       <> 0     THEN passengers_total_ldm
                ELSE passengers_total_user
              END
        
            ELSE NULL
          END as "Total Passengers"
          
        , CASE
            WHEN FM.airline_group = 'OAL' THEN
              CASE
                WHEN Passengers_Transfer_PTM IS NOT NULL
                  AND Passengers_Transfer_PTM <> 0
                  AND passengers_total_ldm   > 0
                  AND passengers_total_ldm   >  Passengers_Transfer_PTM
                THEN Passengers_Transfer_PTM
        
                WHEN passengers_direct_psc IS NOT NULL
                  OR Passengers_Transfer_psc IS NOT NULL
                THEN Passengers_Transfer_psc
        
                ELSE passengers_transfer_user
              END
        
            WHEN FM.airline_group = 'EK' THEN
              CASE
                WHEN ek_transfer_passengers IS NOT NULL
                THEN ek_transfer_passengers
        
                WHEN Passengers_Transfer_PTM > passengers_total_ldm
                  AND passengers_total_ldm > 0
                THEN passengers_total_ldm
        
                WHEN Passengers_Transfer_PTM IS NOT NULL
                  AND Passengers_Transfer_PTM <> 0
                  AND passengers_total_ldm > 0
                THEN Passengers_Transfer_PTM
        
                ELSE passengers_transfer_user
              END
        
            WHEN FM.airline_group = 'FZ' THEN
              CASE
                WHEN fz_transfer_passengers IS NOT NULL
                THEN fz_transfer_passengers
        
                WHEN Passengers_Transfer_PTM > passengers_total_ldm
                  AND passengers_total_ldm > 0
                THEN passengers_total_ldm
        
                WHEN Passengers_Transfer_PTM IS NOT NULL
                  AND Passengers_Transfer_PTM <> 0
                  AND passengers_total_ldm > 0
                THEN Passengers_Transfer_PTM
        
                ELSE passengers_transfer_user
              END
        
            ELSE NULL
          END as "Transfer Passengers"
        , F.Passengers_Transit_AFTAAB as "Transit Passengers"
        , (
            CASE
            WHEN FM.airline_group = 'OAL' Then
              CASE
                WHEN passengers_total_ldm       IS NOT NULL 
                 AND passengers_total_ldm       <> 0
                 AND (Passengers_Transfer_ptm      IS NULL 
                      OR passengers_total_ldm    >  Passengers_Transfer_ptm)
                  THEN passengers_total_ldm
        
                WHEN passengers_direct_psc   IS NOT NULL
                  OR passengers_transfer_psc IS NOT NULL
                  THEN COALESCE(passengers_direct_psc,0)
                       + COALESCE(passengers_transfer_psc,0)
        
                ELSE passengers_total_user
              END
        
                WHEN FM.airline_group = 'EK' Then
                  CASE
                    WHEN ek_total_passengers IS NOT NULL THEN ek_total_passengers
                    WHEN passengers_total_ldm       IS NOT NULL 
                     AND passengers_total_ldm       <> 0     THEN passengers_total_ldm
                    ELSE passengers_total_user
                  END
            
                WHEN FM.airline_group = 'FZ' Then
                  CASE
                    WHEN fz_total_passengers IS NOT NULL THEN fz_total_passengers
                    WHEN passengers_total_ldm       IS NOT NULL 
                     AND passengers_total_ldm       <> 0     THEN passengers_total_ldm
                    ELSE passengers_total_user
                  END
            
                ELSE NULL
              END
            ) -
            (
                CASE
                WHEN FM.airline_group = 'OAL' THEN
                  CASE
                    WHEN Passengers_Transfer_PTM IS NOT NULL
                      AND Passengers_Transfer_PTM <> 0
                      AND passengers_total_ldm   > 0
                      AND passengers_total_ldm   >  Passengers_Transfer_PTM
                    THEN Passengers_Transfer_PTM
            
                    WHEN passengers_direct_psc IS NOT NULL
                      OR Passengers_Transfer_psc IS NOT NULL
                    THEN Passengers_Transfer_psc
            
                    ELSE passengers_transfer_user
                  END
            
                WHEN FM.airline_group = 'EK' THEN
                  CASE
                    WHEN ek_transfer_passengers IS NOT NULL
                    THEN ek_transfer_passengers
            
                    WHEN Passengers_Transfer_PTM > passengers_total_ldm
                      AND passengers_total_ldm > 0
                    THEN passengers_total_ldm
            
                    WHEN Passengers_Transfer_PTM IS NOT NULL
                      AND Passengers_Transfer_PTM <> 0
                      AND passengers_total_ldm > 0
                    THEN Passengers_Transfer_PTM
            
                    ELSE passengers_transfer_user
                  END
            
                WHEN FM.airline_group = 'FZ' THEN
                  CASE
                    WHEN fz_transfer_passengers IS NOT NULL
                    THEN fz_transfer_passengers
            
                    WHEN Passengers_Transfer_PTM > passengers_total_ldm
                      AND passengers_total_ldm > 0
                    THEN passengers_total_ldm
            
                    WHEN Passengers_Transfer_PTM IS NOT NULL
                      AND Passengers_Transfer_PTM <> 0
                      AND passengers_total_ldm > 0
                    THEN Passengers_Transfer_PTM
            
                    ELSE passengers_transfer_user
                  END
            
                ELSE NULL
              END
            )as "Direct Passengers"
        , f.adult_passengers_total_ldm as "Number of passengers - Adults"
        , f.infants_passengers_total_ldm as "Number of passengers - Infants"
        , f.children_passengers_total_ldm as "Number of passengers children"
        , case when fm.airline_group = 'EK' and ek_first_seats is not null then ek_first_seats
            else f.Seat_capacity_first_class_MDM end as "Number of seats in first class"
        , CASE
            WHEN FM.airline_group = 'OAL' THEN
              CASE
                WHEN Passengers_First_Class_LDM IS NOT NULL
                  AND Passengers_First_Class_LDM <> 0
                THEN Passengers_First_Class_LDM
        
                WHEN passengers_direct_first_class_psc IS NOT NULL
                  OR passengers_first_class_transfer_psc IS NOT NULL
                THEN passengers_direct_first_class_psc
                     + passengers_first_class_transfer_psc
        
                ELSE passengers_first_class_total_user
              END
        
            WHEN FM.airline_group = 'EK' THEN
              CASE
                WHEN ek_first_total_passengers IS NOT NULL
                THEN ek_first_total_passengers
        
                WHEN Passengers_First_Class_LDM IS NOT NULL
                  AND Passengers_First_Class_LDM <> 0
                THEN Passengers_First_Class_LDM
        
                ELSE passengers_first_class_total_user
              END
        
            ELSE NULL
          END as "Number of Total Passengers in first class"
        , CASE
            WHEN FM.airline_group = 'OAL' THEN
         
                Case WHEN coalesce(PTM_First_Transfer_Pax,0) <> 0 
                    AND Passengers_First_Class_LDM > 0
                    AND Passengers_First_Class_LDM > PTM_First_Transfer_Pax 
                THEN PTM_First_Transfer_Pax
         
                ELSE passengers_first_class_transfer_psc
              END
         
            WHEN FM.airline_group = 'EK' THEN
              CASE
                WHEN ek_first_transfer_passengers IS NOT NULL
                THEN ek_first_transfer_passengers
         
                WHEN PTM_First_Transfer_Pax  > Passengers_First_Class_LDM
                  AND Passengers_First_Class_LDM > 0
                THEN Passengers_First_Class_LDM
         
                WHEN coalesce(PTM_First_Transfer_Pax,0) <> 0
                  AND Passengers_First_Class_LDM > 0
                THEN PTM_First_Transfer_Pax
         
              END
         
            ELSE NULL
          END as "Number of Transfer Passengers in first class"
        , coalesce(CASE
            -- 1. If EK and EK_First_Direct_Pax exists
            WHEN FM.airline_group = 'EK'
              AND ek_first_direct_pax IS NOT NULL
            THEN ek_first_direct_pax
        
            -- 3. If OAL and pax_first_direct_psc exists
            WHEN FM.airline_group = 'OAL'
              AND passengers_direct_first_class_psc IS NOT NULL
            THEN passengers_direct_first_class_psc
        
            -- 4. Otherwise null
            ELSE passengers_direct_first_class_psc
          END, passengers_direct_first_class_psc) as "Number of direct Passengers in first class"
        , case when FM.airline_group = 'EK' and coalesce(ek_business_seats,0) > 0 then ek_business_seats
            when FM.airline_group = 'FZ' and fz_business_seats is not null then fz_business_seats
            else f.Seat_capacity_business_class_MDM end as "Number of seats in business class"
        , CASE
            WHEN FM.airline_group = 'OAL' THEN
              CASE
                WHEN passengers_business_class_ldm IS NOT NULL
                  AND passengers_business_class_ldm <> 0
                THEN passengers_business_class_ldm
        
                WHEN passengers_direct_business_psc IS NOT NULL
                  OR passengers_business_transfer_psc IS NOT NULL
                THEN passengers_direct_business_psc
                     + passengers_business_transfer_psc
        
                ELSE passengers_business_total_user
              END
        
            WHEN FM.airline_group = 'EK' THEN
              CASE
                WHEN ek_business_total_passengers IS NOT NULL
                THEN ek_business_total_passengers
        
                WHEN passengers_business_class_ldm IS NOT NULL
                  AND passengers_business_class_ldm <> 0
                THEN passengers_business_class_ldm
        
                ELSE passengers_business_total_user
              END
        
            WHEN FM.airline_group  = 'FZ' THEN
              CASE
                WHEN fz_business_total_passengers IS NOT NULL
                THEN fz_business_total_passengers
        
                WHEN passengers_business_class_ldm IS NOT NULL
                  AND passengers_business_class_ldm <> 0
                THEN passengers_business_class_ldm
        
                ELSE passengers_business_total_user
              END
        
            ELSE NULL
          END as "Number of total Passengers in business class"
        , CASE
            WHEN FM.airline_group = 'OAL' THEN
         
                Case WHEN coalesce(PTM_business_Transfer_Pax,0) <> 0 
                    AND Passengers_business_Class_LDM > 0
                    AND Passengers_business_Class_LDM > PTM_business_Transfer_Pax 
                THEN PTM_business_Transfer_Pax
         
                ELSE passengers_business_transfer_psc
              END
         
            WHEN FM.airline_group = 'EK' THEN
              CASE
                WHEN ek_business_transfer_passengers IS NOT NULL
                THEN ek_business_transfer_passengers
         
                WHEN PTM_business_Transfer_Pax  > Passengers_business_Class_LDM
                  AND Passengers_business_Class_LDM > 0
                THEN Passengers_business_Class_LDM
         
                WHEN coalesce(PTM_business_Transfer_Pax,0) <> 0
                  AND Passengers_business_Class_LDM > 0
                THEN PTM_business_Transfer_Pax
         
              END
         
              WHEN FM.airline_group = 'FZ' THEN
              CASE
                WHEN fz_business_transfer_passengers IS NOT NULL
                THEN fz_business_transfer_passengers
         
                WHEN PTM_business_Transfer_Pax  > Passengers_business_Class_LDM
                  AND Passengers_business_Class_LDM > 0
                THEN Passengers_business_Class_LDM
         
                WHEN coalesce(PTM_business_Transfer_Pax,0) <> 0
                  AND Passengers_business_Class_LDM > 0
                THEN PTM_business_Transfer_Pax
         
              END
         
            ELSE NULL
          END as "Number of transfer Passengers in business class"
        , coalesce(CASE
            -- 1. If EK and EK_First_Direct_Pax exists
            WHEN FM.airline_group = 'EK'
              AND ek_busines_direct_pax IS NOT NULL
            THEN ek_busines_direct_pax

            WHEN FM.airline_group = 'FZ'
              AND fz_busines_direct_pax IS NOT NULL
            THEN fz_busines_direct_pax
        
            -- 3. If OAL and pax_first_direct_psc exists
            WHEN FM.airline_group = 'OAL'
              AND passengers_direct_business_psc IS NOT NULL
            THEN passengers_direct_business_psc
        
            -- 4. Otherwise null
            ELSE passengers_direct_business_psc
          END, passengers_direct_business_psc) as "Number of direct Passengers in business class"
        , case when FM.airline_group = 'EK' and ek_economy_seats is not null then ek_economy_seats
            when FM.airline_group = 'FZ' and coalesce(fz_economy_seats, 0) > 0 then fz_economy_seats
            else f.Seat_capacity_economy_class_MDM end as "Number of seats in economy class"
        , CASE
            WHEN Airline_Group = 'OAL' THEN
              CASE
                WHEN passengers_economy_class_ldm IS NOT NULL
                  AND passengers_economy_class_ldm <> 0
                THEN passengers_economy_class_ldm
        
                WHEN passengers_direct_economy_psc IS NOT NULL
                  OR passengers_economy_transfer_psc IS NOT NULL
                THEN passengers_direct_economy_psc
                     + passengers_economy_transfer_psc
        
                ELSE passengers_economy_total_user
              END
        
            WHEN Airline_Group = 'EK' THEN
              CASE
                WHEN ek_economy_total_passengers IS NOT NULL
                THEN ek_economy_total_passengers
        
                WHEN passengers_economy_class_ldm IS NOT NULL
                  AND passengers_economy_class_ldm <> 0
                THEN passengers_economy_class_ldm
        
                ELSE passengers_economy_total_user
              END
        
            WHEN Airline_Group = 'FZ' THEN
              CASE
                WHEN fz_economy_total_passengers IS NOT NULL
                THEN fz_economy_total_passengers
        
                WHEN passengers_economy_class_ldm IS NOT NULL
                  AND passengers_economy_class_ldm <> 0
                THEN passengers_economy_class_ldm
        
                ELSE passengers_economy_total_user
              END
        
            ELSE NULL
          END as "Total Number of Passengers in economy class"
        , coalesce(CASE
                -- 1. If EK and EK_First_Direct_Pax exists
                WHEN FM.airline_group = 'EK'
                  AND ek_economy_direct_pax IS NOT NULL
                THEN ek_economy_direct_pax
    
                WHEN FM.airline_group = 'FZ'
                  AND fz_economy_direct_pax IS NOT NULL
                THEN fz_economy_direct_pax
            
                -- 3. If OAL and pax_first_direct_psc exists
                WHEN FM.airline_group = 'OAL'
                  AND passengers_direct_economy_psc IS NOT NULL
                THEN passengers_direct_economy_psc
            
                -- 4. Otherwise null
                ELSE passengers_direct_economy_psc
              END, passengers_direct_economy_psc) as "Number of direct Passengers in economy class"
        , CASE
            WHEN FM.airline_group = 'OAL' THEN
         
                Case WHEN coalesce(PTM_economy_Transfer_Pax,0) <> 0 
                    AND Passengers_economy_Class_LDM > 0
                    AND Passengers_economy_Class_LDM > PTM_economy_Transfer_Pax 
                THEN PTM_economy_Transfer_Pax
         
                ELSE passengers_economy_transfer_psc
              END
         
            WHEN FM.airline_group = 'EK' THEN
              CASE
                WHEN ek_economy_transfer_passengers IS NOT NULL
                THEN ek_economy_transfer_passengers
         
                WHEN PTM_economy_Transfer_Pax  > Passengers_economy_Class_LDM
                  AND Passengers_economy_Class_LDM > 0
                THEN Passengers_economy_Class_LDM
         
                WHEN coalesce(PTM_economy_Transfer_Pax,0) <> 0
                  AND Passengers_economy_Class_LDM > 0
                THEN PTM_economy_Transfer_Pax
         
              END
         
              WHEN FM.airline_group = 'FZ' THEN
              CASE
                WHEN fz_economy_transfer_passengers IS NOT NULL
                THEN fz_economy_transfer_passengers
         
                WHEN PTM_economy_Transfer_Pax  > Passengers_economy_Class_LDM
                  AND Passengers_economy_Class_LDM > 0
                THEN Passengers_economy_Class_LDM
         
                WHEN coalesce(PTM_economy_Transfer_Pax,0) <> 0
                  AND Passengers_economy_Class_LDM > 0
                THEN PTM_economy_Transfer_Pax
         
              END
         
            ELSE NULL
          END as "Number of transfer passengers in economy class"
        , f.Cargo_Weight as "Load - Cargo (actuals) - weight"
        , f.Baggage_Weight_LDM as "Load - Bags (actuals) - weight"
        , case when coalesce(f.Baggage_Pieces_ldm,0) > 0 then f.Baggage_Pieces_ldm else f.baggage_pieces_aftaab end as "Load - Bags (actuals) - number"
        , f.Mail_Weight as "Load - Mail weight"
        , case when FM."Movement_Type" = 'D' then gd.gate_code else null end as "Departure Gate"
        , trm.terminal_code as "Terminal"
        , trm.terminal_name
        , stn.stand_code as "Stand"
        , con.concourse
        , coalesce(ek_premium_direct, 0) as ek_premium_direct
        , coalesce(ek_premium_seats, 0) as ek_premium_seats
        , coalesce(ek_premium_total, 0) as ek_premium_total
        , coalesce(ek_premium_transfer, 0) as ek_premium_transfer
        , blt.belt_name as "Baggage Belt"
        , FM."Delay_Code" as "Delay code"
        , FM."Load_Date"
        , FM.Flight_Number_ident
    from DTP_DATAMART.FLIGHT.Flight_Movement_F FM Join DTP_DATAMART.FLIGHT.Flight_Load_F F on FM."Flight_Movement_SK" = F.Flight_Movement_SK
    left join DTP_DATAMART.FLIGHT.AIRLINE_D AL on AL.DBT_SCD_ID = FM."Airline_SK"
    left join DTP_DATAMART.FLIGHT.SERVICE_TYPE_D ST on FM."Service_Type_SK" = ST.service_type_code
    left join DTP_DATAMART.FLIGHT.aircraft_d AR on FM."Aircraft_SK" = AR.DBT_SCD_ID
    left join DTP_DATAMART.FLIGHT.aircraft_type_d ad on FM.aircaft_type_sk = ad.DBT_SCD_ID
    left join dtp_datamart.flight.L2_AIRPORT_D air on fm."Destination_SK" = air.dbt_scd_id
    left join dtp_datamart.flight.L2_AIRPORT_D air2 on fm."Origin_SK" = air2.dbt_scd_id
    left join dtp_datamart.flight.L2_AIRPORT_D air3 on fm."VIA_SK" = air3.dbt_scd_id
    left join dtp_datamart.flight.flight_natures_new_d fr on FM."Flight_Nature_SK" = fr.TTYP
    left join dtp_datamart.flight.l3_terminal_d trm on FM."Terminal_SK" = trm.dbt_scd_id
    left join dtp_datamart.flight.l4_stand_d stn on FM."Stand_SK" = stn.dbt_scd_id
    left join dtp_datamart.flight.l4_belt_d blt on FM."Belt_SK" = blt.dbt_scd_id
    left join dtp_datamart.flight.l4_gate_d gd on FM."Gate_SK" = gd.dbt_scd_id
    left join dtp_staging.odmp.concourse_to_gate_mapping con on stn.stand_code = con.stand and gd.gate_code = con.gate
)
select "Airport" as airport 
        , "Airline IATA" as airline_IATA
        , "Airline ICAO" as airline_ICAO
        , "Airline Name" as airline_Name
        , "Airline group" as airline_group
        , "Flight number" as flight_number
        , case when Flight_Number_ident is null then "Flight number"
          else REGEXP_REPLACE("Flight number", '\\\\s*' || Flight_Number_ident || '$', '') end As flight_number_business
        , "Flight Callsign" as flight_callsign
        , "URNO" as URNO
        , "Rotation ID" as rotation_id
        , "Flight Nature Code" as flight_nature_code
        , "Flight Nature" as flight_nature
        , "Service Type" as service_type
        , planned_vs_unplanned_flight
        , case when cast("Scheduled time" as date)  <= '2025-05-31' then 'Yes' else 'No' End reconciliation_flag
        , "Flight Direction - Arrival/Departure" as flight_direction
        , "Flights Origin - IATA" as flight_origin_IATA
        , "Flights Origin - ICAO" as flight_origin_ICAO
        , "Flight Destination - IATA" as flight_destination_IATA
        , "Flight Destination - ICAO" as flight_destination_ICAO
        , "Via IATA" as via_IATA
        , "Via ICAO" as via_ICAO
        , "O/D" as o_d
        , "Operational Status" as operational_status 
        , CAST(TO_TIMESTAMP_TZ(LEFT(dateadd(hour,-4,"Scheduled time"), 23) || ' +00:00') AS TIMESTAMP_TZ) as scheduled_time_utc
        , "Scheduled time" as scheduled_time_dubai
        , CAST(TO_TIMESTAMP_TZ(LEFT(dateadd(hour,-4,"Actual time"), 23) || ' +00:00') AS TIMESTAMP_TZ) as actual_time_utc
        , "Actual time" as actual_time_dubai
        , "Aircraft type - IATA" as aircraft_type_IATA
        , "Aircraft type - ICAO" as aircraft_type_ICAO
        , "Aircraft registration" as aircraft_registration
        , "Aircraft config - MTOW" as aircraft_MTOW
        , cast(CASE WHEN "Airline group" = 'OAL' 
            AND seats_count >= coalesce("Total Passengers", 0) THEN seats_count
          WHEN "Airline group" = 'OAL' 
            AND capa_seats  >= coalesce("Total Passengers", 0) THEN capa_seats
          WHEN "Airline group" = 'EK' 
            AND ek_seats    >= coalesce("Total Passengers", 0) THEN ek_seats
          WHEN "Airline group" = 'EK' 
            AND seats_count >= coalesce("Total Passengers", 0) THEN seats_count
          WHEN "Airline group" = 'EK' 
            AND capa_seats  >= coalesce("Total Passengers", 0) THEN capa_seats
          WHEN "Airline group" = 'FZ' 
            AND fz_seats    >= coalesce("Total Passengers", 0) THEN fz_seats
          WHEN "Airline group" = 'FZ' 
            AND seats_count >= coalesce("Total Passengers", 0) THEN seats_count
          WHEN "Airline group" = 'FZ' 
            AND capa_seats  >= coalesce("Total Passengers", 0) THEN capa_seats
          ELSE 0
        END as int) AS seat_count
        , cast("Total Passengers" as int) as total_passengers
        , cast("Transfer Passengers" as int) as transfer_passengers
        , cast("Transit Passengers" as int) as transit_passengers
        , cast("Direct Passengers" as int) as direct_passengers
        , cast("Number of passengers - Adults" as int) as adult_passengers
        , cast("Number of passengers children" as int) as children_passengers
        , cast("Number of passengers - Infants" as int) as infant_passengers
        , cast("Number of seats in first class" as int) as first_class_seat_count
        , cast("Number of Total Passengers in first class" as int) as first_class_total_passengers
        , cast("Number of Transfer Passengers in first class" as int) as first_class_transfer_passengers
        , cast("Number of direct Passengers in first class" as int) as first_class_direct_passengers
        , cast("Number of seats in business class" as int) as business_class_seat_count
        , cast("Number of total Passengers in business class" as int) as business_class_total_passengers
        , cast("Number of transfer Passengers in business class" as int) as business_class_transfer_passengers
        , cast("Number of direct Passengers in business class" as int) as business_class_direct_passengers
        , cast(ek_premium_seats as int) as premium_economy_class_seat_count
        , cast(ek_premium_total as int) as premium_economy_class_total_passengers
        , cast(ek_premium_direct as int) as premium_economy_class_direct_passengers
        , cast(ek_premium_transfer as int) as premium_economy_class_transfer_passengers
        , cast("Number of seats in economy class" as int) as economy_class_seat_count
        , cast("Total Number of Passengers in economy class" as int) as economy_class_total_passengers
        , cast("Number of direct Passengers in economy class" as int) as economy_class_direct_passengers
        , cast("Number of transfer passengers in economy class" as int) as economy_class_transfer_passengers
        , "Load - Cargo (actuals) - weight" as cargo_weight
        , "Load - Bags (actuals) - weight" as bags_weight
        , cast("Load - Bags (actuals) - number" as int) as bags_number
        , "Load - Mail weight" as mail_weight
        , "Departure Gate" as departure_gate
        , case when airport = 'DXB' then right("Terminal", 1) else terminal_name end as terminal 
        , "Stand" as stand
        , concourse
        , "Baggage Belt" as baggage_belt
        , "Delay code" as delay_code
        , "Load_Date" as Load_Date
from calc_cte
WHERE NOT(
cast(CAST(TO_TIMESTAMP_TZ(LEFT(dateadd(hour,-4,"Scheduled time"), 23) || ' +00:00') AS TIMESTAMP_TZ) as date) > cast(current_date as date) - 1
AND cast(CAST(TO_TIMESTAMP_TZ(LEFT(dateadd(hour,-4,"Scheduled time"), 23) || ' +00:00') AS TIMESTAMP_TZ) as date) < cast(current_date as date) + 4
AND "Actual time" is null
);
end


-- flight events fact
CREATE OR REPLACE PROCEDURE DTP_DATAMART.FLIGHT.FLIGHT_EVENTS_LOAD_HISTORY()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS 
begin
 -- flight events 
Truncate table dtp_datamart.flight.Flight_Events_f;

insert into dtp_datamart.flight.Flight_Events_f
with latest_events
as
(
    select 'DXB' as hopo, urno, fieldname, max(updatedon) as load_date 
    from dtp_staging.odmp_h00tab_dxb_api.h_00_tab
    where _fivetran_deleted = 'FALSE'
    group by 1,2,3
    union all 
    select 'DWC' as hopo, urno, fieldname, max(updatedon) as load_date 
    from dtp_staging.odmp_h00tab_dwc_api.h_00_tab
    where _fivetran_deleted = 'FALSE'
    group by 1,2,3
), dxb_events
As(
    select distinct f."Flight_Movement_SK"
        , d.event_code as "Event_Code"
        , d.event_desc as "Event_Desc"
        , d.timestamp_code as "Timestamp_Code"
        , d.timestamp_desc as "Timestamp_Type_Desc"
        , h.usec as "Data_Source"
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(h.newvalue, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as "Event_Timestamp"
        , cast(h.updatedon as TIMESTAMP_LTZ) as "Load_Date" 
    from dtp_datamart.flight.flight_movement_f f
    left join dtp_staging.odmp_h00tab_dxb_api.h_00_tab H
    on f.urno = H.URNO and f."Airport" = 'DXB' and H._FIVETRAN_DELETED = 'FALSE'
    join latest_events le on f.urno = le.urno and h.fieldname = le.fieldname and h.updatedon = le.load_date
    join DTP_DATAMART.flight.Events_Timestamps_Mapping_D d on H.fieldname = d.timestamp_attribute
    where (CASE WHEN TRY_CAST(left(h.newvalue, 23) || ' +00:00' AS TIMESTAMP_LTZ) IS NOT NULL THEN 'T' ELSE 'F' END) = 'T'
), dwc_events
As(
    select distinct f."Flight_Movement_SK"
        , d.event_code as "Event_Code"
        , d.event_desc as "Event_Desc"
        , d.timestamp_code as "Timestamp_Code"
        , d.timestamp_desc as "Timestamp_Type_Desc"
        , h.usec as "Data_Source"
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(h.newvalue, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as "Event_Timestamp"
        , cast(h.updatedon as TIMESTAMP_LTZ) as "Load_Date"
    from dtp_datamart.flight.flight_movement_f f 
    left join dtp_staging.odmp_h00tab_dwc_api.h_00_tab H
    on f.urno = H.URNO and f."Airport" = 'DWC' and H._FIVETRAN_DELETED = 'FALSE'
    join latest_events le on f.urno = le.urno and h.fieldname = le.fieldname and h.updatedon = le.load_date
    join DTP_DATAMART.flight.Events_Timestamps_Mapping_D d on H.fieldname = d.timestamp_attribute
    where (CASE WHEN TRY_CAST(left(h.newvalue, 23) || ' +00:00' AS TIMESTAMP_LTZ) IS NOT NULL THEN 'T' ELSE 'F' END) = 'T'
)
select * from dxb_events
union 
select * from dwc_events;
end

-- flight events product
CREATE OR REPLACE PROCEDURE DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T_LOAD_HISTORY()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS 
begin
truncate table dtp_semantic.flight_events.flight_events_t;

insert into dtp_semantic.flight_events.flight_events_t
with f_events
as
(
    select f."Flight_Movement_SK"
        , f."Event_Code"
        , f."Event_Desc"
        , f."Timestamp_Code"
        , f."Timestamp_Type_Desc" as TIMESTAMP_TYPE_DESC
        , f."Data_Source"
        , f."Event_Timestamp" as "Event_Timestamp"
        , f."Load_Date" as "Load_Date"
    from dtp_datamart.flight.flight_events_f f 
), events_pvt
as
(
    SELECT
        "Flight_Movement_SK",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Established on final'
           THEN "Event_Timestamp" END) AS "Established on final",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Estimated landing time (ELDT)'
           THEN "Data_Source" END) AS "ELDT_Data_Source",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual in-block time (AIBT)'
           THEN "Data_Source" END) AS "AIBT_Data_Source",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Estimated off-block time (EOBT)'
           THEN "Data_Source" END) AS "EOBT_Data_Source",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Estimated in-block time (EIBT)'
           THEN "Data_Source" END) AS "EIBT_Data_Source",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual off-block time (AOBT)'
           THEN "Data_Source" END) AS "AOBT_Data_Source",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual in-block time (AIBT)'
           THEN "Event_Timestamp" END) AS "Actual in-block time (AIBT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Scheduled take off time (STOT)'
           THEN "Event_Timestamp" END) AS "Scheduled take off time (STOT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Target off-block time (TOBT)'
           THEN "Event_Timestamp" END) AS "Target off-block time (TOBT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual take-off time (ATOT)'
           THEN "Event_Timestamp" END) AS "Actual take-off time (ATOT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Estimated off-block time (EOBT)'
           THEN "Event_Timestamp" END) AS "Estimated off-block time (EOBT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Scheduled in-block time (SIBT)'
           THEN "Event_Timestamp" END) AS "Scheduled in-block time (SIBT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual start up approval time (ASAT)'
           THEN "Event_Timestamp" END) AS "Actual start up approval time (ASAT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Taxi clearance issuance time'
           THEN "Event_Timestamp" END) AS "Taxi clearance issuance time",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Estimated landing time (ELDT)'
           THEN "Event_Timestamp" END) AS "Estimated landing time (ELDT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Scheduled off-block time (SOBT)'
           THEN "Event_Timestamp" END) AS "Scheduled off-block time (SOBT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual off-block time (AOBT)'
           THEN "Event_Timestamp" END) AS "Actual off-block time (AOBT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Estimated take-off time (ETOT)'
           THEN "Event_Timestamp" END) AS "Estimated take-off time (ETOT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Target Start up approval time (TSAT)'
           THEN "Event_Timestamp" END) AS "Target Start up approval time (TSAT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Calculated take off time (CTOT)'
           THEN "Event_Timestamp" END) AS "Calculated take off time (CTOT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual landing time (ALDT)'
           THEN "Event_Timestamp" END) AS "Actual landing time (ALDT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Estimated Taxi end time'
           THEN "Event_Timestamp" END) AS "Estimated Taxi end time",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Taxi clearance request time'
           THEN "Event_Timestamp" END) AS "Taxi clearance request time",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual start up request time (ASRT)'
           THEN "Event_Timestamp" END) AS "Actual start up request time (ASRT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Request to take off time (RTOT)'
           THEN "Event_Timestamp" END) AS "Request to take off time (RTOT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Estimated in-block time (EIBT)' and "Event_Timestamp" is not null 
           THEN "Event_Timestamp" END) AS "Estimated in-block time (EIBT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Runway exit time'
           THEN "Event_Timestamp" END) AS "Runway exit time",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Taxi start time'
           THEN "Event_Timestamp" END) AS "Taxi start time",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Taxi end time'
           THEN "Event_Timestamp" END) AS "Taxi end time",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Runway entry time'
           THEN "Event_Timestamp" END) AS "Runway entry time",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Estimated Taxi Out Time (EXOT)'
           THEN "Event_Timestamp" END) AS "Estimated Taxi Out Time (EXOT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual Taxi Out Time (AXOT)'
           THEN "Event_Timestamp" END) AS "Actual Taxi Out Time (AXOT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Estimated Taxi In Time (EXIT)'
           THEN "Event_Timestamp" END) AS "Estimated Taxi In Time (EXIT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual Taxi In Time (AXIT)'
           THEN "Event_Timestamp" END) AS "Actual Taxi In Time (AXIT)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Actual ready to depart time (potential)'
           THEN "Event_Timestamp" END) AS "Actual ready to depart time (potential)",
        MAX(CASE WHEN TIMESTAMP_TYPE_DESC = 'Target take-off time (TTOT)'
           THEN "Event_Timestamp" END) AS "Target take-off time (TTOT)"
        --,"Load_Date"
    FROM f_events
    GROUP BY
        "Flight_Movement_SK"
        --,"Load_Date"
), final_events
As
(
    select FM."Airport"
        , AL.IATA_CODE as "Airline IATA"
        , AL.ICAO_CODE as "Airline ICAO"
        , AL.AIRLINE_NAME as "Airline Name"
        , FM."Flight_Number" as "Flight number"
        , FM."Callsign" as "Flight Callsign"
        , FM.urno as "URNO"
        , FR.TTYP as flight_nature_code
        , FR.TNAM as "Flight Nature"
        , ST.SERVICE_TYPE_CODE as "Service Type Code"
        , ST.SERVICE_TYPE as "Service Type"
        , fm."Movement_Type" as "Movement Type"
        , case when FM."Movement_Type" = 'D' then air.IATA_CODE else air2.iata_code end as "Origin/Destination IATA"
        , case when FM."Movement_Type" = 'D' then air.icao_code else air2.icao_code end as "Origin/Destination ICAO"
        , las_act3 as "Aircraft type - IATA"
        , las_act5 as "Aircraft type - ICAO"
        , las_regn As "Aircraft registration"
        , case when FM."Movement_Type" = 'D' then gd.gate_code else null end as "Departure Gate"
        , tr.terminal_code as "Terminal"
        , tr.terminal_name
        , std.stand_code as "Stand"
        , con.concourse as "Concourse"
        , rn.runway_name as "Runway"
        , FM."Rotation_ID" as "Rotation Key"
        , FM."Flight_Scheduled_Time"
        , FM."Flight_Actual_Time"
        , F."Established on final"
        , F."Estimated landing time (ELDT)"
        , F."ELDT_Data_Source"
        , F."Actual landing time (ALDT)"
        , F."Scheduled in-block time (SIBT)"
        , F."Estimated in-block time (EIBT)"
        , F."EIBT_Data_Source"
        , F."Actual in-block time (AIBT)"
        , F."AIBT_Data_Source"
        , coalesce(F."Actual start up request time (ASRT)", CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(fm.dans_asrt, 23) || ' +00:00')) AS TIMESTAMP_LTZ) ) as "Actual start up request time (ASRT)"
        , F."Target Start up approval time (TSAT)"
        , coalesce(F."Actual start up approval time (ASAT)", CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(fm.dans_asat, 23) || ' +00:00')) AS TIMESTAMP_LTZ)) as "Actual start up approval time (ASAT)"
        , F."Scheduled off-block time (SOBT)"
        , F."Estimated off-block time (EOBT)"
        , F."EOBT_Data_Source"
        , F."Target off-block time (TOBT)"
        , F."Actual off-block time (AOBT)"
        , F."AOBT_Data_Source"
        , F."Calculated take off time (CTOT)"
        , F."Request to take off time (RTOT)"
        , F."Scheduled take off time (STOT)"
        , F."Estimated take-off time (ETOT)"
        , F."Target take-off time (TTOT)"
        , F."Actual take-off time (ATOT)"
        , od.operational_status_code as "Operational Status"
        , FM."Runway_Exit_Location"
        , FM."Runway_Entry_Location"
        , FM."Runway_Exit_Time" as "Runway exit time"
        , F."Taxi clearance request time"
        , F."Taxi clearance issuance time"
        , F."Taxi start time"
        , F."Estimated Taxi end time"
        , F."Taxi end time"
        , FM."Runway_Entry_Time" as "Runway entry time"
        , FM.Edge_Case_Ind as "Flag for edge case"
        , FM."Estimated Taxi Out Time (EXOT)" as "Estimated Taxi Out Time (EXOT)"
        , FM."Actual Taxi Out Time (AXOT)" as "Actual Taxi Out Time (AXOT)"
        , FM."Estimated Taxi In Time (EXIT)" as"Estimated Taxi In Time (EXIT)"
        , FM."Actual Taxi In Time (AXIT)" as "Actual Taxi In Time (AXIT)"
        , fm.div_status as diverted_flag
        , FM."Diversion_Status"
        , FM."Diversion_Station"
        , FM."Landing_Clearance_Issued"
        , FM."Missed_Approach_Time"
        , FM.WAKE_CATEGORY as "Wake Category"
        , FM."Delay_Code" as "Delay Code"
        , FM."Approach_Type"
        , FM."Route"
        , FM."Standard_Arrival_Route"
        , F."Actual ready to depart time (potential)"
        , case when od.operational_status_code = 'X' Then FM."Cancellation_Time" else null end as "Cancellation_Time"
        , FM."Load_Date"
    from DTP_DATAMART.FLIGHT.Flight_Movement_F FM left Join events_pvt F on FM."Flight_Movement_SK" = F."Flight_Movement_SK"
    left join DTP_DATAMART.FLIGHT.AIRLINE_D AL on AL.DBT_SCD_ID = FM."Airline_SK" 
    left join DTP_DATAMART.FLIGHT.SERVICE_TYPE_D ST on FM."Service_Type_SK" = ST.service_type_code
    left join dtp_datamart.flight.L2_AIRPORT_D air on fm."Destination_SK" = air.dbt_scd_id
    left join dtp_datamart.flight.L2_AIRPORT_D air2 on fm."Origin_SK" = air2.dbt_scd_id
    left join dtp_datamart.flight.aircraft_d AR on FM."Aircraft_SK" = AR.DBT_SCD_ID
    left join dtp_datamart.flight.aircraft_type_d ad on fm.aircaft_type_sk = ad.dbt_scd_id
    left join dtp_datamart.flight.flight_natures_new_d fr on FM."Flight_Nature_SK" = fr.TTYP
    left join dtp_datamart.flight.l4_gate_d gd on FM."Gate_SK" = gd.dbt_scd_id
    left join dtp_datamart.flight.operational_status_d od on od.operational_status_sk = FM."Flight_Operational_Status_SK"
    left join dtp_datamart.flight.l3_terminal_d tr on tr.dbt_scd_id = FM."Terminal_SK"
    left join dtp_datamart.flight.l4_stand_d std on std.dbt_scd_id = FM."Stand_SK"
    left join dtp_staging.odmp.concourse_to_gate_mapping con on std.stand_code = con.stand 
    left join dtp_datamart.flight.l3_runway_d rn on rn.dbt_scd_id = FM."Runway_SK" 
)
select distinct F."Airport" as airport
    , "Airline IATA" as airline_IATA
    , "Airline ICAO" as airline_ICAO
    , "Airline Name" as airline_name
    , "Flight number" as flight_number
    , "Flight Callsign" as flight_callsign
    , F."URNO" as URNO
    , flight_nature_code
    , "Flight Nature" as flight_nature 
    , "Service Type Code" as service_type_code
    , "Service Type" as service_type
    , "Movement Type" as flight_direction
    , "Origin/Destination IATA" as flight_origin_destination_IATA
    , "Origin/Destination ICAO" as flight_origin_destination_ICAO
    , "Operational Status" as operational_status 
    , m."Flight_Scheduled_Time" as BLOCK_SCHEDULE_TIME_DUBAI
    , m."Flight_Actual_Time" as BLOCK_ACTUAL_TIME_DUBAI
    , "Flag for edge case" as edge_case_flag
    , "Aircraft type - IATA" as aircraft_type_IATA
    , "Aircraft type - ICAO" as aircraft_type_ICAO
    , "Aircraft registration" as aircraft_registration
    , upper("Wake Category") as wake_category
    , "Departure Gate" as departure_gate
    , case when airport = 'DXB' then right("Terminal", 1) else terminal_name end as terminal
    , "Stand" as stand
    , "Concourse" as STAND_CONCOURSE_APRON
    , "Runway" as runway
    , "Rotation Key" as rotation_id
    , F.diverted_flag
    , F."Diversion_Status" as diversion_status
    , F."Diversion_Station" as diversion_station
    , "Delay Code" as delay_code
    , coalesce(F."Established on final", m.established_on_final) as established_on_final_tmoa_DUBAI
    , F."Approach_Type" as approach_type
    , F."Route" as route
    , F."Standard_Arrival_Route" as instrument_flight_procedure_sid_star
    , F."Landing_Clearance_Issued" as landing_clearance_issued_lacl_DUBAI
    , F."Missed_Approach_Time" as missed_approach_time_miss_DUBAI
    , coalesce(F."Estimated landing time (ELDT)", m.estimated_landing_time_eldt) as estimated_landing_time_eldt_DUBAI
    , case when F."Estimated landing time (ELDT)" is null and m.estimated_landing_time_eldt is not null then 'AFTTAB' else F."ELDT_Data_Source" end as source_for_eldt
    , coalesce(F."Actual landing time (ALDT)", m.actual_landing_time_aldt) as actual_landing_time_aldt_DUBAI
    , F."Runway_Exit_Location" as runway_exit_location
    , F."Runway exit time" as runway_exit_time
    , CAST(F."Estimated Taxi In Time (EXIT)" AS int) as estimated_taxi_in_time_exit
    , CAST(F."Actual Taxi In Time (AXIT)" AS int) as actual_taxi_in_time_axit
    , coalesce(F."Scheduled in-block time (SIBT)", m.scheduled_in_block_time_sibt) as scheduled_inblock_time_sibt_dubai
    , coalesce(F."Estimated in-block time (EIBT)", m.estimated_in_block_time_eibt) as estimated_inblock_time_eibt_dubai
    , case when F."Estimated in-block time (EIBT)" is null and m.estimated_in_block_time_eibt is not null then 'AFTTAB' else F."EIBT_Data_Source" end as source_for_eibt
    , coalesce(F."Actual in-block time (AIBT)", m.actual_in_block_time_aibt) as actual_inblock_time_aibt_dubai
    , case when F."Actual in-block time (AIBT)" is null and m.actual_in_block_time_aibt is not null then 'AFTTAB' else F."AIBT_Data_Source" end as source_for_aibt
    , F."Actual ready to depart time (potential)" as actual_ready_to_depart_time_ardt_dubai
    , F."Actual start up request time (ASRT)" as actual_start_up_request_time_asrt_dubai
    , F."Target Start up approval time (TSAT)" as target_start_up_approval_time_tsat_dubai
    , F."Actual start up approval time (ASAT)" as actual_start_up_approval_time_asat_dubai
    , coalesce(F."Scheduled off-block time (SOBT)", m.scheduled_off_block_time_sobt) as scheduled_offblock_time_sobt_dubai
    , coalesce(F."Estimated off-block time (EOBT)", m.estimated_off_block_time_eobt) as estimated_offblock_time_eobt_dubai
    , case when F."Estimated off-block time (EOBT)" is null and m.estimated_off_block_time_eobt is not null then 'AFTTAB' else F."EOBT_Data_Source" end as source_for_eobt
    , coalesce(F."Target off-block time (TOBT)", m.target_off_block_time_tobt) as target_offblock_time_tobt_dubai
    , coalesce(F."Actual off-block time (AOBT)", m.actual_off_block_time_aobt) as actual_offblock_time_aobt_dubai
    , case when F."Actual off-block time (AOBT)" is null and m.actual_off_block_time_aobt is not null then 'AFTTAB' else F."AOBT_Data_Source" end as source_for_aobt
    , F."Taxi clearance request time" as taxi_clearance_request_time_tacr_dubai
    , F."Taxi clearance issuance time" as taxi_clearance_issuance_time_taci_dubai
    , F."Taxi start time" as TAXI_START_TIME_dubai
    , F."Estimated Taxi end time" as estimated_taxi_end_time_dubai
    , F."Taxi end time" as taxi_end_time_dubai
    , CAST(F."Estimated Taxi Out Time (EXOT)" AS int) as estimated_taxi_out_time_exot
    , CAST(F."Actual Taxi Out Time (AXOT)" AS int) as actual_taxi_out_time_axot
    , F."Runway_Entry_Location" as runway_entry_location
    , F."Runway entry time" as runway_entry_time_dubai
    , F."Calculated take off time (CTOT)" as calculated_take_off_time_ctot_dubai
    , F."Request to take off time (RTOT)" as request_to_take_off_time_rtot_dubai
    , F."Scheduled take off time (STOT)" as scheduled_take_off_time_stot_dubai
    , F."Estimated take-off time (ETOT)" as estimated_take_off_time_etot_dubai
    , F."Target take-off time (TTOT)" as target_take_off_time_ttot_dubai
    , F."Actual take-off time (ATOT)" as actual_take_off_time_atot_dubai
    , F."Cancellation_Time" as time_of_cancellation_dubai
    , cast(F."Load_Date" as TIMESTAMP_LTZ) as load_date
from final_events f join dtp_datamart.flight.flight_movement_f m
on f."Airport" = m."Airport" and F."URNO" = m.urno
WHERE 
  "Operational Status" <> 'S'
  AND (
    -- For status = 'O'
    (
      "Operational Status" = 'O'
      AND (
        -- scheduled yesterday
        CAST(F."Flight_Scheduled_Time" AS DATE) <= CURRENT_DATE - 1
        -- or scheduled today with actual yesterday
        OR (
          CAST(F."Flight_Scheduled_Time" AS DATE) <= CURRENT_DATE
          AND CAST(F."Flight_Actual_Time"    AS DATE) <= CURRENT_DATE - 1
        )
        -- or scheduled yesterday with actual today
        OR (
          CAST(F."Flight_Scheduled_Time" AS DATE) <= CURRENT_DATE - 1
          AND CAST(F."Flight_Actual_Time"    AS DATE) <= CURRENT_DATE
        )
      )
    )
    OR
    -- For status = 'T', only yesterday’s schedule and must have an actual time
    (
      "Operational Status" = 'T'
      AND CAST(F."Flight_Scheduled_Time" AS DATE) <= CURRENT_DATE - 1
      AND F."Flight_Actual_Time" IS NOT NULL
    )
    OR
    -- For status = 'N' or 'X', only yesterday’s schedule (actual may be anything)
    (
      "Operational Status" not IN ('O','S', 'T')
      AND CAST(F."Flight_Scheduled_Time" AS DATE) <= CURRENT_DATE - 1
    )
  );
end