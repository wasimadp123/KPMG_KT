CREATE OR REPLACE PROCEDURE DTP_DATAMART.FLIGHT.FLIGHT_MOVEMENT_LOAD_HISTORY()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS begin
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
    from dubaiairports_dlhprod_dtp_staging_share.capa.capa_seat_lookup 
    qualify row_number() over (partition by ac_reg order by cast(concat('01-', substr(month,0,3),'-', concat('20',right(month,2))) as date) desc) = 1
), htab_cte
as
(
    select 'DXB' as hopo, urno
        , max(CASE WHEN fieldname = 'FTYP' and newvalue = 'X' and updatedon is not null THEN updatedon ELSE null END) as Cancellation_Time
        , max(CASE WHEN fieldname = 'REMP' and newvalue = 'DIV' and updatedon is not null THEN updatedon ELSE null END) as div_value
    from dubaiairports_dlhprod_dtp_staging_share.odmp_h00tab_dxb_api.h_00_tab
    where _fivetran_deleted = 'FALSE'
    group by 1,2
    union all
    select 'DWC' as hopo, urno
        , max(CASE WHEN fieldname = 'FTYP' and newvalue = 'X' and updatedon is not null THEN updatedon ELSE null END) as Cancellation_Time
        , max(CASE WHEN fieldname = 'REMP' and newvalue = 'DIV' and updatedon is not null THEN updatedon ELSE null END) as div_value
    from dubaiairports_dlhprod_dtp_staging_share.odmp_h00tab_dwc_api.h_00_tab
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
        --, REGEXP_REPLACE(A.FLNO, '\\\\\\\\\\\\\\\\s*' || A.FLNS || '$', '') As "Flight_Number"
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
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(eft.LACL, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as "Landing_Clearance_Issued"
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(eft.miss, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as "Missed_Approach_Time"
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
    from dubaiairports_dlhprod_dtp_staging_share.odmp_dxb_cdc_dbo.afttab A 
    left join htab_cte h0 on A.urno = h0.urno and h0.hopo = 'DXB' and A._fivetran_deleted = 'FALSE'
    and A.rdel is null
    left join dubaiairports_dlhprod_dtp_staging_share.odmp_dxb_cdc_dbo.efptab eft on A.urno = eft.uaft and eft._fivetran_deleted = 'FALSE'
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
                   dubaiairports_dlhprod_dtp_staging_share.odmp_dwc_dbo.efptab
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
                       dubaiairports_dlhprod_dtp_staging_share.odmp_dwc_dbo.afttab 
                       where _fivetran_deleted = 'FALSE'
                       and rdel is null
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
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(eft.LACL, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as "Landing_Clearance_Issued"
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(eft.miss, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as "Missed_Approach_Time"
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
select hash(concat_ws('|', upper(trim("Airport")), upper(trim("URNO")))) as "Flight_Movement_SK"
    , final_cte.*
    , current_timestamp as "Load_Date"  
    , 'No' as update_flag
from final_cte;
End