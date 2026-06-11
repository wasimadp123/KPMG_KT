{{
    config(
        materialized='incremental',
        unique_key='Flight_Movement_SK',
        incremental_strategy='delete+insert',
        on_schema_change='ignore'
    )
}}

-- Rolling Window Refresh Strategy: 
-- Airflow handles deletion of recent data (120 days) before running this dbt model
-- This ensures fresh data for the rolling window while preserving historical data beyond the window

with ar_cnx AS (
  SELECT 
    UPXL, 
    'DXB' as hopo,
    SUM(COALESCE(TRNF_PTM, 0)) AS PTM_First_Transfer_Pax,
    SUM(COALESCE(trne_ptm, 0)) AS PTM_economy_Transfer_Pax,
    SUM(COALESCE(trnb_ptm, 0)) AS PTM_business_Transfer_Pax,
    SUM(COALESCE(TRNF_PTM, 0)) + SUM(COALESCE(trne_ptm, 0)) + SUM(COALESCE(trnb_ptm, 0)) as PTM_total_Transfer_Pax
  FROM {{ source('ODMP_DXB_DBO', 'CNXTAB') }}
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
  FROM {{ source('ODMP_DXB_DBO', 'CNXTAB') }}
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
    from {{ source('ODMP_DXB_CDC_DBO', 'LOATAB') }}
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
    from {{ source('ODMP_DXB_CDC_DBO', 'AFTTAB') }} a join {{ ref('flight_movement_f') }} f on f."Airport" = 'DXB' and a.urno = f.urno
        and f.update_flag = 'Yes' and a._fivetran_deleted = 'FALSE'
    left join lotab_dxb_cte l on l.flnu = f.urno
    left join ar_cnx arc on a.urno = arc.UPXL
    left join dep_cnx dep on a.urno = dep.UCNX
    left join {{ ref('aircraft_d') }} ar on f."Aircraft_SK" = ar.dbt_scd_id
    left join {{ ref('aircraft_type_d') }} ad on f.aircaft_type_sk = ad.dbt_scd_id
    left join {{ source('DTP_DATAMART_FLIGHT', 'OPERATIONAL_STATUS_D') }} od on od.operational_status_sk = f."Flight_Operational_Status_SK" 
    left join {{ source('ODMP', 'FZ_FLIGHT_PAX_DATA') }} fz on REGEXP_REPLACE(concat('FZ', ' ', fz.flight_number),'^(\\\\\\\\S+) 0*([0-9]+).*','\\\\\\\\1 \\\\\\\\2') = 
        REGEXP_REPLACE(F."Flight_Number",'^(\\\\\\\\S+) 0*([0-9]+).*','\\\\\\\\1 \\\\\\\\2')
        -- and left(fz.date_time,13) = left(F."Flight_Scheduled_Time", 13) 
        and left(F."Flight_Number", 2) = 'FZ'
        and TO_CHAR(DATE_TRUNC('HOUR', cast(CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(fz.date_time, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as datetime)),'YYYY-MM-DD HH24') =
          TO_CHAR(DATE_TRUNC('HOUR', cast(F."Flight_Scheduled_Time" as datetime)),'YYYY-MM-DD HH24')
    left join {{ source('ODMP', 'EK_FLIGHT_PAX_DATA') }} ek on 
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
    from {{ source('ODMP_DWC_DBO', 'LOATAB') }}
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
                       {{ source('ODMP_DWC_DBO', 'AFTTAB') }}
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
        , cast(f.capa_seats as int) capa_seats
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
    from aftaab_cte a join {{ ref('flight_movement_f') }} f on f."Airport" = 'DWC' and a.urno = f.urno and f.update_flag = 'Yes'
    left join lotab_dwc_cte l on l.flnu = f.urno
    left join {{ ref('aircraft_d') }} ar on f."Aircraft_SK" = ar.dbt_scd_id
    left join {{ ref('aircraft_type_d') }} ad on f.aircaft_type_sk = ad.dbt_scd_id
    left join {{ source('DTP_DATAMART_FLIGHT', 'OPERATIONAL_STATUS_D') }} od on od.operational_status_sk = f."Flight_Operational_Status_SK" 
    left join {{ source('ODMP', 'FZ_FLIGHT_PAX_DATA') }} fz on REGEXP_REPLACE(concat('FZ', ' ', fz.flight_number),'^(\\\\\\\\S+) 0*([0-9]+).*','\\\\\\\\1 \\\\\\\\2') = 
        REGEXP_REPLACE(F."Flight_Number",'^(\\\\\\\\S+) 0*([0-9]+).*','\\\\\\\\1 \\\\\\\\2')
        -- and left(fz.date_time,13) = left(F."Flight_Scheduled_Time", 13) 
        and left(F."Flight_Number", 2) = 'FZ'
        and TO_CHAR(DATE_TRUNC('HOUR', cast(CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(fz.date_time, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as datetime)),'YYYY-MM-DD HH24') =
          TO_CHAR(DATE_TRUNC('HOUR', cast(F."Flight_Scheduled_Time" as datetime)),'YYYY-MM-DD HH24')
    left join {{ source('ODMP', 'EK_FLIGHT_PAX_DATA') }} ek on 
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
select * From flight_load_dxb