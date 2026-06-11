CREATE OR REPLACE PROCEDURE DTP_DATAMART.FLIGHT.FLIGHT_LOAD_LOAD_HISTORY()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS 'begin 
    Truncate Table DTP_DATAMART.FLIGHT.Flight_Load_F;
-- flight load
    insert into DTP_DATAMART.FLIGHT.Flight_Load_F
    with ar_cnx AS (
      SELECT 
        UPXL, 
        ''DXB'' as hopo,
        SUM(COALESCE(TRNF_PTM, 0)) AS PTM_First_Transfer_Pax,
        SUM(COALESCE(trne_ptm, 0)) AS PTM_economy_Transfer_Pax,
        SUM(COALESCE(trnb_ptm, 0)) AS PTM_business_Transfer_Pax,
        SUM(COALESCE(TRNF_PTM, 0)) + SUM(COALESCE(trne_ptm, 0)) + SUM(COALESCE(trnb_ptm, 0)) as PTM_total_Transfer_Pax
      FROM dubaiairports_dlhprod_dtp_staging_share.odmp_dxb_dbo.cnxtab
      where _FIVETRAN_DELETED = ''FALSE''
      GROUP BY 1,2
    ), dep_cnx AS (
      SELECT 
        UCNX, 
        ''DXB'' as hopo,
        SUM(COALESCE(TRNF_PTM, 0)) AS PTM_First_Transfer_Pax,
        SUM(COALESCE(trne_ptm, 0)) AS PTM_economy_Transfer_Pax,
        SUM(COALESCE(trnb_ptm, 0)) AS PTM_business_Transfer_Pax,
        SUM(COALESCE(TRNF_PTM, 0)) + SUM(COALESCE(trne_ptm, 0)) + SUM(COALESCE(trnb_ptm, 0)) as PTM_total_Transfer_Pax
      FROM dubaiairports_dlhprod_dtp_staging_share.odmp_dxb_dbo.cnxtab
      where _FIVETRAN_DELETED = ''FALSE''
      GROUP BY 1,2
    ), lotab_dxb_cte
    As
    (
        select flnu
            , max(CASE WHEN REMA = ''Total Passengers'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as passengers_total_ldm
            , max(CASE WHEN REMA = ''Total Adult Passengers'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as adult_passengers_total_ldm
            , max(CASE WHEN REMA = ''Total Children'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as children_passengers_total_ldm
            , max(CASE WHEN REMA = ''Total Infants'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as infants_passengers_total_ldm
            , sum(CASE WHEN TYPE = ''PAX'' and STYP = ''T'' and DSSN = ''USR'' THEN valu ELSE 0 END) as passengers_total_user
            , sum(CASE WHEN TYPE = ''PAX'' and STYP = ''F'' and DSSN = ''USR'' THEN valu ELSE 0 END) as passengers_first_class_total_user
            , sum(CASE WHEN TYPE = ''PAX'' and STYP = ''B'' and DSSN = ''USR'' THEN valu ELSE 0 END) as passengers_business_total_user
            , sum(CASE WHEN TYPE = ''PAX'' and STYP = ''E'' and DSSN = ''USR'' THEN valu ELSE 0 END) as passengers_economy_total_user
            , sum(CASE WHEN TYPE = ''PAX'' and STYP = ''T'' and DSSN = ''USR'' and SSTP = ''T'' THEN valu ELSE 0 END) as passengers_transfer_user
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''S'' and trim(SSTP) = ''T'' and trim(SSST) = ''1'' THEN valu ELSE 0 END) as passengers_transfer_1_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''S'' and trim(SSTP) = ''T'' and trim(SSST) = ''2'' THEN valu ELSE 0 END) as passengers_transfer_2_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''F'' and trim(SSTP) = ''T'' and trim(SSST) = ''1'' THEN valu ELSE 0 END) as passengers_first_class_transfer_1_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''F'' and trim(SSTP) = ''T'' and trim(SSST) = ''2'' THEN valu ELSE 0 END) as passengers_first_class_transfer_2_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''B'' and trim(SSTP) = ''T'' and trim(SSST) = ''1'' THEN valu ELSE 0 END) as passengers_business_transfer_1_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''B'' and trim(SSTP) = ''T'' and trim(SSST) = ''2'' THEN valu ELSE 0 END) as passengers_business_transfer_2_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''E'' and trim(SSTP) = ''T'' and trim(SSST) = ''1'' THEN valu ELSE 0 END) as passengers_economy_transfer_1_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''E'' and trim(SSTP) = ''T'' and trim(SSST) = ''2'' THEN valu ELSE 0 END) as passengers_economy_transfer_2_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''S'' and trim(SSST) = '''' THEN valu ELSE 0 END) as passengers_direct_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''F'' and trim(SSST) = '''' THEN valu ELSE 0 END) as passengers_direct_first_class_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''B'' and trim(SSST) = '''' THEN valu ELSE 0 END) as passengers_direct_business_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''E'' and trim(SSST) = '''' THEN valu ELSE 0 END) as passengers_direct_economy_psc
            , max(CASE WHEN REMA = ''First Class Passengers'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as passengers_first_class_ldm
            , max(CASE WHEN REMA = ''Business Class Passengers'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as passengers_business_class_ldm
            , max(CASE WHEN REMA = ''Economy Class Passengers'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as passengers_economy_class_ldm
            , max(CASE WHEN REMA = ''Total Weight of Cargo'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as cargo_we_ldm
            , max(CASE WHEN REMA = ''Total Weight of Baggage'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as bag_we_ldm
            , max(CASE WHEN REMA = ''Total Number of Baggage'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as bag_pi_ldm
            , max(CASE WHEN REMA = ''Total Weight of Mail'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as mail_we_ldm
        from dubaiairports_dlhprod_dtp_staging_share.odmp_dxb_cdc_dbo.loatab
        where _FIVETRAN_DELETED = ''FALSE''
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
            , cast(case when f."Movement_Type" = ''A'' then arc.PTM_total_Transfer_Pax else dep.PTM_total_Transfer_Pax end as int) as Passengers_Transfer_AFTTAB
            , cast(case when f."Movement_Type" = ''A'' then arc.PTM_total_Transfer_Pax else dep.PTM_total_Transfer_Pax end as int) as Passengers_Transfer_ptm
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
            , case when f."Movement_Type" = ''A'' then arc.PTM_First_Transfer_Pax else dep.PTM_First_Transfer_Pax end as PTM_First_Transfer_Pax
            , case when f."Movement_Type" = ''A'' then arc.PTM_economy_Transfer_Pax else dep.PTM_economy_Transfer_Pax end as PTM_economy_Transfer_Pax
            , case when f."Movement_Type" = ''A'' then arc.PTM_business_Transfer_Pax else dep.PTM_business_Transfer_Pax end as PTM_business_Transfer_Pax
            , ek.j_total as ek_business_total_passengers
            , ek.f_total as ek_first_total_passengers
            , ek.w_total as ek_premium_total_passengers
            , ek.y_total as ek_economy_total_passengers
            , ek.total_pax as ek_total_passengers
            , ek.Direct_Pax as ek_direct_passengers
            , ek.transfer_pax as ek_transfer_passengers
            , ek.f_connecting as ek_first_transfer_passengers
            , ek.j_connecting as ek_business_transfer_passengers
            , ek.w_connecting as ek_premium_transfer_passengers
            , ek.y_connecting as ek_economy_transfer_passengers
            , ek.total_capacity as ek_seats
            , ek.F_Capacity as ek_first_seats
            , ek.J_Capacity as ek_business_seats
            , ek.Y_Capacity as ek_economy_seats
            , ek.W_Capacity as ek_premium_seats
            , fz.total_capacity as fz_seats
            , fz.J_Capacity as fz_business_Seats
            , fz.Y_Capacity as fz_economy_seats
            , fz.j_total as fz_business_total_passengers
            , fz.y_total as fz_economy_total_passengers
            , fz.total_pax as fz_total_passengers
            , fz.j_connecting as fz_business_transfer_passengers
            , fz.y_connecting as fz_economy_transfer_passengers
            , fz.transfer_pax as fz_transfer_passengers
            , fz.Direct_Pax as fz_Direct_Pax
            , ek.f_local as ek_first_direct_pax
            , ek.j_local as ek_busines_direct_pax
            , ek.y_local as ek_economy_direct_pax
            , ek.w_local as ek_premium_direct_pax
            , fz.j_local as fz_busines_direct_pax
            , fz.y_local as fz_economy_direct_pax
            , f."Seats" as Seat_capacity
            , f.capa_seats
            , ek.w_local as ek_premium_direct
            , ek.w_total as ek_premium_total
            , ek.w_connecting as ek_premium_transfer
            , cast(a.bagn as int) as Baggage_Pieces_aftaab
            , cast(l.bag_pi_ldm as int) as Baggage_Pieces_ldm
            , cast(l.cargo_we_ldm as int) as Cargo_Weight
            , cast(l.bag_we_ldm as int) as Baggage_Weight_LDM
            , cast(l.mail_we_ldm as int) as Mail_Weight
            , cast(coalesce(coalesce(ad.seat, ar.no_seats), ''0'') as int) as seat_capacity_mdm
            , cast(ar.no_seats_f as int) as Seat_capacity_first_class_MDM
            , cast(ar.no_seats_j as int) as Seat_capacity_business_class_MDM
            , cast(ar.no_seats_y as int) as Seat_capacity_economy_class_MDM
            , case when a.schedule_files_urno is not null then ''Planned'' else ''Unplanned'' end as Planned_vs_NonPlanned
            , f."Load_Date" as load_date
        from dubaiairports_dlhprod_dtp_staging_share.odmp_dxb_cdc_dbo.afttab a join dtp_datamart.flight.flight_movement_f f on f."Airport" = ''DXB'' and a.urno = f.urno
            and _FIVETRAN_DELETED = ''FALSE''
        left join lotab_dxb_cte l on l.flnu = f.urno
        left join ar_cnx arc on a.urno = arc.UPXL
        left join dep_cnx dep on a.urno = dep.UCNX
        left join dtp_datamart.flight.aircraft_d ar on f."Aircraft_SK" = ar.dbt_scd_id
        left join dtp_datamart.flight.aircraft_type_d ad on f.aircaft_type_sk = ad.dbt_scd_id
        left join dtp_datamart.flight.operational_status_d od on od.operational_status_sk = f."Flight_Operational_Status_SK" 
        left join dtp_staging.odmp.fz_flight_pax_data fz on REGEXP_REPLACE(concat(''FZ'', '' '', fz.flight_number),''^(\\\\S+) 0*([0-9]+).*'',''\\\\1 \\\\2'') = 
            REGEXP_REPLACE(F."Flight_Number",''^(\\\\S+) 0*([0-9]+).*'',''\\\\1 \\\\2'')
            and left(fz.date_time,13) = left(F."Flight_Scheduled_Time", 13) and left(F."Flight_Number", 2) = ''FZ''
        left join dtp_staging.odmp.ek_flight_pax_data ek on 
        TO_CHAR(DATEADD(hour, -4, CAST(ek.date_time AS TIMESTAMP_NTZ)),''DD/MM/YYYY HH24'')
          || '' ''
          || REGEXP_SUBSTR(ek.flight_number, ''^[A-Za-z]+'')
          || '' ''
          || NULLIF(LTRIM(REGEXP_SUBSTR(ek.flight_number, ''[0-9]+''),''0''), '''')
        = 
        TO_CHAR(CAST(F."Flight_Scheduled_Time" AS TIMESTAMP_NTZ),''DD/MM/YYYY HH24'')
          || '' ''
          || REGEXP_SUBSTR(f."Flight_Number", ''^[A-Za-z]+'')
          || '' ''
          || NULLIF(LTRIM(REGEXP_SUBSTR(f."Flight_Number", ''[0-9]+''),''0''), '''')
        where od.operational_status_code = ''O'' and f."Movement_Type" in (''A'',''D'')
    ), lotab_dwc_cte
    As
    (
        select flnu
            , max(CASE WHEN REMA = ''Total Passengers'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as passengers_total_ldm
            , max(CASE WHEN REMA = ''Total Adult Passengers'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as adult_passengers_total_ldm
            , max(CASE WHEN REMA = ''Total Children'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as children_passengers_total_ldm
            , max(CASE WHEN REMA = ''Total Infants'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as infants_passengers_total_ldm
            , sum(CASE WHEN TYPE = ''PAX'' and STYP = ''T'' and DSSN = ''USR'' THEN valu ELSE 0 END) as passengers_total_user
            , sum(CASE WHEN TYPE = ''PAX'' and STYP = ''F'' and DSSN = ''USR'' THEN valu ELSE 0 END) as passengers_first_class_total_user
            , sum(CASE WHEN TYPE = ''PAX'' and STYP = ''B'' and DSSN = ''USR'' THEN valu ELSE 0 END) as passengers_business_total_user
            , sum(CASE WHEN TYPE = ''PAX'' and STYP = ''E'' and DSSN = ''USR'' THEN valu ELSE 0 END) as passengers_economy_total_user
            , sum(CASE WHEN TYPE = ''PAX'' and STYP = ''T'' and DSSN = ''USR'' and SSTP = ''T'' THEN valu ELSE 0 END) as passengers_transfer_user
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''S'' and trim(SSTP) = ''T'' and trim(SSST) = ''1'' THEN valu ELSE 0 END) as passengers_transfer_1_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''S'' and trim(SSTP) = ''T'' and trim(SSST) = ''2'' THEN valu ELSE 0 END) as passengers_transfer_2_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''F'' and trim(SSTP) = ''T'' and trim(SSST) = ''1'' THEN valu ELSE 0 END) as passengers_first_class_transfer_1_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''F'' and trim(SSTP) = ''T'' and trim(SSST) = ''2'' THEN valu ELSE 0 END) as passengers_first_class_transfer_2_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''B'' and trim(SSTP) = ''T'' and trim(SSST) = ''1'' THEN valu ELSE 0 END) as passengers_business_transfer_1_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''B'' and trim(SSTP) = ''T'' and trim(SSST) = ''2'' THEN valu ELSE 0 END) as passengers_business_transfer_2_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''E'' and trim(SSTP) = ''T'' and trim(SSST) = ''1'' THEN valu ELSE 0 END) as passengers_economy_transfer_1_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''E'' and trim(SSTP) = ''T'' and trim(SSST) = ''2'' THEN valu ELSE 0 END) as passengers_economy_transfer_2_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''S'' and trim(SSST) = '''' THEN valu ELSE 0 END) as passengers_direct_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''F'' and trim(SSST) = '''' THEN valu ELSE 0 END) as passengers_direct_first_class_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''B'' and trim(SSST) = '''' THEN valu ELSE 0 END) as passengers_direct_business_psc
            , sum(CASE WHEN trim(TYPE) = ''PSC'' and trim(STYP) = ''E'' and trim(SSST) = '''' THEN valu ELSE 0 END) as passengers_direct_economy_psc
            , max(CASE WHEN REMA = ''First Class Passengers'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as passengers_first_class_ldm
            , max(CASE WHEN REMA = ''Business Class Passengers'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as passengers_business_class_ldm
            , max(CASE WHEN REMA = ''Economy Class Passengers'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as passengers_economy_class_ldm
            , max(CASE WHEN REMA = ''Total Weight of Cargo'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as cargo_we_ldm
            , max(CASE WHEN REMA = ''Total Weight of Baggage'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as bag_we_ldm
            , max(CASE WHEN REMA = ''Total Number of Baggage'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as bag_pi_ldm
            , max(CASE WHEN REMA = ''Total Weight of Mail'' and DSSN = ''LDM'' THEN valu ELSE 0 END) as mail_we_ldm
        from dubaiairports_dlhprod_dtp_staging_share.odmp_dwc_dbo.loatab
        where _FIVETRAN_DELETED = ''FALSE''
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
                           dubaiairports_dlhprod_dtp_staging_share.odmp_dwc_dbo.afttab
                           where _FIVETRAN_DELETED = ''FALSE''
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
            , ek.j_total as ek_business_total_passengers
            , ek.f_total as ek_first_total_passengers
            , ek.w_total as ek_premium_total_passengers
            , ek.y_total as ek_economy_total_passengers
            , ek.total_pax as ek_total_passengers
            , ek.Direct_Pax as ek_direct_passengers
            , ek.transfer_pax as ek_transfer_passengers
            , ek.f_connecting as ek_first_transfer_passengers
            , ek.j_connecting as ek_business_transfer_passengers
            , ek.w_connecting as ek_premium_transfer_passengers
            , ek.y_connecting as ek_economy_transfer_passengers
            , ek.total_capacity as ek_seats
            , ek.F_Capacity as ek_first_seats
            , ek.J_Capacity as ek_business_seats
            , ek.Y_Capacity as ek_economy_seats
            , ek.W_Capacity as ek_premium_seats
            , fz.total_capacity as fz_seats
            , fz.J_Capacity as fz_business_Seats
            , fz.Y_Capacity as fz_economy_seats
            , fz.j_total as fz_business_total_passengers
            , fz.y_total as fz_economy_total_passengers
            , fz.total_pax as fz_total_passengers
            , fz.j_connecting as fz_business_transfer_passengers
            , fz.y_connecting as fz_economy_transfer_passengers
            , fz.transfer_pax as fz_transfer_passengers
            , fz.Direct_Pax as fz_Direct_Pax
            , ek.f_local as ek_first_direct_pax
            , ek.j_local as ek_busines_direct_pax
            , ek.y_local as ek_economy_direct_pax
            , ek.w_local as ek_premium_direct_pax
            , fz.j_local as fz_busines_direct_pax
            , fz.y_local as fz_economy_direct_pax
            , f."Seats" as Seat_capacity
            , f.capa_seats
            , ek.w_local as ek_premium_direct
            , ek.w_total as ek_premium_total
            , ek.w_connecting as ek_premium_transfer
            , cast(a.bagn as int) as Baggage_Pieces_aftaab
            , cast(l.bag_pi_ldm as int) as Baggage_Pieces_ldm
            , cast(l.cargo_we_ldm as int) as Cargo_Weight
            , cast(l.bag_we_ldm as int) as Baggage_Weight_LDM
            , cast(l.mail_we_ldm as int) as Mail_Weight
            , cast(coalesce(coalesce(ad.seat, ar.no_seats), ''0'') as int) as seat_capacity_mdm
            , cast(ar.no_seats_f as int) as Seat_capacity_first_class_MDM
            , cast(ar.no_seats_j as int) as Seat_capacity_business_class_MDM
            , cast(ar.no_seats_y as int) as Seat_capacity_economy_class_MDM
            , case when a.schedule_files_urno is not null then ''Planned'' else ''Unplanned'' end as Planned_vs_NonPlanned
            , f."Load_Date" as load_date
        from aftaab_cte a join dtp_datamart.flight.flight_movement_f f on f."Airport" = ''DWC'' and a.urno = f.urno
        left join lotab_dwc_cte l on l.flnu = f.urno
        left join dtp_datamart.flight.aircraft_d ar on f."Aircraft_SK" = ar.dbt_scd_id
        left join dtp_datamart.flight.aircraft_type_d ad on f.aircaft_type_sk = ad.dbt_scd_id
        left join dtp_datamart.flight.operational_status_d od on od.operational_status_sk = f."Flight_Operational_Status_SK" 
        left join dtp_staging.odmp.fz_flight_pax_data fz on REGEXP_REPLACE(concat(''FZ'', '' '', fz.flight_number),''^(\\\\S+) 0*([0-9]+).*'',''\\\\1 \\\\2'') = 
            REGEXP_REPLACE(F."Flight_Number",''^(\\\\S+) 0*([0-9]+).*'',''\\\\1 \\\\2'')
            and left(fz.date_time,13) = left(F."Flight_Scheduled_Time", 13) and left(F."Flight_Number", 2) = ''FZ''
        left join dtp_staging.odmp.ek_flight_pax_data ek on 
        TO_CHAR(DATEADD(hour, -4, CAST(ek.date_time AS TIMESTAMP_NTZ)),''DD/MM/YYYY HH24'')
          || '' ''
          || REGEXP_SUBSTR(ek.flight_number, ''^[A-Za-z]+'')
          || '' ''
          || NULLIF(LTRIM(REGEXP_SUBSTR(ek.flight_number, ''[0-9]+''),''0''), '''')
        = 
        TO_CHAR(CAST(F."Flight_Scheduled_Time" AS TIMESTAMP_NTZ),''DD/MM/YYYY HH24'')
          || '' ''
          || REGEXP_SUBSTR(f."Flight_Number", ''^[A-Za-z]+'')
          || '' ''
          || NULLIF(LTRIM(REGEXP_SUBSTR(f."Flight_Number", ''[0-9]+''),''0''), '''')
        
        -- TO_CHAR(F."Flight_Scheduled_Time", ''DD/MM/YYYY HH24'')
        -- || '' ''
        -- || SPLIT_PART(f."Flight_Number",'' '',1)
        -- || '' ''
        -- || REGEXP_REPLACE( SPLIT_PART(f."Flight_Number",'' '',2), ''^0+'', '''' )
        where od.operational_status_code = ''O'' and f."Movement_Type" in (''A'',''D'')
    )
    select * from flight_load_dwc
    union
    select * From flight_load_dxb;
End';