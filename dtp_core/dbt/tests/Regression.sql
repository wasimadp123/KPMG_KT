with check_with_afttab
as
(
    WITH MAX_LSTU AS (
        SELECT URNO, MAX(LSTU) AS MAX_LSTU
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DWC_DBO.AFTTAB
        GROUP BY URNO
    ),
    AFTTAB_DEDUP AS (
        SELECT A.*
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DWC_DBO.AFTTAB A
        INNER JOIN MAX_LSTU M
            ON A.URNO = M.URNO
           AND A.LSTU = M.MAX_LSTU
    )
        -- First part: DXB airport
    SELECT 'DXB' AS DATA_TYPE , COUNT(*) AS RECORDS_MISSING
    FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.AFTTAB AS A
    LEFT JOIN DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_T AS F 
        ON A.URNO = F.URNO AND A.HOPO = F.airport
    WHERE A.HOPO = 'DXB' 
    AND A.FTYP = 'O' 
    AND F.URNO IS NULL 
    AND A.RDEL IS NULL
    AND (
        (A.ADID = 'A' AND A.STOA >= '2024-01-01' AND A.STOA < '2025-06-06') 
     OR (A.ADID = 'D' AND A.STOD >= '2024-01-01' AND A.STOD < '2025-06-06')
    )
    UNION 
        -- Second part: DWC airport (deduplicated)
    SELECT 'DWC' AS DATA_TYPE , COUNT(*) AS RECORDS_MISSING
    FROM AFTTAB_DEDUP AS A
    LEFT JOIN DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_T AS F 
        ON A.URNO = F.URNO AND A.HOPO = F.airport
    WHERE A.HOPO = 'DWC' 
    AND A.FTYP = 'O' 
    AND F.URNO IS NULL 
    AND A.RDEL IS NULL
    AND (
        (A.ADID = 'A' AND A.STOA >= '2024-01-01' AND A.STOA < '2025-06-06') 
     OR (A.ADID = 'D' AND A.STOD >= '2024-01-01' AND A.STOD < '2025-06-06')
    )
),
-- FLIGHT EVENTS AFTAAB
check_with_afttab_fl
as
(
    WITH MAX_LSTU AS (
    SELECT URNO, MAX(LSTU) AS MAX_LSTU
    FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DWC_DBO.AFTTAB
    GROUP BY URNO
    ),
    AFTTAB_DEDUP AS (
        SELECT A.*
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DWC_DBO.AFTTAB A
        INNER JOIN MAX_LSTU M
            ON A.URNO = M.URNO
           AND A.LSTU = M.MAX_LSTU
    )
        ---FOR DXB----
    SELECT 'DXB' AS DATA_TYPE , COUNT(*) AS RECORDS_MISSING
    FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.AFTTAB AS A
    RIGHT JOIN DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T AS F 
    ON A.URNO = F.URNO AND A.HOPO = F.airport
    WHERE hopo = 'DXB' 
    AND FTYP = 'O' 
    AND F.URNO is null 
    AND A.FTYP <> 'F'
    AND ((ADID = 'A' AND STOA >= '2024-01-01' AND STOA < '2025-06-06' AND AIBT IS NOT NULL) OR (ADID IN ('B','D') AND STOD >= '2024-01-01' AND STOD < '2025-06-06' AND AOBT IS NOT NULL))
    UNION
        --FOR DWC---
    SELECT 'DWC' AS DATA_TYPE , COUNT(*) AS RECORDS_MISSING
    FROM AFTTAB_DEDUP AS A
    RIGHT JOIN DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T AS F 
    ON A.URNO = F.URNO AND A.HOPO = F.airport
    WHERE hopo = 'DWC' 
    AND FTYP = 'O' 
    AND F.URNO is null 
    AND A.FTYP <> 'F'
    AND ((ADID = 'A' AND STOA >= '2024-01-01' AND STOA < '2025-06-06' AND AIBT IS NOT NULL) OR (ADID IN ('B','D') AND STOD >= '2024-01-01' AND STOD < '2025-06-06' AND AOBT IS NOT NULL))
    and rdel is null
),
-- CAPA
modl as
 
(
    select a.urno,a.scheduled_time_utc,a.flight_number,a.aircraft_registration, a.seat_count, total_passengers
    from DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_T a 
),capa as
 
(
    select * from DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.CAPA.CAPA_SEAT_LOOKUP 
    qualify row_number() over (partition by ac_reg order by cast(concat('01-', substr(month,0,3),'-', concat('20',right(month,2))) as date)) = 1
), fm_dup
as
(
    select "URNO", "Airport", count(*) records_count
    from dtp_datamart.flight.flight_movement_f
    group by 1,2
    having count(*) > 1
), 
-- Duplcation Check FL
fl_dup
as
(
    select urno, airport, count(*) records_count
    from dtp_semantic.flight_load.flight_load_t
    group by 1,2
    having count(*) > 1
), 
-- Duplcation Check FL
fe_dup
as
(
    select urno, airport, count(*) records_count
    from dtp_semantic.flight_events.flight_events_t
    group by 1,2
    having count(*) > 1
), check_stand_mismatch AS (
    WITH MAX_LSTU AS (
      SELECT URNO, MAX(LSTU) AS MAX_LSTU
      FROM dubaiairports_dlhprod_dtp_staging_share.odmp_dwc_dbo.afttab
      GROUP BY URNO
    ),
    AFTTAB_DEDUP AS (
      SELECT A.*
      FROM dubaiairports_dlhprod_dtp_staging_share.odmp_dxb_cdc_dbo.afttab A
      INNER JOIN MAX_LSTU M
        ON A.URNO = M.URNO
       AND A.LSTU = M.MAX_LSTU
    )
    SELECT
      'Stand Mismatch'      AS test_type,
      COUNT(*)              AS records_count,
      CASE WHEN COUNT(*) = 0 THEN 'PASSED' ELSE 'FAILED' END AS test_status,
      CURRENT_TIMESTAMP     AS execution_time
    FROM AFTTAB_DEDUP A
    LEFT JOIN dtp_semantic.flight_load.flight_load_t F
      ON A.URNO   = F.URNO
     AND A.HOPO   = F.airport
    WHERE A.HOPO          = 'DWC'
      AND A.FTYP          = 'O'
      AND A.RDEL IS NULL
      AND (
           (A.ADID = 'A'
             AND A.STOA >= '2024-01-01'
             AND A.STOA <  '2025-06-06'
             AND A.PSTA IS NOT NULL)
        OR (A.ADID = 'D'
             AND A.STOD >= '2024-01-01'
             AND A.STOD <  '2025-06-06'
             AND A.PSTD IS NOT NULL)
      )
      AND F.stand NOT LIKE A.PSTA
  ),
  ---EK Comparision Check with source
  ek_data_load as
  (
  select *
from  DTP_DATAMART.FLIGHT.Flight_Load_F f 
join DTP_DATAMART.FLIGHT.Flight_Movement_F fm 
on FM."Flight_Movement_SK" = F.Flight_Movement_SK
left join dtp_staging.odmp.ek_flight_pax_data ek on 
TO_CHAR(DATEADD(hour, -4, CAST(ek.date_time AS TIMESTAMP_NTZ)),'DD/MM/YYYY HH24')
  || ' '
  || REGEXP_SUBSTR(ek.flight_number, '^[A-Za-z]+')
  || ' '
  || NULLIF(LTRIM(REGEXP_SUBSTR(ek.flight_number, '[0-9]+'),'0'), '')
= 
TO_CHAR(CAST(fm."Flight_Scheduled_Time" AS TIMESTAMP_NTZ),'DD/MM/YYYY HH24')
  || ' '
  || REGEXP_SUBSTR(fm."Flight_Number", '^[A-Za-z]+')
  || ' '
  || NULLIF(LTRIM(REGEXP_SUBSTR(fm."Flight_Number", '[0-9]+'),'0'), '')
WHERE
  COALESCE(ek.j_total,   -999) <> COALESCE(ek_business_total_passengers,-999)
  OR COALESCE(ek.f_total,   -999) <> COALESCE(ek_first_total_passengers, -999)
  OR COALESCE(ek.w_total,   -999) <> COALESCE(ek_premium_total_passengers,-999)
  OR COALESCE(ek.y_total,   -999) <> COALESCE(ek_economy_total_passengers,-999)
  OR COALESCE(ek.total_pax, -999) <> COALESCE(ek_total_passengers, -999)
  OR COALESCE(ek.Direct_Pax, -999) <> COALESCE(ek_direct_passengers,-999)
  OR COALESCE(ek.transfer_pax, -999) <> COALESCE(ek_transfer_passengers,  -999)
  OR COALESCE(ek.f_connecting, -999) <> COALESCE(ek_first_transfer_passengers,-999)
  OR COALESCE(ek.j_connecting, -999) <> COALESCE(ek_business_transfer_passengers,-999)
  OR COALESCE(ek.w_connecting, -999) <> COALESCE(ek_premium_transfer_passengers,-999)
  OR COALESCE(ek.y_connecting, -999) <> COALESCE(ek_economy_transfer_passengers,-999)
  OR COALESCE(ek.f_local,-999) <> COALESCE(ek_first_direct_pax,     -999)
  OR COALESCE(ek.j_local,-999) <> COALESCE(ek_busines_direct_pax,   -999)
  OR COALESCE(ek.y_local,-999) <> COALESCE(ek_economy_direct_pax,  -999)
  OR COALESCE(ek.w_local,-999) <> COALESCE(ek_premium_direct_pax,  -999)
  OR COALESCE(ek.total_capacity,  -999) <> COALESCE(ek_seats,-999)
  OR COALESCE(ek.F_Capacity,      -999) <> COALESCE(ek_first_seats, -999)
  OR COALESCE(ek.J_Capacity,      -999) <> COALESCE(ek_business_seats,-999)
  OR COALESCE(ek.Y_Capacity,      -999) <> COALESCE(ek_economy_seats, -999)
  OR COALESCE(ek.W_Capacity,      -999) <> COALESCE(ek_premium_seats, -999)
  ),
  ---FZ comparision check with source
  fz_data_load as 
  (
  select *
from  DTP_DATAMART.FLIGHT.Flight_Load_F f 
join DTP_DATAMART.FLIGHT.Flight_Movement_F fm 
on FM."Flight_Movement_SK" = F.Flight_Movement_SK
left join dtp_staging.odmp.fz_flight_pax_data fz 
on REGEXP_REPLACE(concat('FZ', ' ', fz.flight_number),'^(\\S+) 0*([0-9]+).*','\\1 \\2') = 
        REGEXP_REPLACE(fm."Flight_Number",'^(\\S+) 0*([0-9]+).*','\\1 \\2')
        and left(fz.date_time,13) = left(fm."Flight_Scheduled_Time", 13) and left(fm."Flight_Number", 2) = 'FZ'   
 
where COALESCE(fz.j_total,-999) <> COALESCE(fz_business_total_passengers, -999)
  OR COALESCE(fz.y_total,-999) <> COALESCE(fz_economy_total_passengers, -999)
  OR COALESCE(fz.total_pax,-999) <> COALESCE(fz_total_passengers,-999)
  OR COALESCE(fz.j_connecting,-999) <> COALESCE(fz_business_transfer_passengers, -999)
  OR COALESCE(fz.y_connecting,-999) <> COALESCE(fz_economy_transfer_passengers, -999)
  OR COALESCE(fz.transfer_pax,   -999) <> COALESCE(fz_transfer_passengers,-999)
  OR COALESCE(fz.Direct_Pax,     -999) <> COALESCE(fz_Direct_Pax, -999)
  OR COALESCE(fz.j_local,        -999) <> COALESCE(fz_busines_direct_pax,-999)
  OR COALESCE(fz.y_local,        -999) <> COALESCE(fz_economy_direct_pax,-999)
  OR COALESCE(fz.total_capacity,  -999) <> COALESCE(fz_seats,         -999)
  OR COALESCE(fz.J_Capacity,      -999) <> COALESCE(fz_business_Seats,-999)
  OR COALESCE(fz.Y_Capacity,      -999) <> COALESCE(fz_economy_seats, -999)
  ),
  --Business logic Check for seat numbers
  bus_seats_check as (
    SELECT t.urno, scheduled_time_utc, actual_time_utc, t.airport, t.airline_group, t.seat_count, seat_capacity, ek_seats, f.capa_seats, fz_seats, total_passengers,
CASE WHEN t.airline_group = 'OAL'
    AND seat_capacity >= coalesce(total_passengers, 0) THEN seat_capacity
  WHEN t.airline_group = 'OAL'
    AND f.capa_seats  >= coalesce(total_passengers, 0) THEN f.capa_seats
  WHEN t.airline_group = 'EK'
    AND ek_seats    >= coalesce(total_passengers, 0) THEN ek_seats
  WHEN t.airline_group = 'EK'
    AND seat_capacity >= coalesce(total_passengers, 0) THEN seat_capacity
  WHEN t.airline_group = 'EK'
    AND f.capa_seats  >= coalesce(total_passengers, 0) THEN f.capa_seats
  WHEN t.airline_group = 'FZ'
    AND fz_seats    >= coalesce(total_passengers, 0) THEN fz_seats
  WHEN t.airline_group = 'FZ'
    AND seat_capacity >= coalesce(total_passengers, 0) THEN seat_capacity
  WHEN t.airline_group = 'FZ'
    AND f.capa_seats  >= coalesce(total_passengers, 0) THEN f.capa_seats
  ELSE 0
END AS seat_count_check 
from DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_T t
join DTP_DATAMART.FLIGHT.Flight_Movement_F fm 
on fm.urno = t.urno and t.airport= fm."Airport"
join DTP_DATAMART.FLIGHT.Flight_Load_F f 
on FM."Flight_Movement_SK" = F.Flight_Movement_SK
where coalesce(seat_count,0) <> coalesce(seat_count_check,0)
  ),
  ---Business logic check for transfer numbers
  bus_transfer_pax_logic_check as 
  (
  SELECT t.urno, t.airport, t.transfer_passengers,
--- Business logic for transfer passengers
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
  END as transfer_passengers_check
 
from DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_T t
join DTP_DATAMART.FLIGHT.Flight_Movement_F fm 
on fm.urno = t.urno and t.airport= fm."Airport"
join DTP_DATAMART.FLIGHT.Flight_Load_F F on FM."Flight_Movement_SK" = F.Flight_Movement_SK
where coalesce(transfer_passengers,0) <> coalesce(transfer_passengers_check,0)
  ),
----Business logic for Gates - Flight Load
gates_dxb_fl as
  (
  --- Null gates ---- DXB ----------------
select f.urno, f.airport, f.flight_direction, f.departure_gate, a.gtd1 
from DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_T f
left join DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.AFTTAB a 
on f.urno = a.urno
where f.airport = 'DXB' and flight_direction ='D' and coalesce(departure_gate,'') <> coalesce(gtd1 ,'')
),
---- Null gates ---- DWC ----------------
 aftaab_cte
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
                       where rdel is null and _FIVETRAN_DELETED = 'FALSE'
               ) AS afttab
            WHERE
               rn = 1
    ),
gates_dwc_fl as (
select f.urno, f.airport, f.flight_direction, f.departure_gate, a.gtd1 
from DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_T f
left join aftaab_cte a 
on f.urno = a.urno
where f.airport = 'DWC' and flight_direction ='D' and coalesce(departure_gate,'') <> coalesce(gtd1 ,'')
),
---Business logic for Gates - Flight Events
 gates_dxb_fe as
(
  --- Null gates ---- DXB ----------------
select f.urno, f.airport, f.flight_direction, f.departure_gate, a.gtd1 
from DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T f
left join DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.AFTTAB a 
on f.urno = a.urno
where f.airport = 'DXB' and flight_direction ='D' and coalesce(departure_gate,'') <> coalesce(gtd1 ,'') and a._fivetran_deleted = 'FALSE'
),
----Null gates ----- DWC --------
gates_dwc_fe as (
select f.urno, f.airport, f.flight_direction, f.departure_gate, a.gtd1 
from DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T f
left join aftaab_cte a 
on f.urno = a.urno
where f.airport = 'DWC' and flight_direction ='D' and coalesce(departure_gate,'') <> coalesce(gtd1 ,'') 
),
---Business logic for Stands - Flight Events
stand_dxb_fe as
(
---- Null stands ----- DXB ----------------
select a.urno, flight_direction, operational_status, f.stand as stand_product, a.PSTA, a.PSTD
from DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T f
left join DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.AFTTAB a 
on f.urno = a.urno
where f.airport = 'DXB'
and ((flight_direction = 'A' and coalesce(stand,'') <> coalesce(PSTA,'')) or (flight_direction = 'D' and coalesce(stand,'') <> coalesce(PSTD,''))) and a._fivetran_deleted = 'FALSE'
),
stand_dwc_fe as(
---- Null stands ----- DWC ---------------- 
select  a.urno, flight_direction, operational_status, f.stand as stand_product, a.PSTA, a.PSTD
from DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T f
left join aftaab_cte a 
on f.urno = a.urno
where f.airport = 'DWC'
and ((flight_direction = 'A' and coalesce(stand,'') <> coalesce(PSTA,'')) or (flight_direction = 'D' and coalesce(stand,'') <> coalesce(PSTD,''))) 
and BLOCK_SCHEDULE_TIME_UTC >='2022-06-01' and PSTD not in ('S343','S343','S343') and PSTA not in ('S343','S343','S343') 
),
--Business logic check for stands - Flight Load
stand_dxb_fl as 
(
---- Null stands ----- DXB ----------------
select a.urno, flight_direction, operational_status, f.stand as stand_product, a.PSTA, a.PSTD
from DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_T f
left join DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.AFTTAB a 
on f.urno = a.urno
where f.airport = 'DXB'
and ((flight_direction = 'A' and coalesce(stand,'') <> coalesce(PSTA,'')) or (flight_direction = 'D' and coalesce(stand,'') <> coalesce(PSTD,''))) and a._fivetran_deleted = 'FALSE'
),
---- Null stands ----- DWC ----------------
stand_dwc_fl as (
select  a.urno, flight_direction, operational_status, f.stand as stand_product, a.PSTA, a.PSTD
from DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_T f
left join aftaab_cte a 
on f.urno = a.urno
where f.airport = 'DWC'
and ((flight_direction = 'A' and coalesce(stand,'') <> coalesce(PSTA,'')) or (flight_direction = 'D' and coalesce(stand,'') <> coalesce(PSTD,''))) 
and scheduled_time_utc >='2024-01-01' and PSTD not in ('S343','S343','S343') and PSTA not in ('S343','S343','S343')
),
--Business Logic Check for scheduled and actual timestamps
bus_timestamp_logic_check_dxb as
(
select fl.airport, fl.urno, fl.flight_direction, fl.scheduled_time_utc, fl.actual_time_utc
from DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_T fl
left join DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.AFTTAB a
on fl.urno = a.urno 
where airport = 'DXB'
and 
(
(fl.flight_direction='A' 
and (coalesce(fl.scheduled_time_utc,TIMESTAMP '1970-01-01 00:00:00') <> coalesce(a.sibt,TIMESTAMP '1970-01-01 00:00:00') or coalesce(fl.actual_time_utc,TIMESTAMP '1970-01-01 00:00:00') <> coalesce(a.aibt,TIMESTAMP '1970-01-01 00:00:00')))
or
(fl.flight_direction='D' 
and (coalesce(fl.scheduled_time_utc,TIMESTAMP '1970-01-01 00:00:00') <> coalesce(a.sobt,TIMESTAMP '1970-01-01 00:00:00') or coalesce(fl.actual_time_utc,TIMESTAMP '1970-01-01 00:00:00') <> coalesce(a.aobt,TIMESTAMP '1970-01-01 00:00:00')))
) and a._fivetran_deleted = 'FALSE'
),
bus_timestamp_logic_check_dwc as (
-- for DWC
select fl.airport, fl.urno, fl.flight_direction, fl.scheduled_time_utc, fl.actual_time_utc
from DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_T fl
left join aftaab_cte a
on fl.urno = a.urno 
where airport = 'DWC'
and 
(
(fl.flight_direction='A' 
and (coalesce(fl.scheduled_time_utc,TIMESTAMP '1970-01-01 00:00:00') <> coalesce(a.stoa,TIMESTAMP '1970-01-01 00:00:00') or coalesce(fl.actual_time_utc,TIMESTAMP '1970-01-01 00:00:00') <> coalesce(a.aibt,TIMESTAMP '1970-01-01 00:00:00')))
or
(fl.flight_direction='D' 
and (coalesce(fl.scheduled_time_utc,TIMESTAMP '1970-01-01 00:00:00') <> coalesce(a.stod,TIMESTAMP '1970-01-01 00:00:00') or coalesce(fl.actual_time_utc,TIMESTAMP '1970-01-01 00:00:00') <> coalesce(a.aobt,TIMESTAMP '1970-01-01 00:00:00')))
) and a._fivetran_deleted = 'FALSE'
),
--- for DXB data after July 22 - Arrivals - Output needs to be null
PTM_arrivals as (
SELECT UPXL, SUM(TRNF_PTM) as first_class_ptm, SUM(TRNE_PTM) as economy_class_ptm,  SUM(TRNB_PTM) as business_class_ptm, 
coalesce(first_class_ptm,0) + coalesce(economy_class_ptm,0) + coalesce(business_class_ptm,0) as total_ptm
FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_DBO.CNXTAB
where _FIVETRAN_DELETED = 'FALSE' and (ORGN = 'DXB' or DESN = 'DXB')
GROUP BY 1
),
ptm_arrivals_check as (
select m.urno, m.scheduled_in_block_time_sibt, p.*, f.ptm_business_transfer_pax, f.ptm_first_transfer_pax, f.ptm_economy_transfer_pax, f.passengers_transfer_ptm
FROM DTP_DATAMART.FLIGHT.FLIGHT_LOAD_F f
left join DTP_DATAMART.FLIGHT.FLIGHT_MOVEMENT_F m
on m."Flight_Movement_SK" = f."FLIGHT_MOVEMENT_SK"
left join PTM_arrivals p
on m.urno = p.upxl 
where m."Airport" = 'DXB' and m."Movement_Type"='A' and m.scheduled_in_block_time_sibt >='2022-06-01'
and (
coalesce(total_ptm,0) <> coalesce(PASSENGERS_TRANSFER_PTM,0)
and coalesce(FIRST_CLASS_PTM,0) <> coalesce(PTM_FIRST_TRANSFER_PAX,0)
and coalesce(BUSINESS_CLASS_PTM,0) <> coalesce(PTM_BUSINESS_TRANSFER_PAX,0)
and coalesce(ECONOMY_CLASS_PTM,0) <> coalesce(PTM_ECONOMY_TRANSFER_PAX,0)
) ), 
--- for DXB data after July 22 - Departures
 PTM_departures as (
SELECT UCNX, SUM(TRNF_PTM) as first_class_ptm, SUM(TRNE_PTM) as economy_class_ptm,  SUM(TRNB_PTM) as business_class_ptm, 
coalesce(first_class_ptm,0) + coalesce(economy_class_ptm,0) + coalesce(business_class_ptm,0) as total_ptm
FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_DBO.CNXTAB
where _FIVETRAN_DELETED = 'FALSE' and (ORGN = 'DXB' or DESN = 'DXB')
GROUP BY 1
),
ptm_departures_check as (
select m.urno, m.scheduled_in_block_time_sibt, p.*, f.ptm_business_transfer_pax, f.ptm_first_transfer_pax, f.ptm_economy_transfer_pax, f.passengers_transfer_ptm
FROM DTP_DATAMART.FLIGHT.FLIGHT_LOAD_F f
left join DTP_DATAMART.FLIGHT.FLIGHT_MOVEMENT_F m
on m."Flight_Movement_SK" = f."FLIGHT_MOVEMENT_SK"
left join PTM_departures p
on m.urno = p.ucnx
where m."Airport" = 'DXB' and m."Movement_Type"='D' and m.scheduled_off_block_time_sobt >='2022-07-01'
and (
coalesce(total_ptm,0) <> coalesce(PASSENGERS_TRANSFER_PTM,0)
and coalesce(FIRST_CLASS_PTM,0) <> coalesce(PTM_FIRST_TRANSFER_PAX,0)
and coalesce(BUSINESS_CLASS_PTM,0) <> coalesce(PTM_BUSINESS_TRANSFER_PAX,0)
and coalesce(ECONOMY_CLASS_PTM,0) <> coalesce(PTM_ECONOMY_TRANSFER_PAX,0)
)),
--completeness check for seat numbers it is either >= total passengers or 0
seat_pax_check as (
SELECT *
FROM DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_T f
where coalesce(seat_count,0) < coalesce(total_passengers,0) and total_passengers <> 0 
),
 econ_pax_LDM AS
    (
        SELECT FLNU, hopo, MAX(VALU) AS econ_passengers_ldm
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.LOATAB
        WHERE DSSN = 'LDM' AND type = 'PAX' AND STYP = 'E' AND TRIM(SSTP) = '' and (TRIM(APC3) IS null or trim(APC3) = '') and _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
    econ_pax_PSC AS
    (
        SELECT FLNU, hopo,
        (SUM(CASE 
            WHEN TRIM(TYPE) = 'PSC' AND TRIM(STYP) = 'E' AND TRIM(SSTP) = 'T' AND TRIM(SSST)  = '1'
            THEN VALU 
            ELSE 0  
        END)
        +
        SUM(CASE 
            WHEN TRIM(TYPE) = 'PSC' AND TRIM(STYP) = 'E' AND TRIM(SSTP) = 'T' AND TRIM(SSST) = '2'
            THEN VALU 
            ELSE 0  
        END)
        +
        SUM(CASE 
            WHEN TRIM(TYPE) = 'PSC' AND TRIM(STYP) = 'E' AND TRIM(SSST) = '' 
            THEN VALU 
            ELSE 0 
        END)) AS econ_passengers_PSC
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.LOATAB
        where _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
    econ_pax_USR AS
    (
        SELECT FLNU, hopo,
        SUM(CASE 
            WHEN DSSN = 'USR' AND TYPE = 'PAX' AND STYP = 'E' 
            THEN VALU 
            ELSE 0 
        END) AS econ_passengers_USR
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.LOATAB
        where  _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
    econ_pax_LDM_DWC AS
    (
        SELECT FLNU, hopo, MAX(VALU) AS econ_passengers_ldm
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DWC_DBO.LOATAB
        WHERE DSSN = 'LDM' AND type = 'PAX' AND STYP = 'E' AND TRIM(SSTP) = '' and (TRIM(APC3) IS null or trim(APC3) = '') and _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
    econ_pax_PSC_DWC AS
    (
        SELECT FLNU, hopo,
        (SUM(CASE 
            WHEN TRIM(TYPE) = 'PSC' AND TRIM(STYP) = 'E' AND TRIM(SSTP) = 'T' AND TRIM(SSST) IN ('1','2')
            THEN VALU 
            ELSE 0 
        END)
        +
        SUM(CASE 
            WHEN TRIM(TYPE) = 'PSC' AND TRIM(STYP) = 'E' AND TRIM(SSST) = '' 
            THEN VALU 
            ELSE 0 
        END)) AS econ_passengers_PSC
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DWC_DBO.LOATAB
        where _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
    econ_pax_USR_DWC AS
    (
        SELECT FLNU, hopo,
        SUM(CASE 
            WHEN DSSN = 'USR' AND TYPE = 'PAX' AND STYP = 'E' 
            THEN VALU 
            ELSE 0 
        END) AS econ_passengers_USR
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DWC_DBO.LOATAB
        where  _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
econ_pax as (           
SELECT f.urno,economy_class_total_passengers , ELDM.econ_passengers_ldm , EPSC.econ_passengers_PSC ,EUSR.econ_passengers_USR
FROM dtp_semantic.flight_load.flight_load_t as F
LEFT JOIN econ_pax_LDM ELDM ON F.URNO = ELDM.FLNU
LEFT JOIN econ_pax_PSC EPSC ON F.URNO = EPSC.FLNU
LEFT JOIN econ_pax_USR EUSR ON F.URNO = EUSR.FLNU
WHERE F.airline_group = 'OAL' 
AND F.airport = 'DXB'
AND (
    CAST(F.economy_class_total_passengers AS INT) <> CAST(ELDM.econ_passengers_ldm AS INT)
    AND CAST(F.economy_class_total_passengers AS INT) <> CAST(EPSC.econ_passengers_PSC AS INT)
    AND CAST(F.economy_class_total_passengers AS INT) <> CAST(EUSR.econ_passengers_USR AS INT)
    )
UNION
SELECT f.urno,economy_class_total_passengers , ELDM.econ_passengers_ldm , EPSC.econ_passengers_PSC ,EUSR.econ_passengers_USR
FROM  dtp_semantic.flight_load.flight_load_t as F
LEFT JOIN ECON_PAX_LDM_DWC ELDM ON F.URNO = ELDM.FLNU
LEFT JOIN ECON_PAX_PSC_DWC EPSC ON F.URNO = EPSC.FLNU
LEFT JOIN ECON_PAX_USR_DWC EUSR ON F.URNO = EUSR.FLNU
WHERE F.airline_group = 'OAL' 
AND F.airport = 'DWC'
AND (
    CAST(F.economy_class_total_passengers AS INT) <> CAST(ELDM.econ_passengers_ldm AS INT)
    AND CAST(F.economy_class_total_passengers AS INT) <> CAST(EPSC.econ_passengers_PSC AS INT)
    AND CAST(F.economy_class_total_passengers AS INT) <> CAST(EUSR.econ_passengers_USR AS INT)
    )
),
    BUS_pax_LDM AS
    (
        SELECT FLNU, hopo, MAX(VALU) AS bus_passengers_ldm
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.LOATAB
        WHERE DSSN = 'LDM' AND type = 'PAX' AND STYP = 'B' AND TRIM(SSTP) = '' and (TRIM(APC3) IS null or trim(APC3) = '') and _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
    BUS_pax_PSC AS
    (
        SELECT FLNU, hopo,
        (SUM(CASE 
            WHEN TRIM(TYPE) = 'PSC' AND TRIM(STYP) = 'B' AND TRIM(SSTP) = 'T' AND TRIM(SSST) IN ('1','2')
            THEN VALU 
            ELSE 0 
        END)
        +
        SUM(CASE 
            WHEN TRIM(TYPE) = 'PSC' AND TRIM(STYP) = 'B' AND TRIM(SSST) = '' 
            THEN VALU 
            ELSE 0 
        END)) AS bus_passengers_PSC
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.LOATAB
        where  _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
    BUS_pax_USR AS
    (
        SELECT FLNU, hopo,
        SUM(CASE 
            WHEN DSSN = 'USR' AND TYPE = 'PAX' AND STYP = 'B' 
            THEN VALU 
            ELSE 0 
        END) AS bus_passengers_USR
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.LOATAB
        where _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
    BUS_pax_LDM_DWC AS
    (
        SELECT FLNU, hopo, MAX(VALU) AS bus_passengers_ldm
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DWC_DBO.LOATAB
        WHERE DSSN = 'LDM' AND type = 'PAX' AND STYP = 'B' AND TRIM(SSTP) = '' and (TRIM(APC3) IS null or trim(APC3) = '') and _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
    BUS_pax_PSC_DWC AS
    (
        SELECT FLNU, hopo,
        (SUM(CASE 
            WHEN TRIM(TYPE) = 'PSC' AND TRIM(STYP) = 'B' AND TRIM(SSTP) = 'T' AND TRIM(SSST) IN ('1','2')
            THEN VALU 
            ELSE 0 
        END)
        +
        SUM(CASE 
            WHEN TRIM(TYPE) = 'PSC' AND TRIM(STYP) = 'B' AND TRIM(SSST) = '' 
            THEN VALU 
            ELSE 0 
        END)) AS bus_passengers_PSC
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DWC_DBO.LOATAB
        where _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
    BUS_pax_USR_DWC AS
    (
        SELECT FLNU, hopo,
        SUM(CASE 
            WHEN DSSN = 'USR' AND TYPE = 'PAX' AND STYP = 'B' 
            THEN VALU 
            ELSE 0 
        END) AS bus_passengers_USR
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DWC_DBO.LOATAB
        where _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
bus_pax as (
SELECT f.business_class_total_passengers , ELDM.bus_passengers_ldm , EPSC.bus_passengers_PSC , EUSR.bus_passengers_USR
FROM dtp_semantic.flight_load.flight_load_t as F
LEFT JOIN BUS_pax_LDM ELDM ON F.airport = ELDM.hopo AND F.URNO = ELDM.FLNU
LEFT JOIN BUS_pax_PSC EPSC ON F.airport = EPSC.hopo AND F.URNO = EPSC.FLNU
LEFT JOIN BUS_pax_USR EUSR ON F.airport = EUSR.hopo AND F.URNO = EUSR.FLNU
WHERE F.airline_group = 'OAL' 
AND F.airport = 'DXB'
AND (
    CAST(F.BUSINESS_CLASS_TOTAL_PASSENGERS AS INT) <> CAST(ELDM.bus_passengers_ldm AS INT)
    AND CAST(F.BUSINESS_CLASS_TOTAL_PASSENGERS AS INT) <> CAST(EPSC.bus_passengers_PSC AS INT)
    AND CAST(F.BUSINESS_CLASS_TOTAL_PASSENGERS AS INT) <> CAST(EUSR.bus_passengers_USR AS INT)
    )
    
UNION

SELECT f.business_class_total_passengers , ELDM.bus_passengers_ldm , EPSC.bus_passengers_PSC , EUSR.bus_passengers_USR 
FROM  dtp_semantic.flight_load.flight_load_t as F
LEFT JOIN BUS_PAX_LDM_DWC ELDM ON F.URNO = ELDM.FLNU
LEFT JOIN BUS_PAX_PSC_DWC EPSC ON F.URNO = EPSC.FLNU
LEFT JOIN BUS_pax_USR_DWC EUSR ON F.URNO = EUSR.FLNU
WHERE F.airline_group = 'OAL' 
AND F.airport = 'DWC'
AND (
    CAST(F.BUSINESS_CLASS_TOTAL_PASSENGERS AS INT) <> CAST(ELDM.bus_passengers_ldm AS INT)
    AND CAST(F.BUSINESS_CLASS_TOTAL_PASSENGERS AS INT) <> CAST(EPSC.bus_passengers_PSC AS INT)
    AND CAST(F.BUSINESS_CLASS_TOTAL_PASSENGERS AS INT) <> CAST(EUSR.bus_passengers_USR AS INT)
    )
),
    first_pax_LDM AS
    (
        SELECT FLNU, hopo, MAX(VALU) AS first_class_passengers_ldm
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.LOATAB
        WHERE DSSN = 'LDM' AND type = 'PAX' AND STYP = 'F' AND TRIM(SSTP) = '' and (TRIM(APC3) IS null or trim(APC3) = '') and _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
    first_pax_PSC AS
    (
        SELECT FLNU, hopo,
        (SUM(CASE 
            WHEN TRIM(TYPE) = 'PSC' AND TRIM(STYP) = 'F' AND TRIM(SSTP) = 'T' AND TRIM(SSST) IN ('1','2')
            THEN VALU 
            ELSE 0 
        END)
        +
        SUM(CASE 
            WHEN TRIM(TYPE) = 'PSC' AND TRIM(STYP) = 'F' AND TRIM(SSST) = '' 
            THEN VALU 
            ELSE 0 
        END)) AS first_class_passengers_PSC
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.LOATAB
        where _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
    first_pax_USR AS
    (
        SELECT FLNU, hopo,
        SUM(CASE 
            WHEN DSSN = 'USR' AND TYPE = 'PAX' AND STYP = 'F' 
            THEN VALU 
            ELSE 0 
        END) AS first_class_passengers_USR
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.LOATAB
        where _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
     first_pax_LDM_DWC AS
    (
        SELECT FLNU, hopo, MAX(VALU) AS first_class_passengers_ldm
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DWC_DBO.LOATAB
        WHERE DSSN = 'LDM' AND type = 'PAX' AND STYP = 'F' AND TRIM(SSTP) = '' and (TRIM(APC3) IS null or trim(APC3) = '') and _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
    first_pax_PSC_DWC AS
    (
        SELECT FLNU, hopo,
        (SUM(CASE 
            WHEN TRIM(TYPE) = 'PSC' AND TRIM(STYP) = 'F' AND TRIM(SSTP) = 'T' AND TRIM(SSST) IN ('1','2')
            THEN VALU 
            ELSE 0 
        END)
        +
        SUM(CASE 
            WHEN TRIM(TYPE) = 'PSC' AND TRIM(STYP) = 'F' AND TRIM(SSST) = '' 
            THEN VALU 
            ELSE 0 
        END)) AS first_class_passengers_PSC
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DWC_DBO.LOATAB
        WHERE _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
    first_pax_USR_DWC AS
    (
        SELECT FLNU, hopo,
        SUM(CASE 
            WHEN DSSN = 'USR' AND TYPE = 'PAX' AND STYP = 'F' 
            THEN VALU 
            ELSE 0 
        END) AS first_class_passengers_USR
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DWC_DBO.LOATAB
        where _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
first_class_pax as (
SELECT f.first_class_total_passengers , ELDM.first_class_passengers_ldm , EPSC.first_class_passengers_PSC , EUSR.first_class_passengers_USR
FROM dtp_semantic.flight_load.flight_load_t as F
LEFT JOIN first_pax_LDM ELDM ON F.airport = ELDM.hopo AND F.URNO = ELDM.FLNU
LEFT JOIN first_pax_PSC EPSC ON F.airport = EPSC.hopo AND F.URNO = EPSC.FLNU
LEFT JOIN first_pax_USR EUSR ON F.airport = EUSR.hopo AND F.URNO = EUSR.FLNU
WHERE F.airline_group = 'OAL' 
AND F.URNO IS NOT NULL 
AND F.airport = 'DXB'
AND (
    CAST(F.first_class_total_passengers AS INT) <> CAST(ELDM.first_class_passengers_ldm AS INT)
    AND CAST(F.first_class_total_passengers AS INT) <> CAST(EPSC.first_class_passengers_PSC AS INT)
    AND CAST(F.first_class_total_passengers AS INT) <> CAST(EUSR.first_class_passengers_USR AS INT)
    ) 
UNION
SELECT f.first_class_total_passengers , ELDM.first_class_passengers_ldm , EPSC.first_class_passengers_PSC , EUSR.first_class_passengers_USR
FROM  dtp_semantic.flight_load.flight_load_t as F
LEFT JOIN first_PAX_LDM_DWC ELDM ON F.airport = ELDM.hopo AND F.URNO = ELDM.FLNU
LEFT JOIN first_PAX_PSC_DWC EPSC ON F.airport = EPSC.hopo AND F.URNO = EPSC.FLNU
LEFT JOIN first_PAX_USR_DWC EUSR ON F.airport = EUSR.hopo AND F.URNO = EUSR.FLNU
WHERE F.airport = 'OAL' 
AND F.URNO IS NOT NULL 
AND F.airport = 'DWC'
AND (
    CAST(F.first_class_total_passengers AS INT) <> CAST(ELDM.first_class_passengers_ldm AS INT)
    AND CAST(F.first_class_total_passengers AS INT) <> CAST(EPSC.first_class_passengers_PSC AS INT)
    AND CAST(F.first_class_total_passengers AS INT) <> CAST(EUSR.first_class_passengers_USR AS INT)
    )
),
    total_pax_LDM AS
    (
        SELECT FLNU, hopo, MAX(VALU) AS total_passengers_ldm
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.LOATAB
        WHERE DSSN = 'LDM' AND TYPE = 'PAX' AND STYP = 'T' AND TRIM(SSTP) = '' and (TRIM(APC3) IS null or trim(APC3) = '') and _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo 
    ),
    total_pax_PSC AS
    (
        SELECT FLNU, hopo,
        (SUM(CASE 
            WHEN TRIM(TYPE) = 'PSC' AND TRIM(STYP) = 'S' AND TRIM(SSTP) = 'T' AND TRIM(SSST) IN ('1','2')
            THEN VALU 
            ELSE 0 
        END)
        +
        SUM(CASE 
            WHEN TRIM(TYPE) = 'PSC' AND TRIM(STYP) = 'S' AND TRIM(SSST) = '' 
            THEN VALU 
            ELSE 0 
        END)) AS total_passengers_PSC
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.LOATAB
        where _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
    total_pax_USR AS
    (
        SELECT FLNU, hopo,
        SUM(CASE 
            WHEN DSSN = 'USR' AND TYPE = 'PAX' AND STYP = 'T' 
            THEN VALU 
            ELSE 0 
        END) AS total_passengers_USR
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.LOATAB
        where _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
    TOTAL_pax_LDM_DWC AS
    (
        SELECT FLNU, hopo, MAX(VALU) AS total_passengers_ldm
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DWC_DBO.LOATAB
        WHERE DSSN = 'LDM' AND TYPE = 'PAX' AND STYP = 'T' AND TRIM(SSTP) = '' and (TRIM(APC3) IS null or trim(APC3) = '') and _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
        
    ),
    total_pax_PSC_DWC AS
    (
        SELECT FLNU, hopo,
        (SUM(CASE 
            WHEN TRIM(TYPE) = 'PSC' AND TRIM(STYP) = 'S' AND TRIM(SSTP) = 'T' AND TRIM(SSST) IN ('1','2')
            THEN VALU 
            ELSE 0 
        END)
        +
        SUM(CASE 
            WHEN TRIM(TYPE) = 'PSC' AND TRIM(STYP) = 'S' AND TRIM(SSST) = '' 
            THEN VALU 
            ELSE 0 
        END)) AS total_passengers_PSC
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DWC_DBO.LOATAB
        where _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
    TOTAL_pax_USR_DWC AS
    (
        SELECT FLNU, hopo,
        SUM(CASE 
            WHEN DSSN = 'USR' AND TYPE = 'PAX' AND STYP = 'T' 
            THEN VALU 
            ELSE 0 
        END) AS total_passengers_USR
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DWC_DBO.LOATAB
        where _FIVETRAN_DELETED = 'FALSE'
        GROUP BY FLNU, hopo
    ),
total_pax as (
SELECT 'DXB' AS DATA_TYPE , F.URNO,f.total_passengers
 , ELDM.total_passengers_ldm , EPSC.total_passengers_PSC ,EUSR.total_passengers_USR 
FROM dtp_semantic.flight_load.flight_load_t as F
LEFT JOIN TOTAL_PAX_LDM ELDM ON F.URNO = ELDM.FLNU
LEFT JOIN TOTAL_PAX_PSC EPSC ON F.URNO = EPSC.FLNU
LEFT JOIN total_pax_USR EUSR ON F.URNO = EUSR.FLNU
WHERE F.airline_group = 'OAL' 
AND F.airport = 'DXB'
AND (
    CAST(F.total_passengers AS INT) <> CAST(ELDM.total_passengers_ldm AS INT)
    and CAST(F.total_passengers AS INT) <> CAST(EPSC.total_passengers_PSC AS INT)
    and CAST(F.total_passengers AS INT) <> CAST(EUSR.total_passengers_USR AS INT)
    )
UNION
SELECT 'DWC' AS DATA_TYPE , F.URNO, f.total_passengers
 , ELDM_DWC.total_passengers_ldm , EPSC_DWC.total_passengers_PSC ,EUSR_DWC.total_passengers_USR 
FROM  dtp_semantic.flight_load.flight_load_t as F
LEFT JOIN TOTAL_PAX_LDM_DWC ELDM_DWC ON F.URNO = ELDM_DWC.FLNU
LEFT JOIN TOTAL_PAX_PSC_DWC EPSC_DWC ON F.URNO = EPSC_DWC.FLNU
LEFT JOIN TOTAL_PAX_USR_DWC EUSR_DWC ON F.URNO = EUSR_DWC.FLNU
WHERE F.airline_group = 'OAL' 
AND F.airport = 'DWC'
AND (
    CAST(F.total_passengers AS INT) <> CAST(ELDM_DWC.total_passengers_ldm AS INT)
    and CAST(F.total_passengers AS INT) <> CAST(EPSC_DWC.total_passengers_PSC AS INT)
    and CAST(F.total_passengers AS INT) <> CAST(EUSR_DWC.total_passengers_USR AS INT)
    )
),
cargo_weight AS (
        SELECT FLNU, HOPO, MAX(VALU) AS cargo_ldm
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.LOATAB a
        WHERE dssn ='LDM' and TYPE='LOA' and trim(coalesce(a.apc3,'')) = ''  and trim(a.STYP ) = 'C'  and trim(a.SSTP ) = ''
        GROUP BY FLNU, HOPO 
        ),
      cargo_weight_dwc AS (
        SELECT FLNU, HOPO, MAX(VALU) AS cargo_ldm
        FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DWC_DBO.LOATAB a
        WHERE dssn ='LDM' and TYPE='LOA' and trim(coalesce(a.apc3,'')) = ''  and trim(a.STYP ) = 'C'  and trim(a.SSTP ) = ''
        GROUP BY FLNU, HOPO 
        ),
cargo_weight_check as (
select f.urno , f.airport , f.cargo_weight , th.cargo_ldm 
from DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_T f
left join cargo_weight th on f.urno = th.flnu
where cargo_weight <> th.cargo_ldm and f.airport = 'DXB' and f.flight_nature in ('Cargo Scheduled', 'Cargo Extra', 'Cargo Charter') 
union
select f.urno , f.airport , f.cargo_weight , th.cargo_ldm 
from DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_T f
left join cargo_weight_dwc th on f.urno = th.flnu
where cargo_weight <> th.cargo_ldm and f.airport = 'DXB' and f.flight_nature in ('Cargo Scheduled', 'Cargo Extra', 'Cargo Charter') 
),
--Registration DXB DWC
aft_dxb as
(
    select a.urno,a.stoa,a.stod,a.regn,a.adid,a.hopo from  DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.afttab a
    left join DTP_STAGING.ODMP.MDM_SERVICE_TYPES b on a.styp=b.styp
    where  ((a.adid = 'A' and stoa >='2022-06-01' and stoa <'2025-06-01') or (a.adid = 'D' and stod >='2022-06-01' and stod <'2025-06-01'))
    and a.ftyp ='O'
),
modl_aircraft_regn as
(
    select a.urno, a.SCHEDULED_TIME_UTC, a.AIRCRAFT_REGISTRATION regn,a.flight_direction adid, a.airport hopo from  DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_T a
    where  (a.SCHEDULED_TIME_UTC >='2022-06-01' and a.SCHEDULED_TIME_UTC <'2025-06-01')  and a.OPERATIONAL_STATUS ='O'
),
MAX_LSTU AS (
    SELECT URNO, MAX(LSTU) AS MAX_LSTU
    FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DWC_DBO.AFTTAB a where ((a.adid = 'A' and stoa >='2022-06-01' and stoa <'2025-06-01') or (a.adid = 'D' and stod >='2022-06-01' and stod <'2025-06-01'))
    and a.ftyp ='O'
    GROUP BY URNO
),
AFT_dwc AS (
    select a.urno,a.stoa,a.stod,a.regn,a.adid,a.hopo
    FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DWC_DBO.AFTTAB A
    INNER JOIN MAX_LSTU M
        ON A.URNO = M.URNO
       AND A.LSTU = M.MAX_LSTU
   
),
aft_dxb_dwc as (
select * from aft_dxb
union
select * from aft_dwc
),
aircraft_regn_check as (
select m.hopo, a.regn as regn_afttab ,m.regn as regn_modl 
from modl_aircraft_regn m 
left join aft_dxb_dwc a on m.urno=a.urno and m.hopo=a.hopo
where a.regn <> m.regn
),
dxb_dwc_afttab_arrival_data as (
    select 
       distinct 'DXB' as airport, 
        a.urno, 
        b.snam,
        a.adid
    from DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.afttab a
    left join DTP_STAGING.ODMP.MDM_SERVICE_TYPES b 
        on a.styp = b.styp
    where 
        (
            (a.adid = 'A' and a.stoa >= '2022-06-01' and a.stoa < '2025-06-01') 
            or 
            (a.adid = 'D' and a.stod >= '2022-06-01' and a.stod < '2025-06-01')
        )
        and a.ftyp = 'O'
        and a.adid in ('A','D')
        and a.hopo = 'DXB'
    
    union all
    
    select distinct  
        'DWC' as airport, 
        a.urno, 
        b.snam,
        a.adid
    from (
select *, row_number() over (partition by urno order by lstu desc) as rnk from  DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DWC_DBO.AFTTAB a
where  (1=1) and a.hopo='DWC'
and ((stoa >='2022-06-01' and stoa <'2025-06-01' and adid='A')
 or (stod >='2022-06-01' and stod <'2025-06-01' and adid='D')
 )
) a
    left join DTP_STAGING.ODMP.MDM_SERVICE_TYPES b 
        on a.styp = b.styp
    where 
        rnk=1
        and a.ftyp = 'O'
        and a.adid in ('A','D')
        and a.hopo = 'DWC'
),
dxb_dwc_flightload_arrival_data as (
    select 
        a.airport as airport, 
        a.urno, 
        a.service_type,
        a.flight_direction as adid
    from DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_T a
    where 
        a.scheduled_time_utc >= '2022-06-01' and a.scheduled_time_utc < '2025-06-01'
        and a.operational_status = 'O'
        and a.flight_direction in ('A','D')
        and a.airport in ('DXB', 'DWC')
),
dxb_dwc_flightevents_arrival_data as (
    select 
        a.airport as airport, 
        a.urno, 
        a.service_type,
        a.flight_direction as adid
    from DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T a
    where 
        a.BLOCK_SCHEDULE_TIME_UTC >= '2025-01-01' and a.BLOCK_SCHEDULE_TIME_UTC < '2025-06-01'
        and a.operational_status = 'O'
        and a.flight_direction in ('A','D')
        and a.airport in ('DXB', 'DWC')
),
service_type_fl as (
select 
    a.airport, a.adid,
    'Service Type - FlightLoad Difference' as crit,
    count(*) as diff_count
from dxb_dwc_afttab_arrival_data a
left join dxb_dwc_flightload_arrival_data b 
    on a.urno = b.urno and a.airport = b.airport and a.adid = b.adid
where a.snam <> b.service_type
group by a.airport, a.adid
),
service_type_fe as (
select 
    a.airport, a.adid,
    'Service Type - FlightEvents Difference' as crit,
    count(*) as diff_count
from dxb_dwc_afttab_arrival_data a
left join dxb_dwc_flightevents_arrival_data b 
    on a.urno = b.urno and a.airport = b.airport and a.adid = b.adid
where a.snam <> b.service_type
group by a.airport, a.adid
order by airport, adid, crit
),
edge_case_validation as (
select * from (
select airport,urno, edge_case_flag, case when flight_direction = 'D' and operational_status = 'B' then 'ground' when flight_direction='D' and operational_status='Z' then 'air return'
when flight_direction='A' and missed_approach_time_miss_utc is not null then 'missed approach'Else NULL end as check_flag
from DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T ) a where lower(edge_case_flag)<>check_flag
), final_cte
As
(
    select 'Flight Movement Duplication' as test_type, count(*) as records_count, case when count(*) = 0 then 'PASSED' else 'FAILED' end as test_status
        , current_timestamp as execution_time
    from fm_dup
    union all
    select 'Flight Load Duplication' as test_type, count(*) as records_count, case when count(*) = 0 then 'PASSED' else 'FAILED' end as test_status
        , current_timestamp as execution_time
    from fl_dup
    union all
    select 'Flight Events Duplication' as test_type, count(*) as records_count, case when count(*) = 0 then 'PASSED' else 'FAILED' end as test_status
        , current_timestamp as execution_time
    from fe_dup
    union all
    select 'Flight Load v/s against AFTTAB', sum(records_missing) as records_count, case when sum(records_missing) = 0 then 'PASSED' else 'FAILED' end as test_status
        , current_timestamp as execution_time
    from check_with_afttab
    union all
    select 'Flight Events v/s against AFTTAB', sum(records_missing) as records_count, case when sum(records_missing) = 0 then 'PASSED' else 'FAILED' end as test_status
        , current_timestamp as execution_time
    from check_with_afttab_fl
    union all
    SELECT *
      FROM check_stand_mismatch
    union all
    select 'EK Data Check' as test_type , count(*) as records_count , case when count (*) = 0 then 'PASSED' else 'FAILED' end as test_status , current_timestamp as execution_time
    from ek_data_load
    union all
    select 'FZ Data Check' as test_type , count(*) as records_count , case when count (*) = 0 then 'PASSED' else 'FAILED' end as test_status , current_timestamp as execution_time
    from fz_data_load
    union all 
    select 'Bussiness logic check for seat numbers' as test_type , count(*) as records_count , case when count (*) = 0 then 'PASSED' else 'FAILED' end as test_status , current_timestamp as execution_time
    from bus_seats_check
    union all
    select 'Bussiness logic check for transfer passengers' as test_type , count(*) as records_count , case when count (*) = 0 then 'PASSED' else 'FAILED' end as test_status , current_timestamp as execution_time
    from bus_transfer_pax_logic_check
    union all
    select 'Gates Check for Flight Load' as test_type , count(*) as records_count , case when count (*) = 0 then 'PASSED' else 'FAILED' end as test_status , current_timestamp as execution_time
    from (select * from gates_dxb_fl union select * from gates_dwc_fl)
    union all
    select 'Stand Check for Flight Load' as test_type , count(*) as records_count , case when count (*) = 0 then 'PASSED' else 'FAILED' end as test_status , current_timestamp as execution_time
    from (select * from stand_dxb_fl union select * from stand_dwc_fl)
    union all
    select 'Stand Check for Flight Events' as test_type , count(*) as records_count , case when count (*) = 0 then 'PASSED' else 'FAILED' end as test_status , current_timestamp as execution_time
    from (select * from stand_dxb_fe union select * from stand_dwc_fe)
    union all
    select 'Business Passengers Check' as test_type , count(*) as records_count , case when count (*) = 0 then 'PASSED' else 'FAILED' end as test_status , current_timestamp as execution_time
    from bus_pax 
    union all
    select 'First Class Passengers Check' as test_type , count(*) as records_count , case when count (*) = 0 then 'PASSED' else 'FAILED' end as test_status , current_timestamp as execution_time
    from first_class_pax 
    union all 
    select 'Cargo Weight Check' as test_type , count(*) as records_count , case when count (*) = 0 then 'PASSED' else 'FAILED' end as test_status , current_timestamp as execution_time
    from cargo_weight_check
    union all
    select 'Aircraft Registration Check' as test_type , count(*) as records_count , case when count (*) = 0 then 'PASSED' else 'FAILED' end as test_status , current_timestamp as execution_time
    from aircraft_regn_check
    union all
    select 'Service Type Check for Flight Load' as test_type , count(*) as records_count , case when count (*) = 0 then 'PASSED' else 'FAILED' end as test_status , current_timestamp as execution_time
    from service_type_fl
    union all 
    select 'Service Type Check for Flight Events' as test_type , count(*) as records_count , case when count (*) = 0 then 'PASSED' else 'FAILED' end as test_status , current_timestamp as execution_time
    from service_type_fe
    union all 
    select 'Edge Case Validation - Flight Events' as test_type , count(*) as records_count , case when count (*) = 0 then 'PASSED' else 'FAILED' end as test_status , current_timestamp as execution_time
    from edge_case_validation
)
select * from final_cte;