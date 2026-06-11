-- DANs view
create or replace view dtp_staging.odmp.dans_set
as
with aftaab_dwc
As
(
    SELECT
       afttab.* -- Select all columns from your table
        FROM
           (
               SELECT
                   A.*,
                   ROW_NUMBER() OVER (PARTITION BY URNO ORDER BY lstu DESC) as rn
               FROM
                   dubaiairports_dlhprod_dtp_staging_share.odmp_dwc_dbo.afttab A
                   where rdel is null and _FIVETRAN_DELETED = 'FALSE' 
           ) AS afttab
        WHERE
           rn = 1
),Afttab_source as 
(
    select 'DXB' as hopo
        , aft.urno
        , aft.adid
        , aft.rwya
        ,aft.rwyd
        ,aft.csgn
        , aft.fltn
        , aft.alc2
        , aft.alc3
        , aft.regn
        , aft.aldt
        , aft.atot 
        , aft.aobt
        , aft.aibt
        , aft.stev
        ,org4,des4
        ,rkey
        ,ftyp
    from dubaiairports_dlhprod_dtp_staging_share.odmp_dxb_cdc_dbo.afttab aft 
    where ((aft.adid='A' and aft.aldt>='2024-01-01') 
    or (aft.adid='D' and aft.atot>='2024-01-01') or (aft.adid='B' and aft.aobt>='2024-01-01') or (aft.adid='B' and aft.aibt>='2024-01-01')) and adid <> 'B' 
    union 
    select 'DWC' as hopo
        , aft.urno
        , aft.adid
        , aft.rwya
        ,aft.rwyd
        ,aft.csgn
        , aft.fltn
        , aft.alc2
        , aft.alc3
        , aft.regn
        , aft.aldt
        , aft.atot 
        , aft.aobt
        , aft.aibt
        , aft.stev
        ,org4,des4
        ,rkey
        ,ftyp
    from aftaab_dwc aft
    where ((aft.adid='A' and aft.aldt>='2024-01-01') 
    or (aft.adid='D' and aft.atot>='2024-01-01') or (aft.adid='B' and aft.aobt>='2024-01-01') or (aft.adid='B' and aft.aibt>='2024-01-01')) and adid <> 'B' 
),
dans_temp as (
Select 'A' as dir
    , 'DXB' as hopo
    , efps_cfi
    , aircraft_type
    , aircraft_classification
    , acid
    , aldt as actual
    , eldt as estimate
    , arwy as runway
    , adep
    , ades
    , wake
    , route
    , star as star_sid
    , approach_type
    , reg
    , runway_exit_point as rwy_point
    , coalesce(runway_exit_time, runway_exit) as rwy_time
    , stand
    , terminal
    , null as asrt
    , null as asat 
from dubaiairports_dlhprod_dtp_staging_share.dans.dxb_arrivals 
union
select 'D' as dir, 'DXB' as hopo, efps_cfi,  aircraft_type, aircraft_classification, acid,TRY_TO_TIMESTAMP(ATOT) as actual, --cast(case when atot like '20__-%-%:%:%' then atot else '1900-01-01 00:00:00' end as timestamp) as actual, 
etot as estimate, drwy as runway, adep, ades,wake, route, sid as star_sid, null as approach_type, reg, runway_entry_point as rwy_point, runway_entry_time as rwy_time, stand, null as terminal,asrt, asat from dubaiairports_dlhprod_dtp_staging_share.dans.dxb_departures 
union
select 'D' as dir, 'DWC' as hopo, efps_cfi,  aircraft_type, aircraft_classification, acid, atot as actual, etot as estimate, cast(drwy as varchar) as runway, adep, ades,wake, route, sid as star_sid, null as approach_type, reg, null as rwy_point, null as rwy_time, stand, null as terminal,asrt, asat from dubaiairports_dlhprod_dtp_staging_share.dans.dwc_departures -- runway entry details not available for dwc
union
Select 'A' as dir, 'DWC' as hopo, efps_cfi, aircraft_type, aircraft_classification, acid, aldt as actual, eldt as estimate, cast(arwy as varchar) as runway, adep, ades, wake, route, star as star_sid, approach_type,reg, null as rwy_point, null as rwy_time, stand, null as terminal, null as asrt, null as asat from dubaiairports_dlhprod_dtp_staging_share.dans.dwc_arrivals 
), final_cte
as
(
    select aft.urno,dans.* 
    from afttab_source aft
    left join
    dans_temp dans
    on 
    (aft.csgn=dans.acid or concat(aft.alc3,aft.fltn)=dans.acid) and aft.regn=dans.reg and 
    case when aft.adid='A' then concat(date(aft.aldt),hour(aft.aldt)) when aft.adid='D' then concat(date(aft.atot),hour(aft.atot)) end = concat(date(dans.actual), hour(dans.actual)) 
    and adid = dans.dir and aft.hopo=dans.hopo
)
select urno
    , dir
    , hopo
    , max(efps_cfi) as efps_cfi
    , max(aircraft_type) as aircraft_type
    , max(aircraft_classification) as aircraft_classification
    , max(acid) as acid
    , max(actual) as actual
    , max(estimate) as estimate
    , max(runway) as runway
    , max(adep) as adep
    , max(ades) as ades
    , max(wake) as wake
    , max(route) as route
    , max(star_sid) as star_sid
    , max(approach_type) as approach_type
    , max(reg) as reg
    , max(rwy_point) as rwy_point
    , max(rwy_time) as rwy_time
    , max(stand) as stand
    , max(terminal) as terminal
    , max(asrt) as asrt
    , max(asat) as asat
from final_cte
group by 1,2,3;

-- FZ View
create or replace view dtp_staging.odmp.FZ_FLIGHT_PAX_DATA(
	DIRECTION,
	DATE_TIME,
	O_D,
	FLIGHT_NUMBER,
	DEP_TIME,
	ARR_TIME,
	J_LOCAL,
	J_TOTAL,
	Y_LOCAL,
	Y_CONNECTING,
	J_CONNECTING,
	Y_TOTAL,
	J_CAPACITY,
	Y_CAPACITY,
	TOTAL_CAPACITY,
	TOTAL_PAX,
	TRANSFER_PAX,
	DIRECT_PAX,
	TERMINAL,
	UNIQUE_KEY,
	DUPLICATE_COUNT,
	DATE_UPLOADED
) as
WITH raw_with_id AS (
  SELECT
    *,
    ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS rec_id
  FROM dubaiairports_dlhprod_dtp_staging_share.fz_monthly_pax_data_email.flight_pax_data
  --where lower(arrival_dt) like '%ar%' and flight_num = '641'
),
-- 2) Mark header rows that contain “Departure” or “Arrival” in ARRIVAL_DT
flagged AS (
  SELECT
    *,
    CASE
      WHEN left(leg,3) in ('DXB', 'DWC') THEN 'D'
      WHEN right(leg,3) in ('DXB', 'DWC')   THEN 'A'
      ELSE NULL
    END AS direction_flag
  FROM raw_with_id
),
-- 3) Carry the last non-null direction_flag down to all subsequent rows
with_direction AS (
  SELECT
    *,
    LAST_VALUE(direction_flag IGNORE NULLS)
      OVER (ORDER BY rec_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
      AS Direction
  FROM flagged
),
-- 4) Drop the header rows—keep only real data
filtered AS (
  SELECT * 
  FROM with_direction
  WHERE (left(leg,3) not in ('DXB') or left(leg,3) not in ('DWC'))
    AND  (right(leg,3) not in ('DXB') or right(leg,3) not in ('DWC'))
    AND leg IS NOT NULL
),
-- 5) Parse & normalize fields exactly as Nodes 25–32
parsed AS (
  SELECT
    Direction,
    -- Build true timestamp from ARRIVAL_DT + ARR_TIME or DEP_TIME
    TO_TIMESTAMP(
      CASE 
        WHEN Direction = 'A' THEN ARRIVAL_DT || ' ' || ARR_TIME
        ELSE                ARRIVAL_DT || ' ' || DEP_TIME
      END
    )                                    AS Date_Time,
    -- Origin/Destination from LEG
    CASE 
      WHEN Direction = 'A' THEN SUBSTR(LEG, 1, 3)
      ELSE                      SUBSTR(LEG, 4, 3)
    END                                  AS O_D,
    FLIGHT_NUM            AS Flight_Number,
    TO_TIME(DEP_TIME)  AS Dep_Time,
    TO_TIME(ARR_TIME)  AS Arr_Time,
    case when J_P_2_P::INT < 0 then 0 else J_P_2_P::INT end AS J_Local,
    case when J_CNX::INT < 0 then 0 else J_CNX::INT end AS J_Connecting,
    case when J_P_2_P::INT < 0 then 0 else J_P_2_P::INT end + case when J_CNX::INT < 0 then 0 else J_CNX::INT end as j_total,
    case when cast(Y_P_2_P as int) < 0 then 0 else cast(Y_P_2_P as int) end AS Y_Local,
    case when Y_CNX::INT < 0 then 0 else Y_CNX::INT end AS Y_Connecting,
    case when Y_P_2_P::INT < 0 then 0 else Y_P_2_P::INT end + case when Y_CNX::INT < 0 then 0 else Y_CNX::INT end as y_total,
    case when J_CAP::INT < 0 then 0 else J_CAP::INT end AS J_Capacity,
    case when Y_CAP::INT < 0 then 0 else Y_CAP::INT end as Y_Capacity,
    OA_CNX::INT           AS OA_CNX,
    -- Terminal shortened to first character
    SUBSTR(TERMINAL,1,2)  AS Terminal,
    -- Unique key exactly as Node 34–35
    left(dateadd(hour,-4,Date_Time),10)
      || ' FZ ' 
      || Direction || ' '
      || LTRIM(Flight_Number,'0')      AS Unique_Key,
    CURRENT_DATE()        AS Date_Uploaded
  FROM filtered
),
 
 
dup_counts AS (
  SELECT
    Unique_Key,
    COUNT(*) AS Duplicate_Count
  FROM parsed
  GROUP BY Unique_Key
), joined_dup AS (
  SELECT
    p.*,
    COALESCE(d.Duplicate_Count,0) AS Duplicate_Count
  FROM parsed p
  LEFT JOIN dup_counts d
    ON p.Unique_Key = d.Unique_Key
),
-- 7) Flag any capacity‐overrun cases (Node 48)
capacity_to_perc
As
(
    SELECT direction
    , date_time
    , o_d
    , flight_number
    , dep_time
    , arr_time
    , j_local
    , j_connecting
    , j_total
    , y_local
    , y_connecting
    , y_total
    , j_capacity
    , y_capacity
    , terminal
    , unique_key
    , duplicate_count
    , date_uploaded
    , CASE WHEN j_total > j_capacity THEN 1 ELSE 0 END AS JgSeats
    , CASE WHEN y_total > y_capacity THEN 1 ELSE 0 END AS YgSeats
    , CASE WHEN j_total + y_total > j_capacity + y_capacity THEN 1 ELSE 0 END AS TotalgSeats 
    From joined_dup
),
 
 
adjusted AS (
  SELECT
    *,
    -- Step 1: adjust J_Total and Y_Total when seats are exceeded
    CASE
      WHEN JgSeats = 1 THEN j_capacity
      ELSE j_total
    END AS J_Total_Adj,
    CASE
      WHEN YgSeats = 1 THEN y_capacity
      ELSE y_total
    END AS Y_Total_Adj
  FROM capacity_to_perc
  -- only care about rows where either class exceeds seats
),capacity_flagged AS (
  SELECT direction
    , date_time
    , o_d
    , flight_number
    , dep_time
    , arr_time
    , CASE
        WHEN (J_Total_Adj - j_connecting >= 0)
          AND (JgSeats = 1)
          THEN (J_Total_Adj - j_connecting)
        ELSE j_local
      END AS j_local_adj
    , CASE
        WHEN (J_Total_Adj - j_local_adj >= 0)
          AND (JgSeats = 1)
          THEN (J_Total_Adj - j_local_adj)
        ELSE j_connecting
      END AS j_connecting_adj
    , CASE
        WHEN (Y_Total_Adj - y_connecting >= 0)
          AND (YgSeats = 1)
          THEN (Y_Total_Adj - y_connecting)
        ELSE y_local
      END AS y_local_adj
    , CASE
        WHEN (Y_Total_Adj - y_local_adj >= 0)
        AND (YgSeats = 1)
        THEN (Y_Total_Adj - y_local_adj)
        ELSE y_connecting
    END AS y_connecting_adj
    -- , CASE
    --     WHEN (Y_Total_Adj - y_local >= 0)
    --       AND (YgSeats = 1)
    --       THEN (Y_Total_Adj - y_local)
    --     ELSE y_connecting
    --   END AS y_connecting
    , Y_Total_Adj as y_total
    , J_total_Adj as j_total
    , j_capacity
    , y_capacity
    , terminal
    , unique_key
    , duplicate_count
    , date_uploaded
    , JgSeats
    , YgSeats
    , TotalgSeats
FROM adjusted
)
 
, neg_flagged
As
(
    SELECT direction
    , date_time
    , o_d
    , flight_number
    , dep_time
    , arr_time
    , j_local_adj as j_local
    , j_total
    , y_local_adj as y_local
    , y_connecting_adj as y_connecting
    , j_connecting_adj as j_connecting
    , y_total
    , j_capacity
    , y_capacity
    , terminal
    , unique_key
    , duplicate_count
    , date_uploaded
    , JgSeats
    , YgSeats
    , TotalgSeats
    , CASE WHEN j_local < 0 OR j_connecting < 0 OR j_total < 0 Then 1 Else 0 end as Jg0
    , CASE WHEN y_local < 0 OR y_connecting < 0 OR y_total < 0 Then 1 Else 0 end as Yg0
    From capacity_flagged
)
 
, neg_corrected
As
(
    SELECT direction
    , date_time
    , o_d
    , flight_number
    , dep_time
    , arr_time
    , j_local
    , j_total
    , y_local
    , y_connecting
    , j_connecting
    , y_total
    , j_capacity
    , y_capacity
    , terminal
    , unique_key
    , duplicate_count
    , date_uploaded
    , JgSeats
    , YgSeats
    , TotalgSeats
    , Jg0
    , Yg0
    , CASE WHEN j_local < 0 THEN  0 ELSE j_local END AS J_Local_NZ
    , CASE WHEN j_connecting <  0 THEN  0 ELSE j_connecting END AS J_Connecting_NZ
    , CASE WHEN j_total < 0 THEN 0 ELSE j_total END AS J_Total_NZ
    , CASE WHEN y_local <  0 THEN 0 ELSE y_local END AS Y_Local_NZ
    , CASE WHEN y_connecting < 0 THEN 0 ELSE y_connecting END AS Y_Connecting_NZ
    , CASE WHEN y_total < 0 THEN 0 ELSE y_total END AS Y_Total_NZ
    From neg_flagged
), neg_adj
As
(
    SELECT direction
    , date_time
    , o_d
    , flight_number
    , dep_time
    , arr_time
    , CASE
        WHEN Jg0 = 1
         AND J_Local_NZ = 0 
        THEN J_Total_NZ
        ELSE J_Connecting_NZ
      END j_connecting
    , CASE 
        WHEN Jg0 = 1
         AND J_Connecting_NZ = 0
        THEN J_Total_NZ
        ELSE J_Local_NZ
      END as j_local
    , J_Total_NZ as j_total 
    , CASE
        WHEN Yg0 = 1
         AND Y_Local_NZ = 0
        THEN Y_Total_NZ
        ELSE Y_Connecting_NZ
      END as y_connecting
    , CASE
        WHEN Yg0 = 1
         AND Y_Connecting_NZ = 0
        THEN Y_Total_NZ
        ELSE Y_Local_NZ
      END as y_local
    , Y_Total_NZ as y_total 
    , j_capacity
    , y_capacity
    , terminal
    , unique_key
    , duplicate_count
    , date_uploaded
    , JgSeats
    , YgSeats
    , TotalgSeats
    , J_Local_NZ
    , J_Connecting_NZ
    , J_Total_NZ
    , Y_Local_NZ
    , Y_Connecting_NZ
    , Y_Total_NZ
    From neg_corrected
)
 
 
, final_pax
As
(
SELECT direction
    , DATEADD(hour, -4, Date_Time) as Date_Time
    , o_d
    , flight_number
    , dep_time
    , arr_time
    , CASE
        WHEN (J_Local   + J_Connecting <> J_Total) 
          AND J_Total   > 0 THEN J_Total   - J_Connecting
        WHEN (J_Local   + J_Connecting <> J_Total) 
          AND J_Total   = 0 THEN 0
        ELSE J_Local
      END j_local
    , j_total
    , CASE
        WHEN (Y_Local   + Y_Connecting <> Y_Total) 
          THEN Y_Total   - Y_Connecting
        ELSE Y_Local
      END y_local
    , y_connecting
    , CASE
        WHEN (J_Local   + J_Connecting <> J_Total) 
          AND J_Total   = 0 THEN 0
        ELSE J_Connecting
      END j_connecting
    , y_total
    , j_capacity
    , y_capacity
    , terminal
    , unique_key
    , duplicate_count
    , date_uploaded
    From neg_adj
)
select direction
    , Date_Time
    , o_d
    , flight_number
    , dep_time
    , arr_time
    , j_local
    , j_total
    , y_local
    , y_connecting
    , j_connecting
    , y_total
    , j_capacity
    , y_capacity
    , j_capacity+ y_capacity as total_capacity
    , (J_Total   + Y_Total)     AS Total_pax
    , (J_Connecting + Y_Connecting) AS Transfer_pax
    , (J_Local   + Y_Local)     AS Direct_pax
    , terminal
    , unique_key
    , duplicate_count
    , date_uploaded
from final_pax;

-- EK view
create or replace view dtp_staging.odmp.EK_FLIGHT_PAX_DATA(
	DIRECTION,
	DATE_TIME,
	FLIGHT_NUMBER,
	OD,
	CLASS_CONFIGURATION,
	F_LOCAL,
	F_CONNECTING,
	F_TOTAL,
	J_LOCAL,
	J_CONNECTING,
	J_TOTAL,
	Y_LOCAL,
	Y_CONNECTING,
	Y_TOTAL,
	W_LOCAL,
	W_CONNECTING,
	W_TOTAL,
	GATE_NUMBER,
	LATEST_DATE_TIME,
	F_CAPACITY,
	J_CAPACITY,
	Y_CAPACITY,
	W_CAPACITY,
	TOTAL_CAPACITY,
	UNIQUE_KEY,
	MULTISECTOR,
	DUPLICATE_CHECK,
	TOTAL_PAX,
	TRANSFER_PAX,
	DIRECT_PAX
) as
with 
arrivals AS (
  SELECT
    /*— Original fields —*/
    Flight_Number,
    OD,
    Class_Configuration,
    Date_Time,
    Latest_Date_Time,
    Registration,
    F_CLASS_LOCAL,
    F_CLASS_CONNECTING,
    F_CLASS_TOTAL,
    J_CLASS_LOCAL,
    J_CLASS_CONNECTING,
    J_CLASS_TOTAL,
    W_CLASS_LOCAL,
    W_CLASS_CONNECTING,
    W_CLASS_TOTAL,
    Y_CLASS_LOCAL,
    Y_CLASS_CONNECTING,
    Y_CLASS_TOTAL,

    /*— Tag as Arrival —*/
    Direction,
    '0' AS Gate_Number,

    /*— Parse capacities from Class_Configuration —*/
      LTRIM( SUBSTR(Class_Configuration, 2, 3 ), '0') AS F_Capacity,
      LTRIM( SUBSTR(Class_Configuration, 6, 3 ), '0') AS J_Capacity,

    CASE
      WHEN Class_Configuration LIKE '%W%' THEN
        LTRIM( SUBSTR(Class_Configuration, 14, 3 ), '0' )
      ELSE
        LTRIM( SUBSTR(Class_Configuration, 10, 3 ), '0' )
    END AS Y_Capacity,

    CASE
      WHEN Class_Configuration LIKE '%W%' THEN
        LTRIM( SUBSTR(Class_Configuration, 10, 3 ), '0' )
      ELSE
        NULL
    END AS W_Capacity,

    DATEADD(hour, -4, Date_Time::TIMESTAMP_NTZ) as new_date,

    /*— Date the row was “uploaded” —*/
    CURRENT_DATE()                             AS DateUploaded
    from dubaiairports_dlhprod_dtp_staging_share.ek_monthly_pax_data_email.flight_pax_data
  -- from flight_pax_data_unq
  where direction = 'A' 
),
departures AS (
  SELECT
    /*— Original fields —*/
    Flight_Number,
    OD,
    Class_Configuration,
    Date_Time,
    Latest_Date_Time,
    Registration,
    F_CLASS_LOCAL,
    F_CLASS_CONNECTING,
    F_CLASS_TOTAL,
    J_CLASS_LOCAL,
    J_CLASS_CONNECTING,
    J_CLASS_TOTAL,
    W_CLASS_LOCAL,
    W_CLASS_CONNECTING,
    W_CLASS_TOTAL,
    Y_CLASS_LOCAL,
    Y_CLASS_CONNECTING,
    Y_CLASS_TOTAL,

    /*— Tag as Arrival —*/
    Direction,
    '0' AS Gate_Number,

    /*— Parse capacities from Class_Configuration —*/
      LTRIM( SUBSTR(Class_Configuration, 2, 3 ), '0') AS F_Capacity,
      LTRIM( SUBSTR(Class_Configuration, 6, 3 ), '0') AS J_Capacity,

    CASE
      WHEN Class_Configuration LIKE '%W%' THEN
        LTRIM( SUBSTR(Class_Configuration, 14, 3 ), '0' )
      ELSE
        LTRIM( SUBSTR(Class_Configuration, 10, 3 ), '0' )
    END AS Y_Capacity,

    CASE
      WHEN Class_Configuration LIKE '%W%' THEN
        LTRIM( SUBSTR(Class_Configuration, 10, 3 ), '0' )
      ELSE
        NULL
    END AS W_Capacity,

    /*— Compute Total_Capacity exactly like Node 7: if W_Capacity is NULL, sum F+J+Y; else sum all four —*/

    /*— Build UniqueKey exactly like Node 7–8:
          to_char(Date_Time,'DD/MM/YYYY HH24')
            || ' '
            || SUBSTR(Flight_Number,1,2)
            || ' '
            || LTRIM(SUBSTR(Flight_Number,3),'0')
    —*/
    DATEADD(hour, -4, Date_Time::TIMESTAMP_NTZ) as new_date,

    /*— Date the row was “uploaded” —*/
    CURRENT_DATE()                             AS DateUploaded
    from dubaiairports_dlhprod_dtp_staging_share.ek_monthly_pax_data_email.flight_pax_data
  -- from flight_pax_data_unq
  where direction = 'D'
),

/**************************************************************************************
  (3) UNION arrivals + departures into one combined dataset (Node 12: Union)
**************************************************************************************/
combined AS (
  SELECT Flight_Number,
    OD,
    Class_Configuration,
    Date_Time,
    Latest_Date_Time,
    Registration,
    F_CLASS_LOCAL as F_Local,
    F_CLASS_CONNECTING as F_Connecting,
    F_CLASS_TOTAL as F_Total,
    J_CLASS_LOCAL as J_Local,
    J_CLASS_CONNECTING as J_Connecting,
    J_CLASS_TOTAL as J_Total,
    W_CLASS_LOCAL as W_Local,
    W_CLASS_CONNECTING as W_Connecting,
    W_CLASS_TOTAL as W_Total,
    Y_CLASS_LOCAL as Y_Local,
    Y_CLASS_CONNECTING as Y_Connecting,
    Y_CLASS_TOTAL as Y_Total, 
    Direction,
    Gate_Number,
    cast(coalesce(TRY_TO_NUMBER(trim(F_Capacity)), 0) as int) as F_Capacity,
    cast(coalesce(TRY_TO_NUMBER(trim(J_Capacity)), 0) as int) as J_Capacity,
    cast(coalesce(TRY_TO_NUMBER(trim(Y_Capacity)), 0) as int) as Y_Capacity,
    cast(coalesce(TRY_TO_NUMBER(trim(W_Capacity)), 0) as int) as W_Capacity,
    -- total capacity
    cast(coalesce(TRY_TO_NUMBER(trim(F_Capacity)), 0) as int) +
    cast(coalesce(TRY_TO_NUMBER(trim(J_Capacity)), 0) as int) +
    cast(coalesce(TRY_TO_NUMBER(trim(Y_Capacity)), 0) as int) +
    cast(coalesce(TRY_TO_NUMBER(trim(W_Capacity)), 0) as int) as Total_Capacity,
    TO_CHAR(new_date, 'DD/MM/YYYY HH24')
    || ' '
    || SPLIT_PART(Flight_Number,' ',1)
    || ' '
    || REGEXP_REPLACE( SPLIT_PART(Flight_Number,' ',2), '^0+', '' ) as UniqueKey,
    DateUploaded
  FROM arrivals
  UNION ALL
  SELECT Flight_Number,
    OD,
    Class_Configuration,
    Date_Time,
    Latest_Date_Time,
    Registration,
    F_CLASS_LOCAL as F_Local,
    F_CLASS_CONNECTING as F_Connecting,
    F_CLASS_TOTAL as F_Total,
    J_CLASS_LOCAL as J_Local,
    J_CLASS_CONNECTING as J_Connecting,
    J_CLASS_TOTAL as J_Total,
    W_CLASS_LOCAL as W_Local,
    W_CLASS_CONNECTING as W_Connecting,
    W_CLASS_TOTAL as W_Total,
    Y_CLASS_LOCAL as Y_Local,
    Y_CLASS_CONNECTING as Y_Connecting,
    Y_CLASS_TOTAL as Y_Total, 
    Direction,
    Gate_Number,
    cast(coalesce(TRY_TO_NUMBER(trim(F_Capacity)), 0) as int) as F_Capacity,
    cast(coalesce(TRY_TO_NUMBER(trim(J_Capacity)), 0) as int) as J_Capacity,
    cast(coalesce(TRY_TO_NUMBER(trim(Y_Capacity)), 0) as int) as Y_Capacity,
    cast(coalesce(TRY_TO_NUMBER(trim(W_Capacity)), 0) as int) as W_Capacity,
    -- total capacity
    cast(coalesce(TRY_TO_NUMBER(trim(F_Capacity)), 0) as int) +
    cast(coalesce(TRY_TO_NUMBER(trim(J_Capacity)), 0) as int) +
    cast(coalesce(TRY_TO_NUMBER(trim(Y_Capacity)), 0) as int) +
    cast(coalesce(TRY_TO_NUMBER(trim(W_Capacity)), 0) as int) as Total_Capacity,
    TO_CHAR(new_date, 'DD/MM/YYYY HH24')
    || ' '
    || SPLIT_PART(Flight_Number,' ',1)
    || ' '
    || REGEXP_REPLACE( SPLIT_PART(Flight_Number,' ',2), '^0+', '' ) as UniqueKey,
    DateUploaded 
  FROM departures
),computed_pax AS (
  SELECT
    a.*,
    CASE
      WHEN W_Total IS NULL
      THEN F_Total + J_Total + Y_Total
      ELSE F_Total + J_Total + Y_Total + W_Total
    END                           AS Total_Pax,

    CASE
      WHEN W_Connecting IS NULL
      THEN F_Connecting + J_Connecting + Y_Connecting
      ELSE F_Connecting + J_Connecting + Y_Connecting + W_Connecting
    END                           AS Transfer_Pax,

    CASE
      WHEN W_Local IS NULL
      THEN F_Local + J_Local + Y_Local
      ELSE F_Local + J_Local + Y_Local + W_Local
    END                           AS Direct_Pax

  FROM combined a 
)
SELECT
  Direction,
  Date_Time,
  concat(left(Flight_Number,2), ' ', substr(Flight_Number,3)) as Flight_Number,
  OD,
  Class_Configuration,
  F_Local,
  F_Connecting,
  F_Total,
  J_Local,
  J_Connecting,
  J_Total,
  Y_Local,
  Y_Connecting,
  Y_Total,
  W_Local,
  W_Connecting,
  W_Total,
  Gate_Number,
  Latest_Date_Time,
  F_Capacity,
  J_Capacity,
  Y_Capacity,
  W_Capacity,
  coalesce(F_Capacity, 0) + coalesce(J_Capacity, 0) + coalesce(Y_Capacity, 0) + coalesce(W_Capacity, 0) as Total_Capacity,
  UniqueKey               AS Unique_Key,
  0 Multisector,
  0           AS Duplicate_Check,
  Total_Pax,
  Transfer_Pax,
  Direct_Pax

FROM computed_pax
;