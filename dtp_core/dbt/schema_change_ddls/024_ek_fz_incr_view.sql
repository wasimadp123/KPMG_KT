GRANT OWNERSHIP ON SCHEMA DTP_STAGING.TEMP TO ROLE ROLE_DTP_DATAOPS COPY CURRENT GRANTS;
GRANT OWNERSHIP ON VIEW DTP_STAGING.TEMP.EK_FZ_INCR_LIST_VW TO ROLE ROLE_DTP_DATAOPS COPY CURRENT GRANTS;

create or replace view DTP_STAGING.TEMP.EK_FZ_INCR_LIST_VW COPY GRANTS
as (
WITH raw_with_id AS (
  SELECT
    *,
    ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS rec_id
  FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.fz_monthly_pax_data_email.flight_pax_data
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
    email_date
  FROM filtered
), aftaab_cte
As
(
    SELECT
       afttab.*
        FROM
           (
               SELECT
                   afttab.*,
                   ROW_NUMBER() OVER (PARTITION BY URNO ORDER BY lstu DESC) as rn
               FROM
                   DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.odmp_dwc_dbo.afttab
           ) AS afttab
        WHERE
           rn = 1
)
select distinct cast(flight_number as varchar) flight_number
    , date_time
    , direction
    , 'FZ' f_source
    , 'DXB' as hopo
    , f.urno
    , email_date
FROM parsed fz join DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.odmp_dxb_cdc_dbo.afttab f
on REGEXP_REPLACE(concat('FZ', ' ', fz.flight_number),'^(\\S+) 0*([0-9]+).*','\\1 \\2') = REGEXP_REPLACE(f.flno,'^(\\S+) 0*([0-9]+).*','\\1 \\2')
and TO_CHAR(DATEADD(hour, -4, CAST(fz.date_time AS TIMESTAMP_NTZ)),'YYYY-MM-DD HH24')
    = TO_CHAR(DATE_TRUNC('HOUR',CASE WHEN f.ADID = 'A' THEN f.STOA::TIMESTAMP_NTZ WHEN f.ADID = 'D' THEN f.STOD::TIMESTAMP_NTZ END),'YYYY-MM-DD HH24')
where f.adid in ('A','D')
union all 
select distinct cast(flight_number as varchar) flight_number
    , date_time
    , direction
    , 'FZ' f_source
    , 'DWC' as hopo
    , f.urno
    , email_date
FROM parsed fz join aftaab_cte f
on REGEXP_REPLACE(concat('FZ', ' ', fz.flight_number),'^(\\S+) 0*([0-9]+).*','\\1 \\2') = REGEXP_REPLACE(f.flno,'^(\\S+) 0*([0-9]+).*','\\1 \\2')
AND TO_CHAR(DATEADD(hour, -4, CAST(fz.date_time AS TIMESTAMP_NTZ)),'YYYY-MM-DD HH24')
    = TO_CHAR(DATE_TRUNC('HOUR',CASE WHEN f.ADID = 'A' THEN f.STOA::TIMESTAMP_NTZ WHEN f.ADID = 'D' THEN f.STOD::TIMESTAMP_NTZ END),'YYYY-MM-DD HH24')
where f.adid in ('A','D')
union all
select flight_number
    , date_time
    , direction
    , 'EK' as f_source
    , 'DXB' as hopo
    , f.urno
    , email_date
from DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ek_monthly_pax_data_email.flight_pax_data ek join 
    DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.odmp_dxb_cdc_dbo.afttab f on 
    TO_CHAR(DATEADD(hour, -4, CAST(ek.date_time AS TIMESTAMP_NTZ)),'DD/MM/YYYY HH24')
      || ' '
      || REGEXP_SUBSTR(ek.flight_number, '^[A-Za-z]+')
      || ' '
      || NULLIF(LTRIM(REGEXP_SUBSTR(ek.flight_number, '[0-9]+'),'0'), '') 
      = 
      TO_CHAR(CAST(cast(case when f.ADID = 'A' then f.STOA when f.adid = 'D' then f.STOD end as datetime) AS TIMESTAMP_NTZ),'DD/MM/YYYY HH24')
      || ' '
      || REGEXP_SUBSTR(f.flno, '^[A-Za-z]+')
      || ' '
      || NULLIF(LTRIM(REGEXP_SUBSTR(f.flno, '[0-9]+'),'0'), '')
where f.adid in ('A','D')
union all
select flight_number
    , date_time
    , direction
    , 'EK' as f_source
    , 'DWC' as hopo
    , f.urno
    , email_date
from DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ek_monthly_pax_data_email.flight_pax_data ek join 
    aftaab_cte f on 
    TO_CHAR(DATEADD(hour, -4, CAST(ek.date_time AS TIMESTAMP_NTZ)),'DD/MM/YYYY HH24')
      || ' '
      || REGEXP_SUBSTR(ek.flight_number, '^[A-Za-z]+')
      || ' '
      || NULLIF(LTRIM(REGEXP_SUBSTR(ek.flight_number, '[0-9]+'),'0'), '') 
      = 
      TO_CHAR(CAST(cast(case when f.ADID = 'A' then f.STOA when f.adid = 'D' then f.STOD end as datetime) AS TIMESTAMP_NTZ),'DD/MM/YYYY HH24')
      || ' '
      || REGEXP_SUBSTR(f.flno, '^[A-Za-z]+')
      || ' '
      || NULLIF(LTRIM(REGEXP_SUBSTR(f.flno, '[0-9]+'),'0'), '')
where f.adid in ('A','D')
);

GRANT OWNERSHIP ON VIEW DTP_STAGING.TEMP.EK_FZ_INCR_LIST_VW TO ROLE ROLE_DTP_DATAOPS COPY CURRENT GRANTS;