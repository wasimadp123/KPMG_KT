Create schema if not exists DTP_SEMANTIC.BOOKED_LOAD;

create or replace view DTP_SEMANTIC.BOOKED_LOAD.BOOKEDLOAD_FZ_VIEW copy grants (
	DIRECTION,
	FLIGHT_DATE,
	FLIGHT_TIME,
	SCHEDULED_DATE_TIME,
	FLIGHT_NUMBER,
	"O_D",
	AIRCRAFT_SIZE_CODE_ICAO,
	AIRCRAFT_TYPE_ICAO,
	SEAT_COUNT,
	AIRPORT,
	TERMINAL,
	TOTAL_CAPACITY,
	J_CAPACITY,
	Y_CAPACITY,
	TOTAL_BOOKING,
	J_DIRECT_BOOKING,
	J_TRANSFER_BOOKING,
	Y_DIRECT_BOOKING,
	Y_TRANSFER_BOOKING,
	J_TRANSFER_OAL,
	Y_TRANSFER_OAL,
	INTRA_TERMINAL_FZFZ,
	INTER_TERMINAL_FZFZ,
	UNDER_75_MINS,
	MINS_76_TO_120,
	MINS_121_TO_300,
	OVER_300_MINS,
	WCHRS,
	SSR_BAGS,
	SSR_BAG_WEIGHT,
	CONNECTION_DETAILS,
    MULTI_SECT_FLAG,
	SOURCE_FILE,
	SOURCE_EMAIL,
	FILE_DATE,
	_FILE,
	_LINE,
	_MODIFIED,
	_FIVETRAN_SYNCED,
	_FIVETRAN_DELETED
	
) as

/* =====================================================
   INCREMENTAL – pick latest load for same business data
   ===================================================== */
WITH INC_CUTOFF AS (
    -- Step 1: Find the first start date of daily increment (cutoff for historical)
    SELECT MIN(DATE(FILE_DATE)) AS CUTOFF_DATE
    FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.FZ_BOOKEDLOAD_NO_PK_3.BOOKEDLOAD_FZ_INCREMENTAL
),
/* Dates present in HISTORICAL_2 after incremental start but absent from INCREMENTAL (same calendar day).
   Fills gaps when a file exists only in historical for that load date. */
HIST_GAP_DATES AS (
    SELECT DISTINCT DATE(h.FILE_DATE) AS FILE_DATE_DAY
    FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.FZ_BOOKEDLOAD.BOOKEDLOAD_FZ_HISTORICAL_2 h
    CROSS JOIN INC_CUTOFF c
    WHERE c.CUTOFF_DATE IS NOT NULL
      AND DATE(h.FILE_DATE) > c.CUTOFF_DATE
      AND NOT EXISTS (
          SELECT 1
          FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.FZ_BOOKEDLOAD_NO_PK_3.BOOKEDLOAD_FZ_INCREMENTAL i
          WHERE DATE(i.FILE_DATE) = DATE(h.FILE_DATE)
      )
),
INC_LATEST AS (
    SELECT
        CAST(DIRECTION AS VARCHAR)                        AS DIRECTION,
        TO_TIMESTAMP_NTZ(DATE)                            AS FLIGHT_DATE,

        CASE
            WHEN TIME IS NULL OR TRIM(TIME) = '' THEN NULL
            WHEN REGEXP_LIKE(TIME, '^[0-2][0-9]:[0-5][0-9]$')
                THEN TO_TIME(TIME, 'HH24:MI')
            ELSE NULL
        END                                               AS FLIGHT_TIME,

        TO_TIMESTAMP_NTZ(SCHEDULED_DATE_TIME)             AS SCHEDULED_DATE_TIME,
        concat( 'FZ ', case when length(cast(FLIGHT_NO as int)) <3 
                            then LPAD(TO_VARCHAR(cast(FLIGHT_NO as int)), 3, '0') 
                            else TO_VARCHAR(cast(FLIGHT_NO as int)) end) AS FLIGHT_NUMBER,

        CAST(DESTINATION AS VARCHAR)                      AS "O_D",
        CAST(AIRPORT AS VARCHAR)                          AS AIRPORT,
        CAST(TERMINAL AS VARCHAR)                         AS TERMINAL,

        CAST(TOT_CAP AS NUMBER)                           AS TOTAL_CAPACITY,
        CAST(J_CAP AS NUMBER)                             AS J_CAPACITY,
        CAST(Y_CAP AS NUMBER)                             AS Y_CAPACITY,
        CAST(TTL AS NUMBER)                               AS TOTAL_BOOKING,

        CAST(J_JNG AS NUMBER)                             AS J_DIRECT_BOOKING,
        CAST(J_CNX AS NUMBER)                             AS J_TRANSFER_BOOKING,
        CAST(Y_JNG AS NUMBER)                             AS Y_DIRECT_BOOKING,
        CAST(Y_CNX AS NUMBER)                             AS Y_TRANSFER_BOOKING,

        CAST(J_CNX_OAL AS NUMBER)                         AS J_TRANSFER_OAL,
        CAST(Y_CNX_OAL AS NUMBER)                         AS Y_TRANSFER_OAL,

        CAST(INTRA_TERMINAL_FZFZ AS NUMBER)               AS INTRA_TERMINAL_FZFZ,
        CAST(INTER_TERMINAL_FZFZ AS NUMBER)               AS INTER_TERMINAL_FZFZ,

        CAST(UNDER_75_MINS AS NUMBER)                     AS UNDER_75_MINS,
        CAST(MINS_76_TO_120 AS NUMBER)                    AS MINS_76_TO_120,
        CAST(MINS_121_TO_300 AS NUMBER)                   AS MINS_121_TO_300,
        CAST(OVER_300_MINS AS NUMBER)                     AS OVER_300_MINS,

        CAST(WCHRS AS NUMBER)                             AS WCHRS,
        CAST(SSR_BAGS AS NUMBER)                          AS SSR_BAGS,
        CAST(SSR_BAG_WEIGHT AS NUMBER(10,2))              AS SSR_BAG_WEIGHT,

        CAST(CONNECTION_DETAILS AS VARCHAR)               AS CONNECTION_DETAILS,
        CAST(SOURCE_FILE AS VARCHAR)                      AS SOURCE_FILE,
        CAST(SOURCE_EMAIL AS VARCHAR)                     AS SOURCE_EMAIL,
        TO_TIMESTAMP_NTZ(FILE_DATE)                       AS FILE_DATE,

        NULL                                              AS _FILE,
        NULL                                              AS _LINE,
        NULL                                              AS _MODIFIED,
        TO_TIMESTAMP_NTZ(_FIVETRAN_SYNCED)                AS _FIVETRAN_SYNCED,
        CAST(_FIVETRAN_DELETED AS BOOLEAN)                AS _FIVETRAN_DELETED,

        -- Step 4: Remove identical records within one file (incremental) - applied first
        ROW_NUMBER() OVER (
            PARTITION BY
                SOURCE_FILE,
                FILE_DATE,
                DIRECTION,
                DATE,
                TIME,
                FLIGHT_NO,
                DESTINATION,
                AIRPORT,
                TERMINAL,
                TOT_CAP,
                J_CAP,
                Y_CAP,
                TTL,
                J_JNG,
                J_CNX,
                Y_JNG,
                Y_CNX,
                J_CNX_OAL,
                Y_CNX_OAL,
                INTRA_TERMINAL_FZFZ,
                INTER_TERMINAL_FZFZ,
                UNDER_75_MINS,
                MINS_76_TO_120,
                MINS_121_TO_300,
                OVER_300_MINS,
                WCHRS,
                SSR_BAGS,
                SSR_BAG_WEIGHT,
                CONNECTION_DETAILS,
                SCHEDULED_DATE_TIME
            ORDER BY FILE_DATE DESC
        ) AS RN_WITHIN_FILE
    FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.FZ_BOOKEDLOAD_NO_PK_3.BOOKEDLOAD_FZ_INCREMENTAL
),
INC_WITHIN_FILE AS (
    -- Step 4: Remove identical records within each file (incremental) - applied first
    SELECT *
    FROM INC_LATEST
    WHERE RN_WITHIN_FILE = 1
),
INC_CHOSEN_SOURCE_PER_FILE_DATE AS (
    SELECT SOURCE_FILE, FILE_DATE
    FROM (
        SELECT SOURCE_FILE, FILE_DATE,
            ROW_NUMBER() OVER (
                PARTITION BY DATE(FILE_DATE)
                ORDER BY MAX(_MODIFIED) DESC NULLS LAST, SOURCE_FILE
            ) AS RN
        FROM INC_WITHIN_FILE
        GROUP BY SOURCE_FILE, FILE_DATE
    )
    WHERE RN = 1
),
INC_ONE_SOURCE_PER_FILE_DATE AS (
    SELECT i.*
    FROM INC_WITHIN_FILE i
    INNER JOIN INC_CHOSEN_SOURCE_PER_FILE_DATE c
        ON i.SOURCE_FILE = c.SOURCE_FILE AND i.FILE_DATE = c.FILE_DATE
),
INC_DAY_DEDUP AS (
    -- Step 2: Deduplicate incremental - within one calendar day, take latest file date
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY
                DATE(FILE_DATE),
                DIRECTION,
                FLIGHT_DATE,
                FLIGHT_TIME,
                FLIGHT_NUMBER,
                "O_D",
                AIRPORT,
                TERMINAL,
                TOTAL_CAPACITY,
                J_CAPACITY,
                Y_CAPACITY,
                TOTAL_BOOKING,
                J_DIRECT_BOOKING,
                J_TRANSFER_BOOKING,
                Y_DIRECT_BOOKING,
                Y_TRANSFER_BOOKING,
                J_TRANSFER_OAL,
                Y_TRANSFER_OAL,
                INTRA_TERMINAL_FZFZ,
                INTER_TERMINAL_FZFZ,
                UNDER_75_MINS,
                MINS_76_TO_120,
                MINS_121_TO_300,
                OVER_300_MINS,
                WCHRS,
                SSR_BAGS,
                SSR_BAG_WEIGHT,
                CONNECTION_DETAILS,
                SCHEDULED_DATE_TIME,
                SOURCE_FILE,
                SOURCE_EMAIL
            ORDER BY FILE_DATE DESC
        ) AS RN_EMAIL
    FROM INC_ONE_SOURCE_PER_FILE_DATE
),
INC_FINAL AS (
    -- Step 2: Apply incremental deduplication - latest file date per calendar day
    SELECT *
    FROM INC_DAY_DEDUP
    WHERE RN_EMAIL = 1
),

HIST_RAW AS (
    SELECT
        CAST(DIRECTION AS VARCHAR)                        AS DIRECTION,
        TO_TIMESTAMP_NTZ(DATE)                            AS FLIGHT_DATE,

        CASE
            WHEN TIME IS NULL OR TRIM(TIME) = '' THEN NULL
            WHEN REGEXP_LIKE(TIME, '^[0-2][0-9]:[0-5][0-9]$')
                THEN TO_TIME(TIME, 'HH24:MI')
            ELSE NULL
        END                                               AS FLIGHT_TIME,

        TO_TIMESTAMP_NTZ(SCHEDULED_DATE_TIME)             AS SCHEDULED_DATE_TIME,

        concat( 'FZ ', case when length(cast(FLIGHT_NO as int)) <3 
                        then LPAD(TO_VARCHAR(cast(FLIGHT_NO as int)), 3, '0') 
                        else TO_VARCHAR(cast(FLIGHT_NO as int)) end) AS FLIGHT_NUMBER,

        CAST(DESTINATION AS VARCHAR)                      AS "O_D",
        CAST(AIRPORT AS VARCHAR)                          AS AIRPORT,
        CAST(TERMINAL AS VARCHAR)                         AS TERMINAL,

        CAST(TOT_CAP AS NUMBER)                           AS TOTAL_CAPACITY,
        CAST(J_CAP AS NUMBER)                             AS J_CAPACITY,
        CAST(Y_CAP AS NUMBER)                             AS Y_CAPACITY,
        CAST(TTL AS NUMBER)                               AS TOTAL_BOOKING,

        CAST(J_JNG AS NUMBER)                             AS J_DIRECT_BOOKING,
        CAST(J_CNX AS NUMBER)                             AS J_TRANSFER_BOOKING,
        CAST(Y_JNG AS NUMBER)                             AS Y_DIRECT_BOOKING,
        CAST(Y_CNX AS NUMBER)                             AS Y_TRANSFER_BOOKING,

        CAST(J_CNX_OAL AS NUMBER)                         AS J_TRANSFER_OAL,
        CAST(Y_CNX_OAL AS NUMBER)                         AS Y_TRANSFER_OAL,

        CAST(INTRA_TERMINAL_FZFZ AS NUMBER)               AS INTRA_TERMINAL_FZFZ,
        CAST(INTER_TERMINAL_FZFZ AS NUMBER)               AS INTER_TERMINAL_FZFZ,

        CAST(UNDER_75_MINS AS NUMBER)                     AS UNDER_75_MINS,
        CAST(MINS_76_TO_120 AS NUMBER)                    AS MINS_76_TO_120,
        CAST(MINS_121_TO_300 AS NUMBER)                   AS MINS_121_TO_300,
        CAST(OVER_300_MINS AS NUMBER)                     AS OVER_300_MINS,

        CAST(WCHRS AS NUMBER)                             AS WCHRS,
        CAST(SSR_BAGS AS NUMBER)                          AS SSR_BAGS,
        CAST(SSR_BAG_WEIGHT AS NUMBER(10,2))              AS SSR_BAG_WEIGHT,

        CAST(CONNECTION_DETAILS AS VARCHAR)               AS CONNECTION_DETAILS,
        CAST(SOURCE_FILE AS VARCHAR)                      AS SOURCE_FILE,
        NULL                                              AS SOURCE_EMAIL,
        TO_TIMESTAMP_NTZ(FILE_DATE)                       AS FILE_DATE,

        CAST(_FILE AS VARCHAR)                            AS _FILE,
        CAST(_LINE AS NUMBER)                             AS _LINE,
        TO_TIMESTAMP_NTZ(_MODIFIED)                       AS _MODIFIED,
        TO_TIMESTAMP_NTZ(_FIVETRAN_SYNCED)                AS _FIVETRAN_SYNCED,
        NULL                                              AS _FIVETRAN_DELETED,
        -- Step 4: Remove identical records within one file (historical) - applied first
        ROW_NUMBER() OVER (
            PARTITION BY
                SOURCE_FILE,
                DIRECTION,
                DATE,
                TIME,
                FLIGHT_NO,
                DESTINATION,
                AIRPORT,
                TERMINAL,
                TOT_CAP,
                J_CAP,
                Y_CAP,
                TTL,
                J_JNG,
                J_CNX,
                Y_JNG,
                Y_CNX,
                J_CNX_OAL,
                Y_CNX_OAL,
                INTRA_TERMINAL_FZFZ,
                INTER_TERMINAL_FZFZ,
                UNDER_75_MINS,
                MINS_76_TO_120,
                MINS_121_TO_300,
                OVER_300_MINS,
                WCHRS,
                SSR_BAGS,
                SSR_BAG_WEIGHT,
                CONNECTION_DETAILS,
                SCHEDULED_DATE_TIME
            ORDER BY _MODIFIED DESC NULLS LAST, FILE_DATE DESC
        ) AS RN_WITHIN_FILE
    FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.FZ_BOOKEDLOAD.BOOKEDLOAD_FZ_HISTORICAL_2
    CROSS JOIN INC_CUTOFF
    WHERE INC_CUTOFF.CUTOFF_DATE IS NOT NULL
      AND (
          DATE(FILE_DATE) < INC_CUTOFF.CUTOFF_DATE
          OR DATE(FILE_DATE) IN (SELECT g.FILE_DATE_DAY FROM HIST_GAP_DATES g)
      )
),
HIST_WITHIN_FILE AS (
    -- Step 4: Remove identical records within each file (historical) - applied first
    SELECT *
    FROM HIST_RAW
    WHERE RN_WITHIN_FILE = 1
),
HIST_CHOSEN_SOURCE_PER_FILE_DATE AS (
    SELECT SOURCE_FILE, FILE_DATE
    FROM (
        SELECT SOURCE_FILE, FILE_DATE,
            ROW_NUMBER() OVER (
                PARTITION BY FILE_DATE
                ORDER BY MAX(_MODIFIED) DESC NULLS LAST, SOURCE_FILE
            ) AS RN
        FROM HIST_WITHIN_FILE
        GROUP BY SOURCE_FILE, FILE_DATE
    )
    WHERE RN = 1
),
HIST_ONE_SOURCE_PER_FILE_DATE AS (
    SELECT h.*
    FROM HIST_WITHIN_FILE h
    INNER JOIN HIST_CHOSEN_SOURCE_PER_FILE_DATE c
        ON h.SOURCE_FILE = c.SOURCE_FILE AND h.FILE_DATE = c.FILE_DATE
),
HIST_LATEST_LOAD_ONLY AS (
    SELECT * EXCLUDE (_MAX_MODIFIED_DAY)
    FROM (
        SELECT *,
            MAX(_MODIFIED) OVER (
                PARTITION BY DATE(FILE_DATE), LOWER(TRIM(REGEXP_REPLACE(COALESCE(SOURCE_FILE, ''), '\\s+', '')))
            ) AS _MAX_MODIFIED_DAY
        FROM HIST_ONE_SOURCE_PER_FILE_DATE
    )
    WHERE _MODIFIED = _MAX_MODIFIED_DAY
),
HIST_SAME_FILE_MOD AS (
    -- Step 3: Handle same filename (lowercase) + same modified date - keep only one
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY
                LOWER(SOURCE_FILE),
                DATE(_MODIFIED),
                DIRECTION,
                FLIGHT_DATE,
                FLIGHT_TIME,
                FLIGHT_NUMBER,
                "O_D",
                AIRPORT,
                TERMINAL,
                TOTAL_CAPACITY,
                J_CAPACITY,
                Y_CAPACITY,
                TOTAL_BOOKING,
                J_DIRECT_BOOKING,
                J_TRANSFER_BOOKING,
                Y_DIRECT_BOOKING,
                Y_TRANSFER_BOOKING,
                J_TRANSFER_OAL,
                Y_TRANSFER_OAL,
                INTRA_TERMINAL_FZFZ,
                INTER_TERMINAL_FZFZ,
                UNDER_75_MINS,
                MINS_76_TO_120,
                MINS_121_TO_300,
                OVER_300_MINS,
                WCHRS,
                SSR_BAGS,
                SSR_BAG_WEIGHT,
                CONNECTION_DETAILS,
                SCHEDULED_DATE_TIME
            ORDER BY _MODIFIED DESC NULLS LAST, FILE_DATE DESC
        ) AS RN_SAME_FILE_MOD
    FROM HIST_LATEST_LOAD_ONLY
),
HIST_DEDUP AS (
    -- Step 3: Apply same filename + same modified date deduplication
    SELECT *
    FROM HIST_SAME_FILE_MOD
    WHERE RN_SAME_FILE_MOD = 1
),
HIST_DAY_DEDUP AS (
    -- Step 3: Deduplicate historical - within one calendar day, take latest modified datetime
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY
                DATE(FILE_DATE),
                DIRECTION,
                FLIGHT_DATE,
                FLIGHT_TIME,
                FLIGHT_NUMBER,
                "O_D",
                AIRPORT,
                TERMINAL,
                TOTAL_CAPACITY,
                J_CAPACITY,
                Y_CAPACITY,
                TOTAL_BOOKING,
                J_DIRECT_BOOKING,
                J_TRANSFER_BOOKING,
                Y_DIRECT_BOOKING,
                Y_TRANSFER_BOOKING,
                J_TRANSFER_OAL,
                Y_TRANSFER_OAL,
                INTRA_TERMINAL_FZFZ,
                INTER_TERMINAL_FZFZ,
                UNDER_75_MINS,
                MINS_76_TO_120,
                MINS_121_TO_300,
                OVER_300_MINS,
                WCHRS,
                SSR_BAGS,
                SSR_BAG_WEIGHT,
                CONNECTION_DETAILS,
                SCHEDULED_DATE_TIME,
                SOURCE_FILE
            ORDER BY _MODIFIED DESC NULLS LAST, FILE_DATE DESC
        ) AS RN_MODIFIED
    FROM HIST_DEDUP
),
HIST_FINAL AS (
    -- Step 3: Apply latest modified datetime per day
    SELECT *
    FROM HIST_DAY_DEDUP
    WHERE RN_MODIFIED = 1
)
, BASE_DATA AS (
SELECT
    DIRECTION,
    FLIGHT_DATE,
    FLIGHT_TIME,
    SCHEDULED_DATE_TIME,
    FLIGHT_NUMBER,
    "O_D",
    AIRPORT,
    TERMINAL,
    TOTAL_CAPACITY,
    J_CAPACITY,
    Y_CAPACITY,
    TOTAL_BOOKING,
    J_DIRECT_BOOKING,
    J_TRANSFER_BOOKING,
    Y_DIRECT_BOOKING,
    Y_TRANSFER_BOOKING,
    J_TRANSFER_OAL,
    Y_TRANSFER_OAL,
    INTRA_TERMINAL_FZFZ,
    INTER_TERMINAL_FZFZ,
    UNDER_75_MINS,
    MINS_76_TO_120,
    MINS_121_TO_300,
    OVER_300_MINS,
    WCHRS,
    SSR_BAGS,
    SSR_BAG_WEIGHT,
    CONNECTION_DETAILS,
    CASE 
        WHEN COUNT(DISTINCT "O_D")
             OVER (PARTITION BY FLIGHT_NUMBER, FLIGHT_DATE, FLIGHT_TIME, DIRECTION, FILE_DATE) > 1
        THEN 1 ELSE 0
    END AS MULTI_SECT_FLAG,
    SOURCE_FILE,
    SOURCE_EMAIL,
    FILE_DATE,
    _FILE,
    _LINE,
    _MODIFIED,
    _FIVETRAN_SYNCED,
    _FIVETRAN_DELETED
FROM INC_FINAL

UNION ALL

SELECT
    DIRECTION,
    FLIGHT_DATE,
    FLIGHT_TIME,
    SCHEDULED_DATE_TIME,
    FLIGHT_NUMBER,
    "O_D",
    AIRPORT,
    TERMINAL,
    TOTAL_CAPACITY,
    J_CAPACITY,
    Y_CAPACITY,
    TOTAL_BOOKING,
    J_DIRECT_BOOKING,
    J_TRANSFER_BOOKING,
    Y_DIRECT_BOOKING,
    Y_TRANSFER_BOOKING,
    J_TRANSFER_OAL,
    Y_TRANSFER_OAL,
    INTRA_TERMINAL_FZFZ,
    INTER_TERMINAL_FZFZ,
    UNDER_75_MINS,
    MINS_76_TO_120,
    MINS_121_TO_300,
    OVER_300_MINS,
    WCHRS,
    SSR_BAGS,
    SSR_BAG_WEIGHT,
    CONNECTION_DETAILS,
    CASE 
        WHEN COUNT(DISTINCT "O_D")
             OVER (PARTITION BY FLIGHT_NUMBER, FLIGHT_DATE, FLIGHT_TIME, DIRECTION, FILE_DATE) > 1
        THEN 1 ELSE 0
    END AS MULTI_SECT_FLAG,
    SOURCE_FILE,
    SOURCE_EMAIL,
    FILE_DATE,
    _FILE,
    _LINE,
    _MODIFIED,
    _FIVETRAN_SYNCED,
    _FIVETRAN_DELETED
FROM HIST_FINAL
),

/* =====================================================
   PREPARE FZ DATA FOR JOIN
   ===================================================== */

FZ_PREP AS (
    SELECT
        B.*,
        TRIM(FLIGHT_NUMBER) AS FLIGHT_NUMBER_CLEAN,
        /* Convert direction to A/D */
        CASE 
            WHEN UPPER(DIRECTION) IN ('ARRIVAL','A') THEN 'A'
            WHEN UPPER(DIRECTION) IN ('DEPARTURE','D') THEN 'D'
            ELSE UPPER(DIRECTION)
        END AS FLIGHT_DIRECTION_STD,

        /* Convert DXB local → UTC */
        DATEADD(HOUR, -4, SCHEDULED_DATE_TIME) AS SCHEDULED_DATETIME_UTC
    FROM BASE_DATA B
)

,
/* =====================================================
   DEDUP ACL
   ===================================================== */

ACL_DEDUP AS (
            SELECT 
                TRIM(FLIGHT_NUMBER_CLEAN) AS FLIGHT_NUMBER_CLEAN,
                FLIGHT_DIRECTION,
                SCHEDULED_DATE_UTC,
                AIRCRAFT_SIZE_CODE_ICAO,
                AIRCRAFT_TYPE_ICAO,
                SEAT_COUNT,
                schedule_snapshot_date,
                ROW_NUMBER() OVER (
                    PARTITION BY 
                        TRIM(FLIGHT_NUMBER_CLEAN), 
                        FLIGHT_DIRECTION, 
                        SCHEDULED_DATE_UTC
                    ORDER BY 
                        schedule_snapshot_date DESC
                ) AS rn
            FROM (
                SELECT
                    concat( REGEXP_REPLACE(FLIGHT_NUMBER, '[^a-zA-Z]', ''), ' ', 
                    CASE 
                        WHEN LENGTH(NULLIF(REGEXP_REPLACE(FLIGHT_NUMBER, '[^0-9]', ''), '')) < 3 
                        THEN LPAD(TO_VARCHAR(NULLIF(REGEXP_REPLACE(FLIGHT_NUMBER, '[^0-9]', ''), '')), 3, '0')
                        ELSE TO_VARCHAR(NULLIF(REGEXP_REPLACE(FLIGHT_NUMBER, '[^0-9]', ''), ''))
                    END) AS FLIGHT_NUMBER_CLEAN,
                    FLIGHT_DIRECTION,
                    SCHEDULED_DATETIME::date as SCHEDULED_DATE_UTC,
                    AIRCRAFT_SIZE_CODE_ICAO,
                    AIRCRAFT_TYPE_ICAO,
                    SEAT_COUNT,
                    schedule_snapshot_date
                FROM DTP_SEMANTIC.ACL.ACL_FLIGHT_SCHEDULE_UTC_T
                UNION ALL
                SELECT
                    concat( REGEXP_REPLACE(FLIGHT_NUMBER, '[^a-zA-Z]', ''), ' ', 
                    CASE 
                        WHEN LENGTH(NULLIF(REGEXP_REPLACE(FLIGHT_NUMBER, '[^0-9]', ''), '')) < 3 
                        THEN LPAD(TO_VARCHAR(NULLIF(REGEXP_REPLACE(FLIGHT_NUMBER, '[^0-9]', ''), '')), 3, '0')
                        ELSE TO_VARCHAR(NULLIF(REGEXP_REPLACE(FLIGHT_NUMBER, '[^0-9]', ''), ''))
                    END) AS FLIGHT_NUMBER_CLEAN,
                    FLIGHT_DIRECTION,
                    SCHEDULED_DATETIME::date as SCHEDULED_DATE_UTC,
                    AIRCRAFT_SIZE_CODE_ICAO,
                    AIRCRAFT_TYPE_ICAO,
                    SEAT_COUNT,
                    schedule_snapshot_date
                FROM DTP_SEMANTIC.ACL.ACL_FLIGHT_SCHEDULES_HISTORIC_UTC_T
            ) acl_schedules
),

ACL_DEDUP_LATEST as
(
SELECT 
    FLIGHT_NUMBER_CLEAN,
    FLIGHT_DIRECTION,
    SCHEDULED_DATE_UTC,
    AIRCRAFT_SIZE_CODE_ICAO,
    AIRCRAFT_TYPE_ICAO,
    SEAT_COUNT
FROM 
    ACL_DEDUP
WHERE 
    rn = 1


),

/* =====================================================
   DEDUPLICATE FLIGHT EVENT ON UNIQUE AIRCRAFT COMBO
   ===================================================== */

FLIGHT_EVENT as (
            select  FLIGHT_NUMBER,
                    FLIGHT_DIRECTION,
                    DATEADD(HOUR, -4, BLOCK_SCHEDULE_TIME_DUBAI)::date as BLOCK_SCHEDULE_date_UTC,
                    aircraft_icao_size_code as AIRCRAFT_SIZE_CODE_ICAO,
                    AIRCRAFT_TYPE_ICAO,
                    ROW_NUMBER() OVER (
                        PARTITION BY 
                            FLIGHT_NUMBER, 
                            FLIGHT_DIRECTION, 
                            DATEADD(HOUR, -4, BLOCK_SCHEDULE_TIME_DUBAI)::date
                        ORDER BY 
                            BLOCK_SCHEDULE_TIME_DUBAI DESC
                    ) AS rn               
            from DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T
            where FLIGHT_DIRECTION in ('A', 'D') and (flight_number like 'EK%' or flight_number like 'FZ%')
),

fe_dedup as (
            select FLIGHT_NUMBER,
                FLIGHT_DIRECTION,
                BLOCK_SCHEDULE_date_UTC,
                AIRCRAFT_SIZE_CODE_ICAO,
                AIRCRAFT_TYPE_ICAO
            from flight_event
            where rn =1 
)

/* =====================================================
   FINAL JOIN
   ===================================================== */

SELECT
    F.DIRECTION,
    F.FLIGHT_DATE,
    F.FLIGHT_TIME,
    F.SCHEDULED_DATE_TIME,
    F.FLIGHT_NUMBER,
    F."O_D",
    coalesce(A.AIRCRAFT_SIZE_CODE_ICAO, fe.AIRCRAFT_SIZE_CODE_ICAO) as AIRCRAFT_SIZE_CODE_ICAO ,
    coalesce(A.AIRCRAFT_TYPE_ICAO, fe.AIRCRAFT_TYPE_ICAO) as AIRCRAFT_TYPE_ICAO, 
    A.SEAT_COUNT,
    F.AIRPORT,
    F.TERMINAL,
    F.TOTAL_CAPACITY,
    F.J_CAPACITY,
    F.Y_CAPACITY,
    F.TOTAL_BOOKING,
    F.J_DIRECT_BOOKING,
    F.J_TRANSFER_BOOKING,
    F.Y_DIRECT_BOOKING,
    F.Y_TRANSFER_BOOKING,
    F.J_TRANSFER_OAL,
    F.Y_TRANSFER_OAL,
    F.INTRA_TERMINAL_FZFZ,
    F.INTER_TERMINAL_FZFZ,
    F.UNDER_75_MINS,
    F.MINS_76_TO_120,
    F.MINS_121_TO_300,
    F.OVER_300_MINS,
    F.WCHRS,
    F.SSR_BAGS,
    F.SSR_BAG_WEIGHT,
    F.CONNECTION_DETAILS,
    F.MULTI_SECT_FLAG,
    F.SOURCE_FILE,
    F.SOURCE_EMAIL,
    F.FILE_DATE,
    F._FILE,
    F._LINE,
    F._MODIFIED,
    F._FIVETRAN_SYNCED,
    F._FIVETRAN_DELETED

FROM FZ_PREP F
LEFT JOIN ACL_DEDUP_LATEST A
    ON F.FLIGHT_NUMBER_CLEAN = A.FLIGHT_NUMBER_CLEAN
    AND F.FLIGHT_DIRECTION_STD = A.FLIGHT_DIRECTION
    AND F.SCHEDULED_DATETIME_UTC::DATE = A.SCHEDULED_DATE_UTC

left join fe_dedup fe 
    ON F.FLIGHT_NUMBER_CLEAN = fe.flight_number
    AND F.FLIGHT_DIRECTION_STD = fe.FLIGHT_DIRECTION
    AND F.SCHEDULED_DATETIME_UTC::date = fe.BLOCK_SCHEDULE_date_UTC 
;

GRANT SELECT ON VIEW DTP_SEMANTIC.BOOKED_LOAD.BOOKEDLOAD_FZ_VIEW TO ROLE ROLE_FORECASTING_ANALYST;

GRANT SELECT ON VIEW DTP_SEMANTIC.BOOKED_LOAD.BOOKEDLOAD_FZ_VIEW TO ROLE ROLE_BT_DATA_CHAMPION;