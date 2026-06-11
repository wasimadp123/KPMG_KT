Create schema if not exists DTP_SEMANTIC.BOOKED_LOAD;

GRANT USAGE ON SCHEMA DTP_SEMANTIC.BOOKED_LOAD TO ROLE ROLE_FORECASTING_ANALYST;

create or replace view DTP_SEMANTIC.BOOKED_LOAD.BOOKEDLOAD_EK_60_VIEW copy grants (
	FLIGHT_DATE,
	FLIGHT_NUMBER,
	FLIGHT_TIME,
	SECTOR,
	AIRCRAFT_SIZE_CODE_ICAO,
	AIRCRAFT_TYPE_ICAO,
	SEAT_COUNT,
	F_CAPACITY,
	F_TRANSFER_BOOKING,
	F_DIRECT_BOOKING,
	J_CAPACITY,
	J_TRANSFER_BOOKING,
	J_DIRECT_BOOKING,
	FJ_CAPACITY,
	FJ_TRANSFER_BOOKING,
	FJ_DIRECT_BOOKING,
	W_CAPACITY,
	W_TRANSFER_BOOKING,
	W_DIRECT_BOOKING,
	Y_CAPACITY,
	Y_TRANSFER_BOOKING,
	Y_DIRECT_BOOKING,
	DIRECTION,
	FJ_FRCST,
	Y_FRCST,
	Y_CONNECTING_FRCST,
	Y_NON_CONNECTING_FRCST,
	MULTI_SECT_FLAG,
	FILE_DATE,
	ATTACHMENT_NAME,
	_FIVETRAN_SYNCED,
	_FIVETRAN_DELETED,
	_FILE,
	_LINE,
	_MODIFIED
) as

/* =====================================================
   INCREMENTAL – pick latest load for same business data
   ===================================================== */
WITH INC_CUTOFF AS (
    -- Step 1: Find the first start date of daily increment (cutoff for historical)
    SELECT MIN(DATE(FILE_DATE)) AS CUTOFF_DATE
    FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.EK_BOOKEDLOAD_60_no_pk.bookedload_ek_60_incremental
),
/* Dates present in HISTORICAL_2 after incremental start but absent from INCREMENTAL (same calendar day).
   Fills gaps when a file exists only in historical for that load date. */
HIST_GAP_DATES AS (
    SELECT DISTINCT DATE(h.FILE_DATE) AS FILE_DATE_DAY
    FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.EK_BOOKEDLOAD_60.BOOKEDLOAD_EK_60_HISTORICAL_2 h
    CROSS JOIN INC_CUTOFF c
    WHERE c.CUTOFF_DATE IS NOT NULL
      AND DATE(h.FILE_DATE) > c.CUTOFF_DATE
      AND NOT EXISTS (
          SELECT 1
          FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.EK_BOOKEDLOAD_60_no_pk.bookedload_ek_60_incremental i
          WHERE DATE(i.FILE_DATE) = DATE(h.FILE_DATE)
      )
),
INC_LATEST AS (
    SELECT
        DEP_ARR_DATE::DATE                       AS FLIGHT_DATE,
        concat( 'EK ', case when length(cast(flight_number as int)) <3 then LPAD(TO_VARCHAR(cast(flight_number as int)), 3, '0') else TO_VARCHAR(cast(flight_number as int)) end)    AS FLIGHT_NUMBER,

        CASE 
            WHEN TIME IS NULL OR TIME = '' THEN NULL
            ELSE TO_TIME(TIME, 'HH24:MI')
        END                                      AS FLIGHT_TIME,

        RIGHT(
            REPLACE(
                REPLACE(SECTOR , 'DXB', ''),
                '-', ''
            ),
            3
        )                                        AS SECTOR,

        FCAPACITY::NUMBER                        AS F_CAPACITY,
        FCONNECTING::NUMBER                      AS F_TRANSFER_BOOKING,
        FDIRECT::NUMBER                          AS F_DIRECT_BOOKING,

        JCAPACITY::NUMBER                        AS J_CAPACITY,
        JCONNECTING::NUMBER                      AS J_TRANSFER_BOOKING,
        JDIRECT::NUMBER                          AS J_DIRECT_BOOKING,

        WCAPACITY::NUMBER                        AS W_CAPACITY,
        WCONNECTING::NUMBER                      AS W_TRANSFER_BOOKING,
        WDIRECT::NUMBER                          AS W_DIRECT_BOOKING,

        YCAPACITY::NUMBER                        AS Y_CAPACITY,
        YCONNECTING::NUMBER                      AS Y_TRANSFER_BOOKING,
        YDIRECT::NUMBER                          AS Y_DIRECT_BOOKING,

        DEP_ARR_IND                              AS DIRECTION,

        NULL                                     AS FJ_CAPACITY,
        NULL                                     AS FJ_TRANSFER_BOOKING,
        NULL                                     AS FJ_DIRECT_BOOKING,
        NULL                                     AS FJ_FRCST,
        NULL                                     AS Y_FRCST,
        NULL                                     AS Y_CONNECTING_FRCST,
        NULL                                     AS Y_NON_CONNECTING_FRCST,

        TO_TIMESTAMP_NTZ(FILE_DATE)              AS FILE_DATE,
        ATTACHMENT_NAME                          AS ATTACHMENT_NAME,
        TO_TIMESTAMP_NTZ(_FIVETRAN_SYNCED)       AS _FIVETRAN_SYNCED,
        _FIVETRAN_DELETED                        AS _FIVETRAN_DELETED,

        NULL                                     AS _FILE,
        NULL                                     AS _LINE,
        NULL                                     AS _MODIFIED,

        -- Step 4: Remove identical records within one file (incremental) - applied first
        ROW_NUMBER() OVER (
            PARTITION BY
                ATTACHMENT_NAME,
                FILE_DATE,
                DEP_ARR_DATE,
                FLIGHT_NUMBER,
                TIME,
                SECTOR,
                FCAPACITY,
                FCONNECTING,
                FDIRECT,
                JCAPACITY,
                JCONNECTING,
                JDIRECT,
                WCAPACITY,
                WCONNECTING,
                WDIRECT,
                YCAPACITY,
                YCONNECTING,
                YDIRECT,
                DEP_ARR_IND
            ORDER BY FILE_DATE DESC
        ) AS RN_WITHIN_FILE
    FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.EK_BOOKEDLOAD_60_no_pk.bookedload_ek_60_incremental
),
INC_WITHIN_FILE AS (
    -- Step 4: Remove identical records within each file (incremental) - applied first
    SELECT *
    FROM INC_LATEST
    WHERE RN_WITHIN_FILE = 1
),
INC_CHOSEN_SOURCE_PER_FILE_DATE AS (
    SELECT ATTACHMENT_NAME, FILE_DATE
    FROM (
        SELECT ATTACHMENT_NAME, FILE_DATE,
            ROW_NUMBER() OVER (
                PARTITION BY FILE_DATE
                ORDER BY MAX(_MODIFIED) DESC NULLS LAST, ATTACHMENT_NAME
            ) AS RN
        FROM INC_WITHIN_FILE
        GROUP BY ATTACHMENT_NAME, FILE_DATE
    )
    WHERE RN = 1
),
INC_ONE_SOURCE_PER_FILE_DATE AS (
    SELECT i.*
    FROM INC_WITHIN_FILE i
    INNER JOIN INC_CHOSEN_SOURCE_PER_FILE_DATE c
        ON i.ATTACHMENT_NAME = c.ATTACHMENT_NAME AND i.FILE_DATE = c.FILE_DATE
),
INC_DAY_DEDUP AS (
    -- Step 2: Deduplicate incremental - within one calendar day, take latest file date
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY
                DATE(FILE_DATE),
    FLIGHT_DATE,
    FLIGHT_NUMBER,
    FLIGHT_TIME,
    SECTOR,
                DIRECTION,
    F_CAPACITY,
    F_TRANSFER_BOOKING,
    F_DIRECT_BOOKING,
    J_CAPACITY,
    J_TRANSFER_BOOKING,
    J_DIRECT_BOOKING,
    FJ_CAPACITY,
    FJ_TRANSFER_BOOKING,
    FJ_DIRECT_BOOKING,
    W_CAPACITY,
    W_TRANSFER_BOOKING,
    W_DIRECT_BOOKING,
    Y_CAPACITY,
    Y_TRANSFER_BOOKING,
    Y_DIRECT_BOOKING,
                ATTACHMENT_NAME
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
        DATE(DEP_ARR_DATE)                          AS FLIGHT_DATE,
    concat( 'EK ', case when length(cast(FLT_NO as int)) <3 then LPAD(TO_VARCHAR(cast(FLT_NO as int)), 3, '0') else TO_VARCHAR(cast(FLT_NO as int)) end) AS FLIGHT_NUMBER,

    CASE
        WHEN DEP_ARR_TIME IS NULL OR TRIM(DEP_ARR_TIME) = '' THEN NULL
        WHEN REGEXP_LIKE(DEP_ARR_TIME, '^[0-2][0-9]:[0-5][0-9]$')
            THEN TO_TIME(DEP_ARR_TIME, 'HH24:MI')
        ELSE NULL
    END                                        AS FLIGHT_TIME,

    RIGHT(
        REPLACE(
            REPLACE(SECTOR , 'DXB', ''),
            '-', ''
        ),
        3
    )                                          AS SECTOR,

    -- Historical: F, J, and FJ are separate columns from source
    CAST(F_CAP AS NUMBER)                      AS F_CAPACITY,
    CAST(F_CONN_BKD AS NUMBER)                 AS F_TRANSFER_BOOKING,
    CAST(F_DIRECT_BKD AS NUMBER)               AS F_DIRECT_BOOKING,

    CAST(J_CAP AS NUMBER)                      AS J_CAPACITY,
    CAST(J_CONN_BKD AS NUMBER)                 AS J_TRANSFER_BOOKING,
    CAST(J_DIRECT_BKD AS NUMBER)               AS J_DIRECT_BOOKING,

    CAST(FJ_CAP AS NUMBER)                     AS FJ_CAPACITY,
    CAST(FJ_CONN_BKD AS NUMBER)                 AS FJ_TRANSFER_BOOKING,
    CAST(FJ_DIRECT_BKD AS NUMBER)               AS FJ_DIRECT_BOOKING,

    CAST(W_CAP AS NUMBER)                      AS W_CAPACITY,
    CAST(W_CONN_BKD AS NUMBER)                 AS W_TRANSFER_BOOKING,
    CAST(W_DIRECT_BKD AS NUMBER)               AS W_DIRECT_BOOKING,

    CAST(Y_CAP AS NUMBER)                      AS Y_CAPACITY,
    CAST(Y_CONN_BKD AS NUMBER)                 AS Y_TRANSFER_BOOKING,
    CAST(Y_DIRECT_BKD AS NUMBER)               AS Y_DIRECT_BOOKING,

    CAST(ARR_DEP_IND AS VARCHAR)               AS DIRECTION,

    CAST(FJ_FRCST AS NUMBER)                   AS FJ_FRCST,
    CAST(Y_FRCST AS NUMBER)                    AS Y_FRCST,
    CAST(Y_CONNECTING_FRCST AS NUMBER)         AS Y_CONNECTING_FRCST,
    CAST(Y_NON_CONNECTING_FRCST AS NUMBER)     AS Y_NON_CONNECTING_FRCST,

    TO_TIMESTAMP_NTZ(FILE_DATE)                AS FILE_DATE,
    CAST(ATTACHMENT_NAME AS VARCHAR)           AS ATTACHMENT_NAME,
    TO_TIMESTAMP_NTZ(_FIVETRAN_SYNCED)         AS _FIVETRAN_SYNCED,
    NULL                                       AS _FIVETRAN_DELETED,

    CAST(_FILE AS VARCHAR)                     AS _FILE,
    CAST(_LINE AS NUMBER)                      AS _LINE,
        TO_TIMESTAMP_NTZ(_MODIFIED)                AS _MODIFIED,
        -- Step 4: Remove identical records within one file (historical) - applied first
        ROW_NUMBER() OVER (
            PARTITION BY
                ATTACHMENT_NAME,
                DEP_ARR_DATE,
                FLT_NO,
                DEP_ARR_TIME,
                SECTOR,
                F_CAP,
                F_CONN_BKD,
                F_DIRECT_BKD,
                J_CAP,
                J_CONN_BKD,
                J_DIRECT_BKD,
                FJ_CAP,
                FJ_CONN_BKD,
                FJ_DIRECT_BKD,
                W_CAP,
                W_CONN_BKD,
                W_DIRECT_BKD,
                Y_CAP,
                Y_CONN_BKD,
                Y_DIRECT_BKD,
                ARR_DEP_IND,
                FJ_FRCST,
                Y_FRCST,
                Y_CONNECTING_FRCST,
                Y_NON_CONNECTING_FRCST
            ORDER BY _MODIFIED DESC NULLS LAST, FILE_DATE DESC
        ) AS RN_WITHIN_FILE
FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.EK_BOOKEDLOAD_60.BOOKEDLOAD_EK_60_HISTORICAL_2
    CROSS JOIN INC_CUTOFF
    WHERE INC_CUTOFF.CUTOFF_DATE IS NOT NULL
      AND (
          DATE(FILE_DATE) < INC_CUTOFF.CUTOFF_DATE
          OR DATE(FILE_DATE) IN (SELECT g.FILE_DATE_DAY FROM HIST_GAP_DATES g)
      )
),
HIST_WITHIN_FILE AS (
    -- Step 4: Remove identical records within each file (historical) - applied first
    -- Exclude files with "reconstructed" in attachment name
    SELECT *
    FROM HIST_RAW
    WHERE RN_WITHIN_FILE = 1
      AND LOWER(COALESCE(ATTACHMENT_NAME, '')) NOT LIKE '%reconstructed%'
),
HIST_CHOSEN_SOURCE_PER_FILE_DATE AS (
    SELECT ATTACHMENT_NAME, FILE_DATE
    FROM (
        SELECT ATTACHMENT_NAME, FILE_DATE,
            ROW_NUMBER() OVER (
                PARTITION BY FILE_DATE
                ORDER BY MAX(_MODIFIED) DESC NULLS LAST, ATTACHMENT_NAME
            ) AS RN
        FROM HIST_WITHIN_FILE
        GROUP BY ATTACHMENT_NAME, FILE_DATE
    )
    WHERE RN = 1
),
HIST_ONE_SOURCE_PER_FILE_DATE AS (
    SELECT h.*
    FROM HIST_WITHIN_FILE h
    INNER JOIN HIST_CHOSEN_SOURCE_PER_FILE_DATE c
        ON h.ATTACHMENT_NAME = c.ATTACHMENT_NAME AND h.FILE_DATE = c.FILE_DATE
),
HIST_LATEST_LOAD_ONLY AS (
    SELECT * EXCLUDE (_MAX_MODIFIED_DAY)
    FROM (
        SELECT *,
            MAX(_MODIFIED) OVER (
                PARTITION BY DATE(FILE_DATE), LOWER(TRIM(REGEXP_REPLACE(COALESCE(ATTACHMENT_NAME, ''), '\\s+', ''))), _FILE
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
                LOWER(ATTACHMENT_NAME),
                DATE(_MODIFIED),
                FLIGHT_DATE,
                FLIGHT_NUMBER,
                FLIGHT_TIME,
                SECTOR,
                DIRECTION,
                F_CAPACITY,
                F_TRANSFER_BOOKING,
                F_DIRECT_BOOKING,
                J_CAPACITY,
                J_TRANSFER_BOOKING,
                J_DIRECT_BOOKING,
                FJ_CAPACITY,
                FJ_TRANSFER_BOOKING,
                FJ_DIRECT_BOOKING,
                W_CAPACITY,
                W_TRANSFER_BOOKING,
                W_DIRECT_BOOKING,
                Y_CAPACITY,
                Y_TRANSFER_BOOKING,
                Y_DIRECT_BOOKING,
                FJ_FRCST,
                Y_FRCST,
                Y_CONNECTING_FRCST,
                Y_NON_CONNECTING_FRCST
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
                FLIGHT_DATE,
                FLIGHT_NUMBER,
                FLIGHT_TIME,
                SECTOR,
                DIRECTION,
                F_CAPACITY,
                F_TRANSFER_BOOKING,
                F_DIRECT_BOOKING,
                J_CAPACITY,
                J_TRANSFER_BOOKING,
                J_DIRECT_BOOKING,
                FJ_CAPACITY,
                FJ_TRANSFER_BOOKING,
                FJ_DIRECT_BOOKING,
                W_CAPACITY,
                W_TRANSFER_BOOKING,
                W_DIRECT_BOOKING,
                Y_CAPACITY,
                Y_TRANSFER_BOOKING,
                Y_DIRECT_BOOKING,
                FJ_FRCST,
                Y_FRCST,
                Y_CONNECTING_FRCST,
                Y_NON_CONNECTING_FRCST,
                ATTACHMENT_NAME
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
    FLIGHT_DATE,
    FLIGHT_NUMBER,
    FLIGHT_TIME,
    SECTOR,
    F_CAPACITY,
    F_TRANSFER_BOOKING,
    F_DIRECT_BOOKING,
    J_CAPACITY,
    J_TRANSFER_BOOKING,
    J_DIRECT_BOOKING,
    FJ_CAPACITY,
    FJ_TRANSFER_BOOKING,
    FJ_DIRECT_BOOKING,
    W_CAPACITY,
    W_TRANSFER_BOOKING,
    W_DIRECT_BOOKING,
    Y_CAPACITY,
    Y_TRANSFER_BOOKING,
    Y_DIRECT_BOOKING,
    DIRECTION,
    FJ_FRCST,
    Y_FRCST,
    Y_CONNECTING_FRCST,
    Y_NON_CONNECTING_FRCST,
    CASE 
        WHEN COUNT(DISTINCT SECTOR)
             OVER (PARTITION BY FLIGHT_NUMBER, FLIGHT_DATE, FLIGHT_TIME, DIRECTION, FILE_DATE) > 1
        THEN 1 ELSE 0
    END AS MULTI_SECT_FLAG,
    FILE_DATE,
    ATTACHMENT_NAME,
    _FIVETRAN_SYNCED,
    _FIVETRAN_DELETED,
    _FILE,
    _LINE,
    _MODIFIED
FROM INC_FINAL

UNION ALL

SELECT
    FLIGHT_DATE,
    FLIGHT_NUMBER,
    FLIGHT_TIME,
    SECTOR,
    F_CAPACITY,
    F_TRANSFER_BOOKING,
    F_DIRECT_BOOKING,
    J_CAPACITY,
    J_TRANSFER_BOOKING,
    J_DIRECT_BOOKING,
    FJ_CAPACITY,
    FJ_TRANSFER_BOOKING,
    FJ_DIRECT_BOOKING,
    W_CAPACITY,
    W_TRANSFER_BOOKING,
    W_DIRECT_BOOKING,
    Y_CAPACITY,
    Y_TRANSFER_BOOKING,
    Y_DIRECT_BOOKING,
    DIRECTION,
    FJ_FRCST,
    Y_FRCST,
    Y_CONNECTING_FRCST,
    Y_NON_CONNECTING_FRCST,
    CASE 
        WHEN COUNT(DISTINCT SECTOR)
             OVER (PARTITION BY FLIGHT_NUMBER, FLIGHT_DATE, FLIGHT_TIME, DIRECTION, FILE_DATE) > 1
        THEN 1 ELSE 0
    END AS MULTI_SECT_FLAG,
    FILE_DATE,
    ATTACHMENT_NAME,
    _FIVETRAN_SYNCED,
    _FIVETRAN_DELETED,
    _FILE,
    _LINE,
    _MODIFIED
FROM HIST_FINAL
),

EK_PREP AS (
    SELECT
        B.*,
        TRIM(FLIGHT_NUMBER)AS FLIGHT_NUMBER_CLEAN,

        UPPER(DIRECTION) AS FLIGHT_DIRECTION_STD,

        DATEADD(
            HOUR,
            -4,
            DATEADD(
                SECOND,
                DATEDIFF(SECOND, TIME '00:00:00', FLIGHT_TIME),
                FLIGHT_DATE
            )
        ) AS SCHEDULED_DATETIME_UTC

    FROM BASE_DATA B
    WHERE Y_TRANSFER_BOOKING IS NOT NULL
      AND Y_CAPACITY IS NOT NULL
      AND Y_DIRECT_BOOKING IS NOT NULL
      AND DIRECTION IS NOT NULL
),
-- select * from EK_PREP 
/* =====================================================
   DEDUPLICATE ACL ON AIRCRAFT COMBINATION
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


SELECT
    E.FLIGHT_DATE,
    E.FLIGHT_NUMBER,
    E.FLIGHT_TIME,
    E.SECTOR,
    coalesce(A.AIRCRAFT_SIZE_CODE_ICAO, fe.AIRCRAFT_SIZE_CODE_ICAO) as AIRCRAFT_SIZE_CODE_ICAO ,
    coalesce(A.AIRCRAFT_TYPE_ICAO, fe.AIRCRAFT_TYPE_ICAO) as AIRCRAFT_TYPE_ICAO, 
    A.SEAT_COUNT,
    E.F_CAPACITY,
    E.F_TRANSFER_BOOKING,
    E.F_DIRECT_BOOKING,
    E.J_CAPACITY,
    E.J_TRANSFER_BOOKING,
    E.J_DIRECT_BOOKING,
    E.FJ_CAPACITY,
    E.FJ_TRANSFER_BOOKING,
    E.FJ_DIRECT_BOOKING,
    E.W_CAPACITY,
    E.W_TRANSFER_BOOKING,
    E.W_DIRECT_BOOKING,
    E.Y_CAPACITY,
    E.Y_TRANSFER_BOOKING,
    E.Y_DIRECT_BOOKING,
    E.DIRECTION,
    E.FJ_FRCST,
    E.Y_FRCST,
    E.Y_CONNECTING_FRCST,
    E.Y_NON_CONNECTING_FRCST,
    E.MULTI_SECT_FLAG,
    E.FILE_DATE,
    E.ATTACHMENT_NAME,
    E._FIVETRAN_SYNCED,
    E._FIVETRAN_DELETED,
    E._FILE,
    E._LINE,
    E._MODIFIED

FROM EK_PREP E
LEFT JOIN ACL_DEDUP_LATEST A
    ON E.FLIGHT_NUMBER_CLEAN = A.FLIGHT_NUMBER_CLEAN
    AND E.FLIGHT_DIRECTION_STD = A.FLIGHT_DIRECTION
    AND E.SCHEDULED_DATETIME_UTC::date = A.SCHEDULED_DATE_UTC

left join fe_dedup fe 
    ON E.FLIGHT_NUMBER_CLEAN = fe.flight_number
    AND E.FLIGHT_DIRECTION_STD = fe.FLIGHT_DIRECTION
    AND E.SCHEDULED_DATETIME_UTC::date = fe.BLOCK_SCHEDULE_date_UTC 
;

GRANT SELECT ON VIEW DTP_SEMANTIC.BOOKED_LOAD.BOOKEDLOAD_EK_60_VIEW TO ROLE ROLE_FORECASTING_ANALYST;

GRANT SELECT ON VIEW DTP_SEMANTIC.BOOKED_LOAD.BOOKEDLOAD_EK_60_VIEW TO ROLE ROLE_BT_DATA_CHAMPION;