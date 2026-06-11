Create schema if not exists DTP_SEMANTIC.BOOKED_LOAD;

create or replace view DTP_SEMANTIC.BOOKED_LOAD.BOOKEDLOAD_EK_VIEW copy grants (
	FLIGHT_DATE,
	DIRECTION,
	FLIGHT_NUMBER,
	DAY,
	TIME_RANGE,
	SECTOR,
	AIRCRAFT_SIZE_CODE_ICAO,
	AIRCRAFT_TYPE_ICAO,
	SEAT_COUNT,
	FLIGHT_TIME,
	SCHEDULED_DATE_TIME,
	F_DIRECT_BOOKING,
	F_TRANSFER_BOOKING,
	F_TOTAL_BOOKING,
	F_FORECAST,
	J_DIRECT_BOOKING,
	J_TRANSFER_BOOKING,
	J_TOTAL_BOOKING,
	J_FORECAST,
	Y_DIRECT_BOOKING,
	Y_TRANSFER_BOOKING,
	Y_TOTAL_BOOKING,
	Y_FORECAST,
	W_DIRECT_BOOKING,
	W_TRANSFER_BOOKING,
	W_TOTAL_BOOKING,
	W_FORECAST,
	-- FJY_TOTAL_CAP,
	-- FJY_TOTAL_BOOKING,
	MULTI_SECT_FLAG,
	SOURCE_FILE,
	SOURCE_EMAIL,
	FILE_DATE,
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
    FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.EK_BOOKEDLOAD_NO_PK.BOOKEDLOAD_EK_INCREMENTAL
),
INC_LATEST AS (
    SELECT
        DATE::DATE                            AS FLIGHT_DATE,
        DIRECTION                             AS DIRECTION,
        concat( 'EK ', case when length(cast(flight_number as int)) <3 then LPAD(TO_VARCHAR(cast(flight_number as int)), 3, '0') else TO_VARCHAR(cast(flight_number as int)) end)  AS FLIGHT_NUMBER,
        DAY                                   AS DAY,
        TIME_RANGE                            AS TIME_RANGE,
        RIGHT(
            REPLACE(
                REPLACE(SECTOR , 'DXB', ''),
                '-', ''
            ),
            3
        )                                     AS SECTOR,
        TO_TIME(TIME, 'HH24MI')               AS FLIGHT_TIME,
        TO_TIMESTAMP_NTZ(SCHEDULED_DATE_TIME) AS SCHEDULED_DATE_TIME,

        F_OD::NUMBER                          AS F_DIRECT_BOOKING,
        F_CNX::NUMBER                         AS F_TRANSFER_BOOKING,
        F_TOT::NUMBER                         AS F_TOTAL_BOOKING,
        F_FORECAST::NUMBER                    AS F_FORECAST,

        J_OD::NUMBER                          AS J_DIRECT_BOOKING,
        J_CNX::NUMBER                         AS J_TRANSFER_BOOKING,
        J_TOT::NUMBER                         AS J_TOTAL_BOOKING,
        J_FORECAST::NUMBER                    AS J_FORECAST,

        Y_OD::NUMBER                          AS Y_DIRECT_BOOKING,
        Y_TX::NUMBER                          AS Y_TRANSFER_BOOKING,
        Y_TOT::NUMBER                         AS Y_TOTAL_BOOKING,
        Y_FORECAST::NUMBER                    AS Y_FORECAST,

        W_OD::NUMBER                          AS W_DIRECT_BOOKING,
        W_TX::NUMBER                          AS W_TRANSFER_BOOKING,
        W_TOT::NUMBER                         AS W_TOTAL_BOOKING,
        W_FORECAST::NUMBER                    AS W_FORECAST,

        FJY_TOTAL_CAP::NUMBER                 AS FJY_TOTAL_CAP,
        FJY_TOTAL_BOOKING::NUMBER             AS FJY_TOTAL_BOOKING,

        SOURCE_FILE                           AS SOURCE_FILE,
        SOURCE_EMAIL                          AS SOURCE_EMAIL,
        TO_TIMESTAMP_NTZ(FILE_DATE)           AS FILE_DATE,
        TO_TIMESTAMP_NTZ(_FIVETRAN_SYNCED)    AS _FIVETRAN_SYNCED,
        _FIVETRAN_DELETED                     AS _FIVETRAN_DELETED,

        NULL                                  AS _FILE,
        NULL                                  AS _LINE,
        NULL                                  AS _MODIFIED,

        -- Step 4: Remove identical records within one file (incremental) - applied first
        ROW_NUMBER() OVER (
            PARTITION BY
                SOURCE_FILE,
                FILE_DATE,
                DATE,
                DIRECTION,
                FLIGHT_NUMBER,
                DAY,
                TIME_RANGE,
                SECTOR,
                TIME,
                SCHEDULED_DATE_TIME,
                F_OD,
                F_CNX,
                F_TOT,
                F_FORECAST,
                J_OD,
                J_CNX,
                J_TOT,
                J_FORECAST,
                Y_OD,
                Y_TX,
                Y_TOT,
                Y_FORECAST,
                W_OD,
                W_TX,
                W_TOT,
                W_FORECAST,
                FJY_TOTAL_CAP,
                FJY_TOTAL_BOOKING
            ORDER BY FILE_DATE DESC
        ) AS RN_WITHIN_FILE
    FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.EK_BOOKEDLOAD_NO_PK.BOOKEDLOAD_EK_INCREMENTAL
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
                PARTITION BY FILE_DATE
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
INC_CANONICAL_SOURCE AS (
    -- Same file = same after normalize (trim, collapse whitespace, lower). Canonical = value from load with latest FILE_DATE on that day.
    SELECT
        * EXCLUDE (SOURCE_FILE, SOURCE_EMAIL),
        FIRST_VALUE(SOURCE_FILE) OVER (
            PARTITION BY DATE(FILE_DATE), LOWER(TRIM(REGEXP_REPLACE(COALESCE(SOURCE_FILE, ''), '\\s+', '')))
            ORDER BY FILE_DATE DESC
        ) AS SOURCE_FILE,
        FIRST_VALUE(SOURCE_EMAIL) OVER (
            PARTITION BY DATE(FILE_DATE), LOWER(TRIM(REGEXP_REPLACE(COALESCE(SOURCE_EMAIL, ''), '\\s+', '')))
            ORDER BY FILE_DATE DESC
        ) AS SOURCE_EMAIL,
        MAX(FILE_DATE) OVER (
            PARTITION BY DATE(FILE_DATE), LOWER(TRIM(REGEXP_REPLACE(COALESCE(SOURCE_FILE, ''), '\\s+', '')))
        ) AS _MAX_FILE_DATE_DAY
    FROM INC_ONE_SOURCE_PER_FILE_DATE
),
INC_LATEST_LOAD_ONLY AS (
    SELECT * EXCLUDE (_MAX_FILE_DATE_DAY)
    FROM INC_CANONICAL_SOURCE
    WHERE FILE_DATE = _MAX_FILE_DATE_DAY
),
INC_DAY_DEDUP AS (
    -- Step 2: Deduplicate incremental - within one calendar day, take latest file date per business key and source (already canonical)
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY
                DATE(FILE_DATE),
                FLIGHT_DATE,
                DIRECTION,
                FLIGHT_NUMBER,
                DAY,
                TIME_RANGE,
                SECTOR,
                FLIGHT_TIME,
                SCHEDULED_DATE_TIME,
                F_DIRECT_BOOKING,
                F_TRANSFER_BOOKING,
                F_TOTAL_BOOKING,
                F_FORECAST,
                J_DIRECT_BOOKING,
                J_TRANSFER_BOOKING,
                J_TOTAL_BOOKING,
                J_FORECAST,
                Y_DIRECT_BOOKING,
                Y_TRANSFER_BOOKING,
                Y_TOTAL_BOOKING,
                Y_FORECAST,
                W_DIRECT_BOOKING,
                W_TRANSFER_BOOKING,
                W_TOTAL_BOOKING,
                W_FORECAST,
                FJY_TOTAL_CAP,
                FJY_TOTAL_BOOKING,
                SOURCE_FILE,
                SOURCE_EMAIL
            ORDER BY FILE_DATE DESC
        ) AS RN_EMAIL
    FROM INC_LATEST_LOAD_ONLY
),
INC_FINAL AS (
    -- Step 2: Apply incremental deduplication - latest file date per calendar day
    SELECT *
    FROM INC_DAY_DEDUP
    WHERE RN_EMAIL = 1
),

HIST_RAW AS (
    SELECT
        DATE::DATE                            AS FLIGHT_DATE,
        DIRECTION                             AS DIRECTION,
        concat( 'EK ', case when length(cast(flight_number as int)) <3 then LPAD(TO_VARCHAR(cast(flight_number as int)), 3, '0') else TO_VARCHAR(cast(flight_number as int)) end)  AS FLIGHT_NUMBER,
        DAY                                   AS DAY,
        TIME_RANGE                            AS TIME_RANGE,
        RIGHT(
            REPLACE(
                REPLACE(SECTOR , 'DXB', ''),
                '-', ''
            ),
            3
        )                                     AS SECTOR,
        CASE
            WHEN TIME IS NULL OR TIME = ''
                THEN NULL
            ELSE TO_TIME(TIME, 'HH24MI')
        END                                   AS FLIGHT_TIME,
        TO_TIMESTAMP_NTZ(SCHEDULED_DATE_TIME) AS SCHEDULED_DATE_TIME,

        F_OD::NUMBER                          AS F_DIRECT_BOOKING,
        F_CNX::NUMBER                         AS F_TRANSFER_BOOKING,
        F_TOT::NUMBER                         AS F_TOTAL_BOOKING,
        F_FORECAST::NUMBER                    AS F_FORECAST,

        J_OD::NUMBER                          AS J_DIRECT_BOOKING,
        J_CNX::NUMBER                         AS J_TRANSFER_BOOKING,
        J_TOT::NUMBER                         AS J_TOTAL_BOOKING,
        J_FORECAST::NUMBER                    AS J_FORECAST,

        Y_OD::NUMBER                          AS Y_DIRECT_BOOKING,
        Y_TX::NUMBER                          AS Y_TRANSFER_BOOKING,
        Y_TOT::NUMBER                         AS Y_TOTAL_BOOKING,
        Y_FORECAST::NUMBER                    AS Y_FORECAST,

        W_OD::NUMBER                          AS W_DIRECT_BOOKING,
        W_TX::NUMBER                          AS W_TRANSFER_BOOKING,
        W_TOT::NUMBER                         AS W_TOTAL_BOOKING,
        W_FORECAST::NUMBER                    AS W_FORECAST,

        FJY_TOTAL_CAP::NUMBER                 AS FJY_TOTAL_CAP,
        FJY_TOTAL_BOOKING::NUMBER             AS FJY_TOTAL_BOOKING,

        SOURCE_FILE                           AS SOURCE_FILE,
        NULL                                  AS SOURCE_EMAIL,
        TO_TIMESTAMP_NTZ(FILE_DATE)           AS FILE_DATE,
        TO_TIMESTAMP_NTZ(_FIVETRAN_SYNCED)    AS _FIVETRAN_SYNCED,
        NULL                                  AS _FIVETRAN_DELETED,

        _FILE                                 AS _FILE,
        _LINE                                 AS _LINE,
        TO_TIMESTAMP_NTZ(_MODIFIED)           AS _MODIFIED,
        -- Step 4: Remove identical records within one file (historical) - applied first
        ROW_NUMBER() OVER (
            PARTITION BY
                SOURCE_FILE,
                DATE,
                DIRECTION,
                FLIGHT_NUMBER,
                DAY,
                TIME_RANGE,
                SECTOR,
                TIME,
                SCHEDULED_DATE_TIME,
                F_OD,
                F_CNX,
                F_TOT,
                F_FORECAST,
                J_OD,
                J_CNX,
                J_TOT,
                J_FORECAST,
                Y_OD,
                Y_TX,
                Y_TOT,
                Y_FORECAST,
                W_OD,
                W_TX,
                W_TOT,
                W_FORECAST,
                FJY_TOTAL_CAP,
                FJY_TOTAL_BOOKING
            ORDER BY _MODIFIED DESC NULLS LAST, FILE_DATE DESC
        ) AS RN_WITHIN_FILE
    FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.EK_BOOKEDLOAD.BOOKEDLOAD_EK_HISTORICAL
    CROSS JOIN INC_CUTOFF
    WHERE DATE(FILE_DATE) < INC_CUTOFF.CUTOFF_DATE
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
HIST_SAME_FILE_MOD AS (
    -- Step 3: Handle same filename (lowercase) + same modified date - keep only one
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY
                LOWER(SOURCE_FILE),
                DATE(_MODIFIED),
                FLIGHT_DATE,
                DIRECTION,
                FLIGHT_NUMBER,
                DAY,
                TIME_RANGE,
                SECTOR,
                FLIGHT_TIME,
                SCHEDULED_DATE_TIME,
                F_DIRECT_BOOKING,
                F_TRANSFER_BOOKING,
                F_TOTAL_BOOKING,
                F_FORECAST,
                J_DIRECT_BOOKING,
                J_TRANSFER_BOOKING,
                J_TOTAL_BOOKING,
                J_FORECAST,
                Y_DIRECT_BOOKING,
                Y_TRANSFER_BOOKING,
                Y_TOTAL_BOOKING,
                Y_FORECAST,
                W_DIRECT_BOOKING,
                W_TRANSFER_BOOKING,
                W_TOTAL_BOOKING,
                W_FORECAST,
                FJY_TOTAL_CAP,
                FJY_TOTAL_BOOKING
            ORDER BY _MODIFIED DESC NULLS LAST, FILE_DATE DESC
        ) AS RN_SAME_FILE_MOD
    FROM HIST_ONE_SOURCE_PER_FILE_DATE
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
                DIRECTION,
                FLIGHT_NUMBER,
                DAY,
                TIME_RANGE,
                SECTOR,
                FLIGHT_TIME,
                SCHEDULED_DATE_TIME,
                F_DIRECT_BOOKING,
                F_TRANSFER_BOOKING,
                F_TOTAL_BOOKING,
                F_FORECAST,
                J_DIRECT_BOOKING,
                J_TRANSFER_BOOKING,
                J_TOTAL_BOOKING,
                J_FORECAST,
                Y_DIRECT_BOOKING,
                Y_TRANSFER_BOOKING,
                Y_TOTAL_BOOKING,
                Y_FORECAST,
                W_DIRECT_BOOKING,
                W_TRANSFER_BOOKING,
                W_TOTAL_BOOKING,
                W_FORECAST,
                FJY_TOTAL_CAP,
                FJY_TOTAL_BOOKING,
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
    FLIGHT_DATE,
    DIRECTION,
    FLIGHT_NUMBER,
    DAY,
    TIME_RANGE,
    SECTOR,
    FLIGHT_TIME,
    SCHEDULED_DATE_TIME,
    F_DIRECT_BOOKING,
    F_TRANSFER_BOOKING,
    F_TOTAL_BOOKING,
    F_FORECAST,
    J_DIRECT_BOOKING,
    J_TRANSFER_BOOKING,
    J_TOTAL_BOOKING,
    J_FORECAST,
    Y_DIRECT_BOOKING,
    Y_TRANSFER_BOOKING,
    Y_TOTAL_BOOKING,
    Y_FORECAST,
    W_DIRECT_BOOKING,
    W_TRANSFER_BOOKING,
    W_TOTAL_BOOKING,
    W_FORECAST,
    FJY_TOTAL_CAP,
    FJY_TOTAL_BOOKING,
    CASE 
        WHEN COUNT(DISTINCT SECTOR)
             OVER (PARTITION BY FLIGHT_NUMBER, DIRECTION, FLIGHT_DATE, FLIGHT_TIME, FILE_DATE) > 1
        THEN 1 ELSE 0
    END AS MULTI_SECT_FLAG,
    SOURCE_FILE,
    SOURCE_EMAIL,
    FILE_DATE,
    _FIVETRAN_SYNCED,
    _FIVETRAN_DELETED,
    _FILE,
    _LINE,
    _MODIFIED
FROM INC_FINAL

UNION ALL

SELECT
    FLIGHT_DATE,
    DIRECTION,
    FLIGHT_NUMBER,
    DAY,
    TIME_RANGE,
    SECTOR,
    FLIGHT_TIME,
    SCHEDULED_DATE_TIME,
    F_DIRECT_BOOKING,
    F_TRANSFER_BOOKING,
    F_TOTAL_BOOKING,
    F_FORECAST,
    J_DIRECT_BOOKING,
    J_TRANSFER_BOOKING,
    J_TOTAL_BOOKING,
    J_FORECAST,
    Y_DIRECT_BOOKING,
    Y_TRANSFER_BOOKING,
    Y_TOTAL_BOOKING,
    Y_FORECAST,
    W_DIRECT_BOOKING,
    W_TRANSFER_BOOKING,
    W_TOTAL_BOOKING,
    W_FORECAST,
    FJY_TOTAL_CAP,
    FJY_TOTAL_BOOKING,
    CASE 
        WHEN COUNT(DISTINCT SECTOR)
             OVER (PARTITION BY FLIGHT_NUMBER, DIRECTION, FLIGHT_DATE, FLIGHT_TIME, FILE_DATE) > 1
        THEN 1 ELSE 0
    END AS MULTI_SECT_FLAG,
    SOURCE_FILE,
    SOURCE_EMAIL,
    FILE_DATE,
    _FIVETRAN_SYNCED,
    _FIVETRAN_DELETED,
    _FILE,
    _LINE,
    _MODIFIED
FROM HIST_FINAL

)
,
/* =====================================================
   PREPARE BASE DATA (convert to UTC)
   ===================================================== */

EK_PREP AS (
    SELECT
        B.*,
        TRIM(FLIGHT_NUMBER) AS FLIGHT_NUMBER_CLEAN,

        DATEADD(HOUR, -4, SCHEDULED_DATE_TIME) AS SCHEDULED_DATETIME_UTC

    FROM BASE_DATA B
),

/* =====================================================
   DEDUPLICATE ACL ON UNIQUE AIRCRAFT COMBO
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
    E.FLIGHT_DATE,
    E.DIRECTION,
    E.FLIGHT_NUMBER,
    E.DAY,
    E.TIME_RANGE,
    E.SECTOR,
    coalesce(A.AIRCRAFT_SIZE_CODE_ICAO, fe.AIRCRAFT_SIZE_CODE_ICAO) as AIRCRAFT_SIZE_CODE_ICAO ,
    coalesce(A.AIRCRAFT_TYPE_ICAO, fe.AIRCRAFT_TYPE_ICAO) as AIRCRAFT_TYPE_ICAO, 
    A.SEAT_COUNT,
    E.FLIGHT_TIME,
    E.SCHEDULED_DATE_TIME,
    E.F_DIRECT_BOOKING,
    E.F_TRANSFER_BOOKING,
    E.F_TOTAL_BOOKING,
    E.F_FORECAST,
    E.J_DIRECT_BOOKING,
    E.J_TRANSFER_BOOKING,
    E.J_TOTAL_BOOKING,
    E.J_FORECAST,
    E.Y_DIRECT_BOOKING,
    E.Y_TRANSFER_BOOKING,
    E.Y_TOTAL_BOOKING,
    E.Y_FORECAST,
    E.W_DIRECT_BOOKING,
    E.W_TRANSFER_BOOKING,
    E.W_TOTAL_BOOKING,
    E.W_FORECAST,
    -- E.FJY_TOTAL_CAP,
    -- E.FJY_TOTAL_BOOKING,
    E.MULTI_SECT_FLAG,
    E.SOURCE_FILE,
    E.SOURCE_EMAIL,
    E.FILE_DATE,
    E._FIVETRAN_SYNCED,
    E._FIVETRAN_DELETED,
    E._FILE,
    E._LINE,
    E._MODIFIED

FROM EK_PREP E
LEFT JOIN ACL_DEDUP_LATEST A
    ON E.FLIGHT_NUMBER_CLEAN = A.FLIGHT_NUMBER_CLEAN
    AND E.DIRECTION = A.FLIGHT_DIRECTION
    AND E.SCHEDULED_DATETIME_UTC::DATE = A.SCHEDULED_DATE_UTC

left join fe_dedup fe 
    ON E.FLIGHT_NUMBER_CLEAN = fe.flight_number
    AND E.DIRECTION = fe.FLIGHT_DIRECTION
    AND E.SCHEDULED_DATETIME_UTC::date = fe.BLOCK_SCHEDULE_date_UTC 
;

GRANT SELECT ON VIEW DTP_SEMANTIC.BOOKED_LOAD.BOOKEDLOAD_EK_VIEW TO ROLE ROLE_FORECASTING_ANALYST;

GRANT SELECT ON VIEW DTP_SEMANTIC.BOOKED_LOAD.BOOKEDLOAD_EK_VIEW TO ROLE ROLE_BT_DATA_CHAMPION;