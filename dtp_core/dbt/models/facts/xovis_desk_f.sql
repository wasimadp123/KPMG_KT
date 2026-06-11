{{
  config(
    materialized='incremental',
    unique_key='hash(concat(area_name_xovis,desk_name,to_varchar(date_time)))',
    incremental_strategy='delete+insert',
    on_schema_change='ignore',
    database='DTP_DATAMART',
    schema='XOVIS'
  )
}}

WITH latest_updates AS (
    SELECT
        MAX(date_time) AS last_update_time
    FROM {{ source('XOVIS','XOVIS_DESK_F')}}
),
recent_records AS (
    SELECT 
        q.*
    FROM {{ source('XOVIS_DWTRANS_DESK','QINTAB_PIVOTED_DESK')}} q
    INNER JOIN latest_updates lu
        ON q.cdat >= lu.last_update_time
),
ranges AS (
    SELECT
        PLCE,
        INAM,
        DATE_TRUNC('minute', MIN(CDAT)) AS min_ts,
        DATE_TRUNC('minute', MAX(CDAT)) AS max_ts,
        DATEDIFF('minute', MIN(CDAT), MAX(CDAT)) AS diff_minutes
    FROM recent_records
    GROUP BY PLCE, INAM
),
expected AS (
    SELECT
        r.PLCE,
        r.INAM,
        DATEADD('minute', g.seq, r.min_ts) AS expected_ts
    FROM ranges r
    JOIN LATERAL (
        SELECT seq4() AS seq
        FROM TABLE(GENERATOR(ROWCOUNT => 20000000))
    ) g
        ON g.seq <= r.diff_minutes
),
latest_per_minute AS (
    SELECT 
        PLCE,
        INAM,
        CDAT,
        FORWEXITS_VALUE,
        ISOPEN_VALUE,
        CAPACITY_VALUE,
        QUEUENAME_VALUE,
        DAYOPENTIME_VALUE,
        DAYPAXTOTAL_VALUE,
        DATE_TRUNC('minute', CDAT) AS minute_ts
    FROM recent_records
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY PLCE, INAM, DATE_TRUNC('minute', CDAT)
        ORDER BY CDAT DESC
    ) = 1
),
source_data AS (
    SELECT
        e.expected_ts AS date_time,
        e.PLCE,
        e.INAM,
        a.FORWEXITS_VALUE,
        a.isopen_value,
        a.capacity_value,
        a.queuename_value,
        a.dayopentime_value,
        a.daypaxtotal_value,
        CASE WHEN a.minute_ts IS NULL THEN 'TRUE' ELSE 'FALSE' END AS GAP_FLAG
    FROM expected e
    LEFT JOIN latest_per_minute a
        ON e.PLCE = a.PLCE
        AND e.INAM = a.INAM
        AND e.expected_ts = a.minute_ts
),
regular_areas AS (
    SELECT
        b.dbt_scd_id AS area_key,
        a.date_time,
        a.plce AS area_name_xovis,
        b.terminal,
        b.concourse,
        b.direction,
        b.area_category,
        b.area_sub_category,
        b.product_channel,
        a.inam AS desk_name,
        b.usage_obs,
        b.threshold as threshold,
        a.forwexits_value as passengers_processed,
        a.isopen_value as IsOpen,
        a.capacity_value as Capacity_pax_hour,
        a.queuename_value as Queue_Name_Xovis,
        a.dayopentime_value as Day_Open_Time,
        a.daypaxtotal_value as Day_Pax_Total,
        a.gap_flag AS data_gap,
        DATE_TRUNC('minute', b.valid_from_xovis) AS valid_from_xovis,
        COALESCE(DATE_TRUNC('minute', b.valid_to_xovis), CURRENT_TIMESTAMP) AS valid_to_xovis
    FROM source_data a
    LEFT JOIN {{ source('XOVIS','AREA_DESK_D')}} b
        ON a.plce = b.area_name_xovis
        AND a.inam = b.desk_name
)
SELECT
    hash(concat(area_name_xovis,desk_name,to_varchar(date_time))) as desk_fact_key,
    c.*,
    'YES' as update_flag
FROM regular_areas c
WHERE c.date_time <= c.valid_to_xovis and c.date_time >= c.valid_from_xovis

