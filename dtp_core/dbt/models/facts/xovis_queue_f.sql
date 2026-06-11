{{
  config(
    materialized='incremental',
    unique_key='hash(concat(area_name_xovis,queue_name,to_varchar(date_time)))',
    incremental_strategy='delete+insert',
    on_schema_change='ignore',
    database='DTP_DATAMART',
    schema='XOVIS'
  )
}}

WITH latest_updates AS (
    SELECT
        MAX(date_time) AS last_update_time
    FROM {{ source('XOVIS','XOVIS_QUEUE_F')}}
),
recent_records AS (
    SELECT 
        q.*
    FROM {{ source('XOVIS_DWTRANS_QUEUE','QINTAB_PIVOTED_QUEUE')}} q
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
        FROM TABLE(GENERATOR(ROWCOUNT => 10000000))
    ) g
        ON g.seq <= r.diff_minutes
),
latest_per_minute AS (
    SELECT 
        PLCE,
        INAM,
        CDAT,
        waitb_value,
        waitf_value,
        WAITDISPLAY_VALUE,
        PROCESSTIME_VALUE,
        OPENLINES_VALUE,
        FORWEXITS_VALUE,
        QUEUELENGTH_VALUE,
        ENTRIES_VALUE,
        THROUGHPUT_VALUE,
        KPI_1_VALUE,
        KPI_2_VALUE,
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
        a.waitb_value,
        a.waitf_value,
        a.WAITDISPLAY_VALUE,
        a.PROCESSTIME_VALUE,
        a.OPENLINES_VALUE,
        a.FORWEXITS_VALUE,
        a.QUEUELENGTH_VALUE,
        a.ENTRIES_VALUE,
        a.THROUGHPUT_VALUE,
        a.KPI_1_VALUE,
        a.KPI_2_VALUE,
        CASE WHEN a.minute_ts IS NULL THEN 'TRUE' ELSE 'FALSE' END AS GAP_FLAG
    FROM expected e
    LEFT JOIN latest_per_minute a
        ON e.PLCE = a.PLCE
        AND e.INAM = a.INAM
        AND e.expected_ts = a.minute_ts
),
regular_areas AS (
    SELECT
        a.date_time,
        a.plce AS area_name_xovis,
        b.terminal,
        b.concourse,
        b.direction,
        b.area_category,
        b.area_sub_category,
        b.product_channel,
        a.inam AS queue_name,
        b.USAGE_OBS,
        b.threshold as threshold,
        a.waitb_value AS waiting_time,
        a.waitf_value AS predicted_waiting_time,
        a.waitdisplay_value AS displayed_waiting_time,
        a.forwexits_value AS passengers_processed,
        a.openlines_value AS open_lines,
        a.queuelength_value AS queue_length,
        a.entries_value AS entries,
        a.throughput_value AS throughput_xovis,
        c.process_area as los_key,
        -- CASE
        --     WHEN area_category = 'Check-In' THEN 
        --         CASE 
        --             WHEN area_sub_category = 'Premium' AND terminal = 'T3' 
        --                 THEN 'T3 Premium Check-In (F/J)(No Reference Card)'
        --             WHEN product_channel = 'Self-Service Bag Drop' 
        --                 THEN 'Check-In Bag Drop'
        --             ELSE 'Check-In'
        --         END
        --     WHEN area_category = 'Mohaqiq' THEN 'Mohaqiq'
        --     WHEN area_category = 'Emigration' AND product_channel <> 'Smart Gate' THEN 'Emigration Conventional Gates'
        --     WHEN area_category = 'Emigration' AND product_channel = 'Smart Gate' THEN 'Emigration Smart Gates'
        --     WHEN area_category = 'Departure Security' THEN 'Departure Security'
        --     WHEN area_category = 'Immigration' AND product_channel <> 'Smart Gate' THEN 'Immigration Conventional Gates'
        --     WHEN area_category = 'Immigration' AND product_channel = 'Smart Gate' THEN 'Immigration Smart Gates'
        --     WHEN area_category = 'Transfer Security' THEN 'Transfer Security'
        --     WHEN area_category = 'Taxi Rank' THEN 'Taxi Rank (No Reference Card)'
        -- END AS los_key,
        a.gap_flag AS data_gap,
        DATE_TRUNC('minute', b.valid_from) AS valid_from,
        COALESCE(DATE_TRUNC('minute', b.valid_to), CURRENT_TIMESTAMP) AS valid_to
    FROM source_data a
    LEFT JOIN {{ source('XOVIS','AREA_QUEUE_D')}} b
        ON a.plce = b.area_name_xovis
        AND a.inam = b.queue_name
        LEFT JOIN {{ source('XOVIS','LOS_AREA_PAIR_D')}} c
    ON COALESCE(b.area_category, '')      = COALESCE(c.area_category, '')
    AND COALESCE(b.area_sub_category, '')  = COALESCE(c.area_sub_category, '')
    AND COALESCE(b.product_channel, '')    = COALESCE(c.product_channel, '')
    AND COALESCE(b.area_name_xovis, '')    = COALESCE(c.area_name_xovis, '')
    AND COALESCE(b.queue_name, '')         = COALESCE(c.queue_name, '')
    and a.date_time >= c.dbt_valid_from and a.date_time <= COALESCE(c.dbt_valid_to, '9999-12-31'::timestamp_ntz)
    WHERE (a.plce != 'T2 CI West') or (a.plce = 'T2 CI West' and b.queue_name = 'Flydubai - Oversize Baggage')
),
t2_ci_west AS (
    SELECT
        a.date_time,
        a.plce AS area_name_xovis,
        b.terminal,
        b.concourse,
        b.direction,
        b.area_category,
        b.area_sub_category,
        b.product_channel,
        a.inam AS queue_name,
        case when (b.usage_obs = 'TRUE' and REGEXP_LIKE(b.queue_name, '^[0-9]+$')) or b.usage_obs = 'FALSE' then 'FALSE' else 'TRUE' end as usage_obs,
        b.threshold as threshold,
        a.waitb_value AS waiting_time,
        a.waitf_value AS predicted_waiting_time,
        a.waitdisplay_value AS displayed_waiting_time,
        a.forwexits_value AS passengers_processed,
        a.openlines_value AS open_lines,
        a.queuelength_value AS queue_length,
        a.entries_value AS entries,
        a.throughput_value AS throughput_xovis,
        c.process_area as los_key,
        -- CASE
        --     WHEN area_category = 'Check-In' THEN 
        --         CASE 
        --             WHEN area_sub_category = 'Premium' AND terminal = 'T3' 
        --                 THEN 'T3 Premium Check-In (F/J)(No Reference Card)'
        --             WHEN product_channel = 'Self-Service Bag Drop' 
        --                 THEN 'Check-In Bag Drop'
        --             ELSE 'Check-In'
        --     END 
        -- end AS los_key, 
        a.gap_flag AS data_gap,
        DATE_TRUNC('minute', b.valid_from) AS valid_from,
        COALESCE(DATE_TRUNC('minute', b.valid_to), CURRENT_TIMESTAMP) AS valid_to
    FROM source_data a
    LEFT JOIN {{ source('XOVIS','AREA_QUEUE_D')}} b
        ON a.plce = b.area_name_xovis AND b.USAGE_OBS = 'TRUE' and b.queue_name = 'dynamic'
    LEFT JOIN {{ source('XOVIS','LOS_AREA_PAIR_D')}} c
    ON COALESCE(b.area_category, '')      = COALESCE(c.area_category, '')
    AND COALESCE(b.area_sub_category, '')  = COALESCE(c.area_sub_category, '')
    AND COALESCE(b.product_channel, '')    = COALESCE(c.product_channel, '')
    AND COALESCE(b.area_name_xovis, '')    = COALESCE(c.area_name_xovis, '')
    AND COALESCE(b.queue_name, '')         = COALESCE(c.queue_name, '')
    and a.date_time >= c.dbt_valid_from and a.date_time <= COALESCE(c.dbt_valid_to, '9999-12-31'::timestamp_ntz)
    WHERE a.plce = 'T2 CI West' AND a.inam <> 'Flydubai - Oversize Baggage'
),
overall_t2_ci_west_chk as 
(
    select 
        a.date_time,
        a.area_name_xovis,
        a.terminal,
        a.concourse,
        a.direction,
        a.area_category,
        a.area_sub_category,
        a.product_channel,
        a.queue_name,
        case when a.usage_obs = 'TRUE' and b.usage_obs = 'FALSE' then 'FALSE' when a.usage_obs = 'TRUE' and b.usage_obs = 'TRUE' then 'TRUE' when a.usage_obs = 'FALSE' and b.usage_obs = 'FALSE' then 'FALSE' when a.usage_obs = 'FALSE' and b.usage_obs = 'TRUE' then 'TRUE' else a.usage_obs end as usage_obs,
        a.threshold,
        a.waiting_time,
        a.predicted_waiting_time,
        a.displayed_waiting_time,
        a.passengers_processed,
        a.open_lines,
        a.queue_length,
        a.entries,
        a.throughput_xovis,
        a.los_key,
        a.data_gap,
        a.valid_from,
        a.valid_to
    from t2_ci_west a 
    left join {{ source('XOVIS','AREA_QUEUE_D')}} b 
    on a.area_name_xovis = b.area_name_xovis and a.queue_name = b.queue_name 
),
combined AS (
    SELECT * FROM regular_areas
    UNION ALL
    SELECT * FROM overall_t2_ci_west_chk
)
SELECT
    hash(concat(area_name_xovis,queue_name,to_varchar(date_time))) as queue_fact_key,
    c.*,
    f.dbt_scd_id AS threshold_key,
    f.los_threshold AS level_of_service,
    'YES' as update_flag
FROM combined c
LEFT JOIN {{ source('XOVIS','LOS_THRESHOLD_D')}} f
    ON c.los_key = f.process
    AND TRY_TO_NUMBER(c.waiting_time) >= TRY_TO_NUMBER(f.lower_limit_seconds)
    AND (f.upper_limit_seconds IS NULL OR TRY_TO_NUMBER(c.waiting_time) < TRY_TO_NUMBER(f.upper_limit_seconds))
WHERE c.date_time <= c.valid_to and c.date_time >= c.valid_from