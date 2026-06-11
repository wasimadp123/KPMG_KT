{{
    config(
        materialized='ephemeral'
    )
}}

{%- set _is_incremental = false -%}
{%- set _historical_start_date = '1900-01-01' -%}
{%- if execute and not flags.FULL_REFRESH -%}
    {%- set parent_relation = adapter.get_relation
    (
        database='DTP_DATAMART',
        schema='CORPORATE_KPI',
        identifier='KPI_REPOSITORY_F'
    ) -%}
    {%- if parent_relation is not none -%}
        {%- set count_query -%}
            SELECT COUNT(*) AS cnt
            from {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_REPOSITORY_F') }}
            WHERE KPI_ID IN ( select distinct KPI_ID from {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_TYPES_D') }}
                              where KPI_TYPE_TECHNICAL = 'Passenger Flow KPI'
            )
        {%- endset -%}
        {%- set results = run_query(count_query) -%}
        {%- if results and results.columns[0].values()[0] > 0 -%}
            {%- set _is_incremental = true -%}
        {%- endif -%}
    {%- endif -%}
{%- endif %}

-- Start of SQL query
WITH
pax_flow_data_check AS (
    {% if _is_incremental %}
        -- Incremental: 
        SELECT a.*
--CASE WHEN open_lines>0 THEN passengers_processed/open_lines ELSE 0 END AS pax_lines_ratio
FROM {{ source('XOVIS_SEMANTIC','XOVIS_QUEUE_T') }} a
WHERE 1=1
AND a.date_time > (
    SELECT CAST(MAX(event_date) AS TIMESTAMP_NTZ) + INTERVAL '23 HOUR' + INTERVAL '59 MINUTE'
FROM {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_REPOSITORY_F') }} 
where KPI_ID IN (
        select distinct KPI_ID from {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_TYPES_D') }}
        where KPI_TYPE_TECHNICAL = 'Passenger Flow KPI'
))
AND (
a.area_category IN (
'Immigration',
'Emigration',
'Transfer Security',
'Departure Security'
)
OR a.area_name_xovis LIKE '%T2 CI%'  
) 

    {% else %}
        -- Historical: 
                SELECT a.*--,
        --CASE WHEN open_lines>0 THEN passengers_processed/open_lines ELSE 0 END AS pax_lines_ratio
        FROM {{ source('XOVIS_SEMANTIC','XOVIS_QUEUE_T') }} a
        WHERE 1=1
        AND (
        a.area_category IN (
        'Immigration',
        'Emigration',
        'Transfer Security',
        'Departure Security'
        )
        OR a.area_name_xovis LIKE '%T2 CI%'
        )  
    {% endif %}
),
pax_flow_data AS (
select * from pax_flow_data_check where date(date_time) < CURRENT_DATE()
),
 
/* ------------------- AGGREGATION ------------------- */

agg_all AS (

SELECT
bucket_interval,
grain,
event_date,
time_bucket,
area_name_xovis,
queue_name,
terminal,
concourse,
direction,
area_category,
area_sub_category,
product_channel,

CAST(ROUND(SUM(
CASE WHEN level_of_service='5' AND passengers_processed>0
THEN passengers_processed ELSE 0 END
),2) AS NUMBER(38,2)) AS los_value_5,

CAST(ROUND(SUM(
CASE WHEN level_of_service='4' AND passengers_processed>0
THEN passengers_processed ELSE 0 END
),2) AS NUMBER(38,2)) AS los_value_4,

CAST(ROUND(SUM(
CASE WHEN level_of_service='3' AND passengers_processed>0
THEN passengers_processed ELSE 0 END
),2) AS NUMBER(38,2)) AS los_value_3,

CAST(ROUND(SUM(
CASE WHEN level_of_service='2' AND passengers_processed>0
THEN passengers_processed ELSE 0 END
),2) AS NUMBER(38,2)) AS los_value_2,

CAST(ROUND(SUM(
CASE WHEN level_of_service='1' AND passengers_processed>0
THEN passengers_processed ELSE 0 END
),2) AS NUMBER(38,2)) AS los_value_1,

CAST(ROUND(SUM(
CASE WHEN level_of_service IN ('3','4','5') AND passengers_processed>0
THEN passengers_processed ELSE 0 END
),2) AS NUMBER(38,2)) AS los_value,

CAST(ROUND(COALESCE(SUM(passengers_processed),0),2) AS NUMBER(38,2)) AS total_pax_processed,

CAST(ROUND(
SUM(waiting_time_seconds * passengers_processed)
,2) AS NUMBER(38,2)) AS waiting_time_value,

CAST(ROUND(SUM(queue_length),2) AS NUMBER(38,2)) AS queue_length_value,

CAST(ROUND(SUM(
case when passengers_processed_edge_case_flag = 'FALSE' and open_lines > 0
THEN open_lines ELSE 0 END
),2) AS NUMBER(38,2)) as open_lines_value,

CAST(ROUND(SUM(
case when passengers_processed_edge_case_flag = 'FALSE' and open_lines > 0
THEN passengers_processed ELSE 0 END
),2) AS NUMBER(38,2)) as passengers_processed_value

FROM (

SELECT
5 AS bucket_interval,
'5 MIN' AS grain,
DATE(date_time) AS event_date,
DATEADD(MINUTE,-MOD(DATE_PART(MINUTE,date_time),5),DATE_TRUNC('MINUTE',date_time)) AS time_bucket,
*
FROM pax_flow_data

UNION ALL

SELECT
15,
'15 MIN',
DATE(date_time),
DATEADD(MINUTE,-MOD(DATE_PART(MINUTE,date_time),15),DATE_TRUNC('MINUTE',date_time)),
*
FROM pax_flow_data

UNION ALL

SELECT
30,
'30 MIN',
DATE(date_time),
DATEADD(MINUTE,-MOD(DATE_PART(MINUTE,date_time),30),DATE_TRUNC('MINUTE',date_time)),
*
FROM pax_flow_data

UNION ALL

SELECT
60,
'60 MIN',
DATE(date_time),
DATE_TRUNC('HOUR',date_time),
*
FROM pax_flow_data

) base

GROUP BY
bucket_interval,
grain,
event_date,
time_bucket,
area_name_xovis,
queue_name,
terminal,
concourse,
direction,
area_category,
area_sub_category,
product_channel

),

/* ------------------- PASSENGER DEMAND FORECAST ------------------- */

demand_forecast_data_historic AS (

SELECT *
FROM {{ source('PASSENGER_DEMAND_FORECAST', 'DEMANDFORECASTBYWEEK') }}
WHERE scheduled_datetime >= '2023-09-01 00:00:00'

QUALIFY ROW_NUMBER() OVER (
PARTITION BY scheduled_datetime,terminal,DATE(datecreated),DATE(dateuploaded)
ORDER BY dateuploaded DESC,datecreated DESC
)=1

),

demand_forecast_data_incremental_T1 AS (

SELECT *
FROM {{ source('PASSENGER_DEMAND_FORECAST_INCREMENTAL', 'DXB_T_1_5_MIN_DEMAND') }}
WHERE CAST(date_time AS TIMESTAMP_NTZ) > (select MAX(CAST(scheduled_datetime AS TIMESTAMP_NTZ)) from demand_forecast_data_historic where terminal = 'T1')

QUALIFY ROW_NUMBER() OVER (
PARTITION BY date_time
ORDER BY _modified DESC
)=1

),

demand_forecast_data_incremental_T2 AS (

SELECT *
FROM {{ source('PASSENGER_DEMAND_FORECAST_INCREMENTAL', 'DXB_T_2_5_MIN_DEMAND') }}
WHERE CAST(date_time AS TIMESTAMP_NTZ) > (select MAX(CAST(scheduled_datetime AS TIMESTAMP_NTZ)) from demand_forecast_data_historic where terminal = 'T2')

QUALIFY ROW_NUMBER() OVER (
PARTITION BY date_time
ORDER BY _modified DESC
)=1

),

demand_forecast_data_incremental_T3 AS (

SELECT *
FROM {{ source('PASSENGER_DEMAND_FORECAST_INCREMENTAL', 'DXB_T_3_5_MIN_DEMAND') }}
WHERE CAST(date_time AS TIMESTAMP_NTZ) > (select MAX(CAST(scheduled_datetime AS TIMESTAMP_NTZ)) from demand_forecast_data_historic where terminal = 'T3')

QUALIFY ROW_NUMBER() OVER (
PARTITION BY date_time
ORDER BY _modified DESC
)=1

),

incremental_forecast_t1 as (
    select 
    CAST(date_time AS TIMESTAMP_NTZ) AS scheduled_datetime,
    'T1' as terminal,
    _modified as dateuploaded,
    arrival_demand as arrival_total,
    transfer_demand as transfer_total,
    departure_demand as departure_total
    FROM demand_forecast_data_incremental_T1
),

incremental_forecast_t2 as (
    select 
    CAST(date_time AS TIMESTAMP_NTZ) AS scheduled_datetime,
    'T2' as terminal,
    _modified as dateuploaded,
    ZEROIFNULL(arrival_demand) + ZEROIFNULL(OAL_ARRIVAL_DEMAND) + ZEROIFNULL(FZ_ARRIVAL_DEMAND) as arrival_total,
    ZEROIFNULL(transfer_demand) + ZEROIFNULL(OAL_TRANSFER_DEMAND) + ZEROIFNULL(FZ_TRANSFER_DEMAND) as transfer_total,
    ZEROIFNULL(departure_demand) + ZEROIFNULL(OAL_DEPARTURE_DEMAND) + ZEROIFNULL(FZ_DEPARTURE_DEMAND) as departure_total
    FROM demand_forecast_data_incremental_T2
),

incremental_forecast_t3 as (
    select 
    CAST(date_time AS TIMESTAMP_NTZ) AS scheduled_datetime,
    'T3' as terminal,
    _modified as dateuploaded,
    ZEROIFNULL(arrival_demand) + ZEROIFNULL(ARRIVAL_DEMAND_Y) + ZEROIFNULL(ARRIVAL_DEMAND_F_J) as arrival_total,
    ZEROIFNULL(transfer_demand) + ZEROIFNULL(TRANSFER_DEMAND_Y) + ZEROIFNULL(TRANSFER_DEMAND_F_J) as transfer_total,
    ZEROIFNULL(departure_demand) + ZEROIFNULL(DEPARTURE_DEMAND_Y) + ZEROIFNULL(DEPARTURE_DEMAND_F_J) as departure_total
    FROM demand_forecast_data_incremental_T3
),

adjusted_forecast AS (

SELECT
CAST(scheduled_datetime AS TIMESTAMP_NTZ) AS scheduled_datetime,
terminal, 
CAST(dateuploaded AS TIMESTAMP_NTZ) AS dateuploaded,

CASE
WHEN terminal='T1' THEN arrival_demand
WHEN terminal='T2' THEN arrival_demand+ZEROIFNULL(fz_arrival_demand)
WHEN terminal='T3' THEN arrival_demand+ZEROIFNULL(ek_arrival_demand)
END AS arrival_total,

CASE
WHEN terminal='T1' THEN transfer_demand
WHEN terminal='T2' THEN transfer_demand+ZEROIFNULL(fz_transfer_demand)
WHEN terminal='T3' THEN transfer_demand+ZEROIFNULL(ek_transfer_demand)
END AS transfer_total,

CASE
WHEN terminal='T1' THEN departure_demand
WHEN terminal='T2' THEN departure_demand+ZEROIFNULL(fz_departure_demand)
WHEN terminal='T3' THEN departure_demand+ZEROIFNULL(ek_departure_demand)
END AS departure_total

FROM demand_forecast_data_historic

UNION ALL

SELECT 
    scheduled_datetime,
    terminal,
    CAST(dateuploaded AS TIMESTAMP_NTZ) AS dateuploaded,
    arrival_total,
    transfer_total,
    departure_total
 FROM incremental_forecast_t1

UNION ALL

SELECT 
    scheduled_datetime,
    terminal,
    CAST(dateuploaded AS TIMESTAMP_NTZ) AS dateuploaded,
    arrival_total,
    transfer_total,
    departure_total
 FROM incremental_forecast_t2

UNION ALL

SELECT 
    scheduled_datetime,
    terminal,
    CAST(dateuploaded AS TIMESTAMP_NTZ) AS dateuploaded,
    arrival_total,
    transfer_total,
    departure_total
 FROM incremental_forecast_t3

),

unpivot_demand_forecast_data AS (

SELECT *
FROM adjusted_forecast

UNPIVOT (
demand_value FOR demand_type IN (
arrival_total,
transfer_total,
departure_total
)
)
),

/* ------------------- 5 MIN JOIN ------------------- */

base_5min AS (

SELECT
a.event_date,
a.time_bucket,
a.terminal,
a.concourse,
a.direction,
a.area_category,
a.direction AS area_sub_category,

CONCAT(
'D-',
DATEDIFF('day',b.dateuploaded,a.event_date)
) AS product_channel,

sum(a.total_pax_processed) as total_pax_processed ,
b.demand_value

FROM (SELECT * FROM agg_all WHERE grain='5 MIN') a

LEFT JOIN unpivot_demand_forecast_data b
ON CAST(a.time_bucket AS TIMESTAMP_NTZ)=CAST(b.scheduled_datetime AS TIMESTAMP_NTZ)
AND a.terminal=b.terminal
AND (
(b.demand_type='ARRIVAL_TOTAL' AND a.area_category='Immigration')
OR
(b.demand_type='TRANSFER_TOTAL' AND a.area_category='Transfer Security')
OR
(b.demand_type='DEPARTURE_TOTAL' AND a.area_category IN ('Emigration','Departure Security'))
)
group by all
),

/* ------------------- GRAINS ------------------- */

all_grains AS (

SELECT
event_date,
time_bucket,
terminal,
concourse,
direction,
area_category,
area_sub_category,
product_channel,
grain,
SUM(pax_total) AS pax_total,
SUM(demand_value) AS demand_value

FROM (

SELECT
event_date,
time_bucket,
terminal,
concourse,
direction,
area_category,
area_sub_category,
product_channel,
'5 MIN' AS grain,
total_pax_processed AS pax_total,
demand_value
FROM base_5min

UNION ALL

SELECT
event_date,
DATEADD(MINUTE,-MOD(DATE_PART(MINUTE,time_bucket),15),DATE_TRUNC('MINUTE',time_bucket)),
terminal,
concourse,
direction,
area_category,
area_sub_category,
product_channel,
'15 MIN',
total_pax_processed,
demand_value
FROM base_5min

UNION ALL

SELECT
event_date,
DATEADD(MINUTE,-MOD(DATE_PART(MINUTE,time_bucket),30),DATE_TRUNC('MINUTE',time_bucket)),
terminal,
concourse,
direction,
area_category,
area_sub_category,
product_channel,
'30 MIN',
total_pax_processed,
demand_value
FROM base_5min

UNION ALL

SELECT
event_date,
DATE_TRUNC('HOUR',time_bucket),
terminal,
concourse,
direction,
area_category,
area_sub_category,
product_channel,
'60 MIN',
total_pax_processed,
demand_value
FROM base_5min

) t

GROUP BY
event_date,
time_bucket,
terminal,
concourse,
direction,
area_category,
area_sub_category,
product_channel,
grain

),

/* ------------------- FINAL BASE ------------------- */

final_base AS (

SELECT
event_date,
time_bucket AS date_time,
NULL AS area_name_xovis,
NULL AS queue_name,
terminal,
concourse,
direction,
area_category,
area_sub_category,
product_channel,
grain,

CAST(pax_total AS NUMBER(38,6)) AS passengers_processed_static,
CAST(demand_value AS NUMBER(38,6)) AS demand_forecast_value,
CAST(pax_total-demand_value AS NUMBER(38,6)) AS pax_demand_variance

FROM all_grains

),

/* ------------------- SET 3 ------------------- */

set3 AS (

SELECT
event_date,
date_time,
area_name_xovis,
queue_name,
terminal,
concourse,
direction,
area_category,
area_sub_category,
product_channel,

CASE metric_name
WHEN 'DEMAND_FORECAST_VALUE' THEN 'PASSENGER PROCESSED DEMAND'
WHEN 'PAX_DEMAND_VARIANCE' THEN 'PASSENGER PROCESSED ACTUAL DEMAND VARIANCE'
END AS kpi_name,

grain as time_grain,
value AS numerator,
1 AS denominator,
CURRENT_TIMESTAMP AS load_date

FROM final_base

UNPIVOT (
value FOR metric_name IN (
demand_forecast_value,
pax_demand_variance
)
)

),

/* ------------------- SET 1 ------------------- */

set1 AS (

SELECT
event_date,
time_bucket AS date_time,
area_name_xovis,
queue_name,
terminal,
concourse,
direction,
area_category,
area_sub_category,
product_channel,

CASE metric_name
WHEN 'LOS_VALUE_1' THEN 'LOS 1'
WHEN 'LOS_VALUE_2' THEN 'LOS 2'
WHEN 'LOS_VALUE_3' THEN 'LOS 3'
WHEN 'LOS_VALUE_4' THEN 'LOS 4'
WHEN 'LOS_VALUE_5' THEN 'LOS 5'
WHEN 'LOS_VALUE' THEN 'LOS'
WHEN 'TOTAL_PAX_PROCESSED' THEN 'PASSENGERS PROCESSED'
WHEN 'WAITING_TIME_VALUE' THEN 'WAITING TIME'
WHEN 'QUEUE_LENGTH_VALUE' THEN 'QUEUE LENGTH'
WHEN 'PASSENGERS_PROCESSED_VALUE' THEN 'THROUGHPUT'
WHEN 'OPEN_LINES_VALUE' THEN 'TRANSACTION TIME'
END AS kpi_name,
grain as time_grain,
metric_value AS numerator,

CASE metric_name
WHEN 'LOS_VALUE_1' THEN total_pax_processed_base
WHEN 'LOS_VALUE_2' THEN total_pax_processed_base
WHEN 'LOS_VALUE_3' THEN total_pax_processed_base
WHEN 'LOS_VALUE_4' THEN total_pax_processed_base
WHEN 'LOS_VALUE_5' THEN total_pax_processed_base
WHEN 'LOS_VALUE' THEN total_pax_processed_base
WHEN 'WAITING_TIME_VALUE' THEN total_pax_processed_base
WHEN 'PASSENGERS_PROCESSED_VALUE' THEN open_lines_base
WHEN 'OPEN_LINES_VALUE' THEN passengers_processed_base
ELSE 1
END AS denominator,
CURRENT_TIMESTAMP AS load_date
FROM (
SELECT
*,
total_pax_processed AS total_pax_processed_base,
open_lines_value as open_lines_base,
passengers_processed_value as passengers_processed_base
-- CAST(ROUND(CASE
-- WHEN grain='5 MIN' THEN 300/NULLIF(throughput_value_transaction,0)
-- WHEN grain='15 MIN' THEN 900/NULLIF(throughput_value_transaction,0)
-- WHEN grain='30 MIN' THEN 1800/NULLIF(throughput_value_transaction,0)
-- WHEN grain='60 MIN' THEN 3600/NULLIF(throughput_value_transaction,0)
-- END,2) AS NUMBER(38,2)) AS transaction_time_value
FROM agg_all
) t
UNPIVOT (
metric_value FOR metric_name IN (
los_value_1,
los_value_2,
los_value_3,
los_value_4,
los_value_5,
los_value,
total_pax_processed,
waiting_time_value,
queue_length_value,
passengers_processed_value,
open_lines_value
)
)),

pax_flow_check AS (
    SELECT
        DATE(date_time) AS event_date,
        date_time,
        area_name_xovis,
        queue_name,
        terminal,
        concourse,
        direction,
        area_category,
        area_sub_category,
        product_channel,
        passengers_processed,
        open_lines,
        -- CASE
        --     WHEN passengers_processed > 0 AND open_lines > 0 and passengers_processed_edge_case_flag = 'FALSE'
        --     THEN passengers_processed / open_lines
        -- END AS pax_lines_ratio,
        SUM(passengers_processed) OVER(
            PARTITION BY DATE(date_time), area_name_xovis, queue_name, terminal
            ORDER BY date_time
            RANGE BETWEEN CURRENT ROW AND INTERVAL '59 MINUTE' FOLLOWING
        ) AS pax_60_min
    FROM pax_flow_data
),

-- pax_processed AS (
--     SELECT
--         *,
--         NULLIF(
--             SUM(pax_lines_ratio) OVER(
--                 PARTITION BY event_date, area_name_xovis, queue_name, terminal
--                 ORDER BY date_time
--                 RANGE BETWEEN CURRENT ROW AND INTERVAL '59 MINUTE' FOLLOWING
--             ), 0
--         ) AS throughput_60_min
--     FROM pax_flow_check
-- ),

-- transaction_time AS (
--     SELECT
--         *,
--         3600 / throughput_60_min AS trx_60_min
--     FROM pax_processed
-- ),

agg AS (
    SELECT
        DATE(date_time) AS event_date,
        date_time,
        area_name_xovis,
        queue_name,
        terminal,
        concourse,
        direction,
        area_category,
        area_sub_category,
        product_channel,
        SUM(CASE WHEN level_of_service='1' AND passengers_processed>0 THEN passengers_processed ELSE 0 END) AS los_value_1,
        SUM(CASE WHEN level_of_service='2' AND passengers_processed>0 THEN passengers_processed ELSE 0 END) AS los_value_2,
        SUM(CASE WHEN level_of_service='3' AND passengers_processed>0 THEN passengers_processed ELSE 0 END) AS los_value_3,
        SUM(CASE WHEN level_of_service='4' AND passengers_processed>0 THEN passengers_processed ELSE 0 END) AS los_value_4,
        SUM(CASE WHEN level_of_service='5' AND passengers_processed>0 THEN passengers_processed ELSE 0 END) AS los_value_5,
        SUM(CASE WHEN level_of_service IN ('3','4','5') AND passengers_processed > 0 THEN passengers_processed ELSE 0 END) AS los_value,
        SUM(waiting_time_seconds * passengers_processed) AS waiting_time_value,
        SUM(queue_length) AS queue_length_value,
        SUM(coalesce(passengers_processed,0)) AS total_pax_processed,
        SUM(CASE WHEN passengers_processed_edge_case_flag = 'FALSE' and open_lines > 0 then open_lines else 0 end) as open_lines_value,
        SUM(CASE WHEN passengers_processed_edge_case_flag = 'FALSE' and open_lines > 0 THEN passengers_processed ELSE 0 END) AS passengers_processed_value
    FROM pax_flow_data
    GROUP BY DATE(date_time), date_time, area_name_xovis, queue_name, terminal, area_category, area_sub_category, product_channel,concourse,direction
),

agg_rolling AS (
    SELECT
        *,
        SUM(los_value_1) OVER(
            PARTITION BY event_date, area_name_xovis, queue_name, terminal
            ORDER BY date_time
            RANGE BETWEEN CURRENT ROW AND INTERVAL '59 MINUTE' FOLLOWING
        ) AS los_value_1_60_min,
        SUM(los_value_2) OVER(
            PARTITION BY event_date, area_name_xovis, queue_name, terminal
            ORDER BY date_time
            RANGE BETWEEN CURRENT ROW AND INTERVAL '59 MINUTE' FOLLOWING
        ) AS los_value_2_60_min,
        SUM(los_value_3) OVER(
            PARTITION BY event_date, area_name_xovis, queue_name, terminal
            ORDER BY date_time
            RANGE BETWEEN CURRENT ROW AND INTERVAL '59 MINUTE' FOLLOWING
        ) AS los_value_3_60_min,
        SUM(los_value_4) OVER(
            PARTITION BY event_date, area_name_xovis, queue_name, terminal
            ORDER BY date_time
            RANGE BETWEEN CURRENT ROW AND INTERVAL '59 MINUTE' FOLLOWING
        ) AS los_value_4_60_min,
        SUM(los_value_5) OVER(
            PARTITION BY event_date, area_name_xovis, queue_name, terminal
            ORDER BY date_time
            RANGE BETWEEN CURRENT ROW AND INTERVAL '59 MINUTE' FOLLOWING
        ) AS los_value_5_60_min,
        SUM(los_value) OVER(
            PARTITION BY event_date, area_name_xovis, queue_name, terminal
            ORDER BY date_time
            RANGE BETWEEN CURRENT ROW AND INTERVAL '59 MINUTE' FOLLOWING
        ) AS los_60_min,
        SUM(waiting_time_value) OVER(
            PARTITION BY event_date, area_name_xovis, queue_name, terminal
            ORDER BY date_time
            RANGE BETWEEN CURRENT ROW AND INTERVAL '59 MINUTE' FOLLOWING
        ) AS waiting_time_60_min,
        SUM(queue_length_value) OVER(
            PARTITION BY event_date, area_name_xovis, queue_name, terminal
            ORDER BY date_time
            RANGE BETWEEN CURRENT ROW AND INTERVAL '59 MINUTE' FOLLOWING
        ) AS queue_length_60_min,
        SUM(total_pax_processed) OVER(
            PARTITION BY event_date, area_name_xovis, queue_name, terminal
            ORDER BY date_time
            RANGE BETWEEN CURRENT ROW AND INTERVAL '59 MINUTE' FOLLOWING
        ) AS total_pax_processed_60_min,
        SUM(passengers_processed_value) OVER(
            PARTITION BY event_date, area_name_xovis, queue_name, terminal
            ORDER BY date_time
            RANGE BETWEEN CURRENT ROW AND INTERVAL '59 MINUTE' FOLLOWING
        ) AS total_throughput_60_min_num,
        SUM(open_lines_value) OVER(
            PARTITION BY event_date, area_name_xovis, queue_name, terminal
            ORDER BY date_time
            RANGE BETWEEN CURRENT ROW AND INTERVAL '59 MINUTE' FOLLOWING
        ) AS total_throughput_60_min_denom,
    FROM agg
),

-- UNPIVOT agg_rolling KPIs
agg_rolling_unpivot AS (
    SELECT
        event_date,
        date_time,
        area_name_xovis,
        queue_name,
        terminal,
        concourse,
        direction,
        area_category,
        area_sub_category,
        product_channel,
        metric_value,
        CASE UPPER(metric_name)
            WHEN 'LOS_VALUE_1_60_MIN' THEN 'LOS 1'
            WHEN 'LOS_VALUE_2_60_MIN' THEN 'LOS 2'
            WHEN 'LOS_VALUE_3_60_MIN' THEN 'LOS 3'
            WHEN 'LOS_VALUE_4_60_MIN' THEN 'LOS 4'
            WHEN 'LOS_VALUE_5_60_MIN' THEN 'LOS 5'
            WHEN 'LOS_60_MIN' THEN 'LOS'
            WHEN 'WAITING_TIME_60_MIN' THEN 'WAITING TIME'
            WHEN 'QUEUE_LENGTH_60_MIN' THEN 'QUEUE LENGTH'
            WHEN 'TOTAL_PAX_PROCESSED_60_MIN' THEN 'PASSENGERS PROCESSED'
            WHEN 'TOTAL_THROUGHPUT_60_MIN_NUM' THEN 'THROUGHPUT'
            WHEN 'TOTAL_THROUGHPUT_60_MIN_DENOM' THEN 'TRANSACTION_TIME'
            ELSE metric_name
        END AS kpi_name,
        CASE UPPER(metric_name)
            WHEN 'QUEUE_LENGTH_60_MIN' THEN 60
            WHEN 'TOTAL_PAX_PROCESSED_60_MIN' then 1
            WHEN 'TOTAL_THROUGHPUT_60_MIN_NUM' THEN total_throughput_60_min_denom_base
            WHEN 'TOTAL_THROUGHPUT_60_MIN_DENOM' THEN total_throughput_60_min_num_base
            ELSE total_pax_processed_60_min
        END AS denominator
    FROM (
        SELECT
            event_date,
            date_time,
            area_name_xovis,
            queue_name,
            terminal,
            concourse,
            direction,
            area_category,
            area_sub_category,
            product_channel,
            CAST(los_value_1_60_min AS NUMBER(38,6)) AS los_value_1_60_min,
            CAST(los_value_2_60_min AS NUMBER(38,6)) AS los_value_2_60_min,
            CAST(los_value_3_60_min AS NUMBER(38,6)) AS los_value_3_60_min,
            CAST(los_value_4_60_min AS NUMBER(38,6)) AS los_value_4_60_min,
            CAST(los_value_5_60_min AS NUMBER(38,6)) AS los_value_5_60_min,
            CAST(los_60_min AS NUMBER(38,6)) AS los_60_min,
            CAST(waiting_time_60_min AS NUMBER(38,6)) AS waiting_time_60_min,
            CAST(queue_length_60_min AS NUMBER(38,6)) AS queue_length_60_min,
            CAST(total_pax_processed_60_min AS NUMBER(38,6)) as total_pax_processed_60_min,
            CAST(total_throughput_60_min_num AS NUMBER(38,6)) as total_throughput_60_min_num,
            CAST(total_throughput_60_min_denom AS NUMBER(38,6)) as total_throughput_60_min_denom,
            CAST(total_throughput_60_min_num AS NUMBER(38,6)) as total_throughput_60_min_num_base,
            CAST(total_throughput_60_min_denom AS NUMBER(38,6)) as total_throughput_60_min_denom_base,
        FROM agg_rolling
    ) r
    UNPIVOT (
        metric_value FOR metric_name IN 
        (
            los_value_1_60_min,
            los_value_2_60_min,
            los_value_3_60_min,
            los_value_4_60_min,
            los_value_5_60_min,
            los_60_min,
            waiting_time_60_min,
            queue_length_60_min,
            total_throughput_60_min_num,
            total_throughput_60_min_denom
        )
    )
),

-- -- UNPIVOT transaction_time KPIs
-- transaction_time_unpivot AS (
--     SELECT
--         event_date,
--         date_time,
--         area_name_xovis,
--         queue_name,
--         terminal,
--         concourse,
--         direction,
--         area_category,
--         area_sub_category,
--         product_channel,
--         metric_value,
--         CASE UPPER(metric_name)
--             WHEN 'PAX_60_MIN' THEN 'PASSENGERS PROCESSED'
--             WHEN 'TRX_60_MIN' THEN 'TRANSACTION TIME'
--             ELSE metric_name
--         END AS kpi_name,
--         1 AS denominator
--     FROM (
--         SELECT
--             event_date,
--             date_time,
--             area_name_xovis,
--             queue_name,
--             terminal,
--             concourse,
--             direction,
--             area_category,
--             area_sub_category,
--             product_channel,
--             CAST(pax_60_min AS NUMBER(38,6)) AS pax_60_min,
--             CAST(trx_60_min AS NUMBER(38,6)) AS trx_60_min
--         FROM transaction_time
--     ) t
--     UNPIVOT (
--         metric_value FOR metric_name IN (
--             pax_60_min,
--             trx_60_min
--         )
--     )
-- ),

all_kpis AS (
    SELECT *, CURRENT_TIMESTAMP AS load_date FROM agg_rolling_unpivot
    -- UNION ALL
    -- SELECT *, CURRENT_TIMESTAMP AS load_date FROM transaction_time_unpivot
),

per_day AS (
    SELECT *
    FROM all_kpis
    WHERE date_time + INTERVAL '59 MINUTE' < DATEADD(day,1,event_date)
),

set2 as (
SELECT
    event_date,
    date_time,
    area_name_xovis,
    queue_name,
    terminal,
    concourse,
    direction,
    area_category,
    area_sub_category,
    product_channel,
    kpi_name,
    '60 MIN ROLLING' as time_grain,
    metric_value AS numerator,
    denominator,
    load_date
FROM per_day
WHERE date_time = DATEADD(MINUTE,-MOD(DATE_PART(MINUTE,date_time),5),DATE_TRUNC('MINUTE',date_time))
),

-----DESK SUPPLY PLAN------

supply_plan_desk_historic AS (
    SELECT 
        _file,
        _modified,

        CAST(date_time AS TIMESTAMP_NTZ) AS date_time,

        TRIM(terminal) AS terminal,
        CAST(
    CASE 
        WHEN arrival_immigration_supply_standard_desks_ = '#N/A' THEN 0
        ELSE arrival_immigration_supply_standard_desks_
    END
AS NUMBER(38,6)) AS arrival_immigration_supply_standard_desks_,

CAST(
    CASE 
        WHEN transfer_security_supply = '#N/A' THEN 0
        ELSE transfer_security_supply
    END
AS NUMBER(38,6)) AS transfer_security_supply,

CAST(
    CASE 
        WHEN central_search_supply = '#N/A' THEN 0
        ELSE central_search_supply
    END
AS NUMBER(38,6)) AS central_search_supply,

CAST(
    CASE 
        WHEN departure_emigration_supply_standard_desks_ = '#N/A' THEN 0
        ELSE departure_emigration_supply_standard_desks_
    END
AS NUMBER(38,6)) AS departure_emigration_supply_standard_desks_,

CAST(
    CASE 
        WHEN mohaqiq_search_supply = '#N/A' THEN 0
        ELSE mohaqiq_search_supply
    END
AS NUMBER(38,6)) AS mohaqiq_search_supply

    FROM {{ source('DESK_SUPPLY_PLAN', 'SUPPY_PLANS_HISTORICAL_V_1') }}

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY 
            terminal,
            CAST(date_time AS TIMESTAMP_NTZ)
        ORDER BY _modified DESC
    ) = 1
),

supply_plan_desk_incremental AS (
    SELECT 
        _file,
        _modified,

        COALESCE(
            TRY_TO_TIMESTAMP_NTZ(date_time, 'DD/MM/YYYY HH12:MI:SS AM'),
            TRY_TO_TIMESTAMP_NTZ(date_time, 'DD/MM/YYYY HH24:MI')
        ) AS date_time,

        TRIM(terminal) AS terminal,
        ZEROIFNULL(arrival_immigration_supply_standard_desks_) AS arrival_immigration_supply_standard_desks_,
        ZEROIFNULL(transfer_security_supply) AS transfer_security_supply,
        ZEROIFNULL(central_search_supply) AS central_search_supply,
        ZEROIFNULL(departure_emigration_supply_standard_desks_) AS departure_emigration_supply_standard_desks_,
        ZEROIFNULL(mohaqiq_search_supply) AS mohaqiq_search_supply

    FROM {{ source('DESK_SUPPLY_PLAN', 'SUPPY_PLANS') }}

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY 
            terminal,
            COALESCE(
                TRY_TO_TIMESTAMP_NTZ(date_time, 'DD/MM/YYYY HH12:MI:SS AM'),
                TRY_TO_TIMESTAMP_NTZ(date_time, 'DD/MM/YYYY HH24:MI')
            )
        ORDER BY _modified DESC
    ) = 1
),

supply_plan_desk_combined as ( 
    select 
        CAST(date_time AS TIMESTAMP_NTZ) AS DATE_TIME,
        terminal,
        central_search_supply,
        arrival_immigration_supply_standard_desks_,
        transfer_security_supply ,
        departure_emigration_supply_standard_desks_,
    from supply_plan_desk_incremental 
    where terminal = 'T1' and date_time > (select max(date_time) from SUPPLY_PLAN_DESK_HISTORIC where terminal = 'T1' )
    union all 
    select 
    CAST(date_time AS TIMESTAMP_NTZ) AS DATE_TIME,
        terminal,
        central_search_supply,
        arrival_immigration_supply_standard_desks_,
        transfer_security_supply ,
        departure_emigration_supply_standard_desks_,
    from supply_plan_desk_incremental 
    where terminal = 'T2' and date_time > (select max(date_time) from SUPPLY_PLAN_DESK_HISTORIC where terminal = 'T2' )
    union all 
    select 
    CAST(date_time AS TIMESTAMP_NTZ) AS DATE_TIME,
        terminal,
        central_search_supply,
        arrival_immigration_supply_standard_desks_,
        transfer_security_supply ,
        departure_emigration_supply_standard_desks_,
    from supply_plan_desk_incremental 
    where terminal = 'T3' and date_time > (select max(date_time) from SUPPLY_PLAN_DESK_HISTORIC where terminal = 'T3' )
    union all 
    select 
    CAST(date_time AS TIMESTAMP_NTZ) AS DATE_TIME,
        terminal,
        central_search_supply,
        arrival_immigration_supply_standard_desks_,
        transfer_security_supply ,
        departure_emigration_supply_standard_desks_,
    from supply_plan_desk_historic
),

adjusted_supply_plan_desk AS (
    SELECT
        DATEADD(
            MINUTE,
            -MOD(DATE_PART(MINUTE, date_time), 15),
            DATE_TRUNC('MINUTE', date_time)
        ) AS date_time,

        terminal,

        central_search_supply as departure_security_total,
        arrival_immigration_supply_standard_desks_ AS arrival_immigration_total,
        transfer_security_supply AS transfer_security_total,
        departure_emigration_supply_standard_desks_ AS departure_emigration_total

    FROM supply_plan_desk_combined 
),

unpivot_supply_plan_data_desk AS (
    SELECT *
    FROM adjusted_supply_plan_desk
    UNPIVOT (
        demand_value FOR demand_type IN (
            departure_security_total,
            arrival_immigration_total,
            transfer_security_total,
            departure_emigration_total
        )
    )
),

-- pax_flow_data_check_desk AS 
-- (    
-- {% if _is_incremental %}
--     SELECT *
--     FROM {{ source('XOVIS_SEMANTIC', 'XOVIS_DESK_T') }} a
--     WHERE 1=1
-- AND a.date_time > (
--     SELECT CAST(MAX(event_date) AS TIMESTAMP_NTZ) + INTERVAL '23 HOUR' + INTERVAL '59 MINUTE'
-- FROM {{ source('DTP_DATAMART_CORPORATE_KPI', 'KPI_REPOSITORY_F') }} where KPI_ID IN (
--            )
-- )    
-- AND (
-- a.area_category IN (
-- 'Immigration',
-- 'Emigration',
-- 'Transfer Security',
-- 'Departure Security'
-- )
-- OR a.area_name_xovis LIKE '%T2 CI%' 
-- )

-- {% else %}
-- SELECT * FROM {{ source('XOVIS_SEMANTIC', 'XOVIS_DESK_T') }} a
-- WHERE 1=1
-- AND (
-- a.area_category IN (
-- 'Immigration',
-- 'Emigration',
-- 'Transfer Security',
-- 'Departure Security'
-- )
-- OR a.area_name_xovis LIKE '%T2 CI%' 
-- )
--  {% endif %}
-- ),

-- pax_flow_data_desk AS 
-- (
-- select * from pax_flow_data_check_desk where date(date_time) < CURRENT_DATE()
-- ),

agg_all_desk AS (
    SELECT
        bucket_interval,
        grain,
        event_date,
        time_bucket,
        area_name_xovis,
        queue_name,
        terminal,
        concourse,
        direction,
        area_category,
        area_sub_category,
        product_channel,
        CAST(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY open_lines) AS NUMBER(38,2)) AS total_isopen

    FROM (

        SELECT
            15 AS bucket_interval,
            '15 MIN' AS grain,
            DATE(date_time) AS event_date,
            DATEADD(MINUTE,-MOD(DATE_PART(MINUTE,date_time),15),DATE_TRUNC('MINUTE',date_time)) AS time_bucket,
            area_name_xovis,
            queue_name,
            terminal,
            concourse,
            direction,
            area_category,
            area_sub_category,
            product_channel,
            open_lines
        FROM pax_flow_data

        UNION ALL

        SELECT
            30,
            '30 MIN',
            DATE(date_time),
            DATEADD(MINUTE,-MOD(DATE_PART(MINUTE,date_time),30),DATE_TRUNC('MINUTE',date_time)),
            area_name_xovis,
            queue_name,
            terminal,
            concourse,
            direction,
            area_category,
            area_sub_category,
            product_channel,
            open_lines
        FROM pax_flow_data

        UNION ALL

        SELECT
            60,
            '60 MIN',
            DATE(date_time),
            DATE_TRUNC('HOUR',date_time),
            area_name_xovis,
            queue_name,
            terminal,
            concourse,
            direction,
            area_category,
            area_sub_category,
            product_channel,
            open_lines
        FROM pax_flow_data

    ) base

    GROUP BY
        bucket_interval,
        grain,
        event_date,
        time_bucket,
        area_name_xovis,
        queue_name,
        terminal,
        concourse,
        direction,
        area_category,
        area_sub_category,
        product_channel
),

base_15min_desk AS (
    SELECT
        a.event_date,
        a.time_bucket,
        a.terminal,
        a.concourse,
        a.direction,
        a.area_category,
        a.area_sub_category,
        a.product_channel,
        a.total_isopen as total_isopen ,
        b.demand_value

    FROM (SELECT * FROM agg_all_desk WHERE grain='15 MIN') a

    JOIN unpivot_supply_plan_data_desk b
        ON a.time_bucket = b.date_time
        AND a.terminal = b.terminal
        AND (
            (b.demand_type='ARRIVAL_IMMIGRATION_TOTAL' AND a.area_category='Immigration')
            OR
            (b.demand_type='TRANSFER_SECURITY_TOTAL' AND a.area_category='Transfer Security')
            OR
            (b.demand_type='DEPARTURE_EMIGRATION_TOTAL' AND a.area_category ='Emigration')
            OR
            (b.demand_type='DEPARTURE_SECURITY_TOTAL' AND a.area_category ='Departure Security')
        )
    group by all 
),

all_grains_desk AS (
    SELECT
        event_date,
        time_bucket,
        terminal,
        concourse,
        direction,
        area_category,
        area_sub_category,
        product_channel,
        grain,
        SUM(total_isopen) AS isopen_total,
        sum(demand_value) AS demand_value

    FROM (

        SELECT
            event_date,
            DATEADD(MINUTE,-MOD(DATE_PART(MINUTE,time_bucket),15),DATE_TRUNC('MINUTE',time_bucket)) AS time_bucket,
            terminal,
            concourse,
            direction,
            area_category,
            area_sub_category,
            product_channel,
            '15 MIN' AS grain,
            total_isopen,
            demand_value
        FROM base_15min_desk

        UNION ALL

        SELECT
            event_date,
            DATEADD(MINUTE,-MOD(DATE_PART(MINUTE,time_bucket),30),DATE_TRUNC('MINUTE',time_bucket)) AS time_bucket,
            terminal,
            concourse,
            direction,
            area_category,
            area_sub_category,
            product_channel,
            '30 MIN',
            total_isopen,
            demand_value
        FROM base_15min_desk

        UNION ALL

        SELECT
            event_date,
            DATE_TRUNC('HOUR',time_bucket) AS time_bucket,
            terminal,
            concourse,
            direction,
            area_category,
            area_sub_category,
            product_channel,
            '60 MIN',
            total_isopen,
            demand_value
        FROM base_15min_desk

    ) t

    GROUP BY
        event_date,
        time_bucket,
        terminal,
        concourse,
        direction,
        area_category,
        area_sub_category,
        product_channel,
        grain
        
),

final_base_desk AS (
    SELECT
        event_date,
        time_bucket AS date_time,
        NULL AS area_name_xovis,
        NULL AS queue_name,
        terminal,
        concourse,
        direction,
        area_category,
        area_sub_category,
        product_channel,
        grain,
        CAST(isopen_total AS NUMBER(38,6)) AS desk_isopen_total,
        CAST(demand_value AS NUMBER(38,6)) AS desk_demand_forecast_value,
        CAST((isopen_total - demand_value) AS NUMBER(38,6)) AS desk_is_open_variance
    FROM all_grains_desk
),

set4 AS (
    SELECT
        event_date,
        date_time,
        area_name_xovis,
        queue_name,
        terminal,
        concourse,
        direction,
        area_category,
        area_sub_category,
        product_channel,

        CASE metric_name
            WHEN 'DESK_ISOPEN_TOTAL' THEN 'DESK ISOPEN TOTAL ACTUAL'
            WHEN 'DESK_DEMAND_FORECAST_VALUE' THEN 'DESK ISOPEN FORECAST'
            WHEN 'DESK_IS_OPEN_VARIANCE' THEN 'DESK ISOPEN VARIANCE'
        END AS kpi_name,

        grain AS time_grain,
        value AS numerator,
        1 AS denominator,
        CURRENT_TIMESTAMP AS load_date

    FROM final_base_desk

    UNPIVOT (
        value FOR metric_name IN (
            desk_isopen_total,
            desk_demand_forecast_value,
            desk_is_open_variance
        )
    )
),

all_sets AS (

SELECT * FROM set1

UNION ALL

SELECT * FROM set2

UNION ALL

SELECT * FROM set3

UNION ALL

SELECT * FROM set4

),
kpi_id_form as (
SELECT
    a.*,
    CASE 
        WHEN kpi_name = 'LOS' AND area_category = 'Check-In' THEN 'KPI0030'
        WHEN kpi_name IN ('LOS 1','LOS 2','LOS 3','LOS 4','LOS 5') AND area_category = 'Check-In' THEN 'KPI0031'
        WHEN kpi_name = 'LOS' AND area_category = 'Emigration' THEN 'KPI0032'
        WHEN kpi_name = 'LOS' AND area_category = 'Immigration' THEN 'KPI0033'
        WHEN kpi_name = 'LOS' AND area_category = 'Departure Security' THEN 'KPI0034'
        WHEN kpi_name = 'LOS' AND area_category = 'Transfer Security' THEN 'KPI0035'
        
        WHEN kpi_name = 'QUEUE LENGTH' AND area_category = 'Check-In' THEN 'KPI0054'
        WHEN kpi_name = 'QUEUE LENGTH' AND area_category = 'Emigration' THEN 'KPI0055'
        WHEN kpi_name = 'QUEUE LENGTH' AND area_category = 'Immigration' THEN 'KPI0056'
        WHEN kpi_name = 'QUEUE LENGTH' AND area_category = 'Departure Security' THEN 'KPI0057'
        WHEN kpi_name = 'QUEUE LENGTH' AND area_category = 'Transfer Security' THEN 'KPI0058'
        
        -- WHEN kpi_name = 'THROUGHPUT' AND area_category = 'Check-In' THEN 'KPI0072' -- commented out
        
        WHEN kpi_name = 'THROUGHPUT' AND area_category = 'Emigration' THEN 'KPI0065'
        WHEN kpi_name = 'THROUGHPUT' AND area_category = 'Immigration' THEN 'KPI0066'
        WHEN kpi_name = 'THROUGHPUT' AND area_category = 'Departure Security' THEN 'KPI0063'
        WHEN kpi_name = 'THROUGHPUT' AND area_category = 'Transfer Security' THEN 'KPI0064'
        
        WHEN kpi_name = 'TRANSACTION TIME' AND area_category = 'Check-In' THEN 'KPI0007'
        WHEN kpi_name = 'TRANSACTION TIME' AND area_category = 'Emigration' THEN 'KPI0074'
        WHEN kpi_name = 'TRANSACTION TIME' AND area_category = 'Immigration' THEN 'KPI0075'
        WHEN kpi_name = 'TRANSACTION TIME' AND area_category = 'Departure Security' THEN 'KPI0076'
        WHEN kpi_name = 'TRANSACTION TIME' AND area_category = 'Transfer Security' THEN 'KPI0077'
        
        WHEN kpi_name = 'WAITING TIME' AND area_category = 'Check-In' THEN 'KPI0084'
        WHEN kpi_name = 'WAITING TIME' AND area_category = 'Emigration' THEN 'KPI0085'
        WHEN kpi_name = 'WAITING TIME' AND area_category = 'Immigration' THEN 'KPI0086'
        WHEN kpi_name = 'WAITING TIME' AND area_category = 'Departure Security' THEN 'KPI0087'
        WHEN kpi_name = 'WAITING TIME' AND area_category = 'Transfer Security' THEN 'KPI0088'
        
        WHEN kpi_name = 'PASSENGER PROCESSED ACTUAL DEMAND VARIANCE' AND area_category = 'Emigration' THEN 'KPI0040'
        WHEN kpi_name = 'PASSENGER PROCESSED ACTUAL DEMAND VARIANCE' AND area_category = 'Immigration' THEN 'KPI0041'
        WHEN kpi_name = 'PASSENGER PROCESSED ACTUAL DEMAND VARIANCE' AND area_category = 'Departure Security' THEN 'KPI0042'
        WHEN kpi_name = 'PASSENGER PROCESSED ACTUAL DEMAND VARIANCE' AND area_category = 'Transfer Security' THEN 'KPI0043'

        WHEN kpi_name = 'DESK ISOPEN VARIANCE' AND area_category = 'Emigration' THEN 'KPI0012'
        WHEN kpi_name = 'DESK ISOPEN VARIANCE' AND area_category = 'Immigration' THEN 'KPI0013'
        WHEN kpi_name = 'DESK ISOPEN VARIANCE' AND area_category = 'Departure Security' THEN 'KPI0014'
        WHEN kpi_name = 'DESK ISOPEN VARIANCE' AND area_category = 'Transfer Security' THEN 'KPI0015'

        ELSE NULL
    END AS kpi_id
FROM all_sets a
),
kpi_catalog_lookup AS (
   SELECT  

    b.kpi_id,
    a.kpi_name,
    b.event_date,

    OBJECT_CONSTRUCT(
        'Date_Time', COALESCE(TO_VARCHAR(b.DATE_TIME), ''),
        'Area_Name_Xovis', COALESCE(TO_VARCHAR(b.AREA_NAME_XOVIS), ''),
        'Queue_Name', COALESCE(TO_VARCHAR(b.QUEUE_NAME), ''),
        'Terminal', COALESCE(TO_VARCHAR(b.TERMINAL), ''),
        'Concourse',COALESCE(TO_VARCHAR(b.CONCOURSE), ''),
        'Direction',COALESCE(TO_VARCHAR(b.DIRECTION), ''),
        'Area_Category', COALESCE(TO_VARCHAR(b.AREA_CATEGORY), ''),
        'Area_Sub_Category', COALESCE(TO_VARCHAR(b.AREA_SUB_CATEGORY), ''),
        'Product_Channel', COALESCE(TO_VARCHAR(b.PRODUCT_CHANNEL), ''),
        'Level Of Service',
            CASE 
                WHEN b.kpi_name LIKE 'LOS %' THEN b.kpi_name
                ELSE NULL
            END
    ) AS KPI_DIMENSIONS,

    a.kpi_status,

    a.polarity,

    b.time_grain,

    'Actual' as period_type,

    b.numerator,

    b.denominator,

    b.load_date

    FROM {{ ref('kpi_calculation_engine_control_f') }} a
    join kpi_id_form b on a.kpi_id = b.kpi_id
    -- where a.kpi_calculation_indicator = 1 
    
)
select * from kpi_catalog_lookup




