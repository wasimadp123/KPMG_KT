{{
   config(
        materialized='incremental',
        unique_key='hash(concat(area_name_xovis,queue_name,to_varchar(date_time)))',
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        database='DTP_SEMANTIC',
        schema='XOVIS',
        alias='XOVIS_QUEUE_T',
        post_hook=[ """
            -- Reset all flags
            UPDATE {{ source('XOVIS', 'XOVIS_QUEUE_F') }}
            SET update_flag = 'NO'
            WHERE update_flag = 'YES';

            -- Update last 20-minute window per (area_name_xovis, queue_name)
            UPDATE {{ source('XOVIS', 'XOVIS_QUEUE_F') }} AS target
            SET update_flag = 'YES'
            FROM (
                SELECT 
                    area_name_xovis,
                    queue_name,
                    date_time
                FROM {{ source('XOVIS', 'XOVIS_QUEUE_F') }}
                QUALIFY date_time >= MAX(date_time) OVER (PARTITION BY area_name_xovis, queue_name) - INTERVAL '20 MINUTE'
            ) AS recent
            WHERE target.area_name_xovis = recent.area_name_xovis
              AND target.queue_name = recent.queue_name
              AND target.date_time = recent.date_time;
        """ ]
   )
}}

WITH last_20_min_value AS (
    SELECT 
        area_name_xovis,
        queue_name,
        date_time
    FROM {{ source('XOVIS', 'XOVIS_QUEUE_F') }}
    Where update_flag = 'YES'
    QUALIFY date_time <= MIN(date_time) OVER (PARTITION BY area_name_xovis, queue_name) + INTERVAL '20 MINUTE'
),

-- Check if target table is empty (first run) - checks for actual data, not just table existence
is_first_run AS (
    SELECT 
        {% if is_incremental() %}
            CASE WHEN NOT EXISTS (SELECT 1 FROM {{ this }}) THEN TRUE ELSE FALSE END AS first_run
        {% else %}
            TRUE AS first_run
        {% endif %}
),

tagged AS (
    SELECT
        area_name_xovis,
        queue_name,
        date_time,
        passengers_processed,
        TO_NUMBER(threshold) AS threshold,
        CASE
            WHEN (
                area_name_xovis IN ('T2-IM Standard Desk', 'T2-IM Smart Gate') 
                AND date_time BETWEEN '2023-09-01' AND '2024-10-22 12:41:00'
            )
            OR (
                area_name_xovis IN ('T1-IM Standard Desk', 'T1-IM Smart Gate','T1-IM Marhaba') 
                AND date_time BETWEEN '2023-09-01' AND '2025-03-25 16:04:00'
            )
            OR (
                area_name_xovis IN ('T3-IM Standard Desk', 'T3-IM Smart Gate') 
                AND date_time BETWEEN '2023-09-01' AND '2025-07-23 20:13:00'
            )
            OR (
                area_name_xovis IN (
                    'T3 Taxi Rank', 'T1-EM Smart Gate', 'T1-EM Standard Desk', 
                    'T2-TS', 'CA TSN Transfer Security N','T1-TS','T1-CS',
                    'CB TSG Transfer Security G', 'CA TSP Transfer Security P', 
                    'T1-MC', 'CB TSH Transfer Security H', 'CA TSO Transfer Security O', 
                    'CB TSJ Transfer Security J', 'CB TSK Transfer Security K'
                )
            )
            or 
            (
                (area_name_xovis like 'T3-CI%') or (area_name_xovis like 'T3-EM%') or (area_name_xovis like 'T3-CS%')
            )
            THEN 'incremental'
            ELSE 'absolute'
        END AS passengers_processed_type,
        entries
    FROM {{ source('XOVIS', 'XOVIS_QUEUE_F') }}
    WHERE update_flag = 'YES' AND data_gap = 'FALSE'
),

adjusted AS (
    SELECT
        area_name_xovis,
        queue_name,
        date_time,
        passengers_processed_type,
        passengers_processed,
        threshold,
        LAG(passengers_processed) OVER (
            PARTITION BY area_name_xovis, queue_name 
            ORDER BY date_time
        ) AS prev_val,
        entries
    FROM tagged
),

normal_corrected AS (
    SELECT
        *,
        CASE
            WHEN passengers_processed_type = 'incremental' THEN passengers_processed - prev_val
            ELSE passengers_processed
        END AS current_adjusted
    FROM adjusted
),

adjusted_entries AS (
    SELECT
        area_name_xovis,
        queue_name,
        date_time,
        entries,
        DATE(date_time) AS record_date,
        LAG(entries) OVER (
            PARTITION BY area_name_xovis, queue_name, DATE(date_time)
            ORDER BY date_time
        ) AS prev_val
    FROM tagged
    WHERE TO_TIME(date_time) BETWEEN '00:00:00' AND '00:05:00'
),

-- Compute difference between consecutive readings
normal_corrected_entries AS (
    SELECT
        area_name_xovis,
        queue_name,
        record_date,
        date_time,
        entries,
        COALESCE(abs(entries - prev_val), 0) AS current_adjusted
    FROM adjusted_entries
),

-- Identify the row with the max delta (reset) per date
midnight_rest_entries AS (
    SELECT 
        area_name_xovis,
        queue_name,
        record_date,
        date_time AS reset_timestamp,
        RANK() OVER (
            PARTITION BY area_name_xovis, queue_name, record_date
            ORDER BY current_adjusted DESC
        ) AS rnk
    FROM normal_corrected_entries
),

results AS (
    SELECT
        t.area_name_xovis,
        t.queue_name,
        t.date_time,

        -- Forward Exits Logic
                CASE 
            WHEN t.passengers_processed_type = 'incremental' THEN
                CASE 
                    -- FE.6: Current value is null → stays null
                    WHEN t.passengers_processed IS NULL THEN NULL 
                    -- FE.10: Current value = 0 → value should be 0
                    WHEN t.passengers_processed = 0 THEN 0
                    -- FE.7, FE.8, FE.9, FE.10, FE.11: Previous value is null
                    WHEN LAG(t.passengers_processed) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time) IS NULL and LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) >= 0 THEN
                        CASE 
                            -- FE.8: Previous value is null, non-null within 10min, diff < 0 and abs(diff) >= threshold → reset, keep current value
                            WHEN t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) < 0
                            AND ABS(t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            )) > t.threshold 
                            THEN t.passengers_processed 
                            -- FE.9: Previous value is null, non-null within 10min, diff < 0 and abs(diff) < threshold → absolute value
                            WHEN t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) < 0
                            AND ABS(t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            )) < t.threshold 
                            then ABS(t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ))---edge_case_flag = 'YES'
                            WHEN t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) >= 0
                            AND t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) < t.threshold 
                            then t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            )
                             WHEN t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) >= t.threshold 
                            then t.passengers_processed ---edge_case_flag = 'YES'
                            -- FE.7 (partially): When diff >= 0, calculate difference
                            ELSE t.passengers_processed --edge_case_flag = 'YES'--
                        END
                    
                    -- FE.2: Current value > previous value, (current - previous) >= threshold OR not within 10 min 
                    --       → keep current value (Edge case, Edge_Case_Flag = Yes)
                    --       NOTE: This must be checked BEFORE the adjacent row logic to catch large positive differences
                    WHEN t.current_adjusted >= 0 
                        AND (t.current_adjusted >= t.threshold 
                            OR LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) < 0 
                            OR LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) IS NULL) 
                        THEN t.passengers_processed
                    
                    -- FE.3: Current value < previous value, within 10 min, diff >= threshold 
                    --       → reset, keep current value (Regular case, Edge_Case_Flag = No)
                    WHEN t.current_adjusted < 0 
                        AND ABS(t.current_adjusted) >= t.threshold 
                        AND LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.queue_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) >= 0 
                        THEN t.passengers_processed
                    
                    -- FE.5: Current value < previous value, NOT within 10 min window 
                    --       → keep current value (Edge case, Edge_Case_Flag = Yes)
                    WHEN t.current_adjusted < 0 
                        AND (LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.queue_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) < 0 OR LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.queue_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) IS NULL) 
                        THEN t.passengers_processed
                    
                    -- FE.4: Current value < previous value, within 10 min, diff < threshold 
                    --       → absolute value (Regular case, Edge_Case_Flag = No)
                    WHEN t.current_adjusted < 0 
                        AND ABS(t.current_adjusted) < t.threshold 
                        AND LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.queue_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) >= 0 
                        THEN ABS(t.current_adjusted)
                    
                    -- Additional logic for handling negative differences in adjacent rows
                    WHEN LEAD(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time) < 0 
                        AND t.current_adjusted > ABS(LEAD(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time)) THEN 
                        t.current_adjusted + LEAD(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time)
                    
                    WHEN LAG(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time) < 0 
                        AND t.current_adjusted > ABS(LAG(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time)) THEN 
                        t.current_adjusted + LAG(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time)
                    
                    -- FE.1/FE.2: Current value > previous value (current_adjusted >= 0)
                    -- When adjacent values have large differences (>threshold) but current_adjusted < threshold, use current_adjusted
                    WHEN (
                        ABS(LEAD(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time)) > t.threshold 
                        OR ABS(LAG(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time)) > t.threshold
                    ) AND t.current_adjusted >= 0 AND t.current_adjusted < t.threshold THEN t.current_adjusted
                    
                    -- FE.1: Current value > previous value, within 10 min, (current - previous) < threshold 
                    --       → (Current value - previous value) (Regular case, Edge_Case_Flag = No)
                    WHEN t.current_adjusted >= 0 
                        AND t.current_adjusted < t.threshold 
                        AND LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.queue_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) >= 0 
                        THEN t.current_adjusted

                    ELSE t.passengers_processed
                END
            ELSE t.passengers_processed
        END AS forwexit_abs_value,

        CASE 
            WHEN t.passengers_processed_type = 'incremental' THEN
                CASE 
                    -- FE.6: Current value is null → stays null
                    WHEN t.passengers_processed IS NULL THEN NULL 
                    -- FE.10: Current value = 0 → value should be 0
                    WHEN t.passengers_processed = 0 THEN NULL
                    -- FE.7, FE.8, FE.9, FE.10, FE.11: Previous value is null
                    WHEN LAG(t.passengers_processed) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time) IS NULL and LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) >= 0 THEN
                        CASE 
                            -- FE.8: Previous value is null, non-null within 10min, diff < 0 and abs(diff) >= threshold → reset, keep current value
                            WHEN t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) < 0
                            AND ABS(t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            )) > t.threshold 
                            THEN NULL
                            -- FE.9: Previous value is null, non-null within 10min, diff < 0 and abs(diff) < threshold → absolute value
                            WHEN t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) < 0
                            AND ABS(t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            )) < t.threshold 
                            then NULL ---edge_case_flag = NULL
                            WHEN t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) >= 0
                            AND t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) < t.threshold 
                            then NULL
                             WHEN t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) >= t.threshold 
                            then 'YES' ---edge_case_flag = 'YES'
                            -- FE.7 (partially): When diff >= 0, calculate difference
                            ELSE 'YES' --edge_case_flag = 'YES'--
                        END
                    
                    -- FE.2: Current value > previous value, (current - previous) >= threshold OR not within 10 min 
                    --       → Edge_Case_Flag = Yes
                    --       NOTE: This must be checked BEFORE the adjacent row logic to catch large positive differences
                    WHEN t.current_adjusted >= 0 
                        AND (t.current_adjusted >= t.threshold 
                            OR LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) < 0 
                            OR LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.queue_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) IS NULL) 
                        THEN 'YES'
                    
                    -- FE.3: Current value < previous value, within 10 min, diff >= threshold 
                    --       → Edge_Case_Flag = NULL (Regular case)
                    WHEN t.current_adjusted < 0 
                        AND ABS(t.current_adjusted) >= t.threshold 
                        AND LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.queue_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) >= 0 
                        THEN NULL
                    
                    -- FE.5: Current value < previous value, NOT within 10 min window 
                    --       → Edge_Case_Flag = Yes
                    WHEN t.current_adjusted < 0 
                        AND (LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.queue_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) < 0 OR LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.queue_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) IS NULL) 
                        THEN 'YES'
                    
                    -- FE.4: Current value < previous value, within 10 min, diff < threshold 
                    --       → Edge_Case_Flag = NULL (Regular case)
                    WHEN t.current_adjusted < 0 
                        AND ABS(t.current_adjusted) < t.threshold 
                        AND LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.queue_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) >= 0 
                        THEN NULL
                    
                    -- Additional logic for handling negative differences in adjacent rows
                    WHEN LEAD(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time) < 0 
                        AND t.current_adjusted > ABS(LEAD(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time)) THEN 
                        NULL
                    
                    WHEN LAG(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time) < 0 
                        AND t.current_adjusted > ABS(LAG(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time)) THEN 
                        NULL
                    
                    -- FE.1/FE.2: Current value > previous value (current_adjusted >= 0)
                    -- When adjacent values have large differences (>threshold) but current_adjusted < threshold, Edge_Case_Flag = NULL
                    WHEN (
                        ABS(LEAD(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time)) > t.threshold 
                        OR ABS(LAG(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time)) > t.threshold
                    ) AND t.current_adjusted >= 0 AND t.current_adjusted < t.threshold THEN NULL
                    
                    -- FE.1: Current value > previous value, within 10 min, (current - previous) < threshold 
                    --       → Edge_Case_Flag = NULL (Regular case)
                    WHEN t.current_adjusted >= 0 
                        AND t.current_adjusted < t.threshold 
                        AND LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.queue_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) >= 0 
                        THEN NULL

                    ELSE 'YES'
                END
            ELSE NULL
        END AS forwexit_edge_case_flag,

        -- Entries Logic
        CASE
            -- E.1: Current value is null → stays null
            WHEN t.entries IS NULL THEN NULL
             WHEN t.entries = 0 THEN 0
            -- E.2, E.3, E.4, E.5: Previous value is null
            WHEN LAG(t.entries) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time) IS NULL and LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) >= 0 THEN
                CASE 
                    -- E.2: Previous value is null, diff < 0 → keep current value
                    WHEN t.entries - LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) < 0 THEN t.entries --edge_case_flag = 'YES'
                    WHEN t.entries - LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) >= 0 and t.entries - LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) < t.threshold then t.entries - LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    )
                    WHEN t.entries - LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) >= t.threshold then t.entries --edge_case_flag = 'YES'
                    ELSE t.entries --edge_case_flag
                END
            
            WHEN LAG(t.entries) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time) IS NULL and (LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) < 0 or LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) is null ) THEN t.entries --edge_case_flag = 'YES'
            -- E.6/E.7/E.8: Current value > previous value (diff >= 0)

            WHEN t.entries - LAG(t.entries) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time) >= 0 and t.entries - LAG(t.entries) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time) < t.threshold and LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) >= 0 THEN t.entries - LAG(t.entries) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time)
             WHEN t.entries - LAG(t.entries) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time) >= t.threshold and LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) > 0 THEN t.entries --edge_case_flag = 'YES'---
            WHEN t.entries - LAG(t.entries) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time) >= 0 and (LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) < 0 or LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) is null ) THEN t.entries --edge_case_flag = 'YES'---
            -- E.9/E.10: Current value < previous value (diff < 0)
            WHEN t.entries - LAG(t.entries) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time) < 0 THEN
                CASE
                    -- E.9: Time is between 00:00:00 and 00:05:00 → reset, keep current value
                    WHEN t.date_time = f.reset_timestamp THEN t.entries
                    -- E.10: Time is NOT between 00:00:00 and 00:05:00 → keep current value
                    ELSE t.entries ----edge_case_flag = 'YES'---
                END
            ELSE t.entries --edge_case_flag = 'YES'---
        END AS entries_abs_value,

        CASE
            -- E.1: Current value is null → stays null
            WHEN t.entries IS NULL THEN NULL
             WHEN t.entries = 0 THEN NULL
            -- E.2, E.3, E.4, E.5: Previous value is null
            WHEN LAG(t.entries) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time) IS NULL and LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) >= 0 THEN
                CASE 
                    -- E.2: Previous value is null, diff < 0 → keep current value
                    WHEN t.entries - LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) < 0 THEN 'YES' --edge_case_flag = 'YES'
                    WHEN t.entries - LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) >= 0 and t.entries - LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) < t.threshold then NULL
                    WHEN t.entries - LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) >= t.threshold then 'YES' --edge_case_flag = 'YES'
                    ELSE 'YES' --edge_case_flag
                END
            
            WHEN LAG(t.entries) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time) IS NULL and (LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) < 0 or LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) is null ) THEN 'YES' --edge_case_flag = 'YES'
            -- E.6/E.7/E.8: Current value > previous value (diff >= 0)

            WHEN t.entries - LAG(t.entries) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time) >= 0 and t.entries - LAG(t.entries) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time) < t.threshold and LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) > 0 THEN NULL
             WHEN t.entries - LAG(t.entries) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time) >= t.threshold and LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) > 0 THEN 'YES' --edge_case_flag = 'YES'---
            WHEN t.entries - LAG(t.entries) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time) >= 0 and (LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) < 0 or LAST_VALUE(t.entries IGNORE NULLS) OVER (
                        PARTITION BY t.area_name_xovis, t.queue_name 
                        ORDER BY t.date_time 
                        RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                    ) is null ) THEN 'YES' --edge_case_flag = 'YES'---
            -- E.9/E.10: Current value < previous value (diff < 0)
            WHEN t.entries - LAG(t.entries) OVER (PARTITION BY t.area_name_xovis, t.queue_name ORDER BY t.date_time) < 0 THEN
                CASE
                    -- E.9: Time is between 00:00:00 and 00:05:00 → reset, keep current value
                    WHEN t.date_time = f.reset_timestamp THEN NULL
                    -- E.10: Time is NOT between 00:00:00 and 00:05:00 → keep current value
                    ELSE 'YES' ----edge_case_flag = 'YES'---
                END
            ELSE t.entries --edge_case_flag = 'YES'---
        END AS entries_edge_case_flag

    FROM normal_corrected t
    LEFT JOIN midnight_rest_entries f 
        ON t.area_name_xovis = f.area_name_xovis 
       AND t.queue_name = f.queue_name 
       AND t.date_time = f.reset_timestamp
       AND f.rnk = 1
)

SELECT
    f.date_time,
    f.area_name_xovis,
    f.terminal,
    f.concourse,
    f.direction,
    f.area_category,
    f.area_sub_category,
    f.product_channel,
    f.queue_name,
    CASE WHEN f.USAGE_OBS = 'FALSE' THEN 'INACTIVE' ELSE 'ACTIVE' END AS Queue_Status_OBS,
    TO_NUMBER(f.waiting_time) AS waiting_time_seconds,
    TO_NUMBER(f.predicted_waiting_time) AS predicted_waiting_time_seconds,
    TO_NUMBER(f.displayed_waiting_time) AS displayed_waiting_time_seconds,
    TO_NUMBER(t.forwexit_abs_value) AS passengers_processed,
    CASE WHEN t.forwexit_edge_case_flag IS NULL THEN FALSE ELSE TRUE END AS passengers_processed_edge_case_flag,
    TO_NUMBER(f.open_lines) AS open_lines,
    TO_NUMBER(f.queue_length) AS queue_length,
    TO_NUMBER(t.entries_abs_value) AS entries,
    CASE WHEN t.entries_edge_case_flag IS NULL THEN FALSE ELSE TRUE END AS entries_edge_case_flag,
    TO_NUMBER(f.throughput_xovis) AS throughput_pax_hour,
    TO_NUMBER(f.level_of_service) AS level_of_service,
    case when f.data_gap = 'TRUE' then TRUE else FALSE end AS data_gap_flag
FROM {{ source('XOVIS', 'XOVIS_QUEUE_F') }} f
INNER JOIN results t 
    ON t.area_name_xovis = f.area_name_xovis 
    AND t.queue_name = f.queue_name 
    AND t.date_time = f.date_time
WHERE f.area_name_xovis NOT LIKE 'T1 CI%' and f.usage_obs <> 'FALSE'
AND (
    (SELECT first_run FROM is_first_run)
    OR NOT EXISTS (
        SELECT 1
        FROM last_20_min_value v
        WHERE v.area_name_xovis = f.area_name_xovis
            AND v.queue_name = f.queue_name
            AND v.date_time = f.date_time
    )
)

UNION ALL

-- Include rows with data_gap =  'TRUE' and update_flag = 'YES'
SELECT
    f.date_time,
    f.area_name_xovis,
    f.terminal,
    f.concourse,
    f.direction,
    f.area_category,
    f.area_sub_category,
    f.product_channel,
    f.queue_name,
    CASE WHEN f.USAGE_OBS = 'FALSE' THEN 'INACTIVE' ELSE 'ACTIVE' END AS Queue_Status_OBS,
    TO_NUMBER(f.waiting_time) AS waiting_time_seconds,
    TO_NUMBER(f.predicted_waiting_time) AS predicted_waiting_time_seconds,
    TO_NUMBER(f.displayed_waiting_time) AS displayed_waiting_time_seconds,
    NULL AS passengers_processed,
    FALSE AS passengers_processed_edge_case_flag,
    TO_NUMBER(f.open_lines) AS open_lines,
    TO_NUMBER(f.queue_length) AS queue_length,
    NULL AS entries,
    FALSE AS entries_edge_case_flag,
    TO_NUMBER(f.throughput_xovis) AS throughput_pax_hour,
    TO_NUMBER(f.level_of_service) AS level_of_service,
    TRUE AS data_gap_flag
FROM {{ source('XOVIS', 'XOVIS_QUEUE_F') }} f
WHERE f.update_flag = 'YES' 
    AND f.data_gap = 'TRUE'
    AND f.area_name_xovis NOT LIKE 'T1 CI%' 
    AND f.usage_obs <> 'FALSE'
    AND (
    (SELECT first_run FROM is_first_run)
    OR NOT EXISTS (
        SELECT 1
        FROM last_20_min_value v
        WHERE v.area_name_xovis = f.area_name_xovis
            AND v.queue_name = f.queue_name
            AND v.date_time = f.date_time
    )
)

ORDER BY area_name_xovis, queue_name, date_time