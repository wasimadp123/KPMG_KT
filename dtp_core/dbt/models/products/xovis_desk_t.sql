{{
   config(
        materialized='incremental',
        unique_key='hash(concat(area_name_xovis,desk_name,to_varchar(date_time)))',
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        database='DTP_SEMANTIC',
        schema='XOVIS',
        alias='XOVIS_DESK_T',
        post_hook=[ """
            -- Reset all flags
            UPDATE {{ source('XOVIS', 'XOVIS_DESK_F') }}
            SET update_flag = 'NO'
            where update_flag = 'YES';

            -- Update last 20-minute window per (area_name_xovis, desk_name)
            UPDATE {{ source('XOVIS', 'XOVIS_DESK_F') }} AS target
            SET update_flag = 'YES'
            FROM (
                SELECT 
                    area_name_xovis,
                    desk_name,
                    date_time
                FROM {{ source('XOVIS', 'XOVIS_DESK_F') }}
                QUALIFY date_time >= MAX(date_time) OVER (PARTITION BY area_name_xovis, desk_name) - INTERVAL '20 MINUTE'
            ) AS recent
            WHERE target.area_name_xovis = recent.area_name_xovis
              AND target.desk_name = recent.desk_name
              AND target.date_time = recent.date_time;
        """ ]
   )
}}

WITH last_20_min_value AS (
    SELECT 
        area_name_xovis,
        desk_name,
        date_time
    FROM {{ source('XOVIS', 'XOVIS_DESK_F') }}
    Where update_flag = 'YES'
    QUALIFY date_time <= MIN(date_time) OVER (PARTITION BY area_name_xovis, desk_name) + INTERVAL '20 MINUTE'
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
        desk_name,
        date_time,
        passengers_processed,
        TO_NUMBER(threshold) AS threshold,
        CASE
            WHEN (
                area_name_xovis IN ('T2-IM Standard Desk', 'T2-IM Smart Gate') 
                AND date_time BETWEEN '2023-09-01' AND '2024-10-22 12:41:00'
            )
            OR (
                area_name_xovis IN ('T1-IM Standard Desk', 'T1-IM Smart Gate') 
                AND date_time BETWEEN '2023-09-01' AND '2025-03-25 16:05:00'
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
                    'CB TSJ Transfer Security J', 'CB TSK Transfer Security K',
                    'T1-IM Marhaba'
                )
            )
            or 
            (
                (area_name_xovis like 'T3-CI%') or (area_name_xovis like 'T3-EM%') or (area_name_xovis like 'T3-CS%')
            )
            THEN 'incremental'
            ELSE 'absolute'
        END AS passengers_processed_type,
    FROM {{ source('XOVIS', 'XOVIS_DESK_F') }}
    WHERE update_flag = 'YES' AND data_gap = 'FALSE'
),

adjusted AS (
    SELECT
        area_name_xovis,
        desk_name,
        date_time,
        passengers_processed_type,
        passengers_processed,
        threshold,
        LAG(passengers_processed) OVER (
            PARTITION BY area_name_xovis, desk_name 
            ORDER BY date_time
        ) AS prev_val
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

results AS (
    SELECT
        t.area_name_xovis,
        t.desk_name,
        t.date_time,

        -- ====================================================================
        -- Forward Exit Logic - Edge Case Implementation Mapping
        -- ====================================================================
        CASE 
            WHEN t.passengers_processed_type = 'incremental' THEN
                CASE 
                    -- FE.6: Current value is null → stays null (Regular case, Edge_Case_Flag = No)
                    WHEN t.passengers_processed IS NULL THEN NULL 
                    
                    -- FE.12: Current value = 0 → value should be 0 (Regular case, Edge_Case_Flag = No)
                    WHEN t.passengers_processed = 0 THEN 0
                    
                    -- When current_adjusted = 0 (no change), return 0 (no passengers processed)
                    -- This must be checked before FE.2 to avoid treating no-change as edge case
                    WHEN t.current_adjusted = 0 
                        AND t.passengers_processed IS NOT NULL 
                        AND t.passengers_processed != 0
                        THEN 0
                    
                    -- Previous value is null - Check for non-null value within 10min window
                    -- FE.7, FE.8, FE.9, FE.10, FE.11: Previous value is null scenarios
                    WHEN LAG(t.passengers_processed) OVER (PARTITION BY t.area_name_xovis, t.desk_name ORDER BY t.date_time) IS NULL 
                        AND LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.desk_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) >= 0 THEN
                        CASE 
                            -- FE.10: Previous value is null, non-null within 10min, current - previous_10 < 0 and abs(diff) >= threshold 
                            --        → reset, keep current value (Regular case, Edge_Case_Flag = No)
                            WHEN t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.desk_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) < 0
                            AND ABS(t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.desk_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            )) >= t.threshold 
                            THEN t.passengers_processed 
                            
                            -- FE.11: Previous value is null, non-null within 10min, current - previous_10 < 0 and abs(diff) < threshold 
                            --        → absolute value (Regular case, Edge_Case_Flag = No)
                            WHEN t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.desk_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) < 0
                            AND ABS(t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.desk_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            )) < t.threshold 
                            THEN ABS(t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.desk_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ))
                            
                            -- FE.8: Previous value is null, non-null within 10min, current - previous_10 >= 0 and < threshold 
                            --       → (Current - previous_10) (Regular case, Edge_Case_Flag = No)
                            WHEN t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.desk_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) >= 0
                            AND t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.desk_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) < t.threshold 
                            THEN t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.desk_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            )
                            
                            -- FE.9: Previous value is null, non-null within 10min, current - previous_10 > 0 and >= threshold 
                            --       → keep current value (Edge case, Edge_Case_Flag = Yes)
                            WHEN t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.desk_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) >= t.threshold 
                            THEN t.passengers_processed
                            
                            -- FE.7: Previous value is null, no non-null value available within 10min 
                            --       → keep current value (Edge case, Edge_Case_Flag = Yes)
                            ELSE t.passengers_processed
                        END
                    
                    -- FE.2: Current value > previous value, (current - previous) >= threshold OR not within 10 min 
                    --       → keep current value (Edge case, Edge_Case_Flag = Yes)
                    --       NOTE: This must be checked BEFORE the adjacent row logic to catch large positive differences
                    WHEN t.current_adjusted >= 0 
                        AND (t.current_adjusted >= t.threshold 
                            OR LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.desk_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) < 0 
                            OR LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.desk_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) IS NULL) 
                        THEN t.passengers_processed
                    
                    -- FE.3: Current value < previous value, within 10 min, diff >= threshold 
                    --       → reset, keep current value (Regular case, Edge_Case_Flag = No)
                    WHEN t.current_adjusted < 0 
                        AND ABS(t.current_adjusted) >= t.threshold 
                        AND LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.desk_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) >= 0 
                        THEN t.passengers_processed
                    
                    -- FE.5: Current value < previous value, NOT within 10 min window 
                    --       → keep current value (Edge case, Edge_Case_Flag = Yes)
                    WHEN t.current_adjusted < 0 
                        AND (LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.desk_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) < 0 OR LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.desk_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) IS NULL) 
                        THEN t.passengers_processed
                    
                    -- FE.4: Current value < previous value, within 10 min, diff < threshold 
                    --       → absolute value (Regular case, Edge_Case_Flag = No)
                    WHEN t.current_adjusted < 0 
                        AND ABS(t.current_adjusted) < t.threshold 
                        AND LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.desk_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) >= 0 
                        THEN ABS(t.current_adjusted)
                    
                    -- Additional logic for handling negative differences in adjacent rows
                    WHEN LEAD(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.desk_name ORDER BY t.date_time) < 0 
                        AND t.current_adjusted > ABS(LEAD(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.desk_name ORDER BY t.date_time)) THEN 
                        t.current_adjusted + LEAD(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.desk_name ORDER BY t.date_time)
                    
                    WHEN LAG(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.desk_name ORDER BY t.date_time) < 0 
                        AND t.current_adjusted > ABS(LAG(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.desk_name ORDER BY t.date_time)) THEN 
                        t.current_adjusted + LAG(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.desk_name ORDER BY t.date_time)
                    
                    -- FE.1/FE.2: Current value > previous value (current_adjusted >= 0)
                    -- When adjacent values have large differences (>threshold) but current_adjusted < threshold, use current_adjusted
                    WHEN (
                        ABS(LEAD(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.desk_name ORDER BY t.date_time)) > t.threshold 
                        OR ABS(LAG(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.desk_name ORDER BY t.date_time)) > t.threshold
                    ) AND t.current_adjusted >= 0 AND t.current_adjusted < t.threshold THEN t.current_adjusted
                    
                    -- FE.1: Current value > previous value, within 10 min, (current - previous) < threshold 
                    --       → (Current value - previous value) (Regular case, Edge_Case_Flag = No)
                    WHEN t.current_adjusted >= 0 
                        AND t.current_adjusted < t.threshold 
                        AND LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.desk_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) >= 0 
                        THEN t.current_adjusted

                    ELSE t.passengers_processed
                END
            ELSE t.passengers_processed
        END AS forwexit_abs_value,

        -- ====================================================================
        -- Edge Case Flag Logic - Maps to same cases as forwexit_abs_value above
        -- ====================================================================
        CASE 
            WHEN t.passengers_processed_type = 'incremental' THEN
                CASE 
                    -- FE.6: Current value is null → Edge_Case_Flag = NULL (Regular case)
                    WHEN t.passengers_processed IS NULL THEN NULL 
                    
                    -- FE.12: Current value = 0 → Edge_Case_Flag = NULL (Regular case)
                    WHEN t.passengers_processed = 0 THEN NULL
                    
                    -- When current_adjusted = 0 (no change), flag = NULL (Regular case)
                    -- This must be checked before FE.2 to avoid treating no-change as edge case
                    WHEN t.current_adjusted = 0 
                        AND t.passengers_processed IS NOT NULL 
                        AND t.passengers_processed != 0
                        THEN NULL
                    
                    -- Previous value is null scenarios
                    WHEN LAG(t.passengers_processed) OVER (PARTITION BY t.area_name_xovis, t.desk_name ORDER BY t.date_time) IS NULL 
                        AND LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.desk_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) >= 0 THEN
                        CASE 
                            -- FE.10: Previous value is null, non-null within 10min, current - previous_10 < 0 and abs(diff) >= threshold 
                            --        → Edge_Case_Flag = NULL (Regular case)
                            WHEN t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.desk_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) < 0
                            AND ABS(t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.desk_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            )) >= t.threshold 
                            THEN NULL
                            
                            -- FE.11: Previous value is null, non-null within 10min, current - previous_10 < 0 and abs(diff) < threshold 
                            --        → Edge_Case_Flag = NULL (Regular case)
                            WHEN t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.desk_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) < 0
                            AND ABS(t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.desk_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            )) < t.threshold 
                            THEN NULL
                            
                            -- FE.8: Previous value is null, non-null within 10min, current - previous_10 >= 0 and < threshold 
                            --       → Edge_Case_Flag = NULL (Regular case)
                            WHEN t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.desk_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) >= 0
                            AND t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.desk_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) < t.threshold 
                            THEN NULL
                            
                            -- FE.9: Previous value is null, non-null within 10min, current - previous_10 > 0 and >= threshold 
                            --       → Edge_Case_Flag = Yes
                            WHEN t.passengers_processed - LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.desk_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) >= t.threshold 
                            THEN 'YES'
                            
                            -- FE.7: Previous value is null, no non-null value available within 10min 
                            --       → Edge_Case_Flag = Yes
                            ELSE 'YES'
                        END
                    
                    -- FE.2: Current value > previous value, (current - previous) >= threshold OR not within 10 min 
                    --       → Edge_Case_Flag = Yes
                    --       NOTE: This must be checked BEFORE the adjacent row logic to catch large positive differences
                    WHEN t.current_adjusted >= 0 
                        AND (t.current_adjusted >= t.threshold 
                            OR LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.desk_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) < 0 
                            OR LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                                PARTITION BY t.area_name_xovis, t.desk_name 
                                ORDER BY t.date_time 
                                RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                            ) IS NULL) 
                        THEN 'YES'
                    
                    -- FE.3: Current value < previous value, within 10 min, diff >= threshold 
                    --       → Edge_Case_Flag = NULL (Regular case)
                    WHEN t.current_adjusted < 0 
                        AND ABS(t.current_adjusted) >= t.threshold 
                        AND LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.desk_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) >= 0 
                        THEN NULL
                    
                    -- FE.5: Current value < previous value, NOT within 10 min window 
                    --       → Edge_Case_Flag = Yes
                    WHEN t.current_adjusted < 0 
                        AND (LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.desk_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) < 0 OR LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.desk_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) IS NULL) 
                        THEN 'YES'
                    
                    -- FE.4: Current value < previous value, within 10 min, diff < threshold 
                    --       → Edge_Case_Flag = NULL (Regular case)
                    WHEN t.current_adjusted < 0 
                        AND ABS(t.current_adjusted) < t.threshold 
                        AND LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.desk_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) >= 0 
                        THEN NULL
                    
                    -- Additional logic for handling negative differences in adjacent rows
                    WHEN LEAD(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.desk_name ORDER BY t.date_time) < 0 
                        AND t.current_adjusted > ABS(LEAD(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.desk_name ORDER BY t.date_time)) THEN 
                        NULL
                    
                    WHEN LAG(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.desk_name ORDER BY t.date_time) < 0 
                        AND t.current_adjusted > ABS(LAG(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.desk_name ORDER BY t.date_time)) THEN 
                        NULL
                    
                    -- FE.1/FE.2: Current value > previous value (current_adjusted >= 0)
                    -- When adjacent values have large differences (>threshold) but current_adjusted < threshold, Edge_Case_Flag = NULL
                    WHEN (
                        ABS(LEAD(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.desk_name ORDER BY t.date_time)) > t.threshold 
                        OR ABS(LAG(t.current_adjusted) OVER (PARTITION BY t.area_name_xovis, t.desk_name ORDER BY t.date_time)) > t.threshold
                    ) AND t.current_adjusted >= 0 AND t.current_adjusted < t.threshold THEN NULL
                    
                    -- FE.1: Current value > previous value, within 10 min, (current - previous) < threshold 
                    --       → Edge_Case_Flag = NULL (Regular case)
                    WHEN t.current_adjusted >= 0 
                        AND t.current_adjusted < t.threshold 
                        AND LAST_VALUE(t.passengers_processed IGNORE NULLS) OVER (
                            PARTITION BY t.area_name_xovis, t.desk_name 
                            ORDER BY t.date_time 
                            RANGE BETWEEN INTERVAL '10 MINUTE' PRECEDING AND INTERVAL '1 SECOND' PRECEDING
                        ) >= 0 
                        THEN NULL

                    ELSE 'YES'
                END
            ELSE NULL
        END AS forwexit_edge_case_flag
    FROM normal_corrected t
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
    f.desk_name,
    TO_NUMBER(f.IsOpen) AS IsOpen,
    CASE WHEN f.USAGE_OBS = 'FALSE' THEN 'INACTIVE' ELSE 'ACTIVE' END AS Desk_Status_OBS,
    TO_NUMBER(t.forwexit_abs_value) AS passengers_processed,
    CASE WHEN t.forwexit_edge_case_flag IS NULL THEN FALSE ELSE TRUE END AS passengers_processed_edge_case_flag,
    TO_NUMBER(f.Capacity_pax_hour) as Capacity_pax_hour,
    f.queue_name_xovis,
    TO_NUMBER(f.Day_Open_Time) as Day_Open_Time,
    TO_NUMBER(f.Day_Pax_Total) as Day_Pax_Total,
    case when f.data_gap = 'TRUE' then TRUE ELSE FALSE END AS data_gap_flag
FROM {{ source('XOVIS', 'XOVIS_DESK_F') }} f
INNER JOIN results t 
    ON t.area_name_xovis = f.area_name_xovis 
    AND t.desk_name = f.desk_name 
    AND t.date_time = f.date_time
WHERE f.area_name_xovis NOT LIKE 'T1 CI%' and f.usage_obs = 'TRUE'
    AND (
        (SELECT first_run FROM is_first_run)
        OR NOT EXISTS (
            SELECT 1
            FROM last_20_min_value v
            WHERE v.area_name_xovis = f.area_name_xovis
              AND v.desk_name = f.desk_name
              AND v.date_time = f.date_time
        )
    )

UNION ALL

-- Include rows with data_gap = 'TRUE' (on first run or when update_flag = 'YES')
SELECT
    f.date_time,
    f.area_name_xovis,
    f.terminal,
    f.concourse,
    f.direction,
    f.area_category,
    f.area_sub_category,
    f.product_channel,
    f.desk_name,
    TO_NUMBER(f.IsOpen) AS IsOpen,
    CASE WHEN f.USAGE_OBS = 'FALSE' THEN 'INACTIVE' ELSE 'ACTIVE' END AS Desk_Status_OBS,
    NULL AS passengers_processed,
    FALSE AS passengers_processed_edge_case_flag,  
    TO_NUMBER(f.Capacity_pax_hour) as Capacity_pax_hour,
    f.queue_name_xovis,
    TO_NUMBER(f.Day_Open_Time) as Day_Open_Time,
    TO_NUMBER(f.Day_Pax_Total) as Day_Pax_Total,
    TRUE AS data_gap_flag
FROM {{ source('XOVIS', 'XOVIS_DESK_F') }} f
WHERE f.update_flag = 'YES' 
    AND f.data_gap = 'TRUE'
    AND f.area_name_xovis NOT LIKE 'T1 CI%'
    AND f.usage_obs = 'TRUE'
    AND (
        (SELECT first_run FROM is_first_run)
        OR NOT EXISTS (
            SELECT 1
            FROM last_20_min_value v
            WHERE v.area_name_xovis = f.area_name_xovis
              AND v.desk_name = f.desk_name
              AND v.date_time = f.date_time
        )
    )

ORDER BY area_name_xovis, desk_name, date_time
