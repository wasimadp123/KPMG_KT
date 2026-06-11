{% snapshot season_d %}

{{
    config(
      target_schema='ACL',
      target_database='DTP_DATAMART',
      unique_key='SENO',
      strategy='check',
      check_cols=['season_code', 'Season_Key','year_num','season_start','season_end'],
      invalidate_hard_deletes=True
    )
}}

WITH source_data AS (
    SELECT DISTINCT
        TRIM(SENO) AS SENO,
        COALESCE(NULLIF(TRIM(SENO), ''), 'N/A') AS season_code
    FROM {{ source('ODMP_DXB_DBO','SCHEDULES')}}
),

parsed AS (
    SELECT
        seno,
        season_code,
        UPPER(LEFT(season_code, 1)) AS season_type,
        2000 + TRY_TO_NUMBER(SUBSTR(season_code, 2)) AS year_num
    FROM source_data
),

calc AS (
    SELECT
        seno,
        season_code,
        season_type,
        year_num,
        
        CASE 
            WHEN season_type = 'W' THEN 
                /* Winter Start: Last Sunday of October of same year */
                DATEADD(
                    DAY,
                    -((DAYOFWEEK(LAST_DAY(DATE_FROM_PARTS(year_num, 10, 1))) % 7)),
                    LAST_DAY(DATE_FROM_PARTS(year_num, 10, 1))
                )
            ELSE 
                /* Summer Start: Last Sunday of March of same year */
                DATEADD(
                    DAY,
                    -((DAYOFWEEK(LAST_DAY(DATE_FROM_PARTS(year_num, 3, 1))) % 7)),
                    LAST_DAY(DATE_FROM_PARTS(year_num, 3, 1))
                )
        END AS season_start,

        CASE 
            WHEN season_type = 'W' THEN 
                /* Winter End: Last Saturday of March of next year */
                DATEADD(
                    DAY,
                    -((DAYOFWEEK(LAST_DAY(DATE_FROM_PARTS(year_num + 1, 3, 1))) % 7) + 1),
                    LAST_DAY(DATE_FROM_PARTS(year_num + 1, 3, 1))
                )
            ELSE 
                /* Summer End: Last Saturday of October of same year */
                DATEADD(
                    DAY,
                    -((DAYOFWEEK(LAST_DAY(DATE_FROM_PARTS(year_num, 10, 1))) % 7) + 1),
                    LAST_DAY(DATE_FROM_PARTS(year_num, 10, 1))
                )
        END AS season_end
    FROM parsed
)

SELECT
    ROW_NUMBER() OVER (ORDER BY season_code) AS Season_Key,
    seno,
    season_code,
    CASE 
        WHEN season_type = 'S' THEN 'Summer' 
        WHEN season_type = 'W' THEN 'Winter' 
    END AS season_type,
    year_num,
    /* Explicitly convert to timestamp_ntz with time component */
    TO_TIMESTAMP_NTZ(TO_CHAR(season_start, 'YYYY-MM-DD') || ' 00:00:00') AS season_start,
    TO_TIMESTAMP_NTZ(TO_CHAR(season_end, 'YYYY-MM-DD') || ' 23:59:59') AS season_end
FROM calc
ORDER BY season_code


{% endsnapshot %}