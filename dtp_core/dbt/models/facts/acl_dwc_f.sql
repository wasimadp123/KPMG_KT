{{ 
  config(
    materialized = 'incremental',
    unique_key = 'hash(concat(schedule_load_date,urno))',
    incremental_strategy = 'delete+insert',
    on_schema_change = 'ignore',
    database = 'DTP_DATAMART',
    schema = 'ACL'
  ) 
}}

with schedules as (
    select * , CASE WHEN TO_NUMBER(detm) < TO_NUMBER(artm) and day_offset is null THEN '1' ELSE day_offset END AS adjusted_day_offset
    from {{ source('ODMP_DWC_DBO','SCHEDULES')}} 
),
latest_updates AS (
    SELECT
        urno,
        MAX(schedule_load_date) AS last_update_time
    FROM {{ source('ACL','ACL_DWC_F')}}
    GROUP BY urno
),
recent_records AS (
    SELECT
        q.*
    FROM {{ source('LOGS','AFTTAB_SEASONS_SNAPSHOTS_DWC') }} q
    LEFT JOIN latest_updates lu
        ON q.urno = lu.urno
    WHERE
        -- New URNOs
        lu.urno IS NULL
 
        -- Updated existing URNOs
        OR q.snapshot_date > lu.last_update_time
),

general_case AS (
    SELECT
        a.SNAPSHOT_DATE                                  AS schedule_load_date,
        a.urno,
        b.urno                                           AS schedule_record_urno,
        a.flno                                           AS flight_number,
        trim(REGEXP_REPLACE(a.flno, '[A-Za-z]+$', ''))        AS adjusted_flight_number,
        trim(REGEXP_SUBSTR(a.flno, '[A-Za-z]$'))             AS operational_suffix,
        a.adid                                           AS direction,
        b.lste                                           AS acl_last_updated,
        case when b.act3 is not null and b.act5 is not null then b.act3 else a.act3 end AS aircraft_type_iata,
        b.actn                                           AS action_code,
        CASE WHEN a.adid = 'A' AND b.aal2 IS NOT NULL THEN b.aal2
             WHEN a.adid = 'D' AND b.dal2 IS NOT NULL THEN b.dal2
             ELSE a.alc2 END AS airline_iata,
        CASE WHEN a.adid = 'A' THEN b.reason_code_arr WHEN a.adid = 'D' THEN b.reason_code_dep END AS clear_code,
        CASE 
            WHEN a.adid = 'A' OR COALESCE(b.adjusted_day_offset, 0) = 0 THEN b.freq
            WHEN a.adid = 'D' AND COALESCE(b.adjusted_day_offset, 0) > 0 THEN
                TRANSLATE(
                    RIGHT(b.freq, MOD(b.adjusted_day_offset, 7)) || LEFT(b.freq, 7 - MOD(b.adjusted_day_offset, 7)),
                    '1234567',
                    RIGHT('1234567', 7 - MOD(b.adjusted_day_offset, 7)) || LEFT('1234567', MOD(b.adjusted_day_offset, 7))
                )
        END AS days_of_operation,
        a.hopo                                           AS home_airport_iata,
        CASE WHEN a.adid = 'D' THEN b.dep_next_stn_iata WHEN a.adid = 'A' THEN b.arr_prev_stn_iata END AS last_next_airport_iata,
        CASE WHEN a.adid = 'A' THEN b.arr_org3 WHEN a.adid = 'D' THEN b.dep_final_stn_iata END AS org_dest_airport_iata,
        b.adjusted_day_offset                                     AS overnighting_count,
        CASE WHEN a.adid = 'A' THEN b.requested_arr_slot WHEN a.adid = 'D' THEN b.requested_dep_slot END AS requested_time,
        CASE WHEN a.adid = 'A' THEN a.sibt WHEN a.adid = 'D' THEN a.sobt END AS scheduled_datetime,
        CASE WHEN a.adid = 'A' THEN b.artm WHEN a.adid = 'D' THEN b.detm END AS scheduled_time,
        b.seno                                           AS season,
        b.seat_cap                                       AS seats,
        CASE WHEN a.adid = 'A' THEN b.arr_styp WHEN a.adid = 'D' THEN b.dep_styp END AS service_type_iata,
        CASE 
            WHEN a.adid = 'A' OR COALESCE(b.adjusted_day_offset, 0) = 0 THEN b.date_from
            WHEN a.adid = 'D' AND COALESCE(b.adjusted_day_offset, 0) > 0 THEN DATEADD(day, COALESCE(b.adjusted_day_offset, 0), b.date_from)
        END AS slot_series_start_date,
        CASE 
            WHEN a.adid = 'A' OR COALESCE(b.adjusted_day_offset, 0) = 0 THEN b.date_to
            WHEN a.adid = 'D' AND COALESCE(b.adjusted_day_offset, 0) > 0 THEN DATEADD(day, COALESCE(b.adjusted_day_offset, 0), b.date_to)
        END AS slot_series_end_date,
        CASE WHEN a.adid = 'A' THEN b.arr_term WHEN a.adid = 'D' THEN b.dep_term END AS terminal,

        /* turnaround flight (from afttab) */
        CASE 
            WHEN a.adid = 'D' THEN MAX(CASE WHEN a.adid = 'A' THEN a.flno END) OVER (PARTITION BY a.rkey)
            WHEN a.adid = 'A' THEN MAX(CASE WHEN a.adid = 'D' THEN a.flno END) OVER (PARTITION BY a.rkey)
        END AS turnaround_flight_number_afttab,

        /* turnaround flight (from schedules) */
        CASE 
            WHEN COALESCE(b.AAL2, b.DAL2) IS NOT NULL THEN
                COALESCE(b.AAL2, b.DAL2) || ' ' ||
                trim(REGEXP_REPLACE(REGEXP_REPLACE(CASE WHEN a.adid = 'A' THEN b.DFLN WHEN a.adid = 'D' THEN b.AFLN END, '^0', ''), '[A-Za-z]+$', ''))
            WHEN COALESCE(b.AAL2, b.DAL2) IS NULL AND COALESCE(b.AAL3, b.DAL3) IS NOT NULL THEN
                COALESCE(b.AAL3, b.DAL3) ||
                trim(REGEXP_REPLACE(REGEXP_REPLACE(CASE WHEN a.adid = 'A' THEN b.DFLN WHEN a.adid = 'D' THEN b.AFLN END, '^0', ''), '[A-Za-z]+$', ''))
            ELSE NULL
        END AS turnaround_flight_number_schedules,

        trim(REGEXP_SUBSTR(CASE WHEN a.adid = 'A' THEN b.DFLN WHEN a.adid = 'D' THEN b.AFLN END, '[A-Za-z]$')) AS turnaround_operational_suffix,

        c.newvalue                                       AS original_scheduled_datetime,

        CASE 
            WHEN a.adid = 'D' THEN MAX(CASE WHEN a.adid = 'A' THEN a.urno END) OVER (PARTITION BY a.rkey)
            WHEN a.adid = 'A' THEN MAX(CASE WHEN a.adid = 'D' THEN a.urno END) OVER (PARTITION BY a.rkey)
        END AS turnaround_id_afttab,

        CASE 
            WHEN a.adid = 'D' THEN MAX(CASE WHEN a.adid = 'A' THEN a.sibt END) OVER (PARTITION BY a.rkey)
            WHEN a.adid = 'A' THEN MAX(CASE WHEN a.adid = 'D' THEN a.sobt END) OVER (PARTITION BY a.rkey)
        END AS turnaround_flight_scheduled_time_afttab,

        TO_TIMESTAMP_NTZ(
            DATEADD(
                'day',
                CASE WHEN a.adid = 'A' THEN COALESCE(b.adjusted_day_offset,0) ELSE COALESCE(-b.adjusted_day_offset,0) END,
                DATE(CASE WHEN a.adid = 'A' THEN a.sibt WHEN a.adid = 'D' THEN a.sobt END)
            )
            || ' ' ||
            SUBSTR(CASE WHEN a.adid = 'A' THEN b.DETM WHEN a.adid = 'D' THEN b.ARTM END, 1, 2) || ':' ||
            SUBSTR(CASE WHEN a.adid = 'A' THEN b.DETM WHEN a.adid = 'D' THEN b.ARTM END, 3, 2)
        ) AS turnaround_flight_scheduled_time_schedules,

                CASE 
        WHEN COALESCE(b.AAL2, b.DAL2) IS NOT NULL THEN
            trim(COALESCE(b.AAL2, b.DAL2) || ' ' ||
            REGEXP_REPLACE(
                REGEXP_REPLACE(CASE WHEN a.adid = 'A' THEN b.DFLN WHEN a.adid = 'D' THEN b.AFLN END, '^0', ''), 
                '[A-Za-z]+$', 
                ''
            ))
        WHEN COALESCE(b.AAL2, b.DAL2) IS NULL 
             AND COALESCE(b.AAL3, b.DAL3) IS NOT NULL THEN
            trim(COALESCE(b.AAL3, b.DAL3) ||
            REGEXP_REPLACE(
                REGEXP_REPLACE(CASE WHEN a.adid = 'A' THEN b.DFLN WHEN a.adid = 'D' THEN b.AFLN END, '^0', ''), 
                '[A-Za-z]+$', 
                ''
            ))
        ELSE NULL
        END AS adjusted_turnaround_flight_number,

        CASE WHEN a.adid = 'A' THEN WEEK(a.sibt) WHEN a.adid = 'D' THEN WEEK(a.sobt) END AS week_number,

        case when b.act3 is not null and b.act5 is not null then b.act5 else a.act5 end AS aircraft_type_icao_afttab,
        ad.act5                                   AS aircraft_type_icao_sk_dim,
        b.acis                                           AS aircraft_size_code_icao,
        case when ad.acws >= 0 and ad.acws < 15 then 'A'
           when ad.acws >= 15 and ad.acws < 24 then 'B'
           when ad.acws >= 24 and ad.acws < 36 then 'C'
           when ad.acws >= 36 and ad.acws < 52 then 'D'
           when ad.acws >= 52 and ad.acws < 65 then 'E'
           when ad.acws >= 65 and ad.acws < 80 then 'F'
           when ad.acws >= 80 then 'F+' else null end as aircraft_icao_size_code_dim,
        NULL                                             AS airline_country,
        COALESCE(b.aal3, b.dal3)                         AS airline_icao_afttab,
        d.ICAO_CODE                                 AS airline_icao_sk_dim,
        d.airline_name                                            AS airline_name,
        CASE WHEN a.adid = 'A' THEN b.arr_prev_stn_icao WHEN a.adid = 'D' THEN b.dep_next_stn_icao END AS last_next_airport_icao,
        NULL                                             AS last_next_airport_country,
        CASE WHEN a.adid = 'A' THEN b.arr_org4 WHEN a.adid = 'D' THEN b.dep_final_stn_icao END AS org_dest_airport_icao_schedules,
        la.ICAO_CODE                                   AS org_dest_airport_icao_dim_key,
        la.iata_code as airport_iata_code_dim,
        la.airport_name                                  AS org_dest_airport_name,
        NULL                                             AS org_dest_city,
        NULL                                             AS org_dest_country,
        NULL                                             AS org_dest_region,
        a.schedule_files_urno,
        a.ftyp,
        a.rkey,
        b._fivetran_deleted,
        b.seqn,
        b.WEEK_FREQ           
    FROM recent_records a
    LEFT JOIN SCHEDULES b
               ON a.schedule_files_urno = b.schedule_files_urno
        AND b._fivetran_deleted = 'FALSE'
        AND (
            (
                a.adid = 'A' 
                AND LPAD(TO_VARCHAR(trim(a.fltn)), 4, '0') = LPAD(TO_VARCHAR(trim(b.afln)), 4, '0')
                AND a.stoa BETWEEN b.date_from AND b.date_to
                AND b.artm = CONCAT(LPAD(HOUR(stoa), 2, '0'), LPAD(MINUTE(stoa), 2, '0'))
                AND ((a.org3 = b.ARR_ORG3) OR a.org3 IS NULL)
                -- AND (a.via3 = b.ARR_PREV_STN_IATA OR a.via3 IS NULL)
                AND RIGHT(trim(a.flno), 1) = RIGHT(trim(b.afln), 1)
            )
            OR
            (
                a.adid = 'D'
                AND LPAD(TO_VARCHAR(trim(a.fltn)), 4, '0') = LPAD(TO_VARCHAR(trim(b.dfln)), 4, '0')
                AND a.STOD BETWEEN DATEADD(day, COALESCE(b.adjusted_day_offset, 0), b.date_from) AND DATEADD(day, COALESCE(b.adjusted_day_offset, 0), b.date_to)
                AND b.detm = CONCAT(LPAD(HOUR(stod), 2, '0'), LPAD(MINUTE(stod), 2, '0'))
                AND RIGHT(trim(a.flno), 1) = RIGHT(trim(b.dfln), 1)
                AND ((a.des3 = b.DEP_FINAL_STN_IATA) OR a.des3 IS NULL)
                -- AND (a.via3 = b.DEP_NEXT_STN_IATA OR a.via3 IS NULL)
            )
        )

    AND CHARINDEX(
            TO_VARCHAR(
                EXTRACT('dayofweek_iso',
                    CASE
                        WHEN a.adid = 'A' THEN a.STOA
                        ELSE DATEADD(day, COALESCE(-b.adjusted_day_offset, 0), a.STOD)
                    END::TIMESTAMP
                )
            ),
            b.freq
        ) > 0
        
    AND (
        (a.ALC2 = b.AAL2 OR a.ALC2 = b.DAL2 OR a.ALC3 = b.AAL3 OR a.ALC3 = b.DAL3)
        OR (b.AAL2 IS NULL AND b.AAL3 IS NULL AND b.DAL2 IS NULL AND b.DAL3 IS NULL)
    )
    LEFT JOIN {{ source('ODMP_H00TAB_DWC_API','H_00_TAB')}} c
        ON c.urno = a.urno
        AND ((a.adid = 'A' and c.fieldname = 'SIBT') or (a.adid = 'D' and c.fieldname = 'SOBT'))
        AND c.messagetype = 'SS'
        AND c.newvalue IS NOT NULL
        AND c.oldvalue IS NULL

    LEFT JOIN {{ source('DTP_DATAMART_FLIGHT','AIRCRAFT_TYPE_D')}} ad
        ON COALESCE(a.act3, '') = COALESCE(ad.act3, '')
        AND COALESCE(a.act5, '') = COALESCE(ad.act5, '')
        AND ad.dbt_valid_to IS NULL

    LEFT JOIN {{ source('DTP_DATAMART_FLIGHT','AIRLINE_D') }} d
        ON COALESCE(a.alc2, '') = COALESCE(d.iata_code, '')
    AND COALESCE(a.alc3, '') = COALESCE(d.icao_code, '')
    AND (
            CASE 
                WHEN a.adid = 'A' THEN a.stoa 
                ELSE a.stod 
            END
        )::timestamp_ntz >= d.dbt_valid_from
    AND (
            CASE 
                WHEN a.adid = 'A' THEN a.stoa 
                ELSE a.stod 
            END
        )::timestamp_ntz < COALESCE(d.dbt_valid_to, '9999-12-31'::timestamp_ntz)


    LEFT JOIN {{ source('DTP_DATAMART_FLIGHT','L2_AIRPORT_D')}} la
        ON 
        ((
        COALESCE(a.org3, '') = COALESCE(la.iata_code, '')
        AND COALESCE(a.org4, '') = COALESCE(la.icao_code, '')
        )
        OR
        (
        COALESCE(a.des3, '') = COALESCE(la.iata_code, '')
        AND COALESCE(a.des4, '') = COALESCE(la.icao_code, '')
        ))
        AND (
            CASE 
                WHEN a.adid = 'A' THEN a.stoa 
                ELSE a.stod 
            END
        )::timestamp_ntz >= d.dbt_valid_from
        AND (
            CASE 
                WHEN a.adid = 'A' THEN a.stoa 
                ELSE a.stod 
            END
        )::timestamp_ntz < COALESCE(d.dbt_valid_to, '9999-12-31'::timestamp_ntz)


    WHERE a._fivetran_deleted = 'FALSE'
      AND a.rdel IS NULL 
),

check_fln_from_general_case AS (
    SELECT a.*
    FROM recent_records a
    LEFT JOIN general_case b
        ON a.urno = b.urno
    WHERE b.schedule_files_urno IS NOT NULL
      AND b.schedule_record_urno IS NULL
),

suffix_not_matching AS (
    SELECT
        a.SNAPSHOT_DATE                                  AS schedule_load_date,
        a.urno,
        b.urno                                           AS schedule_record_urno,
        a.flno                                           AS flight_number,
        trim(REGEXP_REPLACE(a.flno, '[A-Za-z]+$', ''))        AS adjusted_flight_number,
        trim(REGEXP_SUBSTR(a.flno, '[A-Za-z]$'))             AS operational_suffix,
        a.adid                                           AS direction,
        b.lste                                           AS acl_last_updated,
        case when b.act3 is not null and b.act5 is not null then b.act3 else a.act3 end AS aircraft_type_iata,             
        b.actn                                           AS action_code,
        CASE WHEN a.adid = 'A' AND b.aal2 IS NOT NULL THEN b.aal2
             WHEN a.adid = 'D' AND b.dal2 IS NOT NULL THEN b.dal2
             ELSE a.alc2 END AS airline_iata,
        CASE WHEN a.adid = 'A' THEN b.reason_code_arr WHEN a.adid = 'D' THEN b.reason_code_dep END AS clear_code,
        CASE 
            WHEN a.adid = 'A' OR COALESCE(b.adjusted_day_offset, 0) = 0 THEN b.freq
            WHEN a.adid = 'D' AND COALESCE(b.adjusted_day_offset, 0) > 0 THEN
                TRANSLATE(
                    RIGHT(b.freq, MOD(b.adjusted_day_offset, 7)) || LEFT(b.freq, 7 - MOD(b.adjusted_day_offset, 7)),
                    '1234567',
                    RIGHT('1234567', 7 - MOD(b.adjusted_day_offset, 7)) || LEFT('1234567', MOD(b.adjusted_day_offset, 7))
                )
        END AS days_of_operation,
        a.hopo                                           AS home_airport_iata,
        CASE WHEN a.adid = 'D' THEN b.dep_next_stn_iata WHEN a.adid = 'A' THEN b.arr_prev_stn_iata END AS last_next_airport_iata,
        CASE WHEN a.adid = 'A' THEN b.arr_org3 WHEN a.adid = 'D' THEN b.dep_final_stn_iata END AS org_dest_airport_iata,
        b.adjusted_day_offset                                     AS overnighting_count,
        CASE WHEN a.adid = 'A' THEN b.requested_arr_slot WHEN a.adid = 'D' THEN b.requested_dep_slot END AS requested_time,
        CASE WHEN a.adid = 'A' THEN a.sibt WHEN a.adid = 'D' THEN a.sobt END AS scheduled_datetime,
        CASE WHEN a.adid = 'A' THEN b.artm WHEN a.adid = 'D' THEN b.detm END AS scheduled_time,
        b.seno                                           AS season,
        b.seat_cap                                       AS seats,
        CASE WHEN a.adid = 'A' THEN b.arr_styp WHEN a.adid = 'D' THEN b.dep_styp END AS service_type_iata,
        CASE 
            WHEN a.adid = 'A' OR COALESCE(b.adjusted_day_offset, 0) = 0 THEN b.date_from
            WHEN a.adid = 'D' AND COALESCE(b.adjusted_day_offset, 0) > 0 THEN DATEADD(day, COALESCE(b.adjusted_day_offset, 0), b.date_from)
        END AS slot_series_start_date,
        CASE 
            WHEN a.adid = 'A' OR COALESCE(b.adjusted_day_offset, 0) = 0 THEN b.date_to
            WHEN a.adid = 'D' AND COALESCE(b.adjusted_day_offset, 0) > 0 THEN DATEADD(day, COALESCE(b.adjusted_day_offset, 0), b.date_to)
        END AS slot_series_end_date,
        CASE WHEN a.adid = 'A' THEN b.arr_term WHEN a.adid = 'D' THEN b.dep_term END AS terminal,

        /* turnaround flight (from afttab) */
        CASE 
            WHEN a.adid = 'D' THEN MAX(CASE WHEN a.adid = 'A' THEN a.flno END) OVER (PARTITION BY a.rkey)
            WHEN a.adid = 'A' THEN MAX(CASE WHEN a.adid = 'D' THEN a.flno END) OVER (PARTITION BY a.rkey)
        END AS turnaround_flight_number_afttab,

        /* turnaround flight (from schedules) */
        CASE 
            WHEN COALESCE(b.AAL2, b.DAL2) IS NOT NULL THEN
                COALESCE(b.AAL2, b.DAL2) || ' ' ||
                trim(REGEXP_REPLACE(REGEXP_REPLACE(CASE WHEN a.adid = 'A' THEN b.DFLN WHEN a.adid = 'D' THEN b.AFLN END, '^0', ''), '[A-Za-z]+$', ''))
            WHEN COALESCE(b.AAL2, b.DAL2) IS NULL AND COALESCE(b.AAL3, b.DAL3) IS NOT NULL THEN
                COALESCE(b.AAL3, b.DAL3) ||
                trim(REGEXP_REPLACE(REGEXP_REPLACE(CASE WHEN a.adid = 'A' THEN b.DFLN WHEN a.adid = 'D' THEN b.AFLN END, '^0', ''), '[A-Za-z]+$', ''))
            ELSE NULL
        END AS turnaround_flight_number_schedules,

        trim(REGEXP_SUBSTR(CASE WHEN a.adid = 'A' THEN b.DFLN WHEN a.adid = 'D' THEN b.AFLN END, '[A-Za-z]$')) AS turnaround_operational_suffix,

        c.newvalue                                       AS original_scheduled_datetime,

        CASE 
            WHEN a.adid = 'D' THEN MAX(CASE WHEN a.adid = 'A' THEN a.urno END) OVER (PARTITION BY a.rkey)
            WHEN a.adid = 'A' THEN MAX(CASE WHEN a.adid = 'D' THEN a.urno END) OVER (PARTITION BY a.rkey)
        END AS turnaround_id_afttab,

        CASE 
            WHEN a.adid = 'D' THEN MAX(CASE WHEN a.adid = 'A' THEN a.sibt END) OVER (PARTITION BY a.rkey)
            WHEN a.adid = 'A' THEN MAX(CASE WHEN a.adid = 'D' THEN a.sobt END) OVER (PARTITION BY a.rkey)
        END AS turnaround_flight_scheduled_time_afttab,

        TO_TIMESTAMP_NTZ(
            DATEADD(
                'day',
                CASE WHEN a.adid = 'A' THEN COALESCE(b.adjusted_day_offset,0) ELSE COALESCE(-b.adjusted_day_offset,0) END,
                DATE(CASE WHEN a.adid = 'A' THEN a.sibt WHEN a.adid = 'D' THEN a.sobt END)
            )
            || ' ' ||
            SUBSTR(CASE WHEN a.adid = 'A' THEN b.DETM WHEN a.adid = 'D' THEN b.ARTM END, 1, 2) || ':' ||
            SUBSTR(CASE WHEN a.adid = 'A' THEN b.DETM WHEN a.adid = 'D' THEN b.ARTM END, 3, 2)
        ) AS turnaround_flight_scheduled_time_schedules,

                CASE 
        WHEN COALESCE(b.AAL2, b.DAL2) IS NOT NULL THEN
            trim(COALESCE(b.AAL2, b.DAL2) || ' ' ||
            REGEXP_REPLACE(
                REGEXP_REPLACE(CASE WHEN a.adid = 'A' THEN b.DFLN WHEN a.adid = 'D' THEN b.AFLN END, '^0', ''), 
                '[A-Za-z]+$', 
                ''
            ))
        WHEN COALESCE(b.AAL2, b.DAL2) IS NULL 
             AND COALESCE(b.AAL3, b.DAL3) IS NOT NULL THEN
            trim(COALESCE(b.AAL3, b.DAL3) ||
            REGEXP_REPLACE(
                REGEXP_REPLACE(CASE WHEN a.adid = 'A' THEN b.DFLN WHEN a.adid = 'D' THEN b.AFLN END, '^0', ''), 
                '[A-Za-z]+$', 
                ''
            ))
        ELSE NULL
        END AS adjusted_turnaround_flight_number,

        CASE WHEN a.adid = 'A' THEN WEEK(a.sibt) WHEN a.adid = 'D' THEN WEEK(a.sobt) END AS week_number,

        case when b.act3 is not null and b.act5 is not null then b.act5 else a.act5 end AS aircraft_type_icao_afttab,
        ad.act5                                   AS aircraft_type_icao_sk_dim,
        b.acis                                           AS aircraft_size_code_icao,
        case when ad.acws >= 0 and ad.acws < 15 then 'A'
           when ad.acws >= 15 and ad.acws < 24 then 'B'
           when ad.acws >= 24 and ad.acws < 36 then 'C'
           when ad.acws >= 36 and ad.acws < 52 then 'D'
           when ad.acws >= 52 and ad.acws < 65 then 'E'
           when ad.acws >= 65 and ad.acws < 80 then 'F'
           when ad.acws >= 80 then 'F+' else null end as aircraft_icao_size_code_dim,
        NULL                                             AS airline_country,
        COALESCE(b.aal3, b.dal3)                         AS airline_icao_afttab,
        d.ICAO_CODE                                 AS airline_icao_sk_dim,
        d.airline_name                                            AS airline_name,
        CASE WHEN a.adid = 'D' THEN b.arr_prev_stn_icao WHEN a.adid = 'A' THEN b.dep_next_stn_icao END AS last_next_airport_icao,
        NULL                                             AS last_next_airport_country,
        CASE WHEN a.adid = 'A' THEN b.arr_org4 WHEN a.adid = 'D' THEN b.dep_final_stn_icao END AS org_dest_airport_icao_schedules,
        la.ICAO_CODE                                   AS org_dest_airport_icao_dim_key,
        la.iata_code as airport_iata_code_dim,
        la.airport_name                                  AS org_dest_airport_name,
        NULL                                             AS org_dest_city,
        NULL                                             AS org_dest_country,
        NULL                                             AS org_dest_region,
        a.schedule_files_urno,
        a.ftyp,
        a.rkey,
        b._fivetran_deleted,
        b.seqn,
        b.WEEK_FREQ           
    FROM check_fln_from_general_case a
    LEFT JOIN SCHEDULES b
               ON a.schedule_files_urno = b.schedule_files_urno
        AND b._fivetran_deleted = 'FALSE'
        AND (
            (
                a.adid = 'A' 
                AND LPAD(TO_VARCHAR(trim(a.fltn)), 4, '0') = LPAD(TO_VARCHAR(trim(b.afln)), 4, '0')
                AND a.stoa BETWEEN b.date_from AND b.date_to
                AND b.artm = CONCAT(LPAD(HOUR(stoa), 2, '0'), LPAD(MINUTE(stoa), 2, '0'))
                AND ((a.org3 = b.ARR_ORG3) OR a.org3 IS NULL)
                -- AND (a.via3 = b.ARR_PREV_STN_IATA OR a.via3 IS NULL)
            )
            OR
            (
                a.adid = 'D'
                AND LPAD(TO_VARCHAR(trim(a.fltn)), 4, '0') = LPAD(TO_VARCHAR(trim(b.dfln)), 4, '0')
                AND a.STOD BETWEEN DATEADD(day, COALESCE(b.adjusted_day_offset, 0), b.date_from) AND DATEADD(day, COALESCE(b.adjusted_day_offset, 0), b.date_to)
                AND b.detm = CONCAT(LPAD(HOUR(stod), 2, '0'), LPAD(MINUTE(stod), 2, '0'))
                AND ((a.des3 = b.DEP_FINAL_STN_IATA) OR a.des3 IS NULL)
                -- AND (a.via3 = b.DEP_NEXT_STN_IATA OR a.via3 IS NULL)
            )
        )

    AND CHARINDEX(
            TO_VARCHAR(
                EXTRACT('dayofweek_iso',
                    CASE
                        WHEN a.adid = 'A' THEN a.STOA
                        ELSE DATEADD(day, COALESCE(-b.adjusted_day_offset, 0), a.STOD)
                    END::TIMESTAMP
                )
            ),
            b.freq
        ) > 0

    AND (
        (a.ALC2 = b.AAL2 OR a.ALC2 = b.DAL2 OR a.ALC3 = b.AAL3 OR a.ALC3 = b.DAL3)
        OR (b.AAL2 IS NULL AND b.AAL3 IS NULL AND b.DAL2 IS NULL AND b.DAL3 IS NULL)
    )
    LEFT JOIN {{ source('ODMP_H00TAB_DWC_API','H_00_TAB')}} c
        ON c.urno = a.urno
        AND ((a.adid = 'A' and c.fieldname = 'SIBT') or (a.adid = 'D' and c.fieldname = 'SOBT'))
        AND c.messagetype = 'SS'
        AND c.newvalue IS NOT NULL
        AND c.oldvalue IS NULL

    LEFT JOIN {{ source('DTP_DATAMART_FLIGHT','AIRCRAFT_TYPE_D')}} ad
        ON COALESCE(a.act3, '') = COALESCE(ad.act3, '')
        AND COALESCE(a.act5, '') = COALESCE(ad.act5, '')
        AND ad.dbt_valid_to IS NULL

    LEFT JOIN {{ source('DTP_DATAMART_FLIGHT','AIRLINE_D') }} d
        ON COALESCE(a.alc2, '') = COALESCE(d.iata_code, '')
    AND COALESCE(a.alc3, '') = COALESCE(d.icao_code, '')
    AND (
            CASE 
                WHEN a.adid = 'A' THEN a.stoa 
                ELSE a.stod 
            END
        )::timestamp_ntz >= d.dbt_valid_from
    AND (
            CASE 
                WHEN a.adid = 'A' THEN a.stoa 
                ELSE a.stod 
            END
        )::timestamp_ntz < COALESCE(d.dbt_valid_to, '9999-12-31'::timestamp_ntz)

    LEFT JOIN {{ source('DTP_DATAMART_FLIGHT','L2_AIRPORT_D')}} la
        ON 
        ((
        COALESCE(a.org3, '') = COALESCE(la.iata_code, '')
        AND COALESCE(a.org4, '') = COALESCE(la.icao_code, '')
        )
        OR
        (
        COALESCE(a.des3, '') = COALESCE(la.iata_code, '')
        AND COALESCE(a.des4, '') = COALESCE(la.icao_code, '')
        ))
        AND (
            CASE 
                WHEN a.adid = 'A' THEN a.stoa 
                ELSE a.stod 
            END
        )::timestamp_ntz >= d.dbt_valid_from
        AND (
            CASE 
                WHEN a.adid = 'A' THEN a.stoa 
                ELSE a.stod 
            END
        )::timestamp_ntz < COALESCE(d.dbt_valid_to, '9999-12-31'::timestamp_ntz)

    WHERE a._fivetran_deleted = 'FALSE'
      AND a.rdel IS NULL 
),

final_rec AS (
    SELECT * FROM general_case where SCHEDULE_RECORD_URNO is not null
    UNION ALL
    SELECT * FROM suffix_not_matching
),

overall AS (
    SELECT
        HASH(CONCAT(schedule_load_date, urno)) AS acl_f_key,
        *
    FROM final_rec
    QUALIFY ROW_NUMBER() OVER (PARTITION BY urno, schedule_load_date ORDER BY seqn DESC) = 1
),

arrival AS (
    SELECT * FROM overall WHERE direction = 'A'
),

departure AS (
    SELECT * FROM overall WHERE direction = 'D'
),

calc AS (
    SELECT
         o.*,
        CASE
            WHEN o.direction = 'A' THEN d.urno
            ELSE a.urno
        END AS turnaround_id_schedules
    FROM overall o
    LEFT JOIN departure d
        ON o.direction = 'A'
        AND o.adjusted_turnaround_flight_number = d.adjusted_flight_number
        AND o.turnaround_flight_scheduled_time_schedules = d.scheduled_datetime
        and coalesce(o.turnaround_operational_suffix,'') = coalesce(d.operational_suffix,'')
    LEFT JOIN arrival a
        ON o.direction = 'D'
        AND o.adjusted_turnaround_flight_number = a.adjusted_flight_number
        AND o.turnaround_flight_scheduled_time_schedules = a.scheduled_datetime
        and coalesce(o.turnaround_operational_suffix,'') = coalesce(a.operational_suffix,'')
)

SELECT
    a.ACL_F_KEY,
    a.SCHEDULE_LOAD_DATE,
    a.URNO,
    a.SCHEDULE_RECORD_URNO,
    a.FLIGHT_NUMBER,
    a.adjusted_flight_number as flight_number_without_suffix,
    a.operational_suffix,
    a.DIRECTION,
    a.ACL_LAST_UPDATED,
    a.AIRCRAFT_TYPE_IATA,
    a.ACTION_CODE,
    a.AIRLINE_IATA,
    a.CLEAR_CODE,
    a.DAYS_OF_OPERATION,
    a.HOME_AIRPORT_IATA,
    a.LAST_NEXT_AIRPORT_IATA,
    a.ORG_DEST_AIRPORT_IATA,
    a.OVERNIGHTING_COUNT,
    a.REQUESTED_TIME,
    a.SCHEDULED_DATETIME,
    a.SCHEDULED_TIME,
    a.SEASON,
    b.season_code as season_dim,
    TRY_TO_NUMBER(a.SEATS) AS seats,
    a.SERVICE_TYPE_IATA,
    a.SLOT_SERIES_START_DATE,
    a.SLOT_SERIES_END_DATE,
    a.TERMINAL,
    a.TURNAROUND_FLIGHT_NUMBER_AFTTAB,
    a.TURNAROUND_FLIGHT_NUMBER_SCHEDULES,
    a.ORIGINAL_SCHEDULED_DATETIME,
    a.TURNAROUND_ID_AFTTAB,
    a.TURNAROUND_ID_SCHEDULES,
    a.TURNAROUND_FLIGHT_SCHEDULED_TIME_AFTTAB,
    a.TURNAROUND_FLIGHT_SCHEDULED_TIME_SCHEDULES,
    a.turnaround_operational_suffix as TURNAROUND_OPERATIONAL_SUFFIX,
    a.WEEK_NUMBER,
    a.AIRCRAFT_TYPE_ICAO_AFTTAB,
    a.AIRCRAFT_TYPE_ICAO_SK_DIM,
    a.AIRCRAFT_SIZE_CODE_ICAO,
    a.aircraft_icao_size_code_dim,
    a.AIRLINE_COUNTRY,
    a.AIRLINE_ICAO_AFTTAB,
    a.AIRLINE_ICAO_SK_DIM,
    a.AIRLINE_NAME,
    a.LAST_NEXT_AIRPORT_ICAO,
    a.airport_iata_code_dim,
    a.LAST_NEXT_AIRPORT_COUNTRY,
    a.org_dest_airport_icao_schedules,
    a.ORG_DEST_AIRPORT_ICAO_DIM_KEY,
    a.ORG_DEST_AIRPORT_NAME,
    a.ORG_DEST_CITY,
    a.ORG_DEST_COUNTRY,
    a.ORG_DEST_REGION,
    a.SCHEDULE_FILES_URNO,
    a.FTYP,
    a.RKEY,
    a._FIVETRAN_DELETED,
    a.SEQN,
    a.WEEK_FREQ,
    st.nature_description as FLIGHT_SERVICE_TYPE_CATEGORY,
    CURRENT_DATE as fact_load_date
FROM calc a
LEFT JOIN {{ source('DTP_DATAMART_FLIGHT','SERVICE_TYPE_D')}} st
        on st.service_type_code = a.SERVICE_TYPE_IATA and st.airport = 'DWC'
LEFT JOIN {{ source('ACL','SEASON_D')}} b 
        on a.scheduled_datetime >= b.season_start and a.scheduled_datetime <= b.season_end and b.dbt_valid_to is null 
QUALIFY ROW_NUMBER() OVER (PARTITION BY a.ACL_F_KEY order by a.SCHEDULE_LOAD_DATE desc) = 1
