{{
    config(
        materialized='incremental',
        unique_key='"Flight_Movement_SK"',
        incremental_strategy='delete+insert',
        on_schema_change='ignore'
    )
}}

-- Rolling Window Refresh Strategy: 
-- Airflow handles deletion of recent data (120 days) before running this dbt model
-- This ensures fresh data for the rolling window while preserving historical data beyond the window

with latest_events
as
(
    select 'DXB' as hopo, urno, fieldname, max(updatedon) as load_date 
    from {{ source('ODMP_H00TAB_DXB_API', 'H_00_TAB') }}
    where _fivetran_deleted = 'FALSE'
    group by 1,2,3
    union all 
    select 'DWC' as hopo, urno, fieldname, max(updatedon) as load_date 
    from {{ source('ODMP_H00TAB_DWC_API', 'H_00_TAB') }}
    where _fivetran_deleted = 'FALSE'
    group by 1,2,3
), dxb_events
As(
    select distinct f."Flight_Movement_SK"
        , d.event_code as "Event_Code"
        , d.event_desc as "Event_Desc"
        , d.timestamp_code as "Timestamp_Code"
        , d.timestamp_desc as "Timestamp_Type_Desc"
        , h.usec as "Data_Source"
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(h.newvalue, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as "Event_Timestamp"
        , cast(h.updatedon as TIMESTAMP_LTZ) as "Load_Date"
    from {{ ref('flight_movement_f') }} f 
    left join {{ source('ODMP_H00TAB_DXB_API', 'H_00_TAB') }} H
    on f.urno = H.URNO and f."Airport" = 'DXB' and f.update_flag = 'Yes' and H._FIVETRAN_DELETED = 'FALSE'
    join latest_events le on f.urno = le.urno and h.fieldname = le.fieldname and h.updatedon = le.load_date
    join {{ ref('Events_Timestamps_Mapping_D') }} d on H.fieldname = d.timestamp_attribute
    where (CASE WHEN TRY_CAST(left(h.newvalue, 23) || ' +00:00' AS TIMESTAMP_LTZ) IS NOT NULL THEN 'T' ELSE 'F' END) = 'T'
), dwc_events
As(
    select distinct f."Flight_Movement_SK"
        , d.event_code as "Event_Code"
        , d.event_desc as "Event_Desc"
        , d.timestamp_code as "Timestamp_Code"
        , d.timestamp_desc as "Timestamp_Type_Desc"
        , h.usec as "Data_Source"
        , CAST(CONVERT_TIMEZONE('Asia/Dubai',TO_TIMESTAMP_TZ(left(h.newvalue, 23) || ' +00:00')) AS TIMESTAMP_LTZ) as "Event_Timestamp"
        , cast(h.updatedon as TIMESTAMP_LTZ) as "Load_Date" 
    from {{ ref('flight_movement_f') }} f 
    left join {{ source('ODMP_H00TAB_DWC_API', 'H_00_TAB') }} H
    on f.urno = H.URNO and f."Airport" = 'DWC' and f.update_flag = 'Yes' and H._FIVETRAN_DELETED = 'FALSE'
    join latest_events le on f.urno = le.urno and h.fieldname = le.fieldname and h.updatedon = le.load_date
    join {{ ref('Events_Timestamps_Mapping_D') }} d on H.fieldname = d.timestamp_attribute
    where (CASE WHEN TRY_CAST(left(h.newvalue, 23) || ' +00:00' AS TIMESTAMP_LTZ) IS NOT NULL THEN 'T' ELSE 'F' END) = 'T'
)
select * from dxb_events
union 
select * from dwc_events