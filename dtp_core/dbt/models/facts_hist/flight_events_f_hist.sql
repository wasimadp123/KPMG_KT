CREATE OR REPLACE PROCEDURE DTP_DATAMART.FLIGHT.FLIGHT_EVENTS_LOAD_HISTORY()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS begin
 -- flight events 
    Truncate table dtp_datamart.flight.Flight_Events_f;
    insert into dtp_datamart.flight.Flight_Events_f
    with latest_events
as
(
    select 'DXB' as hopo, urno, fieldname, max(updatedon) as load_date 
    from dubaiairports_dlhprod_dtp_staging_share.odmp_h00tab_dxb_api.h_00_tab
    where _fivetran_deleted = 'FALSE'
    group by 1,2,3
    union all 
    select 'DWC' as hopo, urno, fieldname, max(updatedon) as load_date 
    from dubaiairports_dlhprod_dtp_staging_share.odmp_h00tab_dwc_api.h_00_tab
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
    from dtp_datamart.flight.flight_movement_f f
    left join dubaiairports_dlhprod_dtp_staging_share.odmp_h00tab_dxb_api.h_00_tab H
    on f.urno = H.URNO and f."Airport" = 'DXB' and H._FIVETRAN_DELETED = 'FALSE'
    join latest_events le on f.urno = le.urno and h.fieldname = le.fieldname and h.updatedon = le.load_date
    join DTP_DATAMART.flight.Events_Timestamps_Mapping_D d on H.fieldname = d.timestamp_attribute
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
    from dtp_datamart.flight.flight_movement_f f 
    left join dubaiairports_dlhprod_dtp_staging_share.odmp_h00tab_dwc_api.h_00_tab H
    on f.urno = H.URNO and f."Airport" = 'DWC' and H._FIVETRAN_DELETED = 'FALSE'
    join latest_events le on f.urno = le.urno and h.fieldname = le.fieldname and h.updatedon = le.load_date
    join DTP_DATAMART.flight.Events_Timestamps_Mapping_D d on H.fieldname = d.timestamp_attribute
    where (CASE WHEN TRY_CAST(left(h.newvalue, 23) || ' +00:00' AS TIMESTAMP_LTZ) IS NOT NULL THEN 'T' ELSE 'F' END) = 'T'
)
select * from dxb_events
union 
select * from dwc_events;
end