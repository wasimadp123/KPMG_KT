CREATE OR REPLACE PROCEDURE DTP_DATAMART.FLIGHT.FLIGHT_EVENTS_LOAD_HISTORY()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS 'begin
    Truncate Table dtp_datamart.flight.Flight_Events_f;
 -- flight events 
    insert into dtp_datamart.flight.Flight_Events_f
    with latest_events
    as
    (
        select ''DXB'' as hopo, urno, fieldname, max(updatedon) as load_date 
        from dubaiairports_dlhprod_dtp_staging_share.odmp_h00tab_dxb_api.h_00_tab
        where _FIVETRAN_DELETED = ''FALSE''
       -- where urno = ''''2409004719''''
        group by 1,2,3
        union all 
        select ''DWC'' as hopo, urno, fieldname, max(updatedon) as load_date 
        from dubaiairports_dlhprod_dtp_staging_share.odmp_h00tab_dwc_api.h_00_tab
        where _FIVETRAN_DELETED = ''FALSE''
       -- where urno = ''''2409004719''''
        group by 1,2,3
    ), dxb_events
    As(
        select distinct f."Flight_Movement_SK"
            , d.event_code as "Event_Code"
            , d.event_desc as "Event_Desc"
            , d.timestamp_code as "Timestamp_Code"
            , d.timestamp_desc as "Timestamp_Type_Desc"
            , h.usec as "Data_Source"
            , cast(h.newvalue as datetime) as "Event_Timestamp"
            , cast(h.updatedon as datetime) as "Load_Date"
        -- DTP_DATAMART.FLIGHT.FLIGHT_EVENTS_F_SEQ.nextval as  
        from dtp_datamart.flight.flight_movement_f f -- join dtp_staging.odmp.urnos_i i on F."URNO" = i.urno and f."Airport" = i.hopo
        left join dubaiairports_dlhprod_dtp_staging_share.odmp_h00tab_dxb_api.h_00_tab H
        on f.urno = H.URNO and f."Airport" = ''DXB''
        join latest_events le on f.urno = le.urno and h.fieldname = le.fieldname and h.updatedon = le.load_date
        join DTP_DATAMART.flight.Events_Timestamps_Mapping_D d on H.fieldname = d.timestamp_attribute
    ), dwc_events
    As(
        select distinct f."Flight_Movement_SK"
            , d.event_code as "Event_Code"
            , d.event_desc as "Event_Desc"
            , d.timestamp_code as "Timestamp_Code"
            , d.timestamp_desc as "Timestamp_Type_Desc"
            , h.usec as "Data_Source"
            , cast(h.newvalue as datetime) as "Event_Timestamp"
            , cast(h.updatedon as datetime) as "Load_Date"
        -- DTP_DATAMART.FLIGHT.FLIGHT_EVENTS_F_SEQ.nextval as  
        from dtp_datamart.flight.flight_movement_f f -- join dtp_staging.odmp.urnos_i i on F."URNO" = i.urno and f."Airport" = i.hopo
        left join dubaiairports_dlhprod_dtp_staging_share.odmp_h00tab_dwc_api.h_00_tab H
        on f.urno = H.URNO and f."Airport" = ''DWC''
        join latest_events le on f.urno = le.urno and h.fieldname = le.fieldname and h.updatedon = le.load_date
        join DTP_DATAMART.flight.Events_Timestamps_Mapping_D d on H.fieldname = d.timestamp_attribute
    )
    select * from dxb_events
    union 
    select * from dwc_events;
end';