CREATE OR REPLACE PROCEDURE DTP_DATAMART.FLIGHT.FLIGHT_MOV_RESET()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS 'Begin
    UPDATE dtp_datamart.flight.flight_movement_f 
    set update_flag = ''No''
    WHERE update_flag = ''Yes'';

    UPDATE dtp_staging.temp.ek_fz_incr_list
    set inc_flag = ''N''
    WHERE inc_flag = ''Y'';
    
    insert into dtp_staging.logs.records_increments
    select current_timestamp as dt
    , (select count(*) cnt from dtp_datamart.flight.flight_movement_f) as flight_movement_rec_count
    , (select count(*) cnt from dtp_datamart.flight.flight_load_f) as flight_load_rec_count
    , (select count(*) cnt from dtp_datamart.flight.flight_events_f) as flight_events_rec_count
    , (select count(*) cnt from dtp_semantic.flight_load.flight_load_t) as flight_load_t_rec_count
    , (select count(*) cnt from dtp_semantic.flight_events.flight_events_t) as flight_events_t_rec_count;
End';