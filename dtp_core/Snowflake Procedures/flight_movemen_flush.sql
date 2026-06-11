CREATE OR REPLACE PROCEDURE DTP_DATAMART.FLIGHT.FLIGHT_MOVEMEN_FLUSH()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS 'Begin
    DELETE FROM dtp_datamart.flight.Flight_Movement_F AS A
    USING  dtp_datamart.flight.incr_urnos AS B
    WHERE A."URNO" = B.urno and A."Airport" = b.hopo;
End';