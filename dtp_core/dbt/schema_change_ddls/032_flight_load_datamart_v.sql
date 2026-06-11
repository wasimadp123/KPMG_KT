create or replace view DTP_DATAMART.FLIGHT.FL_PAX_DETAILS_V  copy grants as ( 

select 
t.urno,
t.flight_number,
t.airport,
t.airline_group,
t.O_D,
flight_direction,
flight_nature_code,
flight_nature,
t.scheduled_time_dubai,
t.actual_time_dubai,
t.total_passengers,
t.total_passengers_source,
t.transfer_passengers,
CASE
            WHEN FM.airline_group = 'OAL' THEN
              CASE
                when year(FM."Flight_Scheduled_Time") <= 2024 then 
                  case
                    WHEN Passengers_Transfer_PTM IS NOT NULL
                      AND Passengers_Transfer_PTM <> 0
                      AND passengers_total_ldm   > 0
                      AND passengers_total_ldm   >  Passengers_Transfer_PTM
                    THEN 'PTM'
                    WHEN (passengers_direct_psc   IS NOT NULL and passengers_direct_psc <> 0)
                      OR (passengers_transfer_psc IS NOT NULL and passengers_transfer_psc <> 0)
                    THEN 'PSC'
                    ELSE 'USR'
                  end
 
                when year(FM."Flight_Scheduled_Time") >= 2025 then 
                  case
                    WHEN (passengers_direct_psc   IS NOT NULL and passengers_direct_psc <> 0)
                      OR (passengers_transfer_psc IS NOT NULL and passengers_transfer_psc <> 0)
                    THEN 'PSC'
 
                    WHEN Passengers_Transfer_PTM IS NOT NULL
                      AND Passengers_Transfer_PTM <> 0
                      AND passengers_total_ldm   > 0
                      AND passengers_total_ldm   >  Passengers_Transfer_PTM
                    THEN 'PTM'
                    ELSE 'USR'
                  end
 
              END
            WHEN FM.airline_group = 'EK' THEN
              CASE
                WHEN ek_transfer_passengers IS NOT NULL
                THEN 'EK Monthly'
                WHEN Passengers_Transfer_PTM > passengers_total_ldm
                  AND passengers_total_ldm > 0
                THEN 'LDM'
                WHEN Passengers_Transfer_PTM IS NOT NULL
                  AND Passengers_Transfer_PTM <> 0
                  AND passengers_total_ldm > 0
                THEN 'PTM'
                ELSE 'USR'
              END
            WHEN FM.airline_group = 'FZ' THEN
              CASE
                WHEN fz_transfer_passengers IS NOT NULL
                THEN 'FZ Monthly'
                WHEN Passengers_Transfer_PTM > passengers_total_ldm
                  AND passengers_total_ldm > 0
                THEN 'LDM'
                WHEN Passengers_Transfer_PTM IS NOT NULL
                  AND Passengers_Transfer_PTM <> 0
                  AND passengers_total_ldm > 0
                THEN 'PTM'
                ELSE 'USR'
              END
            ELSE NULL
          END as transfer_passengers_source,
t.direct_passengers,
t.seat_count,
 
CASE WHEN fm.airline_group = 'OAL' 
    AND f.seat_capacity >= coalesce(total_passengers, 0) THEN 'AFTTAB'
  WHEN fm.airline_group = 'OAL' 
    AND f.capa_seats  >= coalesce(total_passengers, 0) THEN 'CAPA'
  WHEN fm.airline_group = 'EK' 
    AND ek_seats    >= coalesce(total_passengers, 0) THEN 'EK Monthly'
  WHEN fm.airline_group = 'EK' 
    AND f.seat_capacity >= coalesce(total_passengers, 0) THEN 'AFTTAB'
  WHEN fm.airline_group = 'EK' 
    AND f.capa_seats  >= coalesce(total_passengers, 0) THEN 'CAPA'
  WHEN fm.airline_group = 'FZ' 
    AND fz_seats    >= coalesce(total_passengers, 0) THEN 'FZ Monthly'
  WHEN fm.airline_group = 'FZ' 
    AND f.seat_capacity >= coalesce(total_passengers, 0) THEN 'AFTTAB'
  WHEN fm.airline_group = 'FZ' 
    AND f.capa_seats  >= coalesce(total_passengers, 0) THEN 'CAPA'
  ELSE NULL
END AS seat_count_source,
 
-- ek
f.ek_total_passengers,
f.ek_transfer_passengers,
f.ek_seats,

--fz
f.fz_total_passengers,
f.fz_transfer_passengers,
f.fz_seats,

--ldm
f.passengers_total_ldm,
 
--psc
f.passengers_direct_psc,
passengers_transfer_psc,
 
--ptm
f.Passengers_Transfer_PTM,
 
--usr
f.passengers_total_user,
f.passengers_transfer_user,
 
--capa
f.capa_seats,
 
--afttab
f.seat_capacity as afttab_seats
 
 
from DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_T t
join DTP_DATAMART.FLIGHT.Flight_Movement_F fm 
on fm.urno = t.urno and t.airport= fm."Airport"
join DTP_DATAMART.FLIGHT.Flight_Load_F f 
on FM."Flight_Movement_SK" = F.Flight_Movement_SK  
) ;

GRANT SELECT ON view DTP_DATAMART.FLIGHT.FL_PAX_DETAILS_V TO ROLE ROLE_FORECASTING_ANALYST;

GRANT SELECT ON VIEW DTP_DATAMART.FLIGHT.FL_PAX_DETAILS_V  TO ROLE ROLE_BT_DATA_CHAMPION;