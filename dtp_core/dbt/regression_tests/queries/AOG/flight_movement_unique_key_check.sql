select "Airport", urno, count(*) as count_unique_key 
from DTP_DATAMART.FLIGHT.FLIGHT_MOVEMENT_F
group by  "Airport", urno
having  count(*) > 1;

-- this query returns zero rows
