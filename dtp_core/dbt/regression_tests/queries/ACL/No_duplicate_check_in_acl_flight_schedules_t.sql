select schedule_load_date,urno,home_airport_iata,count(*) from DTP_SEMANTIC.ACL.ACL_FLIGHT_SCHEDULE_UTC_T group by 1,2,3 having count(*) > 1;
