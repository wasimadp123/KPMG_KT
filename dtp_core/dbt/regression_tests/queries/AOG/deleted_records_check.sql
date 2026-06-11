with aft as
(
select urno,flno,stoa,stod,adid,ftyp,ttyp,rdel from DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.AFTTAB
where  ADID='B'
and ((aibt>='2024-01-01' and aibt < current_date()) or (aobt>='2024-01-01' and aobt < current_date())) and rdel < current_date()
--and rdel is null
),
prod as
(
select urno,flight_direction,flight_number,actual_inblock_time_aibt_dubai,actual_offblock_time_aobt_dubai,actual_on_stand_time_mins, rotation_id
from DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T where
1=1
and airport='DXB'
and flight_direction='B'
and
((dateadd(hour,-4,actual_inblock_time_aibt_dubai)>='2024-01-01' and dateadd(hour,-4,actual_inblock_time_aibt_dubai) <current_date())
or (dateadd(hour,-4,actual_offblock_time_aobt_dubai)>='2024-01-01' and dateadd(hour,-4,actual_offblock_time_aobt_dubai) < current_date()))
)
select * from
(
select B.*,A.RDEL,b.urno as flighturno,a.urno as afturno from aft a right join prod b on a.urno=b.urno
)tbl where rdel is not null;