with arr as 
(
select urno,rkey,flno,stoa,stod,adid,ftyp,ttyp,rdel,psta,pstd,aibt,aobt from DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.AFTTAB 
where  
1=1
and (aibt>='2024-01-01' and aibt < current_date())
and adid='A'
and rdel is null and (onbl is not null)
),
dep as 
(
select urno,rkey,flno,stoa,stod,adid,ftyp,ttyp,rdel,psta,pstd,aibt,aobt from DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.AFTTAB 
where  
1=1
--and ((aobt>='2025-01-01' and aobt <'2025-01-01') and adid <>'A')
and adid='D'
and rdel is null and (ofbl is not null)
) ,aftjoin as
(
select a.urno,a.rkey,a.stoa,b.stod, a.adid,b.adid ,datediff(minute,a.stoa,b.stod) groundtime from arr a inner join  dep b on a.urno=b.urno
--and a.rnk=b.rnk 
where 1=1
--and a.urno='2409025002'
), prod as 
( 
select urno,flight_direction,flight_number,scheduled_offblock_time_sobt_dubai,scheduled_inblock_time_sibt_dubai,TOTAL_SCHEDULED_GROUND_DURATION_MINS
from DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T where airport='DXB'
)
select * from aftjoin a left join prod b on a.urno=b.urno
where 1=1
--and a.urno=2409023478
and a.stoa = scheduled_inblock_time_sibt_dubai
and coalesce(groundtime,0) <>coalesce(TOTAL_SCHEDULED_GROUND_DURATION_MINS,0)
;