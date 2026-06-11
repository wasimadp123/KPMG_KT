with rkeys as (
select distinct rkey  
from DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.AFTTAB 
where  1=1 and rdel is null and _fivetran_deleted = 'False'
and ((aobt>='2025-01-01' and aobt < current_date()) or (aibt>='2025-01-01' and aibt < current_date()) )
),
rkey_rdel as (
select distinct rkey , max(rdel) over (partition by rkey) rdel  
from DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.AFTTAB 
where  1=1 and rkey in (select rkey from rkeys)),
cacltime as (
select *, datediff(minute,aibt,standendtime) onstandtime , 
        case when adid='B' then round(datediff(second,aobt,aibt)/60,6) end towtime 
from( select urno,rkey,flno,stoa,stod,adid,ftyp,ttyp,psta,pstd,aibt,aobt,
        lead(aobt, 1 ,null)  over  (partition by rkey order by aibt,adid) as standendtime 
        from DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.AFTTAB 
        where 1=1 and rdel is null and _fivetran_deleted = 'False'  and rkey in (select rkey from rkeys)
)),
prod as (
        select urno,flight_direction,flight_number,scheduled_offblock_time_sobt_dubai,
        actual_inblock_time_aibt_dubai,ACTUAL_STAND_OCCUPANCY_END_TIME
        
        ,actual_on_stand_time_mins,ACTUAL_TOW_DURATION_MINS,
        rotation_id from DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T
        where airport='DXB')
select a.*,b.*,rk.rdel from cacltime a left join prod b on a.urno=b.urno
left join rkey_rdel as rk on rk.rkey=a.rkey
where a.adid <>'D' 
and towtime <> ACTUAL_TOW_DURATION_MINS 
and rdel is null
;