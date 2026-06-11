create view dtp_staging.odmp.dans_set
as
with Afttab_source as (
select aft.hopo, aft.urno, aft.adid, aft.rwya,aft.rwyd,aft.csgn, aft.fltn, aft.alc2, aft.alc3, aft.regn, aft.aldt, aft.atot , aft.aobt, aft.aibt, aft.stev,org4,des4,rkey,ftyp
from dubaiairports_dlhprod_dtp_staging_share.odmp_dxb_cdc_dbo.afttab aft 
where ((aft.adid='A' and aft.aldt>='2025-01-01' and aft.aldt<='2025-02-28') or (aft.adid='D' and aft.atot>='2025-01-01' and aft.atot<='2025-02-28') or (aft.adid='B' and aft.aobt>='2025-01-01' and aft.aobt<='2025-02-28') or (aft.adid='B' and aft.aibt>='2025-01-01' and aft.aibt<='2025-02-28')) and adid <> 'B' 
),
dans_temp as (
Select 'A' as dir, 'DXB' as hopo, efps_cfi, aircraft_type, aircraft_classification, acid, aldt as actual, eldt as estimate, arwy as runway, adep, ades, wake, route, star as star_sid, approach_type,reg, runway_exit_point as rwy_point, runway_exit_time as rwy_time, stand, terminal, null as asrt, null as asat from dubaiairports_dlhprod_dtp_staging_share.dans.dxb_arrivals 
union
select 'D' as dir, 'DXB' as hopo, efps_cfi,  aircraft_type, aircraft_classification, acid,TRY_TO_TIMESTAMP(ATOT) as actual, --cast(case when atot like '20__-%-%:%:%' then atot else '1900-01-01 00:00:00' end as timestamp) as actual, 
etot as estimate, drwy as runway, adep, ades,wake, route, sid as star_sid, null as approach_type, reg, runway_entry_point as rwy_point, runway_entry_time as rwy_time, stand, null as terminal,asrt, asat from dubaiairports_dlhprod_dtp_staging_share.dans.dxb_departures 
union
select 'D' as dir, 'DWC' as hopo, efps_cfi,  aircraft_type, aircraft_classification, acid, atot as actual, etot as estimate, cast(drwy as varchar) as runway, adep, ades,wake, route, sid as star_sid, null as approach_type, reg, null as rwy_point, null as rwy_time, stand, null as terminal,asrt, asat from dubaiairports_dlhprod_dtp_staging_share.dans.dwc_departures -- runway entry details not available for dwc
union
Select 'A' as dir, 'DWC' as hopo, efps_cfi, aircraft_type, aircraft_classification, acid, aldt as actual, eldt as estimate, cast(arwy as varchar) as runway, adep, ades, wake, route, star as star_sid, approach_type,reg, null as rwy_point, null as rwy_time, stand, null as terminal, null as asrt, null as asat from dubaiairports_dlhprod_dtp_staging_share.dans.dwc_arrivals 
)

select aft.urno,dans.* 
from afttab_source aft
left join
dans_temp dans
on 
(aft.csgn=dans.acid or concat(aft.alc3,aft.fltn)=dans.acid) and aft.regn=dans.reg and case when aft.adid='A' then concat(date(aft.aldt),hour(aft.aldt)) when aft.adid='D' then concat(date(aft.atot),hour(aft.atot)) end = concat(date(dans.actual), hour(dans.actual)) 
and adid = dans.dir and aft.hopo=dans.hopo