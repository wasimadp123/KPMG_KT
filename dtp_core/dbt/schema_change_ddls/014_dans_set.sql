create or replace view DTP_STAGING.ODMP.DANS_SET copy grants 
as (
with aftaab_dwc
As
(
    SELECT
       afttab.*  
        FROM
           (
               SELECT
                   A.*,
                   ROW_NUMBER() OVER (PARTITION BY URNO ORDER BY lstu DESC) as rn
               FROM
                   DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.odmp_dwc_dbo.afttab A
                   where rdel is null and _FIVETRAN_DELETED = 'FALSE' 
           ) AS afttab
        WHERE
           rn = 1
),Afttab_source as 
(
    select 'DXB' as hopo
        , aft.urno
        , aft.adid
        , aft.rwya
        ,aft.rwyd
        ,aft.csgn
        , aft.fltn
        , aft.alc2
        , aft.alc3
        , aft.regn
        , aft.aldt
        , aft.atot 
        , aft.aobt
        , aft.aibt
        , aft.stev
        ,org4,des4
        ,rkey
        ,ftyp
    from DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.odmp_dxb_cdc_dbo.afttab aft 
    where ((aft.adid='A' and CONVERT_TIMEZONE('UTC', 'Asia/Dubai', aft.aldt)>='2022-06-30') 
    or (aft.adid='D' and CONVERT_TIMEZONE('UTC', 'Asia/Dubai', aft.atot)>='2022-06-30') ) and adid <> 'B'  
    union 
    select 'DWC' as hopo
        , aft.urno
        , aft.adid
        , aft.rwya
        ,aft.rwyd
        ,aft.csgn
        , aft.fltn
        , aft.alc2
        , aft.alc3
        , aft.regn
        , aft.aldt
        , aft.atot 
        , aft.aobt
        , aft.aibt
        , aft.stev
        ,org4,des4
        ,rkey
        ,ftyp
    from aftaab_dwc aft
    where ((aft.adid='A' and CONVERT_TIMEZONE('UTC', 'Asia/Dubai', aft.aldt)>='2022-06-30') 
    or (aft.adid='D' and CONVERT_TIMEZONE('UTC', 'Asia/Dubai', aft.atot)>='2022-06-30') ) and adid <> 'B' 
),
dans_temp as (
Select 'A' as dir
    , 'DXB' as hopo
    , efps_cfi
    , aircraft_type
    , aircraft_classification
    , acid
    , aldt as actual
    , eldt as estimate
    , arwy as runway
    , adep
    , ades
    , wake
    , route
    , star as star_sid
    , approach_type
    , reg
    , runway_exit_point as rwy_point
    , coalesce(runway_exit_time, runway_exit) as rwy_time
    , stand
    , terminal
    , null as asrt
    , null as asat 
    , _fivetran_synced
from DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.dans.dxb_arrivals 
union
select 'D' as dir, 'DXB' as hopo, efps_cfi,  aircraft_type, aircraft_classification, acid,TRY_TO_TIMESTAMP(ATOT) as actual,  
etot as estimate, drwy as runway, adep, ades,wake, route, sid as star_sid, null as approach_type, reg, runway_entry_point as rwy_point, runway_entry_time as rwy_time, stand, null as terminal,asrt, asat , _fivetran_synced from DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.dans.dxb_departures 
union
select 'D' as dir, 'DWC' as hopo, efps_cfi,  aircraft_type, aircraft_classification, acid, atot as actual, etot as estimate, cast(drwy as varchar) as runway, adep, ades,wake, route, sid as star_sid, null as approach_type, reg, null as rwy_point, null as rwy_time, stand, null as terminal,asrt, asat, _fivetran_synced from DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.dans.dwc_departures  
union
Select 'A' as dir, 'DWC' as hopo, efps_cfi, aircraft_type, aircraft_classification, acid, aldt as actual, eldt as estimate, cast(arwy as varchar) as runway, adep, ades, wake, route, star as star_sid, approach_type,reg, null as rwy_point, null as rwy_time, stand, null as terminal, null as asrt, null as asat, _fivetran_synced from DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.dans.dwc_arrivals 
), final_cte
as
(
    select  aft.urno 
            , aft.hopo
            , dans.dir
            , dans.efps_cfi
            , dans.aircraft_type
            , dans.aircraft_classification
            , dans.acid
            , dans.actual
            , dans.estimate
            , dans.runway
            , dans.adep
            , dans.ades
            , dans.wake
            , dans.route
            , dans.star_sid
            , dans.approach_type
            , dans.reg
            , dans.rwy_point
            , dans.rwy_time
            , dans.stand
            , dans.terminal
            , dans.asrt
            , dans.asat
            , dans._fivetran_synced
    from afttab_source aft
    left join
    dans_temp dans
    on 
    (aft.csgn=dans.acid or concat(aft.alc3,aft.fltn)=dans.acid) and aft.regn=dans.reg and 
    case when aft.adid='A' then concat(date(aft.aldt),hour(aft.aldt)) when aft.adid='D' then concat(date(aft.atot),hour(aft.atot)) end = concat(date(dans.actual), hour(dans.actual)) 
    and adid = dans.dir and aft.hopo=dans.hopo
)
select urno
    , dir
    , hopo
    , max(efps_cfi) as efps_cfi
    , max(aircraft_type) as aircraft_type
    , max(aircraft_classification) as aircraft_classification
    , max(acid) as acid
    , max(actual) as actual
    , max(estimate) as estimate
    , max(runway) as runway
    , max(adep) as adep
    , max(ades) as ades
    , max(wake) as wake
    , max(route) as route
    , max(star_sid) as star_sid
    , max(approach_type) as approach_type
    , max(reg) as reg
    , max(rwy_point) as rwy_point
    , max(rwy_time) as rwy_time
    , max(stand) as stand
    , max(terminal) as terminal
    , max(asrt) as asrt
    , max(asat) as asat
    , max(_fivetran_synced) as _fivetran_synced
from final_cte
group by 1,2,3 )
;