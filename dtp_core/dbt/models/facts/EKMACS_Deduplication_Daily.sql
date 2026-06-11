{{
  config(
    materialized='incremental',
    unique_key='PAX_ID_SK',
    incremental_strategy='delete+insert',
    on_schema_change='ignore', 
    database='DTP_DATAMART',
    schema='UNIFIEDCHECKIN',
    alias = 'EKMACS_DEDUPLICATION',
    pre_hook = "UPDATE DTP_DATAMART.UNIFIEDCHECKIN.EKMACS_DEDUPLICATION SET update_flag = 'N' "
  )
}}


with latest_extract_date_ek as (
  select max(extraction_time) as latest_datetime
  from {{ref('unified_check_in_f')}}
  where data_source = 'EKMACS'
),
ek_data as (
    select pax_ref_num, alc2, fltn, TRY_TO_DATE(operation_date, 'DDMONYYYY') as operation_date, uaft, 
           cdat, TRY_TO_TIMESTAMP(udat,'DDMONYYYYHH24MISSFF9' ) as udat, des3,pax_des,odes3, org3,ifltn, 
           ostod_local, stod,
           chkin_method, chkin_start_time, chkin_end_time,bag_pieces,
           bag_wgt, boarding_time,
           group_code, travel_class, pax_skyward_tierlvl, transit_ind,ofltn,
           ssr_info,pax_age,gender,nationality,passport_residence_ctry,
           passport_issue_ctry, booking_status,  _fivetran_synced
    from {{ source('EX_ODMP_2__EKDATAUSER', 'DCSPAXTAB') }}
    where _fivetran_deleted = 'FALSE' and  CAST( CONVERT_TIMEZONE( 'UTC', 'Asia/Dubai',cdat) as TIMESTAMP_NTZ) > (select latest_datetime from latest_extract_date_ek)
),
latest_record as (
   select uaft,
           pax_ref_num,
           fltn,
           alc2,
           hash(concat(uaft, pax_ref_num, fltn, alc2)) as PAX_ID_SK,
           coalesce(operation_date,last_value(operation_date ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as operation_date,
           coalesce(cdat,last_value(cdat ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as cdat,
           coalesce(udat,last_value(udat ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as udat,
           coalesce(des3,last_value(des3 ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as des3,
           coalesce(pax_des,last_value(pax_des ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as pax_des,
           coalesce(odes3,last_value(odes3 ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as odes3,
           coalesce(org3,last_value(org3 ignore nulls) over (partition by pax_ref_num, fltn,  uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as org3,
           coalesce(ifltn,last_value(ifltn ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as ifltn,
           coalesce(ostod_local,last_value(ostod_local ignore nulls) over (partition by pax_ref_num, fltn,  uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as ostod_local,
           coalesce(stod,last_value(stod ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as stod,
           coalesce(chkin_method,last_value(chkin_method ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as chkin_method,
           coalesce(chkin_start_time,last_value(chkin_start_time ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as chkin_start_time,
           coalesce(chkin_end_time,last_value(chkin_end_time ignore nulls) over (partition by pax_ref_num, fltn,  uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as chkin_end_time,
           coalesce(bag_pieces,last_value(bag_pieces ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as bag_pieces,
           coalesce(bag_wgt,last_value(bag_wgt ignore nulls) over (partition by pax_ref_num, fltn,  uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as bag_wgt,
           coalesce(boarding_time,last_value(boarding_time ignore nulls) over (partition by pax_ref_num, fltn,  uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as boarding_time,
           coalesce(group_code,last_value(group_code ignore nulls) over (partition by pax_ref_num, fltn,  uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as group_code,
           coalesce(travel_class,last_value(travel_class ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as travel_class,
           coalesce(pax_skyward_tierlvl,last_value(pax_skyward_tierlvl ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as pax_skyward_tierlvl,
           coalesce(transit_ind,last_value(transit_ind ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as transit_ind,
           coalesce(ofltn,last_value(ofltn ignore nulls) over (partition by pax_ref_num, fltn,uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as ofltn,
           coalesce(ssr_info,last_value(ssr_info ignore nulls) over (partition by pax_ref_num, fltn,  uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as ssr_info,
           coalesce(pax_age,last_value(pax_age ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as pax_age,
           coalesce(gender,last_value(gender ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as gender,
           coalesce(nationality,last_value(nationality ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as nationality,
           coalesce(passport_residence_ctry,last_value(passport_residence_ctry ignore nulls) over (partition by pax_ref_num, fltn,  uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as passport_residence_ctry,
           coalesce(passport_issue_ctry,last_value(passport_issue_ctry ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as passport_issue_ctry,
           coalesce(booking_status,last_value(booking_status ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as booking_status,
           coalesce(_fivetran_synced,last_value(_fivetran_synced ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as _fivetran_synced
            
    from ek_data
        qualify row_number() over (partition by pax_ref_num, alc2, fltn, uaft order by cdat desc, udat desc) = 1
),

final_record as 
(
  select a.uaft,
           a.pax_ref_num,
           a.fltn,
           a.alc2,
           coalesce(a.operation_date, b.operation_date) as operation_date,
           a.cdat,
           coalesce(a.udat, b.udat) as udat,
           coalesce(a.des3,b.des3) as des3,
           coalesce(a.pax_des,b.pax_des) as pax_des,
           coalesce(a.odes3,b.odes3) as odes3,
           coalesce(a.org3,b.org3) as org3,
           coalesce(a.ifltn,b.ifltn) as ifltn,
           coalesce(a.ostod_local,b.ostod_local) as ostod_local,
           coalesce(a.stod,b.stod) as stod,
           coalesce(a.chkin_method,b.chkin_method) as chkin_method,
           coalesce(a.chkin_start_time,b.chkin_start_time) as chkin_start_time,
           coalesce(a.chkin_end_time,b.chkin_end_time) as chkin_end_time,
           coalesce(a.bag_pieces,b.bag_pieces) as bag_pieces,
           coalesce(a.bag_wgt,b.bag_wgt) as bag_wgt,
           coalesce(a.boarding_time,b.boarding_time) as boarding_time,
           coalesce(a.group_code,b.group_code) as group_code,
           coalesce(a.travel_class,b.travel_class) as travel_class,
           coalesce(a.pax_skyward_tierlvl,b.pax_skyward_tierlvl) as pax_skyward_tierlvl,
           coalesce(a.transit_ind,b.transit_ind) as transit_ind,
           coalesce(a.ofltn,b.ofltn) as ofltn,
           coalesce(a.ssr_info,b.ssr_info) as ssr_info,
           coalesce(a.pax_age,b.pax_age) as pax_age,
           coalesce(a.gender,b.gender) as gender,
           coalesce(a.nationality,b.nationality) as nationality,
           coalesce(a.passport_residence_ctry,b.passport_residence_ctry) as passport_residence_ctry,
           coalesce(a.passport_issue_ctry,b.passport_issue_ctry) as passport_issue_ctry,
           coalesce(a.booking_status,b.booking_status) as booking_status,
           coalesce(a._fivetran_synced,b._fivetran_synced) as _fivetran_synced,
          a.PAX_ID_SK
  from latest_record a 
  left join DTP_DATAMART.UNIFIEDCHECKIN.EKMACS_DEDUPLICATION b 
  on a.PAX_ID_SK =  b.PAX_ID_SK
)

select *,
       'Y' as update_flag
from final_record