{{
  config(
    materialized='incremental',
    unique_key='PAX_ID_SK',
    incremental_strategy='delete+insert',
    on_schema_change='ignore', 
    database='DTP_DATAMART',
    schema='UNIFIEDCHECKIN',
    pre_hook = 'TRUNCATE TABLE IF EXISTS DTP_DATAMART.UNIFIEDCHECKIN.EKMACS_Deduplication'
  )
}}


with ek_data as (
    select pax_ref_num, alc2, fltn, TRY_TO_DATE(operation_date, 'DDMONYYYY') as operation_date, uaft, 
           cdat, TRY_TO_TIMESTAMP(udat,'DDMONYYYYHH24MISSFF9' ) as udat, des3,pax_des,odes3, org3,ifltn, 
           ostod_local, stod,
           chkin_method, chkin_start_time, chkin_end_time,bag_pieces,
           bag_wgt, boarding_time,
           group_code, travel_class, pax_skyward_tierlvl, transit_ind,ofltn,
           ssr_info,pax_age,gender,nationality,passport_residence_ctry,
           passport_issue_ctry, booking_status,  _fivetran_synced
    from {{ source('EX_ODMP_2__EKDATAUSER', 'DCSPAXTAB') }}
    where _fivetran_deleted = 'FALSE' 
    union
    select pax_ref_num, alc2, fltn, TRY_TO_DATE(operation_date, 'DDMONYYYY') as operation_date, uaft, 
           cdat, TRY_TO_TIMESTAMP(udat,'DDMONYYYYHH24MISSFF9' ) as udat, des3,pax_des,odes3, org3,ifltn, 
           ostod_local, stod,
           chkin_method, chkin_start_time, chkin_end_time,bag_pieces,
           bag_wgt, boarding_time,
           group_code, travel_class, pax_skyward_tierlvl, transit_ind,ofltn,
           ssr_info,pax_age,gender,nationality,passport_residence_ctry,
           passport_issue_ctry, booking_status,  _fivetran_synced
    from {{ source('EX_ODMP_ARCHIVE_EKDATAUSER', 'DCSPAXTAB_ARCH') }}
    where _fivetran_deleted = 'FALSE'  
),
latest_record as (
    select uaft,
           pax_ref_num,
           fltn,
           alc2,
           coalesce(operation_date,last_value(operation_date ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as operation_date,
           coalesce(cdat,last_value(cdat ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as cdat,
           coalesce(udat,last_value(udat ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as udat,
           coalesce(des3,last_value(des3 ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as des3,
           coalesce(pax_des,last_value(pax_des ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as pax_des,
           coalesce(odes3,last_value(odes3 ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as odes3,
           coalesce(org3,last_value(org3 ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as org3,
           coalesce(ifltn,last_value(ifltn ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as ifltn,
           coalesce(ostod_local,last_value(ostod_local ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as ostod_local,
           coalesce(stod,last_value(stod ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as stod,
           coalesce(chkin_method,last_value(chkin_method ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as chkin_method,
           coalesce(chkin_start_time,last_value(chkin_start_time ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as chkin_start_time,
           coalesce(chkin_end_time,last_value(chkin_end_time ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as chkin_end_time,
           coalesce(bag_pieces,last_value(bag_pieces ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as bag_pieces,
           coalesce(bag_wgt,last_value(bag_wgt ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as bag_wgt,
           coalesce(boarding_time,last_value(boarding_time ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as boarding_time,
           coalesce(group_code,last_value(group_code ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as group_code,
           coalesce(travel_class,last_value(travel_class ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as travel_class,
           coalesce(pax_skyward_tierlvl,last_value(pax_skyward_tierlvl ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as pax_skyward_tierlvl,
           coalesce(transit_ind,last_value(transit_ind ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as transit_ind,
           coalesce(ofltn,last_value(ofltn ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as ofltn,
           coalesce(ssr_info,last_value(ssr_info ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as ssr_info,
           coalesce(pax_age,last_value(pax_age ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as pax_age,
           coalesce(gender,last_value(gender ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as gender,
           coalesce(nationality,last_value(nationality ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as nationality,
           coalesce(passport_residence_ctry,last_value(passport_residence_ctry ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as passport_residence_ctry,
           coalesce(passport_issue_ctry,last_value(passport_issue_ctry ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as passport_issue_ctry,
           coalesce(booking_status,last_value(booking_status ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as booking_status,
           coalesce(_fivetran_synced,last_value(_fivetran_synced ignore nulls) over (partition by pax_ref_num, fltn, uaft, alc2 order by cdat, udat rows between unbounded preceding and unbounded following)) as _fivetran_synced
            
    from ek_data
        qualify row_number() over (partition by pax_ref_num, alc2, fltn, uaft order by cdat desc, udat desc) = 1
)

select *,
       hash(concat(uaft, pax_ref_num, fltn, alc2)) as PAX_ID_SK,
       'Y' as update_flag
from latest_record