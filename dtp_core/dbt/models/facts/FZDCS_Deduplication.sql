{{
  config(
    materialized ='view',
    database='DTP_DATAMART',
    schema='UNIFIEDCHECKIN'
  )
}}

with de_dup_fzdcs_id as (

                select *,

                        row_number() over (partition by pax_id, flight, flight_date 
                                          order by cast(email_date as timestamp) desc, checkin_time_local_time desc) as rownumber
                from  {{ source('FZDCS_DAILY_EMAIL', 'FZDCS') }}
                where _FIVETRAN_DELETED = 'FALSE'

),

latest_record as (

                select fz.*,
                       hash(concat(fz.pax_id,  fz.flight, fz.flight_date)) as PAX_ID_SK,
                       cast(email_date as TIMESTAMP_NTZ) as extraction_time,
                from de_dup_fzdcs_id fz
                where rownumber = 1

),

pax_journey as (
                select pax_id, flight, flight_date, LISTAGG(WORK_STATION_ID, ',') WITHIN GROUP (ORDER BY rownumber DESC) as WORK_STATION_IDS
                from de_dup_fzdcs_id
                group by pax_id, flight, flight_date
)
 

select l.*, j.WORK_STATION_IDS
from latest_record  l
left join pax_journey j on l.pax_id = j.pax_id and l.flight = j.flight and l.flight_date = j.flight_date