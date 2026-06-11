with max_timestamp as 
(
select
max(date_time) as max_ts
from dtp_semantic.xovis.xovis_queue_t
),
raw as (
select
plce,
inam,
date_trunc('minute', cdat) as cdat,
row_number() over (partition by plce, inam, date_trunc('minute', cdat) order by cdat desc) as rn,
forwexits_value,
entries_value,
waitb_value,
waitf_value,
waitdisplay_value,
openlines_value,
queuelength_value,
throughput_value
from dubaiairports_dlhprod_dtp_staging_share.xovis_dwtrans_queue.qintab_pivoted_queue qpq
left join dtp_datamart.xovis.area_queue_d aqd
on qpq.plce = aqd.area_name_xovis
and qpq.inam = aqd.queue_name
where plce not like 'T1 CI'
and aqd.usage_obs <> 'FALSE'
),
raw_count as
(select 
plce,
inam,
count(cdat) as count_minutes_raw,
count(forwexits_value) as count_pp_raw,
count(entries_value) as count_entries_raw,
count(waitb_value) as count_waiting_time_raw,
count(waitf_value) as count_predicted_waiting_time_raw,
count(waitdisplay_value) as count_displayed_waiting_time_raw,
count(openlines_value) as count_open_lines_raw,
count(throughput_value) as count_throughput_raw,
count(queuelength_value) as count_queue_length_raw
from raw r
cross join 
max_timestamp mt
where r.rn = 1
and r.cdat <= mt.max_ts
group by plce, inam
),
product as
(select
area_name_xovis,
queue_name,
count(date_time) as count_minutes_product,
count(passengers_processed) as count_pp_product,
count(entries) as count_entries_product,
count(waiting_time_seconds) as count_waiting_time_product,
count(predicted_waiting_time_seconds) as count_predicted_waiting_time_product,
count(displayed_waiting_time_seconds) as count_displayed_waiting_time_product,
count(open_lines) as count_open_lines_product,
count(queue_length) as count_queue_length_product,
count(throughput_pax_hour) as count_throughput_product
from dtp_semantic.xovis.xovis_queue_t
where data_gap_flag = 'FALSE'
group by
area_name_xovis,
queue_name
)
select 
rd.plce,
rd.inam,
rd.count_minutes_raw,
p.count_minutes_product,
rd.count_pp_raw,
p.count_pp_product,
rd.count_entries_raw,
p.count_entries_product,
rd.count_waiting_time_raw,
p.count_waiting_time_product,
rd.count_predicted_waiting_time_raw,
p.count_predicted_waiting_time_product,
rd.count_displayed_waiting_time_raw,
p.count_displayed_waiting_time_product,
rd.count_open_lines_raw,
p.count_open_lines_product,
rd.count_queue_length_raw,
p.count_queue_length_product,
rd.count_throughput_raw,
p.count_throughput_product,
case 
    when rd.count_minutes_raw - p.count_minutes_product > 0 then rd.count_minutes_raw - p.count_minutes_product || ' MINUTES MISSING IN PRODUCT'
    when rd.count_minutes_raw - p.count_minutes_product < 0 then abs(rd.count_minutes_raw - p.count_minutes_product) || ' MINUTES MISSING IN RAW DATA'
    when rd.count_pp_raw - p.count_pp_product > 0 then rd.count_pp_raw - p.count_pp_product || ' PASSENGERS PROCESSED MISSING IN PRODUCT'
    when rd.count_pp_raw - p.count_pp_product < 0 then abs(rd.count_pp_raw - p.count_pp_product) || ' PASSENGERS PROCESSED MISSING IN RAW DATA'
    when rd.count_entries_raw - p.count_entries_product > 0 then rd.count_entries_raw - p.count_entries_product || ' ENTRIES MISSING IN PRODUCT'
    when rd.count_entries_raw - p.count_entries_product < 0 then rd.count_entries_raw - p.count_entries_product || ' ENTRIES MISSING IN RAW DATA'
    when rd.count_waiting_time_raw - p.count_waiting_time_product > 0 then rd.count_waiting_time_raw - p.count_waiting_time_product || ' WAITING TIME MISSING IN PRODUCT'
    when rd.count_waiting_time_raw - p.count_waiting_time_product < 0 then abs(rd.count_waiting_time_raw - p.count_waiting_time_product) || ' WAITING TIME MISSING IN RAW DATA'
    when rd.count_predicted_waiting_time_raw - p.count_predicted_waiting_time_product > 0 then rd.count_predicted_waiting_time_raw - p.count_predicted_waiting_time_product || ' PREDICTED WAITING TIME MISSING IN PRODUCT'
    when rd.count_predicted_waiting_time_raw - p.count_predicted_waiting_time_product < 0 then abs(rd.count_predicted_waiting_time_raw - p.count_predicted_waiting_time_product) || ' PREDICTED WAITING TIME MISSING IN RAW DATA'
    when rd.count_displayed_waiting_time_raw - p.count_displayed_waiting_time_product > 0 then count_displayed_waiting_time_raw - p.count_displayed_waiting_time_product || ' DISPLAYED WAITING TIME MISSING IN PRODUCT'
    when rd.count_displayed_waiting_time_raw - p.count_displayed_waiting_time_product < 0 then abs(count_displayed_waiting_time_raw - p.count_displayed_waiting_time_product) || ' DISPLAYED WAITING TIME MISSING IN RAW DATA'
    when rd.count_open_lines_raw - p.count_open_lines_product > 0 then rd.count_open_lines_raw - p.count_open_lines_product || ' OPEN LINES MISSING IN PRODUCT'
    when rd.count_open_lines_raw - p.count_open_lines_product < 0 then abs(rd.count_open_lines_raw - p.count_open_lines_product) || ' OPEN LINES MISSING IN RAW DATA'
    when rd.count_queue_length_raw - p.count_queue_length_product > 0 then rd.count_queue_length_raw - p.count_queue_length_product || ' QUEUE LENGTH MISSING IN PRODUCT'
    when rd.count_queue_length_raw - p.count_queue_length_product < 0 then abs(rd.count_queue_length_raw - p.count_queue_length_product) || ' QUEUE LENGHT MISSING IN RAW DATA'
    when rd.count_throughput_raw - p.count_throughput_product > 0 then rd.count_throughput_raw - p.count_throughput_product || ' THROUGHPUT MISSING IN PRODUCT'
    when rd.count_throughput_raw - p.count_throughput_product < 0 then abs(rd.count_throughput_raw - p.count_throughput_product) || ' THROUGHPUT MISSING IN RAW DATA'
    else 'MATCHING'
end as status
from raw_count rd
left join product p
on rd.plce = p.area_name_xovis
and rd.inam = p.queue_name
where rd.plce not like '%T1 CI%'
and rd.count_minutes_raw <> p.count_minutes_product
or rd.count_pp_raw <> p.count_pp_product
or rd.count_entries_raw <> p.count_entries_product
or rd.count_waiting_time_raw <> p.count_waiting_time_product
or rd.count_predicted_waiting_time_raw <> p.count_predicted_waiting_time_product
or rd.count_displayed_waiting_time_raw <> p.count_displayed_waiting_time_product
or rd.count_open_lines_raw <> p.count_open_lines_product
or rd.count_queue_length_raw <> p.count_queue_length_product
or rd.count_throughput_raw <> p.count_throughput_product
order by rd.plce, rd.inam
;