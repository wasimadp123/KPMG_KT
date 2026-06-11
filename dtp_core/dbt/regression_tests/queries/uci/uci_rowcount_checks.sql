-- This test PASSES if it returns 0 rows (no invalid data found)
-- This test FAILS if it returns any rows (invalid data exists)

with dedup_count_fzdcs as 
(select count(1) cnt from dtp_datamart.unifiedcheckin.fzdcs_deduplication),
fact_count_fzdcs as 
(select count(1) cnt from dtp_datamart.unifiedcheckin.unified_check_in_f where data_source = 'FZDCS'),
product_count_fzdcs as 
(select count(1) cnt from dtp_semantic.unifiedcheckin.unified_check_in_t where data_source = 'FZDCS'),
dedup_count_ekamcs as 
(select count(1) cnt from dtp_datamart.unifiedcheckin.EKMACS_DEDUPLICATION where org3 = 'DXB'),
fact_count_ekamcs as 
(select count(1) cnt from dtp_datamart.unifiedcheckin.unified_check_in_f where data_source = 'EKMACS'),
product_count_ekamcs as 
(select count(1) cnt from dtp_semantic.unifiedcheckin.unified_check_in_t where data_source = 'EKMACS')


select 'FZDCS' as Datasource,  dedup_count_fzdcs.cnt  as dedup_count, 
fact_count_fzdcs.cnt as  fact_count , 
product_count_fzdcs.cnt as product_count
from dedup_count_fzdcs
cross join fact_count_fzdcs
cross join product_count_fzdcs
where  dedup_count_fzdcs.cnt <> fact_count_fzdcs.cnt
or dedup_count_fzdcs.cnt <> product_count_fzdcs.cnt
or fact_count_fzdcs.cnt <> product_count_fzdcs.cnt

UNION ALL

select 'EKMACS' as Datasource,   dedup_count_ekamcs.cnt  as dedup_count, 
fact_count_ekamcs.cnt as  fact_count , 
product_count_ekamcs.cnt as product_count
from dedup_count_ekamcs
cross join fact_count_ekamcs
cross join product_count_ekamcs
where  dedup_count_ekamcs.cnt <> fact_count_ekamcs.cnt
or dedup_count_ekamcs.cnt <> product_count_ekamcs.cnt
or fact_count_ekamcs.cnt <> product_count_ekamcs.cnt;