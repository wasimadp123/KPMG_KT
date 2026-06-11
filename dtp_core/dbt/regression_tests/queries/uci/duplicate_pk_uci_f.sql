-- This test PASSES if it returns 0 rows (no invalid data found)
-- This test FAILS if it returns any rows (invalid data exists)

select 'dup_pk' as rule,  PAX_ID_SK
  from DTP_DATAMART.UNIFIEDCHECKIN.UNIFIED_CHECK_IN_F
  group by PAX_ID_SK
  having count(*) > 1
