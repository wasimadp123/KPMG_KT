-- This test PASSES if it returns 0 rows (no invalid data found)
-- This test FAILS if it returns any rows (invalid data exists)


  select 'invalid_check_in_method' as rule, PAX_ID_SK
  from DTP_DATAMART.UNIFIEDCHECKIN.UNIFIED_CHECK_IN_F
  where CHECK_IN_METHOD_CODE not in 
  (Select check_in_method_code from dtp_datamart.unifiedcheckin.check_in_mode_d );