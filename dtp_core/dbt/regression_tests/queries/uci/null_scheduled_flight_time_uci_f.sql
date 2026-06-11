-- This test PASSES if it returns 0 rows (no invalid data found)
-- This test FAILS if it returns any rows (invalid data exists)

 select 'null_scheduled_flight_time' as rule, PAX_ID_SK
  from DTP_DATAMART.UNIFIEDCHECKIN.UNIFIED_CHECK_IN_F
  where SCHEDULED_DEPARTURE_TIME_UTC is null and data_source = 'FZDCS';
  