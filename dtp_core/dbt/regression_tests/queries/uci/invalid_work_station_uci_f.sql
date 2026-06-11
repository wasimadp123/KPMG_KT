-- This test PASSES if it returns 0 rows (no invalid data found)
-- This test FAILS if it returns any rows (invalid data exists)


    select 'invalid_work_station' as rule,  PAX_ID_SK
    from DTP_DATAMART.UNIFIEDCHECKIN.UNIFIED_CHECK_IN_F
    where  WORKSTATION_NO not in 
    (select WORKSTATION_ID from  DTP_DATAMART.UNIFIEDCHECKIN.FZDCS_WORKSTATION_AREA_D );