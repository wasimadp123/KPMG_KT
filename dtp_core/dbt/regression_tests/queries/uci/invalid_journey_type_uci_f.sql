-- This test PASSES if it returns 0 rows (no invalid data found)
-- This test FAILS if it returns any rows (invalid data exists)
select 'invalid_journey_type' as rule,  PAX_ID_SK
    from DTP_DATAMART.UNIFIEDCHECKIN.UNIFIED_CHECK_IN_F
    where  PAX_JOURNEY_TYPE is not null 
    and PAX_JOURNEY_TYPE not in ('Transfer', 'Departure','Transit');