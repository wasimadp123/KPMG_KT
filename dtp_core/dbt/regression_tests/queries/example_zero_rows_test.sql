-- This test PASSES if it returns 0 rows (no invalid data found)
-- This test FAILS if it returns any rows (invalid data exists)

select * from dtp_semantic.flight_load.flight_load_t
where airport = 'dummy name';

-- this query returns zero rows