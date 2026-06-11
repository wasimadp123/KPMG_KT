-- This test PASSES if it returns exactly the expected value
-- This test FAILS if it returns any other value

select count(*) from dtp_semantic.flight_load.flight_load_t
where airport = 'dummy name';

-- this query returns the value 0
