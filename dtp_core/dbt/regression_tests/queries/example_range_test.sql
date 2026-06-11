-- This test PASSES if the value is between min_value and max_value
-- This test FAILS if the value is outside the range

select count(*) from dtp_semantic.flight_load.flight_load_t
where airport = 'dummy name';

-- this query returns the value 0
