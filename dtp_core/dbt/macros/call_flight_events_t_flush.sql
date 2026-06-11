{% macro call_flight_events_t_flush() %}
    {% do run_query("CALL dtp_semantic.flight_events.flight_events_t_flush()") %}
    {% do log('flight_events_t_flush procedure executed successfully.', info=True) %}
{% endmacro %}