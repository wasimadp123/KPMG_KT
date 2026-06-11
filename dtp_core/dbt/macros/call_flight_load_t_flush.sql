{% macro call_flight_load_t_flush() %}
    {% do run_query("CALL dtp_semantic.flight_load.flight_load_t_flush()") %}
    {% do log('flight_load_t_flush procedure executed successfully.', info=True) %}
{% endmacro %}