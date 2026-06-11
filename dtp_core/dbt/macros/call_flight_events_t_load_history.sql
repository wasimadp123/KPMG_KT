{% macro call_flight_events_t_load_history() %}
    {% do run_query("CALL DTP_SEMANTIC.FLIGHT_EVENTS.FLIGHT_EVENTS_T_LOAD_HISTORY()") %}
    {% do log('call_flight_events_t_load_history procedure executed successfully.', info=True) %}
{% endmacro %}