{% macro call_flight_load_t_load_history() %}
    {% do run_query("CALL DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_T_LOAD_HISTORY()") %}
    {% do log('call_flight_load_t_history procedure executed successfully.', info=True) %}
{% endmacro %}