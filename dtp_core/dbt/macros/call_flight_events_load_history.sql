{% macro call_flight_events_load_history() %}
    {% do run_query("CALL DTP_DATAMART.FLIGHT.FLIGHT_EVENTS_LOAD_HISTORY()") %}
    {% do log('call_flight_events_load_history procedure executed successfully.', info=True) %}
{% endmacro %}