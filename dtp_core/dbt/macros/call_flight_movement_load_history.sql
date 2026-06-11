{% macro call_flight_movement_load_history() %}
    {% do run_query("CALL DTP_DATAMART.FLIGHT.FLIGHT_MOVEMENT_LOAD_HISTORY()") %}
    {% do log('call_movement_load_history procedure executed successfully.', info=True) %}
{% endmacro %}