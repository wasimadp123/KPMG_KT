{% macro call_flight_movemen_flush() %}
    {% do run_query("CALL dtp_datamart.flight.Flight_Movemen_flush()") %}
    {% do log('Flight_Movemen_flush procedure executed successfully.', info=True) %}
{% endmacro %}