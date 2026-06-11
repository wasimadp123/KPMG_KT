{% macro call_flight_load_flush() %}
    {% do run_query("CALL dtp_datamart.flight.Flight_load_flush()") %}
    {% do log('Flight_load_flush procedure executed successfully.', info=True) %}
{% endmacro %}