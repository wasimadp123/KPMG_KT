{% macro call_flight_even_flush() %}
    {% do run_query("CALL dtp_datamart.flight.Flight_even_flush()") %}
    {% do log('Flight_even_flush procedure executed successfully.', info=True) %}
{% endmacro %}