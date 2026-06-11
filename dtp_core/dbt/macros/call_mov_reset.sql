{% macro call_mov_reset() %}
    {% do run_query("CALL dtp_datamart.flight.flight_mov_reset()") %}
    {% do log('call_mov_reset procedure executed successfully.', info=True) %}
{% endmacro %}