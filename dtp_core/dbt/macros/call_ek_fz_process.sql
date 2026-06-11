{% macro call_ek_fz_process() %}
    {% do run_query("CALL DTP_DATAMART.FLIGHT.EK_FZ_PROCESS()") %}
    {% do log('ek_fz_process procedure executed successfully.', info=True) %}
{% endmacro %}