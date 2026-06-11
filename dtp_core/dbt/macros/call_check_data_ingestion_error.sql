{% macro call_check_data_ingestion_error() %}
    {{ log("Calling stored procedure: DTP_DATAMART.FLIGHT.CHECK_DATA_INGESTION_ERROR()", info=True) }}
    {% set result = run_query("CALL DTP_DATAMART.FLIGHT.CHECK_DATA_INGESTION_ERROR()") %}
    {{ log("Stored procedure executed. Result: " ~ result, info=True) }}
    {{ return(result) }}
{% endmacro %}