{{
   config(
        materialized='incremental',
        unique_key= 'PAX_ID_SK',
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        database='DTP_SEMANTIC',
        schema='UNIFIEDCHECKIN',
        alias='UNIFIED_CHECK_IN_T',
        pre_hook = 'TRUNCATE TABLE IF EXISTS DTP_SEMANTIC.UNIFIEDCHECKIN.UNIFIED_CHECK_IN_T'
   )
}}

with uci_product_data
as (
    select  PAX_ID,
            pax_name,
            pnr_id,
            flight_number,
            DESTINATION_IATA,
            SCHEDULED_DEPARTURE_TIME_UTC,
            SCHEDULED_DEPARTURE_TIME_DUBAI,
            terminal,
            m.CHECKIN_MODE as  CHECKIN_MODE,
            m.CHECKIN_MODE_DETAIL as CHECKIN_MODE_DETAIL,
            ssk_unit_no,
            SSK_PROCESS_START_TIME_DUBAI,
            SSK_PROCESS_END_TIME_DUBAI,
            WORKSTATION_NO,
            CHECKIN_START_TIME_DUBAI,
            CHECKIN_END_TIME_DUBAI,
            BAG_COUNT,
            TOTAL_WEIGHT_BAGGAGE_KG,
            CHECKIN_AGENT_ID,
            PAX_JOURNEY_TYPE,        
            BOARDING_TIME_UTC,
            GROUP_CHECKIN_CODE,
            VISA_CHECK_REQUIRED,
            tc.TRAVEL_CLASS as PAX_SEAT_CLASS,
            SKYWARDS_TIER,
            SPECIAL_SERVICES_REQUESTS,
            PAX_AGE,
            PAX_GENDER,
            PAX_NATIONALITY,
            PAX_PASSPORT_ISSUE_COUNTRY,
            PAX_RESIDENCE_COUNTRY,
            BOOKING_STATUS,
            transfer_detail,
            uci.data_source ,
            CURRENT_TIMESTAMP() as Load_Date,
            uci.PAX_ID_SK,
            urno,
            BOARDING_PASS_PRINT_TIME_GST,
            UNIQUE_KEY,
            BOARDING_TIME_GST 
            from {{ref('unified_check_in_f')}} uci
            left join {{ source('DTP_DATAMART_UNIFIEDCHECKIN', 'CHECK_IN_MODE_D') }} m on uci.CHECK_IN_METHOD_CODE = m.CHECK_IN_METHOD_CODE 
            and uci.data_source = m.DATASOURCE and m.dbt_valid_to  is null
            left join {{ source('DTP_DATAMART_UNIFIEDCHECKIN', 'TRAVEL_CLASS_D') }} tc on uci.PAX_SEAT_CLASS = tc.TRAVEL_CLASS_CODE 
            and uci.data_source = tc.DATASOURCE and tc.dbt_valid_to  is null
)
select * from uci_product_data