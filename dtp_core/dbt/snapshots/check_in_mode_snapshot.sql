{% snapshot check_in_mode_d %}

{{
    config(
      target_schema='UNIFIEDCHECKIN',
      target_database='DTP_DATAMART',
      unique_key="concat(coalesce(DATASOURCE, 'NULL'), '|', coalesce(CHECK_IN_METHOD_CODE , 'NULL'))",
      strategy='check',
      check_cols=['CHECKIN_MODE_DETAIL', 'CHECKIN_MODE'],
      invalidate_hard_deletes=True,
    )
}}

select DATASOURCE,
       CHECK_IN_METHOD_CODE,
       CHECKIN_MODE_DETAIL,
       CHECKIN_MODE
from  {{ source('ODMP', 'CHECK_IN_MODE_D') }}

{% endsnapshot %} 