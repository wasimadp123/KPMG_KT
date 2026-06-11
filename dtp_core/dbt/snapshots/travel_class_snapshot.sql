{% snapshot travel_class_d %}

{{
    config(
      target_schema='UNIFIEDCHECKIN',
      target_database='DTP_DATAMART',
      unique_key="concat(coalesce(DATASOURCE, 'NULL'), '|', coalesce(TRAVEL_CLASS_CODE , 'NULL'))",
      strategy='check',
      check_cols=['TRAVEL_CLASS'],
      invalidate_hard_deletes=True,
    )
}}

select DATASOURCE,
       TRAVEL_CLASS_CODE,
       TRAVEL_CLASS
from {{ source('ODMP', 'TRAVEL_CLASS_D') }} 

{% endsnapshot %} 