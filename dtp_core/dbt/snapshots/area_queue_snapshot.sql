{% snapshot area_queue_d %}
 
{{
    config(
      target_schema='XOVIS',
      target_database='DTP_DATAMART',
      unique_key="concat(coalesce(area_name_xovis, 'NULL'), '|', coalesce(queue_name, 'NULL'))",
      strategy='check',
      check_cols=['Terminal','concourse','direction','area_category','area_sub_category','product_channel','valid_from','valid_to','usage_obs','reason_for_exclusion','THRESHOLD'],
      invalidate_hard_deletes=True,
    )
}}
 
with source_data
as
(
    select *
from  {{ source('XOVIS_LOOKUPS','AREA_LOOKUP_QUEUE') }}
)
 
SELECT * FROM source_data
 
 
{% endsnapshot %}