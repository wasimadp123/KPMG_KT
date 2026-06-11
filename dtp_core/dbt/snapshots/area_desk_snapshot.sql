{% snapshot area_desk_d %}
 
{{
    config(
      target_schema='XOVIS',
      target_database='DTP_DATAMART',
      unique_key="concat(coalesce(area_name_xovis, 'NULL'), '|', coalesce(desk_name, 'NULL'))",
      strategy='check',
      check_cols=['Terminal','concourse','direction','area_category','area_sub_category','product_channel','VALID_FROM_XOVIS','VALID_TO_XOVIS','USAGE_OBS','THRESHOLD'],
      invalidate_hard_deletes=True,
    )
}}
 
with source_data
as
(
    select *
from  {{ source('XOVIS_LOOKUPS','AREA_LOOKUP_DESK') }}
)
 
SELECT * FROM source_data
 
 
{% endsnapshot %}