{% snapshot los_area_pair_snapshot_staging %}
 
{{
    config(
      alias='los_area_pair_d_staging',
      target_schema='SNAPSHOTS',
      target_database='DTP_STAGING',
      unique_key="concat(coalesce(area_name_xovis, 'NULL'), '|', coalesce(queue_name, 'NULL') , '|', coalesce(area_category, 'NULL'), '|', coalesce(area_sub_category, 'NULL'), '|', coalesce(product_channel , 'NULL'))",
      strategy='check',
      check_cols=['area_name_xovis','queue_name','area_category','area_sub_category','product_channel'],
      invalidate_hard_deletes=false,
    )
}}
 
with source_data AS (
    SELECT *
    FROM {{ source('XOVIS_LOOKUPS','AREA_PROCESS_LOS_MAPPING')}}
)
 
SELECT * FROM source_data
 
{% endsnapshot %}