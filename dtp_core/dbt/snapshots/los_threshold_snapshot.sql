{% snapshot los_threshold_d %}
 
{{
    config(
      target_schema='XOVIS',
      target_database='DTP_DATAMART',
      unique_key="concat(coalesce(los_threshold, 'NULL'), '|', coalesce(process, 'NULL'))",
      strategy='check',
      check_cols=['lower_limit_seconds','upper_limit_seconds'],
      invalidate_hard_deletes=True,
    )
}}
 
with source_data AS (
    SELECT *
    FROM {{ source('XOVIS_LOOKUPS','LOS_THRESHOLD_LOOKUP_SECONDS')}}
)
 
SELECT * FROM source_data
 
{% endsnapshot %}