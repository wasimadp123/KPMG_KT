{% snapshot concourse_to_gate_mapping %}

{{
    config(
      target_schema='FLIGHT',
      target_database='DTP_DATAMART',
      unique_key="concat(coalesce(STAND, 'NULL'), '|', coalesce(AIRPORT, 'NULL'))",
      strategy='check',
      check_cols=['CONCOURSE'],
      invalidate_hard_deletes=True,
    )
}}

select STAND,
       CONCOURSE,
       LATITUDE,
       LONGITUDE,
       ORIENTATION,
       SIZE_CODE,
       CONTACT_TYPE,
       GATE,
       EFFECTIVE_FROM,
       EFFECTIVE_TO,
       TERMINAL,
       AIRPORT
from  {{ source('ODMP', 'CONCOURSE_TO_GATE_MAPPING') }}


{% endsnapshot %}