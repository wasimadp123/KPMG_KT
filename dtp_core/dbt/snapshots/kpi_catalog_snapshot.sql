{% snapshot kpi_catalog_snapshot %}

{{
  config(
    target_database='DTP_DATAMART',
    target_schema='CORPORATE_KPI',
    unique_key='kpi_name',
    strategy='check',
    check_cols=[
      'kpi_name',
      'description',
      'business_owner',
      'kpi_status',
      'pillar',
      'metric_type',
      'source_data',
      'dimensions',
      'value_format',
      'display_label',
      'decimal_rounding',
      'calculation_type',
      'aggregation_rules',
      'calculation',
      'selection_criteria',
      'data_quality_rules',
      'threshold',
      'calculation_threshold',
      'frequency_of_updation',
      'sensitivity',
      'access_control',
      'last_modified_by',
      'comments',
      'polarity'
    ],
    invalidate_hard_deletes= false
  )
}}

with existing_kpi_ids as (
  {% if is_incremental() %}
    select distinct 
      kpi_name,
      first_value(kpi_id) over (partition by kpi_name order by dbt_updated_at desc) as existing_kpi_id
    from {{ this }}
    where kpi_name is not null
  {% else %}
    -- First run: no existing data
    select 
      cast(null as varchar) as kpi_name,
      cast(null as varchar) as existing_kpi_id
    where false
  {% endif %}
),
max_kpi_id as (
  {% if is_incremental() %}
    select 
      coalesce(max(cast(regexp_substr(kpi_id, '[0-9]+') as int)), 0) as max_id
    from {{ this }}
    where kpi_id is not null
  {% else %}
    select 0 as max_id
  {% endif %}
),
source_with_ids as (
  select 
    src.kpi_name,
    src.description,
    src.business_owner,
    src.kpi_status,
    src.pillar,
    src.metric_type,
    src.source_data,
    src.dimensions,
    src.value_format,
    src.display_label,
    src.decimal_rounding,
    src.calculation_type,
    src.aggregation_rules,
    src.calculation,
    src.selection_criteria,
    src.data_quality_rules,
    src.threshold,
    src.calculation_threshold,
    src.frequency_of_updation,
    src.sensitivity,
    src.access_control,
    src.last_modified_by,
    src.comments,
    src.polarity,
    existing_ids.existing_kpi_id,
    case 
      when existing_ids.existing_kpi_id is not null then existing_ids.existing_kpi_id
      else 'KPI' || LPAD(
        (select max_id from max_kpi_id) + 
        ROW_NUMBER() over (
          partition by case when existing_ids.existing_kpi_id is null then 1 else 0 end 
          order by src.kpi_name
        ), 
        4, '0'
      )
    end as kpi_id
  from {{ source('CORPORATE_KPI_DEFINITION', 'KPI_CATALOG') }} src
  left join existing_kpi_ids existing_ids on src.kpi_name = existing_ids.kpi_name
  cross join max_kpi_id
)
select 
  kpi_id,
  kpi_name,
  description,
  business_owner,
  coalesce(kpi_status, 'Proposed') as kpi_status,
  pillar,
  metric_type,
  source_data,
  dimensions,
  value_format,
  display_label,
  decimal_rounding,
  calculation_type,
  aggregation_rules,
  calculation,
  selection_criteria,
  data_quality_rules,
  threshold,
  calculation_threshold,
  frequency_of_updation,
  sensitivity,
  access_control,
  last_modified_by,
  comments,
  polarity
from source_with_ids

{% endsnapshot %}