{% macro external_location(relation, config) %}
  {% set tags = config.get('tags', []) %}
  {% set dataset_slug = var('dataset_slug', 'hour_data') %}
  {% set ingested_on = var('source_ingested_on', '2026-09-16') %}
  {% if 'staging' in tags %}
    {{ return(
      's3://' ~ var('staging_bucket', 'staging') ~ '/'
      ~ dataset_slug ~ '/source_ingested_on=' ~ ingested_on ~ '/'
      ~ relation.identifier ~ '.parquet'
    ) }}
  {% elif 'mart' in tags %}
    {{ return(
      's3://' ~ var('mart_bucket', 'mart') ~ '/'
      ~ dataset_slug ~ '/source_ingested_on=' ~ ingested_on ~ '/'
      ~ relation.identifier ~ '.parquet'
    ) }}
  {% else %}
    {{ exceptions.raise_compiler_error(
        'External dbt model must have either the staging or mart tag.'
    ) }}
  {% endif %}
{% endmacro %}
