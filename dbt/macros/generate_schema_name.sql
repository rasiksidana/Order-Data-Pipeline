-- Names schemas "staging" and "marts" rather than "analytics_staging".
{% macro generate_schema_name(custom_schema_name, node) -%}
  {{ custom_schema_name or target.schema }}
{%- endmacro %}
