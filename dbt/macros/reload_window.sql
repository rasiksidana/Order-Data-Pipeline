-- Rows are stamped when their transaction begins, so one can appear a little
-- after a newer one. Looking back 10 minutes picks those up, and it is safe to
-- process an order twice because the models replace it.
{% macro loaded_since_last_run(column) -%}
  {{ column }} > (SELECT coalesce(max(last_loaded_at), '-infinity') - interval '10 minutes' FROM {{ this }})
{%- endmacro %}
