{# Use the custom schema verbatim instead of prefixing with the profile schema.
   Without this override, `silver` + `+schema: gold` yields `silver_gold`,
   which would clash with our ClickHouse init (databases created as plain
   `silver` and `gold`). #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
