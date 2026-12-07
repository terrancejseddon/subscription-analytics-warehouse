{% macro cents_to_dollars(column_name) -%}
    CAST(ROUND(CAST({{ column_name }} AS DOUBLE) / 100.0, 2) AS DECIMAL(12, 2))
{%- endmacro %}
