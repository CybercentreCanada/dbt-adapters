{# Escape Spark SQL literal content; callers supply the surrounding quotes. #}
{% macro spark__escape_single_quotes(expression) -%}
{{ expression | replace("\\", "\\\\") | replace("'", "\\'") }}
{%- endmacro %}
