{# JSON round-trip preserves Python strings, including astral Unicode. #}
{% macro spark__python_string_literal(value) -%}
json.loads({{ value | string | tojson | tojson }})
{%- endmacro %}
