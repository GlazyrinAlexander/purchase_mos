{% macro kpgz_prefix(col, level) -%}
    concat_ws('.',
        {%- for i in range(1, level + 1) %}
        nullif(split_part({{ col }}, '.', {{ i }}), ''){{ "," if not loop.last }}
        {%- endfor %}
    )
{%- endmacro %}