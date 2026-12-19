{# [Block 1] Lấy mốc thời gian UTC tham chiếu: ưu tiên var('as_of_utc') để replay tái lập, mặc định current_timestamp #}
{% macro reference_utc() -%}
    {%- set raw_as_of = var('as_of_utc', none) -%}
    {%- if raw_as_of is not none and raw_as_of | string | trim != '' -%}
        cast('{{ raw_as_of | replace("'", "''") }}' as timestamptz)
    {%- else -%}
        current_timestamp
    {%- endif -%}
{%- endmacro %}
