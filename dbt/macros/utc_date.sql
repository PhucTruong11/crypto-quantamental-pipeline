{# [Block 1] Quy đổi timestamp về đúng ngày lịch UTC (tránh lệch múi giờ máy local) #}
{% macro utc_date(column) -%}
    cast({{ column }} at time zone 'UTC' as date)
{%- endmacro %}
