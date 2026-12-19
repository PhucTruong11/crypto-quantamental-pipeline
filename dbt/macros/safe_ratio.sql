{# [Block 1] Chia an toàn: trả về NULL khi mẫu <= 0 hoặc thiếu dữ liệu (không điền 0 giả) #}
{% macro safe_ratio(numerator, denominator) -%}
    case
        when ({{ numerator }}) is null
          or ({{ denominator }}) is null
          or ({{ denominator }}) <= 0 then null
        else ({{ numerator }}) / ({{ denominator }})
    end
{%- endmacro %}
