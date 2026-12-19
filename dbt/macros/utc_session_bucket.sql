{# [Block 1] Chia khung giờ UTC thành 3 phiên giao dịch: Asia (00-07), Europe (08-15), US (16-23) #}
{% macro utc_session_bucket(column) -%}
    case
        when extract(hour from ({{ column }} at time zone 'UTC')) < 8 then 'Asia'
        when extract(hour from ({{ column }} at time zone 'UTC')) < 16 then 'Europe'
        else 'US'
    end
{%- endmacro %}
