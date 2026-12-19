{# [Block 1] Chặn sai tên dataset ngay lúc compile để tránh đọc nhầm đường dẫn #}
{% macro read_lake_parquet(dataset) -%}
    {% set allowed = ['binance_ohlcv_1h', 'binance_ohlcv_1d', 'okx_ohlcv_1d', 'defillama_daily'] %}
    {% if dataset not in allowed %}
        {{ exceptions.raise_compiler_error('Unknown lake dataset: ' ~ dataset) }}
    {% endif %}
    {# [Block 2] Chuẩn hóa đường dẫn Windows/Linux và gọi read_parquet theo phân vùng dt=* #}
    {% set root = var('lake_root') | replace('\\', '/') | replace("'", "''") %}
    read_parquet(
        '{{ root }}/bronze/{{ dataset }}/dt=*/part-0.parquet',
        hive_partitioning=true,
        union_by_name=false
    )
{%- endmacro %}
