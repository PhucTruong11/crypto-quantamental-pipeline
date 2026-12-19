{# [Block 1] Generic test offline: kiểm tra khóa ghép (composite grain) không bị trùng dòng #}
{% test unique_grain(model, columns) %}
select
    {% for column in columns %}
    {{ adapter.quote(column) }}{% if not loop.last %},{% endif %}
    {% endfor %},
    count(*) as rows_per_key
from {{ model }}
group by
    {% for column in columns %}
    {{ adapter.quote(column) }}{% if not loop.last %},{% endif %}
    {% endfor %}
having count(*) > 1
{% endtest %}
