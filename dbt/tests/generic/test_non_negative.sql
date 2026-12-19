{# [Block 1] Generic test offline: giá trị số nếu không NULL thì phải >= 0 #}
{% test non_negative(model, column_name) %}
select {{ adapter.quote(column_name) }} as invalid_value
from {{ model }}
where {{ adapter.quote(column_name) }} is not null
  and {{ adapter.quote(column_name) }} < 0
{% endtest %}
