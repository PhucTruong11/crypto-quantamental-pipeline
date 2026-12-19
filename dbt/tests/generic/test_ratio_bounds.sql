{# [Block 1] Generic test offline: tỷ lệ nếu không NULL thì phải nằm trong [min_value, max_value] #}
{% test ratio_bounds(model, column_name, min_value=0, max_value=1) %}
select {{ adapter.quote(column_name) }} as invalid_value
from {{ model }}
where {{ adapter.quote(column_name) }} is not null
  and (
      {{ adapter.quote(column_name) }} < {{ min_value }}
      or {{ adapter.quote(column_name) }} > {{ max_value }}
  )
{% endtest %}
