{% test required_columns(model, columns) %}
-- One scan per Parquet view. Failure rows retain the names of all missing fields.
select
    {% for column in columns %}
    {{ adapter.quote(column.name) }} is null as {{ adapter.quote(column.name) }}{% if not loop.last %},{% endif %}
    {% endfor %}
from {{ model }}
where
    {% for column in columns %}
    {{ adapter.quote(column.name) }} is null{% if not loop.last %} or{% endif %}
    {% endfor %}
{% endtest %}
