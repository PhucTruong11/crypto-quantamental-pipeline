{% macro safe_ratio(numerator, denominator) -%}
    case
        when ({{ numerator }}) is null
          or ({{ denominator }}) is null
          or ({{ denominator }}) <= 0 then null
        else ({{ numerator }}) / ({{ denominator }})
    end
{%- endmacro %}