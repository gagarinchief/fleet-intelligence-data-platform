{% macro ratio(numerator, denominator) -%}
    ({{ numerator }})::double precision / nullif(({{ denominator }})::double precision, 0)
{%- endmacro %}

{% macro trailing_month(day) -%}
    {{ day }} > (select max(day) - 30 from {{ ref('fleet_group_day') }})
    and {{ day }} <= (select max(day) from {{ ref('fleet_group_day') }})
{%- endmacro %}

{% test in_bounds(model, column_name, minimum=0, maximum=none) %}
select * from {{ model }}
where {{ column_name }} < {{ minimum }}
{% if maximum is not none %} or {{ column_name }} > {{ maximum }} {% endif %}
{% endtest %}
