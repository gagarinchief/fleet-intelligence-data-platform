{% set start = var('start', '1900-01-01') %}
{% set finish = var('end', '9999-12-31') %}
{{ config(materialized='incremental', incremental_strategy='append',
          pre_hook="{% if is_incremental() %}delete from {{ this }} where day >= date '{{ var('start','1900-01-01') }}' and day < date '{{ var('end','9999-12-31') }}'{% endif %}") }}

select day, fleet_group, day::text || '/' || fleet_group as group_day_key,
       count(*) as vehicles, sum(trips) as trips, sum(miles) as miles, sum(gallons) as gallons,
       avg((trips > 0)::int) as utilization,
       sum(miles) / nullif(sum(gallons),0) as mpg,
       sum(on_time)::numeric / nullif(sum(due),0) as compliance,
       sum(cost) as service_cost, avg(downtime) as downtime_per_vehicle
from {{ source('warehouse','fleet_daily') }}
{% if is_incremental() %}
where day >= date '{{ start }}' and day < date '{{ finish }}'
{% endif %}
group by day, fleet_group
