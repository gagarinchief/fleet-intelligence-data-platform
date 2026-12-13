select * from {{ ref('fleet_group_day') }} where utilization not between 0 and 1
   or compliance not between 0 and 1 or mpg<=0 or vehicles<=0
