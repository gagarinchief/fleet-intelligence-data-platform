with mart as (
    select day,sum(trips) trips,sum(miles) miles from {{ ref('fleet_group_day') }} group by day
), raw as (
    select day,count(*) trips,sum(distance) miles from {{ source('warehouse','fact_trip') }} group by day
)
select day from mart full join raw using(day)
where mart.day is null or mart.trips<>coalesce(raw.trips,0)
   or abs(mart.miles-coalesce(raw.miles,0))>0.0001
