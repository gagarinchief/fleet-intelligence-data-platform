select * from {{ ref('service_priorities') }}
where downtime_hours<0 or missed_jobs<0 or service_cost<0
