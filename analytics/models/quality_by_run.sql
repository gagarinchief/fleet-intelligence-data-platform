select r.run_id, r.started, r.pipeline, r.status, sum(q.failed) failed_checks,
       sum(q.passed)::numeric / nullif(sum(q.evaluated),0) pass_ratio
from {{ source('warehouse','pipeline_run') }} r
join {{ source('warehouse','fact_data_quality') }} q using(run_id)
group by r.run_id,r.started,r.pipeline,r.status
