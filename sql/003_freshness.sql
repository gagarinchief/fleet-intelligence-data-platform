CREATE TABLE dataset_observation(
  run_id text REFERENCES pipeline_run, dataset text NOT NULL,
  newest_source timestamptz, measured_at timestamptz NOT NULL DEFAULT statement_timestamp(),
  mean_publish_to_check_s double precision,
  PRIMARY KEY(run_id,dataset)
);
CREATE VIEW dataset_health AS
WITH successful AS (
  SELECT d.* FROM dataset_observation d JOIN pipeline_run p USING(run_id) WHERE p.status='SUCCESS'
), current_data AS (
  SELECT dataset,max(newest_source) newest_source FROM successful GROUP BY dataset
)
SELECT DISTINCT ON (dataset) dataset,c.newest_source,
  round(extract(epoch from now()-c.newest_source)/60,1) age_minutes,
  s.measured_at last_successful_check,round(s.mean_publish_to_check_s::numeric,2) mean_publish_to_check_s
FROM successful s JOIN current_data c USING(dataset)
ORDER BY dataset,s.measured_at DESC;
