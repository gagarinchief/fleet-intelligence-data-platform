CREATE TABLE pipeline_run(
 run_id text PRIMARY KEY, pipeline text NOT NULL, window_id text NOT NULL,
 started timestamptz NOT NULL DEFAULT clock_timestamp(), ended timestamptz,
 status text NOT NULL DEFAULT 'RUNNING', received bigint, processed bigint, rejected bigint, written bigint,
 duplicates bigint, late bigint, freshness_seconds double precision, quality_seconds double precision, error text
);
CREATE INDEX recent_runs ON pipeline_run(pipeline,started DESC);
CREATE VIEW operations AS SELECT *, extract(epoch from ended-started)::float AS seconds,
 received/nullif(extract(epoch from ended-started)::float,0) AS rows_per_second
 FROM pipeline_run;
CREATE TABLE fact_data_quality(
 run_id text REFERENCES pipeline_run, dataset text, rule_name text, executed timestamptz DEFAULT clock_timestamp(),
 evaluated bigint NOT NULL, failed bigint NOT NULL, passed bigint GENERATED ALWAYS AS (evaluated-failed) STORED,
 failure_pct numeric GENERATED ALWAYS AS (100.0*failed/nullif(evaluated,0)) STORED,
 severity text NOT NULL, threshold_pct numeric NOT NULL, status text NOT NULL,
 PRIMARY KEY(run_id,dataset,rule_name), CHECK(failed BETWEEN 0 AND evaluated)
);
CREATE TABLE quarantine(
 origin text PRIMARY KEY, dataset text NOT NULL, payload text NOT NULL, reason text NOT NULL,
 run_id text REFERENCES pipeline_run NOT NULL, processed_at timestamptz DEFAULT clock_timestamp(),
 corrected_payload text, resolution_id text UNIQUE, resolved_at timestamptz
);
CREATE TABLE event_window(
 starts timestamptz, dataset text, events bigint, mean_speed double precision, PRIMARY KEY(starts,dataset)
);
