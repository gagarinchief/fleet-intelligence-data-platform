CREATE TABLE lineage_event(
    run_id text REFERENCES pipeline_run, event_type text CHECK (event_type IN ('START','COMPLETE','FAIL')),
    body jsonb NOT NULL, recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id,event_type)
);
CREATE TABLE kafka_progress(
    topic text, partition_id integer, next_offset bigint NOT NULL, run_id text REFERENCES pipeline_run,
    PRIMARY KEY(topic, partition_id)
);
CREATE TABLE work_order_change(
    source_partition int, source_offset bigint, order_id text NOT NULL,
    vehicle_id text NOT NULL, status text NOT NULL CHECK(status IN ('OPEN','DONE')),
    change_kind text NOT NULL CHECK (change_kind IN ('r','c','u','d')),
    lsn bigint NOT NULL, schema_id integer NOT NULL,
    observed_at timestamptz DEFAULT clock_timestamp(), PRIMARY KEY(source_partition,source_offset)
);
CREATE VIEW current_work_orders AS
WITH ranked AS (
 SELECT DISTINCT ON(order_id) * FROM work_order_change ORDER BY order_id,lsn DESC,source_offset DESC
) SELECT * FROM ranked WHERE change_kind <> 'd';
