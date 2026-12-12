# ADR 001 · Separate the two processing clocks

Accepted. Telemetry and diagnostics have event time, broker arrival time and an unbounded future. Files instead have a complete business-day boundary. An independent Spark process owns Kafka offsets and window state. Airflow schedules only finite tasks, using data interval start and end. An available-now mode supports scripted replays.

Running an endless job as an Airflow task would consume a slot and couple retries to a scheduler that has no knowledge of the stream state. This choice costs an extra process and independent monitoring. A daily refresh must explicitly revisit dates touched by late events.
