# Fleet Intelligence · independent engineering project

## GitHub

**Description**
Local fleet analytics platform combining Kafka and Spark Structured Streaming with Airflow, Delta Lake, PostgreSQL and a tested data quality and recovery workflow.

**Topics**
`data-engineering` `apache-kafka` `pyspark` `structured-streaming` `airflow` `delta-lake` `minio` `postgresql` `data-quality` `dataops` `dimensional-modeling` `streamlit` `docker-compose` `pytest`

## LinkedIn project entry

I built Fleet Intelligence as an independent project to investigate how a fleet operator could trust utilization, fuel and maintenance reports when sensor messages arrive late, repeat or fail validation. I used Python to generate synthetic inputs and ran Kafka, Spark, MinIO, Airflow and PostgreSQL locally. I tested a forced streaming restart and a failed warehouse transaction, then exposed the resulting evidence alongside business metrics in Streamlit. My largest local test loaded 14 days for 100,000 synthetic vehicles. I published the workload definition, timings and test limitations with the project.

## Six resume bullets

- Built a reproducible Python and SQL fleet platform with Docker Compose, Kafka KRaft, Spark Structured Streaming, Airflow and PostgreSQL.
- Implemented Bronze, Silver and Gold Delta datasets on MinIO, with raw Kafka payload retention, date-bounded replacement and keyed event merges.
- Created a configuration-driven PySpark validation framework with severity thresholds, quarantine lineage, controlled resubmission and SQL reconciliation.
- Modeled vehicle assignments as type 2 history and relinked facts during backfills using PostgreSQL window functions and deferred foreign keys.
- Automated Kafka duplicate, malformed and late-event scenarios, a forced stream restart, transaction rollback and replay verification using pytest.
- Measured a 2,576,412-row historical batch in 221.25 seconds on one local workstation for a synthetic 100,000-vehicle profile and recorded resource samples and test scope.

## 30-second pitch

I built a local platform for a fictional fleet operator. It combines live sensor events with daily trip and maintenance records. A user can inspect utilization and service compliance, then trace a questionable result to validation findings. The part I would demonstrate first is recovery. I stop Spark, send another controlled set of events, restart it and check that the new records arrive without duplicating the earlier results.

## Two-minute explanation

I started with a reporting problem. Knowing how many vehicles worked at least once does not tell a manager how much of the available fleet worked each day. I created a vehicle-day fact that includes inactive vehicles, then defined utilization as active vehicle-days divided by all vehicle-days. That denominator can be checked directly against the master snapshot.

I modeled two input patterns. Python sends telemetry and diagnostic messages to Kafka using a vehicle key. Spark archives each epoch, applies explicit types and validation, and merges new event IDs into Delta. A second query uses a ten-minute watermark and writes five-minute counts to PostgreSQL. Delayed valid events are still available to the historical batch.

Airflow handles daily source files and runs the same validation framework. A failed master completeness check stops publication. The warehouse loader stages rows with COPY, rebuilds vehicle history, links facts to the correct group and reconciles trip totals before committing. A SQL failure rolls the transaction back.

I tested the result with intentionally corrupted records and a forced restart. The fixed incident yields 19 messages, five rejected rows, one duplicate and 13 accepted events. One of those is too late for live windows. I also benchmarked three synthetic fleet sizes. These were local experiments with a single broker and a local Spark driver. The next questions I would investigate are sustained consumer lag and the cost of scanning historical keys as the data grows.

## Technical deep dive

Start with the invariant `received = accepted + rejected + duplicates` for a completed validation pass. Explain that a failed field can produce several rule results while each row goes to a single disposition. Open the schema, the rule configuration and the Spark window rank. Trace one payload through Kafka partition and offset, Bronze transaction ID, Silver event ID and a PostgreSQL window. Compare two replay cases. A repeat with the original origin is a task retry. A repeat at another origin is a duplicate delivery. The merge is the final defense.

Move to time. The arrival-age rule supplies a deterministic incident while Spark's watermark bounds state relative to observed event time. Late data can still change a historical mart when its date is refreshed. State and source offsets have separate checkpoint directories. A dashboard should identify its time basis.

Next, describe the cost of a late master correction. Earlier daily snapshots can split an existing interval. The loader recomputes attribute boundaries with lag and lead, then reassigns facts under deferred constraints. That avoids attaching old trips to today's fleet group. It also makes history scans a scaling concern. Explain that an individual Delta commit and one SQL transaction do not form a single distributed commit.

Finish with evidence. Compare observed database counts before the injected rollback and after replay. Discuss which checks use real services, why the coverage report excludes container processes, and why a finite backlog rate does not predict sustained streaming capacity. Use [the measured profiles](performance.md) and [the failure lab](reliability.md) when quoting numbers.

## Interview bank

### Kafka and real-time processing

1. **Why Kafka for these sources?** Telemetry and diagnostics are unbounded and can be buffered while Spark restarts. A daily file would introduce a longer reporting delay. Kafka adds operational overhead and retention constraints.
2. **Why separate topics?** Telemetry and diagnostics have different fields and rates. A topic discriminator selects the contract while one ingestion query handles both.
3. **Why use vehicle ID as the key?** Related messages in one topic normally reach the same partition. The two topics have no shared order. Adding partitions can change the mapping.
4. **What does Kafka order guarantee here?** Offset order within a partition. A source may publish an older event after a newer one, so business ordering uses event timestamps.
5. **How many partitions are used?** Three per topic on a single KRaft broker. This demonstrates concurrent partition reads but offers no broker redundancy.
6. **What does producer idempotence buy?** It reduces duplicate writes from transport retries. Two explicit sends can still carry the same business ID. Silver handles that separately.
7. **How does the producer surface errors?** Delivery callbacks retain errors, queue pressure triggers polling and shutdown checks the flush result. A failed send can terminate the process with a nonzero exit.
8. **Where is consumption progress stored?** The ingestion query stores its Kafka offset and commit logs in its named-volume checkpoint. A console consumer's offsets would not reset it.
9. **Why start from earliest?** A first deployment can drain retained messages generated before startup. A valid checkpoint takes precedence on restart.
10. **What happens when Kafka retention expires?** Missing offsets can fail the query. Bronze can explain records already archived but cannot recreate never-consumed messages. That would require source replay or a retained upstream log.

### Spark, time and recovery

11. **Why Structured Streaming?** It supplies Kafka integration, micro-batches and stateful event-time windows while sharing DataFrame predicates with batch processing. A custom polling loop would require explicit state management.
12. **Why use foreachBatch?** An epoch needs validation, Delta writes, reconciliation and PostgreSQL evidence. The callback makes those steps explicit and creates a responsibility to tolerate retries.
13. **Why two streaming queries?** The first archives, validates and merges. The second sees only insertions into Silver and can maintain window state independently.
14. **Which clock governs live aggregates?** The query groups event timestamps into five-minute windows. Broker timestamps measure arrival age. Processing timestamps track execution.
15. **Is the watermark a timer?** No. It advances with observed event-time progress. An idle input can leave state open. The ten-minute setting bounds lateness relative to observed progress.
16. **How is the late example deterministic?** A generated record is thirty minutes old. The pre-window age filter excludes it even before the watermark advances. The daily Silver reader can still use it.
17. **Can an event pass the age check and still be dropped?** Yes. A historical backlog can arrive after newer event-time progress advanced the watermark. Check state operator metrics and refresh the affected day.
18. **How does deduplication work?** Spark ranks valid rows per dataset and event ID. A lookup checks prior Silver origins and an insert-only merge enforces stable analytical keys.
19. **What if two payloads disagree on an event ID?** The first valid accepted event wins. A true correction needs an explicit workflow. An event ID conflict is not silently treated as a business update.
20. **Do you guarantee exactly once?** No. The state checkpoint, Delta commits and SQL transactions are independent. Retried operations can repeat audit history while the business keys converge.
21. **What did the restart test prove?** The test killed the stream between successful epochs, queued new events and asserted a later epoch and expected window increments. It did not interrupt every possible commit boundary.
22. **What would break when changing the window grouping?** Existing state may be incompatible. I would create a versioned query and checkpoint, replay bounded input into a separate sink and compare totals before switching.

### Storage, batch and modeling

23. **Why keep Bronze?** Raw payloads and Kafka coordinates support diagnosis. The batch replay option rebuilds a window from its stored Bronze snapshot.
24. **Why Delta over standalone Parquet?** Delta adds transaction metadata, conditional overwrites and merge semantics. Parquet remains the columnar payload. Maintaining logs and coordinating writers are extra costs.
25. **Are all Gold tables atomically consistent?** No. Each Delta operation commits independently. Dashboard users read the final SQL publication, which groups the analytical updates in one transaction.
26. **Why daily partitions?** Reads and backfills are bounded by day. Partitioning by vehicle would scatter small files over high-cardinality directories.
27. **What limits the small-file strategy?** Coalescing local output reduces file proliferation but limits parallel writes. Unpartitioned streaming tables still accumulate files and require a compaction plan at scale.
28. **How would you add a new measurement?** Preserve the raw payload, update the explicit contract and optionality, then test old and new fixtures. Plan a physical migration if existing Delta columns change type.
29. **How do you rerun one day?** Generate or restore its source files and call batch with consecutive dates. The end is exclusive. Use replay to read existing Bronze instead.
30. **Why have both a snapshot and a type 2 dimension?** Snapshots retain observed daily status. Type 2 history compresses unchanged descriptive attributes and supplies the time-correct group for facts.
31. **How are change boundaries detected?** A PostgreSQL lag comparison identifies changed attribute tuples. Lead on those rows supplies the next effective date. The last interval is open.
32. **How do backfills affect dimension keys?** An earlier observation can change the first date of an interval. Deferred constraints permit rebuilding boundaries and relinking facts before commit.
33. **What is the grain of utilization?** One row per vehicle and day, including inactive vehicles. Counting only trip rows would bias utilization upward.
34. **Why divide totals for fuel economy?** A one-mile trip should not carry the same weight as a long trip. Total miles divided by total US gallons measures aggregate efficiency. Zero fuel gives no ratio.
35. **How do you define preventive compliance?** Count preventive jobs completed by their scheduled date and divide by all preventive jobs due in scope. Repairs do not enter either count.
36. **Why PostgreSQL?** It provides constraints, window functions, transactional publication and interactive dashboard access. Driver-side COPY and full-history scans are limits for much larger loads.

### Data quality, orchestration and operations

37. **What is the difference between rejection and a gate failure?** Rejection isolates a bad row. A gate failure stops a publication when an error threshold is breached. A temperature warning leaves a valid row available.
38. **What detects missing files and incomplete inputs?** Spark reads exact expected landing paths. A missing path fails ingestion. Daily completeness compares accepted vehicles with configured fleet size and trip volume has a separate lower bound.
39. **How do you reconcile facts?** Compare stage and target counts, validate dimension coverage and compare vehicle-day trip counts, miles and gallons with fact_trip before commit. The DAG runs a second check afterward.
40. **Why can checks failed exceed rejected rows?** One malformed payload can fail schema, required fields and references. Rule counts describe evaluations. Quarantine counts describe distinct origins.
41. **How does a repair avoid infinite duplicate corrections?** The tool derives a stable ID from the source origin, records the proposed correction and routes it through Kafka. The original is marked resolved only after Silver verification.
42. **How does Airflow choose a date?** The task templates render data_interval_start and data_interval_end. A manual DAG test at midnight processes the preceding closed day. Historical dates do not depend on today's wall clock.
43. **How are retries bounded?** Each DAG task has two retries and a timeout. PostgreSQL connection attempts have capped exponential waits. Advisory locks reject another cooperating writer for the same pipeline.
44. **What would you check first in a stale dashboard?** Compare the reporting dates and last successful execution, then topic end offsets, Spark progress, failed gates and the most recent committed SQL day.
45. **How should the performance numbers be read?** The large profile drained 50,374 already-produced messages across two epochs. Input count divided by callback seconds measures finite backlog processing. End-to-end set completion is a separate duration.
46. **What would you scale first?** Measure key-lookup scans and SQL load time. Partition-pruned lookups, distributed staging and incremental updates to affected vehicle histories would address those costs. Replicated infrastructure would address availability.
47. **Why use MinIO locally?** It exercises Hadoop S3A without requiring a cloud account. A move to S3 still needs region and credential changes, durable checkpoint planning and independent validation.
48. **What are the boundaries of this portfolio claim?** This is an independent project using fictional records on one workstation. There are no production customers, externally verified uptime figures, deployed AWS resources or claimed business savings.
