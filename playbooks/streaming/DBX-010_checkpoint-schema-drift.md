## [DBX-010] Structured Streaming Checkpoint Schema Drift on Restart

**Class:** streaming
**Severity:** P2
**Databricks Components:** Structured Streaming, Delta Lake
**Cloud:** Both
**Reproducible:** Yes

---

### Symptom

A Structured Streaming job that has been running successfully for weeks fails immediately on restart with a `StreamingQueryException`. The driver log shows:

```
org.apache.spark.sql.streaming.StreamingQueryException: Schema of the streaming query output
does not match the schema stored in the checkpoint location.
Schema stored in checkpoint:
  root
   |-- order_id: string (nullable = true)
   |-- customer_id: string (nullable = true)
   |-- amount: double (nullable = true)
   |-- event_time: timestamp (nullable = true)

Schema of the current query output:
  root
   |-- order_id: string (nullable = true)
   |-- customer_id: string (nullable = true)
   |-- amount: double (nullable = true)
   |-- currency: string (nullable = true)       <-- new column
   |-- event_time: timestamp (nullable = true)

== Streaming Query ==
...
at org.apache.spark.sql.execution.streaming.StreamExecution.runStream(StreamExecution.scala:345)
```

The job was restarted as part of a routine deployment. No changes were made to the source Kafka topic or upstream Delta table schema.

### Initial Wrong Hypothesis

**"The source schema changed."** This is the natural first reaction: the error says "schema mismatch," so the engineer inspects the Kafka topic schema registry or the upstream Delta table's schema history. They run:

```sql
DESCRIBE HISTORY catalog.schema.upstream_table;
```

Nothing changed. They check the Confluent Schema Registry or the Event Hub schema -- also unchanged. This consumes 20-30 minutes because the engineer is looking in the wrong place. The mismatch is not between the source and the checkpoint -- it is between the **output DataFrame** (after transformations) and the checkpoint.

### Investigation Path

1. **Check the driver logs.** The `StreamingQueryException` stack trace shows the schema comparison between checkpoint and current query output. Read both schemas carefully -- the difference is a `currency` column present in the current query but absent from the checkpoint.

2. **Verify source schema is unchanged.** Query the source system to confirm no schema evolution occurred:
   ```sql
   -- If reading from a Delta source:
   DESCRIBE HISTORY catalog.schema.source_events
   WHERE timestamp > current_timestamp() - INTERVAL 7 DAYS
   ORDER BY version DESC;
   ```
   Result: no schema changes in the source.

3. **Inspect recent code changes.** Check the git diff for the streaming job's transformation logic:
   ```bash
   git log --oneline -10 -- src/streaming/order_pipeline.py
   git diff HEAD~1 -- src/streaming/order_pipeline.py
   ```
   The diff reveals a new `.withColumn("currency", F.lit("USD"))` or a join against a dimension table that introduced an extra column.

4. **Confirm checkpoint schema.** Read the checkpoint metadata directly:
   ```bash
   # List checkpoint contents
   dbutils.fs.ls("dbfs:/checkpoints/order_pipeline/metadata")
   ```
   The `metadata` file in the checkpoint directory contains the serialized schema from the last successful run. Compare it to the current DataFrame schema.

5. **Disprove the autoMerge hypothesis.** Setting `spark.databricks.delta.schema.autoMerge.enabled = true` on the sink does **not** help. This setting governs schema evolution at the Delta write layer, but the checkpoint validation happens **before** any write is attempted. The streaming engine compares the output DataFrame schema to the checkpoint schema and fails at the query planning stage.

### Root Cause

Delta's Structured Streaming checkpoint records the exact schema of the write stream at the time the checkpoint is first created. On every restart, the streaming engine deserializes the checkpointed schema and compares it field-by-field against the runtime schema of the current output DataFrame. If any field is added, removed, renamed, or has a type change, the engine throws a `StreamingQueryException` and refuses to start.

This behavior is intentional: silently coercing schema differences in a streaming context could lead to data corruption, misaligned partitions, or silently dropped columns. The engine forces the developer to explicitly handle the schema change.

The non-obvious aspect is that the schema being compared is the **output DataFrame schema after all transformations**, not the source schema. Engineers instinctively look at the source because the error message says "schema of the streaming query output" -- but they interpret "output" as "what came out of the source" rather than "what the query produces after transforms." The actual culprit is a code change in an intermediate `.withColumn()`, `.select()`, or join that altered the final schema.

### Detection Signal

Look for `StreamingQueryException` containing the string `"Schema of the streaming query output does not match"` in the Spark driver logs.

In Lakeflow Declarative Pipelines, look for a pipeline event log entry:

```sql
SELECT
  timestamp,
  origin.flow_name,
  details:flow_progress:status AS status,
  details:flow_progress:status_message AS message
FROM event_log('<pipeline_id>')
WHERE event_type = 'flow_progress'
  AND details:flow_progress:status = 'FAILED'
  AND details:flow_progress:status_message LIKE '%schema%checkpoint%'
ORDER BY timestamp DESC
LIMIT 10;
```

For proactive detection, add a CI/CD check that compares the output schema of the streaming DataFrame against the checkpointed schema before deploying a new version.

### Correct Mitigation

**Immediate stabilization:**

1. **Assess offset loss tolerance.** Determine whether the pipeline can tolerate replaying data from the last committed offset or from the beginning of the source topic.

2. **Option A -- Delete checkpoint and restart (simple, some data reprocessing):**
   ```python
   # Remove the checkpoint directory
   dbutils.fs.rm("dbfs:/checkpoints/order_pipeline", recurse=True)

   # Restart the streaming job. It will start from the configured
   # startingOffsets (default: "latest" for Kafka, beginning for Delta).
   # If you need to replay from a specific offset:
   (spark.readStream
     .format("kafka")
     .option("kafka.bootstrap.servers", servers)
     .option("subscribe", "orders")
     .option("startingOffsets", """{"orders":{"0":18349012,"1":18349500}}""")
     .load()
     ...
     .writeStream
     .option("checkpointLocation", "dbfs:/checkpoints/order_pipeline")
     .start())
   ```
   **Warning:** Deleting the checkpoint means the job loses track of which offsets have been processed. If the sink is not idempotent (no MERGE or deduplication), this may produce duplicates.

3. **Option B -- Checkpoint migration (preserves offsets, more complex):**
   ```python
   import json
   from pyspark.sql.types import StructType

   # 1. Read the existing checkpoint metadata
   metadata_path = "dbfs:/checkpoints/order_pipeline/metadata"
   metadata = dbutils.fs.head(metadata_path)
   print(metadata)
   # Output: {"id":"<query-id>"}

   # 2. The schema is stored in the offsets/ and commits/ subdirectories.
   #    Read the latest offset log to find the committed offset.
   offsets = dbutils.fs.ls("dbfs:/checkpoints/order_pipeline/offsets")
   latest_offset = sorted(offsets, key=lambda f: int(f.name))[-1]
   print(f"Latest committed offset batch: {latest_offset.name}")

   # 3. Create a new checkpoint location, start the stream with the new
   #    schema, and use startingOffsets to resume from where the old
   #    checkpoint left off.
   #    Extract the Kafka offsets from the offset log file.
   offset_content = dbutils.fs.head(latest_offset.path)
   print(offset_content)
   # Parse the JSON to get per-partition offsets, then use them
   # as startingOffsets in the new stream.
   ```

**Permanent fix:**

4. **Add a schema compatibility check to CI/CD.** Before deploying streaming job changes, compare the new output DataFrame schema against the existing checkpoint:
   ```python
   def check_schema_compatibility(new_schema: StructType, checkpoint_path: str) -> bool:
       """Compare new output schema against checkpointed schema."""
       # Read the metadata from the checkpoint
       # If schemas differ, fail the CI build with a clear message
       # directing the developer to plan a checkpoint migration.
       pass
   ```

5. **Document a checkpoint migration runbook** for your team that covers the offset extraction and restart procedure.

### Prevention

1. **Schema compatibility CI gate.** Add a pre-deploy step that materializes the streaming DataFrame schema (without starting the stream) and compares it to the checkpointed schema. Fail the build if they diverge.

2. **Checkpoint versioning convention.** Include a schema version in the checkpoint path:
   ```python
   checkpoint_base = "dbfs:/checkpoints/order_pipeline"
   schema_version = "v3"  # bump when output schema changes
   checkpoint_path = f"{checkpoint_base}/{schema_version}"
   ```

3. **Idempotent sinks.** Use `MERGE INTO` or `foreachBatch` with deduplication so that checkpoint deletion + replay does not produce duplicates:
   ```python
   def upsert_to_delta(batch_df, batch_id):
       batch_df.createOrReplaceTempView("updates")
       spark.sql("""
           MERGE INTO catalog.schema.orders AS target
           USING updates AS source
           ON target.order_id = source.order_id
           WHEN MATCHED THEN UPDATE SET *
           WHEN NOT MATCHED THEN INSERT *
       """)

   query = (transformed_stream
       .writeStream
       .foreachBatch(upsert_to_delta)
       .option("checkpointLocation", checkpoint_path)
       .start())
   ```

4. **Monitoring.** Add a post-deploy health check that confirms the streaming query starts successfully within 5 minutes of deployment.

### Runbook Reference

`runbooks/streaming/checkpoint-schema-migration.md` (if exists)

### Postmortem Notes

- `spark.databricks.delta.schema.autoMerge.enabled = true` is a red herring for this issue. It governs Delta writer schema evolution, not streaming checkpoint schema validation. The checkpoint check happens in the Spark streaming engine layer, before any Delta write is attempted.
- On DBR 13.3+, the error message was improved to explicitly list the differing fields. On older runtimes, the message only shows both full schemas side by side, making it harder to spot the difference.
- If you use Lakeflow Declarative Pipelines (DLT), schema changes to streaming tables require a full refresh (`REFRESH STREAMING TABLE ... FULL`), which resets the checkpoint. This is by design in DLT.
- Checkpoint directories also store watermark state and state store data. Deleting the checkpoint resets all stateful operations, not just offsets. If you have windowed aggregations or `dropDuplicates`, plan for the state loss.
- A common pattern that triggers this: adding a column in a `select()` or joining a new dimension table in the transform chain. The engineer tests in a notebook (which creates a fresh checkpoint in a temp location), sees it work, and deploys -- only to have the production checkpoint reject the new schema on restart.
