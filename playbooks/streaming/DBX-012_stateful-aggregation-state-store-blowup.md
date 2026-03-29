## [DBX-012] Stateful Aggregation State Store Unbounded Growth

**Class:** streaming
**Severity:** P1
**Databricks Components:** Structured Streaming, Spark State Store, RocksDB
**Cloud:** Both
**Reproducible:** Yes

---

### Symptom

A Structured Streaming job with windowed aggregation, `dropDuplicates`, or a stream-stream join starts exhibiting progressive slowdown over days or weeks. Micro-batch durations increase from seconds to minutes. Eventually the job fails with one of these errors:

**Driver OOM:**
```
java.lang.OutOfMemoryError: Java heap space
  at org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
    .getStore(RocksDBStateStoreProvider.scala:112)
  at org.apache.spark.sql.execution.streaming.state.StateStore$.get(StateStore.scala:237)
  ...
```

**Checkpoint write timeout:**
```
org.apache.spark.sql.streaming.StreamingQueryException:
  State store commit timed out after 300000ms for partition 42.
  State size: 48.7 GB across 200 partitions.
  [STREAM_FAILED]
  at org.apache.spark.sql.execution.streaming.StreamExecution.runStream(StreamExecution.scala:345)
```

**Or gradual degradation visible in metrics:**
```
Batch 10000:  duration=8s,   stateRows=1,200,000,    stateMemory=2.1GB
Batch 15000:  duration=22s,  stateRows=8,500,000,    stateMemory=7.8GB
Batch 20000:  duration=95s,  stateRows=24,000,000,   stateMemory=18.4GB
Batch 23500:  duration=340s, stateRows=41,000,000,   stateMemory=31.2GB
Batch 24012:  FAILED - OOM
```

### Initial Wrong Hypothesis

**"The cluster needs more memory."** The engineer sees an OOM error and immediately scales up the driver from 64GB to 128GB. The job resumes and runs for another week before failing again. They scale to 256GB. This cycle repeats until the cost becomes untenable or the maximum instance type is reached.

A second wrong hypothesis: **"There is a memory leak in the application code."** The engineer profiles the JVM heap, looking for leaked objects. They find the state store consuming memory but assume it is a Spark bug rather than a missing watermark.

### Investigation Path

1. **Check state store metrics in the Spark UI.** Navigate to the Structured Streaming tab and expand the state operator metrics:
   ```
   State Operators:
     numRowsTotal:        41,238,104
     numRowsUpdated:      3,500
     memoryUsedBytes:     31,291,283,456  (31.2 GB)
     numRowsDroppedByWatermark: 0         <-- KEY INDICATOR
     customMetrics:
       rocksdb.totalSstFilesSize: 28.7 GB
       rocksdb.numKeysInMemtable: 2,145,000
   ```

   The critical signal: `numRowsDroppedByWatermark` is **zero**. State is accumulating but never being evicted.

2. **Inspect the streaming query code for watermark definition:**
   ```python
   # The problematic code -- no watermark defined
   events = spark.readStream.format("delta").load("catalog.schema.raw_events")

   # Windowed aggregation WITHOUT watermark
   windowed = (events
       .groupBy(
           F.window("event_time", "1 hour"),
           "device_id"
       )
       .agg(F.count("*").alias("event_count"))
   )

   # Or dropDuplicates WITHOUT watermark
   deduped = events.dropDuplicates(["event_id"])
   ```

   Neither operation has a watermark. Without a watermark, Spark has no way to know when old state can be safely discarded.

3. **Confirm unbounded growth with a time-series query.** If you have a `StreamingQueryListener` logging metrics to a Delta table:
   ```sql
   SELECT
     batch_id,
     timestamp,
     state_operators[0].numRowsTotal AS state_rows,
     state_operators[0].memoryUsedBytes / (1024*1024*1024) AS state_gb
   FROM catalog.schema.streaming_metrics
   WHERE query_name = 'device_aggregation'
   ORDER BY batch_id DESC
   LIMIT 50;
   ```

   The result shows monotonically increasing `state_rows` with no plateau -- confirming no eviction is occurring.

4. **Check RocksDB state store disk usage.** The state store is backed by RocksDB on local disk. When it exceeds memory, it spills to SSD, but eventually SSD fills up too:
   ```python
   # Check disk usage on the driver
   import subprocess
   result = subprocess.run(["du", "-sh", "/local_disk0/tmp/streaming/state"],
                          capture_output=True, text=True)
   print(result.stdout)
   # Output: 48G  /local_disk0/tmp/streaming/state
   ```

5. **Identify which stateful operation is the culprit.** If the query has multiple stateful operations, check the state operator index in the metrics:
   ```
   State Operators:
     [0] dropDuplicates:   numRowsTotal=40,000,000  <-- this is the problem
     [1] windowedAgg:      numRowsTotal=1,238,104
   ```

### Root Cause

Stateful operations in Structured Streaming -- windowed aggregations, `dropDuplicates`, stream-stream joins, `flatMapGroupsWithState`, and `mapGroupsWithState` -- maintain state in a state store (RocksDB by default on Databricks). This state persists across micro-batches and is checkpointed for fault tolerance.

State eviction is governed by the **watermark**. The watermark tells Spark: "I will never see an event with an event timestamp older than (max observed event time - watermark delay)." This allows Spark to discard state entries whose time window or key falls below the watermark.

**If no watermark is defined, state is never evicted.** For `dropDuplicates`, every unique key ever seen is retained. For windowed aggregations, every window partition is kept open indefinitely. The state store grows monotonically until it exceeds available resources.

This is non-obvious because:
- The job runs fine for days or weeks before symptoms appear. There is no immediate failure.
- The Spark documentation mentions watermarks but does not prominently warn that omitting them causes unbounded state growth.
- `dropDuplicates` without a watermark appears to work correctly -- it does deduplicate. It just also remembers every key forever.
- On DBR 13.x and earlier, `dropDuplicates` did not even support watermark-based eviction. You had to use `dropDuplicatesWithinWatermark` (available in Spark 3.5+ / DBR 14.0+).

### Detection Signal

Monitor the state store metric `stateOperator.numRowsTotal` over time. If it increases monotonically without reaching a plateau, state is not being evicted.

**Primary detection query (StreamingQueryListener metrics):**

```sql
-- Alert when state store row count has grown more than 50% in the last 24 hours
-- with no decrease, indicating no eviction
WITH recent AS (
  SELECT
    batch_id,
    timestamp,
    state_operators[0].numRowsTotal AS state_rows
  FROM catalog.schema.streaming_metrics
  WHERE query_name = 'device_aggregation'
    AND timestamp > current_timestamp() - INTERVAL 24 HOURS
),
bounds AS (
  SELECT
    MIN(state_rows) AS min_rows,
    MAX(state_rows) AS max_rows,
    MIN(state_rows) FILTER (WHERE batch_id = (SELECT MIN(batch_id) FROM recent)) AS earliest_rows,
    MAX(state_rows) FILTER (WHERE batch_id = (SELECT MAX(batch_id) FROM recent)) AS latest_rows
  FROM recent
)
SELECT *,
  CASE WHEN latest_rows > earliest_rows * 1.5
    THEN 'ALERT: State store growing unbounded - check watermark'
    ELSE 'OK'
  END AS status
FROM bounds;
```

**Quick check in the Spark UI:** Look for `numRowsDroppedByWatermark = 0` in the streaming query statistics panel. If this counter is always zero and `numRowsTotal` is growing, the watermark is either missing or misconfigured.

### Correct Mitigation

**Immediate stabilization:**

1. **Restart with a larger driver** to stabilize the job and buy time:
   ```
   Driver node type: upgrade from i3.2xlarge (64 GB) to i3.4xlarge (128 GB)
   or equivalent memory-optimized instance.
   ```
   This is a temporary measure. The state will continue to grow.

2. **Assess current state size.** Before modifying the query, understand the scope:
   ```python
   q = spark.streams.active[0]
   p = q.lastProgress
   for i, op in enumerate(p['stateOperators']):
       print(f"State operator [{i}]:")
       print(f"  numRowsTotal: {op['numRowsTotal']:,}")
       print(f"  memoryUsedBytes: {op['memoryUsedBytes'] / (1024**3):.1f} GB")
       print(f"  numRowsDroppedByWatermark: {op['numRowsDroppedByWatermark']}")
   ```

**Permanent fix:**

3. **Add a watermark before every stateful operation:**
   ```python
   # BEFORE (no watermark -- unbounded state)
   windowed = (events
       .groupBy(F.window("event_time", "1 hour"), "device_id")
       .agg(F.count("*").alias("event_count"))
   )

   # AFTER (watermark enables state eviction)
   windowed = (events
       .withWatermark("event_time", "2 hours")  # allow 2 hours of late data
       .groupBy(F.window("event_time", "1 hour"), "device_id")
       .agg(F.count("*").alias("event_count"))
   )
   ```

4. **For `dropDuplicates`, migrate to `dropDuplicatesWithinWatermark` (DBR 14.0+ / Spark 3.5+):**
   ```python
   # BEFORE (retains every key forever)
   deduped = events.dropDuplicates(["event_id"])

   # AFTER (retains keys only within watermark window)
   deduped = (events
       .withWatermark("event_time", "1 hour")
       .dropDuplicatesWithinWatermark(["event_id"])
   )
   ```

   **Important:** `dropDuplicatesWithinWatermark` only deduplicates within the watermark window. If duplicates can arrive more than 1 hour apart, you need a different deduplication strategy (e.g., `MERGE INTO` at the sink).

5. **Handle the checkpoint transition.** Adding a watermark to an existing query may require a checkpoint reset, as the state store format may change. Test the upgrade path:
   ```python
   # Option A: Delete checkpoint and restart (loses state, may produce
   # duplicates during the watermark warmup period)
   dbutils.fs.rm("dbfs:/checkpoints/device_aggregation", recurse=True)

   # Option B: Start with a new checkpoint location and backfill
   # from the sink table to maintain continuity
   ```

6. **Tune the watermark delay.** The watermark should be large enough to handle late-arriving data but small enough that state is evicted before it becomes a problem:
   ```
   watermark_delay = max_expected_late_arrival + safety_margin
   Example: if data can arrive up to 1 hour late, set watermark to "2 hours"
   ```

7. **Configure RocksDB state store options for large state (if state is legitimately large):**
   ```python
   spark.conf.set("spark.sql.streaming.stateStore.providerClass",
                  "com.databricks.sql.streaming.state.RocksDBStateStoreProvider")
   spark.conf.set("spark.sql.streaming.stateStore.rocksdb.blockCacheSizeMB", "512")
   spark.conf.set("spark.sql.streaming.stateStore.rocksdb.writeBufferSizeMB", "128")
   ```

### Prevention

1. **Mandatory watermark policy.** Enforce via code review that every stateful streaming operation has a `withWatermark()` call. Add a linter or static analysis check:
   ```python
   # CI check: grep for stateful operations without preceding watermark
   # Flag: groupBy + window without withWatermark in the same chain
   # Flag: dropDuplicates without withWatermark
   ```

2. **State store size monitoring.** Deploy a `StreamingQueryListener` that logs state metrics to a Delta table and alerts when `numRowsTotal` exceeds a threshold or when `numRowsDroppedByWatermark` is zero for more than 1 hour:
   ```python
   class StateStoreMonitor(StreamingQueryListener):
       def onQueryProgress(self, event):
           for i, op in enumerate(event.progress.stateOperators):
               if op['numRowsTotal'] > 10_000_000:
                   alert(f"State store [{i}] has {op['numRowsTotal']:,} rows")
               if op['numRowsDroppedByWatermark'] == 0 and op['numRowsTotal'] > 100_000:
                   alert(f"State store [{i}] not evicting - check watermark")

       def onQueryStarted(self, event): pass
       def onQueryTerminated(self, event): pass
   ```

3. **RocksDB disk monitoring.** Monitor `/local_disk0` usage on the driver. Alert when state store directory exceeds 50% of available local SSD.

4. **Cluster policy enforcement.** Set driver memory minimums for clusters running stateful streaming:
   ```json
   {
     "driver_node_type_id": {
       "type": "allowlist",
       "values": ["i3.2xlarge", "i3.4xlarge", "i3.8xlarge"]
     }
   }
   ```

5. **Regular state size audits.** Schedule a weekly query that checks all streaming queries' state sizes and flags any that have grown more than 100% in the past week.

### Runbook Reference

`runbooks/streaming/state-store-watermark-guide.md` (if exists)

### Postmortem Notes

- On DBR versions before 14.0, `dropDuplicates` on a streaming DataFrame does **not** support watermark-based eviction even if a watermark is defined. You must use `dropDuplicatesWithinWatermark` which was introduced in Spark 3.5 / DBR 14.0. On older runtimes, the only options are: (a) implement deduplication at the sink with `MERGE INTO`, or (b) use `flatMapGroupsWithState` with manual TTL-based eviction.
- The RocksDB state store on Databricks stores data on local NVMe SSDs. When state exceeds available SSD capacity, the job fails with a `No space left on device` error, which is even more confusing than an OOM.
- Stream-stream joins are particularly prone to this issue because both sides of the join maintain state. A stream-stream join without watermarks on **both** streams will grow state unboundedly on both sides.
- After adding a watermark and restarting, the state store does not immediately shrink. Old state is evicted gradually as new micro-batches arrive with event times past the watermark boundary. It may take several hours for the state to shrink to its steady-state size.
- A common misconception: setting `spark.sql.streaming.stateStore.maintenanceInterval` to a shorter duration does not help with eviction. This setting controls how often the state store performs compaction and cleanup of RocksDB SST files, not how often state is evicted based on watermarks.
- If the state store has already grown to 50+ GB and the job is repeatedly OOMing, it may be faster to delete the checkpoint and restart fresh rather than waiting for watermark-based eviction to gradually shrink the state.
