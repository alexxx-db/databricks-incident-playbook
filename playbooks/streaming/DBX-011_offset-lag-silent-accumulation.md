## [DBX-011] Streaming Offset Lag Silent Accumulation

**Class:** streaming
**Severity:** P2
**Databricks Components:** Structured Streaming, Spark
**Cloud:** Both
**Reproducible:** Yes

---

### Symptom

A Structured Streaming pipeline shows status "RUNNING" in the Databricks Jobs UI or Lakeflow pipeline view. No errors in the driver or executor logs. No alerts have fired. Downstream consumers report that data is 2-4 hours stale. The pipeline appears completely healthy from all standard monitoring surfaces.

A quick check of the sink table confirms the staleness:

```sql
SELECT MAX(event_time) AS latest_event, current_timestamp() AS now,
       TIMESTAMPDIFF(MINUTE, MAX(event_time), current_timestamp()) AS lag_minutes
FROM catalog.schema.processed_events;
```

```
+---------------------+---------------------+-------------+
| latest_event        | now                 | lag_minutes  |
+---------------------+---------------------+-------------+
| 2026-03-29 08:12:03 | 2026-03-29 12:34:17 |         262 |
+---------------------+---------------------+-------------+
```

The pipeline is 4+ hours behind real time, but Spark reports every micro-batch as successful.

### Initial Wrong Hypothesis

**"The source system is delayed."** The engineer checks the Kafka consumer group lag or Event Hub metrics, expecting to find that messages are not arriving. But the source is healthy -- messages are arriving at the normal rate. The engineer may also check for network issues between the cluster and the source, or look for source-side throttling. This investigation is a dead end because the data is arriving fine; the pipeline simply cannot process it fast enough.

A second common wrong path: **"There was a brief outage and the pipeline is catching up."** The engineer assumes the lag is transient and will self-resolve. They wait 30-60 minutes. The lag continues to grow.

### Investigation Path

1. **Check the Spark Streaming UI.** Navigate to the Spark UI > Structured Streaming tab for the running query. Look at the key metrics:
   ```
   Input Rows/sec:      12,500
   Process Rows/sec:     8,200
   Batch Duration (avg): 45s (trigger interval: 10s)
   ```
   The critical signal: `processedRowsPerSecond` (8,200) is consistently lower than `inputRowsPerSecond` (12,500). The pipeline processes fewer rows per second than arrive, so the backlog grows monotonically.

2. **Query the streaming query progress programmatically.** If the Spark UI is not accessible (e.g., the cluster auto-terminated and restarted), query the progress logs:
   ```python
   # From a notebook attached to the same cluster
   for q in spark.streams.active:
       progress = q.lastProgress
       if progress:
           print(f"Query: {q.name}")
           print(f"  Input rows/sec:   {progress['inputRowsPerSecond']}")
           print(f"  Process rows/sec: {progress['processedRowsPerSecond']}")
           print(f"  Batch duration:   {progress['batchDuration']} ms")
           print(f"  Sources:")
           for src in progress['sources']:
               print(f"    Start offset: {src.get('startOffset')}")
               print(f"    End offset:   {src.get('endOffset')}")
   ```

3. **Identify the slow stage.** Open the Spark UI > SQL tab and examine the physical plan for recent micro-batches. Look for stages with disproportionately high task duration:
   - A broadcast hash join against a large dimension table that has grown from 100K to 10M rows
   - A UDF calling an external API with p99 latency increasing from 50ms to 500ms
   - A shuffle stage where data skew causes a few tasks to take 10x longer than the median

4. **Check for gradual degradation.** Query the streaming metrics over time to confirm the trend:
   ```python
   # If you have streaming metrics logged to a Delta table or via StreamingQueryListener:
   import json

   # Access the streaming query progress history
   query = spark.streams.active[0]
   recent_progress = query.recentProgress  # last 100 micro-batches

   for p in recent_progress[-10:]:
       print(f"Batch {p['batchId']}: "
             f"input={p['inputRowsPerSecond']:.0f}/s, "
             f"processed={p['processedRowsPerSecond']:.0f}/s, "
             f"duration={p['batchDuration']}ms")
   ```

   Output showing the degradation pattern:
   ```
   Batch 48201: input=12500/s, processed=12400/s, duration=10200ms
   Batch 48202: input=12500/s, processed=11800/s, duration=10800ms
   ...
   Batch 48950: input=12500/s, processed=8200/s,  duration=15400ms
   Batch 48951: input=12500/s, processed=8100/s,  duration=15600ms
   ```

5. **Pinpoint the bottleneck.** In this example, the root cause was a broadcast join against a customer dimension table. The table grew from 500K to 5M rows over 3 months, exceeding the broadcast threshold and falling back to a sort-merge join. Alternatively, a Python UDF was calling an external geocoding API whose latency increased as the service degraded.

### Root Cause

Spark Structured Streaming does not have built-in alerting on processing lag. Each micro-batch completes successfully -- it processes whatever data it can within the trigger interval, commits the offsets, and moves to the next batch. If the processing rate drops below the ingestion rate, the only visible effect is that each batch's `startOffset` falls further behind the source's latest offset. The gap widens silently.

This typically happens due to a gradual increase in per-record processing time caused by:

- **Growing dimension tables:** A broadcast join becomes a shuffle join when the dimension table exceeds `spark.sql.autoBroadcastJoinThreshold`. The shuffle adds network I/O and disk spill.
- **External API degradation:** A UDF that calls an external service (geocoding, enrichment, ML scoring) sees increasing latency as the external service degrades or throttles.
- **Data skew growth:** A particular key (e.g., a popular customer or device) generates an increasing share of events, causing skew in shuffle partitions.
- **State store growth:** Stateful operations accumulate state, increasing per-batch checkpoint write time (see DBX-012).

The pipeline never fails, never throws an exception, and never triggers any built-in alert. The only signal is the widening gap between event time and processing time -- and unless you are explicitly monitoring for this, MTTD can be hours or days.

### Detection Signal

The single most reliable early indicator is the ratio of `processedRowsPerSecond` to `inputRowsPerSecond` sustained below 1.0 over multiple consecutive batches.

**Option 1: StreamingQueryListener (recommended for production)**

```python
from pyspark.sql.streaming import StreamingQueryListener

class LagMonitorListener(StreamingQueryListener):
    def onQueryProgress(self, event):
        progress = event.progress
        input_rate = progress.inputRowsPerSecond
        process_rate = progress.processedRowsPerSecond
        if input_rate > 0 and process_rate > 0:
            ratio = process_rate / input_rate
            if ratio < 0.8:  # processing at less than 80% of input rate
                # Send alert via PagerDuty, Slack, etc.
                print(f"WARNING: Processing lag detected. "
                      f"Ratio: {ratio:.2f}, "
                      f"Input: {input_rate:.0f}/s, "
                      f"Processed: {process_rate:.0f}/s")

    def onQueryStarted(self, event): pass
    def onQueryTerminated(self, event): pass

spark.streams.addListener(LagMonitorListener())
```

**Option 2: Periodic SQL check on the sink table**

```sql
-- Alert if the latest event in the sink is more than 30 minutes behind wall clock
SELECT
  CASE
    WHEN TIMESTAMPDIFF(MINUTE, MAX(event_time), current_timestamp()) > 30
    THEN 'ALERT: Streaming lag exceeds 30 minutes'
    ELSE 'OK'
  END AS lag_status,
  MAX(event_time) AS latest_event,
  current_timestamp() AS check_time,
  TIMESTAMPDIFF(MINUTE, MAX(event_time), current_timestamp()) AS lag_minutes
FROM catalog.schema.processed_events;
```

**Option 3: System tables (if streaming metrics are captured)**

```sql
-- Query the Spark streaming metrics from system tables
-- Available on DBR 13.3+ with system table access enabled
SELECT
  cluster_id,
  query_name,
  input_rows_per_second,
  processed_rows_per_second,
  batch_duration_ms,
  timestamp
FROM system.compute.streaming_query_progress
WHERE query_name = 'order_pipeline'
  AND timestamp > current_timestamp() - INTERVAL 1 HOUR
ORDER BY timestamp DESC
LIMIT 20;
```

### Correct Mitigation

**Immediate stabilization:**

1. **Identify the bottleneck stage.** Open the Spark UI for the running stream. Go to the SQL tab and examine the last few completed micro-batches. Find the stage with the longest duration.

2. **Quick fixes depending on bottleneck type:**

   - **Broadcast join fell back to shuffle:** Force a broadcast if the dimension table is still manageable:
     ```python
     from pyspark.sql.functions import broadcast
     enriched = stream_df.join(broadcast(dim_df), "customer_id")
     ```
     Or increase the threshold:
     ```python
     spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "100m")  # 100 MB
     ```

   - **External API latency:** Add caching, reduce call frequency, or batch API calls:
     ```python
     # Replace per-row UDF with a cached lookup
     from functools import lru_cache

     @lru_cache(maxsize=100000)
     def cached_geocode(zip_code):
         return call_geocoding_api(zip_code)
     ```

   - **Data skew:** Add salting or repartition to distribute load:
     ```python
     stream_df = stream_df.repartition(200, "customer_id")
     ```

3. **Scale up temporarily.** If the bottleneck cannot be resolved immediately, increase the cluster size to process the backlog:
   ```
   Cluster config: increase workers from 4 to 8 to burn down the lag,
   then reduce back to 4-6 after the lag is cleared.
   ```

4. **Verify lag is decreasing.** After applying the fix, monitor for 15-30 minutes:
   ```python
   import time
   for _ in range(6):
       q = spark.streams.active[0]
       p = q.lastProgress
       print(f"Input: {p['inputRowsPerSecond']:.0f}/s, "
             f"Processed: {p['processedRowsPerSecond']:.0f}/s")
       time.sleep(300)  # check every 5 min
   ```
   `processedRowsPerSecond` should now exceed `inputRowsPerSecond` as the backlog drains.

**Permanent fix:**

5. **Add lag monitoring with alerting.** Deploy the `StreamingQueryListener` shown in the Detection Signal section. Configure alerts when:
   - `processedRowsPerSecond / inputRowsPerSecond < 0.8` for 3+ consecutive batches
   - `MAX(event_time)` in the sink table is more than N minutes behind wall clock (N = your SLA)

6. **Set up a Databricks SQL alert on sink freshness:**
   ```sql
   -- Create this as a DBSQL alert with threshold: lag_minutes > 30
   SELECT TIMESTAMPDIFF(MINUTE, MAX(event_time), current_timestamp()) AS lag_minutes
   FROM catalog.schema.processed_events;
   ```

7. **Optimize the root cause.** Replace the slow operation:
   - Pre-compute and cache dimension tables as Delta tables with Z-ordering
   - Replace external API calls with local lookup tables or ML models
   - Implement incremental aggregations instead of full-table joins

### Prevention

1. **Mandatory lag monitoring for all streaming jobs.** Add a `StreamingQueryListener` to every production streaming cluster via an init script or shared library. Alert on sustained processing rate below input rate.

2. **Sink freshness SLA alerts.** For every streaming sink table, create a DBSQL scheduled query that checks `MAX(event_time)` against wall clock time. Alert when lag exceeds the SLA threshold.

3. **Dimension table size monitoring.** If your streaming jobs join against dimension tables, monitor those table sizes. Alert when they exceed the broadcast threshold:
   ```sql
   SELECT
     table_catalog, table_schema, table_name,
     data_size_in_bytes / (1024*1024) AS size_mb
   FROM system.information_schema.tables
   WHERE table_name IN ('customers', 'products', 'regions')
     AND data_size_in_bytes > 10 * 1024 * 1024;  -- > 10 MB
   ```

4. **Load testing.** Periodically run load tests that simulate 2x the normal input rate to verify the pipeline has headroom.

5. **Capacity planning.** Track `processedRowsPerSecond / inputRowsPerSecond` as a time-series metric. If the ratio trends downward over weeks, investigate before it crosses 1.0.

### Runbook Reference

`runbooks/streaming/lag-monitoring-setup.md` (if exists)

### Postmortem Notes

- The most dangerous aspect of this failure mode is that **every monitoring system says "healthy."** The job is RUNNING, no exceptions are thrown, and the Databricks Jobs UI shows a green checkmark. The only indication is the growing gap between event time and wall clock time.
- Kafka consumer group lag (visible in Kafka monitoring tools like Burrow or Confluent Control Center) is a useful complementary signal, but it requires access to Kafka-side monitoring, which the Databricks team may not have.
- On DBR 14.0+, Spark Structured Streaming exposes `observedMetrics` that can be used with `StreamingQueryListener` to track custom business-level latency metrics, not just row counts.
- If using Lakeflow Declarative Pipelines, the pipeline event log does not directly expose `inputRowsPerSecond` vs `processedRowsPerSecond`. Instead, monitor `flow_progress.metrics.num_output_rows` per batch and compare against expected throughput, or monitor sink table freshness.
- A subtle variant: the pipeline keeps up during business hours (low volume) but falls behind during nightly batch loads from upstream systems. The lag accumulates overnight and is only noticed the next morning. This is caught by continuous freshness monitoring but not by spot-checking during the day.
