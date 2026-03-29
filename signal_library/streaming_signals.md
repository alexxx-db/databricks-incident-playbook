# Structured Streaming and Lakeflow Signals

Signals for checkpoint corruption, processing lag, state store growth, quarantine spirals, micro-batch regression, offset accumulation, and watermark stalls.

---

### Checkpoint Schema Mismatch on Restart

**Log/Table/Metric:** Spark driver logs
**Pattern:** `StreamingQueryException.*schema of the offset log has changed.*expected.*but got`
**Meaning:** The streaming query checkpoint was written with a different schema than the current query definition. This happens when a query is modified (new columns, changed types, renamed fields) and restarted from an existing checkpoint. The query refuses to start.
**Next Step:** Compare the current query schema against the schema stored in `<checkpoint>/metadata`. Determine whether the change is additive (safe to migrate) or destructive (requires checkpoint reset). If resetting, capture the last committed offset from `<checkpoint>/offsets/` before deleting.
**Incident Classes:** DBX-010

---

### Offset Directory Contains Uncommitted Batch

**Log/Table/Metric:** Checkpoint directory listing, `<checkpoint>/offsets/` vs `<checkpoint>/commits/`
**Pattern:** File exists in `offsets/<N>` but not in `commits/<N>` for the latest batch ID
**Meaning:** The last micro-batch started (offset recorded) but never completed (commit not written). On restart, the streaming engine will reprocess this batch. If the source is non-replayable or the sink lacks idempotency, this can cause duplicates.
**Next Step:** Check the driver logs from the previous run for the root cause of the incomplete batch (OOM, task failure, preemption). Verify the sink supports at-least-once semantics. If duplicates are unacceptable, investigate whether the partial write can be rolled back before restarting.
**Incident Classes:** DBX-010

---

### Processing Rate Below Input Rate

**Log/Table/Metric:** Streaming query progress (StreamingQueryListener or `query.lastProgress`)
**Pattern:** `processedRowsPerSecond < inputRowsPerSecond` sustained over 3+ consecutive micro-batches
**Meaning:** The query is falling behind its source. The backlog is growing with each batch. If sustained, this leads to increasing latency, memory pressure from buffered state, and eventual OOM or timeout.
**Next Step:** Check `query.lastProgress.durationMs` to identify the bottleneck phase (parsing, processing, commit). If processing dominates, profile the UDFs and joins. If commit dominates, check sink write throughput. Scale up executor count or upgrade to a larger cluster SKU.
**Incident Classes:** DBX-011

---

### Micro-Batch Duration Step Change

**Log/Table/Metric:** `system.lakeflow.flow_progress` or StreamingQueryListener metrics
**Pattern:** `triggerExecution_duration_ms` increases by > 2x compared to the 1-hour rolling average
**Meaning:** A sudden doubling of batch duration indicates a regression, not gradual degradation. Common causes: a new join introduced upstream, a partition skew in incoming data, or a state store that crossed a size threshold requiring spill-to-disk.
**Next Step:** Correlate the step change with recent code deployments or upstream schema changes. Check `stateOperator.customMetrics.stateOnCurrentVersionSizeBytes` -- if it also spiked, the state store is the bottleneck. Check Spark UI for stage-level skew in the affected batch.
**Incident Classes:** DBX-011

---

### State Store Row Count Monotonic Increase

**Log/Table/Metric:** StreamingQueryListener, `query.lastProgress.stateOperators[0].numRowsTotal`
**Pattern:** `numRowsTotal` increases every batch with no decreases over a 6-hour window
**Meaning:** The state store is growing without bound. This means the watermark is not expiring old state, either because the watermark is not advancing (see separate signal) or because the stateful operation has no time-based expiry configured (`withWatermark` + output mode).
**Next Step:** Check `eventTime.watermark` in query progress -- is it advancing? If not, see the Watermark Not Advancing signal. If it is advancing, check whether the stateful operation (aggregation, dedup, join) has an explicit watermark bound. Review `spark.sql.streaming.stateStore.providerClass` for RocksDB vs in-memory.
**Incident Classes:** DBX-012

---

### State Store Spilling to Disk

**Log/Table/Metric:** Executor logs, RocksDB metrics
**Pattern:** `RocksDBFileManager.*uploading.*state.*size=\d{10,}` (10+ digit byte count, i.e., > 1 GB)
**Meaning:** The RocksDB state store is writing checkpoint snapshots larger than 1 GB per partition. This slows down micro-batch commits and can cause timeouts if the upload to cloud storage exceeds the commit deadline.
**Next Step:** Check the number of state store partitions (`spark.sql.shuffle.partitions`). Consider increasing parallelism to distribute state across more partitions. Evaluate whether the state retention policy can be tightened by lowering the watermark delay.
**Incident Classes:** DBX-012

---

### Quarantine Volume Exceeds Output Volume

**Log/Table/Metric:** `system.lakeflow.flow_progress` events
**Pattern:** SQL: `SELECT * FROM system.lakeflow.flow_progress WHERE quarantined_record_count > output_record_count AND quarantined_record_count > 0`
**Meaning:** The Lakeflow pipeline is quarantining more records than it is successfully processing. This indicates a data quality issue in the source that has crossed a critical threshold -- the pipeline is effectively rejecting the majority of incoming data.
**Next Step:** Sample records from the quarantine table to identify the dominant failure reason. Check whether the source schema changed or a new data producer is sending malformed records. If the quarantine table is growing unboundedly, implement an alert on its row count.
**Incident Classes:** DBX-013

---

### Quarantine Table Size Growing Without Processing

**Log/Table/Metric:** `system.lakeflow.flow_progress`, quarantine table metrics
**Pattern:** Quarantine table row count increases by > 10% per hour for 4+ consecutive hours with no manual intervention
**Meaning:** Quarantined records are accumulating and nobody is reprocessing or purging them. The quarantine table can grow to dominate storage costs and eventually cause performance issues for the pipeline if it participates in downstream joins.
**Next Step:** Check whether a quarantine reprocessing job exists and whether it has been running. Review the quarantine retention policy. If no reprocessing exists, escalate to the data quality team with sample quarantined records.
**Incident Classes:** DBX-013

---

### Watermark Not Advancing

**Log/Table/Metric:** StreamingQueryListener, `query.lastProgress.eventTime.watermark`
**Pattern:** `eventTime.watermark` value unchanged across 10+ consecutive micro-batches
**Meaning:** The watermark is stuck, which means late data cannot be dropped and stateful operations cannot expire old state. This happens when the event time column contains nulls, when all incoming records have the same timestamp, or when the source is producing no new data but the trigger continues to fire.
**Next Step:** Sample recent input records to verify the event time column has advancing values. Check for null event times: `SELECT count(*) FROM <source> WHERE event_time IS NULL`. If the source is idle, the watermark is expected to stall -- but stateful operations will still accumulate.
**Incident Classes:** DBX-012

---

### Kafka Offset Lag Accumulation

**Log/Table/Metric:** Kafka consumer group metrics, `kafka.consumer:type=consumer-fetch-manager-metrics`
**Pattern:** `records-lag-max` increasing monotonically over 30+ minutes
**Meaning:** The streaming query's Kafka consumer is falling further behind the latest produced offsets. Unlike the processing rate signal (which measures Spark throughput), this measures the end-to-end gap at the source. It accounts for both Spark slowness and any pauses in query execution.
**Next Step:** Check whether the streaming query is running at all (`query.isActive`). If active, this confirms the throughput bottleneck is in Spark processing (see Processing Rate signal). If inactive, the query may have silently failed -- check `query.exception`.
**Incident Classes:** DBX-011

---

### Streaming Query Silent Stop

**Log/Table/Metric:** `system.lakeflow.flow_progress`, cluster event log
**Pattern:** No new entries in `flow_progress` for a flow that previously reported every 1-5 minutes, sustained for > 15 minutes
**Meaning:** The streaming query has stopped producing progress events without an explicit error. This can happen when the driver process is killed by OOM, the cluster is terminated by an autoscale policy, or an unhandled exception in a foreachBatch sink silently swallows the error.
**Next Step:** Check cluster event log for termination events. Check driver logs for `OutOfMemoryError` or `SparkException` in the last 5 minutes before progress stopped. If the cluster is still running, check `spark.streams.active` on the driver to see if the query object still exists.
**Incident Classes:** DBX-010, DBX-011

---

### Trigger Interval Consistently Exceeded

**Log/Table/Metric:** StreamingQueryListener, `query.lastProgress.durationMs.triggerExecution`
**Pattern:** `triggerExecution` > configured `processingTime` interval for > 80% of batches over 1 hour
**Meaning:** The configured trigger interval (e.g., `processingTime="30 seconds"`) is shorter than what the query can actually achieve. Every batch overruns its slot, and the next batch starts immediately with no idle gap. The trigger interval is effectively meaningless and the query is running at maximum capacity.
**Next Step:** Either increase the trigger interval to match reality (reduces scheduling overhead) or scale the cluster to bring batch duration below the interval. Check whether `availableNow` trigger mode would be more appropriate for this workload.
**Incident Classes:** DBX-011

---

### Checkpoint Directory Permission Error on Cloud Storage

**Log/Table/Metric:** Spark driver logs
**Pattern:** `AccessDeniedException.*checkpoint` or `403 Forbidden.*_checkpoint`
**Meaning:** The streaming query cannot read or write its checkpoint directory due to a storage permission change. The query will fail to start or fail to commit completed batches. If it fails mid-batch, the incomplete batch scenario (see Uncommitted Batch signal) applies.
**Next Step:** Verify the cluster's instance profile or storage credential has read/write access to the checkpoint path. Check whether a recent Unity Catalog external location change removed the required grant. Test access with `dbutils.fs.ls(<checkpoint_path>)`.
**Incident Classes:** DBX-010
