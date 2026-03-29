## [DBX-004] Checkpoint-Manifest Desync Causing Degraded Read Performance

**Class:** delta
**Severity:** P2
**Databricks Components:** Delta Lake, Spark Driver
**Cloud:** Both
**Reproducible:** Partially (requires simulating checkpoint write failure)

---

### Symptom

Reads against a high-throughput Delta table become extremely slow. A query that normally completes in 10 seconds now takes 5+ minutes. There are no errors in the logs -- the query eventually succeeds, but with unacceptable latency. The slowdown affects all readers of the table, not just a single query or cluster.

The table has high write throughput (hundreds or thousands of commits per day). `DESCRIBE HISTORY` shows normal, healthy commit activity with no anomalies:

```sql
DESCRIBE HISTORY prod.event_metrics ORDER BY version DESC LIMIT 10;
```

```
version | timestamp           | operation | operationMetrics
--------|---------------------|-----------|----------------------------------
18472   | 2024-03-24 16:45:02 | WRITE     | {"numOutputRows":"45000",...}
18471   | 2024-03-24 16:44:58 | WRITE     | {"numOutputRows":"38000",...}
18470   | 2024-03-24 16:44:55 | WRITE     | {"numOutputRows":"41000",...}
...
```

The Spark UI for the slow query shows the majority of time is spent in `DeltaLog.update()` during query planning, not in the actual data scan:

```
== Physical Plan ==
*(1) ColumnarToRow
+- FileScan parquet prod.event_metrics[...]
   ReadSchema: struct<...>
   PlanningTime: 287432ms    <-- normally ~500ms
   ScanTime: 3201ms          <-- normal
```

A planning time of 287 seconds (4.8 minutes) vs. a scan time of 3 seconds clearly indicates the bottleneck is in Delta log resolution, not in data I/O.

### Initial Wrong Hypothesis

The engineer suspects the table needs `OPTIMIZE` -- too many small files are causing slow reads. This is a reasonable hypothesis because the table receives frequent writes, which typically produce many small files. The engineer runs OPTIMIZE:

```sql
OPTIMIZE prod.event_metrics;
```

OPTIMIZE completes successfully and compacts files, but the read performance does not improve. The next query still takes 5+ minutes. The engineer then tries `OPTIMIZE ZORDER BY (event_type)`, which also has no effect on the planning time.

This hypothesis is wrong because the bottleneck is not in file scanning (which OPTIMIZE improves) but in log replay during query planning (which OPTIMIZE does not address). The 287-second planning time occurs before any data files are read. OPTIMIZE creates new data files and a new commit entry, but it does not repair the checkpoint mechanism that is the actual source of the slowdown.

### Investigation Path

1. **Profile the query planning phase.** Enable Spark event logging or check the Spark UI's SQL tab for the slow query. Identify that the time is spent in `DeltaLog.update()` or `Snapshot.computeState()`. The executor metrics will show minimal I/O during the planning phase, confirming the driver is the bottleneck.

2. **Inspect the `_last_checkpoint` file.** This file records the version of the most recent successful checkpoint:

   ```python
   last_cp = dbutils.fs.head(
     "dbfs:/user/hive/warehouse/prod.db/event_metrics/_delta_log/_last_checkpoint"
   )
   print(last_cp)
   ```

   Output:

   ```json
   {"version":15230,"size":892741}
   ```

   The `_last_checkpoint` claims the latest checkpoint is at version 15230, but the current table version is 18472. That is a gap of 3,242 versions.

3. **Verify the checkpoint file exists.** Check whether the referenced checkpoint Parquet file is actually present:

   ```python
   try:
     files = dbutils.fs.ls(
       "dbfs:/user/hive/warehouse/prod.db/event_metrics/_delta_log/"
     )
     checkpoint_files = [f for f in files if '00000000000000015230' in f.name and f.name.endswith('.checkpoint.parquet')]
     print(f"Checkpoint files at version 15230: {len(checkpoint_files)}")
     for f in checkpoint_files:
       print(f"  {f.name} - {f.size} bytes")
   except Exception as e:
     print(f"Error: {e}")
   ```

   Two scenarios are possible:
   - The checkpoint file at version 15230 exists but is truncated (size is much smaller than `_last_checkpoint` reports).
   - The checkpoint file exists and is valid, but no checkpoint was created for any version after 15230.

4. **Check for failed checkpoint writes.** Look for checkpoints between version 15230 and 18472:

   ```python
   files = dbutils.fs.ls(
     "dbfs:/user/hive/warehouse/prod.db/event_metrics/_delta_log/"
   )
   checkpoints = sorted(
     [f for f in files if '.checkpoint.' in f.name],
     key=lambda f: f.name,
     reverse=True
   )
   print(f"Total checkpoint files: {len(checkpoints)}")
   for cp in checkpoints[:5]:
     print(f"  {cp.name} - {cp.size} bytes")
   ```

   The latest checkpoint file is at version 15230. No checkpoint files exist for versions 15231-18472. This confirms 3,242 commits without a checkpoint.

5. **Identify why checkpoints stopped being created.** Delta creates a checkpoint every 10 commits by default (controlled by `delta.checkpointInterval`). Check the driver logs from the time of the last successful checkpoint. Common causes:

   - **Driver OOM during checkpoint write:** The checkpoint Parquet file for a large table can be several hundred MB. If the driver runs out of memory during checkpoint creation, the checkpoint is silently skipped.
   - **Spot instance preemption:** If the driver was running on a spot instance that was reclaimed mid-checkpoint, the write is abandoned.
   - **Storage write failure:** A transient storage error during the checkpoint Parquet write causes the checkpoint to fail, but the commit itself succeeds.

   ```sql
   SELECT
     event_time,
     user_identity.email,
     request_params.cluster_id,
     response.status_code,
     response.error_message
   FROM system.access.audit
   WHERE action_name IN ('clusterTerminated', 'clusterDriverOOM')
     AND event_time BETWEEN '2024-03-18' AND '2024-03-19'
   ORDER BY event_time;
   ```

   In this case, the cluster writing to `event_metrics` experienced a driver OOM on March 18 at the time version 15230 was committed. The checkpoint at 15230 succeeded, but subsequent checkpoint attempts at 15240, 15250, etc., failed silently because the driver was in a degraded memory state (or was replaced by a new driver after restart that inherited the same memory-constrained configuration).

### Root Cause

Delta Lake creates checkpoint files (Parquet-format snapshots of the cumulative log state) every N commits (default: 10). These checkpoints serve as materialized views of the log, allowing readers to skip replaying individual JSON log entries. When a reader opens a table, it reads `_last_checkpoint` to find the latest checkpoint, loads that checkpoint, and then replays only the JSON entries after the checkpoint version to reconstruct the current table state.

If checkpoint creation fails silently -- due to driver OOM, spot preemption, or a transient storage write error -- the `_last_checkpoint` file is not updated, and no new checkpoint Parquet file is written. The commit itself succeeds (the JSON log entry is written), but the checkpoint that should accompany it is lost. Subsequent commits also fail to create checkpoints because the driver's checkpoint logic may be in a failed state, or because the same memory/resource constraints persist.

Over time, the gap between `_last_checkpoint` and the current version grows. Each reader must replay all JSON log entries since the last checkpoint. With 3,242 entries to replay, this involves:

1. Listing all JSON files in `_delta_log/` with version numbers from 15231 to 18472 (a list operation against cloud storage returning 3,242 objects).
2. Reading and parsing each JSON file sequentially.
3. Merging the add/remove file actions from all entries to compute the current table state.

This log replay is single-threaded on the driver and involves 3,242 individual file reads from cloud storage. With typical S3/ADLS latency of 50-100ms per GET request, the replay alone takes 160-320 seconds, which matches the observed 287-second planning time.

### Detection Signal

Read the `_last_checkpoint` file and compare its version to the latest JSON log entry number. A gap greater than 50 versions indicates a checkpoint desync:

```python
import json

# Read _last_checkpoint
last_cp_content = dbutils.fs.head(
  "dbfs:/user/hive/warehouse/prod.db/event_metrics/_delta_log/_last_checkpoint"
)
last_cp_version = json.loads(last_cp_content)["version"]

# Find the latest JSON log entry
log_files = dbutils.fs.ls(
  "dbfs:/user/hive/warehouse/prod.db/event_metrics/_delta_log/"
)
json_files = [f for f in log_files if f.name.endswith('.json')]
latest_version = max(int(f.name.split('.')[0]) for f in json_files)

gap = latest_version - last_cp_version
print(f"Last checkpoint: {last_cp_version}, Latest version: {latest_version}, Gap: {gap}")

if gap > 50:
  print(f"WARNING: Checkpoint gap of {gap} versions detected. Log replay will degrade read performance.")
```

For system-wide monitoring across all tables, build a scheduled job that checks checkpoint freshness for all high-throughput tables.

### Correct Mitigation

**Immediate stabilization:**

1. Force a new checkpoint by performing any write operation on the table. The simplest approach is a no-op property change:

   ```sql
   ALTER TABLE prod.event_metrics SET TBLPROPERTIES (
     'delta.checkpoint.writeStatsAsJson' = 'true'
   );
   ```

   This creates a new commit and triggers a checkpoint write. After this operation, verify that a new checkpoint was created:

   ```python
   last_cp_content = dbutils.fs.head(
     "dbfs:/user/hive/warehouse/prod.db/event_metrics/_delta_log/_last_checkpoint"
   )
   print(last_cp_content)
   # Should now show a version close to the current latest version
   ```

2. If the `ALTER TABLE` does not trigger a checkpoint (e.g., the driver OOMs during the checkpoint write), the root memory issue must be addressed first. Increase the driver memory on the cluster:

   ```python
   # Use a cluster with a larger driver node type (e.g., r5.2xlarge instead of r5.xlarge)
   # Or set driver memory explicitly:
   spark.conf.set("spark.driver.memory", "16g")
   ```

   Then retry the `ALTER TABLE` to force the checkpoint.

3. Verify read performance has recovered:

   ```sql
   -- This query should now complete in ~10 seconds, not 5 minutes
   SELECT COUNT(*) FROM prod.event_metrics WHERE event_date = '2024-03-24';
   ```

**Permanent fix:**

4. Monitor checkpoint freshness. Create a scheduled job that runs every hour and checks the checkpoint gap for all critical tables:

   ```python
   critical_tables = [
     "prod.event_metrics",
     "prod.clickstream",
     "prod.transactions"
   ]

   for table in critical_tables:
     detail = spark.sql(f"DESCRIBE DETAIL {table}").collect()[0]
     table_location = detail["location"]
     log_path = f"{table_location}/_delta_log/"

     try:
       last_cp = json.loads(
         dbutils.fs.head(f"{log_path}_last_checkpoint")
       )["version"]
     except Exception:
       last_cp = 0

     log_files = dbutils.fs.ls(log_path)
     json_files = [f for f in log_files if f.name.endswith('.json')]
     latest = max(int(f.name.split('.')[0]) for f in json_files)

     gap = latest - last_cp
     if gap > 100:
       # Send alert via PagerDuty, Slack, etc.
       print(f"ALERT: {table} checkpoint gap = {gap}")
   ```

5. Ensure the clusters writing to high-throughput tables have sufficient driver memory for checkpoint creation. A checkpoint for a table with millions of files can be several hundred MB. Size the driver accordingly:

   ```
   Rule of thumb: driver memory >= 4GB + (number of files in table / 100,000) GB
   ```

6. Avoid running write jobs to high-throughput tables on spot instances (for the driver). Spot preemption mid-checkpoint is a common cause of this issue. Use on-demand instances for the driver node, even if workers use spot:

   ```json
   // Cluster policy
   {
     "driver_on_demand": {
       "type": "fixed",
       "value": true
     }
   }
   ```

7. Consider reducing the checkpoint interval for very high-throughput tables:

   ```sql
   ALTER TABLE prod.event_metrics SET TBLPROPERTIES (
     'delta.checkpointInterval' = '5'
   );
   ```

   This creates checkpoints every 5 commits instead of every 10, reducing the maximum possible gap from a single missed checkpoint.

### Prevention

- **Monitor the checkpoint gap metric** for all production tables. Set alerts at gap > 50 (warning) and gap > 100 (critical). The scheduled monitoring job described in step 4 above should be part of every production environment.

- **Size driver memory for checkpoint writes.** Checkpoints are written on the driver. If the driver OOMs during checkpoint creation, the checkpoint is silently skipped. For tables with more than 1 million data files, use a driver with at least 16GB of memory.

- **Use on-demand instances for driver nodes** on clusters that write to high-throughput tables. Spot preemption mid-checkpoint is unrecoverable without manual intervention.

- **Set `delta.checkpointInterval` appropriately** for tables with high write frequency. The default of 10 commits is fine for most tables, but tables receiving hundreds of commits per hour may benefit from a lower interval (5) to reduce the blast radius of a missed checkpoint.

- **Enable Predictive Optimization** on Unity Catalog managed tables. Predictive Optimization automatically runs OPTIMIZE and other maintenance operations, which include checkpoint creation as a side effect.

- **Add a health check** to your CI/CD pipeline or environment validation that verifies checkpoint freshness for critical tables before and after deployments.

### Runbook Reference

Link to `runbooks/delta-checkpoint-health-monitoring.md` if available.

### Postmortem Notes

- This incident is subtle because there are no errors. The table works correctly -- it is just slow. Engineers may not investigate immediately, assuming the slowdown is due to cluster load or data volume increases. The planning time metric in the Spark UI is the fastest way to distinguish a checkpoint desync from other performance issues.

- `OPTIMIZE` does not fix this problem. OPTIMIZE creates a new commit that compacts data files, and it may trigger a new checkpoint as a side effect. But if the driver OOM or memory issue that prevented checkpoint creation is still present, the OPTIMIZE commit's checkpoint will also fail silently, and the problem persists. Fix the driver memory issue first.

- The `_last_checkpoint` file can also become desynchronized if it points to a checkpoint file that was deleted. This can happen if `delta.logRetentionDuration` is set too low and old checkpoints are cleaned up before `_last_checkpoint` is updated. Ensure `delta.logRetentionDuration` is at least 7 days (the default).

- Multi-part checkpoints (introduced in Delta Lake 2.0 for very large tables) add complexity. A multi-part checkpoint consists of multiple Parquet files. If any part fails to write, the entire checkpoint is invalid. Check for incomplete multi-part checkpoints by looking for `*.checkpoint.*.parquet` files with mismatched part counts.

- Databricks Runtime 13.0+ includes improvements to checkpoint write resilience, including retry logic for transient storage errors during checkpoint creation. If you are on an older runtime, upgrading may resolve recurring checkpoint desync issues.

- In the worst case, if the checkpoint gap is extremely large (10,000+ versions) and log replay takes so long that the query times out before planning completes, you may need to use a cluster with a very large driver (32GB+ memory) to force the initial checkpoint creation. Subsequent reads will be fast once the checkpoint exists.
