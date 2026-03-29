## [DBX-003] VACUUM Deletes Files Referenced by Active Readers

**Class:** delta
**Severity:** P1
**Databricks Components:** Delta Lake, Cloud Object Storage
**Cloud:** Both
**Reproducible:** Yes

---

### Symptom

A long-running query (typically 30+ minutes) fails mid-execution with a `FileNotFoundException` referencing a Parquet data file under the Delta table's storage path. The query was running successfully and had returned partial results before the failure. Alternatively, a Structured Streaming reader fails with the same error after resuming from a checkpoint.

```
java.io.FileNotFoundException: File not found:
  s3://prod-data-lake/warehouse/analytics.db/user_sessions/event_date=2024-03-10/part-00042-a1b2c3d4-e5f6-7890-abcd-ef1234567890.c000.snappy.parquet
It is possible the underlying files have been updated. You can explicitly invalidate the cache in Spark
by running 'REFRESH TABLE tableName' command in SQL or by recreating the Dataset/DataFrame involved.
```

The executor logs show the file was accessed successfully earlier in the same query, then disappeared:

```
24/03/24 15:42:18 INFO FileScanRDD: Reading file s3://prod-data-lake/.../part-00042-a1b2c3d4...parquet
24/03/24 16:15:33 ERROR Executor: Exception in task 847.0 in stage 12.0 (TID 4523)
java.io.FileNotFoundException: File not found: s3://prod-data-lake/.../part-00042-a1b2c3d4...parquet
```

The 33-minute gap between the successful read and the failure is the key clue.

### Initial Wrong Hypothesis

The engineer checks the storage bucket and confirms the files genuinely do not exist. The natural conclusion is table corruption or a storage-layer deletion event. Investigation focuses on:

- Checking for storage replication failures (S3 cross-region replication, ADLS geo-redundancy)
- Reviewing storage bucket lifecycle policies for accidental deletion rules
- Looking for IAM changes that might have revoked delete permissions and triggered cleanup
- Checking for external processes that might delete files from the table's storage path

This hypothesis is logical because the files truly are gone from storage. The engineer is correct that something deleted them. But the assumption that the deletion was unauthorized or accidental is wrong. The deletion was performed by a legitimate `VACUUM` operation that ran during the query's execution window.

### Investigation Path

1. **Confirm the file was part of a valid table version.** Check which version the failed query was reading:

   ```sql
   DESCRIBE HISTORY analytics.user_sessions
   ORDER BY version DESC
   LIMIT 30;
   ```

   The query started at 15:42, so it would have been reading the latest version at that time. Identify the version active at 15:42 (e.g., version 2340).

2. **Check for VACUUM operations.** Look for VACUUM in the table history:

   ```sql
   SELECT version, timestamp, operation, operationParameters, operationMetrics
   FROM (DESCRIBE HISTORY analytics.user_sessions)
   WHERE operation = 'VACUUM START' OR operation = 'VACUUM END'
   ORDER BY version DESC
   LIMIT 10;
   ```

   Result shows a VACUUM operation completed at 16:10:

   ```
   version | timestamp           | operation    | operationParameters
   2342    | 2024-03-24 16:10:45 | VACUUM END   | {"status":"COMPLETED"}
   2341    | 2024-03-24 16:05:12 | VACUUM START | {"retentionCheckEnabled":"false","specifiedRetentionMillis":"0"}
   ```

   The critical detail: `retentionCheckEnabled: false` and `specifiedRetentionMillis: 0`. Someone ran `VACUUM RETAIN 0 HOURS` with the safety check disabled.

3. **Cross-reference the deleted file with the version snapshot.** The file `part-00042-a1b2c3d4...parquet` was referenced by version 2340 but was no longer referenced by version 2342 (it was superseded by an OPTIMIZE or overwrite between those versions). VACUUM correctly identified it as unreferenced in the latest version and deleted it. But the long-running query was still reading version 2340's snapshot.

4. **Identify who ran VACUUM and why:**

   ```sql
   SELECT
     event_time,
     user_identity.email,
     request_params.table_name,
     request_params.commandText,
     source_ip_address
   FROM system.access.audit
   WHERE action_name IN ('commandSubmit', 'runCommand')
     AND request_params.commandText LIKE '%VACUUM%user_sessions%'
     AND event_date = '2024-03-24'
   ORDER BY event_time DESC;
   ```

   A maintenance job ran `VACUUM analytics.user_sessions RETAIN 0 HOURS` as part of a storage cost optimization routine. The `spark.databricks.delta.retentionDurationCheck.enabled` was set to `false` on the maintenance cluster to allow zero-hour retention.

5. **Confirm the streaming failure variant (if applicable).** For streaming readers, check the checkpoint directory:

   ```python
   # The streaming checkpoint records the committed version
   dbutils.fs.head("dbfs:/checkpoints/user_sessions_stream/commits/latest")
   ```

   If the streaming checkpoint references files that VACUUM deleted, the stream cannot resume without intervention.

### Root Cause

`VACUUM` deleted data files that were still referenced by the long-running query's snapshot. Delta Lake's time travel and snapshot isolation depend on data files remaining on storage for the duration of any active reader's query. The `delta.deletedFileRetentionDuration` property (default: 7 days) controls how long VACUUM retains unreferenced files.

When VACUUM runs with `RETAIN 0 HOURS` (and the safety check is disabled), it deletes all files that are not referenced by the current latest version of the table. Files that were referenced by older versions -- including versions that active readers are currently scanning -- are removed immediately.

The sequence of events:

1. At 15:42, Query Q opens a snapshot at version 2340, which references file `part-00042...parquet`.
2. Between 15:42 and 16:05, other operations (OPTIMIZE, new writes) create versions 2341+, which no longer reference `part-00042...parquet` (it was compacted into larger files).
3. At 16:05, VACUUM starts with `RETAIN 0 HOURS`. It identifies `part-00042...parquet` as unreferenced in the latest version.
4. At 16:10, VACUUM deletes `part-00042...parquet` from storage.
5. At 16:15, Query Q's executor attempts to read `part-00042...parquet` for a later stage of the scan. The file no longer exists. The query fails.

Delta Lake cannot prevent this because VACUUM operates at the storage level -- it has no visibility into active Spark queries or their file access patterns. The safety mechanism is the retention duration, which is specifically designed to provide a buffer for long-running readers. Bypassing this buffer with `RETAIN 0 HOURS` removes the safety net.

### Detection Signal

Look for `FileNotFoundException` in Spark executor logs referencing a `.parquet` file path under a Delta table's storage directory. Cross-reference with `DESCRIBE HISTORY` to find VACUUM operations that completed during the query's execution window:

```sql
-- Find VACUUM operations in the last 24 hours
SELECT
  version,
  timestamp,
  operation,
  operationParameters,
  operationMetrics
FROM (DESCRIBE HISTORY analytics.user_sessions)
WHERE operation LIKE 'VACUUM%'
  AND timestamp >= CURRENT_TIMESTAMP - INTERVAL 1 DAY
ORDER BY timestamp DESC;
```

For proactive detection, monitor for VACUUM operations with aggressive retention:

```sql
SELECT
  event_time,
  user_identity.email,
  request_params.commandText
FROM system.access.audit
WHERE action_name IN ('commandSubmit', 'runCommand')
  AND request_params.commandText LIKE '%VACUUM%RETAIN 0%'
  AND event_date >= CURRENT_DATE - INTERVAL 7 DAY
ORDER BY event_time DESC;
```

Also check for clusters that disable the retention safety check:

```sql
SELECT
  event_time,
  user_identity.email,
  request_params.cluster_id,
  request_params.spark_conf
FROM system.access.audit
WHERE action_name = 'clusterCreate' OR action_name = 'clusterEdit'
  AND request_params.spark_conf LIKE '%retentionDurationCheck.enabled%false%'
  AND event_date >= CURRENT_DATE - INTERVAL 30 DAY;
```

### Correct Mitigation

**Immediate stabilization:**

1. Re-run the failed query. It will acquire a new snapshot based on the current table version, which references only files that exist on storage:

   ```sql
   -- The original query, re-executed
   SELECT * FROM analytics.user_sessions WHERE ...;
   ```

2. For a failed streaming reader, reset the checkpoint to the latest available version:

   ```python
   # Option A: Delete the checkpoint and restart from scratch
   dbutils.fs.rm("dbfs:/checkpoints/user_sessions_stream/", recurse=True)

   # Option B: Restart with a specific startingVersion
   spark.readStream.format("delta") \
     .option("startingVersion", "2342") \
     .table("analytics.user_sessions")
   ```

3. If the VACUUM deleted files needed for time travel (e.g., compliance or audit queries), check whether the files can be recovered from cloud storage versioning (S3 versioning, ADLS soft delete):

   ```bash
   # S3: List deleted object versions
   aws s3api list-object-versions \
     --bucket prod-data-lake \
     --prefix warehouse/analytics.db/user_sessions/ \
     --query 'DeleteMarkers[?IsLatest==`true`]'
   ```

**Permanent fix:**

4. Set `delta.deletedFileRetentionDuration` to a value that exceeds the longest expected query runtime plus a safety margin:

   ```sql
   ALTER TABLE analytics.user_sessions SET TBLPROPERTIES (
     'delta.deletedFileRetentionDuration' = 'interval 48 hours'
   );
   ```

   If the longest query runs for 2 hours, set retention to at least 4 hours. The default of 7 days is conservative but safe.

5. Remove the `spark.databricks.delta.retentionDurationCheck.enabled = false` configuration from all clusters and job configurations. This safety check exists specifically to prevent this scenario:

   ```json
   // In cluster policy: block disabling the retention check
   {
     "spark.databricks.delta.retentionDurationCheck.enabled": {
       "type": "fixed",
       "value": "true"
     }
   }
   ```

6. Modify maintenance jobs to use a safe retention threshold:

   ```sql
   -- Instead of RETAIN 0 HOURS:
   VACUUM analytics.user_sessions RETAIN 48 HOURS;
   ```

7. Schedule VACUUM operations during low-activity windows when no long-running queries are expected.

### Prevention

- **Never run `VACUUM RETAIN 0 HOURS` on tables with concurrent readers.** This is the single most important rule. There is no valid production use case for zero-hour retention on an actively-queried table.

- **Enforce the retention safety check via cluster policy:**

  ```json
  {
    "spark.databricks.delta.retentionDurationCheck.enabled": {
      "type": "fixed",
      "value": "true"
    }
  }
  ```

- **Set table-level retention properties** on all production tables:

  ```sql
  ALTER TABLE <table> SET TBLPROPERTIES (
    'delta.deletedFileRetentionDuration' = 'interval 7 days',
    'delta.logRetentionDuration' = 'interval 30 days'
  );
  ```

- **Monitor VACUUM operations** with the audit log query from the Detection Signal section. Alert on any VACUUM with retention under 24 hours.

- **Document maximum query runtimes** per table and ensure VACUUM retention exceeds them. If a table is used for long-running analytics queries (1+ hours), the retention must accommodate that.

- **Enable cloud storage versioning** (S3 versioning, ADLS soft delete) as a last-resort recovery mechanism. This adds storage cost but provides a safety net for accidental file deletion.

### Runbook Reference

Link to `runbooks/delta-vacuum-safe-operations.md` if available.

### Postmortem Notes

- The `RETAIN 0 HOURS` pattern is commonly found in blog posts and Stack Overflow answers as a way to reclaim storage space quickly. It is safe only when there are no concurrent readers and no need for time travel. In practice, this is almost never the case for production tables.

- The `spark.databricks.delta.retentionDurationCheck.enabled = false` setting is required to use retention periods shorter than 7 days. This is an intentional safety mechanism. If someone has disabled it, treat it as a configuration risk and add it to your security audit.

- Streaming readers are more vulnerable than batch queries because they maintain long-lived references to table versions through their checkpoints. A streaming reader that is paused for maintenance and then restarted may reference files that VACUUM has already deleted. Always check VACUUM history before restarting long-paused streams.

- OPTIMIZE operations compound the risk because they rewrite data files. After OPTIMIZE, the original small files are no longer referenced by the latest version but may still be needed by active readers or older snapshots. VACUUM will delete these original files, breaking any reader that is still scanning the pre-OPTIMIZE version.

- Databricks Predictive Optimization (available in Unity Catalog managed tables) runs VACUUM automatically. Check its configured retention settings to ensure they are compatible with your query patterns. By default, Predictive Optimization uses the table's configured retention, but verify this explicitly.

- There is no way to "un-VACUUM" a table. Once files are deleted from storage, they are gone unless cloud storage versioning is enabled. This makes prevention the only reliable strategy.
