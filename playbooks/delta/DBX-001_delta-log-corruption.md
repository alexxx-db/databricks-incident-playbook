## [DBX-001] Delta Log Corruption from Concurrent Writer Race Condition

**Class:** delta
**Severity:** P1
**Databricks Components:** Delta Lake, Cloud Object Storage
**Cloud:** Both
**Reproducible:** Yes

---

### Symptom

Reads against a Delta table return an `AnalysisException` with no useful schema information. Writes to the same table fail with checkpoint read errors. The table appears completely unusable despite no recent schema changes.

```
org.apache.spark.sql.AnalysisException: Unable to infer schema for Parquet. It must be specified manually.
  at org.apache.spark.sql.execution.datasources.DataSource.resolveRelation(DataSource.scala:208)
  at org.apache.spark.sql.DataFrameReader.loadV1Source(DataFrameReader.scala:274)
```

Concurrent write jobs targeting the same table begin failing with checkpoint-related errors:

```
java.io.IOException: Could not read checkpoint file: dbfs:/user/hive/warehouse/prod.db/events/_delta_log/_last_checkpoint
Caused by: com.fasterxml.jackson.core.JsonParseException: Unexpected end-of-input: expected close marker for Object
  at [Source: (String)"{"version":4872,"size":143"; line: 1, column: 40]
```

Inspection of the `_delta_log` directory reveals a JSON log entry that is truncated or contains malformed JSON:

```
$ cat _delta_log/00000000000000004873.json
{"commitInfo":{"timestamp":1711234567890,"operation":"WRITE","operationParameters":{"mode":"Overwrite","partitionBy":"[\"event_date\"]"},"readVersion":4872,"isolationLevel":"SnapshotIsolation","isBlindAppen
```

The file ends mid-string with no closing braces.

### Initial Wrong Hypothesis

The engineer suspects a storage layer issue. The truncated file looks like a network-interrupted write left a partial object in S3 or ADLS. This is a reasonable first guess: cloud object stores can experience transient failures during PUT operations, and a partial upload would produce exactly this kind of truncated JSON file.

The investigation focuses on the cloud storage bucket: checking S3 object integrity with `HeadObject`, reviewing ADLS access logs for failed writes, verifying IAM/SAS permissions, and looking for storage service incidents in the cloud provider's status page.

This hypothesis is wrong because the storage layer completed both writes successfully. The problem is not a failed write but two successful writes that collided at the Delta protocol level. The truncated file was not caused by a network interruption but by a second writer overwriting a partially-committed log entry from the first writer due to eventual consistency in the underlying object store.

### Investigation Path

1. **Check storage layer integrity.** Verify that the truncated file exists and is readable at the storage level. In S3, `aws s3api head-object` confirms the file exists with a valid ETag and content length. The file is not corrupted at the storage layer -- it was written successfully, but its content is incomplete from Delta's perspective.

2. **Examine the Delta log sequence.** List all files in `_delta_log/`:

   ```bash
   dbutils.fs.ls("dbfs:/user/hive/warehouse/prod.db/events/_delta_log/") \
     .filter(lambda f: f.name.endswith(".json")) \
     .sort(key=lambda f: f.name, reverse=True)[:10]
   ```

   Observe that entries 4871, 4872, and 4873 exist, but 4873 is the truncated file. Entry 4874 also exists and is well-formed, but it references a `readVersion` of 4872, not 4873. This is the gap indicator.

3. **Review table history.** Run `DESCRIBE HISTORY`:

   ```sql
   DESCRIBE HISTORY prod.events
   ORDER BY version DESC
   LIMIT 20;
   ```

   Versions 4871 and 4872 show clean commits. Version 4873 is present but its `operationMetrics` are null. Version 4874 has a valid commit but its `readVersion` is 4872, indicating it did not see version 4873 as a valid predecessor.

4. **Check audit logs for concurrent writes.** This is the moment the wrong hypothesis is disproven:

   ```sql
   SELECT
     event_time,
     user_identity.email,
     request_params.table_name,
     request_params.operation,
     response.status_code,
     source_ip_address
   FROM system.access.audit
   WHERE action_name = 'deltaTableWrite'
     AND request_params.table_name = 'prod.events'
     AND event_time BETWEEN '2024-03-23T14:00:00' AND '2024-03-23T15:00:00'
   ORDER BY event_time;
   ```

   The results show two different jobs (from different clusters) writing to the same table within a 200ms window, both targeting the same partition (`event_date = '2024-03-23'`) using `replaceWhere`. Both received HTTP 200 responses from the API layer, but the Delta commit layer shows the collision.

5. **Identify the conflicting writer pattern.** Both jobs used `DataFrameWriter` with `.option("replaceWhere", "event_date = '2024-03-23'")` and were scheduled to run at the same time without any coordination.

### Root Cause

The corruption was caused by concurrent writers without proper transaction isolation. Two jobs using low-level `DataFrameWriter` with `replaceWhere` raced to write the same `_delta_log` entry number. Delta Lake uses optimistic concurrency control, which depends on the underlying object store providing consistent list-after-write semantics. In S3 (and historically ADLS under certain configurations), eventual consistency can cause a second writer to not see the first writer's log entry during its commit attempt.

The sequence of events was:

1. Writer A reads version 4872 as the latest, begins writing data files for version 4873.
2. Writer B reads version 4872 as the latest (due to eventual consistency, it does not yet see Writer A's in-progress commit), begins writing data files for version 4873.
3. Writer A commits `00000000000000004873.json` successfully.
4. Writer B commits `00000000000000004873.json`, overwriting Writer A's log entry. Because Writer B's commit was structured differently (different data files, different operation parameters), the resulting file is a blend of metadata that Delta cannot parse -- or in some cases, the second PUT operation interleaves with the first, producing a truncated file.

Delta's protocol assumes monotonically increasing, non-conflicting log entries. The out-of-order or overwritten entry causes all subsequent readers to fail when they try to reconstruct the table state from the log.

### Detection Signal

Look for `deltaTableWrite` actions with non-200 status codes targeting the same table in rapid succession in `system.access.audit`:

```sql
SELECT
  event_time,
  user_identity.email,
  request_params.table_name,
  response.status_code,
  response.error_message
FROM system.access.audit
WHERE action_name = 'deltaTableWrite'
  AND response.status_code != 200
  AND request_params.table_name = '<table>'
ORDER BY event_time DESC
LIMIT 20;
```

Also monitor for multiple concurrent `deltaTableWrite` events on the same table within a 5-second window:

```sql
SELECT
  request_params.table_name,
  window(event_time, '5 seconds') AS write_window,
  COUNT(*) AS concurrent_writes,
  COLLECT_SET(user_identity.email) AS writers
FROM system.access.audit
WHERE action_name = 'deltaTableWrite'
  AND event_date >= CURRENT_DATE - INTERVAL 1 DAY
GROUP BY request_params.table_name, window(event_time, '5 seconds')
HAVING COUNT(*) > 1
ORDER BY concurrent_writes DESC;
```

### Correct Mitigation

**Immediate stabilization:**

1. Stop all active write jobs targeting the corrupted table to prevent further damage:

   ```python
   # List active runs and cancel those writing to the affected table
   # Use the Databricks Jobs API or manually cancel from the Workflows UI
   ```

2. Identify the last clean version by inspecting the Delta log. Find the highest version number where the JSON log entry is well-formed and the checkpoint is valid:

   ```sql
   DESCRIBE HISTORY prod.events ORDER BY version DESC LIMIT 50;
   ```

   Look for the last version with non-null `operationMetrics` and a valid `readVersion` chain.

3. Restore the table to the last known good version:

   ```sql
   RESTORE TABLE prod.events TO VERSION AS OF 4872;
   ```

4. Verify the table is readable:

   ```sql
   SELECT COUNT(*) FROM prod.events;
   DESCRIBE DETAIL prod.events;
   ```

5. Replay any transactions that occurred after version 4872 by re-running the producing jobs idempotently. If the upstream source supports replay (e.g., Kafka offsets, event logs), use it to reconstruct the missing data.

**Permanent fix:**

6. Set serializable isolation on the table to prevent future write races:

   ```sql
   ALTER TABLE prod.events SET TBLPROPERTIES (
     'delta.isolationLevel' = 'Serializable'
   );
   ```

7. Redesign the write pipeline so that concurrent jobs do not target overlapping partitions. Use a job orchestrator (Databricks Workflows with task dependencies) to serialize writes to the same table.

8. If concurrent writes are unavoidable, switch from `replaceWhere` to `MERGE INTO` with proper conflict resolution, which handles OCC retries at the Delta protocol level.

### Prevention

- **Enforce serializable isolation** on all tables with concurrent writers:

  ```sql
  ALTER TABLE <table> SET TBLPROPERTIES ('delta.isolationLevel' = 'Serializable');
  ```

- **Monitor log retention health.** Set up an alert on `delta.logRetentionDuration` to ensure log entries are retained long enough for recovery:

  ```sql
  SHOW TBLPROPERTIES prod.events ('delta.logRetentionDuration');
  -- Default is 30 days; ensure this is not set too low
  ```

- **Add a system table monitor** for concurrent write detection. Schedule the concurrent write detection query (from Detection Signal above) as a daily job that alerts when multiple writers are detected on the same table.

- **Use cluster policies** to prevent ad-hoc jobs from writing to production Delta tables without proper isolation settings.

- **Never use low-level `DataFrameWriter` with `replaceWhere`** for concurrent partition writes. Use `MERGE INTO` or Databricks-managed write patterns that handle conflict resolution internally.

### Runbook Reference

Link to `runbooks/delta-log-corruption-recovery.md` if available.

### Postmortem Notes

- `FSCK REPAIR TABLE` does not fix this issue. FSCK validates that data files referenced in the log exist on storage, but it does not repair log sequence gaps or malformed log entries. Running FSCK on a table with a corrupted log entry will either fail or report no issues.

- S3 achieved strong read-after-write consistency in December 2020, which reduces but does not eliminate this race condition. The issue can still occur if two writers read the same version before either commits, because the conflict is at the Delta protocol level, not the S3 consistency level.

- ADLS Gen2 uses Azure Blob Storage's strong consistency model, but Delta log corruption from concurrent writers has been observed in ADLS environments when writers are on different clusters with different Delta library versions.

- The `RESTORE` command creates a new version that points to the same data files as the target version. It does not delete any data files. This means any data written between the corrupt version and the restore will still exist on storage (and will be cleaned up by the next `VACUUM`).

- If the table uses Delta Sharing, downstream consumers may have cached the corrupted version. Notify consumers to refresh their table references after the restore.

- Databricks Runtime 13.3+ includes improved concurrent write conflict detection that reduces the window for this race condition, but does not eliminate it entirely when `replaceWhere` is used without serializable isolation.
