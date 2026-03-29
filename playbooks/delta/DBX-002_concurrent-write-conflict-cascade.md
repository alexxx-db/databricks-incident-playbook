## [DBX-002] Concurrent Write Conflict Cascade on Delta Table

**Class:** delta
**Severity:** P2
**Databricks Components:** Delta Lake, Spark
**Cloud:** Both
**Reproducible:** Yes

---

### Symptom

Multiple concurrent jobs writing to the same Delta table start failing with `ConcurrentAppendException` or `ConcurrentDeleteReadException`. The failures are not isolated to one job -- all writers experience them. Retry logic in the jobs causes the failure rate to increase over time rather than decrease, creating a feedback loop where the table becomes effectively unwritable.

Driver logs from affected jobs show a repeating pattern:

```
io.delta.exceptions.ConcurrentAppendException: Files were added to partition [event_date=2024-03-24]
by a concurrent update. Please try the operation again.
Conflicting commit: {"timestamp":1711296000123,"operation":"WRITE"}
Refer to https://docs.delta.io/latest/concurrency-control.html for more details.
```

Or the read-delete variant:

```
io.delta.exceptions.ConcurrentDeleteReadException: This transaction attempted to read one or more
files that were deleted by a concurrent update. Please try the operation again.
Conflicting commit: {"timestamp":1711296000456,"operation":"DELETE"}
```

Monitoring dashboards show a characteristic pattern: the job failure rate starts at ~20% and escalates to 80-100% within 15-30 minutes as retries compound the contention. The `DESCRIBE HISTORY` output shows a rapid succession of commits with many gaps (failed attempts that were rolled back):

```sql
DESCRIBE HISTORY prod.clickstream ORDER BY version DESC LIMIT 30;
```

```
version | timestamp           | operation | userName
--------|---------------------|-----------|------------------
10847   | 2024-03-24 14:32:01 | WRITE     | etl-service@corp
10846   | 2024-03-24 14:31:58 | WRITE     | stream-ingest@corp
10845   | 2024-03-24 14:31:55 | WRITE     | etl-service@corp
10844   | 2024-03-24 14:31:52 | WRITE     | batch-load@corp
10843   | 2024-03-24 14:31:48 | WRITE     | stream-ingest@corp
```

Commits are spaced 2-4 seconds apart, each one from a different writer, indicating a continuous churn of conflict-retry-succeed-conflict cycles.

### Initial Wrong Hypothesis

The engineer suspects one of the jobs has a bug causing it to hold a long-running transaction or lock. The natural response is to start killing individual jobs to find the "stuck" one -- the assumption being that if one writer is removed, the others will succeed.

This hypothesis is reasonable because in traditional database systems, write contention is typically caused by a single long-held lock. The engineer kills the largest or longest-running job and observes a brief improvement (fewer conflicts for 30-60 seconds) before the cascade resumes as the remaining writers fill the gap.

The hypothesis is wrong because no single writer is at fault. The problem is an emergent property of optimistic concurrency control (OCC) at scale: with N concurrent writers all targeting overlapping data, the probability of conflict per commit attempt is approximately `1 - 1/N`. Killing one writer reduces N temporarily, but the remaining writers still conflict with each other, and the killed job's retry logic brings it back.

### Investigation Path

1. **Identify all active writers.** Query the audit log to see who is writing to the table:

   ```sql
   SELECT
     user_identity.email AS writer,
     COUNT(*) AS write_attempts,
     COUNT_IF(response.status_code >= 409) AS conflict_count,
     ROUND(COUNT_IF(response.status_code >= 409) * 100.0 / COUNT(*), 1) AS conflict_rate_pct
   FROM system.access.audit
   WHERE action_name = 'deltaCommitInfo'
     AND request_params.table_name = 'prod.clickstream'
     AND event_time >= CURRENT_TIMESTAMP - INTERVAL 1 HOUR
   GROUP BY user_identity.email
   ORDER BY write_attempts DESC;
   ```

   Result shows 8 distinct writers with conflict rates between 60% and 85%.

2. **Check whether writers target overlapping partitions.** Examine the `operationParameters` in the table history:

   ```sql
   SELECT
     version,
     timestamp,
     userName,
     operation,
     operationParameters.predicate,
     operationParameters.partitionBy
   FROM (DESCRIBE HISTORY prod.clickstream)
   WHERE timestamp >= CURRENT_TIMESTAMP - INTERVAL 1 HOUR
   ORDER BY version DESC
   LIMIT 50;
   ```

   Multiple writers are targeting the same partition (`event_date = '2024-03-24'`) simultaneously.

3. **Measure the commit throughput vs. attempt rate.** This is the key signal that disproves the "stuck writer" hypothesis. The commit throughput is roughly constant (one commit every 2-3 seconds), but the attempt rate is 8-10x higher. Every failed attempt triggers a retry, which itself becomes a new conflicting attempt:

   ```sql
   SELECT
     window(event_time, '1 minute') AS minute_window,
     COUNT(*) AS total_attempts,
     COUNT_IF(response.status_code BETWEEN 200 AND 299) AS successful_commits,
     COUNT_IF(response.status_code >= 409) AS conflicts
   FROM system.access.audit
   WHERE action_name = 'deltaCommitInfo'
     AND request_params.table_name = 'prod.clickstream'
     AND event_time >= CURRENT_TIMESTAMP - INTERVAL 1 HOUR
   GROUP BY window(event_time, '1 minute')
   ORDER BY minute_window;
   ```

   The ratio of conflicts to successes increases over time, confirming the cascade.

4. **Confirm no single writer is the bottleneck.** Kill one writer and observe: the conflict rate drops momentarily, then returns to the same level within minutes as the remaining writers' retries fill the available commit slots. This confirms the emergent nature of the problem.

### Root Cause

Delta Lake uses optimistic concurrency control (OCC). When a writer begins a transaction, it reads the current table version, writes new data files, and then attempts to commit a new log entry. If another writer has committed a new version in the interim, the first writer's commit fails with a conflict exception. The writer must then re-read the table state, recompute the transaction, and retry.

With N concurrent writers all targeting overlapping partitions (or the same set of files), at most one writer can win each commit cycle. The other N-1 writers fail and retry. Each retry creates a new commit attempt that competes with the other retries and with new incoming writes. The result is a system where the conflict rate exceeds the resolution rate.

The math is straightforward: if the average commit time is T seconds and N writers are active, each writer succeeds on average once every N*T seconds. As N increases, the effective throughput per writer drops to near zero, while the total commit rate remains approximately 1/T. The retries are pure overhead that consumes cluster resources without producing successful commits.

This is not a bug in Delta Lake. OCC is designed for workloads where conflicts are rare. When conflicts become the common case, OCC degrades into a livelock-like pattern. The system is not deadlocked (commits do succeed, one at a time), but throughput is far below what is needed.

### Detection Signal

Look for a spike in `ConcurrentAppendException` or `ConcurrentDeleteReadException` in Spark driver logs. For proactive detection, query `system.access.audit` for conflict responses:

```sql
SELECT
  request_params.table_name,
  COUNT_IF(response.status_code >= 409) AS conflict_count,
  COUNT(*) AS total_attempts,
  ROUND(COUNT_IF(response.status_code >= 409) * 100.0 / COUNT(*), 1) AS conflict_rate_pct
FROM system.access.audit
WHERE action_name = 'deltaCommitInfo'
  AND event_date >= CURRENT_DATE - INTERVAL 1 DAY
GROUP BY request_params.table_name
HAVING COUNT_IF(response.status_code >= 409) > 10
ORDER BY conflict_count DESC;
```

A conflict rate above 30% on any table is an early warning. Above 60% indicates an active cascade.

### Correct Mitigation

**Immediate stabilization:**

1. Pause all writers except one. The goal is to drain the conflict queue and let the table reach a stable state:

   ```python
   # In Databricks Workflows, pause all jobs writing to the table
   # Keep only the highest-priority writer active
   # If using streaming, stop all but one streaming query
   ```

2. Wait for the single active writer to catch up. Monitor the table's commit rate:

   ```sql
   SELECT version, timestamp, operation, userName
   FROM (DESCRIBE HISTORY prod.clickstream)
   ORDER BY version DESC
   LIMIT 10;
   ```

   Commits should now succeed without conflicts.

3. Re-enable writers one at a time, with staggered start times (at least 30 seconds apart), monitoring the conflict rate after each addition.

**Permanent fix:**

4. Partition writers by key so they never target the same files. Assign each writer a non-overlapping set of partitions:

   ```python
   # Writer A handles event_date partitions for source='web'
   # Writer B handles event_date partitions for source='mobile'
   # Writer C handles event_date partitions for source='api'
   df.write.format("delta") \
     .mode("append") \
     .option("partitionOverwriteMode", "dynamic") \
     .partitionBy("event_date", "source") \
     .save("/path/to/clickstream")
   ```

5. For append-only workloads, enable optimized writes to reduce file-level conflicts:

   ```sql
   ALTER TABLE prod.clickstream SET TBLPROPERTIES (
     'delta.autoOptimize.optimizeWrite' = 'true'
   );
   ```

6. For workloads that must update overlapping data, serialize writes through a single orchestrated pipeline using Databricks Workflows with task dependencies, rather than independent concurrent jobs.

7. If high write concurrency is a hard requirement, consider splitting into a staging architecture: each writer appends to its own staging table, and a single merge job consolidates into the target table on a schedule:

   ```sql
   -- Each writer appends to its own staging table (no conflicts)
   -- A scheduled merge job runs every 5 minutes:
   MERGE INTO prod.clickstream AS target
   USING (
     SELECT * FROM prod.clickstream_staging_web
     UNION ALL
     SELECT * FROM prod.clickstream_staging_mobile
   ) AS source
   ON target.event_id = source.event_id
   WHEN NOT MATCHED THEN INSERT *;
   ```

### Prevention

- **Set a concurrency policy.** Document and enforce a maximum number of concurrent writers per table. For most Delta tables, the safe limit is 3-5 concurrent writers with non-overlapping targets. With overlapping targets, the safe limit is 1.

- **Use `partitionOverwriteMode = dynamic`** for overwrite workloads to minimize the partition overlap between writers.

- **Add a conflict rate monitor.** Schedule the detection signal query to run every 15 minutes and alert when the conflict rate exceeds 30% on any table.

- **Design pipelines with write serialization in mind.** Use Databricks Workflows task dependencies to ensure writes to the same table are serialized:

  ```yaml
  # In a DAB bundle, use depends_on to serialize writes
  tasks:
    - task_key: write_web_data
      ...
    - task_key: write_mobile_data
      depends_on:
        - task_key: write_web_data
      ...
  ```

- **Implement exponential backoff with jitter** in any custom retry logic. The default Delta retry does not include jitter, which means all failed writers retry at approximately the same time, recreating the conflict:

  ```python
  import time, random

  max_retries = 5
  for attempt in range(max_retries):
      try:
          df.write.format("delta").mode("append").save(path)
          break
      except Exception as e:
          if "ConcurrentAppendException" in str(e) and attempt < max_retries - 1:
              sleep_time = (2 ** attempt) + random.uniform(0, 1)
              time.sleep(sleep_time)
          else:
              raise
  ```

### Runbook Reference

Link to `runbooks/delta-concurrent-write-resolution.md` if available.

### Postmortem Notes

- The cascade is self-reinforcing. The longer you wait to intervene, the worse it gets. Each retry consumes cluster resources (CPU, memory, I/O) that could be used for productive work. In extreme cases, the retry overhead can cause executors to OOM or time out, adding a second failure mode on top of the conflicts.

- Killing jobs at random is counterproductive. It provides temporary relief but does not address the root cause, and the killed job's retry/restart logic brings it back. The correct response is to pause all writers systematically and re-introduce them in a controlled manner.

- `delta.autoOptimize.optimizeWrite` helps for append workloads because it coalesces small files into larger ones within a single commit, reducing the number of files that can conflict. It does not help for overwrite or merge workloads.

- Databricks Runtime 14.0+ improved OCC conflict resolution with better backoff strategies, but the fundamental limitation remains: OCC is not designed for high-contention workloads. If your access pattern requires more than 5 concurrent writers to the same table, redesign the data architecture.

- Streaming workloads are particularly susceptible because each micro-batch is a separate write transaction. Multiple streaming queries writing to the same table will cascade quickly. Use `foreachBatch` with explicit conflict handling or consolidate into a single streaming query with multiple sources via `union`.
