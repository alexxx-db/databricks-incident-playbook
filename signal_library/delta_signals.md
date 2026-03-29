# Delta Lake Signals

Signals for Delta Lake transaction log corruption, concurrent write conflicts, VACUUM collisions, checkpoint desync, write amplification, and schema evolution failures.

---

### Malformed JSON in Delta Log

**Log/Table/Metric:** Spark driver logs, `_delta_log/*.json`
**Pattern:** `JsonParseException.*_delta_log/\d+\.json`
**Meaning:** A transaction log entry contains invalid JSON. This typically results from a partial write to cloud storage (incomplete PUT) or storage-layer bit rot. The table is unreadable past this version.
**Next Step:** Identify the exact version number from the exception. Check whether the corresponding `.json` file in `_delta_log/` is zero-bytes or truncated using `dbutils.fs.head()`. Compare the file size against adjacent versions.
**Incident Classes:** DBX-001

---

### Missing Delta Log Entry in Sequence

**Log/Table/Metric:** Spark driver logs
**Pattern:** `DeltaErrors.*versions \[\d+, \d+\].*are not contiguous`
**Meaning:** A gap exists in the `_delta_log/` version sequence. A version file was deleted or never fully committed. This blocks all reads and writes to the table.
**Next Step:** List files in `_delta_log/` and identify the missing version number(s). Check cloud storage audit logs (CloudTrail, Azure Activity Log) for DELETE operations targeting `_delta_log/` within the last 24 hours.
**Incident Classes:** DBX-001

---

### ConcurrentAppendException on Write

**Log/Table/Metric:** Spark driver logs, job failure output
**Pattern:** `ConcurrentAppendException: Files were added.*by a concurrent update`
**Meaning:** Two writers attempted to append to the same partition or the same unpartitioned table simultaneously, and conflict resolution failed. Common in fan-out ETL patterns with overlapping partition scopes.
**Next Step:** Query `system.access.audit` for `delta.commit` events on the same table within a 60-second window. Identify the two job run IDs and check whether their partition predicates overlap.
**Incident Classes:** DBX-002

---

### HTTP 409 Conflict on Commit

**Log/Table/Metric:** Spark driver logs (cloud storage layer)
**Pattern:** `StorageException.*409.*The condition specified using HTTP conditional headers is not met`
**Meaning:** The optimistic concurrency control mechanism detected that the expected version file already exists in storage. Another writer won the commit race. This is the storage-layer manifestation of a Delta conflict before retry logic kicks in.
**Next Step:** Check whether the operation retried successfully (look for a subsequent `Commit successful` log within 30 seconds). If retries are exhausted, escalate as a concurrent write conflict.
**Incident Classes:** DBX-002

---

### FileNotFoundException After VACUUM

**Log/Table/Metric:** Spark executor logs, query failure output
**Pattern:** `FileNotFoundException.*\.parquet.*delta.*It was likely deleted by a concurrent VACUUM`
**Meaning:** A VACUUM operation removed Parquet data files that an active reader or time-travel query still references. The retention period was either set too low or a long-running query started before VACUUM but finished after.
**Next Step:** Check the VACUUM command history for the table (`DESCRIBE HISTORY <table>` filtered to `VACUUM` operations). Compare the retention period used against the longest-running query on that table from `system.query.history`.
**Incident Classes:** DBX-003

---

### VACUUM Retention Below Safety Threshold

**Log/Table/Metric:** Spark driver logs
**Pattern:** `IllegalArgumentException.*VACUUM.*retention period.*less than.*168 hours`
**Meaning:** Someone attempted or configured VACUUM with a retention period below the default 7-day safety threshold. If `spark.databricks.delta.retentionDurationCheck.enabled` is set to `false`, this check is bypassed silently, which is the more dangerous scenario.
**Next Step:** Search cluster Spark configuration for `retentionDurationCheck.enabled = false`. Check the table's `delta.deletedFileRetentionDuration` property via `SHOW TBLPROPERTIES`. If the check is disabled, treat any active long-running queries as at risk.
**Incident Classes:** DBX-003

---

### Checkpoint Version Lags Behind Current Version

**Log/Table/Metric:** `_delta_log/_last_checkpoint` file, Spark driver logs
**Pattern:** SQL: `(current_version - last_checkpoint_version) > 500`
**Meaning:** The `_last_checkpoint` file points to a version far behind the latest transaction. This forces readers to replay hundreds of JSON log files on every query, causing severe read latency. It may indicate checkpoint writing is failing silently.
**Next Step:** Read `_last_checkpoint` to get the recorded version. List `_delta_log/*.checkpoint.parquet` to find the actual latest checkpoint file. If the file exists but `_last_checkpoint` was not updated, the issue is a failed atomic rename on the checkpoint pointer.
**Incident Classes:** DBX-004

---

### Checkpoint File Size Anomaly

**Log/Table/Metric:** Cloud storage file listing, `_delta_log/*.checkpoint.parquet`
**Pattern:** Latest checkpoint file size < 50% of previous checkpoint file size
**Meaning:** A checkpoint file that is dramatically smaller than its predecessor may be truncated or corrupt. Readers that land on this checkpoint will have an incomplete view of table metadata, potentially skipping add/remove actions.
**Next Step:** Compare row counts between the suspect checkpoint and the prior one using `spark.read.parquet()` on each. If the row count is lower, the checkpoint is corrupt. Fall back to the previous checkpoint and replay JSON logs forward.
**Incident Classes:** DBX-004

---

### Small File Proliferation

**Log/Table/Metric:** `system.storage.files` or `DESCRIBE DETAIL <table>`
**Pattern:** SQL: `SELECT count(*) FROM system.storage.files WHERE path LIKE '%<table>%' AND size_bytes < 1048576 HAVING count(*) > 1000`
**Meaning:** More than 1,000 data files under 1 MB indicates severe write amplification. Each small file adds metadata overhead to the transaction log and degrades read performance due to excessive file-open operations. Typically caused by high-frequency streaming appends or over-partitioned writes.
**Next Step:** Check the write pattern: is this a streaming table with a short trigger interval? Run `OPTIMIZE` with `ZORDER` if applicable. Review whether the pipeline can batch writes into larger intervals or use `spark.databricks.delta.autoOptimize.optimizeWrite = true`.
**Incident Classes:** DBX-001, DBX-004

---

### Schema Evolution Rejection

**Log/Table/Metric:** Spark driver logs, job failure output
**Pattern:** `AnalysisException.*A schema mismatch detected when writing to the Delta table`
**Meaning:** A write operation attempted to add or modify columns without `mergeSchema` enabled. The write is rejected entirely. In pipelines, this manifests as a sudden job failure after an upstream schema change.
**Next Step:** Compare the DataFrame schema (`df.printSchema()`) against the target table schema (`DESCRIBE <table>`). Identify the specific column difference (new column, type change, or nullability change). Determine whether the pipeline should enable `mergeSchema` or whether the upstream change was unintentional.
**Incident Classes:** DBX-002

---

### Column Type Mismatch on Merge Schema

**Log/Table/Metric:** Spark driver logs
**Pattern:** `DeltaErrors.*Cannot cast .* to .* in column.*mergeSchema`
**Meaning:** Auto-merge was enabled but the incoming data has a column type that conflicts with the existing schema (e.g., `string` vs. `int`). Delta cannot widen this type safely. The write fails even with `mergeSchema = true`.
**Next Step:** Identify the column and the two conflicting types from the error. Trace the upstream source to determine when the type changed. If the target table type must change, use `ALTER TABLE ALTER COLUMN` to manually evolve the schema first, then retry the write.
**Incident Classes:** DBX-002

---

### Frequent Log Replay Without Caching

**Log/Table/Metric:** Spark driver logs, Delta metrics
**Pattern:** `delta.log.replay.*numFilesLoadedInReplay > 100` appearing on > 50% of queries
**Meaning:** Readers are replaying large numbers of transaction log files on every query because the Delta log cache is being evicted (driver memory pressure) or checkpoints are stale. This is a precursor to query timeouts on metadata-heavy tables.
**Next Step:** Check driver memory utilization. Verify `_last_checkpoint` is current (see Checkpoint Version Lag signal above). Consider running `FSCK REPAIR TABLE` if log integrity is suspect.
**Incident Classes:** DBX-004

---

### Transaction Log Size Exceeding Threshold

**Log/Table/Metric:** Cloud storage file listing, `_delta_log/`
**Pattern:** More than 10,000 uncommpacted JSON files in `_delta_log/` (i.e., version files beyond the latest checkpoint)
**Meaning:** The transaction log has accumulated a very large number of uncommitted JSON entries past the last checkpoint. Every read must process all of these. This typically means checkpoint creation has been failing or the table has an extremely high write frequency without compaction.
**Next Step:** Trigger a manual checkpoint by running a trivial write with `dataframe.write.mode("append")` on an empty DataFrame (this forces a checkpoint at the next interval). Monitor whether the checkpoint file is created. If not, investigate storage permissions on `_delta_log/`.
**Incident Classes:** DBX-001, DBX-004
