## [DBX-033] Driver OOM Causing Silent Job Hang via GC Death Spiral

**Class:** compute
**Severity:** P1
**Databricks Components:** Spark Driver, JVM
**Cloud:** Both
**Reproducible:** Yes

---

### Symptom

A Spark job stops making progress. The job status in the Workflows UI shows "RUNNING" but no tasks are executing. The Spark UI is either completely unresponsive (connection timeout) or loads extremely slowly (30+ seconds per page). When the Spark UI eventually loads, the Jobs tab shows the active job with 0 running tasks and 0 pending tasks. Executors are alive and idle -- their metrics show near-zero CPU utilization and full memory availability.

The cluster itself is healthy. SSH into the driver node confirms the JVM process is alive. The executors report no errors. There are no failed tasks, no error messages, no exceptions in the job output. The job simply hangs indefinitely and will never complete without intervention.

Driver logs (when accessible) show increasingly frequent GC activity:

```
[2026-03-22T14:31:12Z] GC(4847) Pause Full (G1 Humongous Allocation) 14.2G->13.8G(16.0G) 4.812s
[2026-03-22T14:31:19Z] GC(4848) Pause Full (G1 Humongous Allocation) 14.1G->13.9G(16.0G) 6.127s
[2026-03-22T14:31:28Z] GC(4849) Pause Full (G1 Humongous Allocation) 14.0G->13.9G(16.0G) 8.334s
[2026-03-22T14:31:41Z] GC(4850) Pause Full (G1 Humongous Allocation) 14.1G->14.0G(16.0G) 11.502s
[2026-03-22T14:31:57Z] GC(4851) Pause Full (G1 Humongous Allocation) 14.0G->14.0G(16.0G) 14.891s
```

Each Full GC pause is longer than the last (4.8s, 6.1s, 8.3s, 11.5s, 14.9s) and recovers less memory (freeing 400MB, then 200MB, then 100MB, then 100MB, then 0MB). The GC pauses now consume more wall-clock time than the application itself.

### Initial Wrong Hypothesis

The engineer suspects a deadlock in the application code or a stuck executor. The symptoms look like a hang: the job is running but no work is being done. The engineer checks executor logs -- they are clean and idle, waiting for task assignments from the driver. No executor has a stuck task or a thread dump showing contention.

A second hypothesis is a network partition between the driver and executors. The engineer checks network connectivity and finds it is fine -- executors can communicate with each other and with external services. The driver process is reachable on its ports, but responses are extremely slow.

Both hypotheses are wrong because the executors are functioning correctly. The problem is on the driver side: the Spark driver's JVM heap is exhausted, and the garbage collector has entered a death spiral where it consumes nearly all CPU time trying to free memory but cannot reclaim enough to make progress.

### Investigation Path

1. **Check the Spark UI responsiveness.** Attempt to load the Spark UI. If it takes >10 seconds to respond or returns a connection timeout, this is the first indicator of driver distress. A healthy driver serves the Spark UI in <1 second.

2. **Access driver GC metrics.** If the Ganglia or cluster metrics UI is available, check the driver JVM metrics:

   - Driver JVM heap utilization: look for sustained >90% usage
   - Driver GC time percentage: look for >50% of wall-clock time spent in GC

   If the metrics UI is also unresponsive (it runs on the driver), SSH into the driver node and inspect the JVM directly:

   ```bash
   # Find the Spark driver PID
   jps | grep SparkSubmit

   # Check GC activity
   jstat -gcutil <pid> 1000 10
   ```

   Output showing >90% in the `O` (Old generation) column and `GCT` (GC time) increasing rapidly confirms the GC death spiral.

3. **Check driver logs for GC warnings.** The driver stderr log (accessible via the cluster log delivery path or directly on the driver node) contains JVM GC log output:

   ```bash
   # On the driver node
   grep -i "GC\|gc overhead\|humongous" /databricks/driver/logs/stderr
   ```

   Look for:
   - `GC overhead limit exceeded` -- the JVM is about to give up
   - `Pause Full (G1 Humongous Allocation)` -- large objects are fragmenting the heap
   - Full GC pauses exceeding 5 seconds with minimal memory recovery

4. **Identify what is consuming driver memory.** Generate a heap dump (if the driver is still responsive enough):

   ```bash
   jmap -dump:live,format=b,file=/tmp/driver_heap.hprof <pid>
   ```

   Analyze with `jhat` or Eclipse MAT. Common culprits:

   - **`collect()` results:** A `df.collect()` call on a large DataFrame materializes all data on the driver. Even a 2GB collect on a 16GB driver heap can trigger OOM when combined with other driver-side allocations.
   - **Broadcast variables:** Large broadcast joins materialize the broadcast table on the driver before distributing to executors.
   - **Spark listener accumulation:** Custom Spark listeners or verbose event logging can accumulate millions of event objects on the driver heap over long-running jobs.
   - **Spark plan metadata:** Very complex query plans (deep nesting, many UDFs) consume driver memory for plan optimization and tracking.

5. **Query the system tables for the job's driver configuration:**

   ```sql
   SELECT
     cluster_id,
     driver_node_type_id,
     spark_conf
   FROM system.compute.clusters
   WHERE cluster_id = '<cluster_id>';
   ```

   Check whether the driver instance type has sufficient memory. A common anti-pattern is using the same instance type for driver and workers -- the driver often needs more memory than workers for jobs with complex plans or driver-side aggregation.

6. **Check for `collect()` calls in the job code.** Search the application code for patterns that bring data to the driver:

   ```python
   # These all materialize data on the driver:
   df.collect()
   df.toPandas()
   df.take(n)  # if n is large
   df.toLocalIterator()  # iterates but still buffers on driver
   spark.sql("SELECT * FROM large_table").collect()
   ```

   Also check for implicit driver-side operations:
   - `df.describe()` on wide tables
   - `df.distinct().count()` preceded by `df.cache()` where the cache is on the driver
   - Broadcasting a large DataFrame via `broadcast(df)` in a join

### Root Cause

The Spark driver has run out of JVM heap memory. Unlike executor OOM, which triggers a clean `ExecutorLostFailure` and automatic relaunch by the cluster manager, driver OOM manifests as a gradual degradation rather than a clean crash. The JVM's garbage collector (G1GC by default in Databricks Runtime) enters a death spiral: it detects that heap is nearly full, triggers Full GC pauses that stop all application threads, but each Full GC reclaims less and less memory because the majority of heap objects are still reachable (they are live data, not garbage).

As the GC pauses grow longer (from seconds to tens of seconds), the driver becomes unable to:
- Schedule new tasks on executors (the task scheduler thread is paused during GC)
- Respond to executor heartbeats (executors see the driver as unresponsive but do not disconnect because the TCP connection stays alive)
- Serve the Spark UI (the web server thread is paused during GC)

The job appears hung because the driver is spending >95% of wall-clock time in garbage collection. It is technically alive -- the JVM process has not crashed, the OS reports it as running, and executors maintain their connections. But no useful work is being done. The driver does not crash because the JVM's GC will continue attempting collection indefinitely as long as it can reclaim even a tiny amount of memory per cycle. The actual `OutOfMemoryError` is thrown only when GC overhead exceeds 98% and less than 2% of heap is freed -- a threshold that may take tens of minutes to reach, during which the job appears hung.

### Detection Signal

Look for driver JVM GC time exceeding 50% of wall-clock time, or driver heap utilization sustained above 90%. In the driver logs, the most reliable early warning is `GC overhead limit exceeded`:

```
java.lang.OutOfMemoryError: GC overhead limit exceeded
```

However, this message appears only at the very end of the death spiral. Earlier detection requires monitoring GC pause duration and frequency. Look for Full GC pauses exceeding 5 seconds in the driver stderr:

```
grep "Pause Full" /databricks/driver/logs/stderr | tail -20
```

Proactively, set up alerts on driver memory metrics. Query for jobs that have been running longer than expected with no task progress:

```sql
SELECT
  j.job_id,
  j.run_id,
  j.start_time,
  TIMESTAMPDIFF(MINUTE, j.start_time, CURRENT_TIMESTAMP()) AS running_minutes,
  t.total_completed_tasks,
  t.last_task_completion_time,
  TIMESTAMPDIFF(MINUTE, t.last_task_completion_time, CURRENT_TIMESTAMP()) AS minutes_since_last_task
FROM system.lakeflow.job_run_timeline j
LEFT JOIN (
  SELECT
    run_id,
    COUNT(*) AS total_completed_tasks,
    MAX(task_run_end_time) AS last_task_completion_time
  FROM system.lakeflow.job_task_run_timeline
  WHERE result_state = 'SUCCESS'
  GROUP BY run_id
) t ON j.run_id = t.run_id
WHERE j.result_state IS NULL  -- still running
  AND TIMESTAMPDIFF(MINUTE, t.last_task_completion_time, CURRENT_TIMESTAMP()) > 15
ORDER BY minutes_since_last_task DESC;
```

A job that has been RUNNING for more than 15 minutes with no task completions is likely experiencing a driver-side hang.

### Correct Mitigation

**Immediate stabilization:**

1. Kill the hung job. The Spark UI may be unresponsive, so use the Jobs API or CLI:

   ```bash
   databricks jobs cancel-run --run-id <run_id>
   ```

   If the cancel does not take effect within 60 seconds (because the driver is too unresponsive to process the cancellation), terminate the cluster directly:

   ```bash
   databricks clusters delete --cluster-id <cluster_id>
   ```

2. Restart the job with a larger driver instance type. Double the driver memory as a first step:

   ```json
   {
     "driver_node_type_id": "i3.2xlarge",
     "node_type_id": "i3.xlarge"
   }
   ```

   Or if using instance pools, switch to a pool with a larger instance type for the driver.

3. If the job must be restarted immediately before the root cause is identified, add a GC overhead safety valve to the Spark configuration:

   ```
   spark.driver.extraJavaOptions -XX:+UseG1GC -XX:MaxGCPauseMillis=500 -XX:GCTimeRatio=4
   ```

   This tells G1GC to target shorter GC pauses and abort earlier if GC becomes unproductive. It will cause the driver to crash with `OutOfMemoryError` sooner rather than hanging, which is preferable because the crash triggers a clean failure and can be caught by job retry policies.

**Permanent fix:**

4. Profile the driver memory usage to identify the culprit. Add GC logging to the cluster's Spark configuration:

   ```
   spark.driver.extraJavaOptions -Xlog:gc*:file=/tmp/driver_gc.log:time,uptime,level,tags
   ```

   Run the job and analyze the GC log to determine which phase of the job causes the heap to fill.

5. Eliminate `collect()` calls on large DataFrames. Replace them with write-to-Delta patterns:

   ```python
   # Instead of:
   results = df.collect()
   process_on_driver(results)

   # Do:
   df.write.format("delta").mode("overwrite").saveAsTable("tmp.results_for_processing")
   # Process in a subsequent Spark stage, not on the driver
   ```

6. Set `spark.driver.maxResultSize` to prevent accidental large collects:

   ```
   spark.driver.maxResultSize 4g
   ```

   This causes `collect()` calls that would return more than 4GB to fail immediately with a clear error, rather than silently filling the driver heap.

7. Reduce broadcast join thresholds if large broadcasts are the cause:

   ```
   spark.sql.autoBroadcastJoinThreshold 50m
   ```

   The default is 10MB, but if a table is estimated as small by the optimizer but is actually large after filtering, the broadcast may unexpectedly consume driver memory. Lowering this threshold forces Spark to use sort-merge joins instead.

8. For jobs with many stages or long runtimes, disable verbose Spark listener event logging to reduce driver heap accumulation:

   ```
   spark.eventLog.logStageExecutorMetrics false
   spark.sql.streaming.metricsEnabled false
   ```

### Prevention

- **Use a larger driver instance type than the worker type** by default for all production jobs. A 2:1 memory ratio (driver:worker) is a reasonable starting point for ETL workloads.

- **Enforce `spark.driver.maxResultSize` via cluster policy:**

  ```json
  {
    "spark_conf.spark.driver.maxResultSize": {
      "type": "fixed",
      "value": "4g"
    }
  }
  ```

- **Ban `collect()` on production DataFrames** through code review standards. Use `display()` (which limits rows) for debugging, and write-to-Delta for inter-stage data passing.

- **Monitor driver heap utilization** with an alert on the cluster metrics. Set a threshold at 80% sustained over 5 minutes to catch the death spiral early:

  ```sql
  -- Detect jobs that are running but not making progress
  -- Schedule this query every 10 minutes as an alerting job
  SELECT
    j.job_id,
    j.run_id,
    j.start_time,
    TIMESTAMPDIFF(MINUTE, j.start_time, CURRENT_TIMESTAMP()) AS running_minutes
  FROM system.lakeflow.job_run_timeline j
  WHERE j.result_state IS NULL
    AND TIMESTAMPDIFF(MINUTE, j.start_time, CURRENT_TIMESTAMP()) >
        2 * (
          SELECT AVG(TIMESTAMPDIFF(MINUTE, start_time, end_time))
          FROM system.lakeflow.job_run_timeline
          WHERE job_id = j.job_id
            AND result_state = 'SUCCESS'
            AND start_time >= CURRENT_DATE - INTERVAL 7 DAYS
        )
  ORDER BY running_minutes DESC;
  ```

  This query finds jobs that have been running more than 2x their average successful duration -- a strong signal for a hung job.

- **Set job-level timeout** on all production jobs to ensure hung jobs are eventually killed:

  ```json
  {
    "timeout_seconds": 7200
  }
  ```

### Runbook Reference

Link to `runbooks/driver-oom-investigation.md` if available.

### Postmortem Notes

- The most insidious aspect of driver OOM is that the job does not fail. Standard alerting that monitors for job failures (result_state = 'FAILED') will not catch this. You need duration-based alerting that detects jobs running longer than expected.

- `spark.driver.maxResultSize` defaults to 1GB in open-source Spark, but Databricks Runtime may use a higher default or no limit depending on the version. Always set this explicitly in production cluster configurations.

- A common trigger for driver OOM in Databricks notebooks is running `display(df)` on a very large DataFrame. While `display()` limits the rows shown in the notebook UI, the underlying implementation may buffer significant data on the driver. Use `display(df.limit(1000))` explicitly.

- The GC death spiral can last for 30-60 minutes before the JVM finally throws `OutOfMemoryError`. During this time, the job is consuming cluster resources (all executors are idle but allocated) and blocking downstream dependencies. The total cost of a driver OOM incident includes not just the hung job but all the downstream jobs waiting on it.

- On Databricks Runtime 13.3+, the driver process is monitored by a watchdog that can detect unresponsive drivers and terminate them after a configurable timeout. However, this watchdog checks for heartbeat responses, and a GC-paused driver may still send heartbeats between GC cycles (especially early in the spiral), causing the watchdog to not intervene until the situation is severe.

- If you suspect driver OOM but cannot access driver logs (because the Spark UI is unresponsive), check the cluster's log delivery destination (S3/ADLS/DBFS). Driver stderr logs are written asynchronously and may have recent GC output even when the driver is hung. Look for the log at: `<log_delivery_path>/<cluster_id>/driver/stderr`.

- Thread dumps via `jstack` can help distinguish a GC death spiral from a true deadlock. In a GC spiral, most threads will be in `RUNNABLE` or `WAITING` states with the GC threads dominating CPU. In a true deadlock, you will see threads in `BLOCKED` state waiting on specific monitors.
