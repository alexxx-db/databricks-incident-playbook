## [DBX-031] Autoscale Thrashing Under Uneven Parallelism

**Class:** compute
**Severity:** P3
**Databricks Components:** Spark, Cluster Autoscaler
**Cloud:** Both
**Reproducible:** Yes

---

### Symptom

A cluster configured with autoscaling (min 2, max 20 workers) resizes constantly during a Spark job. The Ganglia or cluster metrics UI shows a sawtooth pattern: workers scale from 2 to 14-18, then back down to 2-4, then up again, cycling every 2-5 minutes. The job takes longer to complete than it does on a fixed-size cluster with 10 workers. Cost is higher than expected because of the churn.

Cluster event log shows rapid resize activity:

```
[2026-03-20T09:12:03Z] AUTOSCALING: Resizing cluster from 4 to 16 workers. Reason: 847 pending tasks, 0 idle executors.
[2026-03-20T09:13:48Z] AUTOSCALING: 12 new workers registered. Cluster now has 16 workers.
[2026-03-20T09:14:22Z] AUTOSCALING: Resizing cluster from 16 to 3 workers. Reason: 0 pending tasks, 13 idle executors.
[2026-03-20T09:15:01Z] AUTOSCALING: 13 workers decommissioned. Cluster now has 3 workers.
[2026-03-20T09:15:47Z] AUTOSCALING: Resizing cluster from 3 to 18 workers. Reason: 1204 pending tasks, 0 idle executors.
[2026-03-20T09:17:34Z] AUTOSCALING: 15 new workers registered. Cluster now has 18 workers.
[2026-03-20T09:18:02Z] AUTOSCALING: Resizing cluster from 18 to 2 workers. Reason: 0 pending tasks, 16 idle executors.
```

The cluster event log shows 23 resize events in a 30-minute window. Each scale-up takes 90-120 seconds for new nodes to join the cluster and register their executors. By the time they are available, the workload phase that needed them has already completed.

### Initial Wrong Hypothesis

The engineer suspects the autoscale min/max range is too wide, giving the autoscaler too much room to oscillate. They narrow the range from 2-20 to 8-14, expecting the cluster to stay more stable. The thrashing continues -- the cluster now oscillates between 8 and 14 instead of 2 and 20. Narrowing the range did not address the root cause; it only reduced the amplitude of the oscillation.

A second hypothesis is that there is a bug in the autoscaler or a configuration drift. The engineer checks the cluster policy and confirms the autoscale settings are correct. They also verify the Databricks Runtime version is current. Nothing is misconfigured.

Both hypotheses are wrong because the autoscaler is working exactly as designed. The problem is that the workload's parallelism profile is incompatible with autoscaling's feedback loop.

### Investigation Path

1. **Examine the Spark UI stages.** Open the Spark UI for the running job and observe the stage progression:

   - Stage 1 (scan + filter): 1200 tasks, all parallel. Duration: 45 seconds with 16 executors.
   - Stage 2 (shuffle/repartition): 200 tasks, brief barrier. Duration: 10 seconds.
   - Stage 3 (aggregate): 8 tasks, narrow parallelism. Duration: 30 seconds.
   - Stage 4 (scan + join): 1400 tasks, all parallel. Duration: 55 seconds with 18 executors.
   - Stage 5 (final aggregate + write): 4 tasks. Duration: 15 seconds.

   The pattern is clear: wide-narrow-wide-narrow. Each wide stage triggers scale-up, each narrow stage triggers scale-down.

2. **Query the cluster resize events from system tables:**

   ```sql
   SELECT
     cluster_id,
     change_time,
     event_type,
     current_num_workers,
     target_num_workers,
     reason
   FROM system.compute.cluster_events
   WHERE cluster_id = '<cluster_id>'
     AND change_time >= '2026-03-20T09:00:00'
     AND event_type IN ('AUTOSCALING_UP', 'AUTOSCALING_DOWN')
   ORDER BY change_time;
   ```

   This confirms >5 resize events in a 30-minute window. The `reason` field shows alternating "pending tasks" (scale-up) and "idle executors" (scale-down).

3. **Calculate the waste from late-arriving nodes.** Check how long each set of new workers was active before being decommissioned:

   ```sql
   WITH scale_events AS (
     SELECT
       change_time,
       event_type,
       target_num_workers,
       LEAD(change_time) OVER (ORDER BY change_time) AS next_event_time,
       LEAD(event_type) OVER (ORDER BY change_time) AS next_event_type
     FROM system.compute.cluster_events
     WHERE cluster_id = '<cluster_id>'
       AND change_time >= '2026-03-20T09:00:00'
       AND event_type IN ('AUTOSCALING_UP', 'AUTOSCALING_DOWN')
   )
   SELECT
     change_time AS scale_up_time,
     next_event_time AS scale_down_time,
     TIMESTAMPDIFF(SECOND, change_time, next_event_time) AS active_duration_seconds,
     target_num_workers
   FROM scale_events
   WHERE event_type = 'AUTOSCALING_UP'
     AND next_event_type = 'AUTOSCALING_DOWN';
   ```

   Results show workers surviving only 90-150 seconds per cycle. Subtracting 90 seconds for node registration, each set of new workers does useful work for 0-60 seconds before being terminated. This is the signal that disproves the "misconfigured range" hypothesis -- the autoscaler is responding correctly to the signal, but the signal itself oscillates faster than the autoscaler can act.

4. **Compare with a fixed-size run.** Run the same job on a fixed cluster with 10 workers. Total runtime: 8 minutes. On the autoscaling cluster: 14 minutes. The fixed cluster is faster because it does not lose time to node registration and decommissioning, and shuffle data is not lost when executors are removed.

### Root Cause

Autoscale decisions in Databricks are based on two signals: pending task queue depth (triggers scale-up) and executor CPU utilization / idle time (triggers scale-down). The autoscaler evaluates these signals on a short feedback loop (every 10-30 seconds). When a workload has uneven parallelism -- a common pattern in Spark jobs with shuffle-heavy stages followed by narrow aggregations -- the pending tasks spike during the parallel phase (triggering scale-up) and drop to near-zero during the narrow phase (triggering scale-down).

Each scale-up takes 1-2 minutes for new cloud instances to launch, bootstrap the Databricks agent, register with the Spark driver, and become available as executors. By the time the new workers are ready, the wide parallel stage has completed and the job is in a narrow stage. The autoscaler immediately sees idle executors and begins scale-down. The new nodes are terminated before they do meaningful work.

The thrashing has two compounding effects. First, the repeated node registration and decommissioning introduces overhead that slows the job. Second, when executors are removed during scale-down, any shuffle data cached on those executors is lost. If a subsequent wide stage needs to read that shuffle output (which is common in multi-stage Spark jobs), the shuffle blocks must be recomputed, adding further latency.

This behavior is not a bug. The autoscaler is optimized for long-running interactive workloads (like notebooks) where parallelism is relatively stable over minutes. It is poorly suited for batch ETL jobs with rapid phase transitions between wide and narrow parallelism.

### Detection Signal

Look for clusters with more than 5 resize events in a 30-minute window in `system.compute.cluster_events`:

```sql
SELECT
  cluster_id,
  date_trunc('hour', change_time) AS event_hour,
  COUNT(*) AS resize_events,
  COUNT(CASE WHEN event_type = 'AUTOSCALING_UP' THEN 1 END) AS scale_ups,
  COUNT(CASE WHEN event_type = 'AUTOSCALING_DOWN' THEN 1 END) AS scale_downs
FROM system.compute.cluster_events
WHERE event_type IN ('AUTOSCALING_UP', 'AUTOSCALING_DOWN')
  AND change_time >= CURRENT_DATE - INTERVAL 7 DAYS
GROUP BY cluster_id, date_trunc('hour', change_time)
HAVING COUNT(*) > 5
ORDER BY resize_events DESC;
```

A healthy autoscaling cluster typically has 1-3 resize events per hour. More than 5 indicates thrashing.

### Correct Mitigation

**Immediate stabilization:**

1. Switch the affected job to a fixed-size cluster. Set the worker count to the average of the autoscale min and max (or slightly above, to handle the wide stages):

   ```json
   {
     "num_workers": 10,
     "autoscale": null
   }
   ```

2. If the job is currently running and thrashing, manually set the cluster to a fixed size via the Clusters API to stop the oscillation:

   ```bash
   databricks clusters edit --json '{
     "cluster_id": "<cluster_id>",
     "autoscale": null,
     "num_workers": 12
   }'
   ```

   Note: this requires a cluster restart for classic compute. For running jobs, it may be faster to let the current run complete and fix the configuration for the next run.

**Permanent fix:**

3. Tune the autoscale cooldown to prevent rapid scale-down. Add the following Spark configuration to the cluster:

   ```
   spark.databricks.autoscaling.minWorkerScaleDownDelay 300s
   ```

   This adds a 5-minute cooldown before the autoscaler removes workers after they become idle, giving the next wide stage time to arrive before workers are terminated.

4. Lower the scale-down aggressiveness by adjusting the CPU utilization target:

   ```
   spark.databricks.autoscaling.maxCPUUtilTarget 0.5
   ```

   This tells the autoscaler to tolerate lower utilization before triggering scale-down, reducing the sensitivity to brief idle periods between stages.

5. For jobs with predictable parallelism profiles, use a fixed-size cluster sized for the widest stage. This eliminates autoscale overhead entirely and is often cheaper when the job duration is under 30 minutes.

6. Consider restructuring the job to reduce parallelism swings. Repartition the narrow stages to maintain more parallelism, or break the job into separate tasks that each have consistent parallelism.

### Prevention

- **Default to fixed-size clusters for batch ETL jobs.** Reserve autoscaling for interactive/notebook workloads where the parallelism is user-driven and unpredictable.

- **Enforce autoscale cooldown via cluster policies:**

  ```json
  {
    "spark_conf.spark.databricks.autoscaling.minWorkerScaleDownDelay": {
      "type": "fixed",
      "value": "300s"
    }
  }
  ```

- **Monitor autoscale efficiency** with a weekly scheduled query that identifies thrashing clusters:

  ```sql
  SELECT
    cluster_id,
    COUNT(*) AS weekly_resize_events,
    AVG(CASE WHEN event_type = 'AUTOSCALING_UP'
      THEN TIMESTAMPDIFF(SECOND, change_time,
        LEAD(change_time) OVER (PARTITION BY cluster_id ORDER BY change_time))
      END) AS avg_scale_up_duration_seconds
  FROM system.compute.cluster_events
  WHERE event_type IN ('AUTOSCALING_UP', 'AUTOSCALING_DOWN')
    AND change_time >= CURRENT_DATE - INTERVAL 7 DAYS
  GROUP BY cluster_id
  HAVING COUNT(*) > 20
  ORDER BY weekly_resize_events DESC;
  ```

- **Right-size before autoscaling.** If a job's resource needs are predictable (most batch ETL is), profile it once on a fixed cluster, identify the optimal worker count, and use that as a fixed size. Autoscaling should be a tool of last resort for batch workloads, not the default.

### Runbook Reference

Link to `runbooks/cluster-autoscale-tuning.md` if available.

### Postmortem Notes

- The `minWorkerScaleDownDelay` setting is not exposed in the Clusters UI. It must be set as a Spark configuration key. Engineers who rely solely on the UI will never discover this tuning option.

- Databricks Enhanced Autoscaling (available on newer runtimes) improves the heuristics by considering stage boundaries and pending shuffle dependencies, but it does not fully solve the problem for workloads with extreme parallelism swings. Test before relying on it.

- When executors are decommissioned during scale-down, shuffle data on those executors may be lost. This forces shuffle recomputation in subsequent stages, which can cascade into a much longer job runtime than the autoscale overhead alone would suggest. If you see stage retries in the Spark UI coinciding with scale-down events, this is the cause.

- The cost impact of thrashing is not intuitive. A cluster that scales from 2 to 20 and back every 3 minutes may cost more than a fixed 20-worker cluster, because each scale-up incurs cloud provider minimum billing (e.g., 1-minute minimum on AWS, per-second on Azure) plus the wasted time from nodes that arrive too late to do useful work.

- Spot/preemptible instances interact poorly with autoscale thrashing. If the scale-up request uses spot instances and spot capacity is temporarily unavailable, the scale-up may take 3-5 minutes instead of 1-2 minutes, making the thrashing even worse because nodes arrive after the stage that needed them has completed.
