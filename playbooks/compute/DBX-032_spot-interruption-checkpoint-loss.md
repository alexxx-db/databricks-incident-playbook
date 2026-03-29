## [DBX-032] Spot Instance Interruption Causing Checkpoint Loss and Full Job Restart

**Class:** compute
**Severity:** P1
**Databricks Components:** Spark, Cloud Spot Instances
**Cloud:** AWS (spot) / Azure (low-priority)
**Reproducible:** Partially

---

### Symptom

A long-running Spark job (2+ hours) fails at approximately 90% completion. The error in the job output is vague:

```
org.apache.spark.SparkException: Job aborted due to stage failure: Task 147 in stage 12.0 failed 4 times, most recent failure:
Lost task 147.3 in stage 12.0 (TID 28491) (10.139.64.47 executor 14):
ExecutorLostFailure (executor 14 exited caused by one of the running tasks)
Reason: Slave lost
```

The Spark UI shows multiple executor lost events in rapid succession:

```
[2026-03-18T11:47:23Z] Executor 14 lost: Slave lost
[2026-03-18T11:47:23Z] Executor 17 lost: Slave lost
[2026-03-18T11:47:24Z] Executor 11 lost: Slave lost
[2026-03-18T11:47:24Z] Executor 19 lost: Slave lost
[2026-03-18T11:47:25Z] Executor 8 lost: Slave lost
```

Five executors are lost within a 2-second window -- consistent with a spot interruption batch, not individual executor failures. The engineer retries the job. It runs for another 2 hours and fails again at a similar completion percentage (~85-92%) with the same error pattern.

### Initial Wrong Hypothesis

The engineer suspects a transient cloud infrastructure issue. Losing multiple executors simultaneously looks like a network partition or availability zone failure. The AWS/Azure status page shows no incidents. The engineer assumes it is a rare event and retries, expecting the second run to succeed.

When the second run also fails after 2 hours, the engineer suspects an application-level issue: perhaps a memory leak causes executors to crash after processing a certain volume of data. They check executor logs for OOM errors -- there are none. Executor memory utilization was healthy before the loss.

Both hypotheses miss the actual issue: the executor losses are caused by spot instance reclamation, which is expected and recoverable under normal circumstances. The real problem is not the executor loss itself but the failure to recover from it -- specifically, the loss of shuffle data and cached RDD partitions that were stored exclusively on the terminated spot instances.

### Investigation Path

1. **Check executor termination reason.** In the Spark UI under the Executors tab, the "Removal Reason" column shows "Slave lost" for all 5 executors. This is the generic message for executors that disappear without a clean shutdown. On the cluster's event log:

   ```
   [2026-03-18T11:47:22Z] NODE_TERMINATED: Node i-0a3b5c7d9e1f2345 terminated.
     Reason: Instance was interrupted by AWS. Spot instance termination notice received.
   [2026-03-18T11:47:22Z] NODE_TERMINATED: Node i-0b4c6d8e0f2a3456 terminated.
     Reason: Instance was interrupted by AWS. Spot instance termination notice received.
   ```

   This confirms the executor losses were caused by spot interruptions, not application failures.

2. **Examine stage recomputation.** After the spot interruption, Spark attempts to recompute the lost tasks by fetching shuffle data. The driver logs show:

   ```
   [2026-03-18T11:47:26Z] WARN ShuffleBlockFetcherIterator: Failed to fetch shuffle block
     shuffle_3_147_0 from 10.139.64.47:7337. Retrying...
   [2026-03-18T11:47:28Z] ERROR ShuffleBlockFetcherIterator: Failed to fetch shuffle block
     shuffle_3_147_0 after 3 retries. Marking as unavailable.
   [2026-03-18T11:47:28Z] WARN DAGScheduler: Shuffle data for shuffle 3 is unavailable on
     executor 14. Resubmitting map stage 9 to regenerate shuffle output.
   [2026-03-18T11:47:29Z] WARN DAGScheduler: Shuffle data for shuffle 2 is unavailable on
     executor 17. Resubmitting map stage 6 to regenerate shuffle output.
   [2026-03-18T11:47:29Z] WARN DAGScheduler: Shuffle data for shuffle 1 is unavailable on
     executor 11. Resubmitting map stage 3 to regenerate shuffle output.
   ```

   Spark is trying to recompute shuffle stages from the beginning. But the parent RDD partitions for those stages were also cached on the lost executors.

3. **Trace the recomputation cascade.** The driver logs continue:

   ```
   [2026-03-18T11:47:30Z] INFO DAGScheduler: Resubmitting stage 3 (scan + filter on raw_events).
     0 of 400 shuffle map outputs available.
   [2026-03-18T11:47:31Z] INFO DAGScheduler: Resubmitting stage 6 (join enrichment).
     12 of 200 shuffle map outputs available.
   [2026-03-18T11:47:31Z] INFO DAGScheduler: Resubmitting stage 9 (aggregate metrics).
     0 of 150 shuffle map outputs available.
   ```

   Stage 3 has zero shuffle map outputs available because all its data was distributed across the 5 lost executors. This forces a full recomputation from the source data -- effectively restarting the job from scratch.

4. **Confirm the cluster is using spot instances.** Query the cluster configuration:

   ```sql
   SELECT
     cluster_id,
     cluster_name,
     driver_instance_pool_id,
     instance_pool_id,
     aws_attributes.availability AS worker_availability,
     aws_attributes.spot_bid_max_price
   FROM system.compute.clusters
   WHERE cluster_id = '<cluster_id>';
   ```

   The `worker_availability` field shows `SPOT` (AWS) or the equivalent low-priority flag (Azure). The driver is on-demand, but all workers are spot instances.

5. **Verify no external shuffle service is configured:**

   ```sql
   SELECT
     cluster_id,
     spark_conf
   FROM system.compute.clusters
   WHERE cluster_id = '<cluster_id>';
   ```

   The `spark_conf` does not include `spark.shuffle.service.enabled` or any external shuffle storage configuration. Shuffle data is stored only in executor local storage, which is lost when the spot instance is terminated.

### Root Cause

The cluster uses spot/preemptible instances for all worker nodes. A spot interruption killed 5 executors simultaneously, which is expected and normally handled by Spark's built-in fault tolerance. Spark can recompute lost tasks by re-executing the computation on surviving or new executors. However, this fault tolerance depends on the availability of upstream shuffle data.

When the 5 executors were terminated, all shuffle map outputs stored on their local disks were destroyed. Spark's DAGScheduler attempted to fetch those shuffle blocks, failed, and fell back to recomputing the parent stages. But the parent stages' shuffle outputs were also stored on the same set of lost executors (because Spark distributes shuffle data across all available executors). This created a cascade: recomputing stage 9 required stage 6's shuffle output, which required stage 3's shuffle output, which required re-reading the source data. The entire job effectively restarted from the beginning.

Without an external shuffle service or persistent shuffle storage, Spark's fault tolerance degrades severely when a significant fraction of executors are lost simultaneously. Losing 5 out of 20 executors (25%) is enough to make most shuffle partitions unavailable, triggering the full recomputation cascade. The 2-minute spot interruption notice is insufficient to migrate shuffle data to surviving executors, especially under heavy shuffle workloads.

### Detection Signal

Look for `ExecutorLostFailure` with `Reason: Slave lost` in the driver logs, followed by DAGScheduler stage resubmission messages indicating zero available shuffle outputs:

```
WARN DAGScheduler: Shuffle data for shuffle N is unavailable on executor X
INFO DAGScheduler: Resubmitting stage M. 0 of K shuffle map outputs available.
```

Proactively monitor for spot interruption frequency on long-running clusters:

```sql
SELECT
  cluster_id,
  COUNT(*) AS spot_interruptions,
  MIN(timestamp) AS first_interruption,
  MAX(timestamp) AS last_interruption
FROM system.compute.cluster_events
WHERE event_type = 'NODE_TERMINATED'
  AND details LIKE '%Spot instance termination%'
  AND timestamp >= CURRENT_DATE - INTERVAL 7 DAYS
GROUP BY cluster_id
HAVING COUNT(*) > 2
ORDER BY spot_interruptions DESC;
```

### Correct Mitigation

**Immediate stabilization:**

1. Kill the failing/retrying job to stop wasting compute on runs that will fail again.

2. Relaunch the job on a cluster with on-demand instances for the remaining run:

   ```json
   {
     "new_cluster": {
       "num_workers": 20,
       "node_type_id": "i3.xlarge",
       "aws_attributes": {
         "availability": "ON_DEMAND"
       }
     }
   }
   ```

3. If switching to fully on-demand is cost-prohibitive, use a mixed configuration with on-demand driver + a mix of on-demand and spot workers. Set the `first_on_demand` parameter to ensure a baseline of non-interruptible workers:

   ```json
   {
     "aws_attributes": {
       "availability": "SPOT_WITH_FALLBACK",
       "first_on_demand": 10,
       "spot_bid_max_price": -1
     }
   }
   ```

   This ensures at least 10 workers are on-demand, providing a stable base for shuffle data even if the remaining spot workers are reclaimed.

**Permanent fix:**

4. Enable reliable shuffle for long-running jobs. Configure the cluster to use external shuffle storage so shuffle data survives executor loss:

   ```
   spark.shuffle.service.enabled true
   spark.databricks.io.cache.enabled true
   ```

5. For critical multi-hour jobs, add intermediate checkpoints by writing key DataFrames to Delta at stage boundaries:

   ```python
   # After expensive join/transformation, checkpoint to Delta
   enriched_df.write.format("delta").mode("overwrite").saveAsTable("tmp.enriched_checkpoint")
   enriched_df = spark.table("tmp.enriched_checkpoint")
   ```

   This materializes the intermediate result so that a failure in a later stage does not require recomputation from the beginning. The checkpoint table can be dropped after the job completes.

6. For Structured Streaming jobs, ensure `checkpointLocation` is set to a reliable storage path (DBFS, S3, ADLS) -- not local executor storage.

7. Adopt a cluster configuration policy that limits spot instance usage for jobs exceeding a duration threshold:

   ```json
   {
     "aws_attributes.availability": {
       "type": "allowlist",
       "values": ["ON_DEMAND", "SPOT_WITH_FALLBACK"],
       "hidden": false
     },
     "aws_attributes.first_on_demand": {
       "type": "range",
       "minValue": 5,
       "defaultValue": 5
     }
   }
   ```

### Prevention

- **Classify jobs by duration and criticality.** Jobs under 30 minutes can safely use 100% spot instances because the retry cost is low. Jobs over 1 hour should use `SPOT_WITH_FALLBACK` with a meaningful `first_on_demand` value. Jobs over 2 hours or on critical paths should use on-demand workers.

- **Enable external shuffle service** by default on all clusters running batch ETL jobs longer than 30 minutes.

- **Add intermediate Delta checkpoints** to all jobs with more than 4 shuffle stages. This bounds the recomputation cost to the work since the last checkpoint, not the entire job.

- **Monitor spot interruption rates** by instance type and availability zone. Some instance types are reclaimed far more frequently than others. Use the system table query from Detection Signal to track trends and switch to more stable instance types when interruption rates increase.

- **Set `spark.task.maxFailures`** to a value higher than the default (4) for spot-heavy clusters:

  ```
  spark.task.maxFailures 8
  ```

  This gives Spark more retry attempts before aborting the stage, allowing time for replacement spot instances to come online.

### Runbook Reference

Link to `runbooks/spot-interruption-recovery.md` if available.

### Postmortem Notes

- The 2-minute spot termination notice from AWS (and Azure's equivalent) is theoretically enough time for Spark to decommission executors gracefully and migrate shuffle data. However, Databricks' default executor decommission behavior does not include shuffle data migration. The executors are terminated, and their shuffle data is simply lost. This is a known gap between Spark's theoretical fault tolerance and Databricks' practical implementation.

- Azure low-priority VMs provide no advance termination notice (unlike AWS spot's 2-minute warning). On Azure, the executor loss is instantaneous, making the shuffle data loss problem strictly worse.

- The `SPOT_WITH_FALLBACK` availability option on AWS does not guarantee a mix of spot and on-demand. If spot capacity is available at launch time, all workers may be provisioned as spot. The `first_on_demand` parameter is the only reliable way to guarantee on-demand workers.

- Databricks Runtime 14.0+ introduced improvements to shuffle data replication for spot-heavy clusters, but this feature must be explicitly enabled and adds storage overhead. Test the performance impact before enabling in production.

- If the job writes incrementally to a target Delta table (e.g., append mode), the partial writes from the failed run may need to be cleaned up before retrying. Check the target table for duplicate or partial data using the commit timestamp in `DESCRIBE HISTORY`.

- The cost of retrying a failed 2-hour job twice (6 hours total) on spot instances almost always exceeds the cost of running it once on on-demand instances. When evaluating spot savings, factor in the probability and cost of retry, not just the per-hour price difference.
