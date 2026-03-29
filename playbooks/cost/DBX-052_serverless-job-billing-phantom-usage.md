## [DBX-052] Serverless Job Billing Phantom Usage from Container Lifecycle Minimums

**Class:** cost
**Severity:** P3
**Databricks Components:** Serverless Compute, Billing, Jobs
**Cloud:** Both
**Reproducible:** Yes

---

### Symptom

Serverless job billing shows significant DBU consumption for a job that runs for only 30 seconds. The job is a lightweight ETL task -- reading a small table, applying a filter, and writing the result. Billing shows 10-20x the expected DBU usage. This happens consistently on every run, not as a one-time spike.

The team notices the anomaly during a cost review:

```
Job: daily_customer_sync (job_id: 7284619)
Average runtime: 28 seconds
Expected DBUs per run: ~0.5 DBU (based on cluster size and runtime)
Actual billed DBUs per run: 8.3 DBU
Runs per day: 10 tasks x 1 run = 10 task executions
Daily cost: 83 DBUs (~$41.50/day, ~$1,245/month)
Expected daily cost: 5 DBUs (~$2.50/day)
```

The 16x multiplier is consistent across all runs. Switching to a different job or notebook does not change the ratio. The over-billing appears specific to short-lived serverless tasks.

### Initial Wrong Hypothesis

The engineer suspects a billing system error or a delayed charge from a previous run. The billed DBUs seem disproportionate to the actual work performed, so the engineer assumes the billing pipeline is attributing usage from another job or from a previous run to the current one. A support ticket is opened asking Databricks to investigate the billing discrepancy.

This hypothesis is reasonable because billing system attribution errors do occur occasionally, and a 16x discrepancy is large enough to seem like a bug rather than expected behavior.

The hypothesis is wrong because the billing is accurate -- it reflects the actual container lifecycle, not just the task execution time. Serverless compute containers are billed from allocation through release, which includes a minimum billing period that exceeds the actual task runtime.

### Investigation Path

1. **Verify the job runtime.** Check the actual task execution times:

   ```sql
   SELECT
     job_id,
     run_id,
     task_key,
     start_time,
     end_time,
     TIMESTAMPDIFF(SECOND, start_time, end_time) AS runtime_seconds
   FROM system.lakeflow.job_task_run_timeline
   WHERE job_id = 7284619
     AND start_time >= CURRENT_DATE - 7
   ORDER BY start_time DESC;
   ```

   ```
   job_id   | run_id  | task_key       | runtime_seconds
   7284619  | 982741  | sync_accounts  | 24
   7284619  | 982741  | sync_contacts  | 31
   7284619  | 982741  | sync_orders    | 19
   7284619  | 982741  | sync_products  | 27
   7284619  | 982741  | sync_inventory | 22
   ...
   ```

   All 10 tasks complete in under 35 seconds. Total wall-clock time for all tasks (running sequentially) is approximately 4.5 minutes.

2. **Correlate with billing data.** Join task runtime against billing:

   ```sql
   SELECT
     j.job_id,
     j.run_id,
     j.task_key,
     TIMESTAMPDIFF(SECOND, j.start_time, j.end_time) AS runtime_seconds,
     u.usage_quantity AS billed_dbus
   FROM system.lakeflow.job_task_run_timeline j
   JOIN system.billing.usage u
     ON u.usage_metadata.job_id = j.job_id
     AND u.usage_metadata.job_run_id = j.run_id
   WHERE j.start_time >= CURRENT_DATE - 7
     AND u.sku_name LIKE '%SERVERLESS%'
     AND TIMESTAMPDIFF(SECOND, j.start_time, j.end_time) < 60
   ORDER BY u.usage_quantity DESC;
   ```

   Each 25-second task is billed approximately 0.83 DBUs. If the task ran for the full billing minimum (say, 5 minutes), the expected DBU cost at the same rate would be approximately 0.83 DBUs -- meaning the minimum billing floor is the dominant cost, not the compute consumed.

3. **Identify the billing pattern.** The key observation: each task incurs the same approximate DBU charge regardless of whether it runs for 19 seconds or 31 seconds. This confirms a minimum billing floor per container allocation.

   ```sql
   SELECT
     TIMESTAMPDIFF(SECOND, j.start_time, j.end_time) AS runtime_seconds,
     ROUND(AVG(u.usage_quantity), 3) AS avg_billed_dbus,
     COUNT(*) AS sample_count
   FROM system.lakeflow.job_task_run_timeline j
   JOIN system.billing.usage u
     ON u.usage_metadata.job_id = j.job_id
     AND u.usage_metadata.job_run_id = j.run_id
   WHERE j.job_id = 7284619
     AND j.start_time >= CURRENT_DATE - 30
     AND u.sku_name LIKE '%SERVERLESS%'
   GROUP BY 1
   ORDER BY 1;
   ```

   ```
   runtime_seconds | avg_billed_dbus | sample_count
   19              | 0.827           | 28
   22              | 0.831           | 31
   24              | 0.829           | 30
   27              | 0.833           | 29
   31              | 0.835           | 27
   ```

   All tasks converge on ~0.83 DBUs regardless of runtime. This is the billing floor in action.

4. **Examine job task structure.** The job has 10 tasks configured as sequential dependencies (each depends on the previous). This means each task allocates a new serverless container, hits the billing floor, and releases it before the next task starts.

   ```bash
   databricks jobs get --job-id 7284619 --output json | \
     jq '.settings.tasks[] | {task_key, depends_on}'
   ```

   ```json
   {"task_key": "sync_accounts", "depends_on": []}
   {"task_key": "sync_contacts", "depends_on": [{"task_key": "sync_accounts"}]}
   {"task_key": "sync_orders", "depends_on": [{"task_key": "sync_contacts"}]}
   {"task_key": "sync_products", "depends_on": [{"task_key": "sync_orders"}]}
   {"task_key": "sync_inventory", "depends_on": [{"task_key": "sync_products"}]}
   ...
   ```

   Every task is chained sequentially. Each sequential task hits the billing floor independently: 10 tasks x 0.83 DBU floor = 8.3 DBUs per run, instead of the ~0.5 DBUs the actual compute would consume.

### Root Cause

Serverless compute billing includes the full container lifecycle, not just task execution time. When a serverless job starts a task, it allocates containers that remain reserved for a minimum billing period (typically on the order of minutes, depending on SKU and region), even if the task completes in seconds.

The `daily_customer_sync` job has 10 tasks configured as a strict sequential chain. Each task runs for approximately 25 seconds, but each task independently allocates a serverless container and incurs the minimum billing floor. Because the tasks are sequential (not parallel), each allocation is a distinct billing event. The total billed cost is:

```
10 tasks x minimum_billing_floor = 10 x 0.83 DBU = 8.3 DBUs
```

If the tasks had been consolidated into a single task (or run in parallel sharing the same container pool), the billing would reflect the actual compute time plus a single minimum billing period, resulting in approximately 0.5-1.0 DBU total.

This is not a bug -- it is the expected billing model for serverless compute. However, it is counterintuitive because the billing is dominated by the container lifecycle minimum, not the actual work performed. The documentation describes the minimum billing period but does not call out the interaction with sequential task dependencies as a cost multiplier.

### Detection Signal

Look for serverless jobs where the task runtime is a small fraction of the billed amount, indicating that the billing floor dominates:

```sql
SELECT
  j.job_id,
  j.run_id,
  j.task_key,
  TIMESTAMPDIFF(SECOND, j.start_time, j.end_time) AS runtime_seconds,
  u.usage_quantity AS billed_dbus
FROM system.lakeflow.job_task_run_timeline j
JOIN system.billing.usage u
  ON u.usage_metadata.job_id = j.job_id
  AND u.usage_metadata.job_run_id = j.run_id
WHERE j.start_time >= CURRENT_DATE - 7
  AND u.sku_name LIKE '%SERVERLESS%'
  AND TIMESTAMPDIFF(SECOND, j.start_time, j.end_time) < 60
ORDER BY u.usage_quantity DESC;
```

Additionally, identify jobs with many short sequential tasks (the worst-case pattern):

```sql
SELECT
  job_id,
  run_id,
  COUNT(*) AS task_count,
  AVG(TIMESTAMPDIFF(SECOND, start_time, end_time)) AS avg_runtime_seconds,
  MAX(TIMESTAMPDIFF(SECOND, start_time, end_time)) AS max_runtime_seconds
FROM system.lakeflow.job_task_run_timeline
WHERE start_time >= CURRENT_DATE - 7
GROUP BY job_id, run_id
HAVING task_count > 5
  AND avg_runtime_seconds < 60
ORDER BY task_count DESC;
```

### Correct Mitigation

**Immediate stabilization:**

1. Restructure the job to run tasks in parallel where data dependencies allow. For the `daily_customer_sync` job, `sync_accounts`, `sync_contacts`, `sync_orders`, `sync_products`, and `sync_inventory` are independent data sources that can sync concurrently:

   ```bash
   databricks jobs update --job-id 7284619 --json '{
     "settings": {
       "tasks": [
         {"task_key": "sync_accounts", "depends_on": []},
         {"task_key": "sync_contacts", "depends_on": []},
         {"task_key": "sync_orders", "depends_on": []},
         {"task_key": "sync_products", "depends_on": []},
         {"task_key": "sync_inventory", "depends_on": []},
         ...
       ]
     }
   }'
   ```

   Parallel tasks share the same container pool allocation, reducing the number of independent billing floor events.

2. For tasks that genuinely must be sequential and are very short-lived, consolidate them into a single task. Replace the multi-task job with a single notebook task that executes the sync operations sequentially within one container:

   ```python
   # Single notebook: sync_all_customers.py
   tables = ["accounts", "contacts", "orders", "products", "inventory",
             "addresses", "preferences", "subscriptions", "payments", "returns"]

   for table in tables:
       df = spark.read.table(f"source.{table}")
       filtered = df.filter(df.updated_at >= date_sub(current_date(), 1))
       filtered.write.mode("overwrite").saveAsTable(f"target.{table}")
       print(f"Synced {table}: {filtered.count()} rows")
   ```

   This incurs only one container allocation and one billing floor event.

3. Verify the cost improvement after restructuring:

   ```sql
   SELECT
     usage_date,
     SUM(usage_quantity) AS daily_dbus,
     COUNT(DISTINCT usage_metadata.job_run_id) AS run_count
   FROM system.billing.usage
   WHERE usage_metadata.job_id = 7284619
     AND usage_date >= CURRENT_DATE - 7
   GROUP BY usage_date
   ORDER BY usage_date;
   ```

**Permanent fix:**

4. Establish a job design guideline: serverless jobs should minimize the number of independent task allocations. Prefer fewer, longer-running tasks over many short tasks.

5. For jobs that must use many short tasks, evaluate whether classic (non-serverless) compute is more cost-effective. Classic compute bills by VM uptime, not per-task allocation:

   ```sql
   -- Compare serverless vs classic cost for the same job pattern
   SELECT
     sku_name,
     SUM(usage_quantity) AS total_dbus,
     COUNT(DISTINCT usage_metadata.job_run_id) AS runs
   FROM system.billing.usage
   WHERE usage_metadata.job_id = 7284619
     AND usage_date >= CURRENT_DATE - 30
   GROUP BY sku_name;
   ```

6. Set up a cost anomaly detector for jobs where billed DBUs exceed a configurable multiple of expected DBUs based on runtime:

   ```sql
   CREATE OR REPLACE VIEW cost_ops.serverless_billing_efficiency AS
   SELECT
     j.job_id,
     COUNT(DISTINCT j.task_key) AS task_count,
     SUM(TIMESTAMPDIFF(SECOND, j.start_time, j.end_time)) AS total_runtime_seconds,
     SUM(u.usage_quantity) AS total_billed_dbus,
     SUM(u.usage_quantity) / NULLIF(SUM(TIMESTAMPDIFF(SECOND, j.start_time, j.end_time)) / 3600.0, 0) AS dbu_per_hour_ratio
   FROM system.lakeflow.job_task_run_timeline j
   JOIN system.billing.usage u
     ON u.usage_metadata.job_id = j.job_id
     AND u.usage_metadata.job_run_id = j.run_id
   WHERE j.start_time >= CURRENT_DATE - 7
     AND u.sku_name LIKE '%SERVERLESS%'
   GROUP BY j.job_id;
   ```

### Prevention

- **Design serverless jobs with the billing floor in mind.** Every independent task allocation incurs a minimum billing period. Minimize the number of sequential short tasks.

- **Consolidate short-lived sequential tasks into a single task.** If 10 operations each take 30 seconds and must run in order, run them in one notebook task (one container allocation) rather than 10 separate tasks (10 container allocations).

- **Use parallel task dependencies where possible.** Parallel tasks can share the same container pool, amortizing the billing floor across multiple tasks.

- **Evaluate classic compute for short-task-heavy workloads.** Jobs with many sub-minute tasks may be cheaper on classic compute where billing is per-VM-minute rather than per-task-allocation.

- **Add a cost efficiency metric to your job monitoring dashboard.** Track the ratio of billed DBUs to actual compute seconds. Jobs with a high ratio are candidates for restructuring.

- **Review the Databricks serverless billing documentation** for the current minimum billing period. This value may change across SKUs and regions. Factor it into job cost estimates during the design phase.

### Runbook Reference

Link to `runbooks/serverless-cost-optimization.md` if available.

### Postmortem Notes

- The minimum billing period for serverless compute is not a fixed, published constant. It varies by SKU, region, and may change over time. Empirically measure it by running a no-op job and checking the billed DBUs.

- The billing floor applies per container allocation, not per task. If tasks are parallelized and share the same container pool, they share the billing floor. This is why parallel restructuring reduces cost.

- `system.billing.usage` does not directly expose the billing floor or minimum period. The only way to observe it is by correlating task runtime (from `system.lakeflow.job_task_run_timeline`) against billed DBUs and noticing that short tasks converge on a fixed billing amount.

- This issue disproportionately affects "micro-batch" ETL patterns where many small operations are orchestrated as separate Databricks tasks. These patterns were designed for classic compute where the cluster stays warm between tasks. On serverless, each task may cold-start a new container.

- Databricks Workflows task retry settings compound this issue. If a task has `max_retries = 2` and completes in 5 seconds but retries twice (e.g., due to transient errors), the billing is 3x the minimum floor for that single task.

- For jobs that run on a frequent schedule (e.g., every 5 minutes), consider whether the cumulative billing floor cost exceeds what a dedicated always-on classic cluster would cost. At high frequencies, classic compute with idle timeout may be cheaper.
