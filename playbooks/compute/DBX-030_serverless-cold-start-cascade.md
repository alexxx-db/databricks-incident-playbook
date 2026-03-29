## [DBX-030] Serverless Cold Start Cascade Under Burst Scheduling

**Class:** compute
**Severity:** P2
**Databricks Components:** Serverless Compute, Jobs
**Cloud:** Both
**Reproducible:** Partially

---

### Symptom

A scheduled job that normally completes in 4 minutes suddenly takes 22 minutes. No code changes have been deployed. The job has 8 tasks. The Spark UI shows tasks queued but not starting -- all tasks are in PENDING state with no errors. The job status in the Workflows UI shows RUNNING from the moment it was submitted.

```
[2026-03-15T06:00:01.112Z] Job run 847291 started. Status: RUNNING.
[2026-03-15T06:00:01.115Z] Task ingest_raw submitted to serverless compute.
[2026-03-15T06:00:01.118Z] Task ingest_raw status: PENDING
[2026-03-15T06:00:01.120Z] Task transform_silver submitted to serverless compute.
[2026-03-15T06:00:01.122Z] Task transform_silver status: PENDING
[2026-03-15T06:00:01.125Z] Task transform_gold submitted to serverless compute.
[2026-03-15T06:00:01.127Z] Task transform_gold status: PENDING
...
[2026-03-15T06:02:47.891Z] Task ingest_raw status: RUNNING
[2026-03-15T06:03:12.445Z] Task transform_silver status: RUNNING
[2026-03-15T06:03:38.002Z] Task transform_gold status: RUNNING
```

The gap between submission (06:00:01) and actual execution (06:02:47 onwards) is 2-3 minutes per task. No errors are logged. The Spark UI eventually populates, and the tasks themselves execute at normal speed. The entire delay is in the PENDING phase.

### Initial Wrong Hypothesis

The engineer suspects a cluster capacity issue or cloud provider throttle. This is reasonable: the symptoms resemble resource starvation, and serverless compute abstracts away infrastructure details. The engineer checks the cloud provider console (AWS EC2 / Azure) for capacity alerts or service incidents -- there are none. They also check the Databricks workspace status page and find no active incidents.

A second hypothesis is that the job was queued behind other jobs due to workspace-level concurrency limits. The engineer checks workspace concurrency settings and finds headroom -- the maximum concurrent runs limit is not reached.

Both hypotheses are wrong because the bottleneck is not at the workspace scheduler or cloud provider level. It is in the serverless compute warm pool, which is invisible to both the cloud console and the workspace concurrency dashboard.

### Investigation Path

1. **Check job run details in the Workflows UI.** The run timeline shows all 8 tasks submitted simultaneously at 06:00:01, but each task's "Start Time" (actual execution start) is staggered between 06:02:47 and 06:03:38. There is no "Cluster Starting" indicator as there would be for classic compute -- serverless shows the task as PENDING with no further explanation.

2. **Query the job task run timeline system table.** This is where the cold start gap becomes visible:

   ```sql
   SELECT
     run_id,
     task_key,
     task_run_start_time,
     job_run_start_time,
     TIMESTAMPDIFF(SECOND, job_run_start_time, task_run_start_time) AS cold_start_gap_seconds
   FROM system.lakeflow.job_task_run_timeline
   WHERE run_id = '847291'
   ORDER BY task_run_start_time;
   ```

   Results:

   | task_key          | cold_start_gap_seconds |
   |-------------------|----------------------|
   | ingest_raw        | 166                  |
   | transform_silver  | 191                  |
   | transform_gold    | 217                  |
   | aggregate_metrics | 223                  |
   | validate_quality  | 228                  |
   | publish_gold      | 235                  |
   | update_catalog    | 241                  |
   | notify_downstream | 247                  |

   Every task has a gap exceeding 2.5 minutes. This is the cold start signature.

3. **Check for burst contention.** Query how many serverless jobs started in the same minute:

   ```sql
   SELECT
     date_trunc('minute', job_run_start_time) AS start_minute,
     COUNT(DISTINCT run_id) AS concurrent_job_starts
   FROM system.lakeflow.job_task_run_timeline
   WHERE job_run_start_time BETWEEN '2026-03-15T05:58:00' AND '2026-03-15T06:05:00'
   GROUP BY 1
   ORDER BY 1;
   ```

   Results show 47 distinct job runs starting between 06:00:00 and 06:00:59 -- the classic "top of the hour" burst pattern. This is the moment the wrong hypothesis is disproven: the issue is not cloud capacity or workspace concurrency, but warm pool exhaustion from too many jobs starting simultaneously.

4. **Compare against a non-burst run.** Query the same job's cold start gap for a run that executed at an off-peak time (e.g., 06:17):

   ```sql
   SELECT
     run_id,
     MIN(task_run_start_time) AS first_task_start,
     MIN(job_run_start_time) AS job_start,
     TIMESTAMPDIFF(SECOND, MIN(job_run_start_time), MIN(task_run_start_time)) AS cold_start_gap_seconds
   FROM system.lakeflow.job_task_run_timeline
   WHERE job_id = '<job_id>'
     AND job_run_start_time >= '2026-03-14'
   GROUP BY run_id
   ORDER BY job_start DESC
   LIMIT 10;
   ```

   Off-peak runs show a cold start gap of 5-12 seconds. Peak runs at the top of the hour show gaps of 120-250 seconds. The correlation confirms warm pool exhaustion.

### Root Cause

Serverless compute uses a pool of pre-warmed containers maintained by Databricks. When a serverless job starts, tasks are assigned to containers from this warm pool with near-instant startup (under 10 seconds). Under burst conditions -- many jobs starting simultaneously, which is extremely common at the top of the hour when cron-style schedules fire -- the warm pool is exhausted and new containers must be provisioned from scratch. Cold start for a serverless job container is 60-180 seconds depending on the container image size, runtime version, and library dependencies.

For a job with 8 tasks all starting at once, this compounds: each task waits for a cold container, and because serverless billing starts at container allocation (not task start), the job appears to be running but is actually waiting on infrastructure. The staggered task starts observed in the investigation show tasks being assigned containers one by one as they become available, rather than all at once.

This behavior is non-obvious because serverless compute makes cold starts invisible by design. There is no "cluster starting" UI indicator as there is for classic clusters. The job log shows RUNNING from the moment it is submitted. The PENDING state for individual tasks is visible in the run timeline, but there is no explicit message indicating "waiting for container provisioning." An engineer unfamiliar with this behavior will look everywhere except the warm pool, because the warm pool is an implementation detail that Databricks does not expose.

### Detection Signal

Look for a gap between `job_run_start_time` and the first `task_run_start_time` in `system.lakeflow.job_task_run_timeline`. A gap exceeding 60 seconds on serverless compute is a cold start indicator.

```sql
SELECT
  run_id,
  job_id,
  MIN(job_run_start_time) AS job_start,
  MIN(task_run_start_time) AS first_task_start,
  TIMESTAMPDIFF(SECOND, MIN(job_run_start_time), MIN(task_run_start_time)) AS cold_start_gap_seconds
FROM system.lakeflow.job_task_run_timeline
WHERE job_run_start_time >= CURRENT_DATE - INTERVAL 7 DAYS
GROUP BY run_id, job_id
HAVING cold_start_gap_seconds > 60
ORDER BY cold_start_gap_seconds DESC;
```

Set an alert on this query: if any production job shows a cold start gap exceeding 90 seconds, investigate for warm pool contention.

### Correct Mitigation

**Immediate stabilization:**

1. Stagger the affected job's schedule away from the top of the hour. Move it to an off-peak minute (e.g., XX:07 or XX:23 instead of XX:00):

   ```json
   {
     "schedule": {
       "quartz_cron_expression": "0 7 * * * ?",
       "timezone_id": "UTC"
     }
   }
   ```

2. If the job is latency-sensitive and cannot tolerate any cold start delay, temporarily switch it to a classic job cluster with an instance pool to guarantee warm instances.

3. Reduce task-level parallelism for the immediate run. If all 8 tasks do not need to start simultaneously, add task dependencies so they start in waves of 2-3, reducing the burst demand on the warm pool.

**Permanent fix:**

4. Audit all scheduled jobs in the workspace and distribute them away from the top and bottom of the hour:

   ```sql
   SELECT
     job_id,
     settings.schedule.quartz_cron_expression,
     settings.name
   FROM system.lakeflow.jobs
   WHERE settings.schedule IS NOT NULL
   ORDER BY settings.schedule.quartz_cron_expression;
   ```

   Identify clusters of jobs scheduled at XX:00, XX:15, XX:30, XX:45 and spread them across the full 60-minute window.

5. For latency-sensitive workloads, use the `serverless_warm_pool` job cluster policy setting (where available in your region) to reserve warm capacity for specific jobs.

6. Consider splitting large fan-out jobs (many parallel tasks) into sequential task groups with dependencies, so the warm pool demand is spread over time rather than spiked at job start.

### Prevention

- **Adopt a scheduling policy** that prohibits scheduling jobs at exactly XX:00 or XX:30 unless there is a hard business requirement. Use a randomized offset (e.g., XX:03 to XX:12) to distribute load.

- **Monitor cold start gaps** with a daily scheduled query:

  ```sql
  -- Alert if any job in the past 24 hours had a cold start gap > 90 seconds
  SELECT
    job_id,
    run_id,
    TIMESTAMPDIFF(SECOND, MIN(job_run_start_time), MIN(task_run_start_time)) AS cold_start_gap_seconds
  FROM system.lakeflow.job_task_run_timeline
  WHERE job_run_start_time >= CURRENT_DATE - INTERVAL 1 DAY
  GROUP BY job_id, run_id
  HAVING cold_start_gap_seconds > 90
  ORDER BY cold_start_gap_seconds DESC;
  ```

- **Set SLA expectations** for serverless jobs that account for cold start variability. A job with a 4-minute normal runtime should have an SLA of 8-10 minutes to absorb cold start bursts without triggering false alarms.

- **Track the burst profile** of your workspace over time. Use the concurrent job starts query from the Investigation Path to identify peak minutes and proactively redistribute schedules as new jobs are added.

### Runbook Reference

Link to `runbooks/serverless-cold-start-investigation.md` if available.

### Postmortem Notes

- The warm pool is shared across all workspaces in a region. Even if your workspace has few jobs, other tenants' burst patterns affect your cold start latency. This is inherent to the multi-tenant serverless architecture.

- Cold start duration varies by runtime version and installed libraries. Jobs with large custom library dependencies (e.g., ML frameworks) have longer cold starts because the container image is larger. Minimizing library dependencies reduces cold start time.

- Serverless billing starts at container allocation, not task execution. This means you are billed for the cold start wait time. A 3-minute cold start on 8 containers is 24 container-minutes of billing for zero useful work.

- There is no API or UI to inspect the current warm pool size or utilization. This is an internal Databricks infrastructure detail. The only way to detect warm pool exhaustion is indirectly, via the cold start gap in the task run timeline.

- Databricks has been iterating on warm pool management. Newer runtime versions (14.x+) have improved pre-warming heuristics that partially anticipate top-of-hour bursts, but the improvement is not sufficient to eliminate the issue for large workspaces.

- If you observe cold start gaps increasing over time (e.g., from 90 seconds to 240 seconds over a few weeks), it may indicate that your workspace's job count is growing faster than the warm pool capacity in your region. Contact your Databricks account team to discuss dedicated warm pool reservations.
