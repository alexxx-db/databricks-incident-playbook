# Compute Signals

Signals for serverless cold starts, autoscale thrashing, spot interruptions, driver OOM, job hangs, retry storms, and cluster startup failures.

---

### Serverless Cold Start Task Pending Time

**Log/Table/Metric:** `system.lakeflow.job_run_timeline`, Spark UI task metrics
**Pattern:** `task_pending_time_ms > 30000` for the first task of a serverless job run, while subsequent tasks show `task_pending_time_ms < 2000`
**Meaning:** The first task incurred a serverless cold start penalty (environment provisioning, image pull, JVM startup). This is expected for infrequent jobs but indicates a problem if it occurs on jobs that run every few minutes -- the compute pool should be warm.
**Next Step:** Check the job's scheduling frequency against the serverless idle timeout. If the gap between runs exceeds the timeout, the cold start is expected. If it does not, check whether the job's compute configuration changed recently (new photon version, different DBR). Persistent cold starts on frequent jobs should be escalated with the pool ID.
**Incident Classes:** DBX-030

---

### Autoscale Resize Events Oscillating

**Log/Table/Metric:** Cluster event log (`/api/2.0/clusters/events`), `system.compute.clusters`
**Pattern:** More than 6 `RESIZE` events within a 30-minute window, alternating between scale-up and scale-down
**Meaning:** The autoscaler is thrashing: scaling up in response to pending tasks, then scaling down when the tasks complete before new executors are fully utilized. This wastes DBUs on executor startup/shutdown overhead and destabilizes running tasks due to frequent executor decommissioning.
**Next Step:** Check the cluster's `autoscale.min_workers` and `autoscale.max_workers` range. If the range is too wide (e.g., 2-100), narrow it. Check if the workload is bursty with idle gaps -- consider using a fixed-size cluster or a job cluster with `availableNow` trigger for streaming.
**Incident Classes:** DBX-031

---

### Spot Instance Interruption Cascade

**Log/Table/Metric:** Cluster event log, Spark driver logs
**Pattern:** Multiple `ExecutorLostFailure.*Slave lost` or `ExecutorLostFailure.*Remote RPC client disassociated` events within a 5-minute window affecting > 30% of executors
**Meaning:** Cloud provider reclaimed a batch of spot instances simultaneously. Losing a large fraction of executors at once causes widespread task re-computation, potential shuffle data loss, and can cascade into driver OOM if the driver attempts to re-schedule all lost tasks at once.
**Next Step:** Check the cluster configuration for spot vs. on-demand ratio. Review the instance types -- certain types have higher interruption rates. Consider switching to a spot fallback policy that uses on-demand for the driver and a mix for workers. For critical production jobs, evaluate moving to on-demand or serverless.
**Incident Classes:** DBX-031

---

### Driver GC Overhead Limit Exceeded

**Log/Table/Metric:** Spark driver logs, cluster event log
**Pattern:** `java.lang.OutOfMemoryError: GC overhead limit exceeded` in driver logs
**Meaning:** The driver JVM is spending more than 98% of time in garbage collection while reclaiming less than 2% of heap. The driver is effectively stalled. This typically precedes a driver crash and total job failure. Common causes: collecting too many partition metadata objects, broadcasting a large dataset, or accumulator overhead from a high-parallelism job.
**Next Step:** Check what the driver was doing when the OOM occurred: was it running a `collect()`, `broadcast()`, or processing a very wide DataFrame schema? Check `spark.driver.memory` and `spark.driver.memoryOverhead`. If the driver needs more memory, size up. If a `collect()` is the cause, refactor to avoid it.
**Incident Classes:** DBX-032

---

### Driver Heap Utilization Sustained Above 85%

**Log/Table/Metric:** Ganglia metrics, Spark UI Environment tab, cluster metrics API
**Pattern:** Driver JVM heap used / heap max > 0.85 sustained for > 10 minutes
**Meaning:** The driver is operating near its memory ceiling. While not yet in OOM, any additional memory pressure (a large broadcast, a new query submission, or a shuffle metadata spike) will push it over. This is the early warning before the GC Overhead signal fires.
**Next Step:** Check the driver's active tasks and pending stages in Spark UI. Identify the largest memory consumers: broadcast variables, accumulators, and metadata caches. If the workload is steady-state, increase `spark.driver.memory`. If it is transient, find and eliminate the memory spike source.
**Incident Classes:** DBX-032

---

### Tasks Stuck in PENDING Without Progress

**Log/Table/Metric:** Spark UI stages tab, cluster event log
**Pattern:** Tasks in `PENDING` state for > 5 minutes with 0 bytes read and no executor assignment, while other tasks in the same stage are completing normally
**Meaning:** A subset of tasks cannot be scheduled. This usually indicates that required executors were lost and not replaced (see Spot Interruption signal), or that a specific partition's data locality requirement cannot be satisfied. The job appears to hang without producing an error.
**Next Step:** Check the number of active executors vs. the number of pending tasks. If executors are available but tasks are still pending, check for data locality constraints (`spark.locality.wait`). If no executors are available, check the cluster event log for termination or resize events.
**Incident Classes:** DBX-033

---

### Job Hang With Driver GC Spiral

**Log/Table/Metric:** Spark driver logs, cluster metrics
**Pattern:** GC pause events (`GC pause.*\d{4,}ms`) appearing every 10-30 seconds in driver logs, with no task completions between GC events
**Meaning:** The driver is caught in a GC spiral: spending most of its time in garbage collection, unable to process task completion messages or schedule new tasks. The job appears hung (no progress) but the driver has not yet crashed. This is the intermediate state between the Heap 85% signal and the OOM signal.
**Next Step:** If the job is not critical, kill it to free the driver. If it is critical, take a heap dump (`jmap -dump:live,format=b,file=/tmp/heap.hprof <pid>`) from the driver node before it crashes, then kill and restart with more memory. Analyze the heap dump to find the retention culprit.
**Incident Classes:** DBX-032, DBX-033

---

### Retry Storm on Task Failures

**Log/Table/Metric:** Spark driver logs, Spark UI stages tab
**Pattern:** `TaskSetManager.*Lost task \d+\.\d+ .* (executor lost)` with attempt numbers > 3 across multiple tasks in the same stage
**Meaning:** Multiple tasks are failing and being retried up to `spark.task.maxFailures` (default 4). When many tasks hit this simultaneously, the driver is overwhelmed with re-scheduling, and surviving executors are overloaded with retried work. If the root cause is systemic (bad data, misconfigured UDF, network issue), all retries will also fail, consuming resources until the stage aborts.
**Next Step:** Check the failure reason in the task attempt details. If all failures have the same exception, the root cause is systemic -- fix it before retrying the job. If failures are executor-loss related, check the Spot Interruption signal. Reduce `spark.task.maxFailures` to 2 to fail-fast if retries are pointless.
**Incident Classes:** DBX-031, DBX-033

---

### Cluster Startup Timeout

**Log/Table/Metric:** Cluster event log, Jobs API run output
**Pattern:** `DRIVER_LAUNCH_TIMEOUT` or cluster state stuck in `PENDING` for > 10 minutes
**Meaning:** The cluster cannot start within the allotted time. Common causes: cloud provider capacity limits for the requested instance type, VPC subnet exhaustion (no available IPs), or a custom init script that hangs during execution.
**Next Step:** Check the cluster event log for specific error messages from the cloud provider. Try a different instance type or availability zone. If using custom init scripts, test them manually on a minimal cluster. Check VPC/subnet IP availability if running in a customer-managed VPC.
**Incident Classes:** DBX-030

---

### Init Script Failure Causing Silent Cluster Misconfiguration

**Log/Table/Metric:** Cluster init script logs (`dbfs:/cluster-logs/<cluster-id>/init_scripts/`)
**Pattern:** Init script exits with non-zero code but `spark.databricks.cluster.profile.initScripts.failOnError` is not set
**Meaning:** An init script failed but the cluster started anyway in a degraded state. Missing libraries, unconfigured environment variables, or failed mount points will cause cryptic errors later during job execution rather than a clear startup failure.
**Next Step:** Read the init script logs from DBFS for the affected cluster. Identify which script failed and why. Set `failOnError = true` for the cluster to ensure init script failures prevent the cluster from becoming available in a broken state.
**Incident Classes:** DBX-030, DBX-033

---

### Executor Decommission During Shuffle

**Log/Table/Metric:** Spark driver logs, executor logs
**Pattern:** `FetchFailedException.*shuffle.*output.*not available` appearing within 2 minutes of a `RESIZE` (scale-down) event in cluster event log
**Meaning:** The autoscaler decommissioned an executor that held shuffle data needed by a downstream stage. The shuffle blocks are lost and the upstream stage must be recomputed. This wastes all the work done by the lost executor and delays the job.
**Next Step:** Enable `spark.databricks.delta.autoCompact.enabled` and `spark.sql.adaptive.shuffle.targetPostShuffleInputSize` to reduce shuffle dependency. Consider enabling external shuffle service or push-based shuffle if available. For critical jobs, use a fixed-size cluster to avoid mid-job decommissioning.
**Incident Classes:** DBX-031

---

### Serverless Warehouse Queue Depth Spike

**Log/Table/Metric:** `system.query.history`, SQL warehouse monitoring
**Pattern:** SQL: `SELECT count(*) FROM system.query.history WHERE warehouse_id = '<id>' AND status = 'QUEUED' AND query_start_time > current_timestamp() - INTERVAL 5 MINUTES HAVING count(*) > 20`
**Meaning:** More than 20 queries are queued on a serverless SQL warehouse, indicating the warehouse has hit its concurrency limit and is not scaling up fast enough. Users experience long wait times before their queries begin executing.
**Next Step:** Check the warehouse's scaling configuration (min/max clusters). If at max, consider increasing the limit. Check whether a small number of expensive queries are consuming all capacity -- identify them from `system.query.history` sorted by `total_task_duration_ms`.
**Incident Classes:** DBX-030, DBX-031
