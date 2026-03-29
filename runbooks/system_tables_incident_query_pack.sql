-- ============================================================================
-- DATABRICKS INCIDENT INVESTIGATION QUERY PACK
-- ============================================================================
-- Run these queries against system tables during active incident investigation.
-- All queries assume Unity Catalog is enabled and system tables are accessible.
-- Replace template variables (angle brackets) with actual values before running.
-- ============================================================================


-- QUERY: delta_write_conflicts_last_hour
-- INCIDENT CLASS: delta
-- PURPOSE: Find Delta table write failures indicating concurrent write conflicts
-- PARAMETERS: none
SELECT
  event_time,
  request_params.table_name AS table_name,
  request_params.operation AS operation,
  response.status_code,
  response.error_message,
  user_identity.email AS user_email,
  source_ip_address
FROM system.access.audit
WHERE action_name IN ('deltaCommitInfo', 'deltaTableWrite')
  AND response.status_code >= 400
  AND event_time > NOW() - INTERVAL 1 HOUR
ORDER BY event_time DESC;


-- QUERY: delta_concurrent_append_exceptions
-- INCIDENT CLASS: delta
-- PURPOSE: Identify tables experiencing ConcurrentAppendException cascades
-- PARAMETERS: none
SELECT
  request_params.table_name AS table_name,
  COUNT(*) AS conflict_count,
  MIN(event_time) AS first_conflict,
  MAX(event_time) AS last_conflict,
  COUNT(DISTINCT user_identity.email) AS distinct_writers
FROM system.access.audit
WHERE action_name = 'deltaCommitInfo'
  AND response.status_code = 409
  AND event_time > NOW() - INTERVAL 1 HOUR
GROUP BY 1
ORDER BY conflict_count DESC;


-- QUERY: streaming_lag_by_pipeline
-- INCIDENT CLASS: streaming
-- PURPOSE: Detect Lakeflow pipelines with processing lag (quarantine ratio, output staleness)
-- PARAMETERS: none
SELECT
  pipeline_id,
  origin.flow_name,
  MAX(timestamp) AS last_progress,
  TIMESTAMPDIFF(MINUTE, MAX(timestamp), NOW()) AS minutes_since_last_progress,
  SUM(details:flow_progress:metrics:num_output_rows) AS total_output_rows,
  SUM(details:flow_progress:metrics:num_quarantined_records) AS total_quarantined
FROM system.pipeline.events
WHERE event_type = 'flow_progress'
  AND timestamp > NOW() - INTERVAL 4 HOUR
GROUP BY 1, 2
ORDER BY minutes_since_last_progress DESC;


-- QUERY: lakeflow_quarantine_ratio_by_flow
-- INCIDENT CLASS: streaming
-- PURPOSE: Identify Lakeflow flows where quarantine rate exceeds output rate (quarantine spiral)
-- PARAMETERS: <pipeline_id>
SELECT
  origin.flow_name,
  SUM(details:flow_progress:metrics:num_quarantined_records) AS quarantined,
  SUM(details:flow_progress:metrics:num_output_rows) AS output_rows,
  CASE
    WHEN SUM(details:flow_progress:metrics:num_output_rows) = 0 THEN 'ALL_QUARANTINED'
    ELSE CAST(
      ROUND(SUM(details:flow_progress:metrics:num_quarantined_records)
        / NULLIF(SUM(details:flow_progress:metrics:num_output_rows), 0), 2)
      AS STRING)
  END AS quarantine_ratio
FROM event_log('<pipeline_id>')
WHERE event_type = 'flow_progress'
  AND timestamp > NOW() - INTERVAL 1 HOUR
GROUP BY 1
HAVING quarantined > output_rows
ORDER BY quarantined DESC;


-- QUERY: uc_permission_denied_events
-- INCIDENT CLASS: unity_catalog
-- PURPOSE: Find PERMISSION_DENIED events for a specific principal in the audit log
-- PARAMETERS: <principal_email_or_sp_id>
SELECT
  event_time,
  action_name,
  request_params.securable_type,
  request_params.securable_full_name,
  response.error_message,
  user_identity.email,
  source_ip_address
FROM system.access.audit
WHERE response.status_code = 403
  AND (user_identity.email = '<principal_email_or_sp_id>'
       OR user_identity.email LIKE '%<principal_email_or_sp_id>%')
  AND event_time > NOW() - INTERVAL 24 HOUR
ORDER BY event_time DESC
LIMIT 50;


-- QUERY: uc_permission_grant_timeline
-- INCIDENT CLASS: unity_catalog
-- PURPOSE: Trace the grant/revoke history for a principal to understand permission state
-- PARAMETERS: <principal_email_or_sp_id>
SELECT
  event_time,
  action_name,
  request_params.securable_type,
  request_params.securable_full_name,
  request_params.changes,
  user_identity.email AS granted_by,
  response.status_code
FROM system.access.audit
WHERE action_name IN ('grantPermission', 'revokePermission', 'updatePermissions')
  AND (request_params.changes LIKE '%<principal_email_or_sp_id>%'
       OR request_params.principal LIKE '%<principal_email_or_sp_id>%')
  AND event_time > NOW() - INTERVAL 7 DAY
ORDER BY event_time DESC;


-- QUERY: uc_tag_value_variants
-- INCIDENT CLASS: unity_catalog
-- PURPOSE: Find case/whitespace variants in tag values that cause ABAC policy mismatches
-- PARAMETERS: <tag_name>
SELECT
  tag_name,
  tag_value,
  LENGTH(tag_value) AS value_length,
  HEX(tag_value) AS hex_representation,
  COUNT(*) AS object_count
FROM system.information_schema.table_tags
WHERE tag_name = '<tag_name>'
GROUP BY 1, 2, 3, 4
ORDER BY object_count DESC;


-- QUERY: serverless_cold_start_gap_detection
-- INCIDENT CLASS: compute
-- PURPOSE: Detect serverless job runs where container cold start added significant latency
-- PARAMETERS: none
SELECT
  job_id,
  run_id,
  MIN(period_start_time) AS job_start,
  MIN(CASE WHEN task_key IS NOT NULL THEN period_start_time END) AS first_task_start,
  TIMESTAMPDIFF(
    SECOND,
    MIN(period_start_time),
    MIN(CASE WHEN task_key IS NOT NULL THEN period_start_time END)
  ) AS cold_start_gap_seconds
FROM system.lakeflow.job_task_run_timeline
WHERE period_start_time > NOW() - INTERVAL 24 HOUR
GROUP BY 1, 2
HAVING cold_start_gap_seconds > 60
ORDER BY cold_start_gap_seconds DESC;


-- QUERY: cluster_autoscale_thrash_detection
-- INCIDENT CLASS: compute
-- PURPOSE: Find clusters with frequent resize events indicating autoscale thrashing
-- PARAMETERS: none
SELECT
  cluster_id,
  cluster_name,
  COUNT(*) AS resize_events,
  MIN(event_time) AS first_resize,
  MAX(event_time) AS last_resize,
  TIMESTAMPDIFF(MINUTE, MIN(event_time), MAX(event_time)) AS window_minutes
FROM system.compute.clusters
WHERE event_type = 'RESIZING'
  AND event_time > NOW() - INTERVAL 2 HOUR
GROUP BY 1, 2
HAVING resize_events > 5
ORDER BY resize_events DESC;


-- QUERY: driver_oom_events_by_cluster
-- INCIDENT CLASS: compute
-- PURPOSE: Identify clusters experiencing driver out-of-memory conditions
-- PARAMETERS: none
SELECT
  cluster_id,
  cluster_name,
  event_time,
  event_type,
  event_details
FROM system.compute.clusters
WHERE (event_details LIKE '%OutOfMemoryError%'
       OR event_details LIKE '%GC overhead limit%'
       OR event_type = 'DRIVER_HEALTHY_TO_UNHEALTHY')
  AND event_time > NOW() - INTERVAL 24 HOUR
ORDER BY event_time DESC;


-- QUERY: model_serving_request_failure_rate
-- INCIDENT CLASS: model_serving
-- PURPOSE: Calculate request failure rate by model serving endpoint
-- PARAMETERS: none
SELECT
  endpoint_name,
  COUNT(*) AS total_requests,
  SUM(CASE WHEN status_code >= 400 THEN 1 ELSE 0 END) AS failed_requests,
  ROUND(SUM(CASE WHEN status_code >= 400 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2)
    AS failure_rate_pct,
  SUM(CASE WHEN status_code = 503 THEN 1 ELSE 0 END) AS cold_start_503s,
  AVG(CASE WHEN status_code = 200 THEN execution_time_ms END) AS avg_success_latency_ms
FROM system.serving.served_entities
WHERE request_time > NOW() - INTERVAL 1 HOUR
GROUP BY 1
ORDER BY failure_rate_pct DESC;


-- QUERY: model_serving_cold_start_detection
-- INCIDENT CLASS: model_serving
-- PURPOSE: Find endpoints that recently scaled from zero and had slow first responses
-- PARAMETERS: <endpoint_name>
SELECT
  endpoint_name,
  request_time,
  status_code,
  execution_time_ms,
  LAG(request_time) OVER (PARTITION BY endpoint_name ORDER BY request_time) AS prev_request_time,
  TIMESTAMPDIFF(
    MINUTE,
    LAG(request_time) OVER (PARTITION BY endpoint_name ORDER BY request_time),
    request_time
  ) AS minutes_since_last_request
FROM system.serving.served_entities
WHERE endpoint_name = '<endpoint_name>'
  AND request_time > NOW() - INTERVAL 7 DAY
ORDER BY request_time
LIMIT 100;


-- QUERY: dbu_spend_by_sp_with_null_identity
-- INCIDENT CLASS: cost
-- PURPOSE: Find DBU consumption by service principals that don't resolve to known workspace identities
-- PARAMETERS: none
SELECT
  u.identity_metadata.run_as AS service_principal_id,
  u.sku_name,
  u.usage_metadata.endpoint_name,
  u.usage_metadata.job_id,
  SUM(u.usage_quantity) AS total_dbus,
  ROUND(SUM(u.usage_quantity) * 0.07, 2) AS estimated_cost_usd,
  MIN(u.usage_date) AS first_usage,
  MAX(u.usage_date) AS last_usage
FROM system.billing.usage u
LEFT JOIN system.iam.service_principals sp
  ON u.identity_metadata.run_as = sp.application_id
WHERE sp.application_id IS NULL
  AND u.identity_metadata.run_as IS NOT NULL
  AND u.usage_date >= CURRENT_DATE - 30
GROUP BY 1, 2, 3, 4
ORDER BY total_dbus DESC;


-- QUERY: serverless_phantom_billing
-- INCIDENT CLASS: cost
-- PURPOSE: Find serverless jobs where billed DBUs are disproportionate to actual runtime
-- PARAMETERS: none
SELECT
  u.usage_metadata.job_id,
  u.usage_metadata.job_run_id,
  SUM(u.usage_quantity) AS billed_dbus,
  j.result_state,
  TIMESTAMPDIFF(SECOND, j.start_time, j.end_time) AS runtime_seconds,
  CASE
    WHEN TIMESTAMPDIFF(SECOND, j.start_time, j.end_time) > 0
    THEN ROUND(SUM(u.usage_quantity) / (TIMESTAMPDIFF(SECOND, j.start_time, j.end_time) / 3600.0), 2)
    ELSE NULL
  END AS dbus_per_hour
FROM system.billing.usage u
JOIN system.lakeflow.job_run_timeline j
  ON u.usage_metadata.job_id = j.job_id
  AND u.usage_metadata.job_run_id = j.run_id
WHERE u.sku_name LIKE '%SERVERLESS%'
  AND u.usage_date >= CURRENT_DATE - 7
GROUP BY 1, 2, 4, 5
HAVING billed_dbus > 10 AND runtime_seconds < 120
ORDER BY billed_dbus DESC;


-- QUERY: service_principal_api_call_volume
-- INCIDENT CLASS: cost
-- PURPOSE: Identify service principals making unusually high volumes of API calls (runaway automation)
-- PARAMETERS: none
SELECT
  user_identity.email AS principal,
  action_name,
  COUNT(*) AS call_count,
  MIN(event_time) AS first_call,
  MAX(event_time) AS last_call,
  COUNT(DISTINCT DATE(event_time)) AS active_days,
  COUNT(DISTINCT source_ip_address) AS distinct_source_ips
FROM system.access.audit
WHERE user_identity.email LIKE '%@%' = false
  AND event_time > NOW() - INTERVAL 24 HOUR
GROUP BY 1, 2
HAVING call_count > 500
ORDER BY call_count DESC;


-- QUERY: job_retry_storm_detection
-- INCIDENT CLASS: compute
-- PURPOSE: Detect jobs in a retry storm (repeated failures and automatic retries)
-- PARAMETERS: none
SELECT
  job_id,
  COUNT(*) AS run_count,
  SUM(CASE WHEN result_state = 'FAILED' THEN 1 ELSE 0 END) AS failure_count,
  SUM(CASE WHEN result_state = 'SUCCESS' THEN 1 ELSE 0 END) AS success_count,
  MIN(start_time) AS first_run,
  MAX(start_time) AS last_run,
  TIMESTAMPDIFF(MINUTE, MIN(start_time), MAX(start_time)) AS window_minutes
FROM system.lakeflow.job_run_timeline
WHERE start_time > NOW() - INTERVAL 2 HOUR
GROUP BY 1
HAVING failure_count > 5 AND failure_count > success_count
ORDER BY failure_count DESC;


-- QUERY: bundle_deployment_resource_diff
-- INCIDENT CLASS: asset_bundles
-- PURPOSE: Find jobs that were expected from a bundle deploy but are missing or misconfigured
-- PARAMETERS: <bundle_tag_value>
SELECT
  j.job_id,
  j.name AS job_name,
  j.creator,
  j.run_as,
  j.settings:tags:bundle AS bundle_tag,
  j.settings:tasks AS task_config
FROM system.lakeflow.jobs j
WHERE j.settings:tags:bundle = '<bundle_tag_value>'
ORDER BY j.name;


-- QUERY: permission_changes_after_deploy
-- INCIDENT CLASS: asset_bundles
-- PURPOSE: Find permission changes that coincide with bundle deployments (silent overwrites)
-- PARAMETERS: <deploy_timestamp_start>, <deploy_timestamp_end>
SELECT
  event_time,
  action_name,
  request_params.securable_type,
  request_params.securable_full_name,
  request_params.changes,
  user_identity.email AS changed_by
FROM system.access.audit
WHERE action_name IN ('updatePermissions', 'changePermissions', 'setPermissions')
  AND event_time BETWEEN '<deploy_timestamp_start>' AND '<deploy_timestamp_end>'
ORDER BY event_time;


-- QUERY: spot_interruption_events
-- INCIDENT CLASS: compute
-- PURPOSE: Find spot/preemptible instance interruptions that caused executor losses
-- PARAMETERS: none
SELECT
  cluster_id,
  cluster_name,
  event_time,
  event_type,
  event_details
FROM system.compute.clusters
WHERE event_type IN ('SPOT_INSTANCE_TERMINATION', 'PREEMPTION', 'NODES_LOST')
  AND event_time > NOW() - INTERVAL 24 HOUR
ORDER BY event_time DESC;


-- QUERY: vacuum_operations_near_long_queries
-- INCIDENT CLASS: delta
-- PURPOSE: Find VACUUM operations that ran while long queries were active (collision risk)
-- PARAMETERS: <table_name>
SELECT
  h.version,
  h.timestamp AS vacuum_time,
  h.operation,
  h.operationParameters,
  q.query_id,
  q.start_time AS query_start,
  q.end_time AS query_end,
  TIMESTAMPDIFF(MINUTE, q.start_time, q.end_time) AS query_duration_minutes
FROM (
  SELECT version, timestamp, operation, operationParameters
  FROM DESCRIBE HISTORY <table_name>
  WHERE operation = 'VACUUM'
) h
CROSS JOIN system.query.history q
WHERE q.start_time < h.timestamp
  AND (q.end_time > h.timestamp OR q.end_time IS NULL)
  AND q.statement LIKE '%<table_name>%'
ORDER BY h.timestamp DESC;


-- QUERY: checkpoint_version_gap
-- INCIDENT CLASS: delta
-- PURPOSE: Check if a Delta table's checkpoint is significantly behind the latest version
-- PARAMETERS: <table_name>
SELECT
  MAX(version) AS latest_version,
  MAX(CASE WHEN operation = 'CHECKPOINT' THEN version END) AS last_checkpoint_version,
  MAX(version) - MAX(CASE WHEN operation = 'CHECKPOINT' THEN version END) AS version_gap
FROM (DESCRIBE HISTORY <table_name>)
HAVING version_gap > 50;
