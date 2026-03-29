## [DBX-040] Model Serving Endpoint Cold Start Timeout After Scale-to-Zero

**Class:** model_serving
**Severity:** P2
**Databricks Components:** Model Serving, Serverless
**Cloud:** Both
**Reproducible:** Yes

---

### Symptom

First request to a Databricks Model Serving endpoint after a period of inactivity returns HTTP 503 or times out after 120 seconds. Subsequent requests are fast (sub-second latency). Users report "the model is broken" every Monday morning or after a weekend with no traffic. The pattern is consistent: silence, then a burst of failures, then everything works.

Client-side error observed by the calling application:

```
HTTPError: 503 Server Error: Service Unavailable for url:
  https://<workspace>.databricks.com/serving-endpoints/prod-fraud-model/invocations

Response body:
{
  "error_code": "TEMPORARILY_UNAVAILABLE",
  "message": "The serving endpoint prod-fraud-model is currently scaling up. Please retry."
}
```

Or, if the client has a 120-second timeout configured:

```
requests.exceptions.ReadTimeout: HTTPSConnectionPool(host='<workspace>.databricks.com', port=443):
  Read timed out. (read timeout=120)
```

The endpoint status page in the Databricks UI shows the endpoint as "Ready" within a few minutes, and all subsequent health checks pass. The Serving UI event log shows:

```
2026-03-23 08:01:12 UTC  INFO   Endpoint prod-fraud-model: Scaling from 0 to 1 instances
2026-03-23 08:03:47 UTC  INFO   Endpoint prod-fraud-model: Model loaded successfully (155s)
2026-03-23 08:03:48 UTC  INFO   Endpoint prod-fraud-model: Ready to serve traffic
```

### Initial Wrong Hypothesis

The engineer suspects a model deployment failure. The 503 error and the "unavailable" message look like the model failed to start. The engineer checks the endpoint logs, sees the model loaded successfully, and notes that subsequent requests work. The conclusion: a transient deployment issue. The engineer re-deploys the endpoint.

This is a reasonable first reaction. HTTP 503 typically means "server is down," and redeploying the model does "fix" the problem -- but only because the redeployment provisions a fresh container. The same behavior returns the next time the endpoint goes idle long enough to trigger scale-to-zero. Re-deploying is treating the symptom, not the cause.

The hypothesis is wrong because the model never failed. The endpoint is working exactly as configured. The 503 is not a failure -- it is the load balancer's response while the container is still provisioning. The model is not broken; it is cold.

### Investigation Path

1. **Check endpoint event log for scale events.** In the Databricks UI, navigate to Machine Learning > Serving > prod-fraud-model > Events. Look for the scale-to-zero and scale-up pattern:

   ```
   2026-03-21 18:42:00 UTC  INFO   Scaling from 1 to 0 instances (idle timeout: 15 minutes)
   2026-03-23 08:01:10 UTC  INFO   Received inference request, triggering scale-up
   2026-03-23 08:01:12 UTC  INFO   Scaling from 0 to 1 instances
   2026-03-23 08:03:47 UTC  INFO   Model loaded successfully (155s)
   ```

   The gap between 2026-03-21 18:42 (Friday evening) and 2026-03-23 08:01 (Monday morning) confirms the endpoint was at zero replicas for the entire weekend.

2. **Query the served entities system table to confirm scale-to-zero events:**

   ```sql
   SELECT
     served_entity_name,
     endpoint_name,
     event_type,
     event_timestamp,
     event_message
   FROM system.serving.served_entities
   WHERE endpoint_name = 'prod-fraud-model'
     AND event_timestamp >= '2026-03-20'
   ORDER BY event_timestamp DESC
   LIMIT 50;
   ```

   Look for `SCALE_DOWN` events where the target replica count is 0, followed by `SCALE_UP` events. The time difference between the first inference request and the `READY` event is the cold start duration.

3. **Check endpoint configuration for scale-to-zero setting:**

   ```bash
   curl -s -H "Authorization: Bearer $DATABRICKS_TOKEN" \
     "$DATABRICKS_HOST/api/2.0/serving-endpoints/prod-fraud-model" | jq '.config.served_entities[].scale_to_zero_enabled'
   ```

   Output: `true`

   This confirms the endpoint is configured to scale to zero.

4. **Measure the cold start time.** Check the model artifact size to understand why cold start takes so long:

   ```python
   import mlflow
   client = mlflow.tracking.MlflowClient()
   model_version = client.get_model_version(name="prod-fraud-model", version="7")
   artifact_size = sum(
       f.file_size for f in client.list_artifacts(model_version.run_id, "model")
   )
   print(f"Model artifact size: {artifact_size / 1e9:.2f} GB")
   # Model artifact size: 1.47 GB
   ```

   A 1.47 GB model requires significant time for container provisioning (pulling the image, downloading the artifact from cloud storage, deserializing the model into memory). The 155-second cold start is expected for this model size.

5. **Disprove the "deployment failure" hypothesis.** The key realization: the endpoint logs show `Model loaded successfully` for every scale-up event. There is no deployment failure. The 503 is returned by the serving infrastructure's load balancer before the container is ready -- it is not an error from the model itself. The load balancer returns 503 because there are zero healthy backends, not because the model crashed.

### Root Cause

Databricks Model Serving scales endpoints to zero after a configurable idle period (default: 15 minutes of no traffic). When the first request arrives after scale-to-zero, the serving infrastructure must provision a container, download the model artifacts from cloud storage, and deserialize the model into memory. For large models (>1 GB), this provisioning process can take 90-180+ seconds.

During this cold start window, the load balancer has no healthy backend to route the request to. It returns HTTP 503 ("TEMPORARILY_UNAVAILABLE") to the caller. If the client has a timeout shorter than the cold start duration (commonly 30-120 seconds), the request times out before the container is ready.

The endpoint is not broken -- it is cold. The 503 is a design characteristic of scale-to-zero, not a failure mode. The behavior is documented but non-obvious to engineers who expect an "always-on" endpoint. The endpoint will return to full health once the container finishes provisioning, and all subsequent requests within the idle window will be fast.

### Detection Signal

Look for `SCALE_DOWN` events to zero replicas followed by inference request failures within a 5-minute window in the Model Serving endpoint logs and system tables:

```sql
WITH scale_events AS (
  SELECT
    endpoint_name,
    event_timestamp,
    event_type,
    LAG(event_type) OVER (
      PARTITION BY endpoint_name ORDER BY event_timestamp
    ) AS prev_event_type,
    LAG(event_timestamp) OVER (
      PARTITION BY endpoint_name ORDER BY event_timestamp
    ) AS prev_event_timestamp
  FROM system.serving.served_entities
  WHERE endpoint_name = 'prod-fraud-model'
    AND event_type IN ('SCALE_DOWN', 'SCALE_UP', 'READY')
    AND event_timestamp >= CURRENT_DATE - INTERVAL 30 DAYS
)
SELECT
  endpoint_name,
  prev_event_timestamp AS scaled_to_zero_at,
  event_timestamp AS scale_up_triggered_at,
  TIMESTAMPDIFF(SECOND, prev_event_timestamp, event_timestamp) AS idle_duration_seconds
FROM scale_events
WHERE event_type = 'SCALE_UP'
  AND prev_event_type = 'SCALE_DOWN'
ORDER BY scale_up_triggered_at DESC;
```

Also monitor the endpoint request logs for 503 responses clustered after idle periods:

```sql
SELECT
  endpoint_name,
  date_trunc('hour', request_timestamp) AS hour,
  COUNT_IF(status_code = 503) AS cold_start_503s,
  COUNT(*) AS total_requests,
  ROUND(COUNT_IF(status_code = 503) * 100.0 / COUNT(*), 2) AS error_pct
FROM system.serving.served_model_requests
WHERE endpoint_name = 'prod-fraud-model'
  AND request_timestamp >= CURRENT_DATE - INTERVAL 7 DAYS
GROUP BY 1, 2
HAVING COUNT_IF(status_code = 503) > 0
ORDER BY hour DESC;
```

### Correct Mitigation

**Immediate stabilization (stop the bleeding):**

1. Send a single inference request to the endpoint to trigger scale-up. Wait for the endpoint to become ready (check status via API or UI). Once ready, all production requests will succeed:

   ```bash
   # Trigger scale-up with a minimal request
   curl -s -w "\nHTTP Status: %{http_code}\nTime: %{time_total}s\n" \
     -H "Authorization: Bearer $DATABRICKS_TOKEN" \
     -H "Content-Type: application/json" \
     -d '{"dataframe_records": [{"feature_1": 0.0, "feature_2": 0.0}]}' \
     "$DATABRICKS_HOST/serving-endpoints/prod-fraud-model/invocations" \
     --max-time 300
   ```

2. If the endpoint must be immediately available, temporarily disable scale-to-zero via the API:

   ```bash
   curl -X PUT -H "Authorization: Bearer $DATABRICKS_TOKEN" \
     -H "Content-Type: application/json" \
     -d '{
       "served_entities": [{
         "name": "prod-fraud-model-v7",
         "entity_name": "prod-fraud-model",
         "entity_version": "7",
         "workload_size": "Small",
         "scale_to_zero_enabled": false
       }]
     }' \
     "$DATABRICKS_HOST/api/2.0/serving-endpoints/prod-fraud-model/config"
   ```

**Permanent fix (prevent recurrence):**

3. **For production endpoints with SLA requirements:** Disable scale-to-zero and right-size the workload. Set `workload_size = "Small"` with `scale_to_zero_enabled = false`. Calculate the cost: a Small workload running 24/7 consumes approximately 0.07 DBU/hour. Compare this against the SLA breach cost:

   ```python
   import requests

   endpoint_config = {
       "name": "prod-fraud-model",
       "config": {
           "served_entities": [{
               "name": "prod-fraud-model-v7",
               "entity_name": "prod-fraud-model",
               "entity_version": "7",
               "workload_size": "Small",
               "scale_to_zero_enabled": False
           }]
       }
   }

   resp = requests.put(
       f"{DATABRICKS_HOST}/api/2.0/serving-endpoints/prod-fraud-model/config",
       headers={"Authorization": f"Bearer {DATABRICKS_TOKEN}"},
       json=endpoint_config["config"]
   )
   ```

4. **For endpoints that can tolerate occasional cold starts:** Implement a lightweight keep-warm ping using a scheduled Databricks job that runs every 10 minutes. This prevents scale-to-zero while using minimal resources:

   ```python
   # keep_warm_ping.py -- Schedule as a Databricks Job (every 10 minutes)
   import requests
   import os

   DATABRICKS_HOST = os.environ["DATABRICKS_HOST"]
   DATABRICKS_TOKEN = os.environ["DATABRICKS_TOKEN"]

   ENDPOINTS_TO_KEEP_WARM = [
       "prod-fraud-model",
       "prod-recommendation-model",
   ]

   for endpoint in ENDPOINTS_TO_KEEP_WARM:
       try:
           resp = requests.post(
               f"{DATABRICKS_HOST}/serving-endpoints/{endpoint}/invocations",
               headers={
                   "Authorization": f"Bearer {DATABRICKS_TOKEN}",
                   "Content-Type": "application/json",
               },
               json={"dataframe_records": [{"feature_1": 0.0}]},
               timeout=300,
           )
           print(f"{endpoint}: HTTP {resp.status_code}")
       except Exception as e:
           print(f"{endpoint}: keep-warm ping failed: {e}")
   ```

5. **For endpoints that must scale to zero (cost-constrained):** Implement client-side retry with exponential backoff, specifically handling 503 responses with a longer timeout window:

   ```python
   import time
   import requests
   from requests.adapters import HTTPAdapter
   from urllib3.util.retry import Retry

   def query_with_cold_start_retry(endpoint_name, payload, max_wait=180):
       """Query a model serving endpoint with retry logic for cold starts."""
       session = requests.Session()
       retries = Retry(
           total=6,
           backoff_factor=5,           # 5s, 10s, 20s, 40s, 80s, 160s
           status_forcelist=[503],
           allowed_methods=["POST"],
       )
       session.mount("https://", HTTPAdapter(max_retries=retries))

       url = f"{DATABRICKS_HOST}/serving-endpoints/{endpoint_name}/invocations"
       resp = session.post(
           url,
           headers={
               "Authorization": f"Bearer {DATABRICKS_TOKEN}",
               "Content-Type": "application/json",
           },
           json=payload,
           timeout=max_wait,
       )
       resp.raise_for_status()
       return resp.json()
   ```

**Incorrect fix to avoid:** Setting `scale_to_zero_enabled = false` on all endpoints without considering cost. A "never scale down" policy eliminates cold starts but burns DBUs continuously, even during nights and weekends when there is zero traffic. For a team with 15 endpoints, this can add thousands of dollars per month in unnecessary cost. The correct approach is to match the availability strategy to the endpoint's SLA.

### Prevention

- **Tag endpoints by SLA tier.** Maintain a mapping of endpoints to SLA requirements. Tier 1 (sub-second latency SLA): `scale_to_zero_enabled = false`. Tier 2 (tolerates cold starts): keep-warm ping. Tier 3 (batch/ad-hoc): scale-to-zero with client-side retry.

- **Add a cold-start alert.** Create a SQL alert on the system serving tables that fires when 503 error rate exceeds a threshold:

  ```sql
  SELECT
    endpoint_name,
    COUNT_IF(status_code = 503) AS cold_start_errors
  FROM system.serving.served_model_requests
  WHERE request_timestamp >= CURRENT_TIMESTAMP - INTERVAL 1 HOUR
  GROUP BY endpoint_name
  HAVING COUNT_IF(status_code = 503) > 5;
  ```

- **Document expected cold-start times per model size** in your model registry. Engineers deploying new models should know that a 1.5 GB model will take 2-3 minutes to cold start, and plan their endpoint configuration accordingly.

- **Set client timeouts appropriately.** Any client calling a scale-to-zero endpoint must have a timeout of at least 180 seconds (or use the retry pattern above). The default `requests` timeout of 120 seconds is too short for models >500 MB.

- **Use Databricks Asset Bundles** to enforce endpoint configuration standards across environments. Define scale-to-zero policies in the bundle config to prevent drift between staging and production:

  ```yaml
  # databricks.yml
  resources:
    model_serving_endpoints:
      prod-fraud-model:
        config:
          served_entities:
            - entity_name: prod-fraud-model
              workload_size: Small
              scale_to_zero_enabled: false  # Production SLA: no cold starts
  ```

### Runbook Reference

Link to `runbooks/model-serving-cold-start-recovery.md` if available.

### Postmortem Notes

- The `TEMPORARILY_UNAVAILABLE` error code from the Model Serving load balancer is not logged in the same location as model inference errors. Engineers looking at the model's own logs will not see the 503 -- it occurs before the request reaches the model container. Check the endpoint-level event log, not the model's stdout/stderr.

- Cold start time is dominated by model deserialization, not container provisioning. A 100 MB scikit-learn model cold-starts in approximately 15-25 seconds. A 1.5 GB PyTorch model takes 120-180 seconds. An LLM-based model with custom dependencies can take 3-5 minutes. Plan accordingly.

- GPU-based endpoints have significantly longer cold start times than CPU endpoints because GPU instances are scarcer and take longer to provision. If your model requires GPU inference, scale-to-zero is rarely appropriate for production workloads.

- The keep-warm ping approach works but has a subtle failure mode: if the scheduled job itself fails or is paused, the endpoint will silently return to scale-to-zero behavior. Monitor the keep-warm job's execution history as part of your operational dashboard.

- Databricks does not currently expose a "warming up" state in the endpoint status API. The endpoint shows as "Ready" when it has at least the minimum configured replicas. When scaled to zero, it still shows "Ready" in some API responses, which is misleading. Check the `traffic_config` and actual replica count for the true state.

- If multiple endpoints share the same serverless compute pool and all scale to zero simultaneously, a burst of requests to all endpoints at once can cause a "cold start cascade" where all endpoints compete for the same limited container provisioning capacity, increasing cold start times beyond what a single endpoint would experience. Stagger keep-warm pings across endpoints to avoid this.
