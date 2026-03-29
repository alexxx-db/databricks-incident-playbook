# Model Serving, Vector Search, and MLflow Signals

Signals for endpoint cold starts, Vector Search sync lag, MLflow trace fragmentation, model version staleness, scale-to-zero recovery, inference latency spikes, and DBU attribution gaps.

---

### Endpoint 503 After Idle Period

**Log/Table/Metric:** Serving endpoint access logs, client-side HTTP response codes
**Pattern:** HTTP `503 Service Unavailable` on the first request to an endpoint that received no traffic for > 15 minutes, followed by `200` responses after 30-90 seconds
**Meaning:** The serving endpoint scaled to zero during its idle period and the first request triggered a cold start. The 503 is returned while the container image is pulled and the model is loaded into memory. This is expected behavior for scale-to-zero endpoints but causes user-visible errors if the client does not retry.
**Next Step:** Check the endpoint's `scale_to_zero_enabled` setting. If low-latency availability is required, disable scale-to-zero or set `min_provisioned_throughput` to a non-zero value. If scale-to-zero must stay enabled, implement client-side retry with exponential backoff (initial delay 5s, max 3 retries).
**Incident Classes:** DBX-040

---

### Model Version Mismatch Between Registry and Endpoint

**Log/Table/Metric:** MLflow Model Registry, serving endpoint configuration
**Pattern:** The endpoint's `served_models[].model_version` differs from the version currently aliased as `champion` or `production` in the UC model registry
**Meaning:** A new model version was registered and aliased but the serving endpoint was not updated to serve it. This means the endpoint is serving a stale model. Common when the deployment pipeline has a manual approval step or when the alias update and endpoint update are not atomic.
**Next Step:** Check the endpoint's last update timestamp vs. the alias assignment timestamp in the model registry. If there is a deployment pipeline, check its run history for failures. If manual deployment, update the endpoint configuration to reference the new version.
**Incident Classes:** DBX-041

---

### Vector Search Index Sync Lag

**Log/Table/Metric:** Vector Search index status API, `system.access.audit`
**Pattern:** `index.status.ready = true` but `index.status.last_sync_timestamp` is more than 2x the configured `pipeline_type` interval behind `current_timestamp()`
**Meaning:** The Vector Search index has not synced with its source Delta table within the expected interval. Search queries return stale results. Common causes: the source table had a schema change that broke the sync pipeline, or the sync pipeline's compute was preempted.
**Next Step:** Check the index sync status via `GET /api/2.0/vector-search/indexes/<index_name>`. Look for error messages in the sync status. Check whether the source Delta table had any schema changes since the last successful sync. If the sync pipeline is stuck, trigger a manual sync.
**Incident Classes:** DBX-042

---

### Vector Search Embedding Dimension Mismatch

**Log/Table/Metric:** Vector Search query error output
**Pattern:** `INVALID_PARAMETER_VALUE.*dimension.*expected \d+ but got \d+`
**Meaning:** The query embedding has a different dimension than the index was built with. This happens when the embedding model used at query time differs from the model used to build the index (e.g., switching from `bge-small` at 384 dimensions to `bge-large` at 1024 dimensions without rebuilding the index).
**Next Step:** Confirm the index's expected dimension via its configuration. Verify which embedding model the query path is using. Either rebuild the index with the new model's embeddings or revert the query-side embedding model to match the index.
**Incident Classes:** DBX-042

---

### MLflow Trace Orphaned Root Spans

**Log/Table/Metric:** MLflow tracking server, `mlflow.search_traces()`
**Pattern:** SQL/API: traces where `root_span.status = 'OK'` but `root_span.end_time IS NULL`, or child spans exist without a parent span in the trace
**Meaning:** Trace instrumentation is producing fragmented traces. An orphaned root span (started but never closed) indicates the instrumented function threw an unhandled exception that bypassed the span completion logic. Child spans without parents indicate parallel execution paths that lost their trace context.
**Next Step:** Check the instrumented code for exception handling gaps. Verify that `@mlflow.trace` decorators are on the outermost function. For async code, verify that the trace context is propagated across thread/coroutine boundaries. Check whether `mlflow.end_span()` is called in `finally` blocks.
**Incident Classes:** DBX-043

---

### MLflow Trace Latency Percentile Divergence

**Log/Table/Metric:** MLflow trace metrics, `mlflow.search_traces()`
**Pattern:** p99 trace latency > 5x p50 trace latency, sustained over 1 hour
**Meaning:** A wide gap between median and tail latency indicates that a small fraction of requests are hitting a slow path. Common causes: cold-start requests to a scaled-down endpoint, a specific tool/retriever that intermittently times out, or token generation hitting a context length boundary.
**Next Step:** Filter traces by the p99 latency threshold and examine their span breakdown. Identify which span is consuming the excess time. If it is a tool call, check the tool's backing service. If it is the LLM call, check whether those traces have significantly more input tokens.
**Incident Classes:** DBX-043, DBX-040

---

### Serving Endpoint Provisioned Throughput Saturation

**Log/Table/Metric:** Serving endpoint metrics, `system.serving.endpoint_usage`
**Pattern:** `served_model_requests_per_second / provisioned_throughput_tokens_per_second > 0.9` sustained for > 10 minutes
**Meaning:** The endpoint is operating at > 90% of its provisioned capacity. Any traffic spike will result in request queuing or throttling (429 responses). This is the early warning before users start seeing latency degradation.
**Next Step:** Check traffic trends to determine if this is a sustained increase or a temporary spike. If sustained, increase `provisioned_throughput` or enable autoscaling on the endpoint. Review whether any single client is generating disproportionate traffic.
**Incident Classes:** DBX-040

---

### Scale-to-Zero Recovery Time Exceeding SLA

**Log/Table/Metric:** Serving endpoint access logs, client latency metrics
**Pattern:** Time from first request to first `200` response > 120 seconds after a scale-to-zero event
**Meaning:** The endpoint's cold start recovery is taking longer than the typical 30-90 second window. This can be caused by a very large model artifact (slow download from UC), a complex `predict()` function with heavy initialization, or resource contention on the serving infrastructure.
**Next Step:** Check the model artifact size in UC. If > 5 GB, consider model compression or quantization. Check whether the `predict()` function loads additional resources at startup (embeddings, lookup tables). Profile the model loading time independently of serving infrastructure.
**Incident Classes:** DBX-040

---

### Inference Latency Spike Correlated With Input Size

**Log/Table/Metric:** MLflow traces, serving endpoint metrics
**Pattern:** Requests with `input_token_count > 8000` show > 3x the latency of requests with `input_token_count < 2000`, and the fraction of high-token requests increased in the last hour
**Meaning:** Inference latency is scaling non-linearly with input size, and the input distribution has shifted toward larger payloads. This is expected for transformer models (attention is quadratic) but can cause cascading timeouts when many large requests arrive simultaneously.
**Next Step:** Check whether the input size increase is intentional (new use case) or accidental (prompt template change, context stuffing). If intentional, provision more throughput. If accidental, fix the upstream prompt construction. Consider implementing request-level input size limits.
**Incident Classes:** DBX-040, DBX-043

---

### DBU Attribution Gap for Serving Endpoints

**Log/Table/Metric:** `system.billing.usage`, `system.serving.endpoint_usage`
**Pattern:** SQL: `SELECT * FROM system.billing.usage WHERE usage_type = 'SERVING' AND usage_metadata.endpoint_id IS NULL AND usage_date > current_date() - 7`
**Meaning:** DBU charges are appearing for model serving but cannot be attributed to a specific endpoint. This happens when an endpoint is deleted while requests are still in flight, or when the billing pipeline receives usage records before the endpoint metadata is fully propagated.
**Next Step:** Cross-reference the unattributed usage timestamps against endpoint creation/deletion events in `system.access.audit`. If an endpoint was deleted recently, the orphaned charges will stop accruing. If no deletion occurred, this may indicate a billing pipeline delay -- wait 24 hours and recheck.
**Incident Classes:** DBX-050

---

### Serving Endpoint Error Rate Spike Without Traffic Change

**Log/Table/Metric:** Serving endpoint metrics, access logs
**Pattern:** `error_rate` (4xx + 5xx / total) increases from < 1% to > 10% while `requests_per_second` remains stable (within +/- 20%)
**Meaning:** The endpoint is failing a significant fraction of requests without a corresponding traffic increase. This rules out overload as the cause and points to a model-level or infrastructure-level issue: corrupt model artifact, dependency service down (Vector Search, feature store), or container health degradation.
**Next Step:** Check the error response bodies for the dominant error type. If 5xx, check the container logs for exceptions. If 4xx, check whether input validation changed. If the errors reference a downstream service (Vector Search, SQL warehouse), check that service's health independently.
**Incident Classes:** DBX-040, DBX-041

---

### Model Serving Container Restart Loop

**Log/Table/Metric:** Serving endpoint status API, container logs
**Pattern:** Endpoint status alternates between `READY` and `NOT_READY` more than 3 times in 30 minutes, with container logs showing `OOMKilled` or `Error` exit codes
**Meaning:** The model serving container is crashing and being restarted repeatedly. Each restart causes a brief outage (503s) and cold-start latency. If the model's memory footprint exceeds the container limit, every restart will OOM again, creating an infinite loop.
**Next Step:** Check the container's memory limit against the model's peak memory usage (model weights + inference batch + framework overhead). If OOMKilled, increase the workload size (which increases memory allocation). If the exit code is non-OOM, check container logs for the exception -- it may be a dependency issue in the model's `predict()` function.
**Incident Classes:** DBX-040, DBX-041

---

### Vector Search Query Returning Zero Results Unexpectedly

**Log/Table/Metric:** Application logs, Vector Search query response
**Pattern:** `result_count = 0` for queries that previously returned results, with no changes to the query text or filters
**Meaning:** The Vector Search index may have been rebuilt with a different embedding model (dimension mismatch), the source table may have been truncated, or a filter predicate on the query is now excluding all rows due to a data change in the source. This is distinct from the sync lag signal because the index appears healthy.
**Next Step:** Run the same query without filters to isolate whether the issue is filter-related or embedding-related. Check the source table's row count. If the source is populated and the unfiltered query also returns zero, check the embedding column for null values. Verify the query embedding model matches the index embedding model.
**Incident Classes:** DBX-042
