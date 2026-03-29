## [DBX-041] Vector Search Index Staleness in RAG Application

**Class:** model_serving
**Severity:** P2
**Databricks Components:** Vector Search, Delta Lake, Model Serving
**Cloud:** Both
**Reproducible:** Yes

---

### Symptom

A RAG (Retrieval-Augmented Generation) application returns outdated or irrelevant results. Users report that recently added documents are not being retrieved by the semantic search layer, even though the documents were confirmed written to the source Delta table hours ago. The Vector Search endpoint is healthy (returns 200 on health checks). The underlying Delta table has the new data. The embedding model is functioning correctly.

Example user report:

```
"I uploaded the Q1 2026 earnings report to the knowledge base at 9:00 AM.
It's now 2:00 PM and the chatbot still says it doesn't have information about Q1 earnings.
The old Q4 2025 report is still being returned instead."
```

Querying the Vector Search index directly confirms the staleness:

```python
import requests

resp = requests.get(
    f"{DATABRICKS_HOST}/api/2.0/vector-search/indexes/prod_catalog.rag.document_index/query",
    headers={"Authorization": f"Bearer {DATABRICKS_TOKEN}"},
    json={
        "query_text": "Q1 2026 earnings report",
        "columns": ["doc_id", "chunk_text", "last_updated"],
        "num_results": 5
    }
)

for result in resp.json()["result"]["data_array"]:
    print(result)
# All results show last_updated dates before the new document was added
```

Meanwhile, querying the source Delta table directly shows the new data is present:

```sql
SELECT doc_id, title, last_updated
FROM prod_catalog.rag.documents
WHERE title LIKE '%Q1 2026 earnings%';
```

```
doc_id    | title                          | last_updated
----------|--------------------------------|---------------------
doc-4821  | Q1 2026 Earnings Report        | 2026-03-29 09:03:17
```

### Initial Wrong Hypothesis

The engineer suspects an embedding quality issue. Since the new documents are in the source table but not being retrieved, the hypothesis is that the embedding model is generating poor-quality vectors for the new documents, so they do not match the query semantics. The engineer pulls the embedding model, generates test embeddings locally, and computes cosine similarity -- the embeddings look fine.

This hypothesis is logical because RAG retrieval failures are often caused by embedding quality issues (wrong chunking strategy, domain mismatch in the embedding model, etc.). However, it is wrong because the problem is not about embedding quality at all. The new documents have not been embedded and indexed yet -- the Vector Search index simply has not synced since the documents were added.

### Investigation Path

1. **Verify data exists in the source Delta table.** Confirm the new documents are present and committed:

   ```sql
   SELECT doc_id, title, last_updated, _metadata.file_modification_time
   FROM prod_catalog.rag.documents
   WHERE last_updated >= '2026-03-29 08:00:00'
   ORDER BY last_updated DESC;
   ```

   The data is there. The Delta table has it.

2. **Check the Vector Search index status via REST API.** This is the critical diagnostic step:

   ```bash
   curl -s -H "Authorization: Bearer $DATABRICKS_TOKEN" \
     "$DATABRICKS_HOST/api/2.0/vector-search/indexes/prod_catalog.rag.document_index" \
     | jq '{status: .status, delta_sync_index_spec: .delta_sync_index_spec}'
   ```

   Output:

   ```json
   {
     "status": {
       "ready": true,
       "message": "Index is ready",
       "indexed_row_count": 48217
     },
     "delta_sync_index_spec": {
       "source_table": "prod_catalog.rag.documents",
       "pipeline_type": "TRIGGERED",
       "last_sync_timestamp": "2026-03-28T22:15:03Z",
       "last_sync_status": "SUCCESS"
     }
   }
   ```

   The `last_sync_timestamp` is `2026-03-28T22:15:03Z` -- nearly 10 hours before the new documents were added. The index is ready but stale.

3. **Compare against the source table's latest commit.** Use `DESCRIBE HISTORY` to find when the source table was last modified:

   ```sql
   DESCRIBE HISTORY prod_catalog.rag.documents
   ORDER BY version DESC
   LIMIT 5;
   ```

   ```
   version | timestamp                | operation
   --------|--------------------------|----------
   142     | 2026-03-29 09:03:17 UTC  | WRITE
   141     | 2026-03-29 08:45:02 UTC  | WRITE
   140     | 2026-03-28 22:10:44 UTC  | WRITE
   ```

   The source table has three new versions since the last sync. Version 140 was likely captured by the last sync, but versions 141 and 142 (containing the Q1 earnings report) are not yet indexed.

4. **Disprove the embedding quality hypothesis.** The index `indexed_row_count` (48,217) does not include the newly added documents. The new rows were never sent to the embedding model. The problem is sync lag, not embedding quality.

5. **Check if the sync pipeline has a configured schedule or is triggered manually.** The `pipeline_type: "TRIGGERED"` means the index does not sync automatically on a schedule -- it only syncs when explicitly triggered. If no one or no job triggered a sync after the new documents were added, the index will remain stale indefinitely.

6. **Check for failed sync attempts.** Query the index sync history:

   ```bash
   curl -s -H "Authorization: Bearer $DATABRICKS_TOKEN" \
     "$DATABRICKS_HOST/api/2.0/vector-search/indexes/prod_catalog.rag.document_index/sync-status" \
     | jq '.'
   ```

   If there was a failed sync attempt (e.g., due to a schema change in the source table or an embedding model error), it would appear here. In this case, there were no failed syncs -- there simply was no sync triggered.

### Root Cause

Databricks Vector Search indexes are not real-time. Delta Sync indexes synchronize with the source Delta table on either a triggered or continuous basis, depending on configuration. In `TRIGGERED` mode, the sync must be explicitly initiated via the API. In `CONTINUOUS` mode, the sync runs automatically but can still fall behind due to large backlogs of updates, schema changes in the source table, or transient failures in the sync pipeline.

In this incident, the index was configured with `pipeline_type: "TRIGGERED"`, meaning it only updates when the sync API is called. The team's data ingestion pipeline was writing new documents to the source Delta table but had no corresponding step to trigger a Vector Search index sync. The index was last synced manually by an engineer the previous evening. The Vector Search endpoint continued serving results from the last successful sync with no error, warning, or indication of staleness. From the endpoint's perspective, everything was healthy -- it was serving the data it had.

This is a silent failure mode: the RAG application degrades gracefully (returns results, just stale ones) with no error signal. Users notice the quality issue before any monitoring system does.

### Detection Signal

Monitor the delta between the source table's latest commit timestamp and the index's last sync timestamp. Alert when this gap exceeds your freshness SLA:

```sql
-- Get the latest commit timestamp from the source table
WITH table_freshness AS (
  SELECT MAX(timestamp) AS latest_table_commit
  FROM (DESCRIBE HISTORY prod_catalog.rag.documents)
)
SELECT
  latest_table_commit,
  -- Compare against last_sync_timestamp from the Vector Search index API
  -- (requires joining with API data or storing sync timestamps in a monitoring table)
  TIMESTAMPDIFF(
    MINUTE,
    CAST('2026-03-28T22:15:03' AS TIMESTAMP),  -- last_sync_timestamp from API
    latest_table_commit
  ) AS staleness_minutes
FROM table_freshness;
```

For automated monitoring, create a scheduled job that checks index freshness via the API:

```python
import requests
from datetime import datetime, timedelta, timezone

def check_index_freshness(index_name, max_staleness_minutes=60):
    """Alert if a Vector Search index is stale beyond the SLA threshold."""
    resp = requests.get(
        f"{DATABRICKS_HOST}/api/2.0/vector-search/indexes/{index_name}",
        headers={"Authorization": f"Bearer {DATABRICKS_TOKEN}"},
    )
    index_info = resp.json()
    last_sync = datetime.fromisoformat(
        index_info["delta_sync_index_spec"]["last_sync_timestamp"].replace("Z", "+00:00")
    )
    staleness = datetime.now(timezone.utc) - last_sync
    if staleness > timedelta(minutes=max_staleness_minutes):
        print(f"ALERT: Index {index_name} is {staleness.total_seconds() / 60:.0f} "
              f"minutes stale (threshold: {max_staleness_minutes}m)")
        return False
    return True
```

### Correct Mitigation

**Immediate stabilization (restore index freshness):**

1. Trigger a manual sync to bring the index up to date:

   ```bash
   curl -X POST -H "Authorization: Bearer $DATABRICKS_TOKEN" \
     -H "Content-Type: application/json" \
     "$DATABRICKS_HOST/api/2.0/vector-search/indexes/prod_catalog.rag.document_index/sync"
   ```

2. Monitor the sync progress until completion:

   ```bash
   # Poll sync status until complete
   watch -n 10 'curl -s -H "Authorization: Bearer $DATABRICKS_TOKEN" \
     "$DATABRICKS_HOST/api/2.0/vector-search/indexes/prod_catalog.rag.document_index" \
     | jq ".status, .delta_sync_index_spec.last_sync_timestamp"'
   ```

3. Verify the new documents are now retrievable:

   ```python
   resp = requests.post(
       f"{DATABRICKS_HOST}/api/2.0/vector-search/indexes/prod_catalog.rag.document_index/query",
       headers={"Authorization": f"Bearer {DATABRICKS_TOKEN}"},
       json={
           "query_text": "Q1 2026 earnings report",
           "columns": ["doc_id", "chunk_text", "last_updated"],
           "num_results": 5
       }
   )
   results = resp.json()["result"]["data_array"]
   assert any("Q1 2026" in str(r) for r in results), "New documents still not indexed"
   ```

**Permanent fix (prevent recurrence):**

4. **Switch to continuous sync** if your freshness SLA is under 15 minutes:

   ```bash
   # Recreate the index with continuous sync (requires deleting and recreating)
   # Note: this causes temporary downtime for the index
   curl -X DELETE -H "Authorization: Bearer $DATABRICKS_TOKEN" \
     "$DATABRICKS_HOST/api/2.0/vector-search/indexes/prod_catalog.rag.document_index"

   curl -X POST -H "Authorization: Bearer $DATABRICKS_TOKEN" \
     -H "Content-Type: application/json" \
     -d '{
       "name": "prod_catalog.rag.document_index",
       "endpoint_name": "prod-vs-endpoint",
       "primary_key": "doc_id",
       "delta_sync_index_spec": {
         "source_table": "prod_catalog.rag.documents",
         "pipeline_type": "CONTINUOUS",
         "embedding_source_columns": [{
           "name": "chunk_text",
           "embedding_model_endpoint_name": "prod-embedding-model"
         }]
       }
     }' \
     "$DATABRICKS_HOST/api/2.0/vector-search/indexes"
   ```

5. **If triggered sync is required (cost reasons):** Add a sync trigger step to the data ingestion pipeline. After every write to the source table, trigger a sync:

   ```python
   # At the end of the document ingestion pipeline
   def trigger_index_sync_after_write():
       """Trigger Vector Search index sync after writing to the source table."""
       import requests

       resp = requests.post(
           f"{DATABRICKS_HOST}/api/2.0/vector-search/indexes/"
           "prod_catalog.rag.document_index/sync",
           headers={"Authorization": f"Bearer {DATABRICKS_TOKEN}"},
       )
       if resp.status_code == 200:
           print("Index sync triggered successfully")
       else:
           # Log but don't fail the pipeline -- staleness is better than data loss
           print(f"WARNING: Index sync trigger failed: {resp.text}")
   ```

6. **Set up a freshness monitoring alert.** Schedule a job that checks index staleness every 15 minutes and alerts when the gap exceeds the SLA:

   ```python
   # index_freshness_monitor.py -- Schedule every 15 minutes
   INDEXES_TO_MONITOR = {
       "prod_catalog.rag.document_index": 60,      # 60 min SLA
       "prod_catalog.rag.faq_index": 120,           # 120 min SLA
   }

   for index_name, max_staleness in INDEXES_TO_MONITOR.items():
       is_fresh = check_index_freshness(index_name, max_staleness)
       if not is_fresh:
           # Trigger PagerDuty / Slack alert
           send_alert(f"Vector Search index {index_name} exceeds "
                      f"freshness SLA of {max_staleness} minutes")
   ```

### Prevention

- **Always pair data writes with index syncs.** Every pipeline that writes to a Delta table backing a Vector Search index must trigger a sync as part of its completion logic. Treat the sync trigger as a mandatory post-write step, not an optional optimization.

- **Prefer continuous sync for production RAG applications.** The cost overhead of continuous sync is marginal compared to the risk of serving stale results in a user-facing application. Reserve triggered sync for development and low-priority use cases.

- **Add a staleness indicator to the RAG application's response.** Surface the `last_sync_timestamp` in the application's metadata so users (and support engineers) can see when the knowledge base was last updated:

  ```python
  # Include in RAG response metadata
  response_metadata = {
      "answer": generated_answer,
      "sources": retrieved_documents,
      "knowledge_base_last_updated": index_last_sync_timestamp,
  }
  ```

- **Monitor the sync pipeline health table.** For continuous sync indexes, the underlying pipeline can fail silently. Set up an alert on the pipeline's status:

  ```sql
  -- Check for Vector Search pipeline health
  SELECT
    pipeline_id,
    name,
    state,
    latest_updates
  FROM system.lakeflow.pipelines
  WHERE name LIKE '%vector_search%'
    AND state != 'RUNNING';
  ```

- **Test index freshness in CI/CD.** When deploying changes to the data ingestion pipeline, include a test that writes a sentinel document, triggers a sync, and verifies the document is retrievable within the expected SLA window.

### Runbook Reference

Link to `runbooks/vector-search-index-sync-recovery.md` if available.

### Postmortem Notes

- Vector Search index staleness is a silent failure. The endpoint returns 200 with valid results -- they are just stale. There is no HTTP error code, no warning header, and no indication in the response that the index is behind. This makes it fundamentally different from most infrastructure failures and requires application-level monitoring.

- Schema changes in the source Delta table (adding/removing columns, renaming columns) can break the sync pipeline. The sync will fail silently, and the index will remain at the last successful sync. Always check sync status after making schema changes to the source table.

- If the source Delta table is very large and receives many updates, the sync pipeline may fall behind even in continuous mode. The sync reads the Delta table's change data feed (CDF) to process incremental updates. If CDF is not enabled, the sync falls back to a full table scan on each sync, which is significantly slower. Ensure CDF is enabled:

  ```sql
  ALTER TABLE prod_catalog.rag.documents
  SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
  ```

- Deleting rows from the source Delta table does not automatically remove the corresponding vectors from the index in all sync modes. Verify that deletes are propagated by checking the `indexed_row_count` after a sync that includes deletes.

- When diagnosing staleness, do not confuse the index's `indexed_row_count` with the source table's row count. The index count reflects the number of chunks (after chunking/splitting), not the number of source rows. A mismatch between these numbers is expected and does not indicate staleness.

- If you recreate an index to change from triggered to continuous sync, the index must be rebuilt from scratch. This can take hours for large tables (>1M rows). Plan for this downtime and have a fallback retrieval strategy during the rebuild.
