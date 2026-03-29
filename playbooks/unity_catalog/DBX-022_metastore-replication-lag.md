## [DBX-022] Metastore Replication Lag — Intermittent TABLE_OR_VIEW_NOT_FOUND After DDL

**Class:** unity_catalog
**Severity:** P3
**Databricks Components:** Unity Catalog Metastore
**Cloud:** Both
**Reproducible:** Partially

---

### Symptom

Cross-region or cross-workspace queries intermittently fail with `TABLE_OR_VIEW_NOT_FOUND` for tables that definitively exist. The failures are non-deterministic — the same query succeeds on retry seconds later. Multiple users across different teams report the issue simultaneously, ruling out individual permission or configuration problems.

```
Error in SQL statement: AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view
`prod_catalog`.`etl`.`daily_events_20240315` cannot be found. Verify the spelling and
correctness of the schema and catalog.
  at org.apache.spark.sql.catalyst.analysis.package$AnalysisErrorAt.tableNotFound(package.scala:73)
```

The table was created 45 seconds before the failing query. A subsequent retry of the exact same query 10 seconds later succeeds:

```
-- 14:23:15 UTC: CREATE TABLE succeeds
-- 14:24:00 UTC: SELECT * FROM prod_catalog.etl.daily_events_20240315 -> TABLE_OR_VIEW_NOT_FOUND
-- 14:24:12 UTC: SELECT * FROM prod_catalog.etl.daily_events_20240315 -> 0 rows (success)
```

The pattern intensifies during periods of high DDL activity, such as during CI/CD deployments or batch migration jobs.

### Initial Wrong Hypothesis

Network connectivity issue between regions. The engineer observes that the failures are cross-workspace and suspects VPC peering or firewall rules are dropping requests. They check:

- VPC peering connections: active, routes propagated
- Security groups / NSGs: ports open, no recent rule changes
- DNS resolution: resolving correctly from both workspaces
- Cloud provider status page: no reported incidents

Everything is clean. The engineer then suspects a DNS TTL issue — perhaps the metastore endpoint's DNS record changed and some resolvers have cached the old IP. They flush DNS caches on a test cluster and the issue persists.

This hypothesis is wrong because the network layer is functioning correctly. The requests are reaching the metastore — they are just receiving stale catalog state from a replica that has not yet received the latest DDL.

### Investigation Path

1. **Confirm the table exists.** Run `SHOW TABLES` and `DESCRIBE TABLE` from the workspace where the table was created to verify it exists:

   ```sql
   SHOW TABLES IN prod_catalog.etl LIKE 'daily_events_20240315';
   DESCRIBE TABLE EXTENDED prod_catalog.etl.daily_events_20240315;
   ```

   The table exists and has valid metadata. This confirms the DDL succeeded.

2. **Correlate failures with DDL activity.** Query audit logs for `TABLE_OR_VIEW_NOT_FOUND` errors and DDL events in the same time window:

   ```sql
   -- Find all TABLE_OR_VIEW_NOT_FOUND errors in the last 24 hours
   SELECT
     event_time,
     user_identity.email,
     request_params.commandText,
     response.error_message,
     request_params.warehouse_id,
     source_ip_address
   FROM system.access.audit
   WHERE action_name = 'executeStatement'
     AND response.status_code != 200
     AND response.error_message LIKE '%TABLE_OR_VIEW_NOT_FOUND%'
     AND event_date >= CURRENT_DATE - INTERVAL 1 DAY
   ORDER BY event_time DESC;
   ```

3. **Find DDL events in the same time window.** Look for `CREATE TABLE`, `CREATE VIEW`, and `ALTER TABLE` operations that precede the failures:

   ```sql
   SELECT
     event_time,
     user_identity.email,
     action_name,
     request_params.commandText,
     request_params.securable_full_name,
     response.status_code
   FROM system.access.audit
   WHERE action_name IN ('createTable', 'createView', 'alterTable', 'createSchema')
     AND event_date >= CURRENT_DATE - INTERVAL 1 DAY
     AND response.status_code = 200
   ORDER BY event_time DESC;
   ```

4. **Measure the DDL rate.** This is the key diagnostic. Count the number of DDL operations per minute during the incident window:

   ```sql
   SELECT
     DATE_TRUNC('minute', event_time) AS minute,
     COUNT(*) AS ddl_count,
     COLLECT_SET(action_name) AS ddl_types
   FROM system.access.audit
   WHERE action_name IN ('createTable', 'createView', 'alterTable', 'dropTable', 'createSchema', 'dropSchema')
     AND event_date >= CURRENT_DATE - INTERVAL 1 DAY
     AND response.status_code = 200
   GROUP BY 1
   ORDER BY 2 DESC
   LIMIT 20;
   ```

   Results show bursts of 80-120 DDL operations per minute during the incident window, caused by a CI/CD pipeline deploying schema changes and a migration job creating partitioned tables in parallel. Normal DDL rate for this workspace is 5-10 per minute.

5. **Confirm the retry-succeeds pattern.** Check whether the same user successfully ran the same query shortly after the failure:

   ```sql
   SELECT
     event_time,
     user_identity.email,
     request_params.commandText,
     response.status_code,
     response.error_message
   FROM system.access.audit
   WHERE user_identity.email = 'pipeline_svc@company.com'
     AND request_params.commandText LIKE '%daily_events_20240315%'
     AND event_date >= CURRENT_DATE - INTERVAL 1 DAY
   ORDER BY event_time;
   ```

   The pattern is clear: failure at 14:24:00, success at 14:24:12. The 12-second gap is consistent with the query being routed to a different (up-to-date) metastore replica on retry.

### Root Cause

Unity Catalog metastore state is replicated across availability zones and, in multi-region configurations, across regions for high availability. The replication is asynchronous — a DDL operation (CREATE TABLE, ALTER TABLE, etc.) is committed to the primary metastore node and then propagated to replicas. Under normal load, replication lag is sub-second and invisible to users.

Under heavy DDL load, the replication pipeline can fall behind. When a query is routed to a replica that has not yet received the latest DDL, the replica returns its current state — which does not include the newly created table. The query fails with `TABLE_OR_VIEW_NOT_FOUND`. The next query may be routed to a different replica (or the same replica may have caught up) and succeeds.

In this incident, a CI/CD pipeline was deploying schema changes across 50 tables while a separate migration job was creating 200 partitioned tables. The combined DDL rate exceeded the replica's ability to keep up, creating a replication lag window of 15-60 seconds during which any read routed to a stale replica would fail.

This behavior is inherent to eventually consistent distributed systems. The Unity Catalog metastore does not offer a "read-your-writes" consistency guarantee for cross-replica queries. A query issued from the same session that performed the DDL will typically hit the primary and succeed, but queries from other sessions, warehouses, or workspaces may be routed to replicas.

### Detection Signal

Look for intermittent `TABLE_OR_VIEW_NOT_FOUND` errors in `system.access.audit` for tables that exist when queried directly, correlated with high DDL activity in the same time window:

```sql
WITH not_found_errors AS (
  SELECT
    event_time,
    REGEXP_EXTRACT(response.error_message, '`([^`]+)`\\.`([^`]+)`\\.`([^`]+)`', 0) AS missing_table,
    user_identity.email
  FROM system.access.audit
  WHERE action_name = 'executeStatement'
    AND response.error_message LIKE '%TABLE_OR_VIEW_NOT_FOUND%'
    AND event_date >= CURRENT_DATE - INTERVAL 1 DAY
),
ddl_rate AS (
  SELECT
    DATE_TRUNC('minute', event_time) AS minute,
    COUNT(*) AS ddl_per_minute
  FROM system.access.audit
  WHERE action_name IN ('createTable', 'createView', 'alterTable', 'createSchema')
    AND event_date >= CURRENT_DATE - INTERVAL 1 DAY
    AND response.status_code = 200
  GROUP BY 1
)
SELECT
  DATE_TRUNC('minute', e.event_time) AS minute,
  COUNT(*) AS not_found_errors,
  MAX(d.ddl_per_minute) AS ddl_rate
FROM not_found_errors e
LEFT JOIN ddl_rate d
  ON DATE_TRUNC('minute', e.event_time) = d.minute
GROUP BY 1
HAVING ddl_rate > 20
ORDER BY 1;
```

If `TABLE_OR_VIEW_NOT_FOUND` errors spike when DDL rate exceeds ~20 operations/minute, metastore replication lag is the likely cause.

### Correct Mitigation

**Immediate stabilization:**

1. Retry the query. It will almost certainly succeed on the next attempt as it may hit a different (up-to-date) replica or the original replica may have caught up:

   ```python
   import time

   def query_with_ddl_retry(spark, sql_text, max_retries=3, delay=5):
       """Retry queries that fail with TABLE_OR_VIEW_NOT_FOUND after recent DDL."""
       for attempt in range(max_retries):
           try:
               return spark.sql(sql_text)
           except Exception as e:
               if 'TABLE_OR_VIEW_NOT_FOUND' in str(e) and attempt < max_retries - 1:
                   print(f"Table not found (attempt {attempt + 1}), retrying in {delay}s...")
                   time.sleep(delay)
               else:
                   raise
   ```

2. If a CI/CD pipeline is causing the DDL burst, pause it until the current replication lag resolves (typically 1-2 minutes after the DDL burst stops).

3. For users experiencing failures, advise them to retry in 30-60 seconds. No session restart is needed (unlike DBX-020) — this is a metastore-level issue, not a session cache issue.

**Permanent fix:**

4. For CI/CD pipelines that create many tables, add a post-DDL verification step that confirms the table is visible before proceeding to dependent operations:

   ```python
   def create_table_and_verify(spark, create_sql, table_name, max_wait=60):
       """Create a table and wait until it's visible on all replicas."""
       spark.sql(create_sql)

       start = time.time()
       while time.time() - start < max_wait:
           try:
               spark.sql(f"DESCRIBE TABLE {table_name}")
               return True
           except Exception as e:
               if 'TABLE_OR_VIEW_NOT_FOUND' in str(e):
                   time.sleep(5)
               else:
                   raise
       raise TimeoutError(f"Table {table_name} not visible after {max_wait}s")
   ```

5. Batch DDL operations and add a settling delay between large DDL batches and the first read. Instead of creating 200 tables and immediately querying them, create them in batches of 20 with a 30-60 second settling pause between batches:

   ```python
   BATCH_SIZE = 20
   SETTLE_SECONDS = 30

   for i in range(0, len(tables_to_create), BATCH_SIZE):
       batch = tables_to_create[i:i + BATCH_SIZE]
       for table_ddl in batch:
           spark.sql(table_ddl)
       print(f"Created batch {i // BATCH_SIZE + 1}, settling for {SETTLE_SECONDS}s...")
       time.sleep(SETTLE_SECONDS)
   ```

6. Separate DDL-heavy operations from read-heavy operations in time. Schedule migration jobs and CI/CD deployments during off-peak hours when read traffic is low, reducing the chance of a read hitting a stale replica.

### Prevention

- **Monitor DDL rate.** Set up a daily alert that fires when DDL operations per minute exceed a threshold (e.g., 50/minute). Use the DDL rate query from the Investigation Path section.

- **Add retry logic to all cross-workspace queries.** Any pipeline that reads from a table in a different workspace should include retry logic with exponential backoff for `TABLE_OR_VIEW_NOT_FOUND` errors.

- **Rate-limit CI/CD DDL operations.** In DABs or Terraform pipelines, add a `depends_on` relationship or explicit sleep between DDL steps. Do not parallelize table creation across dozens of concurrent threads.

- **Use `CREATE TABLE IF NOT EXISTS` with a follow-up verify.** This pattern is idempotent and can be safely retried:

  ```sql
  CREATE TABLE IF NOT EXISTS prod_catalog.etl.daily_events_20240315 (
    event_id BIGINT,
    event_type STRING,
    event_timestamp TIMESTAMP
  )
  USING DELTA;

  -- Verify
  SELECT 1 FROM prod_catalog.etl.daily_events_20240315 LIMIT 1;
  ```

- **Document the eventual consistency model** for your team. Engineers who expect "create then immediately read" behavior will file false bug reports. Set the expectation that a 30-60 second settling window is normal after DDL bursts.

### Runbook Reference

Link to `runbooks/unity-catalog-metastore-replication.md` if available.

### Postmortem Notes

- The replication lag is not configurable. There is no tuning knob to reduce it. The only mitigation is to reduce DDL rate or add settling delays on the client side.

- `TABLE_OR_VIEW_NOT_FOUND` is also returned for genuinely missing tables, typos in table names, and permission issues (if the user lacks `USE CATALOG` or `USE SCHEMA`). Do not assume replication lag without first confirming the table exists and that DDL activity is elevated. The correlation with DDL rate is the distinguishing signal.

- Delta Sharing recipients are especially susceptible to this issue because their queries always hit the provider's metastore via an API layer that may route to any replica. If you are publishing tables via Delta Sharing, ensure a settling delay between creating/updating the share and notifying recipients.

- Serverless SQL warehouses may exhibit this behavior more frequently than classic warehouses because serverless infrastructure is distributed across more availability zones, increasing the chance that a query is routed to a replica that is not the primary.

- The `DESCRIBE TABLE` command is also subject to replication lag. Using it as a verification step works because you can retry it cheaply, but a single `DESCRIBE TABLE` immediately after `CREATE TABLE` is not guaranteed to succeed.

- In rare cases, replication lag can affect `DROP TABLE` visibility as well — a table may appear to still exist for a few seconds after being dropped. This is usually harmless but can cause confusion in cleanup scripts that check for table existence before dropping.

- Databricks support can provide metastore replication health metrics for your workspace if you open a support ticket. These metrics are not exposed in system tables.
