## [DBX-020] Permission Propagation Failure — Grant Exists but Access Denied

**Class:** unity_catalog
**Severity:** P2
**Databricks Components:** Unity Catalog, SQL Warehouse
**Cloud:** Both
**Reproducible:** Partially

---

### Symptom

A user reports they cannot read a table they were just granted access to. The granting admin confirms the grant exists using `SHOW GRANTS`:

```sql
SHOW GRANTS ON TABLE prod_catalog.analytics.customer_orders;
```

```
principal              action_type   catalog    schema      table
---------------------  -----------   --------   ---------   ----------------
data_analysts          SELECT        prod_catalog analytics  customer_orders
```

The grant is clearly present. However, the user's query immediately returns `PERMISSION_DENIED`:

```
Error in SQL statement: SecurityException: User 'analyst@company.com' does not have
permission SELECT on table 'prod_catalog.analytics.customer_orders'.
  PERMISSION_DENIED
  at com.databricks.unity.catalog.SecurityCheckRunner.check(SecurityCheckRunner.java:142)
```

The user retries the query several times over a 2-minute window. The error persists identically. The granting admin re-checks `SHOW GRANTS` — the grant is still there. The user can access other tables in the same schema that were granted earlier.

### Initial Wrong Hypothesis

The grant was applied at the wrong level. The engineer suspects the user was granted access at the table level but needs schema-level or catalog-level `USE` permissions to traverse the namespace. This is a reasonable first guess — Unity Catalog requires `USE CATALOG` and `USE SCHEMA` permissions in addition to object-level grants for a query to succeed.

The engineer proceeds to grant at multiple levels:

```sql
GRANT USE CATALOG ON CATALOG prod_catalog TO `data_analysts`;
GRANT USE SCHEMA ON SCHEMA prod_catalog.analytics TO `data_analysts`;
GRANT SELECT ON TABLE prod_catalog.analytics.customer_orders TO `data_analysts`;
```

The user retries immediately. The issue persists. The engineer then suspects a group membership problem — perhaps the user is not actually in the `data_analysts` group. They verify group membership in the identity provider and confirm the user is present. The issue still persists.

This hypothesis is wrong because the grants and group membership were correct all along. The problem is temporal, not structural.

### Investigation Path

1. **Verify the grant exists at all levels.** Confirm that `USE CATALOG`, `USE SCHEMA`, and `SELECT` grants are all in place:

   ```sql
   SHOW GRANTS ON CATALOG prod_catalog;
   SHOW GRANTS ON SCHEMA prod_catalog.analytics;
   SHOW GRANTS ON TABLE prod_catalog.analytics.customer_orders;
   ```

   All grants are present. This eliminates the namespace traversal hypothesis.

2. **Check the user's group membership from the UC perspective.** The identity provider shows the user in the group, but UC syncs group membership via SCIM. Check whether the SCIM sync has propagated:

   ```sql
   SELECT *
   FROM system.access.audit
   WHERE action_name IN ('updateGroup', 'addPrincipalToGroup')
     AND request_params.group_name = 'data_analysts'
     AND event_time >= CURRENT_TIMESTAMP - INTERVAL 1 HOUR
   ORDER BY event_time DESC;
   ```

   If the user was recently added to the group, the SCIM sync may not have completed. In this case, the group membership is stale in UC. However, in this incident, the user had been in the group for weeks — so this is not the cause.

3. **Check when the grant was applied.** Query the audit log for the grant event:

   ```sql
   SELECT
     event_time,
     user_identity.email AS granter,
     action_name,
     request_params.securable_type,
     request_params.securable_full_name,
     request_params.principal,
     request_params.privileges
   FROM system.access.audit
   WHERE action_name = 'updatePermissions'
     AND request_params.securable_full_name LIKE '%customer_orders%'
     AND event_time >= CURRENT_TIMESTAMP - INTERVAL 1 HOUR
   ORDER BY event_time DESC;
   ```

   The grant was applied 3 minutes before the user's first failed query. This is the key signal.

4. **Check the user's SQL warehouse session.** The user has been connected to a SQL warehouse with an active session since before the grant was applied. Query the warehouse session history:

   ```sql
   SELECT
     event_time,
     user_identity.email,
     request_params.warehouse_id,
     action_name,
     response.status_code
   FROM system.access.audit
   WHERE user_identity.email = 'analyst@company.com'
     AND action_name IN ('startWarehouse', 'createSession', 'executeStatement')
     AND event_time >= CURRENT_TIMESTAMP - INTERVAL 2 HOURS
   ORDER BY event_time;
   ```

   The session was established 45 minutes before the grant. The session's permission cache was populated at session start and has not been refreshed.

5. **Ask the user to disconnect and reconnect.** The user terminates their SQL warehouse connection, reconnects, and the query succeeds immediately. This confirms the cache hypothesis.

### Root Cause

Unity Catalog uses an eventually consistent permission propagation model. When a grant is applied, the change is written to the UC metastore immediately (which is why `SHOW GRANTS` reflects it), but the grant must propagate to compute-plane permission caches before queries will honor it. In large workspaces with 100K+ securable objects, this propagation can take 2-10 minutes.

Additionally, SQL warehouse sessions hold a cached permission state that is populated at session start (or at the time of the session's last token refresh). This cache is not invalidated when new grants are applied — the warehouse has no push-based notification from the UC metastore for permission changes. The cache refreshes on session restart or when the authentication token is rotated, whichever comes first.

Both factors compound in this incident: the UC metastore-to-compute propagation had not completed, and even if it had, the user's existing SQL warehouse session was holding a stale permission snapshot. The grant was real, but the cache was stale at two layers.

This behavior is documented in general terms in the Databricks Unity Catalog permissions model documentation, but the specific cache TTL and propagation delay characteristics are not published. The 2-10 minute range is based on observed behavior in large production workspaces.

### Detection Signal

Look for `PERMISSION_DENIED` errors in `system.access.audit` that occur within 10 minutes of a corresponding `updatePermissions` event for the same principal and securable:

```sql
WITH recent_grants AS (
  SELECT
    request_params.principal AS principal,
    request_params.securable_full_name AS securable,
    event_time AS grant_time
  FROM system.access.audit
  WHERE action_name = 'updatePermissions'
    AND event_date >= CURRENT_DATE - INTERVAL 1 DAY
),
recent_denials AS (
  SELECT
    user_identity.email AS user_email,
    request_params.securable_full_name AS securable,
    event_time AS denial_time,
    response.error_message
  FROM system.access.audit
  WHERE action_name = 'executeStatement'
    AND response.status_code != 200
    AND response.error_message LIKE '%PERMISSION_DENIED%'
    AND event_date >= CURRENT_DATE - INTERVAL 1 DAY
)
SELECT
  d.user_email,
  d.securable,
  g.grant_time,
  d.denial_time,
  TIMESTAMPDIFF(SECOND, g.grant_time, d.denial_time) AS seconds_after_grant
FROM recent_denials d
JOIN recent_grants g
  ON d.securable = g.securable
WHERE d.denial_time BETWEEN g.grant_time AND g.grant_time + INTERVAL 15 MINUTES
ORDER BY d.denial_time DESC;
```

If this query returns results, the denials are almost certainly caused by propagation lag, not missing grants.

### Correct Mitigation

**Immediate stabilization:**

1. Have the user terminate their SQL warehouse session completely (disconnect from the warehouse, not just cancel the query) and start a new session. In the Databricks SQL editor, this means closing the connection and reopening it, or switching to a different warehouse and back.

2. If the user is connecting via JDBC/ODBC, they must close and reopen the connection. Connection pooling frameworks may reuse the stale session — ensure the pool is flushed:

   ```python
   # For databricks-sql-connector
   connection.close()
   # Wait 10 seconds for propagation
   import time
   time.sleep(10)
   connection = sql.connect(
       server_hostname=hostname,
       http_path=http_path,
       access_token=token
   )
   ```

3. If the issue persists after a new session and 10+ minutes have elapsed since the grant, check whether the table resides in an external location with a separate storage credential. The user may have UC-level access but the storage credential grant may be missing:

   ```sql
   DESCRIBE DETAIL prod_catalog.analytics.customer_orders;
   -- Check the 'location' field for external location path

   SHOW GRANTS ON EXTERNAL LOCATION `<location_name>`;
   SHOW GRANTS ON STORAGE CREDENTIAL `<credential_name>`;
   ```

4. For ABAC/tag-based grants, confirm the tag on the table matches the policy predicate exactly. Tag matching is case-sensitive:

   ```sql
   SELECT tag_name, tag_value
   FROM system.information_schema.table_tags
   WHERE catalog_name = 'prod_catalog'
     AND schema_name = 'analytics'
     AND table_name = 'customer_orders';
   ```

**Permanent fix:**

5. For automated pipelines using service principals, build a permission verification step into the grant workflow:

   ```python
   import time

   def grant_and_verify(spark, principal, table, max_retries=6, delay=10):
       spark.sql(f"GRANT SELECT ON TABLE {table} TO `{principal}`")
       for attempt in range(max_retries):
           time.sleep(delay)
           try:
               # Test with the principal's context if possible
               grants = spark.sql(f"SHOW GRANTS `{principal}` ON TABLE {table}")
               if grants.count() > 0:
                   return True
           except Exception:
               pass
       raise TimeoutError(f"Grant not propagated after {max_retries * delay}s")
   ```

6. Do not revoke and re-grant as a troubleshooting step. Revoking introduces its own propagation delay, and the user may briefly have access revoked even after the re-grant completes — doubling the problem window.

### Prevention

- **Apply grants at schema or catalog level** where possible, especially for service accounts and job principals. Object-level grants at scale create propagation lag proportional to the number of securable objects in the workspace. A single `GRANT SELECT ON SCHEMA` propagates as one permission change; granting on 500 tables propagates as 500 changes.

- **Build propagation delay into CI/CD pipelines.** When Terraform or DABs apply permission changes, add a post-grant settling step of 60 seconds before any dependent job runs.

- **Monitor permission propagation lag** with a synthetic canary. Schedule a job that grants a test principal access to a canary table, then immediately queries it, measuring the time to first successful read:

  ```sql
  -- Canary grant (run from admin context)
  GRANT SELECT ON TABLE ops.monitoring.permission_canary TO `canary_principal`;

  -- Canary read (run from canary_principal context)
  -- Measure latency from grant to first successful SELECT
  SELECT COUNT(*) FROM ops.monitoring.permission_canary;
  ```

- **Set up an alert** on `PERMISSION_DENIED` audit log entries that correlate with recent grants, using the detection signal query above.

### Runbook Reference

Link to `runbooks/unity-catalog-permission-propagation.md` if available.

### Postmortem Notes

- The propagation delay is not fixed — it varies with workspace load and the number of securable objects in the metastore. Workspaces with under 10K objects typically see sub-30-second propagation. Workspaces with 100K+ objects can see delays up to 10 minutes.

- SQL warehouse sessions do not expose their permission cache state. There is no API or diagnostic endpoint to check when a session last refreshed its permissions. The only reliable fix is session restart.

- Interactive clusters (notebooks) also cache permissions, but their cache TTL is generally shorter than SQL warehouse sessions because notebook commands trigger more frequent credential refreshes.

- If the user is a workspace admin, they bypass UC permission checks entirely. Granting workspace admin to "fix" a permission issue is a common anti-pattern that masks the real problem and creates a security gap.

- SCIM group sync propagation is a separate pipeline from UC permission propagation. If a user was recently added to a group via SCIM, the total delay is SCIM sync time (up to 40 minutes for large IdPs) plus UC permission propagation time (2-10 minutes). These are additive, not concurrent.

- Databricks Runtime 14.0+ includes improvements to permission cache refresh frequency on serverless SQL warehouses, but the behavior on classic and pro warehouses remains unchanged.
