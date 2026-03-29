## [DBX-050] DBU Attribution Gap from Model Serving Infrastructure Service Principals

**Class:** cost
**Severity:** P2
**Databricks Components:** Model Serving, Billing System Tables
**Cloud:** Both
**Reproducible:** Yes

---

### Symptom

Databricks billing shows higher DBU spend than the sum of all known workloads. The delta is consistent -- approximately 15-20% of total compute spend is unattributed. Finance asks engineering for an explanation. The gap is not a one-time anomaly; it appears every billing cycle and grows proportionally with the number of active model serving endpoints.

A finance review query shows the discrepancy:

```sql
SELECT
  usage_date,
  SUM(usage_quantity) AS total_dbus,
  SUM(CASE WHEN sku_name LIKE '%MODEL_SERVING%' THEN usage_quantity ELSE 0 END) AS serving_dbus
FROM system.billing.usage
WHERE usage_date >= CURRENT_DATE - 30
GROUP BY usage_date
ORDER BY usage_date DESC;
```

The `serving_dbus` column shows values 15-20% higher than what the team can attribute by summing known endpoint traffic. A cost attribution dashboard that joins `system.billing.usage` to `system.iam.service_principals` on `identity_metadata.run_as` silently drops these unattributed rows, making the dashboard total lower than the actual bill.

### Initial Wrong Hypothesis

The engineer suspects cloud provider billing lag or rounding. Databricks billing data and the cloud provider invoice use different aggregation windows, so a 15-20% discrepancy seems plausible as a timing issue. The engineer waits a full billing cycle to let the numbers reconcile.

This hypothesis is reasonable because billing lag between Databricks system tables and cloud provider invoices is a documented phenomenon. Small discrepancies (1-3%) are expected due to rounding and aggregation differences.

The hypothesis is wrong because the gap persists across multiple billing cycles and is proportional to model serving usage -- not random. Rounding errors would produce inconsistent, small deltas, not a steady 15-20% shortfall. The gap is also entirely concentrated in the `MODEL_SERVING` SKU, which is not consistent with a general billing timing issue.

### Investigation Path

1. **Quantify the gap.** Run a cost attribution query that groups by `identity_metadata.run_as`:

   ```sql
   SELECT
     identity_metadata.run_as AS principal,
     sku_name,
     SUM(usage_quantity) AS total_dbus
   FROM system.billing.usage
   WHERE usage_date >= CURRENT_DATE - 30
     AND sku_name LIKE '%MODEL_SERVING%'
   GROUP BY 1, 2
   ORDER BY total_dbus DESC;
   ```

   Several rows show `run_as` values in the format `sp_<UUID>` (e.g., `sp_3a7f2c91-8e4d-4b6a-a123-456789abcdef`). These do not match any known service principal in the workspace.

2. **Attempt to resolve the SPs.** Join against `system.iam.service_principals`:

   ```sql
   SELECT
     u.identity_metadata.run_as AS run_as_principal,
     sp.display_name,
     sp.application_id,
     SUM(u.usage_quantity) AS total_dbus
   FROM system.billing.usage u
   LEFT JOIN system.iam.service_principals sp
     ON u.identity_metadata.run_as = sp.application_id
   WHERE u.sku_name LIKE '%MODEL_SERVING%'
     AND u.usage_date >= CURRENT_DATE - 30
   GROUP BY 1, 2, 3
   ORDER BY total_dbus DESC;
   ```

   The rows with `sp_<UUID>` identities show `NULL` for both `display_name` and `application_id`. The LEFT JOIN finds no match. This is the moment the billing lag hypothesis is disproven -- the SPs generating cost genuinely do not exist in the IAM table.

3. **Cross-reference with model serving endpoints.** Use the billing usage metadata to find associated endpoints:

   ```sql
   SELECT
     u.usage_metadata.endpoint_name,
     u.identity_metadata.run_as,
     SUM(u.usage_quantity) AS dbus
   FROM system.billing.usage u
   LEFT JOIN system.iam.service_principals sp
     ON u.identity_metadata.run_as = sp.application_id
   WHERE u.sku_name LIKE '%MODEL_SERVING%'
     AND sp.application_id IS NULL
     AND u.usage_date >= CURRENT_DATE - 30
   GROUP BY 1, 2
   ORDER BY 3 DESC;
   ```

   The unattributed DBUs map to specific endpoint names. The endpoints are real -- they serve traffic. But the SP running them is an infrastructure-level principal not visible in the workspace IAM.

4. **Verify endpoint ownership via REST API.** For each unattributed endpoint, call the serving endpoint API:

   ```bash
   curl -s -H "Authorization: Bearer $DATABRICKS_TOKEN" \
     "$DATABRICKS_HOST/api/2.0/serving-endpoints/fraud-scoring-v2" | \
     jq '{name: .name, creator: .creator, last_updated_by: .last_updated_by}'
   ```

   Output:

   ```json
   {
     "name": "fraud-scoring-v2",
     "creator": "data-science-deploy@company.com",
     "last_updated_by": "data-science-deploy@company.com"
   }
   ```

   The `creator` field reveals the original owner. In several cases, the creator was a service account that has since been deleted or whose credentials were rotated, severing the identity chain between the endpoint's runtime SP and the workspace IAM.

### Root Cause

Databricks Model Serving endpoints create internal service principals for the serving infrastructure. These infrastructure SPs appear in `system.billing.usage` with auto-generated names in the format `sp_<UUID>`. They are used internally to manage the container orchestration, scaling, and request routing for the endpoint.

These infrastructure SPs are **not** registered in `system.iam.service_principals`, which only contains workspace-level service principals (those created by admins or via SCIM provisioning). When a cost attribution dashboard performs a `JOIN` between `system.billing.usage` and `system.iam.service_principals` on the `run_as` identity, the infrastructure SP rows fail the join and are silently dropped.

The problem is compounded when the endpoint's owning principal (the user or SP that created the endpoint) is deleted, deactivated, or has its credentials rotated. In these cases, the `identity_metadata.run_as` field in the billing record references an SP UUID that has no mapping to any identity -- workspace-level or otherwise. The usage record loses its attribution anchor entirely and appears as an anonymous cost center.

This behavior is not documented in the Databricks billing system tables reference. The implicit assumption in the documentation is that all `run_as` identities can be resolved via `system.iam.service_principals`, which is false for model serving infrastructure principals.

### Detection Signal

Look for MODEL_SERVING billing rows where the `run_as` identity does not resolve in the IAM service principals table:

```sql
SELECT
  u.usage_metadata.endpoint_name,
  u.identity_metadata.run_as,
  SUM(u.usage_quantity) AS dbus
FROM system.billing.usage u
LEFT JOIN system.iam.service_principals sp
  ON u.identity_metadata.run_as = sp.application_id
WHERE u.sku_name LIKE '%MODEL_SERVING%'
  AND sp.application_id IS NULL
  AND u.usage_date >= CURRENT_DATE - 30
GROUP BY 1, 2
ORDER BY 3 DESC;
```

If this query returns rows, you have unattributed model serving costs. The `endpoint_name` column tells you which endpoints are affected.

### Correct Mitigation

**Immediate stabilization:**

1. Identify all unattributed endpoints using the detection signal query above.

2. For each endpoint, retrieve the true owner using the REST API:

   ```bash
   for endpoint in $(databricks serving-endpoints list --output json | jq -r '.[].name'); do
     echo "=== $endpoint ==="
     databricks serving-endpoints get "$endpoint" --output json | \
       jq '{name: .name, creator: .creator, last_updated_by: .last_updated_by}'
   done
   ```

3. Build a manual resolution table that maps endpoint names to team owners:

   ```sql
   CREATE OR REPLACE TABLE cost_ops.endpoint_ownership (
     endpoint_name STRING,
     owner_team STRING,
     owner_email STRING,
     cost_center STRING,
     last_verified_date DATE
   );

   INSERT INTO cost_ops.endpoint_ownership VALUES
     ('fraud-scoring-v2', 'Data Science', 'data-science-deploy@company.com', 'CC-4200', CURRENT_DATE),
     ('recommendation-engine', 'ML Platform', 'ml-platform-sp@company.com', 'CC-3100', CURRENT_DATE);
   ```

4. Update the cost attribution dashboard to join on endpoint name as a fallback when the SP identity join fails:

   ```sql
   SELECT
     u.usage_date,
     COALESCE(sp.display_name, eo.owner_team, 'UNATTRIBUTED') AS cost_owner,
     COALESCE(eo.cost_center, 'UNKNOWN') AS cost_center,
     u.usage_metadata.endpoint_name,
     SUM(u.usage_quantity) AS dbus
   FROM system.billing.usage u
   LEFT JOIN system.iam.service_principals sp
     ON u.identity_metadata.run_as = sp.application_id
   LEFT JOIN cost_ops.endpoint_ownership eo
     ON u.usage_metadata.endpoint_name = eo.endpoint_name
   WHERE u.sku_name LIKE '%MODEL_SERVING%'
     AND u.usage_date >= CURRENT_DATE - 30
   GROUP BY 1, 2, 3, 4
   ORDER BY dbus DESC;
   ```

**Permanent fix:**

5. Establish a policy that all model serving endpoints must be created by a persistent, documented service principal with ownership tags. Never use personal user accounts to create production endpoints.

6. Tag all model serving endpoints with `team`, `cost_center`, and `owner` custom tags at creation time. These tags propagate to billing records independently of the SP identity chain.

7. Set up a scheduled job that scans for new unattributed endpoints weekly and alerts the FinOps team:

   ```sql
   SELECT
     u.usage_metadata.endpoint_name,
     u.identity_metadata.run_as,
     SUM(u.usage_quantity) AS dbus
   FROM system.billing.usage u
   LEFT JOIN system.iam.service_principals sp
     ON u.identity_metadata.run_as = sp.application_id
   LEFT JOIN cost_ops.endpoint_ownership eo
     ON u.usage_metadata.endpoint_name = eo.endpoint_name
   WHERE u.sku_name LIKE '%MODEL_SERVING%'
     AND sp.application_id IS NULL
     AND eo.endpoint_name IS NULL
     AND u.usage_date >= CURRENT_DATE - 7
   GROUP BY 1, 2
   HAVING SUM(u.usage_quantity) > 10;
   ```

### Prevention

- **Never rely solely on SP identity joins for cost attribution.** Always include a fallback join on `usage_metadata.endpoint_name` (or `job_id`, `warehouse_id`, etc.) to catch infrastructure-level SPs that are invisible to workspace IAM.

- **Maintain an endpoint ownership registry.** Create a Unity Catalog table mapping every model serving endpoint to a team and cost center. Populate it at endpoint creation time via CI/CD, not manually.

- **Use custom tags on endpoints.** Databricks model serving endpoints support custom tags. Add `team`, `cost_center`, and `owner` tags. These appear in `system.billing.usage` and provide attribution independent of the SP identity chain.

- **Do not delete service principals that own active endpoints.** Before deactivating or rotating an SP, verify it does not own any active model serving endpoints. Use the serving-endpoints list API to check.

- **Schedule a weekly cost attribution completeness check** that compares total MODEL_SERVING DBUs against attributed DBUs. Alert when the attribution rate drops below 95%.

### Runbook Reference

Link to `runbooks/cost-attribution-model-serving.md` if available.

### Postmortem Notes

- The `system.iam.service_principals` table only contains workspace-level SPs. Infrastructure SPs created by Databricks-managed services (model serving, serverless compute, etc.) are not included. This is not documented in the system tables reference as of early 2026.

- The `creator` and `last_updated_by` fields on the serving endpoint REST API response are the most reliable ownership signals. They survive SP deletion and credential rotation because they store the original identity string, not a foreign key to the IAM table.

- If an endpoint was created before custom tags were available, you can retroactively add tags via the API: `PATCH /api/2.0/serving-endpoints/<name>/tags`.

- The billing gap percentage correlates with the number of model serving endpoints, not their traffic volume. Even idle endpoints with provisioned throughput generate infrastructure SP billing records.

- This issue also affects Databricks Feature Serving endpoints, which use the same underlying infrastructure SP mechanism. If you use Feature Serving, include those endpoints in your attribution audit.

- Databricks support can map infrastructure SP UUIDs to their parent endpoints if needed, but this requires a support ticket and is not self-service.
