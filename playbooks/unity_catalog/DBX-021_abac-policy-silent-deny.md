## [DBX-021] ABAC Policy Silent Deny — Tag Value Case/Whitespace Mismatch

**Class:** unity_catalog
**Severity:** P2
**Databricks Components:** Unity Catalog, ABAC
**Cloud:** Both
**Reproducible:** Yes

---

### Symptom

A tag-based access control (ABAC) policy is in place that grants `SELECT` to users whose identity has a specific tag matching a table's `data_classification` tag. Some users with what appears to be the correct tag can access tagged tables. Others with apparently identical tags receive `PERMISSION_DENIED`:

```
Error in SQL statement: SecurityException: User 'finance_analyst@company.com' does not have
permission SELECT on table 'prod_catalog.finance.revenue_details'.
  PERMISSION_DENIED: Access denied by policy 'pii_data_access_policy'
  at com.databricks.unity.catalog.PolicyEvaluator.evaluate(PolicyEvaluator.java:87)
```

The affected users are in the same group and have the same role. The policy expression references the tag `data_classification` with value `PII: Restricted`. The admin verifies that both working and non-working users have this tag set on their identity. The policy syntax is reviewed and appears correct.

The issue is intermittent across users but consistent per user — the same user always fails or always succeeds. This rules out propagation timing issues and points to a data-level discrepancy.

### Initial Wrong Hypothesis

The policy syntax has a logic error. The engineer reviews the ABAC policy expression:

```sql
CREATE OR REPLACE FUNCTION pii_data_access_policy(table_tags MAP<STRING, STRING>)
RETURNS BOOLEAN
RETURN table_tags['data_classification'] = 'PII: Restricted';
```

The syntax is valid. The function correctly references the `data_classification` tag and checks for the value `PII: Restricted`. The engineer tests the policy function directly with a hardcoded map and it returns `TRUE`. The policy itself is not the problem.

The engineer then suspects that the affected users' identity tags are not being passed to the policy evaluator — perhaps a SCIM sync issue or an identity provider misconfiguration. They review the IdP configuration and SCIM logs and find no issues.

This hypothesis is wrong because the policy syntax is correct and identity tags are being passed correctly. The problem is that the tag values on the tables themselves are not identical across all tables — some have invisible differences in case or whitespace.

### Investigation Path

1. **Confirm the policy is correctly bound.** Verify which tables the policy applies to and that the binding is active:

   ```sql
   -- Check policy bindings
   SELECT *
   FROM system.access.audit
   WHERE action_name = 'createSecurityPolicy'
     OR action_name = 'applySecurityPolicy'
   ORDER BY event_time DESC
   LIMIT 20;
   ```

2. **Query the tag values directly from information_schema.** This is the key diagnostic step — examine the actual byte-level tag values across all tagged tables:

   ```sql
   SELECT
     tag_name,
     tag_value,
     LENGTH(tag_value) AS value_length,
     HEX(tag_value) AS value_hex,
     COUNT(*) AS object_count
   FROM system.information_schema.table_tags
   WHERE tag_name = 'data_classification'
   GROUP BY 1, 2
   ORDER BY 3 DESC;
   ```

   Results reveal the problem:

   ```
   tag_name              tag_value            value_length  value_hex                          object_count
   --------------------  -------------------  ------------  ---------------------------------  ------------
   data_classification   PII: Restricted      15            5049493A2052657374726963746564     142
   data_classification   PII:Restricted       14            5049493A52657374726963746564       37
   data_classification   pii: restricted      15            7069693A2072657374726963746564     12
   data_classification   PII: Restricted      16            5049493A20205265737472696374656420 3
   ```

   Four distinct tag values exist for what was assumed to be a single classification. The hex encoding reveals a trailing space on the fourth variant and a missing space after the colon on the second.

3. **Identify which tables have non-canonical tags.** Find the specific tables whose tag values do not match the policy predicate:

   ```sql
   SELECT
     catalog_name,
     schema_name,
     table_name,
     tag_value,
     HEX(tag_value) AS hex_value
   FROM system.information_schema.table_tags
   WHERE tag_name = 'data_classification'
     AND tag_value != 'PII: Restricted'
   ORDER BY catalog_name, schema_name, table_name;
   ```

4. **Trace the origin of the non-canonical tags.** Check audit logs to determine how the mismatched tags were set:

   ```sql
   SELECT
     event_time,
     user_identity.email,
     action_name,
     request_params.tag_name,
     request_params.tag_value,
     HEX(request_params.tag_value) AS hex_tag_value,
     source_ip_address,
     request_params.securable_full_name
   FROM system.access.audit
   WHERE action_name IN ('setTag', 'alterTableSetTags')
     AND request_params.tag_name = 'data_classification'
     AND event_time >= CURRENT_TIMESTAMP - INTERVAL 90 DAYS
   ORDER BY event_time DESC;
   ```

   The results show tags were set by three different mechanisms: Terraform (which trimmed whitespace), the Databricks UI (which preserved the space after the colon), and a REST API script (which used a lowercase variant). Each tool applied slightly different formatting to what the teams believed was the same value.

5. **Confirm that the failing tables are exactly the ones with non-canonical tags.** Cross-reference the user's failed queries with the tag mismatch list. Every `PERMISSION_DENIED` corresponds to a table with a non-canonical tag value.

### Root Cause

Unity Catalog ABAC tag matching is case-sensitive and whitespace-sensitive. A tag value of `"PII: Restricted"` does not match `"PII:Restricted"` (missing space) or `"pii: restricted"` (wrong case) or `"PII: Restricted "` (trailing space). The ABAC policy evaluator performs an exact string comparison — there is no normalization, trimming, or case folding.

Tag values are often set by different teams using different tooling. In this incident, three different mechanisms introduced three different variants:

- **Terraform** (`databricks_table` resource with `tags` block): The Terraform provider trims leading and trailing whitespace from tag values by default but preserves internal whitespace. It set `PII: Restricted` (canonical).
- **Databricks UI** (Catalog Explorer > Table > Tags): The UI preserves the exact string entered by the user, including trailing spaces if the user inadvertently typed one. It set `PII: Restricted ` (trailing space) on 3 tables.
- **REST API script** (Python `requests` calling `PATCH /api/2.1/unity-catalog/tables`): The script used a lowercase constant defined in a config file. It set `pii: restricted` on 12 tables and `PII:Restricted` (no space) on 37 tables due to a typo in the config.

The result: structurally identical policies with different effective access because of invisible whitespace or case differences in tag values. The policy is correct, the grants are correct, but the data (the tag values) is inconsistent.

### Detection Signal

Run this query weekly (or as a scheduled alert) to detect tag value fragmentation:

```sql
SELECT
  tag_name,
  tag_value,
  LENGTH(tag_value) AS value_length,
  HEX(tag_value) AS value_hex,
  COUNT(*) AS object_count
FROM system.information_schema.table_tags
WHERE tag_name IN ('data_classification', 'environment', 'pii_level', 'sensitivity')
GROUP BY 1, 2
ORDER BY tag_name, object_count DESC;
```

If any `tag_name` has more than one distinct `tag_value` that appears to be the "same" value, you have a normalization problem. The `HEX()` column makes invisible whitespace and encoding differences obvious.

### Correct Mitigation

**Immediate stabilization:**

1. Identify all non-canonical tag values and the tables they are attached to:

   ```sql
   SELECT
     CONCAT(catalog_name, '.', schema_name, '.', table_name) AS full_table_name,
     tag_value AS current_value,
     'PII: Restricted' AS canonical_value
   FROM system.information_schema.table_tags
   WHERE tag_name = 'data_classification'
     AND tag_value != 'PII: Restricted'
   ORDER BY full_table_name;
   ```

2. Correct the tag values on affected tables using `ALTER TABLE ... SET TAGS`:

   ```sql
   -- For each affected table, first unset the incorrect tag, then set the canonical value
   ALTER TABLE prod_catalog.finance.revenue_details
     UNSET TAGS ('data_classification');

   ALTER TABLE prod_catalog.finance.revenue_details
     SET TAGS ('data_classification' = 'PII: Restricted');
   ```

3. For bulk correction, generate the ALTER statements programmatically:

   ```python
   mismatched_tables = spark.sql("""
     SELECT CONCAT(catalog_name, '.', schema_name, '.', table_name) AS full_name
     FROM system.information_schema.table_tags
     WHERE tag_name = 'data_classification'
       AND tag_value != 'PII: Restricted'
   """).collect()

   for row in mismatched_tables:
       table = row['full_name']
       spark.sql(f"ALTER TABLE {table} UNSET TAGS ('data_classification')")
       spark.sql(f"ALTER TABLE {table} SET TAGS ('data_classification' = 'PII: Restricted')")
       print(f"Fixed: {table}")
   ```

4. After correction, wait 5-10 minutes for permission propagation (see DBX-020), then have affected users restart their SQL warehouse sessions and retry.

**Permanent fix:**

5. Create a scheduled tag governance enforcement job that runs daily, detects non-canonical tag values, and auto-corrects them:

   ```python
   # tag_governance_job.py — scheduled daily via Databricks Workflows

   CANONICAL_TAGS = {
       'data_classification': ['PII: Restricted', 'PII: Confidential', 'Public'],
       'environment': ['production', 'staging', 'development'],
   }

   for tag_name, valid_values in CANONICAL_TAGS.items():
       mismatched = spark.sql(f"""
         SELECT
           CONCAT(catalog_name, '.', schema_name, '.', table_name) AS full_name,
           tag_value
         FROM system.information_schema.table_tags
         WHERE tag_name = '{tag_name}'
           AND tag_value NOT IN ({','.join(f"'{v}'" for v in valid_values)})
       """).collect()

       for row in mismatched:
           table = row['full_name']
           current = row['tag_value']

           # Attempt to find the closest canonical match
           canonical = None
           for v in valid_values:
               if v.lower().replace(' ', '') == current.lower().replace(' ', ''):
                   canonical = v
                   break

           if canonical:
               spark.sql(f"ALTER TABLE {table} UNSET TAGS ('{tag_name}')")
               spark.sql(f"ALTER TABLE {table} SET TAGS ('{tag_name}' = '{canonical}')")
               print(f"CORRECTED: {table} '{current}' -> '{canonical}'")
           else:
               print(f"WARNING: {table} has unrecognized {tag_name}='{current}' — manual review required")
   ```

6. Do not broaden the ABAC policy to use `LIKE` or `ILIKE` matching as a workaround. This is a security regression — a policy that matches `%Restricted%` would also match a hypothetical tag value `Not Restricted` or `Restricted - Override`. Fix the data, not the policy.

### Prevention

- **Enforce tag values at write time.** Use a pre-commit validation step in Terraform CI/CD that checks tag values against an allowlist before applying.

- **Standardize on a single tagging mechanism.** If Terraform is the source of truth for table tags, disable manual tag editing in the UI via workspace permissions or document that UI-set tags will be overwritten by the governance job.

- **Add a tag normalization layer to the REST API.** If teams use the API directly, provide a shared library or wrapper that normalizes tag values (trim, lowercase, canonical spacing) before calling the UC API.

- **Schedule the tag fragmentation detection query** (from Detection Signal) as a daily alert. Alert if any tag name has more than the expected number of distinct values.

- **Document canonical tag values** in a central location (e.g., a Unity Catalog schema-level comment or a shared wiki page) so all teams reference the same source of truth.

### Runbook Reference

Link to `runbooks/unity-catalog-abac-tag-audit.md` if available.

### Postmortem Notes

- The `HEX()` function is the fastest way to diagnose invisible whitespace issues. `LENGTH()` alone can hint at trailing spaces but will not reveal encoding differences or non-breaking spaces (Unicode `\u00A0`), which `HEX()` will.

- Terraform's `databricks` provider (v1.30+) does not normalize tag values — it preserves the exact string from the `.tf` file. Earlier versions (pre-1.25) had a bug where trailing whitespace was silently trimmed. If your Terraform modules were written on an older version, upgrading the provider may re-introduce whitespace that was previously stripped.

- The Databricks UI Catalog Explorer does not show trailing whitespace in tag values. A tag value of `"PII: Restricted "` looks identical to `"PII: Restricted"` in the UI. The only way to detect the difference is via SQL (`information_schema.table_tags`) or the REST API.

- ABAC policies evaluate tag values as opaque strings. There is no collation setting or case-sensitivity toggle on tag matching. If you need case-insensitive matching, the only supported approach is to normalize the data — the policy engine does not support `LOWER()` or `TRIM()` in tag comparison expressions.

- If tags are also used for data lineage or compliance reporting (not just ABAC), tag value fragmentation will cause those downstream systems to produce inaccurate reports. The governance job should be considered a data quality control, not just a security fix.
