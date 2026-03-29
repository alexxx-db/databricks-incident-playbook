## [DBX-023] Tag Inheritance Override Collision — Policy Evaluates at Wrong Hierarchy Level

**Class:** unity_catalog
**Severity:** P2
**Databricks Components:** Unity Catalog, ABAC, Tags
**Cloud:** Both
**Reproducible:** Yes

---

### Symptom

A table's effective tag-based access control policy does not match expectations. A table resides in a catalog tagged `"environment:production"`. The schema containing the table has an overriding tag of `"environment:staging"`. An ABAC policy that grants access based on `"environment:production"` is either incorrectly granting access (the schema override should have restricted it) or incorrectly denying access (the catalog tag should have granted it).

The behavior varies by table and appears contradictory:

```
-- Table A: in catalog tagged 'production', schema tagged 'staging'
-- Expected: policy checking for 'production' should DENY (schema override to 'staging')
-- Actual: policy GRANTS access

-- Table B: in catalog tagged 'production', schema tagged 'staging', table tagged 'production'
-- Expected: policy checking for 'production' should GRANT (table override back to 'production')
-- Actual: policy DENIES access
```

Users report that the policy "doesn't work" but cannot articulate the pattern. Some tables in the same schema are accessible and others are not, despite appearing to have the same tag configuration.

### Initial Wrong Hypothesis

The ABAC policy is evaluating against the wrong tag. The engineer reviews the policy:

```sql
CREATE OR REPLACE FUNCTION env_access_policy(table_tags MAP<STRING, STRING>)
RETURNS BOOLEAN
RETURN table_tags['environment'] = 'production';
```

The policy correctly references the `environment` tag and checks for the value `production`. The engineer tests the function with a hardcoded map and it returns `TRUE` when `environment=production`. The policy syntax is not the issue.

The engineer then suspects tag propagation lag (similar to DBX-020) or tag value mismatches (similar to DBX-021). They check tag values using `HEX()` and confirm the values are byte-identical — no whitespace or case issues.

This hypothesis is wrong because the policy syntax and tag values are both correct. The problem is a fundamental misunderstanding of how tag inheritance interacts with policy binding level. Tags inherit downward (catalog -> schema -> table), but policies evaluate against the tag at their binding level, not the effective inherited tag at the queried object's level.

### Investigation Path

1. **Map the full tag hierarchy.** Query tags at every level to see the complete picture:

   ```sql
   SELECT 'catalog' AS level, tag_name, tag_value, catalog_name AS object
   FROM system.information_schema.catalog_tags WHERE tag_name = 'environment'
   UNION ALL
   SELECT 'schema', tag_name, tag_value, CONCAT(catalog_name, '.', schema_name)
   FROM system.information_schema.schema_tags WHERE tag_name = 'environment'
   UNION ALL
   SELECT 'table', tag_name, tag_value, CONCAT(catalog_name, '.', schema_name, '.', table_name)
   FROM system.information_schema.table_tags WHERE tag_name = 'environment'
   ORDER BY object, level;
   ```

   Results:

   ```
   level     tag_name      tag_value    object
   -------   -----------   ----------   ----------------------------------------
   catalog   environment   production   prod_catalog
   schema    environment   staging      prod_catalog.etl
   table     environment   production   prod_catalog.etl.approved_events
   schema    environment   production   prod_catalog.analytics
   ```

   This reveals the hierarchy: the catalog is tagged `production`, the `etl` schema overrides to `staging`, and one specific table (`approved_events`) overrides back to `production`. The `analytics` schema has its own `production` tag.

2. **Determine where the policy is bound.** Check the policy binding level:

   ```sql
   SELECT
     event_time,
     user_identity.email,
     action_name,
     request_params.securable_type,
     request_params.securable_full_name,
     request_params.policy_name
   FROM system.access.audit
   WHERE action_name IN ('applySecurityPolicy', 'createSecurityPolicy')
     AND request_params.policy_name LIKE '%env_access%'
   ORDER BY event_time DESC;
   ```

   The policy is bound at the **catalog level** (`prod_catalog`). This is the critical finding.

3. **Test the hypothesis.** If the policy is bound at the catalog level, it evaluates against the catalog's tag, not the schema's or table's tag. Verify by checking access patterns:

   ```sql
   -- Query a table in the 'etl' schema (schema overrides to 'staging')
   SELECT * FROM prod_catalog.etl.raw_events LIMIT 1;
   -- Result: ACCESS GRANTED (policy sees catalog tag 'production', ignores schema override)

   -- This is the counterintuitive behavior: the schema is tagged 'staging'
   -- but the policy bound at the catalog level sees 'production'
   ```

4. **Confirm the inheritance model.** Test with a table that has an explicit table-level tag:

   ```sql
   -- Table approved_events has table-level tag 'environment:production'
   -- Schema etl has schema-level tag 'environment:staging'
   -- Catalog prod_catalog has catalog-level tag 'environment:production'

   -- The policy is bound at catalog level, so it evaluates catalog tag = 'production'
   -- The table-level tag is irrelevant to this policy binding
   SELECT * FROM prod_catalog.etl.approved_events LIMIT 1;
   -- Result: ACCESS GRANTED (policy sees catalog tag, not table tag)
   ```

5. **Identify the conflicting expectations.** The team expected the following mental model:
   - Tags inherit downward: table inherits schema tag, which inherits catalog tag
   - A tag at a lower level overrides the parent level
   - The policy evaluates against the "effective" tag (the most specific override)

   The actual model is different:
   - Tags **do** inherit downward for display purposes
   - But a policy bound at level X evaluates the tag **at level X**, not the effective inherited tag
   - Schema-level overrides are invisible to catalog-level policies
   - Table-level overrides are invisible to catalog-level and schema-level policies

### Root Cause

Unity Catalog tag inheritance follows a specific precedence for tag visibility: table-level tags override schema-level tags, which override catalog-level tags. This is the inheritance model for how tags are displayed and queried.

However, the evaluation model for ABAC policies is different. When a policy is bound at a specific level (catalog, schema, or table), it evaluates the tag value at **that binding level only**. A policy bound at the catalog level evaluates the catalog's tag, regardless of whether schemas or tables beneath it have overriding tags.

The inheritance model for tags and the evaluation model for policies are not the same hierarchy:
- **Tags** inherit downward (parent to child)
- **Policies** evaluate at their binding level (not downward)

This means:
- A catalog-level policy checking for `"environment:production"` will always see `production` if the catalog is tagged `production`, even if every schema and table underneath is tagged `staging`.
- A schema-level policy checking for `"environment:staging"` will see `staging` for the `etl` schema, but will not see the table-level override of `production` on `approved_events`.
- Only a table-level policy will see the table's own tag.

This is counterintuitive because engineers expect tag inheritance and policy evaluation to follow the same "most specific wins" rule. They do not. This behavior is not prominently documented.

### Detection Signal

Compare effective tags at each level to identify hierarchies where overrides exist that may conflict with policy binding levels:

```sql
SELECT 'catalog' AS level, tag_name, tag_value, catalog_name AS object
FROM system.information_schema.catalog_tags WHERE tag_name = 'environment'
UNION ALL
SELECT 'schema', tag_name, tag_value, CONCAT(catalog_name, '.', schema_name)
FROM system.information_schema.schema_tags WHERE tag_name = 'environment'
UNION ALL
SELECT 'table', tag_name, tag_value, CONCAT(catalog_name, '.', schema_name, '.', table_name)
FROM system.information_schema.table_tags WHERE tag_name = 'environment'
ORDER BY object, level;
```

Specifically, look for cases where a child level has a different tag value than its parent — these are override collisions waiting to happen if a policy is bound at the parent level:

```sql
WITH catalog_tags AS (
  SELECT catalog_name, tag_value AS catalog_tag_value
  FROM system.information_schema.catalog_tags
  WHERE tag_name = 'environment'
),
schema_tags AS (
  SELECT catalog_name, schema_name, tag_value AS schema_tag_value
  FROM system.information_schema.schema_tags
  WHERE tag_name = 'environment'
),
table_tags AS (
  SELECT catalog_name, schema_name, table_name, tag_value AS table_tag_value
  FROM system.information_schema.table_tags
  WHERE tag_name = 'environment'
)
SELECT
  COALESCE(t.catalog_name, s.catalog_name, c.catalog_name) AS catalog_name,
  s.schema_name,
  t.table_name,
  c.catalog_tag_value,
  s.schema_tag_value,
  t.table_tag_value,
  CASE
    WHEN s.schema_tag_value IS NOT NULL AND s.schema_tag_value != c.catalog_tag_value
      THEN 'SCHEMA OVERRIDES CATALOG'
    WHEN t.table_tag_value IS NOT NULL AND t.table_tag_value != COALESCE(s.schema_tag_value, c.catalog_tag_value)
      THEN 'TABLE OVERRIDES PARENT'
    ELSE 'CONSISTENT'
  END AS override_status
FROM catalog_tags c
LEFT JOIN schema_tags s ON c.catalog_name = s.catalog_name
LEFT JOIN table_tags t ON s.catalog_name = t.catalog_name AND s.schema_name = t.schema_name
WHERE s.schema_tag_value != c.catalog_tag_value
   OR t.table_tag_value != COALESCE(s.schema_tag_value, c.catalog_tag_value)
ORDER BY catalog_name, schema_name, table_name;
```

Any row with `SCHEMA OVERRIDES CATALOG` or `TABLE OVERRIDES PARENT` is a potential policy evaluation mismatch if the ABAC policy is bound at a level above the override.

### Correct Mitigation

**Immediate stabilization:**

1. Audit the full tag hierarchy using the detection signal queries above. Document every tag at every level for the affected catalog.

2. Identify the policy binding level. If the policy is bound at the catalog level and schema-level overrides are needed, the policy must be rebound:

   ```sql
   -- Remove catalog-level policy binding
   -- (Use the Databricks REST API or UI — there is no SQL syntax for unbinding policies)
   ```

3. Rebind the policy at the level where the authoritative tag lives. If schema-level tags are the authoritative source, bind the policy at the schema level:

   ```sql
   -- Apply the policy at each schema that needs it
   -- This must be done per-schema, which is more granular but more accurate
   ```

**Permanent fix:**

4. Choose a single authoritative level for each tag and bind policies at that level. Document the decision:

   | Tag Name       | Authoritative Level | Policy Binding Level | Notes                                    |
   |----------------|--------------------|--------------------- |------------------------------------------|
   | environment    | schema             | schema               | Schemas define the environment boundary   |
   | data_classification | table         | table                | Classification varies per table           |
   | cost_center    | catalog            | catalog              | Cost center is org-level, not per-table   |

5. If table-level overrides are genuinely needed with a catalog-level policy, rewrite the policy to explicitly check all three levels with the correct precedence:

   ```sql
   CREATE OR REPLACE FUNCTION env_access_policy_v2(
     catalog_tags MAP<STRING, STRING>,
     schema_tags MAP<STRING, STRING>,
     table_tags MAP<STRING, STRING>
   )
   RETURNS BOOLEAN
   RETURN COALESCE(
     table_tags['environment'],
     schema_tags['environment'],
     catalog_tags['environment']
   ) = 'production';
   ```

   Note: This approach requires the policy function signature to accept tags from all three levels. Check Databricks documentation for your runtime version to confirm whether multi-level tag parameters are supported in policy functions.

6. If multi-level policy functions are not supported, flatten the tag hierarchy by removing parent-level tags and setting explicit tags at the leaf (table) level for every table:

   ```python
   # Flatten tag hierarchy: ensure every table has an explicit 'environment' tag
   tables = spark.sql("""
     SELECT
       t.catalog_name,
       t.schema_name,
       t.table_name,
       COALESCE(tt.tag_value, st.tag_value, ct.tag_value) AS effective_environment
     FROM system.information_schema.tables t
     LEFT JOIN system.information_schema.table_tags tt
       ON t.catalog_name = tt.catalog_name
       AND t.schema_name = tt.schema_name
       AND t.table_name = tt.table_name
       AND tt.tag_name = 'environment'
     LEFT JOIN system.information_schema.schema_tags st
       ON t.catalog_name = st.catalog_name
       AND t.schema_name = st.schema_name
       AND st.tag_name = 'environment'
     LEFT JOIN system.information_schema.catalog_tags ct
       ON t.catalog_name = ct.catalog_name
       AND ct.tag_name = 'environment'
     WHERE t.catalog_name = 'prod_catalog'
   """).collect()

   for row in tables:
       if row['effective_environment']:
           table_fqn = f"{row['catalog_name']}.{row['schema_name']}.{row['table_name']}"
           spark.sql(f"""
             ALTER TABLE {table_fqn}
             SET TAGS ('environment' = '{row['effective_environment']}')
           """)
           print(f"Set environment={row['effective_environment']} on {table_fqn}")
   ```

   Then bind the policy at the table level where the authoritative tag now lives.

### Prevention

- **Establish a tag governance policy** that specifies which tags are set at which level. If `environment` is a schema-level concern, forbid setting it at the catalog level. If `data_classification` is a table-level concern, do not set it at the schema level.

- **Run the override detection query** (from Detection Signal) as a weekly scheduled job. Alert when new tag overrides are introduced that conflict with existing policy binding levels.

- **Document the policy-tag interaction model** for your engineering team. The key insight — "policies evaluate at their binding level, not at the queried object's level" — is not intuitive and will cause repeat incidents if not documented.

- **Prefer flat tag hierarchies for ABAC-critical tags.** If a tag is used in an ABAC policy, set it explicitly at every level that matters rather than relying on inheritance. Inheritance is convenient for display but dangerous for access control.

- **Use Terraform or DABs to manage tag assignments.** Codify the expected tag values at each level in version-controlled configuration. This makes overrides visible in code review and prevents ad-hoc tag changes that introduce hierarchy conflicts:

  ```hcl
  resource "databricks_schema" "etl" {
    catalog_name = databricks_catalog.prod.name
    name         = "etl"

    # Explicitly set schema-level environment tag
    # This overrides the catalog-level tag — document why
    tags {
      environment = "staging"  # ETL schema uses staging credentials
    }
  }
  ```

### Runbook Reference

Link to `runbooks/unity-catalog-tag-hierarchy-audit.md` if available.

### Postmortem Notes

- The tag inheritance model and the policy evaluation model being different hierarchies is the core confusion. Most engineers assume "most specific tag wins" applies to policy evaluation, but it only applies to tag display/query results. Policies are evaluated at their binding level, full stop.

- There is no `SHOW EFFECTIVE TAGS` command in Unity Catalog that would show the resolved tag for a given table considering the full inheritance chain. The only way to see the effective tag is to query all three `information_schema` tag views and apply COALESCE logic manually.

- Removing a parent-level tag does not remove inherited tag visibility from child objects — it simply means children no longer inherit that tag. If a schema has its own `environment` tag and the catalog's `environment` tag is removed, the schema's tag remains unaffected.

- If you use tag inheritance for non-ABAC purposes (e.g., cost attribution, data lineage), changing the tag hierarchy to flatten it for ABAC may break those downstream consumers. Audit all tag consumers before restructuring.

- Policy binding changes (moving a policy from catalog-level to schema-level) are not atomic. During the transition, there is a window where the old binding is removed and the new binding is not yet active, potentially leaving tables unprotected. Plan the migration during a maintenance window and verify access controls immediately after.

- Databricks Runtime 15.0+ may introduce changes to how ABAC policies evaluate inherited tags. Check the release notes for your runtime version before assuming the behavior described in this playbook.
