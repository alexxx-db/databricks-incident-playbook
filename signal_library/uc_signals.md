# Unity Catalog Signals

Signals for permission propagation delays, tag inconsistencies, metastore replication lag, tag inheritance conflicts, ABAC policy mismatches, storage credential gaps, and external location failures.

---

### Grant Exists But Access Denied

**Log/Table/Metric:** `system.access.audit` logs, application error output
**Pattern:** `SHOW GRANTS` returns the expected privilege, but the subsequent operation returns `403` or `PERMISSION_DENIED` within 60 seconds
**Meaning:** A permission grant was recently applied but has not yet propagated to the serving layer. Unity Catalog grants are eventually consistent with propagation times typically under 60 seconds, but can lag up to 5 minutes during high-load periods or cross-region metastore configurations.
**Next Step:** Record the exact timestamp of the `GRANT` statement from audit logs. Wait 5 minutes and retry the operation. If it still fails after 5 minutes, check whether the grant was applied at the correct level (catalog/schema/table) and whether a DENY exists at a higher level that overrides it.
**Incident Classes:** DBX-020

---

### Intermittent TABLE_NOT_FOUND Across Workspaces

**Log/Table/Metric:** Query error logs, `system.access.audit`
**Pattern:** `TABLE_OR_VIEW_NOT_FOUND` for a table that exists when queried from the metastore-owning workspace but fails from a secondary workspace, with failures resolving spontaneously within minutes
**Meaning:** Metastore replication lag between the primary and secondary workspace bindings. The table metadata has not yet replicated to the workspace-local cache. This is more common immediately after table creation or `ALTER TABLE` operations.
**Next Step:** Confirm the table exists by querying from the metastore-owning workspace. Check the timestamp of the last DDL operation on the table (`DESCRIBE HISTORY`). If the DDL was within the last 10 minutes, wait and retry. If the issue persists beyond 10 minutes, open a Databricks support ticket referencing the metastore ID and workspace IDs involved.
**Incident Classes:** DBX-021

---

### Tag Value Case/Whitespace Variants

**Log/Table/Metric:** `system.information_schema.table_tags`, `system.information_schema.column_tags`
**Pattern:** SQL: `SELECT tag_name, tag_value, count(*) FROM system.information_schema.table_tags GROUP BY tag_name, tag_value HAVING tag_name IN (SELECT tag_name FROM system.information_schema.table_tags GROUP BY tag_name HAVING count(DISTINCT lower(trim(tag_value))) < count(DISTINCT tag_value))`
**Meaning:** The same logical tag has multiple value variants differing only in case or whitespace (e.g., `"PII"` vs `"pii"` vs `" PII "`). This causes ABAC policies that match on tag values to miss rows, creating silent data access gaps.
**Next Step:** Export the full list of variant values. Standardize them with `ALTER TABLE SET TAGS`. Update any ABAC policies that use exact string matching to use case-insensitive comparisons or enforce a tag value enum via governance policy.
**Incident Classes:** DBX-022

---

### Tag Inheritance Conflict Between Levels

**Log/Table/Metric:** `system.information_schema.table_tags`, `system.information_schema.schema_tags`, `system.information_schema.catalog_tags`
**Pattern:** A tag key exists at both schema-level and table-level with different values for a table within that schema
**Meaning:** When the same tag key is set at multiple levels (catalog, schema, table), the most specific level wins. However, if a policy references the tag expecting the schema-level value, it will get the table-level override instead. This creates a gap between intended and actual access control.
**Next Step:** Enumerate all tag keys that appear at multiple levels: compare `catalog_tags`, `schema_tags`, and `table_tags` for overlapping `tag_name` entries. Document the effective value at each table and verify it matches the intent of any ABAC policies referencing that tag.
**Incident Classes:** DBX-022

---

### ABAC Policy Denying Expected Access

**Log/Table/Metric:** `system.access.audit` (action: `generateTemporaryTableCredential`), user-reported access denial
**Pattern:** Audit log shows `result: DENY` with `policy_name` populated, but the user's attributes appear to match the policy condition
**Meaning:** The ABAC policy evaluation is not matching the expected user attribute to the expected tag value. Common causes: the user attribute is sourced from an identity provider claim that uses a different format, or the tag value has a case/whitespace variant (see Tag Value Variants signal).
**Next Step:** Retrieve the full policy definition. Check the exact user attribute value from `system.access.audit.user_identity` against the policy condition. Check the exact tag value on the object. Compare character-by-character if necessary (hidden unicode characters can cause mismatches).
**Incident Classes:** DBX-022, DBX-023

---

### Storage Credential Grant Missing for External Location

**Log/Table/Metric:** `system.access.audit`, external location creation/access errors
**Pattern:** `PERMISSION_DENIED.*storage credential.*CREATE_EXTERNAL_LOCATION` or read/write failures on an external location that exists
**Meaning:** The external location references a storage credential, but the principal attempting the operation does not have the required grant on that credential. The external location itself may have correct grants, but the underlying credential does not chain permissions.
**Next Step:** Run `SHOW GRANTS ON STORAGE CREDENTIAL <credential_name>`. Verify the principal (or a group it belongs to) has `CREATE_EXTERNAL_LOCATION` for location creation, or `READ_FILES`/`WRITE_FILES` for data access. Note that workspace-level admins do not automatically inherit storage credential grants.
**Incident Classes:** DBX-023

---

### External Location Overlapping Paths

**Log/Table/Metric:** `system.information_schema.external_locations`, error output
**Pattern:** Two external locations where one URL is a prefix of the other (e.g., `s3://bucket/data/` and `s3://bucket/data/subset/`)
**Meaning:** Overlapping external locations create ambiguity in permission resolution. A request to `s3://bucket/data/subset/file.parquet` could match either location, and the effective permissions depend on which location the resolver selects. This leads to intermittent access failures depending on path resolution order.
**Next Step:** List all external locations and sort by URL. Identify overlapping prefixes. Consolidate to non-overlapping paths or remove the more specific location if the broader one already has correct permissions.
**Incident Classes:** DBX-023

---

### Metastore Binding Mismatch After Workspace Migration

**Log/Table/Metric:** Workspace admin console, `system.access.audit`
**Pattern:** Queries return `METASTORE_NOT_FOUND` or tables visible in workspace A are invisible in workspace B, both nominally bound to the same metastore
**Meaning:** During workspace migration or metastore reassignment, the binding may not have completed cleanly. The workspace may still be pointing to the old metastore or may have a stale metastore cache.
**Next Step:** Verify the metastore binding via the Account Console API: `GET /api/2.1/unity-catalog/current-metastore-assignment`. Compare the returned metastore ID against the expected one. If mismatched, rebind using the Account Console. If matched, the issue is caching -- wait 15 minutes or restart the SQL warehouse.
**Incident Classes:** DBX-021

---

### Audit Log Shows Grant Followed by Immediate Revoke

**Log/Table/Metric:** `system.access.audit`
**Pattern:** SQL: `SELECT * FROM system.access.audit WHERE action_name = 'updatePermissions' AND timestamp BETWEEN <start> AND <end>` showing a `GRANT` and `REVOKE` for the same principal and object within 5 minutes
**Meaning:** An automated process or IaC pipeline (Terraform, Pulumi) is rapidly granting and then revoking permissions, likely due to a state drift reconciliation loop. Users experience intermittent access depending on the timing of their request relative to the grant/revoke cycle.
**Next Step:** Identify the source principal performing the grant/revoke pair from the audit log `user_identity` field. Check the IaC pipeline's state file for drift on the affected UC object. Pause the automation until the state is reconciled.
**Incident Classes:** DBX-020

---

### Securable Object Owner is Deleted Principal

**Log/Table/Metric:** `system.information_schema.tables`, `system.information_schema.schemata`
**Pattern:** SQL: `SELECT table_name, table_owner FROM system.information_schema.tables WHERE table_owner NOT IN (SELECT user_name FROM system.information_schema.users UNION SELECT group_name FROM system.information_schema.groups)`
**Meaning:** The owner of a UC securable is a principal that no longer exists (deleted user or deactivated service principal). Ownership controls who can grant/revoke permissions. With a deleted owner, no one can modify grants on this object unless a metastore admin intervenes.
**Next Step:** As metastore admin, run `ALTER TABLE <table> SET OWNER TO <valid_principal>` to reassign ownership. Audit other securables for orphaned owners. Implement a periodic check for orphaned ownership as a governance control.
**Incident Classes:** DBX-020, DBX-023

---

### Cross-Region Storage Credential Latency

**Log/Table/Metric:** Query execution time, `system.access.audit` (action: `generateTemporaryTableCredential`)
**Pattern:** `generateTemporaryTableCredential` duration > 5 seconds, correlated with the storage credential's cloud region differing from the workspace region
**Meaning:** Vending temporary credentials for cross-region storage adds network latency to every data access operation. This is not a permissions error but manifests as unexplained query slowness. Each file read requires a credential that must be fetched from the remote region.
**Next Step:** Verify the storage credential's cloud account and region. If the data must stay in the remote region, consider creating a workspace in that region. If the data can be moved, replicate it to a storage account co-located with the workspace.
**Incident Classes:** DBX-021, DBX-023

---

### Function Permission Missing for SQL UDF in View

**Log/Table/Metric:** Query failure output, `system.access.audit`
**Pattern:** `PERMISSION_DENIED.*function.*EXECUTE` when querying a view that internally calls a UC function
**Meaning:** The user has `SELECT` on the view but lacks `EXECUTE` on a UC function that the view references. View permissions do not transitively grant function permissions. This is a common gap when views are shared broadly but the underlying functions are not.
**Next Step:** Identify the function referenced in the view definition (`SHOW CREATE TABLE <view>`). Grant `EXECUTE` on the function to the same principals that have `SELECT` on the view. Consider creating a policy that audits for this permission gap.
**Incident Classes:** DBX-020
