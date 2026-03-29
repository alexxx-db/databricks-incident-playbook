## [DBX-062] Silent Permission Overwrite on Bundle Deployment

**Class:** asset_bundles
**Severity:** P2
**Databricks Components:** Databricks Asset Bundles, Permissions, Unity Catalog
**Cloud:** Both
**Reproducible:** Yes

---

### Symptom

After a bundle deployment, users who previously had access to a job or dashboard lose their permissions. The deployment log shows success. No one on the team explicitly revoked any permissions. Users report errors when trying to access resources they could access yesterday:

```
Error: PERMISSION_DENIED: User 'analyst@company.com' does not have permission
  to access job 'weekly_revenue_report' (job_id: 8834201).
Required permission: CAN_VIEW
```

Multiple users across different teams report similar access loss within a short time window -- all correlated with a recent bundle deployment. The permissions were not explicitly removed by any admin action.

Checking the job's permission list in the UI shows only the permissions declared in the bundle YAML -- a subset of what was there before the deployment:

```
Before deployment:
  - data-engineering (CAN_MANAGE)
  - data-analytics (CAN_MANAGE_RUN)
  - analyst@company.com (CAN_VIEW)        <-- manually added
  - finance-reporting (CAN_VIEW)           <-- manually added
  - ml-team (CAN_MANAGE_RUN)              <-- manually added

After deployment:
  - data-engineering (CAN_MANAGE)
  - data-analytics (CAN_MANAGE_RUN)
```

The three manually-added permissions are gone.

### Initial Wrong Hypothesis

The engineer suspects that someone manually revoked the permissions, possibly as part of a quarterly access review or an accidental bulk permission change. The engineer checks the audit log for explicit revocation events:

```sql
SELECT
  event_time,
  user_identity.email,
  action_name,
  request_params,
  response.status_code
FROM system.access.audit
WHERE action_name IN ('changePermissions', 'removePermissions', 'updatePermissions')
  AND request_params.resourceId = '8834201'
  AND event_time >= CURRENT_DATE - 1
ORDER BY event_time DESC;
```

The query returns no results for `removePermissions`. There is no record of anyone explicitly revoking access. This rules out the manual revocation hypothesis.

However, the query does show `changePermissions` events correlated with the bundle deployment time -- but the `user_identity.email` is the CI/CD service principal, not a human admin. This is the signal that points to the bundle as the cause.

### Investigation Path

1. **Check the audit log for permission change events around the deploy time:**

   ```sql
   SELECT
     event_time,
     user_identity.email,
     action_name,
     request_params.resourceType,
     request_params.resourceId,
     response.status_code
   FROM system.access.audit
   WHERE action_name LIKE '%ermission%'
     AND event_time BETWEEN '2026-03-29T09:00:00' AND '2026-03-29T11:00:00'
     AND request_params.resourceId = '8834201'
   ORDER BY event_time;
   ```

   ```
   event_time                  | email                           | action_name       | resourceType | resourceId | status
   2026-03-29T10:14:22.000Z   | deploy-sp@company.com           | changePermissions | job          | 8834201    | 200
   ```

   A `changePermissions` event from the deploy service principal at the exact deploy time. This is not a removal -- it is a **set** operation that replaced the entire permission list.

2. **Retrieve the permission payload from the audit log.** The `request_params` contain the full permission set that was applied:

   ```sql
   SELECT
     event_time,
     request_params
   FROM system.access.audit
   WHERE action_name = 'changePermissions'
     AND request_params.resourceId = '8834201'
     AND event_time BETWEEN '2026-03-29T10:00:00' AND '2026-03-29T11:00:00';
   ```

   The `request_params` shows the permission payload sent by the bundle:

   ```json
   {
     "access_control_list": [
       {"group_name": "data-engineering", "permission_level": "CAN_MANAGE"},
       {"group_name": "data-analytics", "permission_level": "CAN_MANAGE_RUN"}
     ]
   }
   ```

   Only two entries. The three manually-added permissions are absent -- not because they were removed, but because the bundle set the permission list to exactly what was declared and nothing more.

3. **Inspect the bundle YAML to confirm the declared permissions:**

   ```yaml
   resources:
     jobs:
       weekly_revenue_report:
         name: "weekly_revenue_report"
         permissions:
           - group_name: "data-engineering"
             permission_level: CAN_MANAGE
           - group_name: "data-analytics"
             permission_level: CAN_MANAGE_RUN
   ```

   The bundle declares only two permissions. The three manually-added permissions (`analyst@company.com`, `finance-reporting`, `ml-team`) were never in the bundle YAML because they were granted ad-hoc through the UI after the initial deployment.

4. **Verify the behavior is declarative replacement, not additive.** Confirm by checking the Databricks permissions API behavior:

   ```bash
   # Get current permissions
   databricks permissions get jobs 8834201 --output json | jq '.access_control_list'
   ```

   The output shows only the two bundle-declared permissions. The `PUT` operation used by the bundle replaces the entire ACL, not appending to it.

### Root Cause

Databricks Asset Bundles use a **declarative model** for permissions. When `databricks bundle deploy` applies permissions, it calls the Databricks Permissions API with a `PUT` operation that sets the **entire** access control list to exactly what is declared in the bundle YAML. This is a replace operation, not an append.

Any permission that exists on the resource but is **not** declared in the bundle YAML is removed during deployment. The bundle does not distinguish between "a permission I intentionally omitted" and "a permission that was added outside of my control." From the bundle's perspective, the declared permissions are the desired state, and everything else is drift to be corrected.

This behavior is consistent with infrastructure-as-code principles (declared state = desired state), but it causes problems when permissions are managed through a hybrid approach -- some in the bundle, some manually through the UI. Every bundle deployment silently removes the manually-managed permissions.

The permission removal does not generate a `removePermissions` audit event. It generates a `changePermissions` event because the API call is a PUT (set), not a DELETE (remove). This is why searching the audit log for explicit revocation events finds nothing.

### Detection Signal

In `system.access.audit`, look for permission change events correlated with bundle deploy timestamps. If permissions are reduced immediately after a deploy, the bundle is the cause:

```sql
WITH deploy_events AS (
  SELECT
    event_time AS deploy_time,
    request_params.resourceId AS resource_id
  FROM system.access.audit
  WHERE action_name = 'changePermissions'
    AND user_identity.email LIKE '%deploy%'
    AND event_time >= CURRENT_DATE - 7
)
SELECT
  d.deploy_time,
  d.resource_id,
  a.event_time AS access_denied_time,
  a.user_identity.email AS denied_user,
  a.action_name,
  a.response.error_message
FROM deploy_events d
JOIN system.access.audit a
  ON a.request_params.resourceId = d.resource_id
  AND a.response.status_code = 403
  AND a.event_time BETWEEN d.deploy_time AND d.deploy_time + INTERVAL 24 HOURS
ORDER BY d.deploy_time, a.event_time;
```

This query finds cases where a deployment changed permissions and users subsequently received 403 errors on the same resource.

Additionally, create a pre-deploy permission audit:

```bash
# Compare current permissions against bundle-declared permissions
JOB_ID=8834201
CURRENT=$(databricks permissions get jobs $JOB_ID --output json | \
  jq -r '.access_control_list[] | "\(.group_name // .user_name) = \(.all_permissions[].permission_level)"' | sort)

BUNDLE=$(databricks bundle validate -t production --output json | \
  jq -r '.resources.jobs.weekly_revenue_report.permissions[] | "\(.group_name // .user_name) = \(.permission_level)"' | sort)

WILL_BE_REMOVED=$(comm -23 <(echo "$CURRENT") <(echo "$BUNDLE"))
if [ -n "$WILL_BE_REMOVED" ]; then
  echo "WARNING: The following permissions will be REMOVED by this deployment:"
  echo "$WILL_BE_REMOVED"
fi
```

### Correct Mitigation

**Immediate stabilization:**

1. Re-grant the lost permissions manually through the UI or CLI:

   ```bash
   databricks permissions update jobs 8834201 --json '{
     "access_control_list": [
       {"user_name": "analyst@company.com", "permission_level": "CAN_VIEW"},
       {"group_name": "finance-reporting", "permission_level": "CAN_VIEW"},
       {"group_name": "ml-team", "permission_level": "CAN_MANAGE_RUN"}
     ]
   }'
   ```

   Note: use `PATCH` (update) not `PUT` (set) to add permissions without replacing existing ones. The CLI `permissions update` command uses PATCH semantics.

2. Verify the permissions are restored:

   ```bash
   databricks permissions get jobs 8834201 --output json | \
     jq '.access_control_list[] | {principal: (.group_name // .user_name), level: .all_permissions[].permission_level}'
   ```

3. Notify affected users that their access has been restored.

**Permanent fix:**

4. Add all required permissions to the bundle YAML so they are not dropped on the next deployment:

   ```yaml
   resources:
     jobs:
       weekly_revenue_report:
         name: "weekly_revenue_report"
         permissions:
           - group_name: "data-engineering"
             permission_level: CAN_MANAGE
           - group_name: "data-analytics"
             permission_level: CAN_MANAGE_RUN
           - user_name: "analyst@company.com"
             permission_level: CAN_VIEW
           - group_name: "finance-reporting"
             permission_level: CAN_VIEW
           - group_name: "ml-team"
             permission_level: CAN_MANAGE_RUN
   ```

5. Adopt a strict policy: **all permissions must be managed through the bundle.** Communicate to all teams that manually-granted permissions will be removed on the next deployment. Create a process for teams to request permission additions via pull request to the bundle YAML.

6. Implement a pre-deploy check that compares current permissions against the bundle's declared permissions and warns if any will be removed:

   ```bash
   #!/bin/bash
   # pre_deploy_permission_check.sh

   BUNDLE_FILE="validate_production.json"
   databricks bundle validate -t production --output json > "$BUNDLE_FILE"

   # For each job in the bundle, compare current vs declared permissions
   for job_name in $(jq -r '.resources.jobs | keys[]' "$BUNDLE_FILE"); do
     JOB_ID=$(databricks jobs list --output json | \
       jq -r ".[] | select(.settings.name == \"$job_name\") | .job_id")

     if [ -z "$JOB_ID" ] || [ "$JOB_ID" == "null" ]; then
       continue  # New job, no existing permissions to check
     fi

     CURRENT_PERMS=$(databricks permissions get jobs "$JOB_ID" --output json | \
       jq -r '.access_control_list[] | "\(.group_name // .user_name // .service_principal_name)"' | sort)

     BUNDLE_PERMS=$(jq -r ".resources.jobs.\"$job_name\".permissions[]? | \
       .group_name // .user_name // .service_principal_name" "$BUNDLE_FILE" | sort)

     WILL_LOSE=$(comm -23 <(echo "$CURRENT_PERMS") <(echo "$BUNDLE_PERMS"))

     if [ -n "$WILL_LOSE" ]; then
       echo "WARNING: Job '$job_name' (ID: $JOB_ID) - These principals will LOSE access:"
       echo "$WILL_LOSE"
       echo "Add them to the bundle YAML or accept the removal."
       REMOVALS_FOUND=true
     fi
   done

   if [ "$REMOVALS_FOUND" = true ]; then
     echo ""
     echo "Permission removals detected. Review and approve before deploying."
     exit 1
   fi
   ```

7. Add this check to the CI/CD pipeline as a required gate before `databricks bundle deploy`.

### Prevention

- **Manage all permissions through the bundle.** This is the single most important prevention measure. If all permissions are in the YAML, there is no discrepancy to cause loss.

- **Prohibit manual permission grants on bundle-managed resources.** Communicate clearly that any permission added through the UI will be removed on the next deployment. Create a pull-request-based workflow for permission requests.

- **Implement a pre-deploy permission audit in CI/CD.** Compare current workspace permissions against the bundle's declared permissions before every deploy. Fail the pipeline if permissions would be removed without explicit approval.

- **Use groups instead of individual users in permission declarations.** Managing group membership (in your identity provider) is easier than managing individual user permissions in YAML. Adding a user to a group does not require a bundle redeployment.

- **Tag bundle-managed resources in the workspace.** Add a `managed_by: asset_bundle` tag to resources so that users and admins know not to add manual permissions.

- **Consider separating permission management from resource deployment.** If your organization requires hybrid permission management, use a separate Terraform or script-based process for permissions that uses `PATCH` (additive) semantics instead of `PUT` (declarative) semantics.

### Runbook Reference

Link to `runbooks/bundle-permission-management.md` if available.

### Postmortem Notes

- The `PUT` vs `PATCH` distinction is critical. `databricks bundle deploy` uses `PUT` (replace entire ACL). The `databricks permissions update` CLI command uses `PATCH` (add/modify without removing). If you need to add permissions outside the bundle, use `PATCH` and be aware they will be removed on the next bundle deploy.

- The bundle does not have a concept of "unmanaged permissions" or "permission exemptions." There is no way to tell the bundle "keep whatever permissions exist and add these." The declared permissions are always the complete desired state.

- This behavior also applies to dashboard permissions, cluster policy permissions, and any other resource type that supports permissions in the bundle YAML.

- If you use Unity Catalog grants (e.g., `GRANT SELECT ON TABLE`), those are managed separately from workspace-level permissions and are **not** affected by bundle deployments. UC grants are additive and persist across bundle deploys. Only workspace-level object permissions (jobs, clusters, dashboards) are subject to the declarative overwrite.

- The `changePermissions` audit event records the **new** permission state, not a diff. To determine what was removed, you need to compare the event payload against the previous state, which requires storing permission snapshots over time.

- Teams migrating from manual permission management to bundle-managed permissions should perform a one-time audit: export all current permissions for bundle-managed resources and add them to the YAML before the first bundle deploy. Use this script to export:

  ```bash
  databricks permissions get jobs $JOB_ID --output json | \
    jq '.access_control_list[] | {
      group_name: .group_name,
      user_name: .user_name,
      service_principal_name: .service_principal_name,
      permission_level: .all_permissions[0].permission_level
    } | del(.[] | nulls)'
  ```

- If a service principal that owns a bundle-managed job is deactivated, the next bundle deploy by a different principal may change the job owner. This compounds the permission issue because the new owner may have different default permissions.

- As of early 2026, there is no `--additive-permissions` or `--preserve-external-permissions` flag for `databricks bundle deploy`. The declarative replace behavior is the only supported model. Plan your permission management strategy accordingly.
