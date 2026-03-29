## [DBX-060] Databricks Asset Bundle Deploy Partial Failure with Exit Code 0

**Class:** asset_bundles
**Severity:** P2
**Databricks Components:** Databricks Asset Bundles, Jobs, Permissions, Cluster Policies
**Cloud:** Both
**Reproducible:** Yes

---

### Symptom

`databricks bundle deploy` exits with success (exit code 0) but some resources are missing from the workspace. Jobs exist but clusters are not configured. Or: cluster policies deployed but permissions were not applied. The deployment log on stdout shows completion messages for most resources, but the workspace state does not match the expected bundle configuration.

An engineer notices the problem when a job fails in production:

```
Error: Run failed with state INTERNAL_ERROR.
Cluster configuration is missing for task 'ingest_raw_data'.
No cluster_id, new_cluster, or job_cluster_key specified.
```

The bundle YAML clearly defines a `job_cluster_key` for this task. Re-running `databricks bundle deploy` produces the same result: exit code 0, but the cluster configuration is still missing from the job.

Checking the deploy output more carefully reveals a warning buried in stderr:

```
2026-03-29T10:14:23.412Z  WARN  deploy: Failed to apply resource: cluster_policy "etl-standard-policy"
  Error: INVALID_PARAMETER_VALUE: custom_tags must be a map of string to string.
  Skipping resource and continuing deployment.

2026-03-29T10:14:23.891Z  WARN  deploy: Failed to apply permissions for job "daily_ingest_pipeline"
  Error: RESOURCE_DOES_NOT_EXIST: Group 'data-engineering-prod' does not exist.
  Skipping permissions and continuing deployment.
```

These warnings were on stderr, not stdout. The CI/CD pipeline only checked stdout and exit code.

### Initial Wrong Hypothesis

The engineer suspects the deployment did not run or was cached. The CI/CD pipeline shows a green build, so the engineer re-runs the deployment manually, expecting fresh resources to be created. The result is identical: exit code 0, jobs exist, but cluster config and permissions are incomplete.

Adding the `--force` flag is the next attempt, hoping it will force re-creation of all resources. The deploy runs again with `--force`, producing the same partial result. The `--force` flag retries failed resources but does not fix the underlying errors -- the cluster policy JSON is still invalid, and the group still does not exist in the target workspace.

This hypothesis is wrong because the deployment did execute successfully for most resources. The problem is not that the deployment did not run but that it partially succeeded and reported overall success despite individual resource failures.

### Investigation Path

1. **Re-run the deploy and capture both stdout and stderr.** This is the critical first step that most CI/CD pipelines miss:

   ```bash
   databricks bundle deploy -t production 2>&1 | tee deploy_full_output.log
   echo "Exit code: $?"
   ```

   Or capture them separately:

   ```bash
   databricks bundle deploy -t production > deploy_stdout.log 2> deploy_stderr.log
   echo "Exit code: $?"
   ```

   The stderr file reveals the resource-level failures that were invisible in the CI/CD pipeline.

2. **Identify which resources failed.** Parse stderr for `WARN` and `Error` lines:

   ```bash
   grep -E "WARN|Error:" deploy_stderr.log
   ```

   ```
   WARN  deploy: Failed to apply resource: cluster_policy "etl-standard-policy"
   Error: INVALID_PARAMETER_VALUE: custom_tags must be a map of string to string.
   WARN  deploy: Failed to apply permissions for job "daily_ingest_pipeline"
   Error: RESOURCE_DOES_NOT_EXIST: Group 'data-engineering-prod' does not exist.
   ```

3. **Diagnose each failure individually.**

   For the cluster policy failure -- inspect the bundle YAML:

   ```yaml
   # databricks.yml
   resources:
     cluster_policies:
       etl-standard-policy:
         definition:
           custom_tags:
             team: "data-engineering"
             cost_center: 4200  # <-- This is an integer, not a string
   ```

   The `cost_center` value is `4200` (integer) instead of `"4200"` (string). The Databricks API requires all custom tag values to be strings. YAML auto-types unquoted numbers as integers.

   For the permissions failure -- verify the group exists in the target workspace:

   ```bash
   databricks groups list --output json | jq -r '.[].display_name' | grep data-engineering
   ```

   The group `data-engineering-prod` does not exist in the production workspace. It exists in the development workspace where the bundle was originally authored. The bundle uses workspace-specific group names without environment-specific overrides.

4. **Verify the workspace state against expected resources.** Query system tables to confirm which resources actually exist:

   ```sql
   SELECT
     job_id,
     name,
     creator,
     created_time
   FROM system.lakeflow.jobs
   WHERE name IN ('daily_ingest_pipeline', 'weekly_aggregation', 'monthly_report')
   ORDER BY name;
   ```

   The jobs exist, but inspecting the job configuration reveals the missing cluster config:

   ```bash
   databricks jobs get --job-id 1234567 --output json | \
     jq '.settings.tasks[] | {task_key, job_cluster_key, new_cluster}'
   ```

   ```json
   {"task_key": "ingest_raw_data", "job_cluster_key": null, "new_cluster": null}
   ```

   The `job_cluster_key` is null because the cluster policy it depends on failed to deploy, and the job's cluster configuration referenced that policy.

### Root Cause

Databricks Asset Bundle deployment is not atomic. Resources are deployed in dependency order, but if an individual resource fails to deploy, the bundle continues deploying remaining resources rather than halting. The CLI returns exit code 0 as long as the overall deployment process completed -- even if specific resources within the bundle failed.

The two specific failures in this incident were:

1. **Cluster policy with invalid JSON field.** The `custom_tags` map contained an integer value (`cost_center: 4200`) instead of a string (`cost_center: "4200"`). YAML's implicit typing converted the bare number to an integer, which the Databricks API rejected. The cluster policy was not created, which cascaded into the job's cluster configuration being incomplete.

2. **Permission grant referencing a non-existent group.** The bundle declared permissions for a group (`data-engineering-prod`) that exists in the development workspace but not in production. The permission application failed silently.

Both failures were logged to stderr as `WARN` level messages. The CLI considers these non-fatal and continues processing the rest of the bundle. The exit code reflects the CLI process health, not the completeness of the deployment.

This behavior is by design -- the bundle CLI prioritizes deploying as many resources as possible rather than failing fast. However, it makes it extremely easy for CI/CD pipelines that only check exit codes to treat partial deployments as successes.

### Detection Signal

After every bundle deployment, run a validation query against system tables to confirm all expected resources exist:

```sql
-- Verify jobs exist and have valid cluster configurations
SELECT
  j.job_id,
  j.name,
  j.created_time
FROM system.lakeflow.jobs j
WHERE j.name IN ('daily_ingest_pipeline', 'weekly_aggregation', 'monthly_report')
  AND j.created_time >= CURRENT_DATE - 1;
```

Additionally, parse stderr from every deploy command in CI/CD:

```bash
databricks bundle deploy -t production 2> deploy_stderr.log
WARNINGS=$(grep -c "WARN" deploy_stderr.log)
ERRORS=$(grep -c "Error:" deploy_stderr.log)

if [ "$WARNINGS" -gt 0 ] || [ "$ERRORS" -gt 0 ]; then
  echo "DEPLOY INCOMPLETE: $WARNINGS warnings, $ERRORS errors"
  cat deploy_stderr.log
  exit 1
fi
```

### Correct Mitigation

**Immediate stabilization:**

1. Fix the cluster policy YAML to use string values for all custom tags:

   ```yaml
   resources:
     cluster_policies:
       etl-standard-policy:
         definition:
           custom_tags:
             team: "data-engineering"
             cost_center: "4200"  # Quoted string, not integer
   ```

2. Add environment-specific group names using bundle variable overrides:

   ```yaml
   # databricks.yml
   variables:
     engineering_group:
       default: "data-engineering-dev"

   targets:
     development:
       variables:
         engineering_group: "data-engineering-dev"
     production:
       variables:
         engineering_group: "data-engineering-prod"

   resources:
     jobs:
       daily_ingest_pipeline:
         permissions:
           - group_name: ${var.engineering_group}
             permission_level: CAN_MANAGE_RUN
   ```

3. Verify the group exists in the target workspace before deploying:

   ```bash
   databricks groups list --output json | \
     jq -r '.[].display_name' | \
     grep -q "data-engineering-prod" || \
     { echo "ERROR: Required group 'data-engineering-prod' not found"; exit 1; }
   ```

4. Re-deploy and verify all resources are present:

   ```bash
   databricks bundle deploy -t production 2>&1 | tee deploy_output.log
   grep -c "WARN\|Error:" deploy_output.log && exit 1
   ```

5. Validate the deployed job configuration:

   ```bash
   databricks jobs get --job-id 1234567 --output json | \
     jq '.settings.tasks[] | select(.job_cluster_key == null) | .task_key'
   ```

   If this returns any task keys, the deployment is still incomplete.

**Permanent fix:**

6. Add a post-deploy validation step to the CI/CD pipeline that queries the workspace API to confirm all expected resources exist with the expected configuration:

   ```bash
   # post_deploy_validate.sh
   EXPECTED_JOBS=("daily_ingest_pipeline" "weekly_aggregation" "monthly_report")

   for job_name in "${EXPECTED_JOBS[@]}"; do
     JOB_ID=$(databricks jobs list --output json | \
       jq -r ".[] | select(.settings.name == \"$job_name\") | .job_id")

     if [ -z "$JOB_ID" ]; then
       echo "VALIDATION FAILED: Job '$job_name' not found"
       exit 1
     fi

     # Check cluster config exists
     NULL_CLUSTERS=$(databricks jobs get --job-id "$JOB_ID" --output json | \
       jq '[.settings.tasks[] | select(.job_cluster_key == null and .new_cluster == null and .existing_cluster_id == null)] | length')

     if [ "$NULL_CLUSTERS" -gt 0 ]; then
       echo "VALIDATION FAILED: Job '$job_name' has $NULL_CLUSTERS tasks without cluster config"
       exit 1
     fi
   done

   echo "All resources validated successfully"
   ```

7. Run `databricks bundle validate` before every deploy to catch YAML errors early:

   ```bash
   databricks bundle validate -t production 2>&1
   if [ $? -ne 0 ]; then
     echo "Bundle validation failed. Aborting deploy."
     exit 1
   fi
   ```

8. Treat any stderr warnings from `databricks bundle deploy` as deployment failures in CI/CD. Never rely on exit code alone.

### Prevention

- **Always capture stderr from bundle deploy commands.** Configure CI/CD pipelines to fail if stderr contains `WARN` or `Error` lines, regardless of exit code.

- **Run `databricks bundle validate -t <target>` as a pre-deploy step.** This catches most YAML errors (type mismatches, missing references) before they reach the API.

- **Add post-deploy validation jobs.** Query `system.lakeflow.jobs` and the jobs API after every deploy to confirm all expected resources exist with correct configuration.

- **Quote all YAML values that should be strings.** YAML auto-types bare numbers, `true`/`false`, and `null` as non-string types. Always quote tag values, policy values, and any field where the API expects a string.

- **Use environment-specific variable overrides for workspace-specific resources** (group names, cluster policy IDs, warehouse IDs). Never hardcode workspace-specific identifiers in the base bundle configuration.

- **Implement infrastructure-as-code tests.** Use a dry-run or validate step that produces the effective configuration for each target, then assert that required fields are present.

### Runbook Reference

Link to `runbooks/asset-bundle-deploy-validation.md` if available.

### Postmortem Notes

- `databricks bundle deploy --force` does not fix underlying resource errors. The `--force` flag forces re-deployment of resources that already exist (overwriting them) but does not change the behavior of failing resources. If the resource definition is invalid, `--force` will fail the same way and continue.

- The `databricks bundle validate` command catches some but not all errors. It validates YAML syntax and basic schema conformance but does not validate against the live workspace state (e.g., it cannot check whether a group exists). A full validation requires both `validate` (pre-deploy) and API checks (post-deploy).

- Bundle deployment order matters. If resource B depends on resource A, and resource A fails, resource B may deploy with an incomplete configuration rather than failing. The dependency graph is not used for rollback decisions.

- As of Databricks CLI 0.230+, there is experimental support for `--fail-on-active-runs` but no `--fail-on-resource-error` flag. The exit code behavior (0 on partial success) is considered expected behavior, not a bug.

- If you use Terraform alongside bundles, be aware that Terraform has a different failure model: it fails fast on any resource error and does not partially apply. Teams migrating from Terraform to bundles often assume the same behavior and are surprised by partial deployments.

- The `databricks bundle summary` command can be used after deployment to compare the bundle's expected state against the workspace. This is useful for debugging but is not a substitute for automated post-deploy validation.
