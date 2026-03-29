## [DBX-051] Anonymous Service Principal Runaway Cost Spike

**Class:** cost
**Severity:** P1
**Databricks Components:** Service Principals, Billing, CI/CD, Serverless Compute
**Cloud:** Both
**Reproducible:** Yes

---

### Symptom

A massive cost spike appears in `system.billing.usage` attributed to a service principal that no one on the team recognizes. The SP name is an auto-generated UUID (e.g., `8f3a2b7c-4d5e-6f78-9012-abcdef123456`). The usage is thousands of DBUs per day across serverless compute. No team member claims ownership of the SP. The spike appeared suddenly three days ago and has been sustained at a consistent rate.

```
Daily DBU Usage Alert
---------------------
Service Principal: 8f3a2b7c-4d5e-6f78-9012-abcdef123456
SKU: JOBS_SERVERLESS_COMPUTE
Usage (last 24h): 4,827 DBUs
Usage (previous 24h): 4,691 DBUs
7-day total: 28,442 DBUs
Estimated cost: $14,221 (at $0.50/DBU)
```

The billing dashboard shows this SP as the second-highest consumer in the account, behind only the production data pipeline.

### Initial Wrong Hypothesis

The security team suspects compromised credentials. An unknown service principal consuming massive resources looks like unauthorized access -- possibly a cryptominer or data exfiltration operation. The team initiates an incident response: they review network logs, check for unusual data egress patterns, and scan for unauthorized resources in the workspace.

This hypothesis is logical because unexplained service principal activity is a classic indicator of credential theft. The SP name being an auto-generated UUID (not human-readable) adds to the suspicion -- legitimate SPs are usually named descriptively.

The hypothesis is wrong because the API calls are all valid Databricks job runs originating from a known CI/CD IP range. The user agent strings match GitHub Actions runners. There is no unauthorized access -- the SP is legitimate but undocumented, and the workloads are valid but excessive due to a misconfigured deployment loop.

### Investigation Path

1. **Identify the service principal.** Query the IAM table for the SP:

   ```sql
   SELECT
     application_id,
     display_name,
     active,
     created_by,
     created_on
   FROM system.iam.service_principals
   WHERE application_id = '8f3a2b7c-4d5e-6f78-9012-abcdef123456';
   ```

   Result:

   ```
   application_id: 8f3a2b7c-4d5e-6f78-9012-abcdef123456
   display_name: github-deploy-sp
   active: true
   created_by: jane.doe@company.com
   created_on: 2025-06-14T09:23:11Z
   ```

   The SP was created by `jane.doe@company.com`, who left the company four months ago. The SP was not documented in the team's service account inventory.

2. **Examine what the SP is running.** Query billing for job-level detail:

   ```sql
   SELECT
     usage_metadata.job_id,
     usage_metadata.job_run_id,
     sku_name,
     usage_quantity,
     usage_date,
     usage_start_time
   FROM system.billing.usage
   WHERE identity_metadata.run_as = '8f3a2b7c-4d5e-6f78-9012-abcdef123456'
     AND usage_date >= CURRENT_DATE - 3
   ORDER BY usage_start_time DESC
   LIMIT 50;
   ```

   The output shows hundreds of job runs per day, all for the same `job_id` (e.g., `job_id = 94827361`). Individual runs are consuming 5-15 DBUs each. The runs are spaced approximately 30 seconds apart.

3. **Check the audit log for the source of API calls.** This is where the security hypothesis is disproven:

   ```sql
   SELECT
     event_time,
     action_name,
     source_ip_address,
     user_agent,
     request_params.job_id,
     response.status_code
   FROM system.access.audit
   WHERE user_identity.email = '8f3a2b7c-4d5e-6f78-9012-abcdef123456'
     AND event_time >= CURRENT_TIMESTAMP - INTERVAL 1 HOUR
     AND action_name = 'runNow'
   ORDER BY event_time DESC
   LIMIT 20;
   ```

   Results:

   ```
   event_time                  | action_name | source_ip_address | user_agent                          | job_id   | status
   2026-03-29T14:23:11.000Z   | runNow      | 20.205.243.168    | databricks-sdk-python/0.28.0 ...    | 94827361 | 200
   2026-03-29T14:22:41.000Z   | runNow      | 20.205.243.168    | databricks-sdk-python/0.28.0 ...    | 94827361 | 200
   2026-03-29T14:22:11.000Z   | runNow      | 20.205.243.168    | databricks-sdk-python/0.28.0 ...    | 94827361 | 200
   ```

   The `source_ip_address` is in the `20.205.243.0/24` range (GitHub Actions). The `user_agent` is the Databricks Python SDK. The calls are every 30 seconds -- a tight loop.

4. **Find the CI/CD pipeline.** Search the organization's GitHub repositories for references to the SP application ID or the job ID. A GitHub Actions workflow in the `data-platform-deploy` repository contains:

   ```yaml
   # .github/workflows/deploy-model.yml
   - name: Deploy and validate model
     run: |
       while true; do
         databricks jobs run-now --job-id 94827361
         sleep 30
         # Check if deployment succeeded
         STATUS=$(databricks runs get --run-id $RUN_ID --output json | jq -r '.state.result_state')
         if [ "$STATUS" == "SUCCESS" ]; then
           break
         fi
       done
   ```

   The `while true` loop with a missing `RUN_ID` variable never breaks. The `$RUN_ID` variable is unset (it should have been captured from the `run-now` output), so `STATUS` is always empty, and the loop runs indefinitely. Each GitHub Actions run triggers this loop, and the workflow is scheduled on every push to `main`.

5. **Quantify the total damage.** Sum all usage by the SP:

   ```sql
   SELECT
     usage_date,
     SUM(usage_quantity) AS daily_dbus,
     COUNT(DISTINCT usage_metadata.job_run_id) AS run_count
   FROM system.billing.usage
   WHERE identity_metadata.run_as = '8f3a2b7c-4d5e-6f78-9012-abcdef123456'
     AND usage_date >= '2026-03-26'
   GROUP BY usage_date
   ORDER BY usage_date;
   ```

   ```
   usage_date  | daily_dbus | run_count
   2026-03-26  | 4,523      | 2,880
   2026-03-27  | 4,691      | 2,880
   2026-03-28  | 4,827      | 2,880
   2026-03-29  | 2,401      | 1,440  (partial day)
   ```

   At 2,880 runs per day (every 30 seconds), the total cost over 3.5 days is approximately 16,442 DBUs (~$8,221).

### Root Cause

An automated CI/CD pipeline (GitHub Actions) was configured to use a Databricks service principal for model deployment validation. The deployment script contained an infinite loop: it triggered job runs every 30 seconds, polling for a success status, but the variable capturing the run ID was never set. This caused the polling condition to never evaluate to `SUCCESS`, and the loop ran indefinitely.

The service principal was created by a former team member (`jane.doe@company.com`) and was not documented in the team's service account inventory. When she left, the SP and its associated token were not deactivated because no one knew they existed. The GitHub Actions workflow continued to function because the SP token was stored as a repository secret.

Each individual job run was a legitimate Databricks API call -- the runs succeeded, the SP had valid permissions, and the API returned HTTP 200. From a security perspective, nothing was wrong. The cumulative cost was enormous solely because of the volume: 2,880 runs per day of a serverless job, each incurring the minimum billing floor for serverless compute.

### Detection Signal

Look for service principals with unusually high DBU consumption that do not appear in a known SP registry:

```sql
SELECT
  identity_metadata.run_as,
  sku_name,
  SUM(usage_quantity) AS total_dbus,
  COUNT(DISTINCT usage_date) AS active_days
FROM system.billing.usage
WHERE usage_date >= CURRENT_DATE - 7
GROUP BY 1, 2
HAVING total_dbus > 1000
ORDER BY total_dbus DESC;
```

Additionally, monitor for abnormally high job run frequency from any single identity:

```sql
SELECT
  user_identity.email AS principal,
  request_params.job_id,
  COUNT(*) AS runs_per_hour,
  MIN(event_time) AS first_run,
  MAX(event_time) AS last_run
FROM system.access.audit
WHERE action_name = 'runNow'
  AND event_time >= CURRENT_TIMESTAMP - INTERVAL 1 HOUR
GROUP BY 1, 2
HAVING runs_per_hour > 10
ORDER BY runs_per_hour DESC;
```

### Correct Mitigation

**Immediate stabilization:**

1. Disable the service principal token to stop the bleeding immediately:

   ```bash
   # List tokens for the SP and delete them
   databricks token-management delete --token-id <token_id>
   ```

   Alternatively, deactivate the SP entirely:

   ```bash
   databricks service-principals patch 8f3a2b7c-4d5e-6f78-9012-abcdef123456 \
     --json '{"active": false}'
   ```

2. Cancel all active runs for the affected job:

   ```bash
   # List active runs
   databricks runs list --job-id 94827361 --active-only --output json | \
     jq -r '.[].run_id' | \
     xargs -I {} databricks runs cancel --run-id {}
   ```

3. Disable the GitHub Actions workflow to prevent it from re-triggering:

   ```bash
   gh workflow disable deploy-model.yml --repo org/data-platform-deploy
   ```

4. Verify the cost stopped accumulating:

   ```sql
   SELECT
     usage_start_time,
     usage_quantity
   FROM system.billing.usage
   WHERE identity_metadata.run_as = '8f3a2b7c-4d5e-6f78-9012-abcdef123456'
   ORDER BY usage_start_time DESC
   LIMIT 5;
   ```

**Permanent fix:**

5. Fix the deployment script to properly capture the run ID and include a maximum retry count:

   ```yaml
   - name: Deploy and validate model
     run: |
       RUN_ID=$(databricks jobs run-now --job-id 94827361 --output json | jq -r '.run_id')
       for i in $(seq 1 30); do
         STATUS=$(databricks runs get --run-id $RUN_ID --output json | jq -r '.state.result_state')
         if [ "$STATUS" == "SUCCESS" ]; then
           echo "Deployment succeeded"
           exit 0
         elif [ "$STATUS" == "FAILED" ]; then
           echo "Deployment failed"
           exit 1
         fi
         sleep 60
       done
       echo "Deployment timed out after 30 minutes"
       exit 1
   ```

6. Implement a service principal registry with mandatory ownership tagging:

   ```sql
   CREATE TABLE IF NOT EXISTS security_ops.service_principal_registry (
     application_id STRING,
     display_name STRING,
     owner_team STRING,
     owner_email STRING,
     purpose STRING,
     created_date DATE,
     last_reviewed_date DATE,
     ci_cd_repo STRING
   );
   ```

7. Set up cost alerts per service principal using a scheduled monitoring job:

   ```sql
   -- Alert when any SP exceeds 500 DBUs in a single day
   SELECT
     identity_metadata.run_as AS principal,
     sp.display_name,
     SUM(usage_quantity) AS daily_dbus
   FROM system.billing.usage u
   LEFT JOIN system.iam.service_principals sp
     ON u.identity_metadata.run_as = sp.application_id
   WHERE usage_date = CURRENT_DATE - 1
   GROUP BY 1, 2
   HAVING daily_dbus > 500
   ORDER BY daily_dbus DESC;
   ```

8. Establish an offboarding checklist that includes deactivating all service principals created by departing employees:

   ```sql
   -- Find all SPs created by a departing employee
   SELECT application_id, display_name, created_on
   FROM system.iam.service_principals
   WHERE created_by = 'jane.doe@company.com'
     AND active = true;
   ```

### Prevention

- **Maintain a service principal inventory.** Every SP must be registered with an owner, purpose, and associated CI/CD repository. Review the inventory quarterly.

- **Enforce maximum concurrent runs on jobs.** Set `max_concurrent_runs` on all Databricks jobs to prevent runaway loops:

  ```json
  {
    "max_concurrent_runs": 3
  }
  ```

- **Set budget alerts per identity.** Use `system.billing.usage` to create daily cost alerts that fire when any single identity exceeds a configurable threshold.

- **Rotate SP tokens on a schedule.** Use short-lived tokens (OAuth M2M) instead of long-lived PATs for CI/CD service principals. This limits the blast radius of undocumented SPs.

- **Add SP creation events to your SIEM.** Monitor `system.access.audit` for `createServicePrincipal` events and require that every new SP is registered in the inventory within 24 hours.

- **Include SP deactivation in offboarding procedures.** Before deactivating an employee's account, query `system.iam.service_principals` for SPs they created and transfer ownership or deactivate them.

- **Add timeouts and retry limits to all CI/CD scripts.** Never use `while true` without a maximum iteration count when calling APIs that incur cost.

### Runbook Reference

Link to `runbooks/service-principal-cost-triage.md` if available.

### Postmortem Notes

- The `created_by` field on `system.iam.service_principals` is the most reliable way to trace SP ownership. Even if the creator's account has been deactivated, the email address is preserved.

- GitHub Actions IP ranges are published by GitHub and rotate periodically. If you filter audit logs by source IP, use the current ranges from `https://api.github.com/meta`.

- Service principal tokens in GitHub repository secrets survive employee offboarding. The token remains valid until explicitly revoked in Databricks, regardless of the creator's account status.

- Serverless compute billing includes a minimum billing period per job run. A job that completes in 5 seconds still incurs the minimum floor. This is why 2,880 trivial runs per day produced 4,500+ DBUs -- each run hit the billing floor independently.

- The `max_concurrent_runs` setting on Databricks jobs would have limited the blast radius but not prevented the loop. With `max_concurrent_runs = 1`, the loop would still trigger runs serially, just at a slower rate (limited by job execution time rather than the 30-second sleep).

- Consider using Databricks account-level budgets (available in the Account Console) as a backstop. These can automatically alert or even pause workloads when a budget threshold is exceeded.

- OAuth M2M tokens (service principal OAuth) have configurable lifetimes and can be scoped to specific APIs. Migrating from PATs to OAuth M2M reduces the risk of orphaned long-lived credentials.
