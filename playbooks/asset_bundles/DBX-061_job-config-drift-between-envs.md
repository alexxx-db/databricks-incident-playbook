## [DBX-061] Job Configuration Drift Between Environments Due to Shallow Merge Override

**Class:** asset_bundles
**Severity:** P2
**Databricks Components:** Databricks Asset Bundles, Jobs
**Cloud:** Both
**Reproducible:** Yes

---

### Symptom

A job works correctly in the development workspace but fails or behaves differently in production. The bundle configuration looks identical at the YAML level. The failures manifest in several ways:

- The job fails with a permission error because a required `spark_conf` setting (e.g., `spark.hadoop.fs.azure.account.key`) is missing.
- The job runs but produces different results because an `init_script` that configures a library or environment variable was not applied.
- The job uses the wrong cluster policy and gets throttled or rejected by governance controls.

The production job failure log:

```
Py4JJavaError: An error occurred while calling o342.load.
: java.lang.IllegalArgumentException: No value for
  spark.hadoop.fs.azure.account.key.prodstore.dfs.core.windows.net
  at org.apache.hadoop.conf.Configuration.get(Configuration.java:1245)
```

The engineer checks the bundle YAML -- the `spark_conf` setting is clearly defined in the base job configuration. The code is identical between environments (same Git commit). The mystery is why production is missing a setting that is present in the YAML.

### Initial Wrong Hypothesis

The engineer suspects a code difference between environments. Perhaps the production branch is behind, or a merge did not propagate correctly. The engineer diffs the code between the development and production deployment branches -- they are identical. The `databricks.yml` is the same file, deployed from the same commit.

This hypothesis is logical because environment-specific behavior differences are most commonly caused by code drift. If the YAML and code are the same, the output should be the same.

The hypothesis is wrong because the code and YAML source are identical, but the **effective configuration** (the result of merging base config with environment-specific overrides) is different. The production target override silently drops fields from the base configuration due to shallow merge semantics.

### Investigation Path

1. **Compare the effective job configuration in both workspaces.** This is the key diagnostic step. Do not look at the YAML source -- look at what the API actually received:

   ```bash
   # Development workspace
   DATABRICKS_HOST=$DEV_HOST DATABRICKS_TOKEN=$DEV_TOKEN \
     databricks jobs get --job-id $DEV_JOB_ID --output json > dev_job.json

   # Production workspace
   DATABRICKS_HOST=$PROD_HOST DATABRICKS_TOKEN=$PROD_TOKEN \
     databricks jobs get --job-id $PROD_JOB_ID --output json > prod_job.json

   # Diff the effective configurations
   diff <(jq -S '.settings' dev_job.json) <(jq -S '.settings' prod_job.json)
   ```

   The diff reveals that the production job is missing `spark_conf`, `custom_tags`, and `init_scripts` from its cluster configuration, even though these are defined in the base YAML.

2. **Inspect the bundle YAML targets.** Examine the `databricks.yml` file for the production override:

   ```yaml
   # databricks.yml
   resources:
     jobs:
       daily_etl:
         job_clusters:
           - job_cluster_key: etl_cluster
             new_cluster:
               spark_version: "15.4.x-scala2.12"
               num_workers: 4
               node_type_id: "Standard_D4s_v3"
               spark_conf:
                 spark.hadoop.fs.azure.account.key.prodstore.dfs.core.windows.net: "{{secrets/etl/storage-key}}"
                 spark.sql.shuffle.partitions: "200"
               custom_tags:
                 team: "data-engineering"
                 env: "base"
               init_scripts:
                 - workspace:
                     destination: /Shared/init/install_libraries.sh

   targets:
     development:
       workspace:
         host: https://dev.cloud.databricks.com

     production:
       workspace:
         host: https://prod.cloud.databricks.com
       resources:
         jobs:
           daily_etl:
             job_clusters:
               - job_cluster_key: etl_cluster
                 new_cluster:
                   num_workers: 16
                   node_type_id: "Standard_D16s_v3"
   ```

3. **Identify the shallow merge behavior.** The production override specifies a `new_cluster` block that changes `num_workers` and `node_type_id`. The intent is to scale up the cluster for production while keeping everything else from the base.

   However, the override merge is **shallow**: the entire `new_cluster` object in the production target **replaces** the base `new_cluster` object, not just the specified fields. This means the production `new_cluster` block only contains:

   ```json
   {
     "num_workers": 16,
     "node_type_id": "Standard_D16s_v3"
   }
   ```

   The `spark_conf`, `custom_tags`, `init_scripts`, and `spark_version` from the base configuration are silently dropped.

4. **Confirm with `databricks bundle validate`.** Run the validate command for each target and diff the output:

   ```bash
   databricks bundle validate -t development --output json > validate_dev.json
   databricks bundle validate -t production --output json > validate_prod.json

   diff <(jq -S '.resources.jobs.daily_etl.job_clusters[0].new_cluster' validate_dev.json) \
        <(jq -S '.resources.jobs.daily_etl.job_clusters[0].new_cluster' validate_prod.json)
   ```

   ```diff
   < {
   <   "custom_tags": { "team": "data-engineering", "env": "base" },
   <   "init_scripts": [ { "workspace": { "destination": "/Shared/init/install_libraries.sh" } } ],
   <   "node_type_id": "Standard_D4s_v3",
   <   "num_workers": 4,
   <   "spark_conf": {
   <     "spark.hadoop.fs.azure.account.key.prodstore.dfs.core.windows.net": "{{secrets/etl/storage-key}}",
   <     "spark.sql.shuffle.partitions": "200"
   <   },
   <   "spark_version": "15.4.x-scala2.12"
   < }
   ---
   > {
   >   "node_type_id": "Standard_D16s_v3",
   >   "num_workers": 16
   > }
   ```

   The diff confirms that the production override completely replaced the `new_cluster` block instead of merging individual fields.

### Root Cause

Databricks Asset Bundles support environment-specific overrides in `databricks.yml` via the `targets` section. When a target specifies an override for a resource, the merge behavior is a **shallow merge** at the resource property level, not a deep merge of nested objects.

Specifically, when the production target overrides `resources.jobs.daily_etl.job_clusters[0].new_cluster`, the entire `new_cluster` object is replaced with the override value. Fields that exist in the base `new_cluster` but are not repeated in the override are silently dropped. This includes:

- `spark_version` -- the cluster launches with the default runtime, not the specified one
- `spark_conf` -- all Spark configuration including storage credentials is lost
- `custom_tags` -- governance tags disappear
- `init_scripts` -- library installation scripts are not run

This is by design in the bundle merge semantics, but it is counterintuitive for users who expect a deep/recursive merge. The behavior is consistent with how JSON merge patch (RFC 7396) works, but it is not how most users expect YAML configuration inheritance to behave.

The failure is silent because `databricks bundle deploy` does not warn when an override causes fields to be dropped. The `validate` command shows the effective configuration but does not compare it against the base to highlight missing fields.

### Detection Signal

Run `databricks bundle validate` for each target and diff the outputs. Look for fields present in one target but absent in another:

```bash
databricks bundle validate -t production --output json 2>/dev/null | \
  jq '.resources.jobs | to_entries[] | {
    job: .key,
    has_spark_conf: (.value.job_clusters[]?.new_cluster.spark_conf != null),
    has_init_scripts: (.value.job_clusters[]?.new_cluster.init_scripts != null),
    has_spark_version: (.value.job_clusters[]?.new_cluster.spark_version != null),
    has_custom_tags: (.value.job_clusters[]?.new_cluster.custom_tags != null)
  }'
```

If any field shows `false` for production but `true` for development, you have a shallow merge drop.

Automate this check in CI/CD:

```bash
#!/bin/bash
# compare_bundle_targets.sh
TARGETS=("development" "production")

for target in "${TARGETS[@]}"; do
  databricks bundle validate -t "$target" --output json > "validate_${target}.json" 2>/dev/null
done

# Check for fields present in dev but missing in prod
DEV_KEYS=$(jq -r '[paths(scalars)] | map(join(".")) | .[]' validate_development.json | sort)
PROD_KEYS=$(jq -r '[paths(scalars)] | map(join(".")) | .[]' validate_production.json | sort)

MISSING=$(comm -23 <(echo "$DEV_KEYS") <(echo "$PROD_KEYS"))
if [ -n "$MISSING" ]; then
  echo "WARNING: Fields present in development but missing in production:"
  echo "$MISSING"
  exit 1
fi
```

### Correct Mitigation

**Immediate stabilization:**

1. Add the missing fields back to the production override explicitly. The production `new_cluster` must include all fields, not just the ones being changed:

   ```yaml
   targets:
     production:
       workspace:
         host: https://prod.cloud.databricks.com
       resources:
         jobs:
           daily_etl:
             job_clusters:
               - job_cluster_key: etl_cluster
                 new_cluster:
                   spark_version: "15.4.x-scala2.12"
                   num_workers: 16
                   node_type_id: "Standard_D16s_v3"
                   spark_conf:
                     spark.hadoop.fs.azure.account.key.prodstore.dfs.core.windows.net: "{{secrets/etl/storage-key}}"
                     spark.sql.shuffle.partitions: "400"
                   custom_tags:
                     team: "data-engineering"
                     env: "production"
                   init_scripts:
                     - workspace:
                         destination: /Shared/init/install_libraries.sh
   ```

2. Validate the fix:

   ```bash
   databricks bundle validate -t production --output json | \
     jq '.resources.jobs.daily_etl.job_clusters[0].new_cluster'
   ```

   Confirm all expected fields are present.

3. Redeploy to production:

   ```bash
   databricks bundle deploy -t production 2>&1 | tee deploy.log
   ```

4. Verify the deployed job configuration matches expectations:

   ```bash
   databricks jobs get --job-id $PROD_JOB_ID --output json | \
     jq '.settings.job_clusters[0].new_cluster | keys'
   ```

**Permanent fix:**

5. Refactor the bundle to use YAML anchors or variables for shared configuration to avoid duplication and ensure overrides do not accidentally drop fields:

   ```yaml
   variables:
     num_workers:
       default: 4
     node_type_id:
       default: "Standard_D4s_v3"
     env_tag:
       default: "development"

   resources:
     jobs:
       daily_etl:
         job_clusters:
           - job_cluster_key: etl_cluster
             new_cluster:
               spark_version: "15.4.x-scala2.12"
               num_workers: ${var.num_workers}
               node_type_id: ${var.node_type_id}
               spark_conf:
                 spark.hadoop.fs.azure.account.key.prodstore.dfs.core.windows.net: "{{secrets/etl/storage-key}}"
                 spark.sql.shuffle.partitions: "200"
               custom_tags:
                 team: "data-engineering"
                 env: ${var.env_tag}
               init_scripts:
                 - workspace:
                     destination: /Shared/init/install_libraries.sh

   targets:
     development:
       workspace:
         host: https://dev.cloud.databricks.com
     production:
       workspace:
         host: https://prod.cloud.databricks.com
       variables:
         num_workers: 16
         node_type_id: "Standard_D16s_v3"
         env_tag: "production"
   ```

   With this pattern, the production override only changes variable values, not the `new_cluster` object structure. No fields are dropped.

6. Add a CI step that compares the validated output for each target against a baseline:

   ```bash
   # In CI/CD pipeline
   for target in development staging production; do
     databricks bundle validate -t "$target" --output json > "effective_${target}.json"
   done

   # Assert critical fields exist in all targets
   for target in development staging production; do
     SPARK_VERSION=$(jq -r '.resources.jobs.daily_etl.job_clusters[0].new_cluster.spark_version' "effective_${target}.json")
     if [ "$SPARK_VERSION" == "null" ]; then
       echo "FAIL: spark_version missing in $target"
       exit 1
     fi
   done
   ```

### Prevention

- **Use bundle variables instead of target-level resource overrides** for values that differ between environments. Variables change scalar values without replacing entire objects, avoiding the shallow merge problem.

- **Never override a nested object block in a target section.** If you must override a field inside `new_cluster`, repeat the entire `new_cluster` block in the target. Partial overrides silently drop sibling fields.

- **Add a CI step that runs `databricks bundle validate` for every target** and diffs the outputs. Fail the pipeline if critical fields (like `spark_conf`, `spark_version`, `init_scripts`) are present in one target but missing in another.

- **Document the shallow merge behavior in your team's bundle authoring guide.** New team members who have used Helm (deep merge) or Kustomize (strategic merge patch) will expect different behavior from DAB overrides.

- **Use `databricks bundle validate --output json` as a pre-deploy gate.** Parse the JSON output and assert that required fields exist for each target.

- **Consider splitting large `databricks.yml` files into per-target include files** using the `include` directive. This makes it explicit which configuration applies to each target and avoids the merge ambiguity entirely.

### Runbook Reference

Link to `runbooks/bundle-config-drift-check.md` if available.

### Postmortem Notes

- The shallow merge behavior applies to all nested objects in the bundle, not just `new_cluster`. It also affects `spark_conf`, `permissions`, `schedule`, `email_notifications`, and other nested objects within job definitions.

- YAML anchors (`&anchor` / `*anchor`) can help reduce duplication but do not change the merge behavior. They are a YAML-level construct that duplicates content before the bundle processes it. Use them for DRY purposes but understand they do not make overrides deep-merge.

- `databricks bundle validate` does not warn about dropped fields. It only validates that the effective configuration is syntactically correct and conforms to the API schema. A valid but incomplete configuration passes validation.

- This issue is exacerbated when teams use a layered configuration approach (base + dev + staging + prod). Each layer's override compounds the shallow merge behavior, and the effective configuration at the final layer may be significantly different from the base.

- If you are migrating from Terraform to Asset Bundles, be aware that Terraform's `merge()` function performs a shallow merge as well, but Terraform users typically define complete resource blocks per environment rather than relying on inheritance. The bundle inheritance model encourages a pattern (define base, override per env) that is more prone to this issue.

- As of early 2026, there is an open feature request in the Databricks CLI repository for a `--deep-merge` flag on target overrides. Until this is implemented, the shallow merge behavior is the only option.
