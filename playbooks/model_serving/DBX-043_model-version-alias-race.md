## [DBX-043] Model Version Alias Race Condition on Serving Endpoint

**Class:** model_serving
**Severity:** P1
**Databricks Components:** Model Serving, MLflow Model Registry, Unity Catalog
**Cloud:** Both
**Reproducible:** Yes

---

### Symptom

A model serving endpoint starts returning unexpected results after a model version update. The endpoint configuration shows the correct model version alias (e.g., `@champion`), and the model registry confirms the alias points to the intended version. But inference results do not match the expected behavior of the new model version. In some cases, the old model's behavior is clearly observable (e.g., returning predictions in a range that only the old model produces, or missing a new output field added in the latest version).

The engineer sees the following in the Model Registry UI:

```
Model: prod_catalog.ml.fraud_detector

Aliases:
  @champion  -->  Version 4  (set 2026-03-29 10:15:00 UTC)

Version History:
  Version 4: Registered 2026-03-29 09:45:00 UTC (XGBoost, new features)
  Version 3: Registered 2026-03-15 14:00:00 UTC (XGBoost, baseline)
```

The endpoint configuration shows:

```bash
curl -s -H "Authorization: Bearer $DATABRICKS_TOKEN" \
  "$DATABRICKS_HOST/api/2.0/serving-endpoints/fraud-detector-prod" \
  | jq '.config.served_entities[] | {entity_name, entity_version}'
```

```json
{
  "entity_name": "prod_catalog.ml.fraud_detector",
  "entity_version": "3"
}
```

The alias says version 4. The endpoint is serving version 3. The mismatch is the root of the problem.

Inference results confirm the stale model:

```python
import requests

payload = {
    "dataframe_records": [{
        "transaction_amount": 9999.99,
        "merchant_category": "electronics",
        "hour_of_day": 3,
        "new_feature_v4": 0.87  # New feature added in v4
    }]
}

resp = requests.post(
    f"{DATABRICKS_HOST}/serving-endpoints/fraud-detector-prod/invocations",
    headers={"Authorization": f"Bearer {DATABRICKS_TOKEN}"},
    json=payload,
)
print(resp.json())
# {"predictions": [0.23]}
# Expected from v4: {"predictions": [0.91], "risk_tier": "HIGH"}
# The v4 model outputs risk_tier; v3 does not. This confirms v3 is being served.
```

Rolling back the alias to the previous version (`@champion` -> Version 3) does not change behavior, because the endpoint was already serving version 3. The rollback is a no-op.

### Initial Wrong Hypothesis

The engineer suspects the new model was trained incorrectly. The predictions do not match expectations, so the natural assumption is that version 4 has a training bug. The engineer downloads the model artifacts, loads the model locally, and runs inference on the same test payload:

```python
import mlflow

model = mlflow.pyfunc.load_model("models:/prod_catalog.ml.fraud_detector/4")
result = model.predict(test_df)
print(result)
# {'predictions': [0.91], 'risk_tier': 'HIGH'}
# Model v4 works correctly locally
```

The model is correct. The hypothesis is wrong. The endpoint is not serving the model the engineer thinks it is serving.

### Investigation Path

1. **Check what model version the endpoint is actually serving.** Query the endpoint configuration via API:

   ```bash
   curl -s -H "Authorization: Bearer $DATABRICKS_TOKEN" \
     "$DATABRICKS_HOST/api/2.0/serving-endpoints/fraud-detector-prod" \
     | jq '{
       endpoint_name: .name,
       served_entities: [.config.served_entities[] | {
         entity_name,
         entity_version,
         state: .state
       }],
       config_update_time: .config.config_version
     }'
   ```

   Output:

   ```json
   {
     "endpoint_name": "fraud-detector-prod",
     "served_entities": [{
       "entity_name": "prod_catalog.ml.fraud_detector",
       "entity_version": "3",
       "state": {"ready": "READY"}
     }],
     "config_update_time": 2
   }
   ```

   The endpoint is serving version 3, not version 4.

2. **Check what version the alias resolves to.** Query the model registry:

   ```bash
   curl -s -H "Authorization: Bearer $DATABRICKS_TOKEN" \
     "$DATABRICKS_HOST/api/2.0/mlflow/registered-models/alias?name=prod_catalog.ml.fraud_detector&alias=champion" \
     | jq '{alias: .alias, version: .version}'
   ```

   Output:

   ```json
   {
     "alias": "champion",
     "version": "4"
   }
   ```

   The alias resolves to version 4. The endpoint is serving version 3. There is a mismatch.

3. **Check the endpoint's deployment history.** Look at when the endpoint configuration was last updated:

   ```bash
   curl -s -H "Authorization: Bearer $DATABRICKS_TOKEN" \
     "$DATABRICKS_HOST/api/2.0/serving-endpoints/fraud-detector-prod" \
     | jq '.config.served_entities[0].creation_timestamp'
   ```

   Output: `1711007400000` (2026-03-15 14:10:00 UTC)

   The endpoint was last deployed on March 15, when version 3 was the champion. The alias was updated to version 4 on March 29, but the endpoint was never redeployed.

4. **Review the audit log to reconstruct the sequence of events:**

   ```sql
   SELECT
     event_time,
     user_identity.email,
     action_name,
     request_params,
     response.status_code
   FROM system.access.audit
   WHERE (
       (action_name = 'updateRegisteredModelAlias'
        AND request_params.name = 'prod_catalog.ml.fraud_detector')
     OR
       (action_name IN ('updateServingEndpoint', 'createServingEndpoint')
        AND request_params.name = 'fraud-detector-prod')
   )
     AND event_time >= '2026-03-15'
   ORDER BY event_time;
   ```

   ```
   event_time                | email              | action_name                   | details
   --------------------------|--------------------|-------------------------------|--------
   2026-03-15 14:10:00 UTC   | ml-ops@company.com | createServingEndpoint         | version=3
   2026-03-29 10:15:00 UTC   | data-sci@company.com | updateRegisteredModelAlias  | champion->v4
   ```

   There is no `updateServingEndpoint` event after the alias update. The endpoint was never redeployed. The data scientist updated the alias but assumed the endpoint would automatically pick up the new version.

5. **Disprove the "bad model" hypothesis.** The locally-loaded version 4 model produces correct results. The discrepancy is not in the model but in which version the endpoint is serving.

### Root Cause

When a model version alias is updated in the Unity Catalog model registry (e.g., `@champion` is reassigned from version 3 to version 4), the model serving endpoint does not automatically reload or redeploy. The endpoint resolves the model version at deployment time and caches that resolved version. Subsequent alias updates only change the registry metadata -- they do not trigger a redeployment of the serving endpoint.

This is by design: serving endpoints are intended to be stable, and automatic redeployments on alias changes could cause unexpected downtime. However, this creates a dangerous gap between what the registry says (`@champion = v4`) and what the endpoint serves (`v3`). The gap is invisible unless you explicitly compare the two.

The incident was compounded by a process failure: a data scientist on one team updated the alias, while the ML ops engineer responsible for endpoint deployments was not notified. The data scientist assumed (reasonably but incorrectly) that updating the alias would propagate to the serving endpoint. Meanwhile, a second team member saw the alias update in the registry, assumed the endpoint was already serving v4, and began routing production traffic to the endpoint with the expectation of v4 behavior.

Rolling back the alias to v3 did not fix the issue because the endpoint was already serving v3. The "rollback" was effectively a no-op at the serving layer, though it did create confusion: the team now thought they had rolled back but were still seeing the same "unexpected" v3 behavior (which was actually the correct v3 behavior all along).

### Detection Signal

Compare the model version being served (from the endpoint config API) against the version the alias resolves to (from the model registry API). A mismatch means the endpoint is stale:

```python
import requests

def check_endpoint_version_alignment(endpoint_name, model_name, alias):
    """Detect mismatch between endpoint version and registry alias."""
    # Get what the endpoint is serving
    endpoint_resp = requests.get(
        f"{DATABRICKS_HOST}/api/2.0/serving-endpoints/{endpoint_name}",
        headers={"Authorization": f"Bearer {DATABRICKS_TOKEN}"},
    )
    served_version = endpoint_resp.json()["config"]["served_entities"][0]["entity_version"]

    # Get what the alias resolves to
    alias_resp = requests.get(
        f"{DATABRICKS_HOST}/api/2.0/mlflow/registered-models/alias",
        headers={"Authorization": f"Bearer {DATABRICKS_TOKEN}"},
        params={"name": model_name, "alias": alias},
    )
    alias_version = alias_resp.json()["version"]

    if served_version != alias_version:
        print(f"MISMATCH: Endpoint {endpoint_name} serves v{served_version}, "
              f"but @{alias} resolves to v{alias_version}")
        return False

    print(f"OK: Endpoint {endpoint_name} serves v{served_version}, "
          f"alias @{alias} matches")
    return True
```

Schedule this check to run every 15 minutes for all production endpoints:

```sql
-- Detect stale endpoints via audit log pattern:
-- alias updates without a subsequent endpoint config update
WITH alias_updates AS (
  SELECT
    event_time AS alias_update_time,
    request_params['name'] AS model_name,
    request_params['alias'] AS alias_name,
    request_params['version'] AS new_version
  FROM system.access.audit
  WHERE action_name = 'updateRegisteredModelAlias'
    AND event_time >= CURRENT_DATE - INTERVAL 7 DAYS
),
endpoint_updates AS (
  SELECT
    event_time AS endpoint_update_time,
    request_params['name'] AS endpoint_name
  FROM system.access.audit
  WHERE action_name IN ('updateServingEndpoint')
    AND event_time >= CURRENT_DATE - INTERVAL 7 DAYS
)
SELECT
  a.alias_update_time,
  a.model_name,
  a.alias_name,
  a.new_version,
  e.endpoint_update_time,
  CASE
    WHEN e.endpoint_update_time IS NULL THEN 'STALE - No endpoint update after alias change'
    WHEN e.endpoint_update_time < a.alias_update_time THEN 'STALE - Endpoint update predates alias change'
    ELSE 'OK'
  END AS status
FROM alias_updates a
LEFT JOIN endpoint_updates e
  ON e.endpoint_update_time > a.alias_update_time
  AND e.endpoint_update_time < a.alias_update_time + INTERVAL 1 HOUR
ORDER BY a.alias_update_time DESC;
```

### Correct Mitigation

**Immediate stabilization (serve the correct version):**

1. Explicitly update the endpoint configuration to reference the new model version, which triggers a redeployment:

   ```bash
   curl -X PUT -H "Authorization: Bearer $DATABRICKS_TOKEN" \
     -H "Content-Type: application/json" \
     -d '{
       "served_entities": [{
         "name": "fraud-detector-v4",
         "entity_name": "prod_catalog.ml.fraud_detector",
         "entity_version": "4",
         "workload_size": "Small",
         "scale_to_zero_enabled": false
       }]
     }' \
     "$DATABRICKS_HOST/api/2.0/serving-endpoints/fraud-detector-prod/config"
   ```

2. Monitor the deployment until the new version is ready:

   ```bash
   # Poll endpoint status until READY
   while true; do
     state=$(curl -s -H "Authorization: Bearer $DATABRICKS_TOKEN" \
       "$DATABRICKS_HOST/api/2.0/serving-endpoints/fraud-detector-prod" \
       | jq -r '.state.ready')
     echo "$(date): $state"
     [ "$state" = "READY" ] && break
     sleep 10
   done
   ```

3. Validate the endpoint is now serving the correct model version:

   ```python
   # Run the same test payload and verify v4 behavior
   resp = requests.post(
       f"{DATABRICKS_HOST}/serving-endpoints/fraud-detector-prod/invocations",
       headers={"Authorization": f"Bearer {DATABRICKS_TOKEN}"},
       json=payload,
   )
   result = resp.json()
   assert "risk_tier" in result, "Endpoint is still serving v3 (missing risk_tier field)"
   print(f"Serving v4 correctly: {result}")
   ```

**Permanent fix (prevent recurrence):**

4. **Add an endpoint redeployment step to the model promotion CI/CD pipeline.** After any alias update, always trigger an endpoint config update:

   ```python
   # model_promotion.py -- Part of CI/CD pipeline
   import requests

   def promote_model(model_name, new_version, alias, endpoint_name):
       """Promote a model version: update alias AND redeploy endpoint."""

       # Step 1: Update the alias
       requests.post(
           f"{DATABRICKS_HOST}/api/2.0/mlflow/registered-models/set-alias",
           headers={"Authorization": f"Bearer {DATABRICKS_TOKEN}"},
           json={
               "name": model_name,
               "alias": alias,
               "version": str(new_version),
           },
       ).raise_for_status()
       print(f"Alias @{alias} updated to version {new_version}")

       # Step 2: Trigger endpoint redeployment (CRITICAL - do not skip)
       endpoint_resp = requests.get(
           f"{DATABRICKS_HOST}/api/2.0/serving-endpoints/{endpoint_name}",
           headers={"Authorization": f"Bearer {DATABRICKS_TOKEN}"},
       )
       current_config = endpoint_resp.json()["config"]

       # Update the version in the served entity config
       for entity in current_config["served_entities"]:
           if entity["entity_name"] == model_name:
               entity["entity_version"] = str(new_version)

       requests.put(
           f"{DATABRICKS_HOST}/api/2.0/serving-endpoints/{endpoint_name}/config",
           headers={"Authorization": f"Bearer {DATABRICKS_TOKEN}"},
           json={"served_entities": current_config["served_entities"]},
       ).raise_for_status()
       print(f"Endpoint {endpoint_name} redeployment triggered with version {new_version}")

       # Step 3: Wait for deployment and validate
       wait_for_endpoint_ready(endpoint_name)
       validate_endpoint_version(endpoint_name, model_name, new_version)
   ```

5. **Enforce the promotion process with a Databricks Asset Bundle.** Define the endpoint configuration in the bundle so that `databricks bundle deploy` handles both the alias update and the endpoint redeployment atomically:

   ```yaml
   # databricks.yml
   resources:
     model_serving_endpoints:
       fraud-detector-prod:
         config:
           served_entities:
             - entity_name: prod_catalog.ml.fraud_detector
               entity_version: "${var.champion_version}"
               workload_size: Small
               scale_to_zero_enabled: false

   variables:
     champion_version:
       description: "Model version to deploy as champion"
       default: "4"
   ```

6. **Set up the version alignment monitor** as a scheduled job that runs every 15 minutes and alerts on mismatches:

   ```python
   # endpoint_version_monitor.py -- Schedule every 15 minutes
   ENDPOINT_ALIAS_MAP = {
       "fraud-detector-prod": ("prod_catalog.ml.fraud_detector", "champion"),
       "recommendation-prod": ("prod_catalog.ml.recommender", "champion"),
       "churn-model-prod": ("prod_catalog.ml.churn_predictor", "production"),
   }

   for endpoint_name, (model_name, alias) in ENDPOINT_ALIAS_MAP.items():
       aligned = check_endpoint_version_alignment(endpoint_name, model_name, alias)
       if not aligned:
           send_pagerduty_alert(
               summary=f"Model serving endpoint {endpoint_name} version mismatch",
               severity="critical",
               details=f"Endpoint is not serving the version that @{alias} resolves to. "
                        "Run the model promotion pipeline to redeploy."
           )
   ```

### Prevention

- **Never update an alias without redeploying the endpoint.** Treat alias update and endpoint redeployment as an atomic operation. If one fails, roll back the other.

- **Remove direct alias update permissions from data scientists.** Route all alias updates through the CI/CD pipeline that also handles endpoint redeployment. This prevents the scenario where an alias is updated without a corresponding endpoint update.

- **Add a pre-merge CI check** that validates endpoint-alias alignment in the deployment configuration:

  ```python
  def test_endpoint_alias_alignment():
      """CI check: ensure DAB config matches the intended alias version."""
      bundle_config = load_databricks_bundle("databricks.yml")
      for endpoint in bundle_config["resources"]["model_serving_endpoints"]:
          configured_version = endpoint["config"]["served_entities"][0]["entity_version"]
          alias_version = get_alias_version(
              endpoint["config"]["served_entities"][0]["entity_name"],
              "champion"
          )
          assert configured_version == alias_version, (
              f"Bundle configures version {configured_version} but "
              f"@champion points to {alias_version}"
          )
  ```

- **Document the alias-endpoint contract** in your ML platform runbook. Include a diagram showing the data flow: Model Registry (alias) -> Endpoint Config (resolved version) -> Serving Container (cached model). Make it clear that the arrow between "alias" and "endpoint config" is not automatic.

- **Use traffic splitting for safe rollouts** instead of alias swapping. Configure the endpoint with two served entities (old and new version) and gradually shift traffic, rather than doing a hard cutover via alias update:

  ```bash
  curl -X PUT -H "Authorization: Bearer $DATABRICKS_TOKEN" \
    -H "Content-Type: application/json" \
    -d '{
      "served_entities": [
        {"name": "v3", "entity_name": "prod_catalog.ml.fraud_detector",
         "entity_version": "3", "workload_size": "Small", "scale_to_zero_enabled": false},
        {"name": "v4", "entity_name": "prod_catalog.ml.fraud_detector",
         "entity_version": "4", "workload_size": "Small", "scale_to_zero_enabled": false}
      ],
      "traffic_config": {
        "routes": [
          {"served_model_name": "v3", "traffic_percentage": 90},
          {"served_model_name": "v4", "traffic_percentage": 10}
        ]
      }
    }' \
    "$DATABRICKS_HOST/api/2.0/serving-endpoints/fraud-detector-prod/config"
  ```

### Runbook Reference

Link to `runbooks/model-serving-version-alignment.md` if available.

### Postmortem Notes

- This is one of the most common model serving incidents and one of the hardest to diagnose because everything looks correct when examined in isolation. The model registry shows the right alias. The endpoint shows "Ready." The model works correctly when tested locally. The failure is in the gap between the registry and the endpoint -- a gap that has no single monitoring surface.

- The behavior is by design and is documented, but the documentation does not emphasize the operational risk. Many teams assume that aliases work like DNS -- update the record and the new destination is served. In reality, aliases work like a static configuration that must be explicitly reloaded.

- During the confusion window (alias updated but endpoint not redeployed), if an engineer creates a new endpoint referencing `@champion`, that new endpoint will correctly resolve to version 4. This creates an even more confusing state: two endpoints for the same model, one serving v3 and one serving v4, both referencing `@champion`.

- The "rollback" failure (rolling back the alias to v3 when the endpoint was already serving v3) can waste significant incident response time. The team may believe they have rolled back, declare the incident mitigated, and then discover the problem persists -- restarting the investigation from scratch.

- If the endpoint uses auto-scaling with multiple replicas, all replicas will serve the same (stale) version. There is no scenario where some replicas pick up the new version while others do not. The version cache is at the endpoint configuration level, not the replica level.

- Databricks Workflows can be used to create a model promotion job that atomically updates both the alias and the endpoint. Consider using a multi-task job with a dependency chain: (1) validate model, (2) update alias, (3) update endpoint config, (4) wait for ready, (5) run integration tests. If any step fails, the job fails and the on-call engineer is notified before the mismatch can persist.
