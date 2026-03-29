# databricks-incident-playbooks

> You are not reading this because things are going well.
>
> This repo is a field manual for Databricks platform incidents — organized by failure class, written by someone who has been on-call for them. Each playbook documents the symptom that woke you up, the wrong hypothesis you formed in the first 15 minutes, the correct RCA, and the specific log signal or system table query that confirmed it.
>
> Every wrong hypothesis is included deliberately. Pattern-matching on your first instinct is how you stay wrong for four hours.

---

## During an Active Incident (30-second orientation)

1. **Start here:** Open [`decision_trees/what_is_broken.md`](decision_trees/what_is_broken.md). Pick the branch that matches what you're seeing.
2. **Follow the decision tree** to the class-specific triage file. It will route you to a playbook ID.
3. **Open the playbook.** Read the **Symptom** and **Initial Wrong Hypothesis** sections first. If the wrong hypothesis matches what you're currently thinking — stop and read the rest.
4. **Run the detection signal query.** Every playbook has one. Copy it, replace the parameters, run it against your workspace.
5. **Execute the mitigation steps** in order. Immediate stabilization first, permanent fix later.

If you need to search by symptom instead of navigating the tree: open [`PLAYBOOK_INDEX.md`](PLAYBOOK_INDEX.md) and scan the **Detection Signal** column.

If you need a raw signal pattern to grep for: check the [`signal_library/`](signal_library/) files.

## Proactive Use (pre-incident runbook review)

- **Run the runbooks** in [`runbooks/`](runbooks/) on a schedule. They check for the conditions that precede these incidents.
- **Add the detection signals** from relevant playbooks to your monitoring stack.
- **Run the SQL query pack** ([`runbooks/system_tables_incident_query_pack.sql`](runbooks/system_tables_incident_query_pack.sql)) periodically against your system tables. Several queries detect problems days before they become incidents.
- **Template your postmortems** with [`postmortem_template.md`](postmortem_template.md). The structure forces you to document wrong hypotheses and detection gaps — the two things most postmortems skip.

## Incident Class Map

| Symptom | Class | Decision Tree | Playbook IDs | Typical MTTD | Typical MTTR |
|---------|-------|---------------|-------------|--------------|-------------|
| Table reads fail with `AnalysisException` or writes fail with checkpoint errors | delta | [delta_failure_triage](decision_trees/delta_failure_triage.md) | DBX-001, DBX-004 | 5 min | 1-4 hr |
| Concurrent write jobs cascade-failing with conflict exceptions | delta | [delta_failure_triage](decision_trees/delta_failure_triage.md) | DBX-002 | 10 min | 30 min |
| `FileNotFoundException` on a Delta table after VACUUM | delta | [delta_failure_triage](decision_trees/delta_failure_triage.md) | DBX-003 | 5 min | 15 min |
| Streaming job fails on restart with schema mismatch | streaming | [streaming_failure_triage](decision_trees/streaming_failure_triage.md) | DBX-010 | 5 min | 30 min |
| Pipeline running but data is hours stale | streaming | [streaming_failure_triage](decision_trees/streaming_failure_triage.md) | DBX-011, DBX-013 | 2-4 hr | 30 min |
| Streaming job OOM after days/weeks of running | streaming | [streaming_failure_triage](decision_trees/streaming_failure_triage.md) | DBX-012 | 1-7 days | 1-2 hr |
| User gets PERMISSION_DENIED despite valid grant | unity_catalog | [uc_access_failure_triage](decision_trees/uc_access_failure_triage.md) | DBX-020, DBX-021 | 5 min | 10-30 min |
| Intermittent TABLE_NOT_FOUND for existing tables | unity_catalog | [uc_access_failure_triage](decision_trees/uc_access_failure_triage.md) | DBX-022 | 15 min | 5 min |
| ABAC policy grants access inconsistently across users | unity_catalog | [uc_access_failure_triage](decision_trees/uc_access_failure_triage.md) | DBX-021, DBX-023 | 1-24 hr | 1-2 hr |
| Scheduled job suddenly 5x slower, no code changes | compute | [what_is_broken](decision_trees/what_is_broken.md) | DBX-030 | 15 min | 5 min |
| Cluster resizing every 2-5 min, worse performance than fixed | compute | [what_is_broken](decision_trees/what_is_broken.md) | DBX-031 | 30 min | 15 min |
| Long job fails at 90% and restarts from scratch on retry | compute | [what_is_broken](decision_trees/what_is_broken.md) | DBX-032 | 5 min | 2-4 hr |
| Job hangs indefinitely with idle executors | compute | [what_is_broken](decision_trees/what_is_broken.md) | DBX-033 | 30 min | 15 min |
| Model endpoint returns 503 after weekend/idle period | model_serving | [what_is_broken](decision_trees/what_is_broken.md) | DBX-040 | 5 min | 3-5 min |
| RAG app returns stale results despite updated source data | model_serving | [what_is_broken](decision_trees/what_is_broken.md) | DBX-041 | 1-24 hr | 15 min |
| MLflow traces fragmented — broken parent-child spans | model_serving | [what_is_broken](decision_trees/what_is_broken.md) | DBX-042 | 1-7 days | 1 hr |
| Model endpoint serving wrong version after alias update | model_serving | [what_is_broken](decision_trees/what_is_broken.md) | DBX-043 | 15 min | 15 min |
| 15-20% of DBU spend unattributed in billing | cost | [cost_spike_triage](decision_trees/cost_spike_triage.md) | DBX-050 | 1-30 days | 2 hr |
| Massive cost spike from unknown service principal | cost | [cost_spike_triage](decision_trees/cost_spike_triage.md) | DBX-051 | 1-7 days | 1 hr |
| Serverless job billed 10-20x expected for short tasks | cost | [cost_spike_triage](decision_trees/cost_spike_triage.md) | DBX-052 | 1-30 days | 1 hr |
| `bundle deploy` exits 0 but resources are missing | asset_bundles | [what_is_broken](decision_trees/what_is_broken.md) | DBX-060 | 5 min-days | 30 min |
| Job works in dev but fails or behaves differently in prod | asset_bundles | [what_is_broken](decision_trees/what_is_broken.md) | DBX-061 | 5 min | 1 hr |
| Users lose permissions after bundle deployment | asset_bundles | [what_is_broken](decision_trees/what_is_broken.md) | DBX-062 | 5 min-1 hr | 15 min |

## Stack and Version Assumptions

All playbooks assume:

- **Databricks** on AWS and/or Azure (noted per playbook)
- **Unity Catalog** enabled with system tables accessible (`system.access.audit`, `system.billing.usage`, `system.information_schema.*`, `system.compute.clusters`, `system.lakeflow.*`, `system.serving.*`)
- **Delta Lake** (default storage format, managed and external tables)
- **Lakeflow / Declarative Pipelines** (formerly DLT)
- **Mosaic AI** — Model Serving, Vector Search, Agent Framework
- **MLflow 3.x**
- **Databricks Asset Bundles** for CI/CD
- **Serverless compute** (SQL warehouses, serverless jobs, serverless pipelines)
- **DBR 14.x+** / Spark 3.5+

All incidents are synthetic/sanitized composites. No customer names, no proprietary data, no internal Databricks tooling. Everything is reproducible from a standard Databricks workspace with Unity Catalog enabled.

## Repository Structure

```
playbooks/           # 23 incident playbooks organized by failure class
  00_template.md     # Canonical template — every playbook follows this structure
  delta/             # DBX-001 through DBX-004
  streaming/         # DBX-010 through DBX-013
  unity_catalog/     # DBX-020 through DBX-023
  compute/           # DBX-030 through DBX-033
  model_serving/     # DBX-040 through DBX-043
  cost/              # DBX-050 through DBX-052
  asset_bundles/     # DBX-060 through DBX-062
runbooks/            # Executable Python tools + SQL query pack
decision_trees/      # Mermaid-diagram triage flowcharts
signal_library/      # Fast-lookup signal references by component
PLAYBOOK_INDEX.md    # Master table of all playbooks (scan during incidents)
postmortem_template.md
```

## How to Contribute

1. **Open an issue** using the [new incident class template](.github/ISSUE_TEMPLATE/new_incident_class.md). Fill in symptom, wrong hypothesis, root cause, and detection signal.
2. **Follow the playbook template** (`playbooks/00_template.md`). Every section is required. Every playbook needs a system table query.
3. **Add a row to PLAYBOOK_INDEX.md** before your playbook is considered complete.
4. **Write the wrong hypothesis charitably.** These are not stupid mistakes. Explain why the hypothesis was reasonable given what the engineer could see at the time.

## Severity Definitions

- **P1:** Data loss risk or customer-facing outage
- **P2:** Degraded functionality or delayed data
- **P3:** Operational nuisance, no SLA impact

---

*Maintained by [Alex Barreto](https://github.com/axbo) — Data & AI Practice Lead, Entrada AI*
