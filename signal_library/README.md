# Signal Library

A fast-lookup reference for log patterns, system table predicates, and metric anomalies that map to specific incident classes in the Databricks Incident Playbook.

## Purpose

During an active incident, engineers need to quickly match what they are seeing in logs or dashboards to a known incident class. This library provides that mapping. Each signal entry tells you exactly where to look, what pattern to match, what it means, and what to do next.

## Organization

Signals are organized by Databricks component:

| File | Component | Incident Classes |
|------|-----------|-----------------|
| [delta_signals.md](delta_signals.md) | Delta Lake (transactions, VACUUM, checkpoints) | DBX-001 through DBX-004 |
| [streaming_signals.md](streaming_signals.md) | Structured Streaming and Lakeflow | DBX-010 through DBX-013 |
| [uc_signals.md](uc_signals.md) | Unity Catalog (permissions, tags, metastore) | DBX-020 through DBX-023 |
| [compute_signals.md](compute_signals.md) | Compute (clusters, serverless, autoscaling) | DBX-030 through DBX-033 |
| [model_serving_signals.md](model_serving_signals.md) | Model Serving, Vector Search, MLflow | DBX-040 through DBX-043, DBX-050 |

## How to Use

1. Identify the component area (Delta, Streaming, UC, Compute, or Serving).
2. Open the corresponding signal file.
3. Search for the log message, metric name, or error string you are seeing.
4. Follow the **Next Step** to confirm the incident class.
5. Switch to the decision tree for the matched incident class to begin structured triage.

## Signal Entry Format

Each signal follows this structure:

```
### Signal Name
**Log/Table/Metric:** [where to find it]
**Pattern:** [exact string, regex, or SQL predicate]
**Meaning:** [what this signal indicates]
**Next Step:** [what to check immediately after seeing this]
**Incident Classes:** [DBX-XXX, DBX-YYY]
```
