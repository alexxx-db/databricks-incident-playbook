# What Is Broken? -- Top-Level Incident Triage

> **Purpose:** This is the FIRST file an on-call engineer opens during an incident.
> Start here, identify the symptom, then follow the branch to the appropriate decision tree or playbook.

## Decision Tree

```mermaid
flowchart TD
    START([Incident reported]) --> SYMPTOM{What is the symptom?}

    SYMPTOM -->|Data is missing or stale| MISSING[Data Missing / Stale]
    SYMPTOM -->|Job failed with an error| FAILED[Job Failed]
    SYMPTOM -->|Job succeeded but output is wrong| WRONG[Wrong Output]
    SYMPTOM -->|Access denied| ACCESS[Access Denied]
    SYMPTOM -->|Cost spike| COST[Cost Spike]
    SYMPTOM -->|Endpoint unavailable| ENDPOINT[Endpoint Unavailable]

    %% --- Data Missing / Stale ---
    MISSING --> MISSING_Q{Is the source a streaming pipeline?}
    MISSING_Q -->|Yes| STREAMING_TREE[[streaming_failure_triage.md]]
    MISSING_Q -->|No| MISSING_BATCH{Is the upstream job visible in the scheduler?}
    MISSING_BATCH -->|Job not scheduled / missing| DBX_JOBS[[Check job definition & scheduler]]
    MISSING_BATCH -->|Job ran but table is stale| DELTA_TREE_R[[delta_failure_triage.md<br/>Read-failure branch]]

    %% --- Job Failed ---
    FAILED --> FAILED_Q{Error category?}
    FAILED_Q -->|Delta / table error| DELTA_TREE_W[[delta_failure_triage.md]]
    FAILED_Q -->|Streaming error| STREAMING_TREE2[[streaming_failure_triage.md]]
    FAILED_Q -->|Permission / access error| UC_TREE[[uc_access_failure_triage.md]]
    FAILED_Q -->|Compute / cluster error| COMPUTE{Cluster failed to start<br/>or OOM?}
    COMPUTE -->|Cluster won't start| DBX030[DBX-030]
    COMPUTE -->|OOM / executor lost| DBX031[DBX-031]
    FAILED_Q -->|Unknown or other| LOGS[Check driver logs &<br/>stack trace, then revisit]

    %% --- Wrong Output ---
    WRONG --> WRONG_Q{Are row counts correct?}
    WRONG_Q -->|No, rows missing| DELTA_TREE_W2[[delta_failure_triage.md<br/>Write-failure branch]]
    WRONG_Q -->|Rows present but values wrong| WRONG_SCHEMA{Schema drift or<br/>upstream change?}
    WRONG_SCHEMA -->|Schema changed| DBX010[DBX-010]
    WRONG_SCHEMA -->|Data quality issue| DQ[Check DQ expectations /<br/>quarantine -- DBX-013]

    %% --- Access Denied ---
    ACCESS --> UC_TREE2[[uc_access_failure_triage.md]]

    %% --- Cost Spike ---
    COST --> COST_TREE[[cost_spike_triage.md]]

    %% --- Endpoint Unavailable ---
    ENDPOINT --> EP_Q{Which endpoint type?}
    EP_Q -->|Model Serving| DBX050[DBX-050 / DBX-051]
    EP_Q -->|SQL Warehouse| DBX_SQL[Check warehouse state &<br/>scaling config]
    EP_Q -->|REST API / workspace| DBX_WS[Check workspace region<br/>status page]
```

## Quick-Reference Table

| Symptom | Start Here | Key Playbooks |
|---|---|---|
| Data is missing or stale | [streaming_failure_triage.md](streaming_failure_triage.md) (if streaming) or [delta_failure_triage.md](delta_failure_triage.md) (if batch) | DBX-003, DBX-011 |
| Job failed with an error | Identify error class first, then route to the matching triage tree | DBX-001, DBX-002, DBX-010, DBX-020, DBX-030, DBX-031 |
| Job succeeded but output is wrong | [delta_failure_triage.md](delta_failure_triage.md) for row-count issues; DBX-010 for schema drift; DBX-013 for data quality | DBX-010, DBX-013 |
| Access denied | [uc_access_failure_triage.md](uc_access_failure_triage.md) | DBX-020, DBX-021, DBX-022, DBX-023 |
| Cost spike | [cost_spike_triage.md](cost_spike_triage.md) | DBX-050, DBX-051, DBX-052, DBX-030, DBX-031 |
| Endpoint unavailable | Check endpoint type; Model Serving routes to DBX-050/051; SQL Warehouse and workspace issues route to platform status | DBX-050, DBX-051 |
