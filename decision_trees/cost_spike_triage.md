# Cost Spike Triage

> **Purpose:** Route unexpected cost increases to the correct playbook (DBX-050 through DBX-052) or to compute playbooks (DBX-030, DBX-031) when compute is the source.

## Decision Tree

```mermaid
flowchart TD
    START([Cost spike detected]) --> SKU{Which SKU is spiking?}

    %% --- Model Serving ---
    SKU -->|Model Serving| MS1{Can you identify<br/>the calling principal?}
    MS1 -->|Anonymous or unknown SP| DBX050[DBX-050<br/>Anonymous SP /<br/>Model Serving Cost Spike]
    MS1 -->|Known principal| MS2{Traffic volume<br/>expected?}
    MS2 -->|No, unexpectedly high| MS3{Single endpoint or<br/>multiple endpoints?}
    MS3 -->|Single endpoint| MS4[Check endpoint autoscaling<br/>config and request logs]
    MS3 -->|Multiple endpoints| DBX051_MS[DBX-051<br/>High API Volume /<br/>Runaway Automation]
    MS2 -->|Yes, expected growth| MS_OK[Scale is legitimate --<br/>review provisioned throughput<br/>and budget alerts]

    %% --- Serverless Jobs ---
    SKU -->|Serverless Jobs| SJ1{Is billing<br/>disproportionate to<br/>data processed?}
    SJ1 -->|Yes| DBX052[DBX-052<br/>Serverless Job<br/>Billing Anomaly]
    SJ1 -->|No, proportional| SJ2{New jobs or<br/>schedule changes?}
    SJ2 -->|Yes| SJ_REVIEW[Review new job definitions<br/>and schedules]
    SJ2 -->|No| SJ3[Check for retry storms<br/>or fan-out explosion]

    %% --- Classic Compute ---
    SKU -->|Classic Compute<br/>Interactive or Job clusters| CC1{Cluster type?}
    CC1 -->|Interactive / all-purpose| CC2{Cluster left running<br/>idle?}
    CC2 -->|Yes| CC_IDLE[Terminate idle cluster,<br/>set auto-termination policy]
    CC2 -->|No, actively used| CC3{Right-sized?}
    CC3 -->|Over-provisioned| DBX030[DBX-030<br/>Compute Right-Sizing]
    CC3 -->|Correct size but<br/>high utilization| DBX031[DBX-031<br/>Compute OOM /<br/>Executor Failures]

    CC1 -->|Job cluster| CC4{Job retries or<br/>duplicate runs?}
    CC4 -->|Yes, excessive retries| CC_RETRY[Fix failing job to<br/>stop retry cost burn]
    CC4 -->|No| DBX030_J[DBX-030<br/>Compute Right-Sizing]

    %% --- SQL Warehouse ---
    SKU -->|SQL Warehouse| SQL1{Warehouse type?}
    SQL1 -->|Serverless SQL| SQL2{Identifiable query<br/>or user?}
    SQL2 -->|Yes| SQL3[Review query profile<br/>and warehouse scaling]
    SQL2 -->|No, unknown| DBX051_SQL[DBX-051<br/>Unknown SP /<br/>High API Volume]
    SQL1 -->|Pro / Classic SQL| SQL4{Warehouse auto-stop<br/>configured?}
    SQL4 -->|No| SQL_FIX[Enable auto-stop,<br/>review scaling bounds]
    SQL4 -->|Yes| SQL5[Check for long-running<br/>queries or dashboard<br/>refresh storms]

    %% --- Unknown / Mixed ---
    SKU -->|Unknown or mixed| MIXED[Break down by SKU in<br/>system.billing.usage,<br/>then revisit]
```

## Summary Table

| Symptom | Likely Cause | Playbook |
|---|---|---|
| Model Serving cost spike from anonymous or unknown service principal | Leaked token, misconfigured automation, or external caller hitting serving endpoint | DBX-050 |
| High API volume from unknown service principal across multiple endpoints | Runaway automation or credential misuse generating excessive API calls | DBX-051 |
| Serverless job billing disproportionate to data volume processed | Inefficient query plan, excessive shuffles, or billing anomaly in serverless execution | DBX-052 |
| Classic compute cost increase, cluster over-provisioned or idle | Right-sizing needed; interactive cluster left running or job cluster too large for workload | DBX-030 |
| Classic compute cost increase with OOM or executor failures causing retries | Under-provisioned memory leading to cascading failures and expensive retries | DBX-031 |
| SQL Warehouse cost spike from unknown queries | Unknown service principal or dashboard refresh storm driving warehouse uptime | DBX-051 |
