# Streaming Failure Triage

> **Purpose:** Route Spark Structured Streaming failures to the correct playbook (DBX-010 through DBX-013).

## Decision Tree

```mermaid
flowchart TD
    START([Streaming pipeline issue reported]) --> STATE{Pipeline state?}

    %% --- Pipeline Stopped ---
    STATE -->|Pipeline stopped / crashed| STOPPED{Error on restart?}
    STOPPED -->|Yes| RESTART_ERR{Error type?}
    RESTART_ERR -->|Schema mismatch /<br/>AnalysisException /<br/>incompatible schema change| DBX010[DBX-010<br/>Streaming Schema Mismatch]
    RESTART_ERR -->|Checkpoint corruption /<br/>OffsetOutOfRange| CP[Check checkpoint directory<br/>integrity, then DBX-010]
    RESTART_ERR -->|Other error| OTHER_STOP[Check driver logs,<br/>stack trace, revisit]

    STOPPED -->|No, just silently stopped| SILENT{Auto-restart enabled?}
    SILENT -->|No| ENABLE[Enable auto-restart /<br/>check job scheduler]
    SILENT -->|Yes, keeps restarting<br/>and stopping| RESTART_ERR

    %% --- Pipeline Running, No Output ---
    STATE -->|Pipeline running<br/>but no new output| RUNNING_Q{Is data arriving<br/>at the source?}
    RUNNING_Q -->|No| SOURCE[Source issue --<br/>check upstream producer]
    RUNNING_Q -->|Yes| LAG{Check processing lag<br/>and batch duration metrics}
    LAG -->|Lag increasing steadily| DBX011[DBX-011<br/>Streaming Lag &<br/>Throughput Degradation]
    LAG -->|Lag stable but<br/>output empty| QUARANTINE{What percentage of<br/>records are quarantined?}
    QUARANTINE -->|High quarantine ratio| DBX013[DBX-013<br/>Streaming Data Quality /<br/>Quarantine Overflow]
    QUARANTINE -->|Low or zero quarantine| SINK[Check sink permissions<br/>and write path]

    %% --- Pipeline Running, Slow or OOM ---
    STATE -->|Pipeline running<br/>but OOM / slow| PERF{State store size?}
    PERF -->|State store large<br/>and growing| DBX012[DBX-012<br/>Streaming State Store<br/>Overflow / OOM]
    PERF -->|State store normal| PERF2{Shuffle partitions<br/>or executor count<br/>undersized?}
    PERF2 -->|Yes| DBX011_P[DBX-011<br/>Streaming Lag &<br/>Throughput Degradation]
    PERF2 -->|No| PERF_LOGS[Collect GC logs and<br/>executor metrics, revisit]

    %% --- Pipeline Green, Empty Output ---
    STATE -->|Pipeline green in UI<br/>but output table empty| GREEN_Q{Are watermarks<br/>advancing?}
    GREEN_Q -->|No| SOURCE2[Source may be empty --<br/>verify upstream]
    GREEN_Q -->|Yes| QUARANTINE2{Quarantine ratio?}
    QUARANTINE2 -->|High| DBX013_2[DBX-013<br/>Streaming Data Quality /<br/>Quarantine Overflow]
    QUARANTINE2 -->|Normal| FILTER[Check filter predicates<br/>and join conditions<br/>for logic errors]
```

## Summary Table

| Symptom | Likely Cause | Playbook |
|---|---|---|
| Pipeline stopped; schema mismatch on restart | Incompatible upstream schema change or checkpoint/schema conflict | DBX-010 |
| Pipeline running but lag increasing | Throughput cannot keep up with ingest rate; under-provisioned cluster or skewed partitions | DBX-011 |
| Pipeline running but OOM or frequent GC pauses | State store has grown beyond executor memory; missing watermark or unbounded aggregation | DBX-012 |
| Pipeline green in UI but output table is empty or nearly empty | High quarantine ratio dropping most records; DQ rules too strict or schema drift causing parse failures | DBX-013 |
| Pipeline silently stops and restarts repeatedly | Underlying error masked by auto-restart; check driver logs for root cause, then route accordingly | DBX-010 (start here) |
