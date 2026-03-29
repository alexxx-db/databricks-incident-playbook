# Delta Failure Triage

> **Purpose:** Route Delta Lake read and write failures to the correct playbook (DBX-001 through DBX-004).

## Decision Tree

```mermaid
flowchart TD
    START([Delta table issue reported]) --> RW{Read failure or<br/>write failure?}

    %% --- Write Failure Branch ---
    RW -->|Write failure| W1{Exception type?}
    W1 -->|ConcurrentModificationException<br/>or ConflictException| W_CONFLICT[Concurrent write conflict]
    W_CONFLICT --> DBX002[DBX-002<br/>Delta Write Conflict Resolution]

    W1 -->|CorruptedLogException<br/>or checkpoint error| W_CORRUPT[Transaction log corruption]
    W_CORRUPT --> DBX001[DBX-001<br/>Delta Log Corruption Recovery]

    W1 -->|Other write error| W_OTHER{Table size or<br/>partition issue?}
    W_OTHER -->|Yes, large table / skew| DBX004_W[DBX-004<br/>Delta Performance &<br/>Optimization]
    W_OTHER -->|No, unknown| W_LOGS[Collect driver logs,<br/>DESCRIBE HISTORY, revisit]

    %% --- Read Failure Branch ---
    RW -->|Read failure| R1{Error type?}
    R1 -->|FileNotFoundException<br/>or data file missing| R_MISSING{Was VACUUM run<br/>recently?}
    R_MISSING -->|Yes| DBX003[DBX-003<br/>Delta Retention &<br/>Vacuum Recovery]
    R_MISSING -->|No| R_LOG_CHECK{Is _delta_log intact?}
    R_LOG_CHECK -->|No, log files missing| DBX001_R[DBX-001<br/>Delta Log Corruption Recovery]
    R_LOG_CHECK -->|Yes| R_STALE[Check time-travel version /<br/>external reader cache]

    R1 -->|No error, but reads<br/>are slow| R_SLOW{Small-file problem<br/>or missing Z-ORDER?}
    R_SLOW -->|Yes| DBX004[DBX-004<br/>Delta Performance &<br/>Optimization]
    R_SLOW -->|Unclear| R_METRICS[Check table metrics:<br/>numFiles, sizeInBytes,<br/>then revisit]

    R1 -->|Schema mismatch<br/>or column not found| R_SCHEMA[Check DESCRIBE HISTORY<br/>for schema evolution events]
    R_SCHEMA --> DBX003_S[DBX-003 if retention /<br/>version issue; otherwise<br/>review upstream writer]
```

## Summary Table

| Symptom | Likely Cause | Playbook |
|---|---|---|
| `ConcurrentModificationException` / `ConflictException` on write | Multiple writers conflicting on the same table or partition | DBX-002 |
| `CorruptedLogException` / checkpoint errors | Transaction log corruption or incomplete checkpoint | DBX-001 |
| `FileNotFoundException` after recent VACUUM | VACUUM deleted files still referenced by active readers or time-travel queries | DBX-003 |
| `FileNotFoundException` with intact _delta_log, no recent VACUUM | External process deleted data files, or storage-level issue | DBX-001 |
| Slow reads, no error | Small-file problem, missing OPTIMIZE/Z-ORDER, or stale statistics | DBX-004 |
| Schema mismatch on read | Schema evolution conflict or retention/version mismatch | DBX-003 |
