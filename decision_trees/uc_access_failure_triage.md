# Unity Catalog Access Failure Triage

> **Purpose:** Route Unity Catalog permission and access errors to the correct playbook (DBX-020 through DBX-023).

## Decision Tree

```mermaid
flowchart TD
    START([Access failure reported]) --> ERR{Error type?}

    %% --- PERMISSION_DENIED ---
    ERR -->|PERMISSION_DENIED| PD1{Does a direct GRANT<br/>exist for this principal?}
    PD1 -->|Yes, grant exists| PD_LAG{Was the grant<br/>applied recently<br/>< 5 min ago?}
    PD_LAG -->|Yes| DBX020[DBX-020<br/>UC Grant Propagation Lag]
    PD_LAG -->|No, grant is old| PD_SCOPE{Is the grant at the<br/>correct scope?<br/>catalog > schema > table}
    PD_SCOPE -->|Wrong scope| DBX020_2[DBX-020<br/>Fix grant scope]
    PD_SCOPE -->|Correct scope| PD_TAG{Is a tag-based<br/>policy also in effect?}
    PD_TAG -->|Yes| DBX021[DBX-021<br/>Tag-Based Policy Conflict]
    PD_TAG -->|No| PD_EXT{Is this an<br/>external location?}
    PD_EXT -->|Yes| STORAGE[Check storage credential<br/>and external location<br/>permissions]
    PD_EXT -->|No| PD_LOGS[Check audit logs for<br/>deny reason, revisit]

    PD1 -->|No, grant missing| PD_TAG2{Should access come<br/>from a tag-based policy?}
    PD_TAG2 -->|Yes| TAG_CHECK{Are tags correct<br/>on the object?}
    TAG_CHECK -->|Tags missing or<br/>wrong variant| DBX021_2[DBX-021<br/>Tag-Based Policy --<br/>Check Tag Variants]
    TAG_CHECK -->|Tags correct| DBX023[DBX-023<br/>Tag Inheritance Confusion]
    PD_TAG2 -->|No, should be direct grant| GRANT_FIX[Add the missing GRANT]

    %% --- TABLE_OR_VIEW_NOT_FOUND ---
    ERR -->|TABLE_OR_VIEW_NOT_FOUND<br/>intermittent| META{Is this cross-region<br/>or cross-metastore?}
    META -->|Yes| DBX022[DBX-022<br/>Metastore Replication Lag]
    META -->|No, same metastore| META2{Does the object exist<br/>when queried directly?}
    META2 -->|Yes, sometimes visible| DBX022_2[DBX-022<br/>Metastore Replication /<br/>Cache Lag]
    META2 -->|No, never visible| OBJ_CHECK[Object may be deleted<br/>or in a different catalog --<br/>verify three-level namespace]

    %% --- Tag Inheritance ---
    ERR -->|Access works for parent<br/>but not child objects| INHERIT{Tag inheritance<br/>expected?}
    INHERIT -->|Yes| DBX023_2[DBX-023<br/>Tag Inheritance Confusion]
    INHERIT -->|No| PD1

    %% --- External Location ---
    ERR -->|Cannot access<br/>external location| EXT1{Storage credential<br/>valid?}
    EXT1 -->|No, expired or wrong| CRED_FIX[Rotate / fix storage<br/>credential, then retest]
    EXT1 -->|Yes| EXT2{External location<br/>path matches?}
    EXT2 -->|No| PATH_FIX[Correct the external<br/>location path]
    EXT2 -->|Yes| DBX020_EXT[DBX-020<br/>Check grant on<br/>external location]
```

## Summary Table

| Symptom | Likely Cause | Playbook |
|---|---|---|
| PERMISSION_DENIED immediately after adding a GRANT | Grant propagation lag; Unity Catalog metadata has not converged across all nodes | DBX-020 |
| PERMISSION_DENIED despite correct tags on the object | Tag variant mismatch (case, namespace, typo) or policy misconfiguration | DBX-021 |
| TABLE_OR_VIEW_NOT_FOUND intermittently | Metastore replication lag, especially in cross-region or multi-metastore setups | DBX-022 |
| Access works on catalog/schema but fails on child tables | Tag inheritance does not propagate automatically to child objects; tags must be set explicitly or inheritance rules reviewed | DBX-023 |
| Cannot access external location / storage credential error | Expired or misconfigured storage credential, or missing GRANT on the external location | DBX-020 (external location) |
