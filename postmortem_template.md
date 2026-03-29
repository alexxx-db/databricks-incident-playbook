# Postmortem: [Incident Title]

## 1. Incident Summary

| Field | Value |
|-------|-------|
| **What broke** | |
| **When (start → resolution)** | YYYY-MM-DD HH:MM UTC → YYYY-MM-DD HH:MM UTC |
| **Duration** | |
| **Severity** | P1 / P2 / P3 |
| **Impact** | [Who was affected, how many users/pipelines/tables, business impact] |

## 2. Timeline

> **Reconstruction note:** Reconstruct from `system.access.audit`, Spark driver logs, and Lakeflow event log before relying on memory or Slack. Timestamps from system tables are authoritative — human recollection of "when I first noticed" is reliably 10-30 minutes late.

| Timestamp (UTC) | Event | Who | Source |
|-----------------|-------|-----|--------|
| | First anomalous signal (may predate detection) | system | [system table / metric / log] |
| | Alert fired or user report received | | [PagerDuty / Slack / email] |
| | First responder engaged | | |
| | Initial hypothesis formed | | |
| | Initial hypothesis disproven | | [what evidence] |
| | Correct root cause identified | | [what signal] |
| | Immediate mitigation applied | | |
| | Service restored / incident resolved | | |
| | Permanent fix deployed | | |

## 3. Wrong Hypotheses

For each wrong hypothesis, document it without judgment. The goal is to understand the information environment at the time, not to assign blame.

### Hypothesis 1: [Title]

- **Formed at:** [timestamp]
- **Time spent investigating:** [duration]
- **Why it was reasonable:** [what signals pointed here]
- **Why it was wrong:** [what it failed to explain]
- **What disproved it:** [specific log line, query result, or observation]

### Hypothesis 2: [Title]

- **Formed at:** [timestamp]
- **Time spent investigating:** [duration]
- **Why it was reasonable:** [what signals pointed here]
- **Why it was wrong:** [what it failed to explain]
- **What disproved it:** [specific log line, query result, or observation]

## 4. Root Cause

One paragraph describing the actual mechanism that caused the incident. Reference the specific Databricks component behavior. If this behavior is undocumented or counterintuitive, say so. Link to the relevant playbook if one exists (e.g., DBX-001).

## 5. Contributing Factors

What made this incident possible beyond the proximate cause. These are the systemic conditions that allowed the root cause to manifest as an outage rather than a caught error.

- [ ] Missing or insufficient monitoring
- [ ] Configuration that diverged from best practice (specify)
- [ ] Permission or access control gap
- [ ] Undocumented platform behavior
- [ ] Process gap (e.g., no pre-deploy validation, no runbook)
- [ ] Dependency on an assumption that was once true but is no longer
- [ ] Other: [describe]

## 6. Detection Gap

Why was this not caught earlier? Be specific.

- **Expected detection method:** [what should have caught this]
- **Why it didn't work:** [missing alert, wrong threshold, alert fatigue, no alert existed]
- **Actual detection method:** [how it was actually discovered]
- **Detection latency:** [time between first anomalous signal and first human awareness]
- **MTTD improvement target:** [what would have caught it faster]

## 7. Action Items

| # | Action | Type | Owner | Due Date | Status |
|---|--------|------|-------|----------|--------|
| 1 | | Prevent / Detect / Mitigate | | | |
| 2 | | Prevent / Detect / Mitigate | | | |
| 3 | | Prevent / Detect / Mitigate | | | |

**Type definitions:**
- **Prevent:** Stop this class of incident from occurring
- **Detect:** Catch this incident faster (reduce MTTD)
- **Mitigate:** Reduce impact or recovery time (reduce MTTR)

## 8. Evidence Links

Include the actual SQL queries and results that prove the root cause. Future investigators should be able to re-run these queries (adjusting time windows) if a similar incident recurs.

### Query 1: [description]

```sql
-- Replace parameters with actual values used during investigation
```

**Result summary:** [what this showed]

### Query 2: [description]

```sql
```

**Result summary:** [what this showed]

---

**Postmortem author:** [name]
**Postmortem date:** [date]
**Review date:** [date of team review]
**Related playbook(s):** [DBX-XXX]
