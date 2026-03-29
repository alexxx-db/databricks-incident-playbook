## [DBX-XXX] Incident Title

**Class:** [delta / streaming / unity_catalog / compute / model_serving / cost / asset_bundles]
**Severity:** P1 / P2 / P3
**Databricks Components:** [e.g., Delta Lake, Unity Catalog, Serverless SQL, MLflow]
**Cloud:** AWS / Azure / Both
**Reproducible:** Yes / Partially / No (with reason)

---

### Symptom

What the on-call engineer sees first. Not the root cause — the observable symptom. Error message, metric spike, user report, alert. Be specific. Include realistic log snippets or error strings.

### Initial Wrong Hypothesis

What any reasonable engineer concludes in the first 15 minutes given the symptom. Explain why this hypothesis is logical — not stupid. Then explain exactly why it is wrong.

### Investigation Path

The actual sequence of steps taken to find the root cause. Include:

- Which logs were checked and what they showed
- Which system table queries were run (include the SQL)
- The moment the wrong hypothesis was disproven
- The signal that pointed to the real cause

### Root Cause

One to three paragraphs. The actual mechanism. Reference the specific Databricks component behavior that caused it. If this behavior is undocumented or counterintuitive, say so explicitly.

### Detection Signal

The single most reliable early indicator of this incident class. Expressed as: "Look for X in Y." Should be actionable enough to add to a runbook. Include the exact log pattern, metric name, or system table query.

### Correct Mitigation

Step-by-step resolution. Numbered list. Include exact commands, notebook snippets, or SQL where non-obvious. Distinguish between immediate stabilization (stop the bleeding) and permanent fix (prevent recurrence).

### Prevention

What to add to your environment to prevent this or detect it earlier. May include: cluster policies, Delta table properties, UC permission audit queries, system table monitors, or DAB configuration guards.

### Runbook Reference

Link to runbooks/ directory if a runbook exists for this incident class.

### Postmortem Notes

Observations that don't fit elsewhere. Gotchas, version-specific behaviors, known open Databricks issues, or things that would have cut investigation time in half if known in advance.
