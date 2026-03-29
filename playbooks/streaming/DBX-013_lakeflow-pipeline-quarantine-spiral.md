## [DBX-013] Lakeflow Pipeline Quarantine Spiral

**Class:** streaming
**Severity:** P1
**Databricks Components:** Lakeflow Declarative Pipelines, Delta Lake
**Cloud:** Both
**Reproducible:** Yes

---

### Symptom

A Lakeflow (DLT) pipeline enters RUNNING state and shows a green checkmark in the UI. The pipeline graph renders normally. However, downstream consumers report that output tables are empty or have not been updated in hours. A quick check confirms the problem:

```sql
SELECT COUNT(*) AS row_count, MAX(_commit_timestamp) AS last_update
FROM catalog.schema.cleaned_orders;
```

```
+-----------+---------------------+
| row_count | last_update         |
+-----------+---------------------+
|         0 | NULL                |
+-----------+---------------------+
```

The pipeline has been running for 3 hours. Zero rows in the output table.

Meanwhile, the quarantine table is growing rapidly:

```sql
SELECT COUNT(*) AS quarantined_rows, MAX(_quarantined_timestamp) AS latest
FROM catalog.schema.cleaned_orders_quarantine;
```

```
+------------------+---------------------+
| quarantined_rows | latest              |
+------------------+---------------------+
|        2,847,103 | 2026-03-29 12:31:45 |
+------------------+---------------------+
```

Every single record is being quarantined. The pipeline is "working" -- it is reading input, evaluating constraints, quarantining failed rows, and reporting success.

### Initial Wrong Hypothesis

**"The source data is bad."** The engineer sees 2.8 million records in quarantine with data quality violations. They inspect a sample:

```sql
SELECT * FROM catalog.schema.cleaned_orders_quarantine LIMIT 10;
```

The records look normal -- they have valid order IDs, amounts, timestamps. The engineer concludes something must be wrong with the upstream data and starts investigating the source system. They open a ticket with the data producer team. This wastes 30-60 minutes.

A second wrong hypothesis: **"The constraint thresholds need adjustment."** The engineer considers relaxing the constraint violation thresholds to allow more data through, reasoning that the data quality rules are too strict. This is dangerous -- it masks the bug and lets potentially invalid data through.

### Investigation Path

1. **Check the pipeline event log for flow progress.** Query the event log to see the quarantine-to-output ratio:
   ```sql
   SELECT
     timestamp,
     origin.flow_name,
     details:flow_progress:metrics:num_output_rows AS output_rows,
     details:flow_progress:metrics:num_quarantined_records AS quarantined_rows,
     details:flow_progress:data_quality:expectations AS expectations
   FROM event_log('<pipeline_id>')
   WHERE event_type = 'flow_progress'
     AND origin.flow_name = 'cleaned_orders'
     AND timestamp > current_timestamp() - INTERVAL 1 HOUR
   ORDER BY timestamp DESC
   LIMIT 20;
   ```

   Output:
   ```
   +---------------------+----------------+-------------+------------------+
   | timestamp           | flow_name      | output_rows | quarantined_rows |
   +---------------------+----------------+-------------+------------------+
   | 2026-03-29 12:31:45 | cleaned_orders |           0 |           12,403 |
   | 2026-03-29 12:31:15 | cleaned_orders |           0 |           11,892 |
   | 2026-03-29 12:30:44 | cleaned_orders |           0 |           12,107 |
   | ...                 | ...            |         ... |              ... |
   +---------------------+----------------+-------------+------------------+
   ```

   Every micro-batch: zero output rows, thousands quarantined. This is the smoking gun.

2. **Examine which constraint is triggering.** Check the expectations detail:
   ```sql
   SELECT
     timestamp,
     details:flow_progress:data_quality:expectations[0]:name AS constraint_name,
     details:flow_progress:data_quality:expectations[0]:dataset AS dataset,
     details:flow_progress:data_quality:expectations[0]:passed_records AS passed,
     details:flow_progress:data_quality:expectations[0]:failed_records AS failed
   FROM event_log('<pipeline_id>')
   WHERE event_type = 'flow_progress'
     AND origin.flow_name = 'cleaned_orders'
     AND timestamp > current_timestamp() - INTERVAL 10 MINUTES
   ORDER BY timestamp DESC
   LIMIT 5;
   ```

   Output:
   ```
   +---------------------+-----------------+---------+--------+--------+
   | timestamp           | constraint_name | dataset | passed | failed |
   +---------------------+-----------------+---------+--------+--------+
   | 2026-03-29 12:31:45 | valid_id        | ...     |      0 | 12,403 |
   +---------------------+-----------------+---------+--------+--------+
   ```

   The `valid_id` constraint has **zero passed records**. Every single row fails.

3. **Inspect the constraint definition.** Look at the pipeline code:
   ```python
   @dlt.table(
       name="cleaned_orders",
       comment="Cleaned orders with quality constraints"
   )
   @dlt.expect_or_drop("valid_id", "id IS NOT NULL")
   def cleaned_orders():
       return spark.readStream.format("delta").table("catalog.schema.raw_orders")
   ```

   Now check the source table schema:
   ```sql
   DESCRIBE catalog.schema.raw_orders;
   ```

   ```
   +------------------+--------------+
   | col_name         | data_type    |
   +------------------+--------------+
   | order_payload    | struct<...>  |
   |   order_id       | string       |
   |   customer_id    | string       |
   |   amount         | double       |
   | event_time       | timestamp    |
   +------------------+--------------+
   ```

   The table has `order_payload.order_id` -- a nested struct field. But the constraint references `id`, a top-level column that **does not exist**. In Spark SQL, referencing a non-existent column in an EXPECT expression does not raise an error; it evaluates to `NULL`. The constraint `id IS NOT NULL` evaluates to `NULL IS NOT NULL`, which is `FALSE` for every row. Every row is quarantined.

4. **Verify with a direct test:**
   ```sql
   -- This confirms the bug
   SELECT id IS NOT NULL AS passes_constraint
   FROM catalog.schema.raw_orders
   LIMIT 5;
   ```

   ```
   +-------------------+
   | passes_constraint |
   +-------------------+
   | NULL              |
   | NULL              |
   | NULL              |
   | NULL              |
   | NULL              |
   +-------------------+
   ```

   The column `id` does not exist, so the expression evaluates to `NULL`, which is falsy.

### Root Cause

A data quality constraint in a Lakeflow streaming live table had a logic error: it referenced a column name that did not exist in the input schema. Specifically, the constraint `EXPECT (id IS NOT NULL) ON VIOLATION DROP ROW` was intended to validate `order_payload.order_id`, but used the bare column name `id`.

In Spark SQL, referencing a non-existent column in a constraint expression does not raise a compile-time or runtime error in Lakeflow's constraint evaluation engine. Instead, the expression resolves to `NULL`. Since `NULL IS NOT NULL` evaluates to `FALSE`, the constraint fails for **every row**, and with `ON VIOLATION DROP ROW` semantics, every row is routed to the quarantine table.

The pipeline reports no errors because quarantine is working as designed. From Lakeflow's perspective, the constraint evaluated, rows that failed were quarantined, and the pipeline is healthy. There is no built-in alert for "100% of rows are being quarantined" because the framework cannot distinguish between "all data is genuinely bad" and "the constraint is buggy."

This pattern can also occur with:
- Incorrect struct field access (e.g., `payload.id` vs `payload.order_id`)
- Case sensitivity issues (e.g., `ID` vs `id` when the source uses a case-sensitive collation)
- Constraints referencing columns that were renamed in an upstream table evolution
- Type coercion failures where a comparison always returns NULL (e.g., comparing a string to an integer without explicit cast)

### Detection Signal

The primary detection signal is a quarantine-to-output ratio exceeding a threshold. Query the pipeline event log:

```sql
SELECT
  origin.flow_name,
  SUM(details:flow_progress:metrics:num_quarantined_records) AS quarantined,
  SUM(details:flow_progress:metrics:num_output_rows) AS output
FROM event_log('<pipeline_id>')
WHERE event_type = 'flow_progress'
  AND timestamp > NOW() - INTERVAL 1 HOUR
GROUP BY 1
HAVING quarantined > output;
```

A ratio of `quarantined / (quarantined + output) > 0.5` sustained over multiple micro-batches should trigger an immediate alert. A ratio of `1.0` (zero output rows) indicates a total quarantine spiral.

**Secondary signal: output table freshness.**

```sql
-- Alert if the output table has not been updated in the expected interval
SELECT
  table_name,
  TIMESTAMPDIFF(MINUTE, MAX(_commit_timestamp), current_timestamp()) AS staleness_minutes
FROM catalog.schema.cleaned_orders
GROUP BY table_name
HAVING staleness_minutes > 30;
```

**Tertiary signal: quarantine table growth rate.**

```sql
-- If quarantine table is growing faster than the output table, something is wrong
SELECT
  (SELECT COUNT(*) FROM catalog.schema.cleaned_orders_quarantine
   WHERE _quarantined_timestamp > current_timestamp() - INTERVAL 1 HOUR) AS quarantined_1h,
  (SELECT COUNT(*) FROM catalog.schema.cleaned_orders
   WHERE _commit_timestamp > current_timestamp() - INTERVAL 1 HOUR) AS output_1h;
```

### Correct Mitigation

**Immediate stabilization:**

1. **Identify the broken constraint.** Run the event log query from the Investigation Path above to determine which constraint has a 100% failure rate.

2. **Fix the constraint expression.** Correct the column reference:
   ```python
   # BEFORE (broken -- references non-existent column)
   @dlt.expect_or_drop("valid_id", "id IS NOT NULL")

   # AFTER (correct -- references the actual nested field)
   @dlt.expect_or_drop("valid_id", "order_payload.order_id IS NOT NULL")
   ```

3. **Test the constraint in isolation before deploying:**
   ```sql
   -- Verify the corrected expression works against the source data
   SELECT
     order_payload.order_id IS NOT NULL AS passes_constraint,
     COUNT(*) AS row_count
   FROM catalog.schema.raw_orders
   GROUP BY 1;
   ```

   Expected output:
   ```
   +-------------------+-----------+
   | passes_constraint | row_count |
   +-------------------+-----------+
   | true              | 2,845,891 |
   | false             |     1,212 |  -- legitimate NULLs
   +-------------------+-----------+
   ```

4. **Restart the pipeline with a full refresh** to reprocess quarantined data:
   ```sql
   -- In the pipeline definition or via the UI:
   -- Click "Full Refresh" on the affected streaming table
   -- Or programmatically:
   REFRESH STREAMING TABLE catalog.schema.cleaned_orders FULL;
   ```

5. **Verify data is flowing.** After restart, check that output rows are being produced:
   ```sql
   SELECT
     timestamp,
     details:flow_progress:metrics:num_output_rows AS output_rows,
     details:flow_progress:metrics:num_quarantined_records AS quarantined_rows
   FROM event_log('<pipeline_id>')
   WHERE event_type = 'flow_progress'
     AND origin.flow_name = 'cleaned_orders'
   ORDER BY timestamp DESC
   LIMIT 5;
   ```

**Permanent fix:**

6. **Add quarantine ratio monitoring.** Create a DBSQL scheduled alert that runs the detection signal query every 15 minutes and alerts when the quarantine ratio exceeds 50%:
   ```sql
   -- DBSQL Alert: quarantine_ratio_alert
   -- Schedule: every 15 minutes
   -- Alert condition: quarantine_ratio > 0.5
   SELECT
     origin.flow_name,
     SUM(CAST(details:flow_progress:metrics:num_quarantined_records AS LONG)) AS quarantined,
     SUM(CAST(details:flow_progress:metrics:num_output_rows AS LONG)) AS output,
     CASE
       WHEN SUM(CAST(details:flow_progress:metrics:num_output_rows AS LONG)) = 0
       THEN 1.0
       ELSE SUM(CAST(details:flow_progress:metrics:num_quarantined_records AS LONG))::DOUBLE /
            (SUM(CAST(details:flow_progress:metrics:num_quarantined_records AS LONG)) +
             SUM(CAST(details:flow_progress:metrics:num_output_rows AS LONG)))
     END AS quarantine_ratio
   FROM event_log('<pipeline_id>')
   WHERE event_type = 'flow_progress'
     AND timestamp > current_timestamp() - INTERVAL 30 MINUTES
   GROUP BY 1
   HAVING quarantine_ratio > 0.5;
   ```

7. **Add constraint validation to CI/CD.** Before deploying pipeline changes, validate that every constraint expression resolves to a non-NULL boolean for a sample of source data:
   ```python
   # CI test for constraint expressions
   def test_constraint_expressions():
       constraints = {
           "valid_id": "order_payload.order_id IS NOT NULL",
           "valid_amount": "order_payload.amount > 0",
       }
       sample = spark.table("catalog.schema.raw_orders").limit(100)
       for name, expr in constraints.items():
           result = sample.selectExpr(f"({expr}) AS constraint_result")
           null_count = result.filter("constraint_result IS NULL").count()
           assert null_count == 0, (
               f"Constraint '{name}' expression '{expr}' returned NULL "
               f"for {null_count}/100 rows -- likely a column reference error"
           )
   ```

### Prevention

1. **Quarantine ratio alerting (mandatory for all Lakeflow pipelines).** Every pipeline must have a companion DBSQL alert that monitors the quarantine-to-output ratio. A ratio > 50% for 30+ minutes should page the on-call engineer.

2. **Output table freshness monitoring.** For every pipeline output table, set up a freshness check that alerts when `MAX(_commit_timestamp)` is more than the expected update interval behind wall clock time.

3. **Constraint expression validation in CI.** Add a pipeline test stage that evaluates all `EXPECT` expressions against a sample of real or synthetic source data. Fail the build if any expression returns NULL for all rows.

4. **Constraint naming conventions.** Use descriptive constraint names that include the column being validated:
   ```python
   # Good: constraint name clearly indicates what is being checked
   @dlt.expect_or_drop("order_payload_order_id_not_null",
                        "order_payload.order_id IS NOT NULL")

   # Bad: vague name that does not help debugging
   @dlt.expect_or_drop("valid_id", "id IS NOT NULL")
   ```

5. **Quarantine table size monitoring.** Alert when the quarantine table grows beyond a threshold size per hour, as this may indicate a constraint bug even if some rows do pass:
   ```sql
   SELECT COUNT(*) AS quarantine_1h
   FROM catalog.schema.cleaned_orders_quarantine
   WHERE _quarantined_timestamp > current_timestamp() - INTERVAL 1 HOUR
   HAVING quarantine_1h > 10000;  -- adjust threshold per pipeline
   ```

6. **Schema change detection.** When upstream tables evolve (columns renamed, structs restructured), automatically validate that downstream constraint expressions still resolve correctly. This can be integrated into a schema registry or Delta table property change listener.

### Runbook Reference

`runbooks/streaming/lakeflow-quarantine-investigation.md` (if exists)

### Postmortem Notes

- The most dangerous aspect of this failure mode is that **Lakeflow reports the pipeline as healthy**. The UI shows green. The pipeline status is RUNNING. No exceptions are raised. The quarantine mechanism is "working as designed." MTTD depends entirely on whether someone notices the output table is stale.
- On DBR 15.0+, Lakeflow added optional metrics for quarantine ratios in the pipeline UI, but these are not surfaced as alerts by default. You must configure external monitoring.
- The same pattern can occur with `ON VIOLATION FAIL` constraints, but those fail loudly -- the pipeline stops. The silent variant is specifically `ON VIOLATION DROP ROW`, which routes failures to quarantine without stopping the pipeline.
- A subtler variant: the constraint works for most rows but fails for a specific subset due to a type mismatch or collation issue. For example, `EXPECT (country_code IN ('US', 'CA', 'MX'))` works fine until a source system starts sending lowercase `'us'`. The quarantine ratio slowly climbs from 0% to 30% over weeks without crossing a coarse alert threshold.
- When fixing the constraint and running a full refresh, be aware that the quarantine table retains all previously quarantined records. You may want to clean it up after confirming the fix:
  ```sql
  -- After confirming the fix is deployed and data is flowing:
  DELETE FROM catalog.schema.cleaned_orders_quarantine
  WHERE _quarantined_timestamp < '2026-03-29 12:00:00';
  ```
- The column-does-not-exist behavior (returning NULL instead of an error) is standard Spark SQL behavior for unresolved column references within certain expression evaluation contexts. It is **not** specific to Lakeflow. However, Lakeflow's silent quarantine makes it uniquely dangerous because the NULL-evaluation is converted from a data issue into a total pipeline blockage with no visible error.
