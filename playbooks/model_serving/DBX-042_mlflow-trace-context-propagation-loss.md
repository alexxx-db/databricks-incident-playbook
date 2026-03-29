## [DBX-042] MLflow Trace Context Propagation Loss in Multi-Step Agents

**Class:** model_serving
**Severity:** P3
**Databricks Components:** MLflow 3.x, Mosaic AI Agent Framework
**Cloud:** Both
**Reproducible:** Yes

---

### Symptom

MLflow traces for a multi-step agent (e.g., LangChain agent, custom agent using Mosaic AI Agent Framework, or a ReAct-style tool-calling loop) show incomplete or fragmented trace trees. Parent-child span relationships are broken: some spans appear as orphaned root spans instead of children of the agent's main trace. The MLflow Traces UI shows multiple independent traces where there should be a single cohesive trace tree.

Example: An agent that performs 4 steps (LLM call, tool lookup, API call, final LLM synthesis) should produce a single trace with 4+ child spans. Instead, the UI shows:

```
Trace 1 (root):  agent_invoke          [2 spans]
Trace 2 (root):  tool_api_call         [1 span]   -- orphaned
Trace 3 (root):  llm_synthesis         [1 span]   -- orphaned
```

The expected trace tree should look like:

```
agent_invoke
  ├── llm_reasoning
  ├── tool_api_call
  └── llm_synthesis
```

Examining the spans in the MLflow tracking server shows the orphaned spans have `parent_span_id = None` instead of referencing the agent's root span:

```python
import mlflow

client = mlflow.tracking.MlflowClient()
traces = client.search_traces(
    experiment_ids=["12345"],
    filter_string="attributes.status = 'OK'",
    max_results=10,
)

for trace in traces:
    spans = trace.data.spans
    root_spans = [s for s in spans if s.parent_id is None]
    print(f"Trace {trace.info.request_id}: {len(spans)} spans, "
          f"{len(root_spans)} root spans")
```

Output:

```
Trace abc123: 2 spans, 1 root spans
Trace def456: 1 spans, 1 root spans    <-- should be a child of abc123
Trace ghi789: 1 spans, 1 root spans    <-- should be a child of abc123
```

Debugging the agent's reasoning chain becomes impossible because the trace is fragmented across multiple unrelated trace IDs.

### Initial Wrong Hypothesis

The engineer suspects an MLflow instrumentation bug. They check the MLflow version (3.1.0), verify auto-logging is enabled (`mlflow.langchain.autolog()` or `mlflow.openai.autolog()`), and confirm the MLflow tracking URI is set correctly. Everything looks correct. The engineer tries upgrading MLflow to the latest patch version -- same behavior.

This hypothesis is reasonable because MLflow tracing is relatively new, auto-instrumentation can have edge cases, and fragmented traces look exactly like a tracing library bug. However, the instrumentation is working correctly. Every span is being created and logged. The problem is that the spans are not linked to each other because the trace context is lost between execution boundaries.

### Investigation Path

1. **Examine the agent's execution model.** Review the agent code to understand how it executes tool calls. The critical finding:

   ```python
   from concurrent.futures import ThreadPoolExecutor

   class ResearchAgent:
       def __init__(self):
           self.executor = ThreadPoolExecutor(max_workers=4)

       @mlflow.trace
       def invoke(self, query: str):
           # Step 1: LLM reasoning (runs in main thread -- traced correctly)
           plan = self.llm_reason(query)

           # Step 2: Execute tool calls in parallel (runs in thread pool)
           futures = []
           for tool_call in plan.tool_calls:
               future = self.executor.submit(self.execute_tool, tool_call)
               futures.append(future)

           results = [f.result() for f in futures]

           # Step 3: Final synthesis (runs in main thread -- traced correctly)
           return self.synthesize(query, results)

       @mlflow.trace
       def execute_tool(self, tool_call):
           # This runs in a child thread -- context is LOST here
           return call_external_api(tool_call)
   ```

   The `execute_tool` method runs in a `ThreadPoolExecutor` child thread. The `@mlflow.trace` decorator creates a new span, but it cannot find the parent span because the trace context was not propagated to the child thread.

2. **Verify the context propagation issue.** Add diagnostic logging to confirm `contextvars` are empty in child threads:

   ```python
   import contextvars

   # MLflow stores the current span in a contextvar
   # In the main thread:
   print(f"Main thread context: {contextvars.copy_context()}")
   # Shows the active span context

   # In the child thread (inside execute_tool):
   print(f"Child thread context: {contextvars.copy_context()}")
   # Shows empty context -- no active span
   ```

3. **Query MLflow for traces with anomalous span patterns.** This query identifies traces where the span tree is fragmented:

   ```sql
   SELECT
     trace_id,
     COUNT(*) AS span_count,
     COUNT(DISTINCT parent_span_id) AS parent_count,
     COUNT_IF(parent_span_id IS NULL) AS root_span_count
   FROM mlflow.traces.spans
   WHERE trace_id IN (
     SELECT trace_id
     FROM mlflow.traces
     WHERE experiment_id = '12345'
       AND timestamp >= CURRENT_DATE - INTERVAL 1 DAY
   )
   GROUP BY 1
   HAVING root_span_count > 1;
   ```

   This returns traces with multiple root spans -- a strong signal of context propagation loss.

4. **Identify orphaned traces by timestamp clustering.** Orphaned spans from the same agent invocation will have nearly identical start timestamps:

   ```sql
   SELECT
     t.trace_id,
     t.timestamp_ms,
     s.span_id,
     s.name AS span_name,
     s.parent_span_id,
     s.start_time_ms
   FROM mlflow.traces t
   JOIN mlflow.traces.spans s ON t.trace_id = s.trace_id
   WHERE t.experiment_id = '12345'
     AND t.timestamp_ms BETWEEN 1711900000000 AND 1711900060000  -- 1-minute window
   ORDER BY s.start_time_ms;
   ```

   Multiple root-level traces starting within milliseconds of each other, with names matching steps in the same agent pipeline, confirms the fragmentation pattern.

5. **Reproduce in isolation.** Create a minimal reproducer that demonstrates the issue:

   ```python
   import mlflow
   from concurrent.futures import ThreadPoolExecutor

   mlflow.set_experiment("context-propagation-test")

   @mlflow.trace
   def child_task(x):
       return x * 2

   @mlflow.trace
   def parent_task():
       with ThreadPoolExecutor(max_workers=2) as executor:
           futures = [executor.submit(child_task, i) for i in range(3)]
           return [f.result() for f in futures]

   parent_task()
   # Result: 4 separate traces instead of 1 trace with 4 spans
   ```

### Root Cause

MLflow trace context propagation relies on Python's `contextvars` module for parent-child span linking. When a `@mlflow.trace`-decorated function executes, MLflow stores the current active span in a `ContextVar`. Child spans look up this `ContextVar` to find their parent. This works perfectly in synchronous, single-threaded execution.

However, `contextvars` are not automatically propagated when execution crosses thread boundaries. Python's `ThreadPoolExecutor`, `threading.Thread`, and `asyncio` tasks (when not properly awaited) each create new execution contexts that do not inherit the parent thread's `ContextVar` values. This is standard Python behavior defined in PEP 567 -- `contextvars` are designed for logical task isolation, not automatic inheritance across threads.

When the agent's tool execution step runs in a `ThreadPoolExecutor`, each child thread starts with an empty context. The `@mlflow.trace` decorator in the child thread cannot find a parent span, so it creates a new root span (and implicitly a new trace). The result is a fragmented trace tree where the parallel execution steps appear as independent, orphaned traces.

This behavior is not an MLflow bug. It is a consequence of how Python's context system interacts with concurrent execution. However, it is non-obvious and especially confusing when using frameworks (like LangChain or custom agent frameworks) that abstract away the threading details.

### Detection Signal

In the MLflow UI, look for traces where `num_spans` is much lower than expected for the agent's complexity, or where multiple root spans share the same approximate timestamp. Automated detection query:

```sql
-- Find experiments with a high rate of orphaned single-span traces
-- (indicative of context propagation loss)
SELECT
  experiment_id,
  COUNT(*) AS total_traces,
  COUNT_IF(span_count = 1) AS single_span_traces,
  ROUND(COUNT_IF(span_count = 1) * 100.0 / COUNT(*), 1) AS single_span_pct
FROM (
  SELECT
    t.experiment_id,
    t.trace_id,
    COUNT(s.span_id) AS span_count
  FROM mlflow.traces t
  JOIN mlflow.traces.spans s ON t.trace_id = s.trace_id
  WHERE t.timestamp >= CURRENT_DATE - INTERVAL 7 DAYS
  GROUP BY 1, 2
)
GROUP BY 1
HAVING single_span_pct > 30  -- More than 30% single-span traces is suspicious
ORDER BY single_span_pct DESC;
```

Additionally, look for clusters of root-level traces with the same approximate timestamp (within 1 second) from the same experiment -- this pattern strongly indicates parallel execution without context propagation:

```sql
SELECT
  experiment_id,
  date_trunc('second', from_unixtime(timestamp_ms / 1000)) AS second_bucket,
  COUNT(*) AS traces_in_bucket,
  COLLECT_LIST(trace_id) AS trace_ids
FROM mlflow.traces
WHERE experiment_id = '12345'
  AND timestamp >= CURRENT_DATE - INTERVAL 1 DAY
GROUP BY 1, 2
HAVING COUNT(*) >= 3
ORDER BY second_bucket DESC;
```

### Correct Mitigation

**Immediate stabilization (fix existing agent code):**

1. **For `concurrent.futures.ThreadPoolExecutor`:** Wrap the callable with `contextvars.copy_context().run()` to propagate the trace context to child threads:

   ```python
   import contextvars
   from concurrent.futures import ThreadPoolExecutor
   import mlflow

   class ResearchAgent:
       def __init__(self):
           self.executor = ThreadPoolExecutor(max_workers=4)

       @mlflow.trace
       def invoke(self, query: str):
           plan = self.llm_reason(query)

           # Capture the current context (including MLflow's active span)
           ctx = contextvars.copy_context()

           futures = []
           for tool_call in plan.tool_calls:
               # Run execute_tool within the copied context
               future = self.executor.submit(ctx.run, self.execute_tool, tool_call)
               futures.append(future)

           results = [f.result() for f in futures]
           return self.synthesize(query, results)

       @mlflow.trace
       def execute_tool(self, tool_call):
           # Now correctly inherits the parent span context
           return call_external_api(tool_call)
   ```

   **Important caveat:** If multiple futures share the same `ctx` object and the context is mutable, there can be race conditions. Create a fresh `copy_context()` for each future if the child tasks also create spans:

   ```python
   futures = []
   for tool_call in plan.tool_calls:
       ctx = contextvars.copy_context()  # Fresh copy for each task
       future = self.executor.submit(ctx.run, self.execute_tool, tool_call)
       futures.append(future)
   ```

2. **For async/await patterns:** Ensure MLflow async logging is enabled and use `asyncio`-compatible tracing:

   ```python
   import asyncio
   import mlflow

   mlflow.config.enable_async_logging()

   @mlflow.trace
   async def async_tool_call(tool_name, params):
       result = await external_api_call(tool_name, params)
       return result

   @mlflow.trace
   async def agent_invoke(query):
       plan = await llm_reason(query)
       # asyncio.gather propagates context correctly in Python 3.11+
       results = await asyncio.gather(
           *[async_tool_call(tc.name, tc.params) for tc in plan.tool_calls]
       )
       return await synthesize(query, results)
   ```

   Note: `asyncio` context propagation behavior differs between Python versions. Python 3.11+ correctly copies context to `asyncio.Task`. Python 3.7-3.10 may require explicit context copying.

3. **For LangChain specifically:** Use the MLflow callback handler instead of relying on auto-instrumentation. The callback handler manages context propagation internally:

   ```python
   import mlflow
   from mlflow.langchain.langchain_tracer import MlflowLangchainTracer

   tracer = MlflowLangchainTracer()

   # Pass the tracer as a callback -- it manages span context internally
   result = agent.invoke(
       {"input": "What were Q1 2026 earnings?"},
       config={"callbacks": [tracer]}
   )
   ```

   This approach works because the callback handler maintains its own span stack, independent of `contextvars`, so it is not affected by thread boundary crossings.

**Permanent fix (prevent recurrence):**

4. **Create a context-propagating executor wrapper** that automatically handles context copying for all threaded execution in your agent codebase:

   ```python
   import contextvars
   from concurrent.futures import ThreadPoolExecutor, Future
   from typing import Callable, Any

   class TracingThreadPoolExecutor(ThreadPoolExecutor):
       """ThreadPoolExecutor that propagates contextvars to child threads."""

       def submit(self, fn: Callable, *args: Any, **kwargs: Any) -> Future:
           ctx = contextvars.copy_context()
           return super().submit(ctx.run, fn, *args, **kwargs)
   ```

   Use `TracingThreadPoolExecutor` as a drop-in replacement for `ThreadPoolExecutor` across all agent code.

5. **Add a trace validation step to your agent's test suite:**

   ```python
   import mlflow

   def test_trace_completeness():
       """Verify that agent traces have the expected span tree structure."""
       with mlflow.start_run():
           result = agent.invoke({"input": "test query"})

       traces = mlflow.search_traces(
           experiment_ids=[mlflow.active_run().info.experiment_id],
           max_results=1,
           order_by=["timestamp_ms DESC"],
       )

       latest_trace = traces[0]
       spans = latest_trace.data.spans
       root_spans = [s for s in spans if s.parent_id is None]

       assert len(root_spans) == 1, (
           f"Expected 1 root span, found {len(root_spans)}. "
           "Trace context propagation may be broken."
       )
       assert len(spans) >= 4, (
           f"Expected at least 4 spans for a full agent invocation, "
           f"found {len(spans)}. Some spans may be orphaned in separate traces."
       )
   ```

### Prevention

- **Establish a team convention:** Never use bare `ThreadPoolExecutor.submit()` in agent code. Always use the `TracingThreadPoolExecutor` wrapper or explicitly copy context.

- **Add a linting rule** that flags direct `ThreadPoolExecutor` usage in agent modules:

  ```python
  # .flake8 or ruff rule (custom plugin)
  # Flag: concurrent.futures.ThreadPoolExecutor used directly in agent code
  # Suggest: Use TracingThreadPoolExecutor for proper MLflow context propagation
  ```

- **Monitor for orphaned traces.** Schedule a daily query that checks for the fragmentation pattern and alerts the ML platform team:

  ```sql
  SELECT
    experiment_id,
    COUNT_IF(span_count = 1 AND name LIKE '%tool%') AS orphaned_tool_spans
  FROM (
    SELECT t.experiment_id, t.trace_id, s.name, COUNT(*) AS span_count
    FROM mlflow.traces t
    JOIN mlflow.traces.spans s ON t.trace_id = s.trace_id
    WHERE t.timestamp >= CURRENT_DATE - INTERVAL 1 DAY
    GROUP BY 1, 2, 3
  )
  GROUP BY 1
  HAVING orphaned_tool_spans > 10;
  ```

- **Document the context propagation requirement** in your agent development guide. Include the `TracingThreadPoolExecutor` pattern as part of the agent project template.

- **Pin Python version >= 3.11** for agent workloads. Python 3.11 improved `asyncio` context propagation (`asyncio.TaskGroup` correctly copies context), reducing the surface area for this issue in async agents.

### Runbook Reference

Link to `runbooks/mlflow-trace-fragmentation-debug.md` if available.

### Postmortem Notes

- This issue affects any tracing library that uses `contextvars` for context propagation, not just MLflow. OpenTelemetry has the same behavior. The fix (`copy_context().run()`) is the standard Python solution and is well-documented in the `contextvars` module documentation, but it is rarely mentioned in MLflow or LangChain documentation.

- `concurrent.futures.ProcessPoolExecutor` has an even more severe version of this problem: `contextvars` cannot be propagated across process boundaries at all. If your agent uses multiprocessing, you must pass the trace context explicitly (e.g., via function arguments) and manually set it in the child process.

- The MLflow `@mlflow.trace` decorator in MLflow 3.x handles some async patterns better than 2.x. If you are on MLflow 2.x, upgrade to 3.x before attempting the async fixes.

- LangChain's internal execution model has changed across versions. In LangChain 0.1.x, tool execution was synchronous by default. In 0.2.x+, some tool execution paths use async or threading internally, even when called synchronously. This means an agent that worked correctly with MLflow tracing in LangChain 0.1.x may produce fragmented traces after upgrading to 0.2.x without code changes.

- When debugging fragmented traces, the MLflow UI can be misleading. Orphaned single-span traces look like independent, successful operations. There is no visual indicator that they should have been part of a larger trace. Cross-reference by timestamp and request metadata to manually reconstruct the logical trace tree.

- If you are using Mosaic AI Agent Framework with `ChatAgent`, the framework handles context propagation for its built-in tool calling. The issue primarily affects custom agents that implement their own parallel execution logic outside the framework's managed execution path.
