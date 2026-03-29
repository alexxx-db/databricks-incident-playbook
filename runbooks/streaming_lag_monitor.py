#!/usr/bin/env python3
"""Streaming lag monitor runbook.

Monitors Lakeflow pipeline lag, detects quarantine spirals, and checks
checkpoint freshness. Designed for incident investigation (DBX-010
through DBX-013) and proactive monitoring.

Requires: databricks-sdk
Usage:
    python streaming_lag_monitor.py --pipeline-id <id>
    python streaming_lag_monitor.py --pipeline-id <id> --check quarantine
    python streaming_lag_monitor.py --checkpoint-path dbfs:/checkpoints/my_stream --check checkpoint-age
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Optional

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState


@dataclass
class FlowLag:
    """Lag information for a single flow in a pipeline."""
    flow_name: str
    last_progress_time: Optional[datetime]
    minutes_since_progress: int
    output_rows_last_hour: int
    quarantined_rows_last_hour: int
    is_stale: bool


@dataclass
class PipelineLagReport:
    """Overall lag report for a Lakeflow pipeline."""
    pipeline_id: str
    pipeline_status: str
    flows: list[FlowLag] = field(default_factory=list)
    max_lag_minutes: int = 0
    has_quarantine_spiral: bool = False
    details: str = ""

    def __str__(self) -> str:
        lines = [
            f"Pipeline Lag Report: {self.pipeline_id}",
            f"  Status:            {self.pipeline_status}",
            f"  Max lag:           {self.max_lag_minutes} minutes",
            f"  Quarantine spiral: {'YES' if self.has_quarantine_spiral else 'no'}",
        ]
        if self.details:
            lines.append(f"  Details:           {self.details}")
        for flow in self.flows:
            status = "STALE" if flow.is_stale else "ok"
            lines.append(f"  Flow: {flow.flow_name}")
            lines.append(f"    Last progress:   {flow.last_progress_time}")
            lines.append(f"    Lag:             {flow.minutes_since_progress} min")
            lines.append(f"    Output rows/hr:  {flow.output_rows_last_hour}")
            lines.append(f"    Quarantined/hr:  {flow.quarantined_rows_last_hour}")
            lines.append(f"    Status:          {status}")
        return "\n".join(lines)


def _execute_sql(client: WorkspaceClient, sql: str, warehouse_id: str) -> list[list]:
    """Execute SQL and return rows."""
    resp = client.statement_execution.execute_statement(
        statement=sql,
        warehouse_id=warehouse_id,
        wait_timeout="60s",
    )
    if resp.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"SQL failed: {resp.status.error}")
    if resp.result is None or resp.result.data_array is None:
        return []
    return resp.result.data_array


def _get_warehouse_id(client: WorkspaceClient) -> str:
    """Get the first available SQL warehouse."""
    warehouses = list(client.warehouses.list())
    running = [w for w in warehouses if w.state and w.state.value == "RUNNING"]
    if running:
        return running[0].id
    if warehouses:
        return warehouses[0].id
    raise RuntimeError("No SQL warehouses found.")


def get_pipeline_lag(
    client: WorkspaceClient,
    pipeline_id: str,
    warehouse_id: str,
    stale_threshold_minutes: int = 30,
) -> PipelineLagReport:
    """Get lag information for all flows in a Lakeflow pipeline.

    Queries the pipeline event log for flow_progress events and calculates
    how far behind each flow is from real-time processing.
    """
    sql = f"""
    SELECT
        origin.flow_name AS flow_name,
        MAX(timestamp) AS last_progress,
        TIMESTAMPDIFF(MINUTE, MAX(timestamp), NOW()) AS lag_minutes,
        SUM(CAST(details:flow_progress:metrics:num_output_rows AS BIGINT)) AS output_rows,
        SUM(CAST(details:flow_progress:metrics:num_quarantined_records AS BIGINT)) AS quarantined
    FROM event_log('{pipeline_id}')
    WHERE event_type = 'flow_progress'
      AND timestamp > NOW() - INTERVAL 4 HOUR
    GROUP BY 1
    ORDER BY lag_minutes DESC
    """
    rows = _execute_sql(client, sql, warehouse_id)

    flows: list[FlowLag] = []
    max_lag = 0
    has_spiral = False

    for row in rows:
        lag_min = int(row[2]) if row[2] else 0
        output = int(row[3]) if row[3] else 0
        quarantined = int(row[4]) if row[4] else 0
        is_stale = lag_min > stale_threshold_minutes

        if quarantined > output and output == 0:
            has_spiral = True

        max_lag = max(max_lag, lag_min)
        flows.append(FlowLag(
            flow_name=row[0] or "unknown",
            last_progress_time=row[1],
            minutes_since_progress=lag_min,
            output_rows_last_hour=output,
            quarantined_rows_last_hour=quarantined,
            is_stale=is_stale,
        ))

    # Get pipeline status
    pipeline_status = "UNKNOWN"
    try:
        pipeline = client.pipelines.get(pipeline_id)
        pipeline_status = pipeline.state.value if pipeline.state else "UNKNOWN"
    except Exception:
        pass

    details = ""
    if has_spiral:
        details = (
            "QUARANTINE SPIRAL DETECTED: One or more flows are quarantining all records "
            "with zero output. Check constraint expressions. See DBX-013."
        )
    elif max_lag > stale_threshold_minutes:
        details = (
            f"Processing lag exceeds {stale_threshold_minutes} minutes. "
            "Check processing rate vs. ingestion rate. See DBX-011."
        )

    return PipelineLagReport(
        pipeline_id=pipeline_id,
        pipeline_status=pipeline_status,
        flows=flows,
        max_lag_minutes=max_lag,
        has_quarantine_spiral=has_spiral,
        details=details,
    )


def detect_quarantine_spiral(
    client: WorkspaceClient,
    pipeline_id: str,
    warehouse_id: str,
    window_minutes: int = 60,
) -> bool:
    """Detect whether a Lakeflow pipeline is in a quarantine spiral.

    A quarantine spiral (DBX-013) occurs when a constraint expression
    evaluates to NULL/false for all rows, sending everything to quarantine
    while the pipeline reports healthy status.

    Returns True if any flow has quarantined > output rows in the window.
    """
    sql = f"""
    SELECT
        origin.flow_name,
        SUM(CAST(details:flow_progress:metrics:num_quarantined_records AS BIGINT)) AS quarantined,
        SUM(CAST(details:flow_progress:metrics:num_output_rows AS BIGINT)) AS output_rows
    FROM event_log('{pipeline_id}')
    WHERE event_type = 'flow_progress'
      AND timestamp > NOW() - INTERVAL {window_minutes} MINUTE
    GROUP BY 1
    HAVING quarantined > output_rows
    """
    rows = _execute_sql(client, sql, warehouse_id)
    return len(rows) > 0


def get_checkpoint_age(
    client: WorkspaceClient,
    checkpoint_path: str,
    warehouse_id: str,
) -> timedelta:
    """Check the age of a streaming checkpoint.

    Reads the checkpoint metadata to determine when the last successful
    commit occurred. A very old checkpoint combined with a running stream
    may indicate the stream is processing but not committing (DBX-010,
    DBX-012).
    """
    # List checkpoint files to find the latest committed offset
    sql = f"""
    SELECT MAX(name) AS latest_file, MAX(modificationTime) AS last_modified
    FROM (
        SELECT name, modificationTime
        FROM list('{checkpoint_path}/commits/')
    )
    """
    try:
        rows = _execute_sql(client, sql, warehouse_id)
        if rows and rows[0][1]:
            last_modified = datetime.fromisoformat(str(rows[0][1]).replace("Z", "+00:00"))
            age = datetime.now(last_modified.tzinfo) - last_modified
            return age
    except Exception:
        pass

    # Fallback: try offsets directory
    sql_fallback = f"""
    SELECT MAX(modificationTime) AS last_modified
    FROM list('{checkpoint_path}/offsets/')
    """
    try:
        rows = _execute_sql(client, sql_fallback, warehouse_id)
        if rows and rows[0][0]:
            last_modified = datetime.fromisoformat(str(rows[0][0]).replace("Z", "+00:00"))
            age = datetime.now(last_modified.tzinfo) - last_modified
            return age
    except Exception:
        pass

    raise RuntimeError(
        f"Could not determine checkpoint age for {checkpoint_path}. "
        "Verify the path exists and contains commits/ or offsets/ subdirectories."
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Streaming lag monitor")
    parser.add_argument("--pipeline-id", help="Lakeflow pipeline ID")
    parser.add_argument("--checkpoint-path", help="Streaming checkpoint path (for checkpoint-age check)")
    parser.add_argument("--warehouse-id", help="SQL warehouse ID (auto-detected if omitted)")
    parser.add_argument(
        "--check",
        choices=["lag", "quarantine", "checkpoint-age", "all"],
        default="all",
        help="Which check to run (default: all)",
    )
    parser.add_argument(
        "--stale-threshold",
        type=int,
        default=30,
        help="Minutes of lag before a flow is considered stale (default: 30)",
    )
    parser.add_argument(
        "--quarantine-window",
        type=int,
        default=60,
        help="Minutes to look back for quarantine spiral detection (default: 60)",
    )
    args = parser.parse_args()

    client = WorkspaceClient()
    warehouse_id = args.warehouse_id or _get_warehouse_id(client)

    if args.check in ("lag", "all") and args.pipeline_id:
        report = get_pipeline_lag(
            client, args.pipeline_id, warehouse_id, args.stale_threshold,
        )
        print(report)
        print()

    if args.check in ("quarantine", "all") and args.pipeline_id:
        is_spiral = detect_quarantine_spiral(
            client, args.pipeline_id, warehouse_id, args.quarantine_window,
        )
        if is_spiral:
            print(f"QUARANTINE SPIRAL DETECTED for pipeline {args.pipeline_id}")
            print("  All rows are being quarantined. Check constraint expressions.")
            print("  See playbook: DBX-013")
        else:
            print(f"No quarantine spiral detected for pipeline {args.pipeline_id}")
        print()

    if args.check in ("checkpoint-age", "all") and args.checkpoint_path:
        try:
            age = get_checkpoint_age(client, args.checkpoint_path, warehouse_id)
            print(f"Checkpoint age: {args.checkpoint_path}")
            print(f"  Last commit: {age} ago")
            if age > timedelta(hours=1):
                print(f"  WARNING: Checkpoint is over {age.total_seconds() / 3600:.1f} hours old.")
        except RuntimeError as e:
            print(f"Error: {e}")

    if not args.pipeline_id and not args.checkpoint_path:
        parser.print_help()
        sys.exit(1)


if __name__ == "__main__":
    main()
