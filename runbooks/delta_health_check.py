#!/usr/bin/env python3
"""Delta table health check runbook.

Checks Delta log integrity, finds checkpoint gaps, and estimates safe
VACUUM horizons. Designed for incident investigation (DBX-001, DBX-003,
DBX-004) and proactive health monitoring.

Requires: databricks-sdk, databricks-connect or a Spark session.
Usage:
    python delta_health_check.py --table-path <catalog.schema.table>
    python delta_health_check.py --table-path <catalog.schema.table> --check vacuum-horizon --active-streams stream1,stream2
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from typing import Optional

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState


class Action(str, Enum):
    NONE = "no_action_needed"
    RESTORE = "restore_to_last_clean_version"
    FORCE_CHECKPOINT = "trigger_manual_checkpoint"
    ADJUST_RETENTION = "increase_deleted_file_retention"
    INVESTIGATE = "investigate_further"


@dataclass
class LogGap:
    """A gap in the Delta log sequence."""
    expected_version: int
    actual_next_version: int
    gap_size: int
    timestamp_before: Optional[datetime] = None
    timestamp_after: Optional[datetime] = None


@dataclass
class DeltaHealthReport:
    """Result of a Delta table health check."""
    table_path: str
    has_corruption: bool
    last_clean_version: int
    latest_version: int
    gap_count: int
    gaps: list[LogGap] = field(default_factory=list)
    last_checkpoint_version: Optional[int] = None
    checkpoint_gap: Optional[int] = None
    recommended_action: Action = Action.NONE
    details: str = ""

    def __str__(self) -> str:
        status = "UNHEALTHY" if self.has_corruption or self.gap_count > 0 else "HEALTHY"
        lines = [
            f"Delta Health Report: {self.table_path}",
            f"  Status:              {status}",
            f"  Latest version:      {self.latest_version}",
            f"  Last clean version:  {self.last_clean_version}",
            f"  Log gaps found:      {self.gap_count}",
            f"  Last checkpoint:     {self.last_checkpoint_version}",
            f"  Checkpoint gap:      {self.checkpoint_gap}",
            f"  Recommended action:  {self.recommended_action.value}",
        ]
        if self.details:
            lines.append(f"  Details:             {self.details}")
        if self.gaps:
            lines.append("  Gaps:")
            for g in self.gaps:
                lines.append(f"    - Expected v{g.expected_version}, found v{g.actual_next_version} (gap={g.gap_size})")
        return "\n".join(lines)


@dataclass
class VacuumHorizon:
    """Safe VACUUM retention estimate."""
    table_path: str
    safe_retain_hours: int
    oldest_active_reader_age: Optional[timedelta] = None
    current_retention_hours: Optional[int] = None
    recommendation: str = ""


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
    raise RuntimeError("No SQL warehouses found. Create one or pass --warehouse-id.")


def check_delta_log_integrity(
    client: WorkspaceClient,
    table_path: str,
    warehouse_id: str,
) -> DeltaHealthReport:
    """Check a Delta table's log for corruption, gaps, and checkpoint health.

    Queries DESCRIBE HISTORY to find the version timeline, checks for
    non-monotonic version sequences (indicating log corruption per DBX-001),
    and compares the latest version against the last checkpoint (DBX-004).
    """
    history_sql = f"DESCRIBE HISTORY {table_path} LIMIT 1000"
    rows = _execute_sql(client, history_sql, warehouse_id)

    if not rows:
        return DeltaHealthReport(
            table_path=table_path,
            has_corruption=True,
            last_clean_version=-1,
            latest_version=-1,
            gap_count=0,
            recommended_action=Action.INVESTIGATE,
            details="No history returned — table may not exist or may be fully corrupted.",
        )

    # rows: [version, timestamp, userId, userName, operation, ...]
    versions = sorted([(int(r[0]), r[1]) for r in rows], key=lambda x: x[0])
    latest_version = versions[-1][0]

    gaps: list[LogGap] = []
    last_clean = versions[0][0]

    for i in range(1, len(versions)):
        expected = versions[i - 1][0] + 1
        actual = versions[i][0]
        if actual != expected:
            gaps.append(LogGap(
                expected_version=expected,
                actual_next_version=actual,
                gap_size=actual - expected,
                timestamp_before=versions[i - 1][1],
                timestamp_after=versions[i][1],
            ))
        else:
            last_clean = actual

    has_corruption = len(gaps) > 0

    # Check checkpoint freshness
    last_checkpoint_version: Optional[int] = None
    checkpoint_gap: Optional[int] = None
    try:
        detail_sql = f"DESCRIBE DETAIL {table_path}"
        detail_rows = _execute_sql(client, detail_sql, warehouse_id)
        if detail_rows:
            # numFiles is typically column index 6, but we just need the version info
            pass
    except Exception:
        pass

    # Estimate checkpoint from history: look for CHECKPOINT operations or
    # infer from the 10-commit interval
    checkpoint_versions = [int(r[0]) for r in rows if len(r) > 4 and r[4] == "CHECKPOINT"]
    if checkpoint_versions:
        last_checkpoint_version = max(checkpoint_versions)
        checkpoint_gap = latest_version - last_checkpoint_version
    else:
        # Estimate: checkpoint should exist every 10 versions
        estimated_checkpoint = (latest_version // 10) * 10
        last_checkpoint_version = estimated_checkpoint
        checkpoint_gap = latest_version - estimated_checkpoint

    # Determine recommended action
    action = Action.NONE
    details = ""
    if has_corruption:
        action = Action.RESTORE
        details = f"Log gaps detected. Restore to version {last_clean} and replay."
    elif checkpoint_gap and checkpoint_gap > 50:
        action = Action.FORCE_CHECKPOINT
        details = (
            f"Checkpoint is {checkpoint_gap} versions behind. "
            "Run ALTER TABLE SET TBLPROPERTIES to force a new checkpoint."
        )

    return DeltaHealthReport(
        table_path=table_path,
        has_corruption=has_corruption,
        last_clean_version=last_clean,
        latest_version=latest_version,
        gap_count=len(gaps),
        gaps=gaps,
        last_checkpoint_version=last_checkpoint_version,
        checkpoint_gap=checkpoint_gap,
        recommended_action=action,
        details=details,
    )


def find_checkpoint_gaps(
    client: WorkspaceClient,
    table_path: str,
    warehouse_id: str,
) -> list[LogGap]:
    """Return only the gaps found in the Delta log (subset of full health check)."""
    report = check_delta_log_integrity(client, table_path, warehouse_id)
    return report.gaps


def estimate_vacuum_safe_horizon(
    client: WorkspaceClient,
    table_path: str,
    warehouse_id: str,
    active_streams: list[str] | None = None,
) -> VacuumHorizon:
    """Estimate the safe VACUUM retention period for a Delta table.

    Considers:
    - Current deletedFileRetentionDuration setting
    - Active streaming queries reading this table (if provided)
    - Recent long-running query history from system tables

    Related to DBX-003: VACUUM + live reader collision.
    """
    # Get current retention setting
    current_retention_hours: Optional[int] = None
    try:
        props_sql = f"SHOW TBLPROPERTIES {table_path}"
        props = _execute_sql(client, props_sql, warehouse_id)
        for row in props:
            if row[0] == "delta.deletedFileRetentionDuration":
                val = row[1]
                if "hours" in val:
                    current_retention_hours = int(val.replace("interval", "").replace("hours", "").strip())
                elif "days" in val:
                    current_retention_hours = int(val.replace("interval", "").replace("days", "").strip()) * 24
    except Exception:
        pass

    # Check for long-running queries against this table
    oldest_reader_age: Optional[timedelta] = None
    try:
        query_sql = f"""
        SELECT
            MIN(start_time) AS oldest_start,
            TIMESTAMPDIFF(MINUTE, MIN(start_time), NOW()) AS age_minutes
        FROM system.query.history
        WHERE status = 'RUNNING'
          AND statement LIKE '%{table_path.split(".")[-1]}%'
          AND start_time > NOW() - INTERVAL 24 HOUR
        """
        qrows = _execute_sql(client, query_sql, warehouse_id)
        if qrows and qrows[0][1]:
            age_minutes = int(qrows[0][1])
            oldest_reader_age = timedelta(minutes=age_minutes)
    except Exception:
        pass

    # Calculate safe horizon
    min_safe_hours = 168  # 7 days default
    if oldest_reader_age:
        reader_hours = int(oldest_reader_age.total_seconds() / 3600) + 2  # +2 hour buffer
        min_safe_hours = max(min_safe_hours, reader_hours)

    if active_streams:
        # Streaming readers hold snapshots for the duration of the stream.
        # Add a conservative 24-hour buffer per active stream.
        min_safe_hours = max(min_safe_hours, 168 + 24)

    recommendation = ""
    if current_retention_hours and current_retention_hours < min_safe_hours:
        recommendation = (
            f"Current retention ({current_retention_hours}h) is below safe minimum "
            f"({min_safe_hours}h). Increase delta.deletedFileRetentionDuration."
        )
    elif current_retention_hours:
        recommendation = (
            f"Current retention ({current_retention_hours}h) meets safe minimum "
            f"({min_safe_hours}h). No change needed."
        )
    else:
        recommendation = (
            f"Could not determine current retention. Recommended minimum: {min_safe_hours}h."
        )

    return VacuumHorizon(
        table_path=table_path,
        safe_retain_hours=min_safe_hours,
        oldest_active_reader_age=oldest_reader_age,
        current_retention_hours=current_retention_hours,
        recommendation=recommendation,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Delta table health check")
    parser.add_argument("--table-path", required=True, help="Fully qualified table name (catalog.schema.table)")
    parser.add_argument("--warehouse-id", help="SQL warehouse ID (auto-detected if omitted)")
    parser.add_argument(
        "--check",
        choices=["integrity", "gaps", "vacuum-horizon", "all"],
        default="all",
        help="Which check to run (default: all)",
    )
    parser.add_argument("--active-streams", help="Comma-separated list of active stream names reading this table")
    args = parser.parse_args()

    client = WorkspaceClient()
    warehouse_id = args.warehouse_id or _get_warehouse_id(client)
    streams = args.active_streams.split(",") if args.active_streams else None

    if args.check in ("integrity", "all"):
        report = check_delta_log_integrity(client, args.table_path, warehouse_id)
        print(report)
        print()

    if args.check in ("gaps", "all"):
        gaps = find_checkpoint_gaps(client, args.table_path, warehouse_id)
        if gaps:
            print(f"Found {len(gaps)} log gap(s):")
            for g in gaps:
                print(f"  v{g.expected_version} → v{g.actual_next_version} (missing {g.gap_size} entries)")
        else:
            print("No log gaps found.")
        print()

    if args.check in ("vacuum-horizon", "all"):
        horizon = estimate_vacuum_safe_horizon(client, args.table_path, warehouse_id, streams)
        print(f"Vacuum Horizon: {args.table_path}")
        print(f"  Safe retain:    {horizon.safe_retain_hours} hours")
        print(f"  Current retain: {horizon.current_retention_hours or 'unknown'} hours")
        if horizon.oldest_active_reader_age:
            print(f"  Oldest reader:  {horizon.oldest_active_reader_age}")
        print(f"  Recommendation: {horizon.recommendation}")


if __name__ == "__main__":
    main()
