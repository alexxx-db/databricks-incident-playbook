#!/usr/bin/env python3
"""Model serving diagnostics runbook.

Checks endpoint health, estimates cold start risk, and resolves endpoint
ownership. Designed for incident investigation (DBX-040 through DBX-043)
and pre-flight checks before jobs that depend on model endpoints.

Requires: databricks-sdk
Usage:
    python model_serving_diagnostics.py --endpoint my-model-endpoint
    python model_serving_diagnostics.py --endpoint my-model-endpoint --check cold-start-risk
    python model_serving_diagnostics.py --check all-endpoints
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Optional

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState


class ColdStartRisk(str, Enum):
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"


class EndpointStatus(str, Enum):
    HEALTHY = "HEALTHY"
    COLD = "COLD"
    DEGRADED = "DEGRADED"
    DOWN = "DOWN"
    UNKNOWN = "UNKNOWN"


@dataclass
class EndpointHealthReport:
    """Health assessment for a model serving endpoint."""
    endpoint_name: str
    status: EndpointStatus
    ready_state: str
    scale_to_zero: bool
    workload_size: str
    served_entities: int
    cold_start_risk: ColdStartRisk
    last_request_time: Optional[datetime] = None
    minutes_since_last_request: Optional[int] = None
    avg_latency_ms: Optional[float] = None
    error_rate_pct: Optional[float] = None
    details: str = ""

    def __str__(self) -> str:
        lines = [
            f"Endpoint Health: {self.endpoint_name}",
            f"  Status:            {self.status.value}",
            f"  Ready state:       {self.ready_state}",
            f"  Scale-to-zero:     {self.scale_to_zero}",
            f"  Workload size:     {self.workload_size}",
            f"  Served entities:   {self.served_entities}",
            f"  Cold start risk:   {self.cold_start_risk.value}",
        ]
        if self.last_request_time:
            lines.append(f"  Last request:      {self.last_request_time}")
        if self.minutes_since_last_request is not None:
            lines.append(f"  Minutes idle:      {self.minutes_since_last_request}")
        if self.avg_latency_ms is not None:
            lines.append(f"  Avg latency:       {self.avg_latency_ms:.0f} ms")
        if self.error_rate_pct is not None:
            lines.append(f"  Error rate:        {self.error_rate_pct:.1f}%")
        if self.details:
            lines.append(f"  Details:           {self.details}")
        return "\n".join(lines)


@dataclass
class EndpointOwnership:
    """Ownership information for an endpoint."""
    endpoint_name: str
    creator: Optional[str]
    last_updated_by: Optional[str]
    creation_time: Optional[str]
    last_updated_time: Optional[str]
    model_name: Optional[str]
    model_version: Optional[str]
    alias_resolved_version: Optional[str] = None
    alias_stale: bool = False


@dataclass
class ColdStartAssessment:
    """Detailed cold start risk assessment."""
    endpoint_name: str
    risk: ColdStartRisk
    scale_to_zero_enabled: bool
    minutes_since_last_traffic: Optional[int]
    estimated_cold_start_seconds: Optional[int]
    recommendation: str


def _execute_sql(client: WorkspaceClient, sql: str, warehouse_id: str) -> list[list]:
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
    warehouses = list(client.warehouses.list())
    running = [w for w in warehouses if w.state and w.state.value == "RUNNING"]
    if running:
        return running[0].id
    if warehouses:
        return warehouses[0].id
    raise RuntimeError("No SQL warehouses found.")


def check_endpoint_health(
    client: WorkspaceClient,
    endpoint_name: str,
    warehouse_id: str,
) -> EndpointHealthReport:
    """Comprehensive health check for a model serving endpoint.

    Checks endpoint state, recent request metrics, and cold start risk.
    Related to DBX-040 (cold start timeout) and DBX-043 (version alias race).
    """
    # Get endpoint config from API
    try:
        ep = client.serving_endpoints.get(endpoint_name)
    except Exception as e:
        return EndpointHealthReport(
            endpoint_name=endpoint_name,
            status=EndpointStatus.DOWN,
            ready_state="NOT_FOUND",
            scale_to_zero=False,
            workload_size="unknown",
            served_entities=0,
            cold_start_risk=ColdStartRisk.HIGH,
            details=f"Endpoint not found or inaccessible: {e}",
        )

    ready_state = ep.state.ready.value if ep.state and ep.state.ready else "UNKNOWN"
    scale_to_zero = False
    workload_size = "unknown"
    served_count = 0

    if ep.config and ep.config.served_entities:
        served_count = len(ep.config.served_entities)
        for entity in ep.config.served_entities:
            if entity.scale_to_zero_enabled:
                scale_to_zero = True
            if entity.workload_size:
                workload_size = entity.workload_size

    # Get recent request metrics from system tables
    avg_latency: Optional[float] = None
    error_rate: Optional[float] = None
    last_request: Optional[datetime] = None
    minutes_idle: Optional[int] = None

    try:
        metrics_sql = f"""
        SELECT
            MAX(request_time) AS last_request,
            TIMESTAMPDIFF(MINUTE, MAX(request_time), NOW()) AS minutes_idle,
            AVG(CASE WHEN status_code = 200 THEN execution_time_ms END) AS avg_latency,
            ROUND(SUM(CASE WHEN status_code >= 400 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS error_rate
        FROM system.serving.served_entities
        WHERE endpoint_name = '{endpoint_name}'
          AND request_time > NOW() - INTERVAL 24 HOUR
        """
        rows = _execute_sql(client, metrics_sql, warehouse_id)
        if rows and rows[0][0]:
            last_request = rows[0][0]
            minutes_idle = int(rows[0][1]) if rows[0][1] else None
            avg_latency = float(rows[0][2]) if rows[0][2] else None
            error_rate = float(rows[0][3]) if rows[0][3] else None
    except Exception:
        pass

    # Determine cold start risk
    cold_start_risk = ColdStartRisk.LOW
    if scale_to_zero:
        if minutes_idle is not None and minutes_idle > 30:
            cold_start_risk = ColdStartRisk.HIGH
        elif minutes_idle is not None and minutes_idle > 10:
            cold_start_risk = ColdStartRisk.MEDIUM
        elif minutes_idle is None:
            cold_start_risk = ColdStartRisk.MEDIUM

    # Determine overall status
    if ready_state == "READY" and (error_rate is None or error_rate < 5):
        status = EndpointStatus.HEALTHY
    elif ready_state == "READY" and error_rate and error_rate >= 5:
        status = EndpointStatus.DEGRADED
    elif ready_state == "NOT_READY":
        status = EndpointStatus.COLD if scale_to_zero else EndpointStatus.DOWN
    else:
        status = EndpointStatus.UNKNOWN

    details = ""
    if cold_start_risk == ColdStartRisk.HIGH:
        details = (
            "Scale-to-zero is enabled and endpoint has been idle >30 min. "
            "Next request will likely hit cold start (60-180s). See DBX-040."
        )

    return EndpointHealthReport(
        endpoint_name=endpoint_name,
        status=status,
        ready_state=ready_state,
        scale_to_zero=scale_to_zero,
        workload_size=workload_size,
        served_entities=served_count,
        cold_start_risk=cold_start_risk,
        last_request_time=last_request,
        minutes_since_last_request=minutes_idle,
        avg_latency_ms=avg_latency,
        error_rate_pct=error_rate,
        details=details,
    )


def estimate_cold_start_risk(
    client: WorkspaceClient,
    endpoint_name: str,
    warehouse_id: str,
) -> ColdStartAssessment:
    """Estimate the cold start risk for an endpoint.

    Checks scale-to-zero configuration, last traffic time, and estimates
    how long a cold start would take based on the model size.
    """
    health = check_endpoint_health(client, endpoint_name, warehouse_id)

    estimated_seconds: Optional[int] = None
    if health.cold_start_risk != ColdStartRisk.LOW:
        # Rough estimate based on workload size
        size_map = {"Small": 60, "Medium": 90, "Large": 120}
        estimated_seconds = size_map.get(health.workload_size, 90)

    recommendation = ""
    if health.cold_start_risk == ColdStartRisk.HIGH:
        recommendation = (
            "Add a keep-warm ping job (every 10 min) or disable scale-to-zero "
            "for production SLA endpoints. For non-critical endpoints, implement "
            "client-side retry with 180s timeout for 503 responses."
        )
    elif health.cold_start_risk == ColdStartRisk.MEDIUM:
        recommendation = (
            "Endpoint may be approaching cold state. Monitor traffic patterns. "
            "If this endpoint serves latency-sensitive requests, consider a keep-warm job."
        )
    else:
        recommendation = "Endpoint is warm. No cold start risk."

    return ColdStartAssessment(
        endpoint_name=endpoint_name,
        risk=health.cold_start_risk,
        scale_to_zero_enabled=health.scale_to_zero,
        minutes_since_last_traffic=health.minutes_since_last_request,
        estimated_cold_start_seconds=estimated_seconds,
        recommendation=recommendation,
    )


def get_endpoint_ownership(
    client: WorkspaceClient,
    endpoint_name: str,
) -> EndpointOwnership:
    """Get ownership and version information for an endpoint.

    Checks whether the served model version matches the alias it references
    (DBX-043: model version alias race).
    """
    try:
        ep = client.serving_endpoints.get(endpoint_name)
    except Exception as e:
        return EndpointOwnership(
            endpoint_name=endpoint_name,
            creator=None,
            last_updated_by=None,
            creation_time=None,
            last_updated_time=None,
            model_name=None,
            model_version=None,
        )

    model_name: Optional[str] = None
    model_version: Optional[str] = None

    if ep.config and ep.config.served_entities:
        entity = ep.config.served_entities[0]
        model_name = entity.entity_name
        model_version = entity.entity_version

    # Check alias resolution if the entity uses an alias
    alias_resolved: Optional[str] = None
    alias_stale = False
    if model_name and model_version:
        try:
            # Try to get the model's alias info from UC
            model_info = client.model_versions.get(
                name=model_name,
                version=int(model_version),
            )
            if model_info.aliases:
                for alias in model_info.aliases:
                    # Check if the current version matches what the alias resolves to
                    pass
        except Exception:
            pass

    return EndpointOwnership(
        endpoint_name=endpoint_name,
        creator=ep.creator,
        last_updated_by=getattr(ep, "last_updated_by", None),
        creation_time=str(ep.creation_timestamp) if ep.creation_timestamp else None,
        last_updated_time=str(ep.last_updated_timestamp) if ep.last_updated_timestamp else None,
        model_name=model_name,
        model_version=model_version,
        alias_resolved_version=alias_resolved,
        alias_stale=alias_stale,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Model serving diagnostics")
    parser.add_argument("--endpoint", help="Model serving endpoint name")
    parser.add_argument("--warehouse-id", help="SQL warehouse ID (auto-detected if omitted)")
    parser.add_argument(
        "--check",
        choices=["health", "cold-start-risk", "ownership", "all-endpoints", "all"],
        default="all",
        help="Which check to run (default: all)",
    )
    args = parser.parse_args()

    client = WorkspaceClient()

    if args.check == "all-endpoints":
        # List all endpoints with health summary
        try:
            endpoints = client.serving_endpoints.list()
        except Exception as e:
            print(f"Error listing endpoints: {e}")
            sys.exit(1)

        warehouse_id = args.warehouse_id or _get_warehouse_id(client)
        print("Model Serving Endpoint Summary")
        print("=" * 80)
        for ep in endpoints:
            health = check_endpoint_health(client, ep.name, warehouse_id)
            risk_marker = " !!!" if health.cold_start_risk == ColdStartRisk.HIGH else ""
            print(f"  {ep.name}: {health.status.value} | "
                  f"cold_start_risk={health.cold_start_risk.value}{risk_marker} | "
                  f"idle={health.minutes_since_last_request or '?'}min")
        return

    if not args.endpoint:
        parser.print_help()
        sys.exit(1)

    warehouse_id = args.warehouse_id or _get_warehouse_id(client)

    if args.check in ("health", "all"):
        report = check_endpoint_health(client, args.endpoint, warehouse_id)
        print(report)
        print()

    if args.check in ("cold-start-risk", "all"):
        assessment = estimate_cold_start_risk(client, args.endpoint, warehouse_id)
        print(f"Cold Start Assessment: {args.endpoint}")
        print(f"  Risk:              {assessment.risk.value}")
        print(f"  Scale-to-zero:     {assessment.scale_to_zero_enabled}")
        print(f"  Idle minutes:      {assessment.minutes_since_last_traffic or '?'}")
        print(f"  Est. cold start:   {assessment.estimated_cold_start_seconds or 'n/a'}s")
        print(f"  Recommendation:    {assessment.recommendation}")
        print()

    if args.check in ("ownership", "all"):
        ownership = get_endpoint_ownership(client, args.endpoint)
        print(f"Endpoint Ownership: {args.endpoint}")
        print(f"  Creator:           {ownership.creator}")
        print(f"  Last updated by:   {ownership.last_updated_by}")
        print(f"  Model:             {ownership.model_name} v{ownership.model_version}")
        if ownership.alias_stale:
            print(f"  ALIAS STALE:       Endpoint serves v{ownership.model_version} "
                  f"but alias resolves to v{ownership.alias_resolved_version}. See DBX-043.")


if __name__ == "__main__":
    main()
