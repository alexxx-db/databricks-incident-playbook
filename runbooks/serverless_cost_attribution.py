#!/usr/bin/env python3
"""Serverless cost attribution runbook.

Resolves anonymous service principals in billing data, builds endpoint
ownership maps, and generates attribution reports. Designed for incident
investigation (DBX-050, DBX-051, DBX-052).

Requires: databricks-sdk, pandas
Usage:
    python serverless_cost_attribution.py --days 30
    python serverless_cost_attribution.py --check anonymous-sps --days 7
    python serverless_cost_attribution.py --check ownership-map
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass, field
from typing import Optional

import pandas as pd
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState


@dataclass
class UnattributedUsage:
    """A billing record that cannot be attributed to a known workspace identity."""
    service_principal_id: str
    sku_name: str
    endpoint_name: Optional[str]
    job_id: Optional[str]
    total_dbus: float
    first_usage: str
    last_usage: str
    resolved_owner: Optional[str] = None
    resolution_method: Optional[str] = None


@dataclass
class EndpointOwnership:
    """Ownership mapping for a model serving endpoint."""
    endpoint_name: str
    creator: Optional[str]
    last_updated_by: Optional[str]
    serving_sp_id: Optional[str]
    state: str


def _execute_sql(client: WorkspaceClient, sql: str, warehouse_id: str) -> list[list]:
    resp = client.statement_execution.execute_statement(
        statement=sql,
        warehouse_id=warehouse_id,
        wait_timeout="120s",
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


def resolve_anonymous_service_principals(
    client: WorkspaceClient,
    warehouse_id: str,
    days: int = 30,
) -> list[UnattributedUsage]:
    """Find billing records attributed to service principals that don't exist
    in system.iam.service_principals.

    This is the core diagnostic for DBX-050. Model Serving infrastructure
    creates internal SPs that don't appear in the workspace SP table,
    causing a silent join drop in cost attribution queries.
    """
    sql = f"""
    SELECT
        u.identity_metadata.run_as AS sp_id,
        u.sku_name,
        u.usage_metadata.endpoint_name,
        u.usage_metadata.job_id,
        SUM(u.usage_quantity) AS total_dbus,
        MIN(u.usage_date) AS first_usage,
        MAX(u.usage_date) AS last_usage
    FROM system.billing.usage u
    LEFT JOIN system.iam.service_principals sp
        ON u.identity_metadata.run_as = sp.application_id
    WHERE sp.application_id IS NULL
      AND u.identity_metadata.run_as IS NOT NULL
      AND u.identity_metadata.run_as != ''
      AND u.usage_date >= CURRENT_DATE - {days}
    GROUP BY 1, 2, 3, 4
    ORDER BY total_dbus DESC
    """
    rows = _execute_sql(client, sql, warehouse_id)

    results: list[UnattributedUsage] = []
    for row in rows:
        usage = UnattributedUsage(
            service_principal_id=row[0] or "",
            sku_name=row[1] or "",
            endpoint_name=row[2],
            job_id=row[3],
            total_dbus=float(row[4]) if row[4] else 0.0,
            first_usage=row[5] or "",
            last_usage=row[6] or "",
        )
        results.append(usage)

    # Attempt to resolve via endpoint API
    ownership_map = build_endpoint_ownership_map(client)
    for usage in results:
        if usage.endpoint_name and usage.endpoint_name in ownership_map:
            owner = ownership_map[usage.endpoint_name]
            usage.resolved_owner = owner.creator or owner.last_updated_by
            usage.resolution_method = "endpoint_api"

    return results


def build_endpoint_ownership_map(
    client: WorkspaceClient,
) -> dict[str, EndpointOwnership]:
    """Build a map of model serving endpoint names to their true owners.

    Uses the Databricks REST API to retrieve creator and last_updated_by
    fields, which are the authoritative ownership signals even when the
    billing SP identity is anonymous.
    """
    ownership: dict[str, EndpointOwnership] = {}
    try:
        endpoints = client.serving_endpoints.list()
        for ep in endpoints:
            ownership[ep.name] = EndpointOwnership(
                endpoint_name=ep.name,
                creator=ep.creator,
                last_updated_by=getattr(ep, "last_updated_by", None),
                serving_sp_id=None,
                state=ep.state.ready.value if ep.state and ep.state.ready else "UNKNOWN",
            )
    except Exception as e:
        print(f"Warning: Could not list serving endpoints: {e}", file=sys.stderr)

    return ownership


def generate_attribution_report(
    client: WorkspaceClient,
    warehouse_id: str,
    days: int = 30,
) -> pd.DataFrame:
    """Generate a full cost attribution report resolving anonymous SPs.

    Produces a DataFrame with columns: sp_id, sku_name, endpoint_name,
    job_id, total_dbus, resolved_owner, team, resolution_method.
    """
    unattributed = resolve_anonymous_service_principals(client, warehouse_id, days)

    # Also get attributed usage for comparison
    attributed_sql = f"""
    SELECT
        u.identity_metadata.run_as AS sp_id,
        sp.display_name AS sp_name,
        u.sku_name,
        u.usage_metadata.endpoint_name,
        u.usage_metadata.job_id,
        SUM(u.usage_quantity) AS total_dbus
    FROM system.billing.usage u
    JOIN system.iam.service_principals sp
        ON u.identity_metadata.run_as = sp.application_id
    WHERE u.usage_date >= CURRENT_DATE - {days}
    GROUP BY 1, 2, 3, 4, 5
    ORDER BY total_dbus DESC
    """
    attributed_rows = _execute_sql(client, attributed_sql, warehouse_id)

    rows = []

    # Unattributed records
    for u in unattributed:
        rows.append({
            "sp_id": u.service_principal_id,
            "sp_name": None,
            "sku_name": u.sku_name,
            "endpoint_name": u.endpoint_name,
            "job_id": u.job_id,
            "total_dbus": u.total_dbus,
            "resolved_owner": u.resolved_owner,
            "resolution_method": u.resolution_method or "unresolved",
            "attribution_status": "resolved" if u.resolved_owner else "unresolved",
        })

    # Attributed records
    for row in attributed_rows:
        rows.append({
            "sp_id": row[0],
            "sp_name": row[1],
            "sku_name": row[2],
            "endpoint_name": row[3],
            "job_id": row[4],
            "total_dbus": float(row[5]) if row[5] else 0.0,
            "resolved_owner": row[1],  # SP display name is the owner
            "resolution_method": "iam_table",
            "attribution_status": "attributed",
        })

    df = pd.DataFrame(rows)
    if not df.empty:
        df = df.sort_values("total_dbus", ascending=False).reset_index(drop=True)
    return df


def main() -> None:
    parser = argparse.ArgumentParser(description="Serverless cost attribution")
    parser.add_argument("--days", type=int, default=30, help="Days of billing history to analyze (default: 30)")
    parser.add_argument("--warehouse-id", help="SQL warehouse ID (auto-detected if omitted)")
    parser.add_argument(
        "--check",
        choices=["anonymous-sps", "ownership-map", "full-report"],
        default="full-report",
        help="Which check to run (default: full-report)",
    )
    parser.add_argument("--output", help="Output CSV file path for the attribution report")
    args = parser.parse_args()

    client = WorkspaceClient()
    warehouse_id = args.warehouse_id or _get_warehouse_id(client)

    if args.check == "anonymous-sps":
        unattributed = resolve_anonymous_service_principals(client, warehouse_id, args.days)
        if not unattributed:
            print("No unattributed service principal usage found.")
            return
        print(f"Found {len(unattributed)} unattributed usage records:")
        for u in unattributed:
            resolved = f" → resolved: {u.resolved_owner}" if u.resolved_owner else " → UNRESOLVED"
            print(f"  SP={u.service_principal_id} SKU={u.sku_name} "
                  f"DBUs={u.total_dbus:.1f} endpoint={u.endpoint_name}{resolved}")

    elif args.check == "ownership-map":
        ownership = build_endpoint_ownership_map(client)
        if not ownership:
            print("No model serving endpoints found.")
            return
        print(f"Endpoint ownership map ({len(ownership)} endpoints):")
        for name, info in ownership.items():
            print(f"  {name}: creator={info.creator} state={info.state}")

    elif args.check == "full-report":
        df = generate_attribution_report(client, warehouse_id, args.days)
        if df.empty:
            print("No billing data found for the specified period.")
            return

        # Summary
        total_dbus = df["total_dbus"].sum()
        unresolved = df[df["attribution_status"] == "unresolved"]["total_dbus"].sum()
        pct = (unresolved / total_dbus * 100) if total_dbus > 0 else 0

        print(f"Cost Attribution Report ({args.days} days)")
        print(f"  Total DBUs:       {total_dbus:,.1f}")
        print(f"  Unresolved DBUs:  {unresolved:,.1f} ({pct:.1f}%)")
        print(f"  Records:          {len(df)}")
        print()

        if args.output:
            df.to_csv(args.output, index=False)
            print(f"Report written to {args.output}")
        else:
            print(df.to_string(index=False, max_rows=30))


if __name__ == "__main__":
    main()
