#!/usr/bin/env python3
"""Unity Catalog permission tracer runbook.

Traces effective permissions for a principal, finds tag value variants
that cause ABAC policy mismatches, and audits ABAC policy coverage.
Designed for incident investigation (DBX-020 through DBX-023).

Requires: databricks-sdk
Usage:
    python uc_permission_tracer.py --principal user@example.com --table catalog.schema.table
    python uc_permission_tracer.py --check tag-variants --tag-name data_classification --catalog my_catalog
    python uc_permission_tracer.py --check abac-coverage --policy-name pii_policy
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass, field
from typing import Optional

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState


@dataclass
class PermissionGrant:
    """A single permission grant in the resolution chain."""
    level: str  # catalog, schema, table, tag_policy
    securable: str
    principal: str
    privilege: str
    grant_source: str  # direct, inherited, tag_policy


@dataclass
class PermissionTrace:
    """Full permission resolution trace for a principal on a table."""
    principal: str
    table_fqn: str
    has_access: bool
    effective_privilege: Optional[str]
    grants: list[PermissionGrant] = field(default_factory=list)
    deny_reason: str = ""
    propagation_note: str = ""

    def __str__(self) -> str:
        status = "ACCESS GRANTED" if self.has_access else "ACCESS DENIED"
        lines = [
            f"Permission Trace: {self.principal} → {self.table_fqn}",
            f"  Result:          {status}",
            f"  Effective:       {self.effective_privilege or 'none'}",
        ]
        if self.deny_reason:
            lines.append(f"  Deny reason:     {self.deny_reason}")
        if self.propagation_note:
            lines.append(f"  Note:            {self.propagation_note}")
        if self.grants:
            lines.append("  Grant chain:")
            for g in self.grants:
                lines.append(f"    [{g.level}] {g.securable}: {g.privilege} via {g.grant_source}")
        return "\n".join(lines)


@dataclass
class TagVariant:
    """A tag value variant found across objects."""
    tag_name: str
    tag_value: str
    value_length: int
    hex_representation: str
    object_count: int
    is_canonical: bool


@dataclass
class ABACCoverageReport:
    """Report on ABAC policy coverage gaps."""
    policy_name: str
    tagged_objects: int
    untagged_objects: int
    variant_count: int
    variants: list[TagVariant] = field(default_factory=list)
    coverage_pct: float = 0.0
    details: str = ""

    def __str__(self) -> str:
        lines = [
            f"ABAC Coverage Report: {self.policy_name}",
            f"  Tagged objects:   {self.tagged_objects}",
            f"  Untagged objects: {self.untagged_objects}",
            f"  Coverage:         {self.coverage_pct:.1f}%",
            f"  Tag variants:     {self.variant_count}",
        ]
        if self.details:
            lines.append(f"  Issue:            {self.details}")
        if self.variants:
            lines.append("  Variants found:")
            for v in self.variants:
                canonical = " (canonical)" if v.is_canonical else " ← NON-CANONICAL"
                lines.append(f"    '{v.tag_value}' (len={v.value_length}) on {v.object_count} objects{canonical}")
        return "\n".join(lines)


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


def trace_effective_permissions(
    client: WorkspaceClient,
    principal: str,
    table_fqn: str,
    warehouse_id: str,
) -> PermissionTrace:
    """Trace the effective permission chain for a principal on a table.

    Checks grants at catalog, schema, and table level, then checks
    tag-based policies. Shows the full resolution chain so the engineer
    can see exactly where access is granted or denied.

    Related to DBX-020 (propagation failure) and DBX-021 (ABAC silent deny).
    """
    parts = table_fqn.split(".")
    if len(parts) != 3:
        raise ValueError(f"Table must be fully qualified (catalog.schema.table), got: {table_fqn}")
    catalog, schema, table = parts

    grants: list[PermissionGrant] = []

    # Check catalog-level grants
    try:
        sql = f"SHOW GRANTS ON CATALOG {catalog}"
        rows = _execute_sql(client, sql, warehouse_id)
        for row in rows:
            if row[0] and (row[0].lower() == principal.lower() or row[0] == principal):
                grants.append(PermissionGrant(
                    level="catalog", securable=catalog,
                    principal=row[0], privilege=row[1],
                    grant_source="direct",
                ))
    except Exception:
        pass

    # Check schema-level grants
    try:
        sql = f"SHOW GRANTS ON SCHEMA {catalog}.{schema}"
        rows = _execute_sql(client, sql, warehouse_id)
        for row in rows:
            if row[0] and (row[0].lower() == principal.lower() or row[0] == principal):
                grants.append(PermissionGrant(
                    level="schema", securable=f"{catalog}.{schema}",
                    principal=row[0], privilege=row[1],
                    grant_source="direct",
                ))
    except Exception:
        pass

    # Check table-level grants
    try:
        sql = f"SHOW GRANTS ON TABLE {table_fqn}"
        rows = _execute_sql(client, sql, warehouse_id)
        for row in rows:
            if row[0] and (row[0].lower() == principal.lower() or row[0] == principal):
                grants.append(PermissionGrant(
                    level="table", securable=table_fqn,
                    principal=row[0], privilege=row[1],
                    grant_source="direct",
                ))
    except Exception:
        pass

    # Check for tag-based policies on the table
    try:
        tag_sql = f"""
        SELECT tag_name, tag_value
        FROM system.information_schema.table_tags
        WHERE catalog_name = '{catalog}'
          AND schema_name = '{schema}'
          AND table_name = '{table}'
        """
        tag_rows = _execute_sql(client, tag_sql, warehouse_id)
        for row in tag_rows:
            grants.append(PermissionGrant(
                level="tag_policy", securable=f"{table_fqn} [tag: {row[0]}={row[1]}]",
                principal="tag_policy", privilege=f"tag:{row[0]}={row[1]}",
                grant_source="tag_policy",
            ))
    except Exception:
        pass

    # Check audit log for recent PERMISSION_DENIED events
    deny_reason = ""
    propagation_note = ""
    try:
        audit_sql = f"""
        SELECT event_time, response.error_message
        FROM system.access.audit
        WHERE response.status_code = 403
          AND user_identity.email = '{principal}'
          AND request_params.securable_full_name = '{table_fqn}'
          AND event_time > NOW() - INTERVAL 1 HOUR
        ORDER BY event_time DESC
        LIMIT 5
        """
        audit_rows = _execute_sql(client, audit_sql, warehouse_id)
        if audit_rows:
            deny_reason = audit_rows[0][1] or "PERMISSION_DENIED (no details)"
            # Check if grant exists but deny is recent — propagation lag
            if grants:
                propagation_note = (
                    "Grant exists but recent PERMISSION_DENIED found. "
                    "Likely propagation lag (DBX-020). "
                    "Have the user restart their SQL warehouse session."
                )
    except Exception:
        pass

    has_access = bool(grants) and not deny_reason
    effective_privilege = grants[-1].privilege if grants else None

    return PermissionTrace(
        principal=principal,
        table_fqn=table_fqn,
        has_access=has_access,
        effective_privilege=effective_privilege,
        grants=grants,
        deny_reason=deny_reason,
        propagation_note=propagation_note,
    )


def find_tag_value_variants(
    client: WorkspaceClient,
    tag_name: str,
    catalog: str,
    warehouse_id: str,
) -> list[TagVariant]:
    """Find case/whitespace variants of a tag value across objects.

    This is the core diagnostic for DBX-021 (ABAC policy silent deny).
    Tag matching is case-sensitive and whitespace-sensitive. Different teams
    using different tooling often create invisible variants.
    """
    sql = f"""
    SELECT
        tag_name,
        tag_value,
        LENGTH(tag_value) AS value_length,
        HEX(tag_value) AS hex_repr,
        COUNT(*) AS object_count
    FROM system.information_schema.table_tags
    WHERE tag_name = '{tag_name}'
      AND catalog_name = '{catalog}'
    GROUP BY 1, 2, 3, 4
    ORDER BY object_count DESC
    """
    rows = _execute_sql(client, sql, warehouse_id)

    if not rows:
        return []

    # The most common variant is treated as canonical
    canonical_value = rows[0][1] if rows else None
    variants: list[TagVariant] = []
    for row in rows:
        variants.append(TagVariant(
            tag_name=row[0],
            tag_value=row[1],
            value_length=int(row[2]),
            hex_representation=row[3],
            object_count=int(row[4]),
            is_canonical=(row[1] == canonical_value),
        ))

    return variants


def audit_abac_policy_coverage(
    client: WorkspaceClient,
    tag_name: str,
    catalog: str,
    warehouse_id: str,
) -> ABACCoverageReport:
    """Audit ABAC policy coverage: how many objects have the required tag,
    how many are missing it, and whether tag value variants exist.

    Combines the tag variant check (DBX-021) with a coverage gap analysis
    to surface both invisible mismatches and unprotected objects.
    """
    # Total tables in catalog
    total_sql = f"""
    SELECT COUNT(*) AS total_tables
    FROM system.information_schema.tables
    WHERE table_catalog = '{catalog}'
      AND table_type = 'MANAGED'
    """
    total_rows = _execute_sql(client, total_sql, warehouse_id)
    total_tables = int(total_rows[0][0]) if total_rows else 0

    # Tagged tables
    tagged_sql = f"""
    SELECT COUNT(DISTINCT CONCAT(catalog_name, '.', schema_name, '.', table_name))
    FROM system.information_schema.table_tags
    WHERE tag_name = '{tag_name}'
      AND catalog_name = '{catalog}'
    """
    tagged_rows = _execute_sql(client, tagged_sql, warehouse_id)
    tagged_count = int(tagged_rows[0][0]) if tagged_rows else 0

    untagged = total_tables - tagged_count
    coverage = (tagged_count / total_tables * 100) if total_tables > 0 else 0

    variants = find_tag_value_variants(client, tag_name, catalog, warehouse_id)
    non_canonical = [v for v in variants if not v.is_canonical]

    details = ""
    if non_canonical:
        details = (
            f"Found {len(non_canonical)} non-canonical tag value variant(s). "
            "These will not match ABAC policies expecting the canonical value. "
            "See DBX-021."
        )
    if untagged > 0 and not details:
        details = f"{untagged} tables in {catalog} are missing the '{tag_name}' tag."

    return ABACCoverageReport(
        policy_name=f"tag:{tag_name} on {catalog}",
        tagged_objects=tagged_count,
        untagged_objects=untagged,
        variant_count=len(variants),
        variants=variants,
        coverage_pct=coverage,
        details=details,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Unity Catalog permission tracer")
    parser.add_argument("--principal", help="User email or service principal ID")
    parser.add_argument("--table", help="Fully qualified table name (catalog.schema.table)")
    parser.add_argument("--tag-name", help="Tag name to check for variants")
    parser.add_argument("--catalog", help="Catalog to scope tag/coverage checks")
    parser.add_argument("--warehouse-id", help="SQL warehouse ID (auto-detected if omitted)")
    parser.add_argument(
        "--check",
        choices=["permissions", "tag-variants", "abac-coverage", "all"],
        default="all",
        help="Which check to run (default: all)",
    )
    args = parser.parse_args()

    client = WorkspaceClient()
    warehouse_id = args.warehouse_id or _get_warehouse_id(client)

    ran_any = False

    if args.check in ("permissions", "all") and args.principal and args.table:
        trace = trace_effective_permissions(client, args.principal, args.table, warehouse_id)
        print(trace)
        print()
        ran_any = True

    if args.check in ("tag-variants", "all") and args.tag_name and args.catalog:
        variants = find_tag_value_variants(client, args.tag_name, args.catalog, warehouse_id)
        if variants:
            print(f"Tag variants for '{args.tag_name}' in {args.catalog}:")
            for v in variants:
                canonical = " (canonical)" if v.is_canonical else " ← NON-CANONICAL"
                print(f"  '{v.tag_value}' (len={v.value_length}, hex={v.hex_representation}) "
                      f"on {v.object_count} objects{canonical}")
        else:
            print(f"No tags named '{args.tag_name}' found in {args.catalog}.")
        print()
        ran_any = True

    if args.check in ("abac-coverage", "all") and args.tag_name and args.catalog:
        report = audit_abac_policy_coverage(client, args.tag_name, args.catalog, warehouse_id)
        print(report)
        ran_any = True

    if not ran_any:
        parser.print_help()
        sys.exit(1)


if __name__ == "__main__":
    main()
