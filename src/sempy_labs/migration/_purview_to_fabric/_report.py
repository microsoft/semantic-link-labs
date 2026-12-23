"""Reports and diagnostics (spec FR-35).

Reports are built from the migration state only. Diagnostics identify
operations and scopes but never include tokens, credentials, source payloads
or descriptions (AC-35.2, NFR-05). Every untrusted value is escaped when
rendered (AC-36.1).
"""

from typing import Any, Dict, List, Optional

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._redaction import safe_detail

RECOVERY_ACTIONS = {
    contract.DENIED: "Ask a Purview administrator to grant this identity read access to "
    "the scope (for example Data Reader on the collections or a governance role in "
    "Unified Catalog), or hand the inventory to someone who has it, then rerun the inventory.",
    contract.EXTRACTION_FAILED: "Rerun the inventory. If it fails again, export the "
    "diagnostics and check the Purview service health and endpoint configuration.",
    contract.PARTIAL: "Rerun the inventory; items that were not read are not counted, "
    "so totals for this scope are lower bounds.",
    contract.NOT_EXTRACTED: "Export this metadata from Purview with a supported "
    "procedure before retiring Purview.",
    contract.SKIPPED: "Turn the read back on and rerun the inventory to include it.",
}


def md_escape(value: Any) -> str:
    """Render an untrusted value as inert Markdown/HTML text."""

    text = "" if value is None else str(value)
    for char, replacement in (
        ("&", "&amp;"),
        ("<", "&lt;"),
        (">", "&gt;"),
        ("|", "&#124;"),
        ("`", "&#96;"),
        ("[", "&#91;"),
        ("]", "&#93;"),
    ):
        text = text.replace(char, replacement)
    return " ".join(text.split())


def operation_summary(state: contract.MigrationState) -> Dict[str, int]:
    """Task counts for every operation state (AC-35.1)."""

    counts = {s: 0 for s in contract.OPERATION_STATES}
    for task in state.records("tasks"):
        status = task.get("status")
        if status in counts:
            counts[status] += 1
    return counts


def build_report(
    state: contract.MigrationState,
    connection: Dict[str, Any],
    snapshot: Optional[Dict[str, Any]],
    coverage: Optional[Dict[str, Any]],
    preflight: Optional[Dict[str, Any]],
) -> Dict[str, Any]:
    migration = state.migration or {}
    extractions = (
        sorted(
            state.records("extractions", snapshot_id=snapshot["snapshot_id"]),
            key=lambda e: (e.get("experience") or "", e.get("entity") or ""),
        )
        if snapshot
        else []
    )
    gaps: List[Dict[str, Any]] = []
    for extraction in extractions:
        status = extraction.get("status")
        if status in RECOVERY_ACTIONS:
            gaps.append(
                {
                    "scope": extraction.get("entity"),
                    "experience": extraction.get("experience"),
                    "status": status,
                    "detail": extraction.get("detail"),
                    "recovery": RECOVERY_ACTIONS[status],
                }
            )
    if preflight:
        for check in preflight.get("checks", []):
            if check.get("result") == contract.DENIED_PERMISSION:
                gaps.append(
                    {
                        "scope": check["operation"],
                        "experience": "fabric",
                        "status": contract.BLOCKED,
                        "detail": check.get("detail"),
                        "recovery": f"Requires: {check.get('requires')}. Hand this operation "
                        "to someone with that authority.",
                    }
                )
    return {
        "migration_id": migration.get("migration_id"),
        "tenant_id": migration.get("tenant_id"),
        "purview_account": (migration.get("source") or {}).get("purview_account"),
        "workspace": connection.get("workspace_name"),
        "actor": (connection.get("actor") or {}).get("name"),
        "generated_at": contract.utc_now(),
        "contract_version": contract.CONTRACT_VERSION,
        "snapshot": snapshot,
        "extractions": extractions,
        "operations": operation_summary(state),
        "coverage": coverage,
        "preflight": preflight,
        "gaps": gaps,
        "reversals": [
            {
                "task_id": t["task_id"],
                "title": t.get("title"),
                "reversed_by": t.get("reversed_by"),
            }
            for t in state.records("tasks")
            if t.get("status") == contract.REVERSED
        ],
        "landings": [
            {
                "task_id": t["task_id"],
                "title": t.get("title"),
                "created": (t.get("result") or {}).get("id"),
                "state": t["readiness"].get("state"),
                "detail": t["readiness"].get("detail"),
                "failed_tables": t["readiness"].get("failed_tables") or [],
                "checked_at": t["readiness"].get("checked_at"),
            }
            for t in state.records("tasks")
            if t.get("readiness")
        ],
        "visibility_statement": (coverage or {}).get("visibility", {}).get("statement")
        or "No inventory has completed yet; nothing is known about coverage.",
    }


def render_markdown(report: Dict[str, Any]) -> str:
    """Render a report as Markdown with every untrusted value escaped."""

    lines = [
        "# Purview to Fabric migration report",
        "",
        f"- Migration: {md_escape(report.get('migration_id'))}",
        f"- Tenant: {md_escape(report.get('tenant_id'))}",
        f"- Purview account: {md_escape(report.get('purview_account'))}",
        f"- Workspace: {md_escape(report.get('workspace'))}",
        f"- Actor: {md_escape(report.get('actor'))}",
        f"- Generated: {md_escape(report.get('generated_at'))}",
        "",
        f"> {md_escape(report.get('visibility_statement'))}",
        "",
        "## Inventory",
        "",
    ]
    snapshot = report.get("snapshot")
    if snapshot:
        lines.append(
            f"Snapshot {md_escape(snapshot.get('snapshot_id'))}: "
            f"**{md_escape(snapshot.get('status'))}** "
            f"(started {md_escape(snapshot.get('started_at'))})"
        )
        lines += [
            "",
            "| Scope | Experience | Outcome | Rows | Detail |",
            "|---|---|---|---|---|",
        ]
        for e in report.get("extractions", []):
            lines.append(
                f"| {md_escape(e.get('entity'))} | {md_escape(e.get('experience'))} | "
                f"{md_escape(e.get('status'))} | {md_escape(e.get('row_count'))} | "
                f"{md_escape(e.get('detail'))} |"
            )
    else:
        lines.append("No inventory yet.")
    coverage = report.get("coverage")
    if coverage:
        lines += [
            "",
            "## Coverage",
            "",
            "| Disposition | Objects | Share |",
            "|---|---|---|",
        ]
        for disposition, count in coverage["by_disposition"].items():
            pct = coverage["percentages"].get(disposition)
            share = f"{pct}%" if pct is not None else "undefined"
            suffix = "+" if coverage.get("total_is_lower_bound") else ""
            lines.append(f"| {md_escape(disposition)} | {count}{suffix} | {share} |")
        if coverage.get("percentage_note"):
            lines += ["", md_escape(coverage["percentage_note"])]
    lines += ["", "## Operations", "", "| State | Count |", "|---|---|"]
    for status, count in report.get("operations", {}).items():
        lines.append(f"| {md_escape(status)} | {count} |")
    lines += ["", "## Gaps and recovery actions", ""]
    if report.get("gaps"):
        for gap in report["gaps"]:
            lines.append(
                f"- **{md_escape(gap['scope'])}** ({md_escape(gap['status'])}): "
                f"{md_escape(gap.get('detail'))} - {md_escape(gap['recovery'])}"
            )
    else:
        lines.append("None.")
    if report.get("landings"):
        lines += [
            "",
            "## Landing readiness",
            "",
            "| Landing | Created | Readiness | Detail |",
            "|---|---|---|---|",
        ]
        for landing in report["landings"]:
            failed = landing.get("failed_tables") or []
            detail = landing.get("detail") or ""
            if failed:
                detail += f" Failed tables: {', '.join(failed)}."
            lines.append(
                f"| {md_escape(landing.get('title'))} | {md_escape(landing.get('created'))} | "
                f"{md_escape(landing.get('state'))} | {md_escape(detail)} |"
            )
    if report.get("reversals"):
        from sempy_labs.migration._purview_to_fabric._undo import NOT_REVERSED

        lines += ["", "## Reversals", ""]
        for reversal in report["reversals"]:
            lines.append(
                f"- {md_escape(reversal.get('title') or reversal['task_id'])}: reversed by "
                f"{md_escape(reversal.get('reversed_by'))}"
            )
        # AC-34.4: what undo never reverses is stated, not implied.
        lines += ["", "Not reversed:", ""] + [f"- {md_escape(n)}" for n in NOT_REVERSED]
    return "\n".join(lines) + "\n"


def export_diagnostics(state: contract.MigrationState) -> Dict[str, Any]:
    """Operation diagnostics without tokens, credentials or source payloads."""

    migration = state.migration or {}
    return {
        "migration_id": migration.get("migration_id"),
        "contract_version": contract.CONTRACT_VERSION,
        "generated_at": contract.utc_now(),
        "snapshots": [
            {
                k: s.get(k)
                for k in (
                    "snapshot_id",
                    "status",
                    "started_at",
                    "completed_at",
                    "counts",
                )
            }
            for s in state.snapshots()
        ],
        "extractions": [
            {
                "snapshot_id": e.get("snapshot_id"),
                "entity": e.get("entity"),
                "experience": e.get("experience"),
                "status": e.get("status"),
                "row_count": e.get("row_count"),
                "error_class": e.get("error_class"),
                "detail": safe_detail(e.get("detail") or "", 300),
            }
            for e in state.records("extractions")
        ],
        "events": [
            {"kind": ev.get("kind"), "at": ev.get("at")}
            for ev in state.records("events")
        ],
    }
