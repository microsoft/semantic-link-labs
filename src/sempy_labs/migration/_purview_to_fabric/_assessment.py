"""Read-only assessment report (FR-91): what a migration would involve, for sharing.

Built from the latest completed inventory snapshot and the saved plan only. It writes
nothing to Fabric, mutates nothing in Purview and makes no schedule or cost claim.
Exports carry counts, entity names and statuses; no descriptions or secrets (AC-77.4).
"""

import csv
import html
import io
import json
from typing import Any, Dict, Iterable, List, Optional

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric import _glance as glance
from sempy_labs.migration._purview_to_fabric._closeout import (
    glance_words,
    unread_scopes,
)
from sempy_labs.migration._purview_to_fabric._report import RECOVERY_ACTIONS

PERMISSIONS_WARNING = (
    "This assessment only covers what the signed-in identity could read. Scopes it could "
    "not read are listed; their totals are lower bounds."
)
NO_TENANT_CLAIM = (
    "This report describes one inventory snapshot of one Purview account. It does not "
    "claim tenant-wide completeness and makes no schedule or cost estimate."
)
NO_WRITES = "Generating this report changed nothing in Fabric or Purview."
COVERAGE_LABEL = {
    glance.GO: "Goes to Fabric",
    glance.LATER: "Coming later",
    glance.KEPT: "Kept in Purview",
}
_CREATES = ("create_shortcut", "create_mirror", "create_workspace", "create_lakehouse")


def reconciliation(
    extractions: Iterable[Dict[str, Any]], snapshot: Optional[Dict[str, Any]]
) -> List[Dict[str, Any]]:
    """What was read against what the source reported, scope by scope: a scope the
    source denied or stopped early is a lower bound (AC-03.2)."""

    complete = set(contract.COMPLETE_EXTRACTION_STATES)
    rows = []
    for e in sorted(
        extractions, key=lambda x: (x.get("experience") or "", x.get("entity") or "")
    ):
        status = e.get("status")
        incomplete = status not in complete and status not in (
            contract.NOT_EXTRACTED,
            contract.SKIPPED,
        )
        if status == contract.DENIED:
            says = "access denied"
        elif incomplete:
            says = "read stopped early"
        elif status in complete:
            says = "read in full"
        else:
            says = "not read (outside the inventory scope)"
        rows.append(
            {
                "experience": e.get("experience"),
                "entity": e.get("entity"),
                "status": status,
                "read": int(e.get("row_count") or 0),
                "source_says": says,
                "lower_bound": bool(incomplete),
                "next_action": (
                    RECOVERY_ACTIONS.get(status, RECOVERY_ACTIONS["failed"])
                    if incomplete or status in RECOVERY_ACTIONS
                    else None
                ),
            }
        )
    return rows


def coverage(
    objects: List[Dict[str, Any]],
    relationships: List[Dict[str, Any]],
    operations: List[Dict[str, Any]],
) -> Dict[str, Any]:
    """Per field: how many asset fields go to Fabric, come later or stay (AC-06.3)."""

    index = glance.CurationIndex(objects, relationships)
    carried: Dict[str, set] = {}
    for op in operations:
        code = glance._CARRIERS.get(op.get("kind"))
        if (
            code
            and op.get("included") is not False
            and op.get("status")
            not in (
                "excluded",
                "deferred",
            )
        ):
            for k in op.get("source_keys") or []:
                carried.setdefault(k, set()).add(code)
    twins = {s for t, srcs in index.twins.items() if t in index.by_key for s in srcs}
    by_field = {
        code: {glance.GO: 0, glance.LATER: 0, glance.KEPT: 0}
        for code, _, _ in glance.CURATION
    }
    assets = {"total": 0, "uncurated": 0}
    for key, obj in index.by_key.items():
        if obj.get("object_type") not in ("asset", "data_asset") or key in twins:
            continue
        assets["total"] += 1
        codes = set(carried.get(key, ()))
        for k in index.twins.get(key, []):
            codes |= carried.get(k, set())
        found = index.outcomes(key, codes)
        if not found:
            assets["uncurated"] += 1
        for code, outcome, _, _ in found:
            by_field[code][outcome] += 1
    rows = [
        {
            "field": code,
            "label": glance.CURATION_LABEL[code],
            "go": by_field[code][glance.GO],
            "later": by_field[code][glance.LATER],
            "kept": by_field[code][glance.KEPT],
            "total": sum(by_field[code].values()),
        }
        for code, _, _ in glance.CURATION
    ]
    totals = {k: sum(r[k] for r in rows) for k in ("go", "later", "kept", "total")}
    return {"assets": assets, "fields": rows, "totals": totals}


def effort(
    operations: List[Dict[str, Any]], needs_decision: int, prerequisites: int
) -> Dict[str, Any]:
    """Transition effort as counts only (AC-91.2): no tiers, schedule or cost."""

    by_kind: Dict[str, int] = {}
    guided = creates = blocked = 0
    for op in operations:
        if op.get("included") is False or op.get("status") in ("excluded", "deferred"):
            continue
        kind = str(op.get("kind"))
        by_kind[kind] = by_kind.get(kind, 0) + 1
        if kind == "guided_landing" or op.get("manual"):
            guided += 1
        if kind in _CREATES:
            creates += 1
        if op.get("status") == "blocked":
            blocked += 1
    return {
        "decisions_needed": int(needs_decision),
        "operations": sum(by_kind.values()),
        "operations_by_kind": dict(sorted(by_kind.items())),
        "guided_work": guided,
        "planned_creates": creates,
        "blocked": blocked,
        "prerequisites": int(prerequisites),
    }


def build(
    snapshot: Optional[Dict[str, Any]],
    extractions: List[Dict[str, Any]],
    objects: List[Dict[str, Any]],
    relationships: List[Dict[str, Any]],
    plan: Optional[Dict[str, Any]],
    needs_decision: int,
    prerequisites: int,
    account: Optional[str],
) -> Dict[str, Any]:
    operations = list((plan or {}).get("operations") or [])
    unread = unread_scopes(extractions)
    return {
        "kind": "assessment",
        "generated_at": contract.utc_now(),
        "purview_account": account,
        "snapshot_id": (snapshot or {}).get("snapshot_id"),
        "snapshot_status": (snapshot or {}).get("status"),
        "snapshot_completed_at": (snapshot or {}).get("completed_at"),
        "plan_revision": (plan or {}).get("revision"),
        "plan_fingerprint": (plan or {}).get("fingerprint"),
        "reads_complete": not unread,
        "unread_scopes": unread,
        "reconciliation": reconciliation(extractions, snapshot),
        "saved_objects": dict((snapshot or {}).get("counts") or {}),
        "coverage": coverage(objects, relationships, operations),
        "effort": effort(operations, needs_decision, prerequisites),
        "permissions_warning": PERMISSIONS_WARNING,
        "statement": NO_TENANT_CLAIM,
        "changes": NO_WRITES,
    }


def to_json(report: Dict[str, Any]) -> str:
    return json.dumps(report, indent=2, sort_keys=True, default=str)


def to_csv(report: Dict[str, Any]) -> str:
    """One table: section, item, metric, value."""

    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(["section", "item", "metric", "value"])
    writer.writerow(["snapshot", "", "snapshot_id", report.get("snapshot_id")])
    for r in report["reconciliation"]:
        item = f"{r['experience']}/{r['entity']}"
        writer.writerow(["reconciliation", item, "status", r["status"]])
        writer.writerow(["reconciliation", item, "read", r["read"]])
        writer.writerow(["reconciliation", item, "source_says", r["source_says"]])
        writer.writerow(["reconciliation", item, "lower_bound", r["lower_bound"]])
    for kind, n in sorted((report.get("saved_objects") or {}).items()):
        writer.writerow(["saved_objects", kind, "count", n])
    for r in report["coverage"]["fields"]:
        for m in ("go", "later", "kept", "total"):
            writer.writerow(["coverage", r["field"], m, r[m]])
    eff = report["effort"]
    for m, v in eff.items():
        if m == "operations_by_kind":
            for kind, n in v.items():
                writer.writerow(["effort", kind, "operations", n])
        else:
            writer.writerow(["effort", "", m, v])
    return out.getvalue()


def to_html(report: Dict[str, Any]) -> str:
    e = html.escape
    parts = [
        "<!doctype html><html><head><meta charset='utf-8'>",
        "<title>Purview to Fabric assessment</title>",
        "<style>body{font-family:Segoe UI,sans-serif;margin:24px;color:#242424}"
        "table{border-collapse:collapse;margin:8px 0}td,th{border:1px solid #d1d1d1;"
        "padding:4px 8px;text-align:left}th{background:#f5f5f5}.num{text-align:right}"
        ".warn{color:#8a3707}</style></head><body>",
        "<h1>Purview to Fabric assessment</h1>",
        f"<p class='warn'>{e(PERMISSIONS_WARNING)}</p><table>",
    ]
    for label, value in (
        ("Purview account", report.get("purview_account")),
        ("Inventory snapshot", report.get("snapshot_id")),
        ("Snapshot status", report.get("snapshot_status")),
        ("Snapshot completed", report.get("snapshot_completed_at")),
        ("Plan revision", report.get("plan_revision")),
        ("Generated", report.get("generated_at")),
    ):
        parts.append(f"<tr><th>{e(label)}</th><td>{e(str(value or ''))}</td></tr>")
    parts.append("</table><h2>Source reconciliation</h2><table>")
    parts.append(
        "<tr><th>Scope</th><th>Status</th><th>Read</th><th>Source says</th>"
        "<th>Next action</th></tr>"
    )
    for r in report["reconciliation"]:
        read = f"{r['read']}+" if r["lower_bound"] else str(r["read"])
        parts.append(
            f"<tr><td>{e(glance_words(r['entity']))}</td><td>{e(str(r['status']))}</td>"
            f"<td class='num'>{e(read)}</td>"
            f"<td>{e(r['source_says'])}</td>"
            f"<td>{e(r['next_action'] or '')}</td></tr>"
        )
    parts.append("</table><h2>Saved objects</h2><table>")
    for kind, n in sorted((report.get("saved_objects") or {}).items()):
        parts.append(
            f"<tr><td>{e(glance_words(kind))}</td><td class='num'>{int(n)}</td></tr>"
        )
    cov = report["coverage"]
    parts.append("</table><h2>Coverage</h2>")
    parts.append(
        f"<p>{int(cov['assets']['total'])} assets, "
        f"{int(cov['assets']['uncurated'])} without curation.</p><table>"
    )
    parts.append(
        "<tr><th>Field</th><th>Goes to Fabric</th><th>Coming later</th>"
        "<th>Kept in Purview</th><th>Total</th></tr>"
    )
    for r in cov["fields"] + [dict(cov["totals"], label="Total")]:
        parts.append(
            f"<tr><td>{e(r['label'])}</td><td class='num'>{int(r['go'])}</td>"
            f"<td class='num'>{int(r['later'])}</td><td class='num'>{int(r['kept'])}</td>"
            f"<td class='num'>{int(r['total'])}</td></tr>"
        )
    eff = report["effort"]
    parts.append("</table><h2>Transition effort</h2><table>")
    for label, key in (
        ("Decisions needed", "decisions_needed"),
        ("Planned operations", "operations"),
        ("Guided (manual) work", "guided_work"),
        ("Planned creates", "planned_creates"),
        ("Blocked operations", "blocked"),
        ("Prerequisites", "prerequisites"),
    ):
        parts.append(
            f"<tr><th>{e(label)}</th><td class='num'>{int(eff[key])}</td></tr>"
        )
    for kind, n in eff["operations_by_kind"].items():
        parts.append(
            f"<tr><td>{e(glance_words(kind))}</td><td class='num'>{int(n)}</td></tr>"
        )
    parts.append("</table>")
    parts.append(f"<p>{e(NO_TENANT_CLAIM)} {e(NO_WRITES)}</p></body></html>")
    return "\n".join(parts)
