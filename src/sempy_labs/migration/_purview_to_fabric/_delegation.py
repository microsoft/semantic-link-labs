"""Delegated work, waves, priorities and retirement readiness (FR-44..FR-48, FR-51..FR-53).

These views organize saved migration work for the people doing it. None of them
grants access: Fabric and the state storage enforce who can read or change
what, and an assignment, a wave or a filtered view never authorizes a write.
"""

import re
from typing import Any, Dict, Iterable, List, Optional

from sempy_labs.migration._purview_to_fabric._redaction import plain_detail
from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._planning import (
    BLOCKED,
    DEFERRED,
    DONE,
    NEEDS_DECISION,
    NOOP,
    PRIORITY_LEVELS,
    READY,
    approval_key,
)

TENANT_SCOPE = "tenant"

VISIBILITY_NOTICE = (
    "This view only filters the shared migration state. It is not access control: "
    "anyone who can read the state storage can read all of its contents, and Fabric "
    "and the storage enforce who can change what."
)

# Customer continuity checks for the retirement-readiness checklist (FR-51).
# ``security`` marks checks about the continuity of security controls.
CONTINUITY_CHECKS = (
    {
        "key": "labels",
        "title": "Sensitivity labels and protection apply to the migrated Fabric items",
        "security": True,
    },
    {
        "key": "access",
        "title": "Access to migrated data is governed in Fabric (Purview data access policies are not migrated)",
        "security": True,
    },
    {
        "key": "dlp",
        "title": "Data loss prevention and classification coverage needed for migrated data is in place",
        "security": True,
    },
    {
        "key": "audit",
        "title": "Audit and monitoring needed after retirement is available",
        "security": True,
    },
    {
        "key": "business_context",
        "title": "Preserved/deferred business metadata (glossary, CDEs, data products) is exported and owned",
        "security": False,
    },
    {
        "key": "consumers",
        "title": "Consumers of Purview (APIs, reports, integrations) have been identified by the customer",
        "security": False,
    },
)
CONTINUITY_STATUSES = (
    "confirmed",
    "not_confirmed",
    "unverified",
    "unavailable",
    "not_applicable",
)
# Verify's sign-off gate passes when every check has one of these.
CONTINUITY_SETTLED = ("confirmed", "not_applicable")
UNKNOWN = "unknown"
CONFLICT = "conflict"


def continuity_subject(key: str) -> str:
    return f"continuity|{key}"


def op_scope(op: Dict[str, Any]) -> str:
    """The workspace an operation changes, or ``"tenant"`` for tenant-level work."""

    destination = op.get("destination") or {}
    workspace = destination.get("workspace_id")
    return str(workspace) if isinstance(workspace, str) and workspace else TENANT_SCOPE


def assignment_of(op: Dict[str, Any]) -> Dict[str, Any]:
    """The assignee label, scope and, when known, the assignee's identity.

    ``principal`` is ``{"tenant_id", "object_id", "type", "name", "upn"}``: recorded
    with the assignment when the assignee was picked from the people list, or bound
    later when a name-only assignee connected (``op["assignee_binding"]``). The label
    is for display only; matching uses the identity whenever there is one.
    """

    value = op.get("assignment")
    if isinstance(value, dict):
        principal = value.get("principal")
        if not (isinstance(principal, dict) and principal.get("object_id")):
            principal = op.get("assignee_binding")
        return {
            "actor": value.get("actor"),
            "scope": value.get("scope"),
            "principal": principal or None,
        }
    if isinstance(value, str) and value:
        return {
            "actor": value,
            "scope": None,
            "principal": op.get("assignee_binding") or None,
        }
    return {"actor": None, "scope": None, "principal": None}


def friendly_upn(upn: Optional[str]) -> Optional[str]:
    """A guest's home address instead of its ``#EXT#`` user principal name."""

    if not upn or "#EXT#" not in upn:
        return upn
    local = upn.split("#EXT#", 1)[0]
    head, sep, domain = local.rpartition("_")
    return f"{head}@{domain}" if sep and head else upn


def is_person(principal: Dict[str, Any]) -> bool:
    """A user or a group, who can be asked to decide or run work; not a service
    principal or managed identity (an Azure SQL server's identity holds a workspace
    role so it can replicate, but it is nobody to hand work to)."""

    return str(principal.get("type") or "User") in ("User", "Group")


def principal_label(principal: Dict[str, Any]) -> str:
    """Display text of an assignee: its name and user principal name (or kind)."""

    name = principal.get("name") or ""
    upn = friendly_upn(principal.get("upn"))
    kind = principal.get("type") or "User"
    detail = (
        upn
        if kind == "User"
        else {"Group": "group", "ServicePrincipal": "service principal"}.get(
            kind, str(kind)
        )
    )
    if name and detail and name.casefold() != str(detail).casefold():
        return f"{name} ({detail})"
    return name or str(upn or principal.get("object_id") or "")


def person_text(principal: Dict[str, Any]) -> str:
    """How a person is shown and picked: their name, then their user principal name
    (``"Ren Tanaka · ren@contoso.com"``), or what kind of principal it is."""

    name = principal.get("name") or ""
    upn = friendly_upn(principal.get("upn"))
    kind = principal.get("type") or "User"
    detail = (
        upn
        if kind == "User"
        else {"Group": "group", "ServicePrincipal": "service principal"}.get(
            kind, str(kind)
        )
    )
    if name and detail and name.casefold() != str(detail).casefold():
        return f"{name} \u00b7 {detail}"
    return name or str(upn or principal.get("object_id") or "")


def principal_key(principal: Optional[Dict[str, Any]]) -> Optional[str]:
    if not principal or not principal.get("object_id"):
        return None
    tenant = contract.identity_key(principal.get("tenant_id")) or ""
    return f"{tenant}/{str(principal['object_id']).lower()}"


def assignee_key(assignment: Dict[str, Any]) -> Optional[str]:
    """A stable key of the assignee: its identity, else its name (case-insensitive)."""

    key = principal_key(assignment.get("principal"))
    if key:
        return f"id:{key}"
    return (
        f"name:{str(assignment['actor']).casefold()}"
        if assignment.get("actor")
        else None
    )


def same_identity(
    principal: Optional[Dict[str, Any]], identity: Optional[Dict[str, Any]]
) -> bool:
    """The same Entra object: equal object IDs, and equal tenants when both are known."""

    if not principal or not identity:
        return False
    oid, other = principal.get("object_id"), identity.get("object_id")
    if not oid or not other or str(oid).lower() != str(other).lower():
        return False
    tid, other_tid = principal.get("tenant_id"), identity.get("tenant_id")
    return not (tid and other_tid and not contract.same_identity_key(tid, other_tid))


def assigned_to(op: Dict[str, Any], identity: Dict[str, Any]) -> bool:
    """Whether an operation is assigned to this person (by identity, else by name).

    A group assignee never counts as "me": group membership is not resolved, so the
    tool cannot tell who belongs to it.
    """

    assignment = assignment_of(op)
    return assignment_matches(assignment, identity)


_UPN = re.compile(r"[^\s\u00b7()<>,;\"']+@[^\s\u00b7()<>,;\"']+\.[^\s\u00b7()<>,;\"']+")


def upn_in(text: Optional[str]) -> Optional[str]:
    """The user principal name (or email) in an assignee's text, if it has one: the
    whole text, or the address in a picked person's ``"Name \u00b7 upn"`` label."""

    found = _UPN.findall(str(text or ""))
    return found[-1] if found else None


def _sign_in_names(identity: Dict[str, Any]) -> set:
    names = set()
    for value in (identity.get("name"), identity.get("upn")):
        if value and "@" in str(value):
            names.add(str(value).casefold())
            names.add(str(friendly_upn(str(value))).casefold())
    return names


def assignment_matches(assignment: Dict[str, Any], identity: Dict[str, Any]) -> bool:
    """See :func:`assigned_to`; ``assignment`` as returned by :func:`assignment_of`.

    A picked person is matched by tenant and object ID; one without an object ID by
    user principal name. A typed assignee is matched by the user principal name in
    its text, or by the exact sign-in name; never by a display name alone.
    """

    principal = assignment["principal"]
    if principal and (principal.get("type") or "User") == "Group":
        return False
    if principal and principal.get("object_id"):
        return same_identity(principal, identity)
    mine = _sign_in_names(identity)
    upn = upn_in((principal or {}).get("upn")) or upn_in(assignment["actor"])
    if upn:
        return bool(mine) and (
            upn.casefold() in mine or str(friendly_upn(upn)).casefold() in mine
        )
    return _same(assignment["actor"], identity.get("name"))


def _same(a: Optional[str], b: Optional[str]) -> bool:
    return bool(a) and bool(b) and str(a).lower() == str(b).lower()


def selected(
    op: Dict[str, Any],
    actor: Optional[Any] = None,
    scope: Optional[str] = None,
    wave: Optional[str] = None,
) -> bool:
    """Whether an operation belongs to the selected actor, scope and wave.

    ``actor`` is a name or user principal name, an object ID, or an identity
    ``{"tenant_id", "object_id", "name"}`` (the current actor, matched by identity).
    """

    assignment = assignment_of(op)
    if isinstance(actor, dict):
        if not assigned_to(op, actor):
            return False
    elif actor is not None:
        principal = assignment["principal"] or {}
        if not any(
            _same(value, actor)
            for value in (
                assignment["actor"],
                principal.get("upn"),
                principal.get("name"),
                principal.get("object_id"),
            )
        ):
            return False
    if scope is not None and not (
        _same(op_scope(op), scope) or _same(assignment["scope"], scope)
    ):
        return False
    if wave is not None and op.get("wave") != wave:
        return False
    return True


def _task_summary(task: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if not task:
        return None
    last = (task.get("outcomes") or [{}])[-1]
    return {
        "status": task.get("status"),
        "detail": plain_detail(last.get("detail")),
        "actor": last.get("actor"),
        "at": last.get("at"),
    }


def work_row(op: Dict[str, Any], tasks: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    assignment = assignment_of(op)
    return {
        "op_id": op["op_id"],
        "title": op["title"],
        "kind": op["kind"],
        "phase": op.get("phase"),
        "scope": op_scope(op),
        "destination": op.get("destination_label"),
        "assigned_actor": assignment["actor"],
        "assigned_principal": assignment["principal"],
        "assigned_scope": assignment["scope"],
        "unassigned": not (assignment["actor"] or assignment["scope"]),
        "wave": op.get("wave"),
        "priority": (op.get("priority") or {}).get("level") or UNKNOWN,
        "priority_detail": op.get("priority"),
        "status": op["status"],
        "included": op["included"],
        "blockers": list(op.get("blockers") or []),
        "requires": op.get("requires"),
        "permission": op.get("permission"),
        "depends_on": list(op.get("depends_on") or []),
        "outcome": _task_summary(tasks.get(op["op_id"])),
        "assignment_history": list(op.get("assignment_history") or []),
    }


def work_view(
    plan: Dict[str, Any],
    actor: Optional[Any] = None,
    scope: Optional[str] = None,
    wave: Optional[str] = None,
    source_freshness: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """The selected work with its dependencies, prior outcomes and blockers (FR-45)."""

    tasks = plan.get("tasks") or {}
    by_id = {op["op_id"]: op for op in plan["operations"]}
    chosen = [op for op in plan["operations"] if selected(op, actor, scope, wave)]
    ids = {op["op_id"] for op in chosen}
    dependencies = {}
    for op in chosen:
        for dep_id in op.get("depends_on") or []:
            if dep_id in ids or dep_id in dependencies:
                continue
            dep = by_id.get(dep_id)
            if dep is None:
                continue
            row = work_row(dep, tasks)
            row["needed_by"] = []
            dependencies[dep_id] = row
        for dep_id in op.get("depends_on") or []:
            if dep_id in dependencies:
                dependencies[dep_id]["needed_by"].append(op["op_id"])
    rows = [work_row(op, tasks) for op in chosen]
    unassigned = [
        op["op_id"]
        for op in plan["operations"]
        if not (assignment_of(op)["actor"] or assignment_of(op)["scope"])
    ]
    counts: Dict[str, int] = {}
    for row in rows:
        counts[row["status"]] = counts.get(row["status"], 0) + 1
    return {
        "filter": {"actor": actor, "scope": scope, "wave": wave},
        "operations": rows,
        "dependencies": list(dependencies.values()),
        "counts": counts,
        "completed": sum(1 for row in rows if row["status"] in (DONE, NOOP)),
        "unassigned": unassigned,
        "source_freshness": source_freshness,
        "notice": VISIBILITY_NOTICE,
    }


def _wave_status(rows: List[Dict[str, Any]]) -> str:
    statuses = {row["status"] for row in rows}
    if rows and statuses <= {DONE, NOOP}:
        return "complete"
    if any((row.get("outcome") or {}).get("status") for row in rows):
        return "in progress"
    if statuses & {BLOCKED, NEEDS_DECISION}:
        return "blocked"
    return "not started"


def wave_summaries(
    plan: Dict[str, Any], approved_now: Dict[str, str]
) -> List[Dict[str, Any]]:
    """Each wave's identity, operations, priority, prerequisites and status (AC-53.1)."""

    tasks = plan.get("tasks") or {}
    by_id = {op["op_id"]: op for op in plan["operations"]}
    names = sorted({op.get("wave") for op in plan["operations"] if op.get("wave")})
    rank = {level: i for i, level in enumerate(PRIORITY_LEVELS)}
    result = []
    for name in names + [None]:
        ops = [op for op in plan["operations"] if op.get("wave") == name]
        if not ops:
            continue
        rows = [work_row(op, tasks) for op in ops]
        levels = [row["priority"] for row in rows if row["priority"] in rank]
        external: List[Dict[str, Any]] = []
        for op in ops:
            for dep_id in op.get("depends_on") or []:
                dep = by_id.get(dep_id)
                if (
                    dep is None
                    or dep.get("wave") == name
                    or any(e["op_id"] == dep_id for e in external)
                ):
                    continue
                external.append(
                    {
                        "op_id": dep_id,
                        "title": dep["title"],
                        "wave": dep.get("wave"),
                        "status": dep["status"],
                        "done": dep["status"] in (DONE, NOOP),
                        "needed_by": op["op_id"],
                    }
                )
        ready = [op["op_id"] for op in ops if op["status"] == READY and op["included"]]
        result.append(
            {
                "wave": name,
                "label": name or "No wave",
                "operations": [op["op_id"] for op in ops],
                "count": len(ops),
                "priority": (
                    min(levels, key=lambda level: rank[level]) if levels else UNKNOWN
                ),
                "status": _wave_status(rows),
                "ready": len(ready),
                "approved_now": sum(
                    1 for op in ops if approved_now.get(op["op_id"]) == approval_key(op)
                ),
                "done": sum(1 for row in rows if row["status"] in (DONE, NOOP)),
                "blocked": sum(
                    1 for row in rows if row["status"] in (BLOCKED, NEEDS_DECISION)
                ),
                "deferred": sum(1 for row in rows if row["status"] == DEFERRED),
                "external_prerequisites": external,
            }
        )
    return result


# ---------------------------------------------------------------------------
# FR-51 Retirement readiness
# ---------------------------------------------------------------------------
def continuity_status(record: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    if record is None:
        return {
            "status": UNKNOWN,
            "evidence": None,
            "source": None,
            "by": None,
            "at": None,
        }
    value = (record.get("destination") or {}).get("value") or {}
    status = value.get("status") if isinstance(value, dict) else None
    return {
        "status": status if status in CONTINUITY_STATUSES else UNKNOWN,
        "evidence": value.get("evidence") if isinstance(value, dict) else None,
        "source": value.get("source") if isinstance(value, dict) else None,
        "by": (record.get("provenance") or {}).get("actor"),
        "at": (record.get("provenance") or {}).get("decided_at"),
    }


def retirement_readiness(
    plan: Optional[Dict[str, Any]],
    coverage: Optional[Dict[str, Any]],
    continuity: Dict[str, Optional[Dict[str, Any]]],
    landing: Iterable[Dict[str, Any]],
    source_freshness: Optional[Dict[str, Any]],
    critical_assets: Iterable[str] = (),
    continuity_conflicts: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Known outcomes and outstanding customer checks; never a retirement verdict."""

    coverage = coverage or {}
    visibility = coverage.get("visibility") or {}
    operations = (plan or {}).get("operations") or []
    tasks = (plan or {}).get("tasks") or {}
    critical_keys = set(critical_assets) | {
        key
        for op in operations
        if (op.get("priority") or {}).get("level") == "critical"
        for key in op.get("source_keys") or []
    }
    gaps = []
    for source in coverage.get("by_source") or []:
        if source.get("disposition") != contract.GAP:
            continue
        keys = {
            a.get("object_key")
            for a in coverage.get("assets") or []
            if a.get("source") == source.get("source")
        }
        gaps.append(
            {
                "source": source.get("source"),
                "assets": source.get("assets"),
                "critical": source in (coverage.get("critical_gaps") or [])
                or bool(keys & critical_keys),
                "note": source.get("behavior"),
            }
        )
    preserved = [
        {
            "capability": cap.get("capability"),
            "count": cap.get("count"),
            "dispositions": cap.get("dispositions"),
        }
        for cap in coverage.get("by_capability") or []
        if set(cap.get("dispositions") or {}) & {contract.PRESERVE, contract.GAP}
    ]
    outstanding = []
    for op in operations:
        if op["status"] in (DONE, NOOP) or not op["included"]:
            continue
        row = work_row(op, tasks)
        outstanding.append(row)
    by_assignee: Dict[str, int] = {}
    for row in outstanding:
        who = row["assigned_actor"] or row["assigned_scope"] or "Unassigned"
        by_assignee[who] = by_assignee.get(who, 0) + 1
    uncertain = [
        {"task_id": t["task_id"], "title": t.get("title"), "status": t.get("status")}
        for t in tasks.values()
        if t.get("status") in (contract.UNCERTAIN, contract.FAILED, contract.PENDING)
    ]
    landing_rows = [
        {
            "title": row.get("title") or row.get("name"),
            "state": row.get("state"),
            "detail": row.get("detail"),
        }
        for row in landing
        if row.get("state") != "ready"
    ]
    checks = []
    for check in CONTINUITY_CHECKS:
        entry = dict(check)
        entry.update(continuity_status(continuity.get(check["key"])))
        group = (continuity_conflicts or {}).get(check["key"])
        if group:
            # Different evidence recorded from the same earlier state: neither wins.
            entry["status"] = CONFLICT
            entry["evidence"] = "; ".join(
                f"{(r.get('provenance') or {}).get('actor')}: "
                f"{((r.get('destination') or {}).get('value') or {}).get('status')}"
                for r in group
            )
        checks.append(entry)
    return {
        "generated_at": contract.utc_now(),
        "source": {
            "complete": bool(visibility.get("complete")),
            "statement": visibility.get("statement"),
            "incomplete_scopes": list(visibility.get("incomplete_scopes") or []),
            "freshness": source_freshness,
        },
        "gaps": gaps,
        "preserved": preserved,
        "outstanding": outstanding,
        "outstanding_by_assignee": by_assignee,
        "unsettled_tasks": uncertain,
        "landing_not_ready": landing_rows,
        "continuity": checks,
        "all_known_tasks_complete": not outstanding and not uncertain,
        "statement": (
            "This checklist lists known migration outcomes and outstanding customer checks. "
            "It does not assess tenant-wide completeness, the continuity of security "
            "controls, external API consumers, reports or integrations, and it is not "
            "approval to retire Purview. Generating it changed nothing in Purview."
        ),
    }


def _cell(value: Any) -> str:
    return str("" if value is None else value).replace("|", "&#124;").replace("\n", " ")


def readiness_markdown(readiness: Dict[str, Any], account: str) -> str:
    """The retirement-readiness checklist as an exportable Markdown document."""

    lines = [
        f"# Purview retirement readiness checklist - {account}",
        "",
        f"Generated {readiness['generated_at']}.",
        "",
        f"> {readiness['statement']}",
        "",
        "## Source visibility and export",
        "",
        f"- Inventory complete: {'yes' if readiness['source']['complete'] else 'no'}",
    ]
    if readiness["source"].get("statement"):
        lines.append(f"- {readiness['source']['statement']}")
    freshness = readiness["source"].get("freshness") or {}
    if freshness:
        lines.append(
            f"- Saved inventory from {freshness.get('inventoried_at') or 'unknown'}; "
            + (
                "source access verified in this session."
                if freshness.get("verified")
                else "source freshness unverified in this session."
            )
        )
    for scope in readiness["source"]["incomplete_scopes"]:
        lines.append(
            f"- Incomplete: {_cell(scope.get('experience'))} / {_cell(scope.get('entity'))} "
            f"({_cell(scope.get('status'))})"
        )
    lines += ["", "## Gaps", ""]
    if readiness["gaps"]:
        lines += ["| Source | Assets | Critical | Note |", "|---|---|---|---|"]
        for gap in readiness["gaps"]:
            lines.append(
                f"| {_cell(gap['source'])} | {_cell(gap['assets'])} | "
                f"{'yes' if gap['critical'] else 'no'} | {_cell(gap['note'])} |"
            )
    else:
        lines.append("No source without a validated Fabric landing path was found.")
    lines += ["", "## Preserved or deferred metadata", ""]
    for cap in readiness["preserved"]:
        lines.append(f"- {_cell(cap['capability'])}: {_cell(cap['count'])}")
    if not readiness["preserved"]:
        lines.append("None recorded.")
    lines += ["", "## Outstanding migration work", ""]
    if readiness["outstanding"]:
        lines += [
            "| Operation | Status | Assigned | Wave | Priority |",
            "|---|---|---|---|---|",
        ]
        for row in readiness["outstanding"]:
            lines.append(
                f"| {_cell(row['title'])} | {_cell(row['status'])} | "
                f"{_cell(row['assigned_actor'] or row['assigned_scope'] or 'Unassigned')} | "
                f"{_cell(row['wave'] or '-')} | {_cell(row['priority'])} |"
            )
    else:
        lines.append("No outstanding planned operations.")
    for task in readiness["unsettled_tasks"]:
        lines.append(f"- Not settled: {_cell(task['title'])} ({_cell(task['status'])})")
    for row in readiness["landing_not_ready"]:
        lines.append(
            f"- Landing not ready: {_cell(row['title'])} ({_cell(row['state'])})"
        )
    lines += [
        "",
        "## Customer continuity checks",
        "",
        "| Check | Security | Status | Evidence | Source |",
        "|---|---|---|---|---|",
    ]
    for check in readiness["continuity"]:
        lines.append(
            f"| {_cell(check['title'])} | {'yes' if check['security'] else 'no'} | "
            f"{_cell(check['status'])} | {_cell(check['evidence'])} | {_cell(check['source'])} |"
        )
    return "\n".join(lines) + "\n"
