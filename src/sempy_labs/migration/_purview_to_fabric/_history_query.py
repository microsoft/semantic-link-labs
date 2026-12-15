"""History (UX v3): one activity log, filtered and paged on the notebook side.

Every recorded event and every change outcome becomes one row with a type, an
outcome and the run it belongs to. The browser asks for one page of the rows that
match its filter, so a log of 10k+ events never travels whole.
"""

import bisect
import csv
import datetime as dt
import io
from typing import Any, Dict, Iterable, List, Optional, Tuple

from sempy_labs.migration._purview_to_fabric import _contract as contract

TYPES = (
    ("runs", "Runs"),
    ("applied", "Changes applied"),
    ("undo", "Undo"),
    ("policy", "Policy saves"),
    ("decisions", "Decisions"),
    ("requests", "Requests"),
    ("connections", "Fabric connections"),
    ("reads", "Reads and reassess"),
    ("other", "Other"),
)
OUTCOMES = ("applied", "failed", "undone")
WHEN = {"today": 0, "7d": 7, "30d": 30}
CSV_COLUMNS = ("When", "Type", "What", "Detail", "Who", "Outcome")

_KIND_TYPE = {
    "execution": "runs",
    "execution_cancelled": "runs",
    "undo_execution": "undo",
    "undo_planned": "undo",
    "policy_saved": "policy",
    "policy_cleared": "policy",
    "policy_approved": "policy",
    "rule_applied": "policy",
    "plan_revised": "decisions",
    "plan_approved": "decisions",
    "changes_recorded": "decisions",
    "suggestions_accepted": "decisions",
    "suggestions_rejected": "decisions",
    "proposal_recorded": "decisions",
    "proposal_withdrawn": "decisions",
    "assignee_bound": "decisions",
    "review_requested": "requests",
    "decision_delegated": "requests",
    "delegation_answered": "requests",
    "connection_created": "connections",
    "connection_deleted": "connections",
    "connected": "reads",
    "inventory_completed": "reads",
    "inventory_partial": "reads",
    "inventory_resumed": "reads",
    "reassessed": "reads",
    "landing_readiness": "reads",
    "preflight": "reads",
    "closeout_generated": "reads",
    "closeout_kept_accepted": "reads",
}
_TITLES = {
    "execution": "Run",
    "execution_cancelled": "Run cancelled",
    "undo_execution": "Undo run",
    "undo_planned": "Undo planned",
    "policy_saved": "Policy saved",
    "policy_cleared": "Policy removed",
    "policy_approved": "Approved by policy",
    "rule_applied": "Rule applied",
    "plan_revised": "Plan revised",
    "plan_approved": "Changes approved",
    "changes_recorded": "Decisions recorded",
    "suggestions_accepted": "Suggestions accepted",
    "suggestions_rejected": "Suggestions rejected",
    "proposal_recorded": "Suggestions proposed",
    "proposal_withdrawn": "Suggestions withdrawn",
    "assignee_bound": "Assignee confirmed",
    "review_requested": "Review requested",
    "decision_delegated": "Decision asked of someone",
    "delegation_answered": "Request answered",
    "connection_created": "Connection created",
    "connection_deleted": "Connection deleted",
    "connected": "Connected to Purview",
    "inventory_completed": "Purview read",
    "inventory_partial": "Purview read (partial)",
    "inventory_resumed": "Purview read resumed",
    "reassessed": "Reassessed",
    "landing_readiness": "Landing readiness checked",
    "preflight": "Permissions checked",
    "closeout_generated": "Closeout generated",
    "closeout_kept_accepted": "Kept fields accepted",
}
_FAILED = ("failed", "blocked", "uncertain")


def event_type(kind: str) -> str:
    """The Activity filter type of an event kind."""

    if kind in _KIND_TYPE:
        return _KIND_TYPE[kind]
    for prefix, kind_type in (
        ("policy_", "policy"),
        ("connection_", "connections"),
        ("inventory_", "reads"),
        ("handoff_", "requests"),
        ("plan_", "decisions"),
    ):
        if kind.startswith(prefix):
            return kind_type
    return "other"


def _title(kind: str) -> str:
    return _TITLES.get(kind) or (kind or "Activity").replace("_", " ").capitalize()


def _count(value: Any) -> int:
    return len(value) if isinstance(value, list) else int(value or 0)


def _detail(kind: str, props: Dict[str, Any]) -> str:
    if props.get("summary"):
        return str(props["summary"])
    if kind in ("execution", "undo_execution", "execution_cancelled"):
        parts = [
            f"{_count(props.get(k)):,} {k}"
            for k in ("applied", "failed", "blocked", "skipped")
            if _count(props.get(k))
        ]
        return ", ".join(parts) or "Nothing ran."
    if "operations" in props:
        return f"{_count(props['operations']):,} change(s)"
    if "changes" in props:
        return f"{_count(props['changes']):,} change(s)"
    if kind.startswith("inventory_") and isinstance(props.get("counts"), dict):
        return f"{sum(int(v or 0) for v in props['counts'].values()):,} object(s) read"
    if props.get("subject"):
        return str(props["subject"])
    return ""


def activity_events(
    state: contract.MigrationState,
    actor_label: Any = None,
    undoable: Iterable[str] = (),
) -> List[Dict[str, Any]]:
    """Every event and change outcome as one Activity row, newest first.

    A change outcome belongs to the run its actor finished next, so a run can be
    shown collapsed with its changes inside it.
    """

    name = actor_label or (lambda e: e.get("actor"))
    undoable = set(undoable)
    rows: List[Dict[str, Any]] = []
    runs: Dict[str, List[Tuple[str, str]]] = {}
    for e in state.records("events"):
        kind = e.get("kind") or ""
        props = e.get("properties") or {}
        row = {
            "id": e.get("record_id") or e.get("event_id") or f"e{len(rows)}",
            "at": e.get("at") or "",
            "kind": kind,
            "type": event_type(kind),
            "title": _title(kind),
            "detail": _detail(kind, props),
            "actor": name(e) or "",
            "outcome": None,
        }
        if kind in ("execution", "undo_execution"):
            failed = sum(_count(props.get(k)) for k in _FAILED)
            row["outcome"] = (
                "failed"
                if failed
                else (
                    ("undone" if kind == "undo_execution" else "applied")
                    if _count(props.get("applied"))
                    else None
                )
            )
            row["run"] = row["id"]
            row["children"] = 0
            runs.setdefault(row["actor"], []).append((row["at"], row["id"]))
        rows.append(row)
    for decision in state.records("decisions"):
        if decision.get("choice") != "policy":
            continue
        provenance = decision.get("provenance") or {}
        value = (decision.get("destination") or {}).get("value")
        ref = (value or {}).get("profile") or {}
        rows.append(
            {
                "id": f"policy:{decision.get('record_id') or len(rows)}",
                "at": provenance.get("decided_at") or "",
                "kind": "policy_saved" if value else "policy_cleared",
                "type": "policy",
                "title": "Policy saved" if value else "Policy removed",
                "detail": (
                    f"{ref.get('name') or ref.get('id') or 'Your rules'} "
                    f"{ref.get('version') or ''}".strip() + ". Nothing applied."
                    if value
                    else "Stopped using policy rules; nothing applied."
                ),
                "actor": provenance.get("actor") or "",
                "outcome": None,
            }
        )
    for actor in runs:
        runs[actor].sort()
    by_run: Dict[str, Dict[str, int]] = {}
    for task in state.records("tasks"):
        undo = bool(task.get("reverses"))
        for i, outcome in enumerate(task.get("outcomes") or []):
            if outcome.get("detail") == "Dispatching.":
                continue
            status = outcome.get("status") or ""
            at = outcome.get("at") or ""
            actor = outcome.get("actor") or ""
            # The run this change ran in: its actor's first run that ended after it.
            finished = runs.get(actor) or []
            j = bisect.bisect_left(finished, (at, ""))
            run = finished[j][1] if j < len(finished) else None
            mapped = (
                "undone"
                if status == "reversed"
                else (
                    "failed"
                    if status in _FAILED
                    else (
                        ("undone" if undo else "applied")
                        if status == contract.APPLIED
                        else None
                    )
                )
            )
            rows.append(
                {
                    "id": f"{task['task_id']}:{i}",
                    "at": at,
                    "kind": "change",
                    "type": "undo" if undo else "applied",
                    "title": task.get("title") or task.get("operation") or "A change",
                    "detail": str(outcome.get("detail") or ""),
                    "actor": actor,
                    "outcome": mapped,
                    "status": status,
                    "task_id": task["task_id"],
                    "undoable": status == contract.APPLIED
                    and task["task_id"] in undoable
                    and task.get("status") == contract.APPLIED,
                    "in_run": run,
                }
            )
            if run:
                tally = by_run.setdefault(run, {})
                key = mapped or "other"
                tally[key] = tally.get(key, 0) + 1
    for row in rows:
        if row.get("run"):
            tally = by_run.get(row["id"]) or {}
            row["children"] = sum(tally.values())
            row["tally"] = tally
    rows.sort(key=lambda r: r["at"], reverse=True)
    return rows


def _since(when: str, now: dt.datetime) -> Optional[str]:
    if when not in WHEN:
        return None
    start = now.replace(hour=0, minute=0, second=0, microsecond=0) - dt.timedelta(
        days=WHEN[when]
    )
    return start.strftime("%Y-%m-%dT%H:%M:%S")


def _types(params: Dict[str, Any]) -> List[str]:
    raw = params.get("types") or ""
    if isinstance(raw, (list, tuple)):
        return [t for t in raw if t]
    return [t for t in str(raw).split(",") if t]


def _match(
    row: Dict[str, Any], params: Dict[str, Any], now: dt.datetime, skip: str = ""
) -> bool:
    query = str(params.get("query") or "").strip().casefold()
    if query and not any(
        query in str(row.get(f) or "").casefold() for f in ("title", "detail", "actor")
    ):
        return False
    if skip != "who" and params.get("who") and row.get("actor") != params["who"]:
        return False
    if skip != "outcome" and params.get("outcome"):
        if row.get("outcome") != params["outcome"]:
            return False
    when = params.get("when") or "all"
    at = str(row.get("at") or "")
    since = _since(when, now)
    if since and at < since:
        return False
    if when == "custom":
        if params.get("since") and at[:10] < str(params["since"]):
            return False
        if params.get("until") and at[:10] > str(params["until"]):
            return False
    if skip != "type":
        types = _types(params)
        if types and row.get("type") not in types:
            return False
    return True


def flat(params: Dict[str, Any]) -> bool:
    """Show changes on their own (not inside their run) when the filter is about them."""

    types = _types(params)
    return bool(
        str(params.get("query") or "").strip()
        or params.get("outcome")
        or (types and not ({"runs", "undo"} & set(types)))
    )


def query_activity(
    rows: List[Dict[str, Any]],
    params: Dict[str, Any],
    now: Optional[dt.datetime] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """The rows matching ``params`` in display order, and the filter's facets.

    ``params``: ``query``, ``types`` (comma separated), ``who``, ``when`` (today, 7d,
    30d, all or custom with ``since`` and ``until`` dates), ``outcome`` and
    ``expand`` (comma separated run ids shown open). Facet counts ignore their own
    filter, so a chip always says how many it would show.
    """

    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    expand = set(str(params.get("expand") or "").split(",")) - {""}
    show_flat = flat(params)
    out: List[Dict[str, Any]] = []
    counts: Dict[str, int] = {}
    who: Dict[str, int] = {}
    outcomes: Dict[str, int] = {}
    for row in rows:
        if _match(row, params, now, skip="type"):
            counts[row["type"]] = counts.get(row["type"], 0) + 1
        if _match(row, params, now, skip="who") and row.get("actor"):
            who[row["actor"]] = who.get(row["actor"], 0) + 1
        if _match(row, params, now, skip="outcome") and row.get("outcome"):
            outcomes[row["outcome"]] = outcomes.get(row["outcome"], 0) + 1
        if not _match(row, params, now):
            continue
        run = row.get("in_run")
        if run and not show_flat:
            if run not in expand:
                continue
            row = dict(row, child=True)
        out.append(row)
    facets = {
        "counts": counts,
        "who": sorted(who.items(), key=lambda x: (-x[1], x[0]))[:30],
        "outcomes": outcomes,
        "flat": show_flat,
    }
    return out, facets


def matching(
    rows: Iterable[Dict[str, Any]],
    params: Dict[str, Any],
    now: Optional[dt.datetime] = None,
) -> List[Dict[str, Any]]:
    """Every row matching the filter, changes included (what Export CSV writes)."""

    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    return [r for r in rows if _match(r, params, now)]


def to_csv(rows: Iterable[Dict[str, Any]]) -> str:
    """The Activity rows as CSV (no values, keys or secrets: what the list shows)."""

    labels = dict(TYPES)
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow(CSV_COLUMNS)
    for r in rows:
        writer.writerow(
            [
                r.get("at") or "",
                labels.get(r.get("type"), r.get("type")),
                r.get("title") or "",
                r.get("detail") or "",
                r.get("actor") or "",
                r.get("outcome") or "",
            ]
        )
    return buffer.getvalue()


def filter_changes(
    rows: Iterable[Dict[str, Any]],
    params: Dict[str, Any],
    now: Optional[dt.datetime] = None,
) -> List[Dict[str, Any]]:
    """Applied changes (the undo workbench) with the Activity filters."""

    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    out = []
    for r in rows:
        status = r.get("status")
        outcome = (
            "undone"
            if status == "reversed"
            else "failed" if status in _FAILED else "applied"
        )
        if not _match(dict(r, outcome=outcome, type=""), params, now, skip="type"):
            continue
        out.append(r)
    return out
