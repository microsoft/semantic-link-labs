"""Group rules with exceptions, and saved views, kept as decisions in the migration state.

A rule records one decision for every operation that matches its criteria, for
example "every shortcut from storage account contosolanding uses connection
X" or "never overwrite existing Fabric descriptions". Applying a rule records
ordinary decisions (with the rule in their provenance), so they are reviewed,
approved and reversed like any other. An operation with its own decision on the
same aspect is an exception and keeps it; operations that start matching later
(after a new inventory) are reported as pending until a person applies the rule
again. The preview shows exactly how many operations a rule changes, and
applying is refused if that number changed in between.

Saved views are named Decide filters, shared through the migration state.
"""

from typing import Any, Dict, List, Optional, Tuple

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric import _queues as queues
from sempy_labs.migration._purview_to_fabric._proposals import (
    _Invalid,
    _decisions_of,
    _save,
    normalize_change,
)

RULE_ASPECT = "rule"
VIEW_ASPECT = "view"
CRITERIA = (
    "kind",
    "reason",
    "source",
    "account",
    "workspace",
    "disposition",
    "status",
    "query",
)
ACTION_INTENTS = ("choice", "input", "include", "review", "wave", "priority", "value")


def _clean(value: Any, what: str, limit: int = 200) -> str:
    if not isinstance(value, str) or not value.strip():
        raise _Invalid(f"{what} must be non-empty text.")
    return value.strip()[:limit]


def normalize_rule(rule: Any) -> Dict[str, Any]:
    """Check a rule's shape: ``{"name", "criteria": {...}, "action": {"intent",
    "aspect", "value"}}``. Raises ``_Invalid``."""

    if not isinstance(rule, dict):
        raise _Invalid("A rule is {'name', 'criteria', 'action'}.")
    criteria = rule.get("criteria") or {}
    if not isinstance(criteria, dict) or not criteria:
        raise _Invalid(
            "A rule needs criteria, e.g. {'kind': 'create_shortcut', 'account': '...'}."
        )
    unknown = set(criteria) - set(CRITERIA)
    if unknown:
        raise _Invalid(
            f"Unknown rule criteria: {', '.join(sorted(unknown))}; use {', '.join(CRITERIA)}."
        )
    action = rule.get("action") or {}
    if not isinstance(action, dict) or action.get("intent") not in ACTION_INTENTS:
        raise _Invalid(f"A rule's action intent is one of {', '.join(ACTION_INTENTS)}.")
    return {
        "id": str(rule.get("id") or contract.new_id()),
        "name": _clean(rule.get("name"), "The rule name", 120),
        "criteria": {k: str(v) for k, v in criteria.items() if v not in (None, "")},
        "action": {
            k: action.get(k) for k in ("intent", "aspect", "value") if k in action
        },
    }


def _person_record(ctx: Any, subject: str, aspect: str) -> Optional[Dict[str, Any]]:
    """The person's own decision; a policy rule's derived decision is not an exception
    to a manual rule (the person's rules come before the profile's, AC-92.4)."""

    record = ctx.decisions.record(subject, aspect)
    return None if (record or {}).get("virtual") else record


def criteria_match(row: Dict[str, Any], criteria: Dict[str, str]) -> bool:
    for key, wanted in criteria.items():
        if key == "query":
            text = wanted.casefold()
            if not any(
                text in str(row.get(f) or "").casefold() for f in queues._SEARCHED
            ):
                return False
            continue
        have = row.get("scope") if key == "workspace" else row.get(key)
        if str(have or "") != wanted:
            return False
    return True


def criteria_for(rows: List[Dict[str, Any]], params: Dict[str, Any]) -> Dict[str, str]:
    """The criteria that describe a Decide selection: its facets and search, plus
    whatever every selected operation shares (kind, source, account)."""

    criteria = {
        k: str(params[k])
        for k in ("kind", "source", "disposition", "status", "workspace", "query")
        if params.get(k)
    }
    # Not the blocker reason: the rule is what resolves it.
    for key in ("kind", "source", "account"):
        values = {r.get(key) for r in rows}
        if len(values) == 1 and None not in values and "" not in values:
            criteria.setdefault(key, str(next(iter(values))))
    if "account" not in criteria:
        scopes = {r.get("scope") for r in rows}
        if len(scopes) == 1 and None not in scopes:
            criteria.setdefault("workspace", str(next(iter(scopes))))
    return criteria


def active_rules(decisions: Any) -> List[Dict[str, Any]]:
    return [
        v
        for v in decisions.subjects(RULE_ASPECT).values()
        if isinstance(v, dict) and v.get("id")
    ]


def targets(
    rows: List[Dict[str, Any]], rule: Dict[str, Any], ctx: Any
) -> Dict[str, Any]:
    """What applying ``rule`` would do now: the changes to record, the exceptions
    (operations with their own decision), those already set and those skipped."""

    changes: List[Dict[str, Any]] = []
    changed: List[str] = []
    exceptions, already, skipped = [], [], []
    action = rule["action"]
    for row in rows:
        if not criteria_match(row, rule["criteria"]):
            continue
        intent = dict(action, op_id=row["op_id"])
        try:
            change = normalize_change(intent, ctx)
        except _Invalid as exc:
            skipped.append({"op_id": row["op_id"], "reason": str(exc)})
            continue
        record = _person_record(ctx, change["subject"], change["aspect"])
        by_rule = ((record or {}).get("provenance") or {}).get("rule") or {}
        if record is not None and by_rule.get("id") != rule["id"]:
            exceptions.append(row["op_id"])
            continue
        current = ((record or {}).get("destination") or {}).get("value")
        if record is not None and contract.canonical_json(
            current
        ) == contract.canonical_json(change["value"]):
            already.append(row["op_id"])
            continue
        changes.append(change)
        changed.append(row["op_id"])
    return {
        "changes": changes,
        "count": len(changes),
        # Exactly which operations it would change, so applying it can be refused when
        # they are no longer those previewed, even with the same count.
        "digest": change_digest(changed),
        "exceptions": len(exceptions),
        "already": len(already),
        "skipped": skipped[:20],
        "skipped_total": len(skipped),
    }


def change_digest(op_ids: List[str]) -> str:
    return contract.payload_hash(sorted(op_ids))


def preview(rows, rule, ctx) -> Dict[str, Any]:
    found = targets(rows, rule, ctx)
    found.pop("changes")
    return found


def apply_rule(
    session: Any,
    rows: List[Dict[str, Any]],
    rule: Dict[str, Any],
    ctx: Any,
    expected: Optional[int] = None,
    record_rule: bool = True,
    suggested: Optional[Dict[str, Any]] = None,
    expected_digest: Optional[str] = None,
) -> Dict[str, Any]:
    """Record the rule (unless it exists) and its decisions in one plan revision.

    Raises ``ValueError`` when ``expected`` (the previewed count) or
    ``expected_digest`` (exactly which operations were previewed) differs from what
    it would change now, so a person always applies exactly what they saw.
    """

    found = targets(rows, rule, ctx)
    if expected is not None and int(expected) != found["count"]:
        raise ValueError(
            f"The rule now changes {found['count']:,} operation(s), not the "
            f"{int(expected):,} previewed; nothing was recorded. Preview it again."
        )
    if expected_digest is not None and expected_digest != found["digest"]:
        raise ValueError(
            "The rule now changes other operations than those previewed (the same "
            "number, different operations); nothing was recorded. Preview it again."
        )
    decisions: List[Tuple[str, str, Any]] = []
    if record_rule:
        decisions.append((f"rule|{rule['id']}", RULE_ASPECT, rule))
    for change in found["changes"]:
        decisions.extend(_decisions_of(change))
    if not decisions:
        return {
            "recorded": 0,
            "plan": None,
            **{k: found[k] for k in ("exceptions", "already", "skipped_total")},
        }
    reference = {"id": rule["id"], "name": rule["name"]}
    plan = session.decide_many(
        decisions,
        reason=f"Rule '{rule['name']}'",
        rule=reference,
        suggested=[suggested] * len(decisions) if suggested else None,
    )
    session._event(
        "rule_applied",
        {
            "rule": reference,
            "operations": found["count"],
            "exceptions": found["exceptions"],
        },
    )
    _save(session, "The rule")
    return {
        "recorded": found["count"],
        "plan": plan,
        **{k: found[k] for k in ("exceptions", "already", "skipped_total")},
    }


def remove_rule(session: Any, rule_id: str) -> Dict[str, Any]:
    """Stop a rule; the decisions it recorded stay (change them like any other)."""

    return session.decide_many(
        [(f"rule|{rule_id}", RULE_ASPECT, None)], reason="Rule removed", replan=False
    )


def rows_for(session: Any, plan: Dict[str, Any], ctx: Any) -> List[Dict[str, Any]]:
    """Operation rows with the facts rules match on (kind, reason, source, account)."""

    from sempy_labs.migration._purview_to_fabric._widget import _operation_rows

    rows = _operation_rows(
        plan["operations"],
        plan.get("tasks") or {},
        plan.get("approved") or {},
        plan.get("approved_now") or {},
    )
    assets = {
        a["object_key"]: a for a in (session.coverage() or {}).get("assets") or []
    }
    queues.enrich(rows, ctx.ops, ctx.decisions, assets, {})
    return rows


def covered_by(
    rows: List[Dict[str, Any]], rules: List[Dict[str, Any]], ctx: Any
) -> Dict[str, Dict[str, int]]:
    """Mark rows set by an active rule (``row["rule"]``) and count each rule's reach."""

    stats: Dict[str, Dict[str, Any]] = {}
    for rule in rules:
        covers = exceptions = 0
        pending: List[str] = []
        action = rule["action"]
        for row in rows:
            if not criteria_match(row, rule["criteria"]):
                continue
            try:
                change = normalize_change(dict(action, op_id=row["op_id"]), ctx)
            except _Invalid:
                continue
            record = _person_record(ctx, change["subject"], change["aspect"])
            by_rule = ((record or {}).get("provenance") or {}).get("rule") or {}
            if record is not None and by_rule.get("id") != rule["id"]:
                current = (record.get("destination") or {}).get("value")
                if contract.canonical_json(current) != contract.canonical_json(
                    change["value"]
                ):
                    exceptions += 1
                    row.setdefault("rule_exceptions", []).append(rule["name"])
                continue
            if record is not None:
                covers += 1
                row["rule"] = rule["name"]
                row.setdefault("rules", []).append(rule["name"])
                current = (record.get("destination") or {}).get("value")
                if contract.canonical_json(current) == contract.canonical_json(
                    change["value"]
                ):
                    continue
            # As targets() would change it when the rule is applied again.
            pending.append(row["op_id"])
        stats[rule["id"]] = {
            "covers": covers,
            "exceptions": exceptions,
            "pending": len(pending),
            "pending_digest": change_digest(pending),
        }
    return stats


def saved_views(decisions: Any) -> List[Dict[str, Any]]:
    views = [
        v
        for v in decisions.subjects(VIEW_ASPECT).values()
        if isinstance(v, dict) and v.get("id")
    ]
    return sorted(views, key=lambda v: str(v.get("name")).casefold())


def view_decision(
    name: str,
    params: Dict[str, Any],
    by: Optional[str],
    existing: Optional[List[Dict[str, Any]]] = None,
) -> Tuple[str, str, Any]:
    """A saved view; a view with the same name (ignoring case) in ``existing`` is
    replaced rather than duplicated."""

    same = next(
        (
            v
            for v in existing or []
            if str(v.get("name")).strip().casefold()
            == str(name or "").strip().casefold()
        ),
        None,
    )
    view_id = same["id"] if same else contract.new_id()
    value = {
        "id": view_id,
        "name": _clean(name, "The view name", 80),
        "params": {
            k: v
            for k, v in params.items()
            if k != "offset" and v not in (None, "", False)
        },
        "by": by,
    }
    return f"view|{view_id}", VIEW_ASPECT, value
