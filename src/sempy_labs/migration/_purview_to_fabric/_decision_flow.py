"""Read-only decision provenance for the Plan and Run views.

This describes existing planner decisions; it never chooses a value or relaxes a
safety gate. Approval still uses the operation's exact fingerprint.
"""

from typing import Any, Dict, Optional

from sempy_labs.migration._purview_to_fabric import _queues as queues
from sempy_labs.migration._purview_to_fabric import _contract as contract


def decision_source(op: Dict[str, Any]) -> str:
    """Return the single winning source already published for an operation."""

    if op.get("decision_source"):
        return op["decision_source"]
    note = op.get("policy") or {}
    if note.get("exception") or op.get("rule_exceptions"):
        return "you"
    if op.get("status") == "needs_decision" and queues.questions(op):
        return "nobody"
    if op.get("decided_by") in ("person", "you"):
        return "you"
    if op.get("rule"):
        return "your_rules"
    if note.get("rule") or (op.get("review_hidden") or {}).get("rule"):
        return "your_rules" if note.get("layer") == "mine" else "profile_rules"
    return "recommendation"


def publish_decision(
    op: Dict[str, Any],
    decisions: Optional[Any] = None,
    evaluation: Optional[Any] = None,
) -> Dict[str, Any]:
    """Publish the winner and attribution from the existing decision records."""

    note = op.get("policy") or {}
    own = []
    ruled = []
    lookups = []
    inherited = None
    if decisions is not None:
        subject = op.get("base_op_id") or op["op_id"]
        aspects = {
            "review",
            "value",
            "destination",
            "destination_map",
            "connection",
            "workspace",
            "lakehouse",
            op.get("choice_aspect"),
            *(i.get("aspect") for i in op.get("inputs") or []),
        } - {None}
        lookups = [(subject, aspect) for aspect in sorted(aspects)]
        for group in (op.get("destination_account"), op.get("destination_group")):
            if group:
                key = (f"destmap:{group}", "destination_map")
                inherited = decisions.record(*key)
                if ((inherited or {}).get("destination") or {}).get(
                    "value"
                ) is not None:
                    lookups.append(key)
                    break
        for key, aspect in lookups:
            record = decisions.record(key, aspect)
            if not record or (record.get("destination") or {}).get("value") is None:
                continue
            provenance = record.get("provenance") or {}
            if (
                record.get("virtual")
                or provenance.get("policy")
                or provenance.get("rule")
            ):
                ruled.append(record)
            else:
                own.append(record)
    dest_edits = [r for r in own if r.get("choice") in ("workspace", "lakehouse")]
    if dest_edits:
        source = "you"
    elif op.get("status") == "needs_decision" and queues.questions(op):
        source = "nobody"
    elif own:
        source = "you"
    elif op.get("rule") or any((r.get("provenance") or {}).get("rule") for r in ruled):
        source = "your_rules"
    elif note.get("exception") or op.get("rule_exceptions"):
        source = "you"
    elif note.get("rule"):
        source = "your_rules" if note.get("layer") == "mine" else "profile_rules"
    elif decisions is not None:
        source = "recommendation"
    else:
        source = decision_source(op)
    winner = max(
        own,
        key=lambda r: str((r.get("provenance") or {}).get("decided_at") or ""),
        default={},
    )
    provenance = winner.get("provenance") or {}
    overridden = {}
    opinions = {}
    if source == "you":
        exceptions = evaluation.exceptions if evaluation is not None else {}
        opinions = {
            entry["rule"]: entry for key in lookups if (entry := exceptions.get(key))
        }
        overridden = next(
            (
                exceptions[key]
                for key in lookups
                if (exceptions.get(key) or {}).get("different")
            ),
            {},
        )
        if not overridden and dest_edits and inherited:
            inherited_by = inherited.get("provenance") or {}
            rule = inherited_by.get("policy") or {}
            target = (inherited.get("destination") or {}).get("value") or {}
            if rule.get("rule") and any(
                str((target.get(r["choice"]) or {}).get("id") or "").casefold()
                != str(decisions.get(r["source_key"], r["choice"])).casefold()
                for r in dest_edits
            ):
                overridden = rule
        review = next(
            (
                (r.get("destination") or {}).get("value")
                for r in own
                if r.get("choice") == "review"
            ),
            None,
        )
        if (
            not overridden
            and isinstance(review, dict)
            and review.get("status") in ("deferred", "excluded")
            and note.get("rule")
            and note.get("outcome")
            != {"deferred": "defer", "excluded": "hide"}[review["status"]]
        ):
            overridden = note
    return {
        "decision_source": source,
        "decision_actor": provenance.get("actor"),
        "decision_value": (winner.get("destination") or {}).get("value"),
        "decision_aspect": winner.get("choice"),
        "overrides_rule": overridden.get("rule"),
        "overrides_rule_title": overridden.get("title"),
        "rule_opinions": list(opinions.values()),
    }


def repeated_choices(rows: list) -> list:
    """Offer rules only for the same persisted choice on similar changes."""

    buckets = {}
    for row in rows:
        if row.get("decision_source") != "you" or row.get("decision_value") is None:
            continue
        key = (
            row.get("kind"),
            row.get("decision_aspect"),
            contract.canonical_json(row["decision_value"]),
        )
        bucket = buckets.setdefault(
            key, {"count": 0, "op_id": row["op_id"], "kind": row.get("kind")}
        )
        bucket["count"] += 1
    return sorted(
        (b for b in buckets.values() if b["count"] >= 3), key=lambda b: -b["count"]
    )[:3]


def draft_changes(operations: list, current: Any, draft: Any) -> list:
    """Changed policy outcomes/values only, using the existing no-write simulation."""

    changes = []
    by_subject = {}
    for key in set(current.overlay) | set(draft.overlay):
        by_subject.setdefault(key[0], set()).add(key)
    for op in operations:
        subject = op.get("base_op_id") or op["op_id"]
        subjects = {subject, op["op_id"]}
        if op.get("destination_group"):
            subjects.add(f"destmap:{op['destination_group']}")
        keys = set().union(*(by_subject.get(subject, set()) for subject in subjects))
        before_values, after_values = {}, {}
        for key in sorted(keys):
            before = (
                (current.overlay.get(key) or {}).get("destination", {}).get("value")
            )
            after = (draft.overlay.get(key) or {}).get("destination", {}).get("value")
            if contract.canonical_json(before) != contract.canonical_json(after):
                before_values[key[1]] = before
                after_values[key[1]] = after
        old = current.outcomes.get(op["op_id"]) or {}
        new = draft.outcomes.get(op["op_id"]) or {}
        old_out = old.get("outcome")
        new_out = new.get("outcome")
        if (
            old_out == new_out
            and old.get("task") == new.get("task")
            and not before_values
        ):
            continue
        changes.append(
            {
                "op_id": op["op_id"],
                "title": op.get("source_label") or op.get("title"),
                "kind": op.get("kind"),
                "before": {
                    "outcome": old_out or "recommendation",
                    **before_values,
                    **({"task": old["task"]} if old.get("task") else {}),
                },
                "after": {
                    "outcome": new_out or "recommendation",
                    **after_values,
                    **({"task": new["task"]} if new.get("task") else {}),
                },
            }
        )
    return changes
