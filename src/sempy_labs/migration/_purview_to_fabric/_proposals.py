"""Suggested plan changes, their human review, and comments.

Anyone who can update the migration state (a person, or an AI agent working as
that person through the Python API) can record a *proposal*: plan changes
expressed as intents, with a rationale and evidence. Nothing in a proposal
changes the plan until a person accepts it in the tool; an accepted change is
recorded as that person's decision, together with who suggested it and how.

The same intents can also be recorded directly ("direct mode"). Either way the
existing rules hold: every change is a recorded decision, changed operations
lose their approvals, and approving and executing are separate human steps.

Provenance (for example ``{"via": "agent", "agent": "GitHub Copilot"}``) is
what the author declared. It is audit metadata, never access control: the
Fabric permissions of the identity that records it decide what it can do.
"""

from typing import Any, Dict, Iterable, List, Optional, Tuple

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._delegation import (
    assignment_matches,
    assignment_of,
    principal_label,
    upn_in,
)
from sempy_labs.migration._purview_to_fabric._planning import (
    DONE,
    NOOP,
    PRIORITY_LEVELS,
    split_generation,
)
from sempy_labs.migration._purview_to_fabric._redaction import redact_text

INTENTS = (
    "include",
    "choice",
    "value",
    "description",
    "input",
    "match",
    "wave",
    "priority",
    "assign",
    "note",
    "review",
    "rule",
    "destination",
    "template",
    "policy_rule",
)
REVIEW_STATUSES = ("deferred", "excluded", "acknowledged")
MAX_TEXT = 4000
MAX_CHANGES = 5000
COMMENT_KINDS = ("comment", "review_request")


class ProposalError(ValueError):
    """Changes were rejected; ``reasons`` lists ``{"index", "change", "reason"}``."""

    def __init__(self, message: str, reasons: List[Dict[str, Any]]):
        super().__init__(message)
        self.reasons = reasons


class _Invalid(Exception):
    pass


class PlanContext:
    """The current plan as the reference every intent is checked against."""

    def __init__(self, session: Any, plan: Dict[str, Any]):
        self.session = session
        self.plan = plan
        self.ops: Dict[str, Dict[str, Any]] = {
            op["op_id"]: op for op in plan.get("operations") or []
        }
        self.tasks: Dict[str, Dict[str, Any]] = plan.get("tasks") or {}
        self.matches: Dict[str, Dict[str, Any]] = {
            m["source_key"]: m for m in plan.get("matches") or []
        }
        self.source_keys = set(self.matches)
        for op in self.ops.values():
            self.source_keys.update(op.get("source_keys") or [])
        self.dest_groups = {
            g
            for op in self.ops.values()
            for g in (op.get("destination_group"), op.get("destination_account"))
            if g
        }
        self._people: Optional[List[Dict[str, Any]]] = None
        self._decisions: Any = None

    @property
    def decisions(self) -> Any:
        if self._decisions is None:
            from sempy_labs.migration._purview_to_fabric._planning import Decisions

            self._decisions = Decisions(self.session.state)
        return self._decisions

    def people(self) -> List[Dict[str, Any]]:
        if self._people is None:
            try:
                self._people = self.session.people()["people"]
            except Exception:
                self._people = []
        return self._people

    def locked(self, op: Dict[str, Any]) -> bool:
        task = self.tasks.get(op["op_id"]) or {}
        return (
            op.get("status") in (DONE, NOOP) or task.get("status") == contract.APPLIED
        )


def _text(value: Any, what: str, allow_empty: bool = False) -> str:
    if not isinstance(value, str):
        raise _Invalid(f"{what} must be text.")
    value = value.strip()
    if not value and not allow_empty:
        raise _Invalid(f"{what} must not be empty.")
    if len(value) > MAX_TEXT:
        raise _Invalid(f"{what} is longer than {MAX_TEXT} characters.")
    return value


def _base(op: Dict[str, Any]) -> str:
    return op.get("base_op") or split_generation(op["op_id"])[0]


def _choice_view(op: Dict[str, Any]) -> Any:
    if op.get("choice_aspect") == "overwrite" and isinstance(op.get("choice"), bool):
        return "overwrite" if op["choice"] else "keep"
    return op.get("choice")


def allowed_intents(op: Dict[str, Any], ctx: PlanContext) -> Dict[str, Any]:
    """What can be changed on an operation, with the valid values (for agents)."""

    allowed: Dict[str, Any] = {
        "wave": "a wave name, or null to remove it from its wave",
        "priority": {"level": list(PRIORITY_LEVELS) + [None]},
        "assign": "{'object_id' | 'upn' | 'name', 'scope'} or null",
        "note": "text added as a comment when accepted",
        "review": {
            "status": ([] if op.get("status") == "ready" else ["acknowledged"])
            + [None]
            + ([] if ctx.locked(op) else ["deferred", "excluded"]),
            "reason": "required for 'excluded'",
            "until": "optional wave or date for 'deferred'",
        },
    }
    if ctx.locked(op):
        return allowed
    allowed["include"] = [True, False]
    if op.get("choice_aspect") and op.get("choices"):
        allowed["choice"] = {
            "aspect": op["choice_aspect"],
            "values": [c["value"] for c in op["choices"]],
        }
    if op.get("editable"):
        allowed["value"] = "text (the name or description written to Fabric)"
    if op["op_id"].startswith("domain|"):
        allowed["description"] = "text; an empty text keeps the description deferred"
    inputs = [
        {
            "aspect": i.get("aspect"),
            "label": i.get("label"),
            "kind": i.get("kind") or "text",
            "options": [o.get("value") for o in i.get("options") or []] or None,
        }
        for i in op.get("inputs") or []
    ]
    if inputs:
        allowed["input"] = inputs
    return allowed


def _resolve_person(value: Dict[str, Any], ctx: PlanContext) -> Dict[str, Any]:
    """An assignment value as :meth:`MigrationSession.assign` records it."""

    scope = value.get("scope") or None
    if scope is not None:
        scope = _text(scope, "The assigned scope")
    # Also accepts the recorded form {"actor", "scope", "principal"}.
    principal_in = (
        value.get("principal") if isinstance(value.get("principal"), dict) else {}
    )
    value = dict(
        value,
        object_id=value.get("object_id") or principal_in.get("object_id"),
        name=value.get("name") or value.get("actor"),
    )
    wanted = [
        str(value[k]).strip().casefold()
        for k in ("object_id", "upn", "name")
        if value.get(k)
    ]
    person = next(
        (
            p
            for p in ctx.people()
            if any(
                v and str(v).casefold() in wanted
                for v in (p.get("object_id"), p.get("upn"))
            )
        ),
        None,
    )
    if person is None and value.get("object_id"):
        raise _Invalid(
            f"No one with object ID {value['object_id']} has a role on the migration "
            "workspace; pick someone from people() or give a name."
        )
    principal = None
    actor = None
    if person is not None:
        principal = {
            "tenant_id": person.get("tenant_id"),
            "object_id": str(person["object_id"]),
            "type": person.get("type") or "User",
            "name": person.get("name"),
            "upn": person.get("upn"),
        }
        actor = principal_label(principal)
    elif value.get("upn") or value.get("name"):
        actor = _text(value.get("upn") or value.get("name"), "The assignee name")
    if not actor and not scope:
        raise _Invalid(
            "An assignment needs a person or a scope (or null to withdraw it)."
        )
    result: Dict[str, Any] = {"actor": actor, "scope": scope}
    if principal:
        result["principal"] = principal
    return {k: v for k, v in result.items() if v or k == "actor"}


def normalize_change(change: Any, ctx: PlanContext) -> Dict[str, Any]:
    """Check one intent against the current plan and return it in recorded form.

    Raises ``_Invalid`` with the reason when the plan does not allow it.
    """

    if not isinstance(change, dict):
        raise _Invalid("A change must be an object with an 'intent'.")
    intent = change.get("intent")
    if intent not in INTENTS:
        raise _Invalid(f"Unknown intent {intent!r}; use one of {', '.join(INTENTS)}.")
    value = change.get("value")
    result: Dict[str, Any] = {"intent": intent}
    if change.get("rationale"):
        result["rationale"] = redact_text(_text(change["rationale"], "The rationale"))[
            0
        ]

    if intent == "match":
        key = change.get("source_key")
        match = ctx.matches.get(key)
        if match is None:
            raise _Invalid(f"No asset {key!r} is in the current asset matching.")
        if value is not None:
            if not isinstance(value, dict) or not value.get("item_id"):
                raise _Invalid("A match is {'workspace_id', 'item_id'} or null.")
            candidates = {
                (str(c.get("workspace_id")), str(c.get("item_id")))
                for c in match.get("candidates") or []
            }
            chosen = (str(value.get("workspace_id")), str(value.get("item_id")))
            if chosen not in candidates:
                raise _Invalid(
                    "Only one of the asset's candidate items can be chosen "
                    f"({len(candidates)} candidate(s)); matches are never made by name alone."
                )
            value = {"workspace_id": chosen[0], "item_id": chosen[1]}
        item = match.get("item") or {}
        result.update(
            source_key=key,
            subject=key,
            aspect="match",
            value=value,
            current={"status": match.get("status"), "item_id": item.get("id")},
        )
        return result

    if intent == "destination":
        from sempy_labs.migration._purview_to_fabric import _destinations as dest

        group = change.get("group") or change.get("source_key")
        if group not in ctx.dest_groups:
            raise _Invalid(
                f"No source group {group!r} is in the current plan; "
                "read the groups with query('destinations')."
            )
        if value is not None:
            problem = dest.validate(value)
            if problem:
                raise _Invalid(problem)
        current = dest.entry(ctx.decisions, group)
        result.update(
            source_key=group,
            subject=dest.subject(group),
            aspect=dest.ASPECT,
            value=value,
            current=dest.summarize(current) if current else None,
        )
        return result

    if intent == "template":
        # AC-56.10: a change of the target architecture template (FR-86), only as
        # the fields it names; validated like any intent.
        from sempy_labs.migration._purview_to_fabric import _template as template

        problem = template.validate(value)
        if problem:
            raise _Invalid(problem)
        current = template.Template.of(ctx.decisions)
        result.update(
            source_key=template.SUBJECT,
            subject=template.SUBJECT,
            aspect=template.ASPECT,
            value=dict(current.recorded, **value),
            current=current.recorded or None,
        )
        return result

    if intent == "policy_rule":
        # AC-56.11: a rule for the policy, proposed only (AC-92.14); a person adds it
        # to their policy as a draft, simulates it and saves it.
        from sempy_labs.migration._purview_to_fabric import _policy as policy_rules

        try:
            rule = policy_rules.validate_rule(value)
        except policy_rules.PolicyError as exc:
            raise _Invalid("; ".join(exc.reasons))
        result.update(
            subject=policy_rules.SUBJECT, aspect="policy_rule", value=rule, current=None
        )
        return result

    if intent == "rule":
        from sempy_labs.migration._purview_to_fabric._rules import normalize_rule

        rule = normalize_rule(value)
        result.update(
            subject=f"rule|{rule['id']}", aspect="rule", value=rule, current=None
        )
        return result

    if intent == "priority" and change.get("source_key") and not change.get("op_id"):
        key = change["source_key"]
        if key not in ctx.source_keys:
            raise _Invalid(f"No source object {key!r} is part of the current plan.")
        subject, op = key, None
    else:
        op_id = change.get("op_id")
        op = ctx.ops.get(op_id)
        if op is None:
            raise _Invalid(
                f"No operation {op_id!r} in plan revision {ctx.plan.get('revision')}."
            )
        subject = op_id
        result["op_id"] = op_id

    if intent == "note":
        result.update(subject=subject, aspect="note", value=_text(value, "A note"))
        result["current"] = None
        return result
    if intent == "review":
        return _review_change(result, op, value, ctx)
    if intent == "wave":
        if value is not None:
            value = _text(value, "The wave name")
            if len(value) > 100:
                raise _Invalid("A wave name is at most 100 characters.")
        result.update(
            subject=_base(op), aspect="wave", value=value, current=op.get("wave")
        )
        return result
    if intent == "priority":
        if isinstance(value, str):
            value = {"level": value}
        if value is not None:
            if not isinstance(value, dict) or value.get("level") not in PRIORITY_LEVELS:
                raise _Invalid(
                    f"Priority level must be one of {', '.join(PRIORITY_LEVELS)} (or null)."
                )
            value = {
                "level": value["level"],
                **{
                    k: _text(value[k], k.replace("_", " ").capitalize())
                    for k in ("rationale", "evidence", "evidence_source")
                    if value.get(k)
                },
            }
            value = {
                k: value.get(k)
                for k in ("level", "rationale", "evidence", "evidence_source")
            }
        current = (op or {}).get("priority")
        result.update(
            subject=_base(op) if op else subject,
            aspect="priority",
            value=value,
            current=current.get("level") if isinstance(current, dict) else current,
        )
        return result
    if intent == "assign":
        if value is not None:
            if not isinstance(value, dict):
                raise _Invalid(
                    "An assignment is {'object_id' | 'upn' | 'name', 'scope'} or null."
                )
            value = _resolve_person(value, ctx)
        current = assignment_of(op)
        result.update(
            subject=_base(op),
            aspect="assign",
            value=value,
            current={"actor": current.get("actor"), "scope": current.get("scope")},
        )
        return result

    if ctx.locked(op):
        raise _Invalid(
            f"Operation {op['op_id']!r} is already applied; it cannot change."
        )
    if intent == "include":
        if not isinstance(value, bool):
            raise _Invalid("'include' takes true or false.")
        hidden = ctx.decisions.get(_base(op), "review")
        if (
            value
            and isinstance(hidden, dict)
            and hidden.get("status") in ("deferred", "excluded")
        ):
            raise _Invalid(
                f"Operation {op['op_id']!r} is {hidden['status']}; reopen it (intent "
                "'review' with null) instead of including it."
            )
        result.update(
            subject=subject,
            aspect="include",
            value=value,
            current=bool(op.get("included")),
        )
        return result
    if intent == "choice":
        aspect = op.get("choice_aspect")
        if not aspect or not op.get("choices"):
            raise _Invalid(f"Operation {op['op_id']!r} offers no choice.")
        if change.get("aspect") not in (None, aspect):
            raise _Invalid(f"Operation {op['op_id']!r} offers a '{aspect}' choice.")
        values = [c["value"] for c in op["choices"]]
        if aspect == "overwrite":
            if value in ("overwrite", "keep"):
                value = value == "overwrite"
            if not isinstance(value, bool):
                raise _Invalid("'overwrite' takes 'overwrite' or 'keep'.")
        elif value not in values:
            raise _Invalid(
                f"{value!r} is not one of the offered values: {', '.join(map(str, values))}."
            )
        result.update(
            subject=subject, aspect=aspect, value=value, current=_choice_view(op)
        )
        return result
    if intent == "value":
        if not op.get("editable"):
            raise _Invalid(f"Operation {op['op_id']!r} has no editable value.")
        after = op.get("after")
        current = op.get("edit_value")
        if current is None:
            current = after.get("name") if isinstance(after, dict) else after
        result.update(
            subject=subject,
            aspect="value",
            value=_text(value, "The value"),
            current=current,
        )
        return result
    if intent == "description":
        if not op["op_id"].startswith("domain|"):
            raise _Invalid("Only domain operations take a 'description'.")
        after = op.get("after") if isinstance(op.get("after"), dict) else {}
        result.update(
            subject=subject,
            aspect="description",
            value=_text(value, "The description", allow_empty=True),
            current=after.get("description"),
        )
        return result
    # intent == "input"
    aspect = change.get("aspect")
    inputs = {i.get("aspect"): i for i in op.get("inputs") or []}
    if aspect not in inputs:
        raise _Invalid(
            f"Operation {op['op_id']!r} takes no input {aspect!r}"
            + (f"; it takes {', '.join(map(str, inputs))}." if inputs else ".")
        )
    spec = inputs[aspect]
    if spec.get("kind") == "multi":
        options = {o.get("value") for o in spec.get("options") or []}
        if not isinstance(value, list) or not set(value) <= options:
            raise _Invalid(
                f"'{aspect}' takes a list of: {', '.join(map(str, sorted(options, key=str)))}."
            )
    elif value is not None:
        # None clears the input again (what Undo sends).
        value = _text(value, spec.get("label") or aspect)
    result.update(
        subject=subject, aspect=aspect, value=value, current=spec.get("value")
    )
    return result


def _review_change(
    result: Dict[str, Any], op: Dict[str, Any], value: Any, ctx: PlanContext
) -> Dict[str, Any]:
    """Defer, exclude or acknowledge an operation, or reopen it (``value`` None).

    Deferring and excluding leave the operation out of the plan (``include``
    false), so it is never approved or executed while hidden; reopening puts it
    back. The source revision is kept, so a hidden operation resurfaces when its
    source changes.
    """

    base = _base(op)
    current = ctx.decisions.get(base, "review")
    current = current if isinstance(current, dict) else None
    extra: List[Tuple[str, str, Any]] = []
    if isinstance(value, str):
        value = {"status": value}
    if value is not None:
        if not isinstance(value, dict) or value.get("status") not in REVIEW_STATUSES:
            raise _Invalid(
                f"A review is {{'status': one of {', '.join(REVIEW_STATUSES)}, 'reason', "
                "'until'}} or null to reopen."
            )
        status = value["status"]
        if status in ("deferred", "excluded") and ctx.locked(op):
            raise _Invalid(f"Operation {op['op_id']!r} is already applied.")
        if status == "acknowledged" and op.get("status") == "ready":
            raise _Invalid(
                "A ready operation is approved, deferred or excluded, not acknowledged."
            )
        reason = _text(value["reason"], "The reason") if value.get("reason") else None
        if status == "excluded" and not reason:
            raise _Invalid("Excluding an operation needs a reason.")
        value = {
            "status": status,
            "reason": redact_text(reason)[0] if reason else None,
            "until": (
                _text(value["until"], "Until")[:100] if value.get("until") else None
            ),
            "source_hashes": list(op.get("source_hashes") or []),
            "included_before": bool(op.get("included")),
            "status_before": op.get("status"),
        }
        if status in ("deferred", "excluded") and op.get("included"):
            extra.append((op["op_id"], "include", False))
    elif current is None:
        raise _Invalid(
            f"Operation {op['op_id']!r} is not deferred, excluded or acknowledged."
        )
    elif current.get("status") in ("deferred", "excluded") and current.get(
        "included_before"
    ):
        extra.append((op["op_id"], "include", True))
    result.update(
        subject=base,
        aspect="review",
        value=value,
        current=(current or {}).get("status"),
        extra=extra,
    )
    return result


def check_changes(
    changes: Iterable[Any], ctx: PlanContext
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """``(valid changes, reasons for invalid ones)``."""

    valid, reasons = [], []
    seen: Dict[Tuple[str, str], int] = {}
    for index, change in enumerate(changes):
        try:
            normalized = normalize_change(change, ctx)
        except _Invalid as exc:
            reasons.append({"index": index, "change": change, "reason": str(exc)})
            continue
        if normalized["aspect"] != "note":
            key = (normalized["subject"], normalized["aspect"])
            if key in seen:
                reasons.append(
                    {
                        "index": index,
                        "change": change,
                        "reason": f"Change {seen[key]} of this request already changes "
                        f"'{normalized['aspect']}' of {normalized['subject']!r}.",
                    }
                )
                continue
            seen[key] = index
        valid.append(normalized)
    return valid, reasons


def _decisions_of(change: Dict[str, Any]) -> List[Tuple[str, str, Any]]:
    """The recorded decisions of one change (a review can also set ``include``)."""

    return [(change["subject"], change["aspect"], change["value"])] + [
        tuple(e) for e in change.get("extra") or []
    ]


def _current_plan(session: Any) -> Dict[str, Any]:
    """The current plan, patched from the last full plan when nothing that needs
    a full plan changed (see _incremental.py)."""

    replan = getattr(session, "_replan", None)
    return replan() if callable(replan) else session.plan()


def _author(session: Any) -> Tuple[Optional[str], Dict[str, Any]]:
    identity = session._actor_identity()
    return identity.get("name"), {
        k: identity.get(k) for k in ("tenant_id", "object_id")
    }


def _save(session: Any, what: str) -> None:
    from sempy_labs.migration._purview_to_fabric._engine import MigrationBlockedError

    if session.persistence_error:
        raise MigrationBlockedError(session.persistence_error)
    if not session._try_save(what):
        raise MigrationBlockedError(session.persistence_error)


REVIEW_COLLECTIONS = ["proposals", "comments"]


def refresh_reviews(session: Any) -> contract.MigrationState:
    """Adopt suggestions and comments that other sessions (people or agents) saved
    since this one loaded; reads only those small collections."""

    state = session._require_connected()
    if set(REVIEW_COLLECTIONS) & set(state.pending_collections()):
        # Being read in the background since the migration opened: that read is the
        # refresh (a second read would queue behind it).
        return state
    try:
        saved = session.store.load_collections(
            state.migration["migration_id"], REVIEW_COLLECTIONS
        )
        if saved:
            state.merge_from(saved)
    except Exception:
        pass
    return state


def _refresh(session: Any) -> contract.MigrationState:
    """Adopt what other sessions (people or agents) saved since this one loaded."""

    return refresh_reviews(session)


# ---------------------------------------------------------------------------
# Direct changes and proposals
# ---------------------------------------------------------------------------
def apply_direct(
    session: Any,
    changes: List[Any],
    rationale: Optional[str] = None,
    ctx: Optional[PlanContext] = None,
) -> Dict[str, Any]:
    """Record intents as decisions at once (direct mode); all or nothing."""

    ctx = ctx or PlanContext(session, _current_plan(session))
    valid, reasons = check_changes(changes, ctx)
    for index, change in enumerate(changes):
        if isinstance(change, dict) and change.get("intent") == "rule":
            # A rule changes many operations; a person applies it after its preview.
            reasons.append(
                {
                    "index": index,
                    "change": change,
                    "reason": "Rules are applied by a person after a preview; use propose().",
                }
            )
        if isinstance(change, dict) and change.get("intent") == "policy_rule":
            # AC-92.14: an agent can only propose a policy rule.
            reasons.append(
                {
                    "index": index,
                    "change": change,
                    "reason": "A policy rule is added by a person after its simulation; use propose().",
                }
            )
    valid = [c for c in valid if c["aspect"] not in ("rule", "policy_rule")]
    if reasons:
        raise ProposalError(
            f"{len(reasons)} of {len(reasons) + len(valid)} change(s) are not valid; "
            "nothing was changed.",
            reasons,
        )
    if session.persistence_error:
        _save(session, "The change")  # raises: mutations are blocked
    with session.one_save("The change"):
        return _apply_valid(session, valid, rationale)


def _apply_valid(
    session: Any, valid: List[Dict[str, Any]], rationale
) -> Dict[str, Any]:
    notes = [c for c in valid if c["aspect"] == "note"]
    decisions = [
        d
        for c in valid
        if c["aspect"] not in ("note", "rule", "policy_rule")
        for d in _decisions_of(c)
    ]
    for note in notes:
        add_comment(session, note["subject"], note["value"], save=False)
    plan = (
        session.decide_many(decisions, reason=rationale)
        if decisions
        else (_save(session, "The notes") or _current_plan(session))
    )
    session._event("changes_recorded", {"changes": len(valid), "rationale": rationale})
    _save(session, "The change record")
    return {
        "recorded": len(valid),
        "plan_revision": plan.get("revision"),
        "changes": [
            {k: c[k] for k in ("intent", "subject", "aspect", "value")} for c in valid
        ],
        # The revised plan, for the tool to show without planning again.
        "plan": plan,
    }


def propose(
    session: Any,
    changes: List[Any],
    rationale: str,
    title: Optional[str] = None,
    evidence: Optional[str] = None,
    strict: bool = True,
    ctx: Optional[PlanContext] = None,
) -> Dict[str, Any]:
    """Record suggested changes for a person to accept or reject in the tool."""

    from sempy_labs.migration._purview_to_fabric._engine import MigrationBlockedError

    changes = list(changes or [])
    if not changes:
        raise ProposalError("A proposal needs at least one change.", [])
    if len(changes) > MAX_CHANGES:
        raise ProposalError(
            f"A proposal holds at most {MAX_CHANGES} changes; split it.", []
        )
    try:
        rationale = _text(rationale, "The rationale")
    except _Invalid as exc:
        raise ProposalError(str(exc), []) from None
    ctx = ctx or PlanContext(session, _current_plan(session))
    valid, reasons = check_changes(changes, ctx)
    if reasons and (strict or not valid):
        raise ProposalError(
            f"{len(reasons)} change(s) are not valid; nothing was proposed. Fix or drop "
            "them, or pass strict=False to propose only the valid ones.",
            reasons,
        )
    state = session._require_connected()
    if session.persistence_error:
        raise MigrationBlockedError(session.persistence_error)
    author, identity = _author(session)
    recorded = []
    for number, change in enumerate(valid, start=1):
        base = change.pop("current", None)
        change.pop("extra", None)
        recorded.append(
            dict(change, change_id=f"c{number}", base=base, status=contract.CHANGE_OPEN)
        )
    proposal = contract.make_proposal(
        state.migration["migration_id"],
        ctx.plan.get("revision"),
        recorded,
        author,
        identity,
        session.provenance,
        title=(redact_text(title)[0][:200] if title else None),
        rationale=redact_text(rationale)[0],
        evidence=redact_text(_text(evidence, "The evidence"))[0] if evidence else None,
    )
    proposal["skipped"] = reasons
    state.put("proposals", proposal)
    session._event(
        "proposal_recorded",
        {
            "proposal_id": proposal["proposal_id"],
            "changes": len(recorded),
            "title": proposal["title"],
        },
    )
    _save(session, "The proposal")
    return proposal_summary(proposal)


def proposal_summary(proposal: Dict[str, Any]) -> Dict[str, Any]:
    counts: Dict[str, int] = {}
    for change in proposal.get("changes") or []:
        counts[change["status"]] = counts.get(change["status"], 0) + 1
    return {
        k: proposal.get(k)
        for k in (
            "proposal_id",
            "title",
            "rationale",
            "evidence",
            "author",
            "provenance",
            "status",
            "created_at",
            "plan_revision",
        )
    } | {
        "changes": len(proposal.get("changes") or []),
        "by_status": counts,
        "skipped": proposal.get("skipped") or [],
    }


def open_changes(
    state: contract.MigrationState,
) -> List[Tuple[Dict[str, Any], Dict[str, Any]]]:
    """``(proposal, change)`` for every change still waiting for review, oldest first."""

    result = []
    for proposal in sorted(
        state.records("proposals"), key=lambda p: p.get("created_at") or ""
    ):
        if proposal.get("status") != contract.PROPOSAL_OPEN:
            continue
        for change in proposal.get("changes") or []:
            if change.get("status") == contract.CHANGE_OPEN:
                result.append((proposal, change))
    return result


_COVER_NOUNS = {
    "create_shortcut": ("shortcut", "shortcuts"),
    "reuse_shortcut": ("shortcut", "shortcuts"),
    "create_mirror": ("mirrored database", "mirrored databases"),
    "reuse_mirror": ("mirrored database", "mirrored databases"),
}


def _counted(kinds: Iterable[Optional[str]]) -> Tuple[int, str]:
    """``(n, "3 shortcuts and 1 mirrored database")`` for operations of these kinds."""

    counts: Dict[Tuple[str, str], int] = {}
    total = 0
    for kind in kinds:
        noun = _COVER_NOUNS.get(kind or "", ("operation", "operations"))
        counts[noun] = counts.get(noun, 0) + 1
        total += 1
    parts = [
        f"{n:,} {noun[0] if n == 1 else noun[1]}"
        for noun, n in sorted(counts.items(), key=lambda kv: -kv[1])
    ]
    return total, " and ".join(parts[:2]) + (" and more" if len(parts) > 2 else "")


def change_covers(
    change: Dict[str, Any], ctx: PlanContext, groups: Dict[str, List[str]]
) -> Optional[Dict[str, Any]]:
    """What accepting one change decides: a destination decides every shortcut and
    mirror of its source group; any other change decides its own operation."""

    if change.get("intent") == "destination":
        group = change.get("group") or change.get("source_key")
        n, text = _counted(groups.get(group) or [])
        return {"count": n, "text": text} if n else None
    op = ctx.ops.get(change.get("op_id") or "")
    if op is None:
        return None
    n, text = _counted([op.get("kind")])
    return {"count": n, "text": text}


def _landing_groups(ctx: PlanContext) -> Dict[str, List[str]]:
    groups: Dict[str, List[str]] = {}
    for op in ctx.ops.values():
        if op.get("kind") not in _COVER_NOUNS:
            continue
        for g in {op.get("destination_group"), op.get("destination_account")} - {None}:
            groups.setdefault(g, []).append(op.get("kind"))
    return groups


def inbox_rows(session: Any, ctx: PlanContext) -> List[Dict[str, Any]]:
    """Open suggested changes with what they change now (the diff) and whether they
    still apply to the current plan."""

    state = session._require_connected()
    pending = open_changes(state)
    keys: Dict[Tuple[str, str], int] = {}
    for _, change in pending:
        if change.get("aspect") != "note":
            key = (change.get("subject"), change.get("aspect"))
            keys[key] = keys.get(key, 0) + 1
    rows = []
    groups = _landing_groups(ctx) if pending else {}
    for proposal, change in pending:
        problem = None
        current = change.get("base")
        try:
            now = normalize_change(change, ctx)
            current = now.get("current")
        except _Invalid as exc:
            problem = str(exc)
        op = ctx.ops.get(change.get("op_id") or "") or {}
        provenance = proposal.get("provenance") or {}
        rows.append(
            {
                "proposal_id": proposal["proposal_id"],
                "change_id": change["change_id"],
                "intent": change["intent"],
                "aspect": change.get("aspect"),
                "subject": change.get("subject"),
                "op_id": change.get("op_id"),
                "title": op.get("title")
                or change.get("source_key")
                or change.get("subject"),
                "kind": op.get("kind"),
                "current": current,
                "proposed": change.get("value"),
                "unchanged": problem is None
                and contract.canonical_json(current)
                == contract.canonical_json(change.get("value")),
                "changed_since": contract.canonical_json(current)
                != contract.canonical_json(change.get("base")),
                "problem": problem,
                "conflict": change.get("aspect") != "note"
                and keys.get((change.get("subject"), change.get("aspect")), 0) > 1,
                "rationale": change.get("rationale") or proposal.get("rationale"),
                "proposal_title": proposal.get("title"),
                "author": proposal.get("author"),
                "agent": provenance.get("agent"),
                "model": provenance.get("model"),
                "via": provenance.get("via"),
                "created_at": proposal.get("created_at"),
                "covers": change_covers(change, ctx, groups),
            }
        )
    return rows


def _selection(
    state: contract.MigrationState, selection: Iterable[Tuple[str, str]]
) -> Tuple[List[Tuple[Dict[str, Any], Dict[str, Any]]], List[Dict[str, Any]]]:
    found, missing = [], []
    for proposal_id, change_id in selection:
        proposal = state.get("proposals", proposal_id)
        change = next(
            (
                c
                for c in (proposal or {}).get("changes") or []
                if c["change_id"] == change_id
            ),
            None,
        )
        if change is None or change.get("status") != contract.CHANGE_OPEN:
            missing.append(
                {
                    "proposal_id": proposal_id,
                    "change_id": change_id,
                    "reason": "It is no longer waiting for review.",
                }
            )
            continue
        found.append((proposal, change))
    return found, missing


def _close_changes(
    session: Any,
    decided: Dict[str, Dict[str, Dict[str, Any]]],
) -> None:
    """Save the review outcome of changes, closing proposals with nothing left open."""

    state = session.state
    for proposal_id, outcomes in decided.items():
        proposal = state.get("proposals", proposal_id)
        changes = [
            dict(c, **outcomes[c["change_id"]]) if c["change_id"] in outcomes else c
            for c in proposal.get("changes") or []
        ]
        still_open = any(c.get("status") == contract.CHANGE_OPEN for c in changes)
        state.update(
            "proposals",
            proposal_id,
            changes=changes,
            status=contract.PROPOSAL_OPEN if still_open else contract.PROPOSAL_DONE,
        )


def accept_changes(
    session: Any,
    selection: Iterable[Tuple[str, str]],
    note: Optional[str] = None,
    ctx: Optional[PlanContext] = None,
) -> Dict[str, Any]:
    """Accept suggested changes as this session's own decisions.

    Each change is checked against the current plan again; one that no longer
    applies, or that changes the same thing as another selected change, is not
    accepted and stays open. ``ctx`` is the plan the person sees, when there is one:
    recording the decisions plans again anyway, so it is not planned twice.
    """

    # The decisions, the revised plan and the closed suggestions are saved together.
    with session.one_save("The accepted suggestions"):
        return _accept_changes(session, selection, note, ctx)


def _accept_changes(session, selection, note, ctx):
    state = _refresh(session)
    if ctx is None:
        ctx = PlanContext(session, _current_plan(session))
    else:
        ctx._decisions = None
    found, not_accepted = _selection(state, selection)
    actor, _ = _author(session)
    decisions: List[Tuple[str, str, Any]] = []
    suggested: List[Dict[str, Any]] = []
    notes: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []
    rule_changes: List[Dict[str, Any]] = []
    policy_changes: List[Dict[str, Any]] = []
    accepted: Dict[str, Dict[str, Dict[str, Any]]] = {}
    keys: Dict[Tuple[str, str], int] = {}
    for _, change in found:
        if change.get("aspect") != "note":
            key = (change["subject"], change["aspect"])
            keys[key] = keys.get(key, 0) + 1
    at = contract.utc_now()
    for proposal, change in found:
        reason = None
        try:
            now = normalize_change(change, ctx)
        except _Invalid as exc:
            reason = f"It no longer applies to the plan: {exc}"
        if reason is None and keys.get((change["subject"], change["aspect"]), 0) > 1:
            reason = "Another selected suggestion changes the same thing; accept one of them."
        if reason is not None:
            not_accepted.append(
                {
                    "proposal_id": proposal["proposal_id"],
                    "change_id": change["change_id"],
                    "reason": reason,
                }
            )
            continue
        if now["aspect"] == "policy_rule":
            # A policy rule becomes the person's draft; it is saved with the policy
            # (AC-92.14), so the suggestion is accepted as a draft.
            policy_changes.append(
                {
                    "proposal_id": proposal["proposal_id"],
                    "change_id": change["change_id"],
                    "rule": now["value"],
                    "suggested": _suggested_by(proposal, change, actor),
                }
            )
            continue
        if now["aspect"] == "rule":
            # A rule is applied only after the person confirms its preview on the
            # current plan (AC-73.7); it stays open until then.
            rule_changes.append(
                {
                    "proposal_id": proposal["proposal_id"],
                    "change_id": change["change_id"],
                    "rule": now["value"],
                    "suggested": _suggested_by(proposal, change, actor),
                }
            )
            continue
        if now["aspect"] == "note":
            notes.append((proposal, now))
        else:
            for decision in _decisions_of(now):
                decisions.append(decision)
                suggested.append(
                    {
                        "proposal_id": proposal["proposal_id"],
                        "change_id": change["change_id"],
                        "author": proposal.get("author"),
                        "author_identity": proposal.get("author_identity"),
                        "provenance": proposal.get("provenance"),
                        "accepted_by": actor,
                    }
                )
        accepted.setdefault(proposal["proposal_id"], {})[change["change_id"]] = {
            "status": contract.CHANGE_ACCEPTED,
            "decided_by": actor,
            "decided_at": at,
            "decision_note": note,
        }
    for proposal, change in notes:
        add_comment(
            session,
            change["subject"],
            change["value"],
            author=(proposal.get("author"), proposal.get("author_identity") or {}),
            provenance=dict(proposal.get("provenance") or {}, accepted_by=actor),
            save=False,
        )
    plan = None
    if decisions:
        plan = session.decide_many(
            decisions,
            reason=note or "Accepted a suggested change.",
            suggested=suggested,
        )
    if accepted:
        _close_changes(session, accepted)
        session._event(
            "suggestions_accepted",
            {
                "changes": sum(len(v) for v in accepted.values()),
                "proposals": sorted(accepted),
            },
        )
        _save(session, "The review of the suggestions")
    return {
        "accepted": sum(len(v) for v in accepted.values()),
        "not_accepted": not_accepted,
        # Suggested rules, still open: each is previewed and applied on confirmation.
        "rules": rule_changes,
        "policy_rules": policy_changes,
        "plan_revision": (plan or {}).get("revision"),
        # The revised plan, for the tool to show without planning again.
        "plan": plan,
    }


def _suggested_by(
    proposal: Dict[str, Any], change: Dict[str, Any], actor: Optional[str]
) -> Dict[str, Any]:
    return {
        "proposal_id": proposal["proposal_id"],
        "change_id": change["change_id"],
        "author": proposal.get("author"),
        "author_identity": proposal.get("author_identity"),
        "provenance": proposal.get("provenance"),
        "accepted_by": actor,
    }


def open_rule_change(session: Any, proposal_id: str, change_id: str) -> None:
    """Raise ``ValueError`` unless the suggested rule still waits for review."""

    _, missing = _selection(_refresh(session), [(proposal_id, change_id)])
    if missing:
        raise ValueError(f"The suggested rule was not applied: {missing[0]['reason']}")


def close_accepted_rule(
    session: Any, proposal_id: str, change_id: str, note: Optional[str] = None
) -> None:
    """Record that a suggested rule was accepted, after its preview was applied."""

    actor, _ = _author(session)
    _close_changes(
        session,
        {
            proposal_id: {
                change_id: {
                    "status": contract.CHANGE_ACCEPTED,
                    "decided_by": actor,
                    "decided_at": contract.utc_now(),
                    "decision_note": note,
                }
            }
        },
    )
    session._event("suggestions_accepted", {"changes": 1, "proposals": [proposal_id]})
    _save(session, "The review of the suggestions")


def reject_changes(
    session: Any, selection: Iterable[Tuple[str, str]], reason: Optional[str] = None
) -> Dict[str, Any]:
    """Reject suggested changes; the plan is unchanged and the record is kept."""

    state = _refresh(session)
    found, missing = _selection(state, selection)
    actor, _ = _author(session)
    at = contract.utc_now()
    rejected: Dict[str, Dict[str, Dict[str, Any]]] = {}
    for proposal, change in found:
        rejected.setdefault(proposal["proposal_id"], {})[change["change_id"]] = {
            "status": contract.CHANGE_REJECTED,
            "decided_by": actor,
            "decided_at": at,
            "decision_note": reason,
        }
    if rejected:
        _close_changes(session, rejected)
        session._event(
            "suggestions_rejected",
            {
                "changes": sum(len(v) for v in rejected.values()),
                "proposals": sorted(rejected),
                "reason": reason,
            },
        )
        _save(session, "The review of the suggestions")
    return {"rejected": sum(len(v) for v in rejected.values()), "not_rejected": missing}


def withdraw_proposal(session: Any, proposal_id: str) -> Dict[str, Any]:
    """Withdraw the open changes of a proposal (by anyone who can update the state)."""

    state = _refresh(session)
    proposal = state.get("proposals", proposal_id)
    if proposal is None:
        raise ValueError(f"No proposal {proposal_id!r}.")
    changes = [
        (
            dict(c, status=contract.CHANGE_WITHDRAWN)
            if c.get("status") == contract.CHANGE_OPEN
            else c
        )
        for c in proposal.get("changes") or []
    ]
    state.update(
        "proposals", proposal_id, changes=changes, status=contract.PROPOSAL_WITHDRAWN
    )
    session._event("proposal_withdrawn", {"proposal_id": proposal_id})
    _save(session, "The withdrawal")
    return proposal_summary(state.get("proposals", proposal_id))


# ---------------------------------------------------------------------------
# Comments and review requests
# ---------------------------------------------------------------------------
def add_comment(
    session: Any,
    subject: str,
    text: str,
    kind: str = "comment",
    author: Optional[Tuple[Optional[str], Dict[str, Any]]] = None,
    provenance: Optional[Dict[str, Any]] = None,
    save: bool = True,
    ask: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Add a comment (or a review request) on an operation, object, proposal or
    the whole migration (``subject="migration"``). Secrets in the text are redacted.

    ``ask`` makes a review request a delegated decision (see :func:`ask_person`)."""

    if kind not in COMMENT_KINDS:
        raise ValueError(f"kind must be one of {', '.join(COMMENT_KINDS)}.")
    try:
        subject = _text(subject, "The subject")
        text = _text(text, "The comment")
    except _Invalid as exc:
        raise ValueError(str(exc)) from None
    state = session._require_connected()
    name, identity = author or _author(session)
    record = contract.make_comment(
        state.migration["migration_id"],
        subject,
        redact_text(text)[0],
        name,
        identity,
        provenance if provenance is not None else session.provenance,
        kind=kind,
    )
    if ask is not None:
        record["ask"] = ask
    state.put("comments", record)
    if kind == "review_request" and ask is None:
        session._event(
            "review_requested", {"comment_id": record["comment_id"], "subject": subject}
        )
    if save:
        _save(session, "The comment")
    return record


def comments_by_subject(
    state: contract.MigrationState,
) -> Dict[str, List[Dict[str, Any]]]:
    result: Dict[str, List[Dict[str, Any]]] = {}
    for comment in sorted(
        state.records("comments"), key=lambda c: c.get("created_at") or ""
    ):
        result.setdefault(comment["subject"], []).append(comment)
    return result


def open_review_requests(state: contract.MigrationState) -> List[Dict[str, Any]]:
    return sorted(
        (
            c
            for c in state.records("comments")
            if c.get("kind") == "review_request" and not c.get("resolved_by")
        ),
        key=lambda c: c.get("created_at") or "",
        reverse=True,
    )


def resolve_review_request(session: Any, comment_id: str) -> Dict[str, Any]:
    state = _refresh(session)
    if state.get("comments", comment_id) is None:
        raise ValueError(f"No review request {comment_id!r}.")
    actor, _ = _author(session)
    record = state.update(
        "comments", comment_id, resolved_by=actor, resolved_at=contract.utc_now()
    )
    _save(session, "The review request")
    return record


# ---------------------------------------------------------------------------
# Asking a person to decide, or to review a choice (FR-44)
# ---------------------------------------------------------------------------
ASK_MODES = ("decide", "review", "run")
ASK_ACTIONS = (
    "decided",
    "confirmed",
    "withdrawn",
    "ran",
    "done",
    "sent_back",
    "declined",
)
# Hand off (run mode): who decides what is still open before the run.
HANDOFF_DECIDE = ("me", "them")


def ask_person(
    session: Any,
    subject: str,
    assignee: Dict[str, Any],
    mode: str = "decide",
    note: Optional[str] = None,
    op_ids: Optional[Iterable[str]] = None,
    label: Optional[str] = None,
    value: Any = None,
    value_label: Optional[str] = None,
    due: Optional[str] = None,
    decide: Optional[str] = None,
    extra: Optional[Dict[str, Any]] = None,
) -> Tuple[Dict[str, Any], Optional[Dict[str, Any]]]:
    """Ask a person to make one decision, or to review the asker's choice.

    The operations of the decision are assigned to the person (an ordinary
    assignment, AC-44.1 to AC-44.6: it grants no access and is no approval), and a
    review request records who asked whom, what for, the note and the asker's
    choice. It is answered when anyone records the decision (:func:`resolve_ask`).

    Parameters
    ----------
    subject : str
        What is decided: a Worklist decision (``worklist|<id>``), an operation or
        an object.
    assignee : dict
        ``{"actor": name}`` and/or ``{"principal": {"object_id", "tenant_id",
        "type", "name", "upn"}}`` from :meth:`MigrationSession.people`.
    mode : str, default="decide"
        ``decide`` (the person decides), ``review`` (they confirm or change
        ``value``) or ``run`` (they approve and run ``op_ids`` under their own
        identity, for example where the asker cannot write).
    note : str, default=None
        A message for the person.
    op_ids : typing.Iterable[str], default=None
        The operations the decision covers; they are assigned to the person.
    label : str, default=None
        What the decision is about, in words.
    value, value_label : default=None
        The asker's choice (``review``), as recorded and in words.
    due : str, default=None
        When the asker needs it by (an ISO date), shown to both.
    decide : str, default=None
        A hand off (``run``) with open decisions: ``me`` (the asker decides them
        first, then the person runs) or ``them`` (the person decides and runs).
    extra : dict, default=None
        More fields recorded on the request (for example what it returns).

    Returns
    -------
    tuple
        The review request record, and the plan after the assignment (None
        without operations).
    """

    if mode not in ASK_MODES:
        raise ValueError(f"mode must be one of {', '.join(ASK_MODES)}.")
    principal = assignee.get("principal") or None
    actor = assignee.get("actor") or (principal_label(principal) if principal else None)
    if not actor:
        raise ValueError("Say who is asked.")
    _require_reachable(actor, principal)
    if mode == "review" and value is None:
        raise ValueError("A review needs the choice to review.")
    op_ids = [str(o) for o in op_ids or []]
    if mode == "run" and not op_ids:
        raise ValueError("Say which operations to run.")
    if decide is not None and decide not in HANDOFF_DECIDE:
        raise ValueError(f"decide must be one of {', '.join(HANDOFF_DECIDE)}.")
    due = str(due).strip()[:10] if due else None
    plan = None
    if op_ids:
        plan = session.assign(
            op_ids,
            actor=actor if principal is None else None,
            principal=principal,
            reason=note,
        )
    identity = None
    if principal:
        identity = {
            k: principal.get(k)
            for k in ("tenant_id", "object_id", "type", "name", "upn")
        }
        identity["tenant_id"] = identity.get("tenant_id") or (
            session.connection or {}
        ).get("tenant_id")
    text = (note or "").strip() or (
        f"Please review my choice: {value_label or value}."
        if mode == "review"
        else (
            "Please approve and run these operations."
            if mode == "run"
            else "Please make this decision."
        )
    )
    record = add_comment(
        session,
        subject,
        text,
        kind="review_request",
        ask={
            "mode": mode,
            "assignee": {"actor": actor, "principal": identity},
            "label": label,
            "ops": len(op_ids),
            "value": value,
            "value_label": value_label,
            "note": bool((note or "").strip()),
            # What to run (the operations are only kept for a run).
            **({"op_ids": op_ids} if mode == "run" else {}),
            **({"due": due} if due else {}),
            **({"decide": decide} if decide and mode == "run" else {}),
            **(extra or {}),
        },
        save=False,
    )
    session._event(
        "decision_delegated",
        {
            "comment_id": record["comment_id"],
            "subject": subject,
            "mode": mode,
            "to": actor,
            "operations": len(op_ids),
        },
    )
    _save(session, "The request")
    return record, plan


def asks(state: contract.MigrationState) -> List[Dict[str, Any]]:
    """Delegated decisions, newest first."""

    return sorted(
        (c for c in state.records("comments") if c.get("ask")),
        key=lambda c: c.get("created_at") or "",
        reverse=True,
    )


def asked_of(comment: Dict[str, Any], identity: Dict[str, Any]) -> bool:
    """Whether a delegated decision asks this person (tenant and object ID; a name
    only for a person typed in by name; never a group member, AC-44.7)."""

    assignee = (comment.get("ask") or {}).get("assignee") or {}
    return assignment_matches(
        {"actor": assignee.get("actor"), "principal": assignee.get("principal")},
        identity,
    )


def resolve_ask(
    session: Any,
    comment_id: str,
    action: str = "decided",
    value_label: Optional[str] = None,
    save: bool = True,
    outcomes: Optional[Dict[str, int]] = None,
    note: Optional[str] = None,
) -> Dict[str, Any]:
    """Record that a delegated decision was answered: ``decided`` (a value was
    applied), ``confirmed`` (the asker's choice was accepted), ``ran`` (the asked
    operations were run; ``outcomes`` counts them by outcome), ``done`` (the person
    asked marked it done), ``withdrawn``, or, for a hand off, ``sent_back`` or
    ``declined`` (see :func:`return_ask`; ``note`` says why)."""

    if action not in ASK_ACTIONS:
        raise ValueError(f"action must be one of {', '.join(ASK_ACTIONS)}.")
    state = _refresh(session)
    record = state.get("comments", comment_id)
    if record is None or not record.get("ask"):
        raise ValueError(f"No request {comment_id!r}.")
    if record.get("resolved_by"):
        return record
    actor, identity = _author(session)
    now = contract.utc_now()
    ask = record["ask"]
    record = state.update(
        "comments",
        comment_id,
        resolved_by=actor,
        resolved_at=now,
        resolution={
            "action": action,
            "by": actor,
            "by_identity": identity,
            "at": now,
            "value_label": value_label
            or (ask.get("value_label") if action == "confirmed" else None),
            "provenance": session.provenance,
            **({"outcomes": outcomes} if outcomes else {}),
            **({"note": redact_text(note.strip())[0]} if (note or "").strip() else {}),
        },
    )
    session._event(
        "delegation_answered",
        {
            "comment_id": comment_id,
            "subject": record["subject"],
            "action": action,
            "asked_by": record.get("author"),
        },
    )
    if save:
        _save(session, "The answer")
    return record


def _require_reachable(actor: str, principal: Optional[Dict[str, Any]]) -> None:
    """Refuse a request nobody can receive.

    Requests are matched by tenant and object ID, or by user principal name; a
    display name alone never matches anyone, so the work would be stranded.
    """

    if not (principal and principal.get("object_id")) and not upn_in(actor):
        raise ValueError(
            f"'{actor}' could not be matched to a person, so nothing was handed off. "
            "Pick them from the list, or type their email (user principal name)."
        )


def _assignee(
    session: Any, assignee: Dict[str, Any]
) -> Tuple[str, Optional[Dict[str, Any]], Optional[Dict[str, Any]]]:
    """``(name, principal, recorded identity)`` of whom a request is for."""

    principal = assignee.get("principal") or None
    actor = assignee.get("actor") or (principal_label(principal) if principal else None)
    if not actor:
        raise ValueError("Say who is asked.")
    _require_reachable(actor, principal)
    identity = None
    if principal:
        identity = {
            k: principal.get(k)
            for k in ("tenant_id", "object_id", "type", "name", "upn")
        }
        identity["tenant_id"] = identity.get("tenant_id") or (
            session.connection or {}
        ).get("tenant_id")
    return actor, principal, identity


def _open_ask(session: Any, comment_id: str) -> Dict[str, Any]:
    record = _refresh(session).get("comments", comment_id)
    if record is None or not record.get("ask"):
        raise ValueError(f"No request {comment_id!r}.")
    if record.get("resolved_by"):
        raise ValueError("That request is already closed.")
    return record


def _blocked_at_finish(
    state: contract.MigrationState, record: Dict[str, Any]
) -> List[Tuple[Dict[str, Any], Dict[str, Any]]]:
    """The blocked outcomes when this handoff finished, not a later retry."""

    resolution = record.get("resolution") or {}
    finished_at = resolution.get("at")
    if resolution.get("action") != "ran" or not finished_at:
        return []
    blocked = []
    for op_id in (record.get("ask") or {}).get("op_ids") or []:
        task = state.get("tasks", op_id) or {}
        outcome = next(
            (
                o
                for o in reversed(task.get("outcomes") or [])
                if o.get("at") and o["at"] <= finished_at
            ),
            {},
        )
        if outcome.get("status") == contract.BLOCKED:
            blocked.append((task, outcome))
    return blocked


def reassign_ask(
    session: Any,
    comment_id: str,
    assignee: Dict[str, Any],
    note: Optional[str] = None,
) -> Tuple[Dict[str, Any], Optional[Dict[str, Any]]]:
    """Give an open request to someone else: its operations are assigned to them
    (an ordinary assignment: no access, no approval) and the request records who had
    it. Returns the request and the plan after the assignment (None without
    operations)."""

    record = _open_ask(session, comment_id)
    actor, principal, identity = _assignee(session, assignee)
    ask = record["ask"]
    op_ids = list(ask.get("op_ids") or [])
    plan = None
    if op_ids:
        plan = session.assign(
            op_ids,
            actor=actor if principal is None else None,
            principal=principal,
            reason=note,
        )
    before = (ask.get("assignee") or {}).get("actor")
    record = session.state.update(
        "comments",
        comment_id,
        ask=dict(
            ask,
            assignee={"actor": actor, "principal": identity},
            reassigned=list(ask.get("reassigned") or [])
            + [{"from": before, "at": contract.utc_now()}],
        ),
    )
    session._event(
        "delegation_reassigned",
        {"comment_id": comment_id, "from": before, "to": actor},
    )
    _save(session, "The request")
    return record, plan


def return_ask(
    session: Any,
    comment_id: str,
    action: str,
    note: Optional[str] = None,
    op_ids: Optional[Iterable[str]] = None,
) -> Tuple[Dict[str, Any], Optional[Dict[str, Any]]]:
    """The person a hand off was given to sends it back (``sent_back``, optionally
    naming the changes) or declines it (``declined``, with a reason).

    The hand off is closed with the note, and what was not applied (or the named
    changes) goes back to the person who handed it off: assigned to them, under
    their Asked of you. After a run, only changes still blocked by that run can
    go back; its original result is preserved. Returns the new request back and
    the plan after it."""

    if action not in ("sent_back", "declined"):
        raise ValueError("action must be sent_back or declined.")
    state = _refresh(session)
    record = state.get("comments", comment_id)
    if record is None or not record.get("ask"):
        raise ValueError(f"No request {comment_id!r}.")
    ask = record["ask"]
    if ask.get("mode") != "run":
        raise ValueError("Only a hand off to run can be sent back or declined.")
    if action == "declined" and not (note or "").strip():
        raise ValueError("Say why you decline it.")
    asked = list(ask.get("op_ids") or [])
    finished = bool(record.get("resolved_by"))
    if finished:
        if (
            action != "sent_back"
            or (record.get("resolution") or {}).get("action") != "ran"
        ):
            raise ValueError("That request is already closed.")
        if not asked_of(record, session._actor_identity()):
            raise ValueError("Only the person given this request can send it back.")
        if any(
            (c["ask"].get("returned") or {}).get("from") == comment_id
            for c in asks(state)
        ):
            raise ValueError("The blocked changes have already been sent back.")
        asked = [
            t["task_id"]
            for t, outcome in _blocked_at_finish(state, record)
            if (t.get("outcomes") or [])[-1] == outcome
        ]
    left = [
        o
        for o in asked
        if (state.get("tasks", o) or {}).get("status") != contract.APPLIED
    ]
    wanted = {str(o) for o in op_ids or []}
    back = [o for o in left if o in wanted] if wanted else left
    if finished and not back:
        raise ValueError(
            "No blocked changes from this run are still available to send back."
        )
    if not finished:
        resolve_ask(session, comment_id, action, save=False, note=note)
    author = record.get("author_identity") or {}
    principal = (
        {
            "object_id": author.get("object_id"),
            "tenant_id": author.get("tenant_id"),
            "type": "User",
            "name": record.get("author"),
        }
        if author.get("object_id")
        else None
    )
    by, _ = _author(session)
    verb = "sent back" if action == "sent_back" else "declined"
    subject_label = (
        f"{len(back):,} blocked change{'s' if len(back) != 1 else ''}"
        if finished
        else ask.get("label") or "your hand off"
    )
    new, plan = ask_person(
        session,
        record["subject"],
        {"actor": record.get("author") or "Someone", "principal": principal},
        mode="decide",
        note=(note or "").strip() or None,
        op_ids=back,
        label=f"{by or 'Someone'} {verb} {subject_label}",
        extra={
            "op_ids": back,
            "returned": {"action": action, "from": comment_id, "by": by},
        },
    )
    return new, plan


def migration_owner(state: contract.MigrationState) -> Dict[str, Any]:
    """Who runs the migration: recorded when it was created, else (older state) the
    creator's name."""

    migration = state.migration or {}
    owner = dict(migration.get("owner") or {})
    owner["actor"] = owner.get("actor") or migration.get("created_by")
    return owner


def is_owner(state: contract.MigrationState, identity: Dict[str, Any]) -> bool:
    owner = migration_owner(state)
    if owner.get("object_id") and identity.get("object_id"):
        return assignment_matches(
            {"actor": owner.get("actor"), "principal": owner}, identity
        )
    return (
        bool(owner.get("actor"))
        and str(owner["actor"]).lower() == str(identity.get("name") or "").lower()
    )


def comment_view(comment: Dict[str, Any]) -> Dict[str, Any]:
    provenance = comment.get("provenance") or {}
    return {
        "comment_id": comment["comment_id"],
        "subject": comment["subject"],
        "kind": comment.get("kind"),
        "text": comment.get("text"),
        "author": comment.get("author"),
        "agent": provenance.get("agent"),
        "via": provenance.get("via"),
        "created_at": comment.get("created_at"),
        "resolved_by": comment.get("resolved_by"),
        "ask": comment.get("ask"),
        "resolution": comment.get("resolution"),
    }
