"""The Policy views of Decide (FR-94) and the single policy approve in Run (AC-92.6).

Mixed into the widget controller. The browser holds a *draft* policy while the person
edits rules as sentences with chips; every edit is simulated over the current plan with
no write (AC-92.8). Nothing is recorded until Save. Rules decide; approving and
executing stay with the person (AC-92.14).
"""

from sempy_labs.migration._purview_to_fabric._timings import timed as _timed
import re
import time
from typing import Any, Dict, List, Optional

from sempy_labs.migration._purview_to_fabric import _policy as policy_rules

# Operations per page in By rule (AC-78.2).
BY_RULE_PAGE = 50
_FACT_TYPES = {k: v[0] for k, v in policy_rules.FACTS.items()}


def _slug(text: str) -> str:
    return (
        re.sub(r"[^a-z0-9]+", "-", str(text or "").casefold()).strip("-")[:60] or "rule"
    )


class PolicyMixin:
    """Mixed into the controller; uses ``self.session``, ``self.widget``, ``self.rows``."""

    open_policy_first: bool = True
    _policy_sim: Optional[Dict[str, Any]] = None
    _policy_byrule: Optional[Dict[str, Any]] = None

    # -- publishing -----------------------------------------------------------------------
    def _policy_plan(self) -> Optional[Dict[str, Any]]:
        session = self.session
        if session is None or session.state is None:
            return None
        plan = session.held_plan()
        if plan is None and getattr(self, "_ctx", None) is not None:
            plan = getattr(self._ctx, "plan", None)
        return plan

    def _publish_policy(self, **extra: Any) -> None:
        """The Policy view's data: bounded and aggregate (AC-94.7). A failure here is
        reported in the view and never stops the step that published the plan."""

        try:
            self._publish_policy_data(**extra)
        except Exception as exc:  # noqa: BLE001 - the Policy view shows why
            self.widget.policy = {"problem": f"{type(exc).__name__}: {exc}"}

    @_timed("publish.policy")
    def _publish_policy_data(self, **extra: Any) -> None:
        session = self.session
        if session is None or session.state is None or session.state.migration is None:
            return
        plan = self._policy_plan()
        if plan is None:
            return
        try:
            summary = session.policy_summary(plan)
        except Exception as exc:  # noqa: BLE001 - the view says why, Decide still works
            summary = {"adopted": False, "problem": str(exc), "counts": {}, "rules": []}
        counts = summary.get("counts") or {}
        worklist = (getattr(self.widget, "decide", None) or {}).get("worklist") or {}
        if (
            counts
            and worklist.get("rows") is not None
            and not (getattr(self.widget, "decide", None) or {}).get("stale")
        ):
            # One source for "decisions left": the Worklist's open cards when it is
            # current for this plan, so the strip, Home and Decide always agree.
            counts["decisions"] = worklist.get("left", counts.get("decisions", 0))
        value = session.policy_value()
        known = session.state.records("decisions")
        ever = any(d.get("choice") == policy_rules.ASPECT for d in known)
        from sempy_labs.migration._purview_to_fabric import _rules as rules
        from sempy_labs.migration._purview_to_fabric._mappings import (
            CONCEPT_TARGETS,
            LANDING_TARGETS,
        )

        manual = []
        ctx = getattr(self, "_ctx", None)
        if ctx is not None:
            for rule in rules.active_rules(ctx.decisions)[:50]:
                manual.append(
                    {
                        "id": rule["id"],
                        "name": rule["name"],
                        "criteria": rule.get("criteria"),
                        "action": rule.get("action"),
                    }
                )
        families = sorted(
            {
                policy_rules.slug_key(r.get("source"))
                for r in self.rows or []
                if r.get("kind") in ("create_shortcut", "create_mirror")
                and r.get("source")
            }
        )[:60]
        current = dict(getattr(self.widget, "policy", None) or {})
        data = {
            "adopted": summary.get("adopted"),
            "first": bool(
                self.open_policy_first and not summary.get("adopted") and not ever
            ),
            "problem": summary.get("problem"),
            "profile": summary.get("profile"),
            "label": summary.get("label"),
            "edits": summary.get("edits", 0),
            "mine": summary.get("mine", 0),
            "imported": summary.get("imported"),
            "update": summary.get("update"),
            "retired": summary.get("retired"),
            "counts": summary.get("counts") or {},
            "rules": summary.get("rules") or [],
            "conflicts": summary.get("conflicts") or [],
            "conflict_count": summary.get("conflict_count", 0),
            "checks": summary.get("checks") or [],
            "seconds": summary.get("seconds"),
            "mappings": summary.get("mappings"),
            "tag_budget": summary.get("tag_budget"),
            "value": value,
            "profiles": session.profiles(),
            "manual": manual,
            "facts": [
                [k, v[0], v[1]] for k, v in policy_rules.FACTS.items() if k != "type"
            ],
            "types": sorted(
                set(policy_rules._TYPES.values()) | {"destination", "concept"}
            ),
            "concepts": sorted(policy_rules.CONCEPTS),
            "outcomes": [
                [o, policy_rules.OUTCOME_TEXT[o]] for o in policy_rules.OUTCOMES
            ],
            "concept_targets": {k: list(v) for k, v in CONCEPT_TARGETS.items()},
            "landing_targets": list(LANDING_TARGETS),
            "families": families,
            "sim": self._policy_sim,
            "byrule": (
                self._byrule_page(
                    self._policy_byrule["rule"],
                    self._policy_byrule["offset"],
                    self._policy_byrule.get("query") or "",
                )
                if self._policy_byrule
                else None
            ),
            "exceptions": summary.get("exceptions") or {"count": 0, "rows": []},
        }
        for key in ("update_diff", "approve", "new_rule", "imported_draft"):
            if key in current:
                data[key] = current[key]
        data.update(extra)
        self.widget.policy = data

    # -- actions ----------------------------------------------------------------------------
    def policy_view(self, data: Dict[str, Any]) -> None:
        """Open or refresh the Policy view (light)."""

        self._publish_policy()

    def policy_adopt(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        profile_id = str(data.get("profile") or "microsoft-default")
        started = time.perf_counter()
        plan = session.adopt_profile(profile_id)
        self._policy_sim = None
        self._publish_plan(plan)
        profile = policy_rules.get_profile(profile_id)
        counts = (getattr(self.widget, "policy", None) or {}).get("counts") or {}
        self._status(
            f"Adopted {profile['name']} {profile['version']}: {_left_text(counts)}, "
            f"{counts.get('settled', 0):,} settled, {counts.get('deferred', 0):,} "
            f"deferred, {counts.get('hidden', 0):,} hidden "
            f"({time.perf_counter() - started:.1f} s). Nothing is approved "
            "or written: rules decide, you approve.",
            "success",
        )

    def policy_simulate(self, data: Dict[str, Any]) -> None:
        """Evaluate a draft with no write (light, AC-92.8)."""

        session = self._require_session()
        draft = data.get("draft")
        try:
            sim = session.simulate_policy(draft, plan=self._policy_plan())
        except policy_rules.PolicyError as exc:
            self._policy_sim = {"error": exc.reasons, "seq": data.get("sim_seq")}
            self._publish_policy()
            return
        self._policy_sim = {
            "counts": sim["counts"],
            "diff": sim["diff"],
            "rules": [
                {
                    k: r[k]
                    for k in (
                        "id",
                        "matches",
                        "applies",
                        "wins",
                        "groups",
                        "also",
                        "exceptions",
                        "conflicts",
                    )
                }
                for r in sim["rules"]
            ],
            "conflict_count": sim["conflict_count"],
            "new_workspaces": sim["new_workspaces"],
            "seconds": sim["seconds"],
            "seq": data.get("sim_seq"),
        }
        self._publish_policy()

    def policy_save(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        try:
            plan = session.save_policy(data.get("draft") or {})
        except policy_rules.PolicyError as exc:
            self._status("The policy was not saved: " + "; ".join(exc.reasons), "error")
            return
        self._policy_sim = None
        self._publish_plan(plan)
        counts = (getattr(self.widget, "policy", None) or {}).get("counts") or {}
        self._status(
            f"Policy saved: {_left_text(counts)}, {counts.get('settled', 0):,} "
            f"settled, {counts.get('deferred', 0):,} deferred, "
            f"{counts.get('hidden', 0):,} hidden. Approvals of operations it changed "
            "no longer apply.",
            "success",
        )

    def policy_reset(self, data: Dict[str, Any]) -> None:
        """Reset to profile: the person's edits of profile rules and mappings are
        removed; their own rules stay."""

        session = self._require_session()
        value = session.policy_value() or {}
        if not (value.get("profile") or {}).get("id"):
            self._status("No profile is adopted.", "error")
            return
        value = dict(value, edits={}, mappings={})
        plan = session.save_policy(value, reason="Reset to profile")
        self._policy_sim = None
        self._publish_plan(plan)
        self._status("The profile's rules apply as shipped again.", "success")

    def policy_clear(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        plan = session.clear_policy()
        self._policy_sim = None
        self._publish_plan(plan)
        self._status(
            "No profile is adopted: the plan is built by the recommender alone.",
            "success",
        )

    def policy_export(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        compiled = session.policy()
        if compiled is None:
            self._status("Adopt a profile first.", "error")
            return
        text = policy_rules.export(compiled, name=data.get("name"))
        self._send_csv(text, f"p2f-policy-{_slug(compiled.label)}.yaml", kind="policy")
        self._status(
            "Policy exported. It holds the rules, mappings and structure only: no "
            "migration data and no secrets."
        )

    def policy_import(self, data: Dict[str, Any]) -> None:
        """Validate an imported profile as a draft (nothing is saved, AC-92.15)."""

        session = self._require_session()
        try:
            value = policy_rules.import_profile(str(data.get("text") or ""))
        except policy_rules.PolicyError as exc:
            self._publish_policy(imported_draft={"error": exc.reasons})
            self._status(
                "The profile was refused: " + "; ".join(exc.reasons[:5]), "error"
            )
            return
        sim = session.simulate_policy(value, plan=self._policy_plan())
        self._policy_sim = {
            "counts": sim["counts"],
            "diff": sim["diff"],
            "rules": [],
            "conflict_count": sim["conflict_count"],
            "new_workspaces": sim["new_workspaces"],
            "seconds": sim["seconds"],
        }
        self._publish_policy(imported_draft={"value": value})
        self._status(
            f"Imported '{value['imported']['name']}' as a draft with "
            f"{len(value['user_rules'])} rule(s). Review the simulation, then Save.",
            "success",
        )

    def policy_update_preview(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        found = session.profile_update_diff(plan=self._policy_plan())
        self._publish_policy(
            update_diff=(
                {
                    "version": found["version"],
                    "counts": found["counts"],
                    "diff": found["diff"],
                }
                if found
                else None
            )
        )

    def policy_update_adopt(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        value = session.policy_value() or {}
        profile_id = (value.get("profile") or {}).get("id")
        if not profile_id:
            self._status("No profile is adopted.", "error")
            return
        plan = session.adopt_profile(profile_id)
        self._publish_plan(plan)
        self._publish_policy(update_diff=None)
        self._status(
            "The profile's update is adopted; your edits and rules stay.", "success"
        )

    def policy_exception(self, data: Dict[str, Any]) -> None:
        """Make exception: the person's own decision instead of the rule's (AC-92.9)."""

        session = self._require_session()
        op_id = str(data.get("op_id") or "")
        aspect = data.get("aspect") or None
        plan = session.make_exception(op_id, aspect, data.get("value"))
        self._publish_plan(plan)
        self._status(
            "Recorded as your own decision: the policy no longer decides it.", "success"
        )

    def policy_reset_op(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        op_id = str(data.get("op_id") or "")
        plan = session.reset_to_policy(op_id, data.get("aspect") or None)
        self._publish_plan(plan)
        self._status("Reset to policy: the rule decides it again.", "success")

    def policy_byrule(self, data: Dict[str, Any]) -> None:
        """One rule's operations, paged, each with why (light, AC-94.4)."""

        self._policy_byrule = self._byrule_page(
            str(data.get("rule") or ""),
            max(0, int(data.get("offset") or 0)),
            str(data.get("query") or ""),
        )
        self._publish_policy()

    def _byrule_page(self, rule_id: str, offset: int, query: str) -> Dict[str, Any]:
        """The operations a rule decided (it won), and how many more it matched that a
        higher-ranked rule decided instead."""

        folded = query.casefold()
        found = []
        also = 0
        for row in self.rows or []:
            note = row.get("policy") or {}
            hidden = (row.get("review") or {}).get("rule")
            won = note.get("rule") == rule_id or hidden == rule_id
            if not won:
                also += rule_id in (note.get("rules") or [])
                continue
            if folded and folded not in str(row.get("title") or "").casefold():
                continue
            found.append(row)
        page = found[offset : offset + BY_RULE_PAGE]  # noqa: E203
        return {
            "rule": rule_id,
            "offset": offset,
            "total": len(found),
            "also": also,
            "query": query,
            "rows": [
                {
                    "op_id": r["op_id"],
                    "title": r.get("title"),
                    "kind": r.get("kind"),
                    "status": r.get("status"),
                    "source_label": r.get("source_label"),
                    "destination_label": r.get("destination_label"),
                    "policy": r.get("policy"),
                    "review": r.get("review"),
                    "decided_by": r.get("decided_by"),
                }
                for r in page
            ],
        }

    def policy_rule_from(self, data: Dict[str, Any]) -> None:
        """A draft rule from a Worklist card no rule covers (light, AC-94.3)."""

        row_id = str(data.get("id") or "")
        members = (getattr(self, "_wl_members", None) or {}).get(row_id) or []
        rule = draft_rule(row_id, members, data.get("label"))
        if rule is None:
            self._status("No rule can be made from this card.", "error")
            return
        self._publish_policy(new_rule=rule)

    def policy_make_automatic(self, data: Dict[str, Any]) -> None:
        """A manual group rule (FR-73) as a draft policy rule of the person's own."""

        from sempy_labs.migration._purview_to_fabric import _rules as rules

        ctx = getattr(self, "_ctx", None)
        found = next(
            (
                r
                for r in (rules.active_rules(ctx.decisions) if ctx else [])
                if r["id"] == data.get("id")
            ),
            None,
        )
        rule = automatic_rule(found) if found else None
        if rule is None:
            self._status(
                "This rule's action cannot run automatically; keep it manual.", "error"
            )
            return
        self._publish_policy(new_rule=rule)

    def policy_approve_preview(self, data: Dict[str, Any]) -> None:
        """What "Approve settled by policy" covers (light, AC-92.6)."""

        session = self._require_session()
        digest = session.settled_by_policy(self._policy_plan())
        self._publish_policy(
            approve={
                k: v for k, v in digest.items() if k not in ("fingerprints", "op_ids")
            }
        )

    def policy_approve(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        try:
            result = session.approve_settled(
                plan=self._policy_plan(),
                expected_digest=data.get("digest"),
                confirm=bool(data.get("confirm")),
            )
        except (
            Exception
        ) as exc:  # noqa: BLE001 - shown as the reason nothing was approved
            self._publish_policy(approve=None)
            self._status(str(exc), "error")
            return
        approved = len(result.get("operations") or {})
        self._publish_policy(approve=None)
        self._publish_approvals()
        self._publish_policy(approve=None)
        self._status(
            f"Approved {approved:,} operation(s) settled by policy, under your identity. "
            "Execute runs them.",
            "success",
        )


def draft_rule(
    row_id: str, members: List[Dict[str, Any]], label: Optional[str] = None
) -> Optional[Dict[str, Any]]:
    """A rule that decides what one Worklist card asks, for its items."""

    if row_id.startswith("defer."):
        concept = row_id.split(".", 1)[1]
        mapping = {
            "glossary_terms": "glossary_term",
            "classifications": "classification",
            "data_products": "data_product",
            "critical_data_elements": "cde",
        }
        if concept not in mapping:
            return None
        return {
            "id": f"my-defer-{_slug(concept)}",
            "title": f"Keep {concept.replace('_', ' ')} for later",
            "outcome": "defer",
            "when": {"type": "concept", "concept": mapping[concept]},
            "then": {},
        }
    if not members:
        return None
    types = sorted({policy_rules.type_of(m.get("kind")) for m in members})
    accounts = sorted({m.get("account") for m in members if m.get("account")})
    when: Dict[str, Any] = {"type": types[0] if len(types) == 1 else types}
    if len(accounts) == 1:
        when["account"] = accounts[0]
    name = label or (accounts[0] if len(accounts) == 1 else types[0])
    if row_id.startswith("curate."):
        when["curated"] = False
        return {
            "id": f"my-defer-uncurated-{_slug(name)}",
            "title": f"Defer what nobody curates in {name}",
            "outcome": "defer",
            "when": when,
            "then": {},
        }
    aspects = {
        str(i.get("aspect"))
        for m in members
        for i in m.get("inputs") or []
        if not i.get("value")
    }
    then: Dict[str, Any] = (
        {"accept": "connection"}
        if "connection" in aspects
        else {"accept": "recommendation"}
    )
    verb = (
        "Use the matching connection"
        if "connection" in aspects
        else "Accept the recommendation"
    )
    return {
        "id": f"my-{_slug(verb)}-{_slug(name)}",
        "title": f"{verb} for {name}",
        "outcome": "decide",
        "when": when,
        "then": then,
    }


def automatic_rule(rule: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """A manual group rule (FR-73) as a policy rule, when its action can be one."""

    criteria = rule.get("criteria") or {}
    action = rule.get("action") or {}
    when: Dict[str, Any] = {}
    if criteria.get("kind"):
        when["kind"] = criteria["kind"]
    if criteria.get("account"):
        when["account"] = criteria["account"]
    if criteria.get("source"):
        when["source"] = criteria["source"]
    if criteria.get("disposition"):
        when["disposition"] = criteria["disposition"]
    if criteria.get("query"):
        when["name"] = {"contains": criteria["query"]}
    intent = action.get("intent")
    outcome, then = "decide", {}
    if intent == "choice" and action.get("aspect"):
        then = {"choice": {"aspect": action["aspect"], "value": action.get("value")}}
    elif intent == "review" and isinstance(action.get("value"), dict):
        status = action["value"].get("status")
        if status not in ("deferred", "excluded"):
            return None
        outcome = "defer" if status == "deferred" else "hide"
    elif intent in ("wave", "priority"):
        then = {intent: action.get("value")}
    else:
        return None
    return {
        "id": f"my-{_slug(rule.get('name'))}",
        "title": str(rule.get("name") or "My rule"),
        "outcome": outcome,
        "when": when,
        "then": then,
    }


def _left_text(counts: Dict[str, Any]) -> str:
    """ "N decisions left (covering M operations)": decisions, not operations."""

    decisions = counts.get("decisions", counts.get("left", 0)) or 0
    ops = counts.get("left", 0) or 0
    text = f"{decisions:,} decision{'' if decisions == 1 else 's'} left"
    if ops:
        text += f" (covering {ops:,} operation{'' if ops == 1 else 's'})"
    return text
