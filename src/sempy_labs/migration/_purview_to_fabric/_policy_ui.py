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
    _policy_preview: Optional[List[Dict[str, Any]]] = None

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
            failure: Dict[str, Any] = {
                "problem": f"{type(exc).__name__}: {exc}",
                "plan_id": (self._policy_plan() or {}).get("plan_id"),
                "failed": True,
            }
            try:
                failure["profiles"] = self.session.profiles()
            except Exception:  # noqa: BLE001 - the problem above is what matters
                pass
            self.widget.policy = failure

    @_timed("publish.policy")
    def _publish_policy_data(self, **extra: Any) -> None:
        session = self.session
        if session is None or session.state is None or session.state.migration is None:
            return
        plan = self._policy_plan()
        value = session.policy_value()
        try:
            if plan is None:
                # The document is configuration, not a plan. It can be read even
                # when the saved plan is stale or its pages are still opening.
                policy = session.policy()
                ref = (value or {}).get("profile") or {}
                summary = {
                    "adopted": policy is not None,
                    "problem": session.policy_problem,
                    "profile": {k: v for k, v in ref.items() if k != "snapshot"},
                    "label": policy.label if policy else None,
                    "edits": len((value or {}).get("edits") or {}),
                    "mine": len((value or {}).get("user_rules") or []),
                    "imported": (value or {}).get("imported"),
                    "rules": policy_rules.rules_view(policy, None) if policy else [],
                    "mappings": policy.mappings if policy else None,
                    "update": (
                        policy_rules.update_of(ref)
                        if ref.get("id") in policy_rules.shipped()
                        else None
                    ),
                }
            else:
                summary = session.policy_summary(plan)
        except Exception as exc:  # noqa: BLE001 - the view says why, Decide still works
            summary = {"adopted": False, "problem": str(exc), "counts": {}, "rules": []}
        counts = summary.get("counts") or {}
        decision_reach, decision_overrides = {}, {}
        for row in self.rows or []:
            rule_id = (row.get("policy") or {}).get("rule")
            source = row.get("decision_source")
            if source in ("your_rules", "profile_rules") and not row.get("rule"):
                decision_reach[rule_id] = decision_reach.get(rule_id, 0) + 1
            elif source == "you" and row.get("overrides_rule"):
                overridden = row["overrides_rule"]
                decision_overrides[overridden] = (
                    decision_overrides.get(overridden, 0) + 1
                )
        for rule in summary.get("rules") or []:
            rule["decision_reach"] = decision_reach.get(rule["id"], 0)
            rule["decision_overrides"] = decision_overrides.get(rule["id"], 0)
        worklist = (getattr(self.widget, "decide", None) or {}).get("worklist") or {}
        if (
            counts
            and worklist.get("rows") is not None
            and not (getattr(self.widget, "decide", None) or {}).get("stale")
        ):
            # One source for "decisions left": the Worklist's open cards when it is
            # current for this plan, so the strip, Home and Decide always agree.
            counts["decisions"] = worklist.get("left", counts.get("decisions", 0))
        # What the strip shows: a simulation is the change from here.
        self._policy_shown = dict(counts)
        known = session.state.records("decisions")
        ever = any(d.get("choice") == policy_rules.ASPECT for d in known)
        from sempy_labs.migration._purview_to_fabric import _rules as rules
        from sempy_labs.migration._purview_to_fabric._mappings import (
            ACCESS_ROLES,
            ACCESS_DEFAULTS,
            DOMAIN_ACCESS_ROLES,
            WORKSPACE_ACCESS_ROLES,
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
        from sempy_labs.migration._purview_to_fabric._decision_flow import (
            repeated_choices,
        )
        from sempy_labs.migration._purview_to_fabric import _template
        from sempy_labs.migration._purview_to_fabric._planning import Decisions

        architecture = _template.Template.of(Decisions(session.state, policy=False))
        structure = architecture.view()
        effective_policy = session.policy()
        profile = (effective_policy.profile or {}) if effective_policy else {}
        profile_defaults = dict(_template.DEFAULTS, **(profile.get("structure") or {}))
        for field in structure["fields"]:
            field["default"] = profile_defaults[field["key"]]
        data = {
            "plan_id": (plan or {}).get("plan_id"),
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
            "reach_pending": plan is None,
            "structure": structure,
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
            "access_roles": ACCESS_ROLES,
            "access_defaults": ACCESS_DEFAULTS,
            "domain_access_roles": list(DOMAIN_ACCESS_ROLES),
            "workspace_access_roles": list(WORKSPACE_ACCESS_ROLES),
            "access_inventory": [
                {
                    "entity": e["entity"],
                    "status": e["status"],
                    "detail": e.get("detail"),
                }
                for e in session.state.records(
                    "extractions",
                    snapshot_id=(session.state.latest_snapshot() or {}).get(
                        "snapshot_id"
                    ),
                )
                if e["entity"] in ("metadata_policies", "policies")
            ],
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
            "your_decisions": sum(
                r.get("decision_source") == "you" for r in self.rows or []
            ),
            "repeated_choices": repeated_choices(self.rows or []),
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
        profile = policy_rules.get_profile(profile_id)
        total = len(self.rows or [])
        # Re-planning every change under the profile's rules takes a while on a large
        # estate: each step is named in the progress pill, so it never looks frozen.
        self._report_stage(
            f"Using {profile['name']}: applying its rules"
            + (f" to {total:,} changes" if total else "")
        )
        plan = session.adopt_profile(profile_id)
        self._policy_sim = None
        self._template_draft = None
        self._report_stage(f"Using {profile['name']}: showing the new outcomes")
        self._publish_plan(plan)
        counts = (getattr(self.widget, "policy", None) or {}).get("counts") or {}
        self._status(
            f"Adopted {profile['name']} {profile['version']}: {_left_text(counts)}, "
            f"{_outcome_count(counts, 'automatic'):,} automatic, "
            f"{_outcome_count(counts, 'later'):,} later, "
            f"{_outcome_count(counts, 'skipped'):,} skipped "
            f"({time.perf_counter() - started:.1f} s). Nothing is approved "
            "or written: rules decide, you approve.",
            "success",
        )

    def policy_simulate(self, data: Dict[str, Any]) -> None:
        """Evaluate a draft with no write (light, AC-92.8)."""

        session = self._require_session()
        draft = dict(data.get("draft") or {})
        structure = draft.pop("_structure", None)
        if structure is not None:
            from sempy_labs.migration._purview_to_fabric import _template

            problem = _template.validate(structure)
            if problem:
                self._policy_sim = {"error": [problem], "seq": data.get("sim_seq")}
                self._publish_policy()
                return
        try:
            sim = session.simulate_policy(draft, plan=self._policy_plan())
        except policy_rules.PolicyError as exc:
            self._policy_sim = {"error": exc.reasons, "seq": data.get("sim_seq")}
            self._publish_policy()
            return
        sim["counts"] = rebase_counts(
            sim.get("counts") or {},
            sim.get("baseline") or {},
            getattr(self, "_policy_shown", None),
        )
        self._policy_preview = sim.get("changes") or []
        self._policy_sim = {
            "changes": self._policy_preview[:BY_RULE_PAGE],
            "changes_total": len(self._policy_preview),
            "changes_offset": 0,
            "changes_page": BY_RULE_PAGE,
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
        if structure is not None:
            self._template_draft = dict(_template.DEFAULTS, **structure)
            self._publish_view("groups")
        self._publish_policy()

    def policy_preview(self, data: Dict[str, Any]) -> None:
        """Page the current no-write draft preview; never apply its decisions."""

        if not self._policy_sim or data.get("sim_seq") != self._policy_sim.get("seq"):
            return
        rows = self._policy_preview or []
        offset = min(max(0, int(data.get("offset") or 0)), max(0, len(rows) - 1))
        offset -= offset % BY_RULE_PAGE
        end = offset + BY_RULE_PAGE
        self._policy_sim.update(changes=rows[offset:end], changes_offset=offset)
        self._publish_policy()

    def policy_save(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        draft = dict(data.get("draft") or {})
        structure = draft.pop("_structure", None)
        try:
            if structure is None:
                plan = session.save_policy(draft)
            else:
                from sempy_labs.migration._purview_to_fabric import _template

                problem = _template.validate(structure)
                if problem:
                    raise policy_rules.PolicyError([problem])
                clean = policy_rules.validate_policy(draft)
                plan = session.decide_many(
                    [
                        (policy_rules.SUBJECT, policy_rules.ASPECT, clean),
                        (
                            _template.SUBJECT,
                            _template.ASPECT,
                            {
                                k: v
                                for k, v in structure.items()
                                if _template.DEFAULTS.get(k) != v
                            },
                        ),
                    ],
                    reason="Policy and structure saved",
                )
        except policy_rules.PolicyError as exc:
            self._status("The policy was not saved: " + "; ".join(exc.reasons), "error")
            return
        self._policy_sim = None
        self._template_draft = None
        self._publish_plan(plan)
        counts = (getattr(self.widget, "policy", None) or {}).get("counts") or {}
        self._status(
            f"Policy saved: {_left_text(counts)}, "
            f"{_outcome_count(counts, 'automatic'):,} automatic, "
            f"{_outcome_count(counts, 'later'):,} later, "
            f"{_outcome_count(counts, 'skipped'):,} skipped. Approvals of changes it "
            "edited no longer apply.",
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
        self._template_draft = None
        self._publish_plan(plan)
        self._status("The profile's rules apply as shipped again.", "success")

    def policy_clear(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        plan = session.clear_policy()
        self._policy_sim = None
        self._template_draft = None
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
        self._send_csv(
            text, f"pv2fab-policy-{_slug(compiled.label)}.yaml", kind="policy"
        )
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
                    "same_version": found["same_version"],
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
        self._template_draft = None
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
        if data.get("op_id"):
            members = [r for r in self.rows if r["op_id"] == data["op_id"]]
            row_id = str(data["op_id"])
        elif isinstance(data.get("selection"), dict):
            # Plan > Explore: "Make a rule from this filter" (the selected changes).
            members = self._selection_rows(data) or []
            row_id = "selection"
        rule = draft_rule(row_id, members, data.get("label"))
        answer = data.get("answer") or {}
        if rule is not None and answer.get("kind") == "group" and answer.get("aspect"):
            rule["then"] = {
                "choice": {"aspect": answer["aspect"], "value": answer.get("value")}
            }
            rule["title"] = (
                f"Use {answer.get('value')} for {data.get('label') or members[0].get('kind')}"
            )
            rule["id"] = (
                f"my-{_slug(members[0].get('kind') or 'choice')}-{_slug(answer['aspect'])}-{_slug(data.get('label') or row_id)}"
            )
        elif rule is not None and answer.get("kind") == "destination":
            # Keep stable-ID recommendation semantics, never turn a chosen
            # workspace's name into a rematching/creation fallback.
            rule["when"]["type"] = "destination"
            rule["then"] = {"accept": "recommendation"}
        if data.get("op_id") and members and members[0].get("choice") is not None:
            row = members[0]
            if rule is not None and row.get("choice_aspect"):
                rule["then"] = {
                    "choice": {"aspect": row["choice_aspect"], "value": row["choice"]}
                }
                rule["title"] = (
                    f"Use {row['choice']} for {data.get('label') or row.get('kind')}"
                )
        elif rule is not None and data.get("op_id") and members:
            row = members[0]
            if row.get("decision_aspect") and row.get("decision_value") is not None:
                rule["then"] = {
                    "choice": {
                        "aspect": row["decision_aspect"],
                        "value": row["decision_value"],
                    }
                }
                rule["title"] = (
                    f"Use your {row['decision_aspect']} decision for {row.get('kind')}"
                )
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
            f"Approved {approved:,} change(s) settled by policy, under your identity. "
            "Run them from Run.",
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
    access = [m for m in members if m.get("access_mapping")]
    if access:
        # Remember the exact governance role, Fabric role and destination, not
        # a blanket rule granting every future access recommendation.
        for key, values in (
            (
                "governance_role",
                {(m.get("access_mapping") or {}).get("role") for m in access},
            ),
            ("fabric_role", {m.get("fabric_role") for m in access}),
            ("access_target", {m.get("destination_label") for m in access}),
        ):
            if len(values) != 1 or None in values:
                return None
            when[key] = next(iter(values))
    if len(accounts) == 1:
        when["account"] = accounts[0]
    name = label or (accounts[0] if len(accounts) == 1 else types[0])
    if row_id.startswith("curate."):
        when["curated"] = False
        return {
            "id": f"my-defer-uncurated-{_slug(name)}",
            "title": f"Keep what nobody curates in {name} for later",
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


def _outcome_count(counts: Dict[str, Any], key: str) -> int:
    """One display outcome's count, as the strip shows it (``_outcomes``)."""

    from sempy_labs.migration._purview_to_fabric._outcomes import five_outcomes

    return next(o["count"] for o in five_outcomes(counts) if o["key"] == key)


def rebase_counts(
    simulated: Dict[str, Any],
    baseline: Dict[str, Any],
    shown: Optional[Dict[str, Any]],
) -> Dict[str, Any]:
    """A draft's counts as the strip would show them: what the strip shows now plus
    what the draft changes, the draft and the saved policy estimated alike. Without
    shown counts the estimate stands. (Live: the estimate counted a change Automatic
    that the plan counts Needs you, so every edit showed "1 -> 0", then 1 after Save.)
    """

    if not shown:
        return dict(simulated)
    result = dict(simulated)
    for key, value in simulated.items():
        if (
            isinstance(value, int)
            and not isinstance(value, bool)
            and isinstance(baseline.get(key, 0), int)
            and isinstance(shown.get(key, 0), int)
        ):
            result[key] = max(
                0, int(shown.get(key) or 0) + value - int(baseline.get(key) or 0)
            )
    return result


def _left_text(counts: Dict[str, Any]) -> str:
    """ "N open decisions (M changes)": decisions, not changes."""

    decisions = counts.get("decisions", counts.get("left", 0)) or 0
    ops = counts.get("left", 0) or 0
    text = f"{decisions:,} open decision{'' if decisions == 1 else 's'}"
    if ops:
        text += f" ({ops:,} change{'' if ops == 1 else 's'})"
    return text
