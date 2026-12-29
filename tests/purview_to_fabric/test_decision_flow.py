"""The approved decision flow uses persisted provenance, without changing planning."""

import copy

from sempy_labs.migration._purview_to_fabric._decision_flow import (
    decision_source,
    draft_changes,
    publish_decision,
    repeated_choices,
)
from sempy_labs.migration._purview_to_fabric._planning import Decisions
from sempy_labs.migration._purview_to_fabric._widget import is_ready, selection_digest
from tests.purview_to_fabric import happy_path as hp


def test_persisted_personal_decision_wins_and_reset_returns_to_the_rule():
    ctl, widget, _ = hp.controller()
    ctl.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    target = next(
        r
        for r in ctl.rows
        if (r.get("policy") or {}).get("rule") and r["status"] == "ready"
    )
    op_id, rule_id = target["op_id"], target["policy"]["rule"]
    assert decision_source(target) == "profile_rules"
    ctl.handle(
        {
            "action": "policy_exception",
            "op_id": op_id,
            "aspect": "review",
            "value": {"status": "deferred", "reason": "Our decision"},
        }
    )
    row = next(r for r in ctl.rows if r["op_id"] == op_id)
    assert decision_source(row) == "you"
    assert row["overrides_rule"] == rule_id
    assert row["decision_actor"]
    ctl.handle(
        {"action": "objects", "mode": "changes", "by": "you", "overrides": rule_id}
    )
    assert widget.objects["rows_total"] >= 1
    assert all(r["decision_source"] == "you" for r in widget.objects["rows"])
    ctl.handle({"action": "policy_reset_op", "op_id": op_id, "aspect": "review"})
    reset = next(r for r in ctl.rows if r["op_id"] == op_id)
    assert decision_source(reset) == "profile_rules"
    assert not reset["overrides_rule"]


def test_recommendation_is_never_attributed_to_a_person_without_a_record():
    ctl, _, _ = hp.controller()
    op = {
        "op_id": "unrecorded",
        "kind": "create_tag",
        "status": "ready",
        "choice": "suggested",
    }
    result = publish_decision(op, Decisions(ctl.session.state, policy=False))
    assert result["decision_source"] == "recommendation"
    assert result["decision_actor"] is None
    assert decision_source(op) == "recommendation"


def test_persisted_rule_winner_is_not_relabelled_as_a_person_by_another_rule():
    class RuleDecisions:
        def record(self, subject, aspect):
            if aspect == "reuse":
                return {
                    "choice": "reuse",
                    "destination": {"value": "same"},
                    "provenance": {"rule": {"id": "first", "name": "First rule"}},
                }
            return None

    row = {
        "op_id": "one",
        "status": "ready",
        "kind": "create_tag",
        "choice_aspect": "reuse",
        "rule": "First rule",
        "rule_exceptions": ["Another rule"],
        "policy": {"rule": "profile", "title": "A matched profile rule"},
    }
    assert publish_decision(row, RuleDecisions())["decision_source"] == "your_rules"


def test_same_rule_value_is_your_decision_but_only_different_value_overrides():
    ctl, widget, _ = hp.controller()
    ctl.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    target = next(r for r in ctl.rows if r["kind"] == "reuse_domain")
    op_id = target["op_id"]
    rule_id = target["policy"]["rule"]
    ctl.handle(
        {
            "action": "policy_exception",
            "op_id": op_id,
            "aspect": "reuse",
            "value": target["choice"],
        }
    )
    same = next(r for r in ctl.rows if r["op_id"] == op_id)
    assert same["decision_source"] == "you"
    assert same["overrides_rule"] is None
    assert any(
        r["rule"] == rule_id and not r["different"] for r in same["rule_opinions"]
    )
    rule = next(r for r in widget.policy["rules"] if r["id"] == rule_id)
    assert rule["decision_overrides"] == 0
    ctl.handle(
        {
            "action": "policy_exception",
            "op_id": op_id,
            "aspect": "reuse",
            "value": "defer",
        }
    )
    different = next(r for r in ctl.rows if r["op_id"] == op_id)
    assert different["decision_source"] == "you"
    assert different["overrides_rule"] == rule_id
    assert any(
        r["rule"] == rule_id and r["different"] for r in different["rule_opinions"]
    )
    rule = next(r for r in widget.policy["rules"] if r["id"] == rule_id)
    assert rule["decision_overrides"] == 1
    ctl.handle(
        {"action": "objects", "mode": "changes", "by": "you", "overrides": rule_id}
    )
    assert [r["key"] for r in widget.objects["rows"]] == [op_id]


def test_plan_filters_grouping_and_saved_views_preserve_the_change_view():
    ctl, widget, _ = hp.controller()
    ctl.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    target = next(r for r in ctl.rows if r["decision_source"] == "profile_rules")
    params = {
        "mode": "changes",
        "rule": target["policy"]["rule"],
        "by": "rules",
        "kind": target["kind"],
        "group": "source",
    }
    ctl.handle({"action": "objects", **params})
    assert widget.objects["rows_total"]
    assert all(r["kind"] == target["kind"] for r in widget.objects["rows"])
    assert all(r["policy"]["rule"] == params["rule"] for r in widget.objects["rows"])
    assert all(
        r["decision_source"] in ("your_rules", "profile_rules")
        for r in widget.objects["rows"]
    )
    ctl.handle(
        {
            "action": "view_save",
            "name": "Rules for this source",
            "params": dict(params, plan_view=True),
        }
    )
    view = next(
        v for v in widget.decide["views"] if v["name"] == "Rules for this source"
    )
    ctl.handle({"action": "objects", "mode": "objects", "rule": "", "by": ""})
    ctl.handle({"action": "view_open", "id": view["id"]})
    assert widget.objects["params"]["mode"] == "changes"
    assert widget.objects["params"]["rule"] == params["rule"]
    assert widget.objects["params"]["group"] == "source"


def test_draft_preview_only_contains_changed_values_and_never_saves():
    ctl, widget, _ = hp.controller()
    ctl.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    before_policy = copy.deepcopy(ctl.session.policy_value())
    before_plan = ctl.session.held_plan()
    before_decisions = copy.deepcopy(ctl.session.state.records("decisions"))
    draft = copy.deepcopy(before_policy)
    draft["user_rules"] = [
        {
            "id": "defer-tags",
            "title": "Tags later",
            "when": {"kind": "create_tag"},
            "outcome": "defer",
        }
    ]
    ctl.handle({"action": "policy_simulate", "draft": draft, "sim_seq": 42})
    sim = widget.policy["sim"]
    assert sim["changes_total"] > 0
    assert all(r["before"] != r["after"] for r in sim["changes"])
    assert all(r["kind"] == "create_tag" for r in sim["changes"])
    ctl.handle({"action": "policy_preview", "offset": 0, "sim_seq": 42})
    assert widget.policy["sim"]["seq"] == 42
    assert ctl.session.policy_value() == before_policy
    assert ctl.session.held_plan() == before_plan
    assert ctl.session.state.records("decisions") == before_decisions


def test_preview_tracks_destination_values_even_when_outcomes_stay_the_same():
    class Evaluation:
        def __init__(self, value):
            self.overlay = {
                ("destmap:group", "destination_map"): {"destination": {"value": value}}
            }
            self.outcomes = {}

    ops = [
        {"op_id": "one", "destination_group": "group", "kind": "create_shortcut"},
        {"op_id": "two", "destination_group": "other", "kind": "create_shortcut"},
    ]
    changed = draft_changes(ops, Evaluation("ws-sales"), Evaluation("ws-finance"))
    assert [r["op_id"] for r in changed] == ["one"]
    assert changed[0]["before"]["destination_map"] == "ws-sales"
    assert changed[0]["after"]["destination_map"] == "ws-finance"


def test_run_approval_sources_cover_exact_unapproved_ready_changes():
    ctl, widget, _ = hp.controller()
    ctl.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    buckets = widget.plan["stats"]["approval_sources"]
    ready = [r for r in ctl.rows if is_ready(r) and r.get("approval") != "approved"]
    published = set()
    for key, bucket in buckets.items():
        expected = [
            r
            for r in ready
            if (
                "rules"
                if decision_source(r) in ("your_rules", "profile_rules")
                else decision_source(r)
            )
            == key
        ]
        assert bucket["count"] == len(expected)
        assert bucket["ready_digest"] == selection_digest(expected)
        assert "fingerprints" not in bucket
        assert not published & {r["op_id"] for r in expected}
        published.update(r["op_id"] for r in expected)
    assert published == {r["op_id"] for r in ready}


def test_repeated_choice_nudge_uses_persisted_values_not_similar_recommendations():
    rows = [
        {
            "op_id": str(i),
            "kind": "create_tag",
            "decision_source": "you",
            "decision_aspect": "reuse",
            "decision_value": "keep",
        }
        for i in range(3)
    ]
    rows += [
        {
            "op_id": "recommended",
            "kind": "create_tag",
            "decision_source": "recommendation",
            "decision_aspect": "reuse",
            "decision_value": "keep",
        }
    ]
    assert repeated_choices(rows) == [{"op_id": "0", "kind": "create_tag", "count": 3}]


def test_remember_rule_uses_selected_answer_and_different_kinds_do_not_collide():
    ctl, widget, _ = hp.controller()
    ctl.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    saved = copy.deepcopy(ctl.session.policy_value())
    groups = [
        row
        for row in widget.decide["worklist"]["rows"]
        if row.get("type") == "group"
        and row.get("kind") in ("assign_domain_role", "set_domain_certifiers")
    ]
    assert len(groups) == 2
    ids = set()
    for row in groups:
        ctl.handle(
            {
                "action": "policy_rule_from",
                "id": row["id"],
                "label": row["label"],
                "answer": {
                    "kind": "group",
                    "intent": "choice",
                    "aspect": "grant",
                    "value": "defer",
                },
            }
        )
        rule = widget.policy["new_rule"]
        assert rule["then"] == {"choice": {"aspect": "grant", "value": "defer"}}
        assert rule["when"]["type"]
        ids.add(rule["id"])
    assert len(ids) == 2
    assert ctl.session.policy_value() == saved
