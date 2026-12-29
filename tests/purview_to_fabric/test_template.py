"""The target architecture template (FR-86, FR-87, AC-56.10, TS-64, TS-65)."""

import pytest

from sempy_labs.migration._purview_to_fabric import _template as template
from sempy_labs.migration._purview_to_fabric._agent import PurviewToFabricSession
from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore
from tests.purview_to_fabric import fakes, happy_path

L3 = "unified_catalog:governance_domain:dom-l3"
CERTIFIED = "unified_catalog:governance_domain:dom-cert"
DRAFT = "unified_catalog:governance_domain:dom-draft"


def _session():
    session, _ = fakes.make_session(
        store=MemoryStateStore(),
        fabric=fakes.FakeFabric(admin=True),
        fabric_assets=True,
        extra_domains=(
            {"id": "dom-l3", "name": "EMEA North", "parentId": fakes.DOMAIN_EMEA},
            {
                "id": "dom-cert",
                "name": "EMEA Retail",
                "parentId": fakes.DOMAIN_EMEA,
                "contacts": {"steward": [{"id": "oid-ren", "description": "Ren"}]},
            },
            {"id": "dom-draft", "name": "Pricing", "status": "Draft"},
        ),
    )
    session.connect()
    session.inventory()
    return session


def _ops(session):
    return {op["op_id"]: op for op in session.plan()["operations"]}


def test_level_three_becomes_a_tag_only_when_the_person_accepts_it():
    session = _session()
    op = _ops(session)[f"domain|{L3}"]
    assert op["status"] == "needs_decision"
    assert op["recommendation"]["value"] == "tag"
    assert op["recommendation"]["reason"].startswith("Template: level 3 becomes a tag")
    session.decide(op["op_id"], "hierarchy", "tag")
    ops = _ops(session)
    assert ops[f"domain|{L3}"]["status"] == "deferred"
    assert ops["tag|emea north"]["kind"] in ("create_tag", "reuse_tag")


def test_a_sub_area_with_its_own_certifiers_is_promoted_to_a_domain():
    session = _session()
    op = _ops(session)[f"domain|{CERTIFIED}"]
    assert op["recommendation"]["value"] == "promote"
    session.decide(op["op_id"], "hierarchy", "promote")
    op = _ops(session)[f"domain|{CERTIFIED}"]
    assert op["destination"]["parent"] is None and op["status"] != "deferred"


def test_a_draft_domain_is_recommended_to_be_left_out_never_silently():
    session = _session()
    op = _ops(session)[f"domain|{DRAFT}"]
    assert op["status"] == "needs_decision"
    assert op["recommendation"]["value"] == "leave_out"
    assert "status is Draft" in op["recommendation"]["reason"]
    session.decide(op["op_id"], "template_rule", "leave_out")
    assert _ops(session)[f"domain|{DRAFT}"]["status"] == "deferred"
    session.decide(op["op_id"], "template_rule", "migrate")
    assert _ops(session)[f"domain|{DRAFT}"]["status"] != "deferred"


def test_the_template_comes_first_with_defaults_and_records_edits_as_decisions():
    ctl, widget, _ = happy_path.controller()
    assert widget.decide["worklist"]["rows"][0]["type"] != "template"
    row = widget.decide["worklist"]["template"]
    assert row["type"] == "template" and not row["done"]
    assert all(f["is_default"] for f in row["template"]["fields"])
    preview = row["preview"]
    assert preview["domains_total"] >= 1
    sales = next(d for d in preview["domains"] if d["name"] == "Sales")
    assert sales["governance"] == "ws-gov-sales"
    ctl.handle({"action": "template_set", "value": {"level3": "folder"}})
    row = widget.decide["worklist"]["template"]
    assert row["done"] and row["template"]["edited_by"]
    level3 = next(f for f in row["template"]["fields"] if f["key"] == "level3")
    assert level3["value"] == "folder" and not level3["is_default"]
    ctl.handle({"action": "template_set", "value": {"lakehouse": "no-source"}})
    assert widget.status["kind"] == "error"


def test_level_two_follows_the_level_two_rule():
    session = _session()
    l2 = f"domain|unified_catalog:governance_domain:{fakes.DOMAIN_EMEA}"
    op = _ops(session)[l2]
    assert op["destination"]["parent"] and op["source_level"] == 2
    session.decide(template.SUBJECT, template.ASPECT, {"level2": "domain"})
    ops = _ops(session)
    assert ops[l2]["destination"]["parent"] is None
    assert ops[l2]["template_reason"] == "Template: level 2 becomes a Fabric domain"
    entry = next(
        e for e in template.domain_entries(list(ops.values())) if e["op_id"] == l2
    )
    assert entry["rule"] == "domain"


def test_unsaved_edits_preview_the_tree_and_save_applies_them():
    ctl, widget, _ = happy_path.controller()

    def tree():
        row = widget.decide["worklist"]["template"]
        workspaces = [w for d in row["preview"]["domains"] for w in d["workspaces"]]
        return row, workspaces, [lh for w in workspaces for lh in w["lakehouses"]]

    row, workspaces, lakehouses = tree()
    assert not row["draft"] and "ws-sales" in workspaces[-1]["rules"]
    ctl.handle(
        {
            "action": "template_preview",
            "value": {
                "lakehouse": "lake_{source}",
                "functional_workspace": "d-{domain}",
            },
        }
    )
    row, workspaces, lakehouses = tree()
    assert row["draft"] and not row["done"]
    # A planned lakehouse takes the edited name; an existing one is kept, with the
    # name the rule gives beside it.
    assert {"name": "lake_manufacturing", "planned": True, "rule": None} in lakehouses
    assert {"name": "lh_sales", "planned": False, "rule": "lake_sales"} in lakehouses
    assert any("d-sales" in w["rules"] for w in workspaces)
    lakehouse = next(f for f in row["template"]["fields"] if f["key"] == "lakehouse")
    assert lakehouse["value"] == "lake_{source}" and not lakehouse["is_default"]
    recs = [r["rec"] for r in widget.decide["worklist"]["rows"] if r["type"] == "dest"]
    assert all(not r["lakehouse"]["name"].startswith("lake_") for r in recs)
    ctl.handle({"action": "template_set", "value": {"lakehouse": "lake_{source}"}})
    row, _, _ = tree()
    assert not row["draft"] and row["done"]
    recs = [r["rec"] for r in widget.decide["worklist"]["rows"] if r["type"] == "dest"]
    assert "lake_manufacturing" in {r["lakehouse"]["name"] for r in recs}
    ctl.handle({"action": "template_preview", "reset": True})
    row, _, _ = tree()
    assert row["draft"] and all(f["is_default"] for f in row["template"]["fields"])
    ctl.handle({"action": "template_preview", "clear": True})
    assert not widget.decide["worklist"]["template"]["draft"]


def test_structure_joins_the_policy_draft_without_recording_until_shared_save():
    ctl, widget, _ = happy_path.controller()
    ctl.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    saved = ctl.session.policy_value()
    draft = dict(saved, _structure={"lakehouse": "lake_{source}"})
    ctl.handle({"action": "policy_simulate", "draft": draft, "sim_seq": 41})
    row = widget.decide["worklist"]["template"]
    assert row["draft"]
    assert ctl.session.policy_value() == saved
    assert template.Template.of(ctl._ctx.decisions).values["lakehouse"] == "lh_{source}"
    assert widget.policy["sim"]["seq"] == 41
    ctl.handle({"action": "template_preview", "clear": True})
    assert not widget.decide["worklist"]["template"]["draft"]
    ctl.handle({"action": "policy_save", "draft": draft})
    assert widget.status["kind"] == "success"
    assert not widget.decide["worklist"]["template"]["draft"]
    assert (
        template.Template.of(ctl._ctx.decisions).values["lakehouse"] == "lake_{source}"
    )
    assert "_structure" not in ctl.session.policy_value()


def test_invalid_structure_prevents_both_policy_and_structure_from_being_saved():
    ctl, widget, _ = happy_path.controller()
    ctl.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    saved = ctl.session.policy_value()
    draft = dict(saved, user_rules=[], _structure={"lakehouse": "missing-token"})
    ctl.handle({"action": "policy_simulate", "draft": draft, "sim_seq": 42})
    assert widget.policy["sim"]["error"]
    ctl.handle({"action": "policy_save", "draft": draft})
    assert widget.status["kind"] == "error"
    assert ctl.session.policy_value() == saved
    assert template.Template.of(ctl._ctx.decisions).values["lakehouse"] == "lh_{source}"


@pytest.mark.parametrize(
    "action", ["policy_adopt", "policy_reset", "policy_clear", "policy_update_adopt"]
)
def test_replacing_policy_discards_the_structure_preview_not_its_saved_decision(action):
    ctl, widget, _ = happy_path.controller()
    ctl.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    ctl.handle({"action": "template_set", "value": {"lakehouse": "saved_{source}"}})
    ctl.handle({"action": "template_preview", "value": {"lakehouse": "draft_{source}"}})
    assert widget.decide["worklist"]["template"]["draft"]
    ctl.handle({"action": action, "profile": "microsoft-default"})
    assert not widget.decide["worklist"]["template"]["draft"]
    assert (
        template.Template.of(ctl._ctx.decisions).values["lakehouse"] == "saved_{source}"
    )


def test_structure_preview_counts_source_reach_and_all_planned_destination_types():
    p = template.preview(
        template.Template(),
        [{"name": "Sales", "rule": "domain", "planned": True, "level": 1}],
        [
            {
                "label": "Sales test",
                "domain": "Sales",
                "workspace": "ws-sales-test",
                "workspace_new": True,
                "lakehouse": "lh_sales",
                "lakehouse_new": True,
                "rule_lakehouse": "lh_sales",
                "stage": "test",
            }
        ],
    )
    assert p["planned_creates"] == 3
    assert p["applies"]["fields"]["level1"] == 1
    assert p["applies"]["fields"]["stage_tokens"] == 1
    assert p["applies"]["fields"]["lakehouse"] == 1
    assert p["applies"]["fields"]["governance_workspace"] == 0


def test_recommendations_state_the_template_rule_and_fall_back_to_names():
    ctl, widget, _ = happy_path.controller()
    rows = [r for r in widget.decide["worklist"]["rows"] if r["type"] == "dest"]
    reasons = [
        ((r.get("rec") or {}).get("workspace") or {}).get("reason") or "" for r in rows
    ]
    assert any(
        r.startswith("Template: data lands in the functional workspace")
        for r in reasons
    )


@pytest.mark.parametrize(
    "name,stage", [("sales-dev", "dev"), ("Finance Test", "test"), ("Sales", None)]
)
def test_dev_and_test_collections_land_in_stage_workspaces(name, stage):
    t = template.Template()
    assert t.stage_of(name) == stage
    if stage:
        assert t.functional_workspace("Sales", stage) == f"ws-sales-{stage}"
    assert t.governance_workspace("Sales Ops") == "ws-gov-sales-ops"
    assert t.lakehouse("Sales Ops") == "lh_sales_ops"


def test_an_agent_reads_the_template_and_can_only_propose_a_change():
    session = _session()
    agent = PurviewToFabricSession(session, agent="Test Agent", model="m")
    rows = agent.query("template")["rows"]
    assert {r["name"] for r in rows if r.get("kind") == "choice"} >= {"level3"}
    assert any(r.get("kind") == "domain" and r["rule"] == "tag" for r in rows)
    proposal = agent.propose(
        [{"intent": "template", "value": {"level3": "folder"}}], rationale="Folders."
    )
    assert proposal["by_status"] == {"open": 1}
    assert template.Template.of(agent._context().decisions).values["level3"] == "tag"
    with pytest.raises(Exception):
        agent.propose([{"intent": "template", "value": {"level3": "app"}}])


def test_the_template_never_projects_deferred_concepts():  # AC-84.6
    assert not set(template.DEFAULTS) & {
        "glossary",
        "terms",
        "classifications",
        "data_products",
        "cde",
    }
    assert set(template.CHOICES["level3"]) == {"tag", "folder", "defer"}
