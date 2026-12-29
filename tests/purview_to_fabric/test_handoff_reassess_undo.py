"""Handoff (FR-30), reassessment (FR-31), undo (FR-32..FR-34) and tag reversal (FR-50)."""

import json

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._report import render_markdown
from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore
from tests.purview_to_fabric import fakes

LH = f"{fakes.WS_SALES}/{fakes.ITEM_LH}"
SALES = f"domain|unified_catalog:governance_domain:{fakes.DOMAIN_SALES}"
EMEA = f"domain|unified_catalog:governance_domain:{fakes.DOMAIN_EMEA}"
WS = f"workspace_domain|{fakes.WS_SALES}"
DESC = f"item_description|{LH}"
TAGS = f"item_tags|{LH}"
FIN_TAG = "tag|finance-certified"


def _executed(fabric=None, store=None, before_approval=None, **options):
    fabric = fabric or fakes.FakeFabric()
    session, http = fakes.make_session(
        fabric=fabric,
        store=store if store is not None else MemoryStateStore(),
        fabric_assets=True,
        **options,
    )
    session.connect()
    session.inventory()
    if before_approval:
        before_approval(session)
    session.approve()
    session.execute()
    return session, fabric, http


def _undo_ops(plan):
    return {op["reverses"]: op for op in plan["operations"]}


def _writes(fabric, kind):
    return [w for w in fabric.writes if w[0] == kind]


def _task(session, task_id):
    return session.state.get("tasks", task_id)


def _attest_blocked(session, plan):
    for op in plan["operations"]:
        if any("record the review" in b for b in op["blockers"]):
            session.decide(op["op_id"], "attest", True)
    return session.plan_undo()


def _created_id(session, task_id):
    return _task(session, task_id)["result"]["id"]


# FR-30 resume and handoff ---------------------------------------------------------------------
def test_another_actor_resumes_with_completed_definitions_reused():
    store, fabric = MemoryStateStore(), fakes.FakeFabric()
    adi, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
    adi.connect()
    adi.inventory()
    domains = [
        op["op_id"]
        for op in adi.plan()["operations"]
        if op["kind"] == "create_domain" and op["status"] == "ready"
    ]
    adi.approve(domains)
    adi.execute()
    created = len(_writes(fabric, "create_domain"))

    fabric._actor = "ren@contoso.com"
    ren, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
    ren.connect()
    assert ren.state.migration["migration_id"] == adi.state.migration["migration_id"]
    plan = ren.plan()
    ops = {op["op_id"]: op for op in plan["operations"]}
    assert all(ops[d]["status"] == "applied" for d in domains)
    assert plan["tasks"][domains[0]]["outcomes"][-1]["actor"] == "adi@contoso.com"
    assert ops[WS]["status"] == "ready"
    assert ren.approved_operations() == {}
    ren.approve()
    assert WS in ren.execute()["applied"]
    assert len(_writes(fabric, "create_domain")) == created


def test_a_new_actor_reuses_no_credentials_or_approvals():
    store, fabric = MemoryStateStore(), fakes.FakeFabric()
    token = fakes.FakeTokenProvider()
    adi, _ = fakes.make_session(
        store=store, fabric=fabric, token=token, fabric_assets=True
    )
    adi.connect()
    adi.inventory()
    adi.approve()
    fabric._actor = "ren@contoso.com"
    ren, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
    ren.connect()
    assert ren.approved_operations() == {}
    assert ren.execute()["applied"] == [] and fabric.writes == []
    saved = json.dumps(store.documents, default=str)
    assert token.token not in saved and "Bearer" not in saved


def test_state_access_without_destination_rights_keeps_admin_work_blocked():
    store = MemoryStateStore()
    adi, _ = fakes.make_session(store=store, fabric_assets=True)
    adi.connect()
    adi.inventory()
    fabric = fakes.FakeFabric(admin=False, actor="ren@contoso.com")
    ren, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
    ren.connect()
    ren.preflight()
    sales = next(op for op in ren.plan()["operations"] if op["op_id"] == SALES)
    assert sales["status"] == "blocked" and sales["actor_permission"] == "denied"
    assert "Your identity cannot do this" in " ".join(sales["blockers"])
    ren.approve()
    assert SALES not in ren.approved_operations()
    ren.execute()
    assert _writes(fabric, "create_domain") == []


def test_a_supplied_target_is_verified_before_dependent_work():
    session, _ = fakes.make_session(fabric_assets=True)
    session.connect()
    session.inventory()
    events = next(m for m in session.matches() if m["name"] == "events")
    plan = session.decide(
        events["source_key"],
        "match",
        {"workspace_id": fakes.WS_SALES, "item_id": fakes.ITEM_GONE},
    )
    match = next(m for m in plan["matches"] if m["name"] == "events")
    assert match["status"] == "unresolved"
    workspace = next(op for op in plan["operations"] if op["op_id"] == WS)
    assert workspace["status"] != "needs_decision"  # the unverified target adds nothing
    plan = session.decide(
        events["source_key"],
        "match",
        {"workspace_id": fakes.WS_SALES, "item_id": fakes.ITEM_OTHER},
    )
    assert (
        next(m for m in plan["matches"] if m["name"] == "events")["status"] == "matched"
    )
    workspace = next(op for op in plan["operations"] if op["op_id"] == WS)
    assert (
        workspace["status"] == "needs_decision"
    )  # now a verified, mixed-domain member


# FR-31 incremental reassessment ----------------------------------------------------------------------
def test_unchanged_reassessment_proposes_nothing():
    session, fabric, _ = _executed()
    writes = len(fabric.writes)
    report = session.reassess()
    assert report["proposed_changes"] == [] and report["new_work"] == []
    assert report["drifted"] == [] and report["source_removed"] == []
    assert report["message"] == "Nothing new to change."
    assert len(fabric.writes) == writes


def test_new_source_objects_appear_as_unapproved_work():
    session, fabric, http = _executed()
    marketing = "aaaaaaaa-0000-0000-0000-000000000009"
    fakes.patch_route(
        http,
        "GET",
        "/businessdomains",
        lambda p: dict(p, value=p["value"] + [{"id": marketing, "name": "Marketing"}]),
    )
    report = session.reassess()
    new = f"domain|unified_catalog:governance_domain:{marketing}"
    assert new in report["new_work"] and new in report["proposed_changes"]
    assert "Marketing" in report["source"]["new"]
    session.execute()
    assert "Marketing" not in [w[1] for w in _writes(fabric, "create_domain")]


def test_a_plan_after_relaunch_rereads_fabric_and_shows_drift():
    """Demo finding: tags removed outside the tool still showed as applied."""

    store = MemoryStateStore()
    session, fabric, _ = _executed(store=store)
    assert not any(op.get("drifted") for op in session.plan()["operations"])
    fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["tags"] = []
    writes = len(fabric.writes)

    relaunched, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
    relaunched.connect()
    ops = {op["op_id"]: op for op in relaunched.plan()["operations"]}
    assert ops[TAGS]["drifted"] is True
    assert relaunched.plan()["tasks"][TAGS]["status"] == "applied"
    assert "Changed in Fabric" in " ".join(ops[TAGS]["warnings"])
    assert not ops[DESC].get("drifted")
    assert len(fabric.writes) == writes


def test_deletions_and_fabric_edits_are_reported_never_applied():
    session, fabric, http = _executed()
    fakes.patch_route(
        http,
        "GET",
        "/businessdomains",
        lambda p: dict(
            p, value=[d for d in p["value"] if d["id"] != fakes.DOMAIN_EMEA]
        ),
    )
    fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["description"] = "Edited in Fabric"
    domains = [d["id"] for d in fabric.domains]
    writes = len(fabric.writes)
    report = session.reassess()
    assert (
        EMEA in report["source_removed"] and "Sales EMEA" in report["source"]["removed"]
    )
    assert DESC in report["drifted"]
    session.execute()
    assert len(fabric.writes) == writes
    assert [d["id"] for d in fabric.domains] == domains
    assert (
        fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["description"] == "Edited in Fabric"
    )


def _edit_lakehouse_description(http, value):
    def edit(payload):
        for entity in payload["entities"]:
            if entity["guid"] == "g-lh-sales":
                entity["attributes"]["description"] = value
        return payload

    fakes.patch_route(http, "GET", "/entity/bulk", edit)


def test_a_changed_source_value_supersedes_only_after_explicit_approval():
    session, fabric, http = _executed()
    _edit_lakehouse_description(http, "Curated sales data v2")
    report = session.reassess()
    gen2 = f"gen2|{DESC}"
    assert gen2 in report["superseding"] and gen2 in report["proposed_changes"]
    op = next(o for o in session.plan()["operations"] if o["op_id"] == gen2)
    # The earlier value was written by the migration, so no overwrite decision is needed.
    assert op["supersedes"] == DESC and op["status"] == "ready"
    session.execute()
    item = fabric._item(fakes.WS_SALES, fakes.ITEM_LH)
    assert item["description"] == "Curated sales data"  # prior mapping kept (AC-31.4)
    session.approve([gen2])
    session.execute()
    assert item["description"] == "Curated sales data v2"
    # AC-13.2: the original stays distinguishable from its replacement.
    assert _task(session, DESC)["status"] == contract.APPLIED
    assert _task(session, gen2)["supersedes"] == DESC


def test_an_overwrite_consent_is_not_inherited_by_a_superseding_generation():
    ds = f"item_description|{fakes.WS_SALES}/{fakes.ITEM_DS}"

    def overwrite(session):
        session.decide(ds, "overwrite", True)

    session, fabric, _ = _executed(before_approval=overwrite)
    item = fabric._item(fakes.WS_SALES, fakes.ITEM_DS)
    assert item["description"] == "Revenue semantic model"
    item["description"] = "Later Fabric edit"
    op = next(o for o in session.plan()["operations"] if o["op_id"] == f"gen2|{ds}")
    assert op["status"] == "excluded" and op["choice"] == "keep"
    session.approve()
    session.execute()
    assert item["description"] == "Later Fabric edit"
    plan = session.decide(f"gen2|{ds}", "overwrite", True)
    assert (
        next(o for o in plan["operations"] if o["op_id"] == f"gen2|{ds}")["status"]
        == "ready"
    )


def test_an_attestation_is_not_inherited_by_a_superseding_generation():
    fabric = fakes.FakeFabric()

    def unreadable(workspace_id):
        raise fakes.fabric_error("denied", 403)

    fabric.list_workspace_items = unreadable

    def attest(session):
        session.decide(WS, "attest", True)

    session, fabric, _ = _executed(fabric, before_approval=attest)
    assert _task(session, WS)["status"] == contract.APPLIED
    fabric.workspace_domain[fakes.WS_SALES] = fakes.FABRIC_FINANCE
    op = next(o for o in session.plan()["operations"] if o["op_id"] == f"gen2|{WS}")
    assert op["attestation"] is None and op["status"] == "blocked"
    plan = session.decide(f"gen2|{WS}", "attest", True)
    op = next(o for o in plan["operations"] if o["op_id"] == f"gen2|{WS}")
    # The workspace was moved in Fabric after the migration: overwriting needs a decision.
    assert op["status"] == "excluded" and op["attestation"]
    plan = session.decide(f"gen2|{WS}", "overwrite", True)
    op = next(o for o in plan["operations"] if o["op_id"] == f"gen2|{WS}")
    assert op["status"] == "ready" and op["attestation"]


def test_changes_recorded_without_written_values_are_not_reported_as_drifted():
    session, fabric, _ = _executed()
    task = _task(session, DESC)
    outcomes = [
        (
            dict(
                o,
                dispatched={
                    k: v
                    for k, v in o["dispatched"].items()
                    if k == "kind" or k == "destination"
                },
            )
            if o.get("dispatched")
            else o
        )
        for o in task["outcomes"]
    ]
    session.state.update("tasks", DESC, outcomes=outcomes)
    assert DESC not in session.reassess()["drifted"]


def test_a_newly_available_capability_is_proposed_not_activated():
    session, fabric, http = _executed(deny_data_assets=True)
    assert _writes(fabric, "assign_workspace_domain") == []
    http.routes = fakes.purview_routes(fabric_assets=True)
    report = session.reassess()
    assert report["capability_changes"]
    assert WS in report["new_work"]
    session.execute()
    assert _writes(fabric, "assign_workspace_domain") == []


# FR-32 undo plan -------------------------------------------------------------------------------------
def test_undo_plan_distinguishes_reversible_blocked_and_manual_outcomes():
    session, fabric, _ = _executed()
    writes = len(fabric.writes)
    plan = session.plan_undo([t["task_id"] for t in session.undo_candidates()])
    ops = _undo_ops(plan)
    assert (ops[DESC]["kind"], ops[DESC]["status"]) == (
        "restore_item_description",
        "ready",
    )
    assert (ops[TAGS]["kind"], ops[TAGS]["status"]) == ("remove_item_tags", "ready")
    assert (ops[SALES]["kind"], ops[SALES]["status"]) == ("delete_domain", "blocked")
    label = ops[f"item_label|{LH}"]
    assert label["status"] == "manual"  # AC-34.3: never weakened automatically
    assert "never removed or downgraded" in label["blockers"][0]
    assert any(
        "Purview is only ever read" in n for n in plan["not_reversed"]
    )  # AC-34.4
    assert len(fabric.writes) == writes


def test_dependent_changes_are_considered_before_deleting_a_domain():
    session, fabric, _ = _executed()
    only = _undo_ops(session.plan_undo([SALES]))[SALES]
    text = " ".join(only["blockers"])
    assert "Subdomain 'Sales EMEA'" in text and "Workspace" in text

    plan = _attest_blocked(session, session.plan_undo([SALES, EMEA, WS]))
    ops = _undo_ops(plan)
    assert set(ops[SALES]["depends_on"]) == {f"undo|{EMEA}", f"undo|{WS}"}
    assert all(op["status"] == "ready" for op in ops.values())
    session.approve_undo()
    session.execute_undo()
    sales_id, emea_id = _created_id(session, SALES), _created_id(session, EMEA)
    order = [(w[0], w[1]) for w in fabric.writes]
    unassign = next(
        i for i, w in enumerate(order) if w[0] == "unassign_workspace_domain"
    )
    assert order.index(("delete_domain", emea_id)) < order.index(
        ("delete_domain", sales_id)
    )
    assert unassign < order.index(("delete_domain", sales_id))
    assert sales_id not in [d["id"] for d in fabric.domains]


def test_unknown_domain_dependencies_block_deletion():
    session, fabric, _ = _executed()
    fabric.fail["list_domain_workspaces"] = [fakes.fabric_error("denied", 403)] * 3
    op = _undo_ops(session.plan_undo([EMEA]))[EMEA]
    assert op["status"] == "blocked"
    assert "dependencies are unknown" in " ".join(op["blockers"])


def test_unapproved_undo_changes_nothing():
    session, fabric, _ = _executed()
    session.plan_undo([DESC])
    writes = len(fabric.writes)
    summary = session.execute_undo()
    assert summary["applied"] == [] and len(fabric.writes) == writes


# FR-33 safe undo execution -----------------------------------------------------------------------------
def test_an_unchanged_description_is_restored_once_and_recorded():
    session, fabric, _ = _executed()
    session.plan_undo([DESC])
    session.approve_undo()
    session.execute_undo()
    assert fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["description"] == ""
    original, undo = _task(session, DESC), _task(session, f"undo|{DESC}")
    assert original["status"] == contract.REVERSED
    assert original["reversed_by"] == f"undo|{DESC}"
    assert undo["status"] == contract.APPLIED and undo["reverses"] == DESC
    assert "Reversals" in render_markdown(session.report())

    writes = len(fabric.writes)
    assert _undo_ops(session.plan_undo([DESC]))[DESC]["status"] == "noop"
    session.approve_undo()
    session.execute_undo()
    assert len(fabric.writes) == writes  # AC-33.4


def test_a_workspace_assignment_is_restored_after_its_effects_are_reviewed():
    session, fabric, _ = _executed()
    op = _undo_ops(session.plan_undo([WS]))[WS]
    assert op["status"] == "blocked"
    assert "default sensitivity labels" in " ".join(op["blockers"])
    session.approve_undo()
    session.execute_undo()
    assert fabric.workspace_domain[fakes.WS_SALES] is not None
    _attest_blocked(session, session.plan_undo())
    session.approve_undo()
    session.execute_undo()
    assert fabric.workspace_domain[fakes.WS_SALES] is None
    assert _task(session, WS)["status"] == contract.REVERSED


def test_a_workspace_reversal_that_strands_domain_tags_is_kept():
    session, fabric, _ = _executed()
    sales_id = _created_id(session, SALES)
    fabric.tags.append(
        {
            "id": "t-dom",
            "displayName": "Regional",
            "scope": {"type": "Domain", "domainId": sales_id},
        }
    )
    fabric._item(fakes.WS_SALES, fakes.ITEM_OTHER)["tags"] = [
        {"id": "t-dom", "displayName": "Regional"}
    ]
    op = _undo_ops(session.plan_undo([WS]))[WS]
    assert op["status"] == "blocked"
    assert "could not be reapplied" in " ".join(op["blockers"])


def test_a_workspace_reversal_that_changes_the_default_label_is_kept():
    session, fabric, _ = _executed()
    fabric.default_labels_readable = True
    fabric.default_labels[_created_id(session, SALES)] = fakes.LABEL_GENERAL
    op = _undo_ops(session.plan_undo([WS]))[WS]
    assert op["status"] == "blocked"
    assert "changes the default sensitivity label" in " ".join(op["blockers"])


# FR-34 unsafe reversal -------------------------------------------------------------------------------
def test_later_edits_and_reused_resources_are_never_reverted():
    def reuse_finance(session):
        session.decide(
            "domain|unified_catalog:governance_domain:" + fakes.DOMAIN_FIN,
            "reuse",
            fakes.FABRIC_FINANCE,
        )

    session, fabric, _ = _executed(before_approval=reuse_finance)
    finance = "domain|unified_catalog:governance_domain:" + fakes.DOMAIN_FIN
    assert _task(session, finance)["status"] == contract.APPLIED
    fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["description"] = "Edited later"
    ops = _undo_ops(session.plan_undo([finance, DESC]))
    assert (ops[finance]["kind"], ops[finance]["status"]) == ("keep", "noop")
    assert ops[DESC]["status"] == "blocked"
    session.approve_undo()
    session.execute_undo()
    assert fakes.FABRIC_FINANCE in [d["id"] for d in fabric.domains]
    assert fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["description"] == "Edited later"


def test_an_edit_after_undo_approval_is_kept():
    session, fabric, _ = _executed()
    session.plan_undo([DESC])
    session.approve_undo()
    fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["description"] = "Edited after approval"
    summary = session.execute_undo()
    assert f"undo|{DESC}" in summary["blocked"]
    assert (
        fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["description"]
        == "Edited after approval"
    )


# FR-50 tag reversal safety ------------------------------------------------------------------------------
def _tagged_fabric():
    fabric = fakes.FakeFabric()
    fabric.tags = [
        {"id": "tag-pii", "displayName": "pii", "scope": {"type": "Tenant"}},
        {"id": "t-old", "displayName": "Old", "scope": {"type": "Tenant"}},
    ]
    fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["tags"] = [
        {"id": "t-old", "displayName": "Old"}
    ]
    return fabric


def test_reused_tags_and_existing_assignments_are_never_removed():
    session, fabric, _ = _executed(_tagged_fabric())
    # Once applied, a reused tag is still shown as a reuse, never as a creation.
    replanned = {op["op_id"]: op for op in session.plan()["operations"]}
    assert replanned["tag|pii"]["kind"] == "reuse_tag"
    assert replanned[FIN_TAG]["kind"] == "create_tag"
    ops = _undo_ops(session.plan_undo([TAGS, "tag|pii", FIN_TAG]))
    assert (ops["tag|pii"]["kind"], ops["tag|pii"]["status"]) == ("keep", "noop")
    session.approve_undo()
    session.execute_undo()
    tags = {t["id"] for t in fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["tags"]}
    assert tags == {"t-old"}  # only the assignments the migration added were removed
    assert {"tag-pii", "t-old"} <= {t["id"] for t in fabric.tags}
    assert _writes(fabric, "unapply_tags")[0][2] == tuple(
        sorted(_task(session, TAGS)["result"]["applied_tags"])
    )


def test_a_tool_created_tag_used_elsewhere_is_kept_and_reported():
    session, fabric, _ = _executed()
    fin_id = _created_id(session, FIN_TAG)
    fabric._item(fakes.WS_SALES, fakes.ITEM_DS)["tags"].append(
        {"id": fin_id, "displayName": "finance-certified"}
    )
    ops = _undo_ops(session.plan_undo([TAGS, FIN_TAG]))
    assert ops[FIN_TAG]["status"] == "blocked"
    assert "Revenue Model" in " ".join(ops[FIN_TAG]["blockers"])
    assert ops[TAGS]["status"] == "ready"


def test_unknown_tag_use_blocks_deletion_with_guidance():
    session, fabric, _ = _executed()
    fabric.tag_assignments_readable = False
    op = _undo_ops(session.plan_undo([TAGS, FIN_TAG]))[FIN_TAG]
    assert op["status"] == "blocked" and "manually" in " ".join(op["blockers"])


def test_only_the_selected_tool_added_assignments_are_removed():
    session, fabric, _ = _executed()
    plan = session.plan_undo([TAGS, FIN_TAG, "tag|pii"])
    assert _undo_ops(plan)[FIN_TAG]["depends_on"] == [f"undo|{TAGS}"]
    session.approve_undo()
    summary = session.execute_undo()
    assert {f"undo|{TAGS}", f"undo|{FIN_TAG}", "undo|tag|pii"} <= set(
        summary["applied"]
    )
    assert fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["tags"] == []
    assert fabric.tags == []
    assert _task(session, f"undo|{TAGS}")["outcomes"][-1]["status"] == contract.APPLIED


def test_independently_changed_assignments_block_their_reversal():
    session, fabric, _ = _executed()
    item = fabric._item(fakes.WS_SALES, fakes.ITEM_LH)
    item["tags"] = item["tags"][:1]
    op = _undo_ops(session.plan_undo([TAGS]))[TAGS]
    assert op["status"] == "blocked"
    assert "changed after the migration" in " ".join(op["blockers"])


def test_a_plan_with_generations_is_built_once():
    """A plan holding a superseding generation starts from the last plan's generations:
    it is built once, not once without them and again with them (Fabric round 14)."""

    from unittest import mock

    from sempy_labs.migration._purview_to_fabric._planning import Planner

    session, _, http = _executed()
    _edit_lakehouse_description(http, "Curated sales data v2")
    session.reassess()
    first = session.plan()
    assert any(o.get("supersedes") for o in first["operations"])
    with mock.patch.object(
        Planner, "build", autospec=True, side_effect=Planner.build
    ) as built:
        again = session.plan()
    assert built.call_count == 1
    assert [o["op_id"] for o in again["operations"]] == [
        o["op_id"] for o in first["operations"]
    ]
