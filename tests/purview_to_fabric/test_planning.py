"""Matching and planning (FR-07..FR-12, FR-19/20, FR-25..FR-29, FR-49)."""

import pytest

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._matching import fabric_identity
from sempy_labs.migration._purview_to_fabric._planning import source_label_of
from tests.purview_to_fabric import fakes

LH = f"{fakes.WS_SALES}/{fakes.ITEM_LH}"
DS = f"{fakes.WS_SALES}/{fakes.ITEM_DS}"


def _session(fabric=None, **options):
    fabric = fabric or fakes.FakeFabric()
    session, http = fakes.make_session(fabric=fabric, fabric_assets=True, **options)
    session.connect()
    session.inventory()
    return session, fabric, http


def _ops(plan):
    return {op["op_id"]: op for op in plan["operations"]}


def _op(plan, prefix):
    found = [op for op in plan["operations"] if op["op_id"].startswith(prefix)]
    assert len(found) == 1, [op["op_id"] for op in plan["operations"]]
    return found[0]


def _matches(session):
    return {m["name"]: m for m in session.matches()}


def _domain_op(plan, name):
    return next(
        op
        for op in plan["operations"]
        if op["kind"] in ("create_domain", "reuse_domain")
        and op["title"] == f"Domain '{name}'"
    )


# FR-07 / FR-08 matching -------------------------------------------------------------------
def test_fabric_identities_are_parsed_from_qualified_names():
    portal = fabric_identity(
        f"https://app.fabric.microsoft.com/groups/{fakes.WS_SALES}/lakehouses/{fakes.ITEM_LH}"
    )
    assert portal == {
        "workspace_id": fakes.WS_SALES,
        "item_id": fakes.ITEM_LH,
        "item_level": True,
        "path": None,
    }
    table = fabric_identity(
        f"abfss://{fakes.WS_SALES}@onelake.dfs.fabric.microsoft.com/{fakes.ITEM_LH}/Tables/orders"
    )
    assert table["item_id"] == fakes.ITEM_LH and table["item_level"] is False
    assert fabric_identity("mssql://server/db/dbo/t") is None


def test_stable_identity_proposes_reuse_without_creating_anything():
    session, fabric, _ = _session()
    match = _matches(session)["lh_sales"]
    assert match["status"] == "matched" and match["basis"] == "stable identity"
    assert match["item"]["id"] == fakes.ITEM_LH
    assert fabric.writes == []


def test_deleted_destination_is_unresolved_never_rematched_by_name():
    session, fabric, _ = _session()
    assert _matches(session)["dw_old"]["status"] == "unresolved"
    report = next(
        k
        for k, m in ((m["source_key"], m) for m in session.matches())
        if m["name"] == "Sales"
    )
    session.decide(
        report, "match", {"workspace_id": fakes.WS_SALES, "item_id": fakes.ITEM_SALES_A}
    )
    assert _matches(session)["Sales"]["status"] == "matched"
    fabric.items[fakes.WS_SALES] = [
        i for i in fabric.items[fakes.WS_SALES] if i["id"] != fakes.ITEM_SALES_A
    ]
    match = _matches(session)["Sales"]
    # Another item named Sales still exists, but it is not silently chosen.
    assert match["status"] == "unresolved" and match["item"] is None


def test_same_name_items_stay_candidates_without_automatic_selection():
    session, _, _ = _session()
    match = _matches(session)["Sales"]
    assert match["status"] == "ambiguous"
    assert {c["item_id"] for c in match["candidates"]} == {
        fakes.ITEM_SALES_A,
        fakes.ITEM_SALES_B,
    }
    assert not any(
        fakes.ITEM_SALES_A in op["op_id"] or fakes.ITEM_SALES_B in op["op_id"]
        for op in session.plan()["operations"]
    )


def test_choosing_one_destination_leaves_the_other_untouched():
    session, fabric, _ = _session()
    report = next(m["source_key"] for m in session.matches() if m["name"] == "Sales")
    session.decide(
        report,
        "match",
        {"workspace_id": fakes.WORKSPACE_ID, "item_id": fakes.ITEM_SALES_B},
    )
    match = _matches(session)["Sales"]
    assert match["status"] == "matched" and match["basis"] == "decision"
    session.approve()
    session.execute()
    assert not any(fakes.ITEM_SALES_A in str(w) for w in fabric.writes)
    assert fabric._item(fakes.WS_SALES, fakes.ITEM_SALES_A) is not None


def test_conflicting_sources_for_one_item_are_not_applied():
    session, _, _ = _session()
    orders = next(m["source_key"] for m in session.matches() if m["name"] == "Orders")
    plan = session.decide(
        orders, "match", {"workspace_id": fakes.WS_SALES, "item_id": fakes.ITEM_LH}
    )
    op = _op(plan, f"item_description|{LH}")
    assert op["status"] == "blocked"
    assert "different descriptions" in op["blockers"][0]


# FR-09 / FR-10 / FR-11 plan, edits and approval gate ------------------------------------------
def test_each_operation_shows_its_review_fields():
    session, _, _ = _session()
    for op in session.plan()["operations"]:
        for key in (
            "source_label",
            "destination_label",
            "before",
            "after",
            "requires",
            "disposition",
            "status",
            "depends_on",
        ):
            assert key in op
        assert op["source_label"] and op["destination_label"]
        assert op["disposition"] in contract.DISPOSITIONS
    assert _op(session.plan(), f"item_label|{LH}")["requires"].startswith(
        "Fabric administrator"
    )


def test_inventory_and_planning_change_nothing():
    session, fabric, http = _session()
    session.preflight()
    session.plan()
    session.execute()  # nothing approved
    assert fabric.writes == []
    assert http.mutating_calls() == []


def test_excluding_a_prerequisite_defers_its_dependents():
    session, _, _ = _session()
    plan = session.decide("tag|pii", "include", False)
    assert _op(plan, "tag|pii")["status"] == "excluded"
    dependent = _op(plan, f"item_tags|{LH}")
    assert (
        dependent["status"] == "deferred" and "prerequisite" in dependent["blockers"][0]
    )


def test_edited_value_voids_the_previous_approval():
    session, fabric, _ = _session()
    session.approve()
    session.decide(f"item_description|{LH}", "value", "Edited after approval")
    summary = session.execute()
    assert f"item_description|{LH}" in summary["blocked"]
    assert fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["description"] == ""
    assert summary["applied"]  # unaffected operations still ran


@pytest.mark.parametrize("length,ok", [(40, True), (41, False)])
def test_domain_names_are_validated_without_truncation(length, ok):
    name = "D" * length
    session, fabric, _ = _session(extra_domains=[{"id": "dom-x", "name": name}])
    op = _domain_op(session.plan(), name)
    assert (op["status"] == "ready") is ok
    if not ok:
        assert "41 characters" in op["blockers"][0]
        session.approve()
        session.execute()
        assert not any(
            w[0] == "create_domain" and w[1].startswith("D") for w in fabric.writes
        )


def test_long_domain_description_needs_a_shorter_value_or_deferral():
    session, _, _ = _session(
        extra_domains=[{"id": "dom-y", "name": "Marketing", "description": "x" * 257}]
    )
    op = _domain_op(session.plan(), "Marketing")
    assert op["status"] == "blocked" and "257 characters" in op["blockers"][0]
    plan = session.decide(op["op_id"], "description", "")
    assert _domain_op(plan, "Marketing")["status"] == "ready"
    assert _domain_op(plan, "Marketing")["after"]["description"] is None


def test_existing_domain_name_requires_an_explicit_reuse_decision():
    session, fabric, _ = _session()
    finance = _domain_op(session.plan(), "Finance")
    assert finance["status"] == "needs_decision"
    assert fakes.FABRIC_FINANCE in [c["value"] for c in finance["choices"]]
    plan = session.decide(finance["op_id"], "reuse", fakes.FABRIC_FINANCE)
    reused = _domain_op(plan, "Finance")
    assert (
        reused["kind"] == "reuse_domain"
        and reused["status"] == "ready"
        and reused["requires"] is None
    )
    session.approve()
    session.execute()
    assert ("create_domain", "Finance", None) not in fabric.writes
    assert not any(w[0] == "update_domain_description" for w in fabric.writes)


def test_a_domain_named_with_other_case_or_spacing_is_still_offered_for_reuse():
    """Demo dry run: an existing domain was planned as a new one. Fabric compares
    names without case or spacing, so the match does too."""

    fabric = fakes.FakeFabric()
    fabric.domains[0]["displayName"] = " FINANCE\u00a0"
    session, _, _ = _session(fabric)
    finance = _domain_op(session.plan(), "Finance")
    assert finance["status"] == "needs_decision"
    assert fakes.FABRIC_FINANCE in [c["value"] for c in finance["choices"]]


def test_a_domain_already_in_fabric_at_run_time_is_reused_never_created_or_undone():
    """Demo dry run: a plan built before 'Contoso Sales' existed said Create domain;
    run against the existing domain, it is adopted and reported as reused, and
    undo keeps the domain the tool did not create."""

    session, fabric, _ = _session()
    op = _domain_op(session.plan(), "Sales")
    assert op["kind"] == "create_domain" and op["status"] == "ready"
    session.approve([op["op_id"]])
    # Planning still reads the domains as they were (an incremental plan reuses the
    # last full plan's reads for up to 30 minutes); the run reads Fabric directly.
    planned = [dict(d) for d in fabric.domains]
    session._planning_fabric.list_domains = lambda: [dict(d) for d in planned]
    fabric.domains.append(
        {
            "id": "fb5cce31-0000-0000-0000-000000000001",
            "displayName": "Sales",
            "description": "",
            "parentDomainId": None,
        }
    )
    summary = session.execute()
    assert op["op_id"] in summary["applied"]
    assert not [w for w in fabric.writes if w[0] == "create_domain"]
    assert [d["displayName"] for d in fabric.domains].count("Sales") == 1
    task = session.state.get("tasks", op["op_id"])
    assert task["result"]["id"] == "fb5cce31-0000-0000-0000-000000000001"
    assert task["outcomes"][-1]["detail"].startswith("Reused existing domain 'Sales'")
    undo = session.plan_undo([op["op_id"]])
    (kept,) = [o for o in undo["operations"] if o["destination_label"] == "Sales"]
    assert kept["kind"] == "keep" and "never deletes it" in kept["note"]


def test_a_clean_run_with_an_adopted_domain_is_not_reported_as_changed_in_fabric():
    """Demo dry run: after a clean run that adopted an existing domain, drift is
    compared with what the tool wrote or adopted: nothing is "changed in Fabric"."""

    session, fabric, _ = _session()
    op = _domain_op(session.plan(), "Sales")
    session.approve()
    planned = [dict(d) for d in fabric.domains]
    session._planning_fabric.list_domains = lambda: [dict(d) for d in planned]
    fabric.domains.append(
        {
            "id": "fb5cce31-0000-0000-0000-000000000001",
            "displayName": "Sales",
            "description": "",
            "parentDomainId": None,
        }
    )
    summary = session.execute()
    del session._planning_fabric.list_domains
    assigned = f"workspace_domain|{fakes.WS_SALES}"
    assert {op["op_id"], assigned} <= set(summary["applied"])
    assert session.state.get("tasks", op["op_id"])["result"]["existing"] is True
    session.refresh_fabric_reads()
    ops = session.plan()["operations"]
    assert not [o for o in ops if o.get("drifted")]
    # A change really made in Fabric afterwards is still reported.
    fabric.workspace_domain[fakes.WS_SALES] = None
    session.refresh_fabric_reads()
    ops = {o["op_id"]: o for o in session.plan()["operations"]}
    assert [o["op_id"] for o in ops.values() if o.get("drifted")] == [assigned]


class _Roles:
    """Domain role assignments as Fabric lists them."""

    def __init__(self, keys):
        self.keys = keys

    def list_domain_role_assignments(self, domain_id):
        return list(self.keys)


def _role_task(task_id, role, principal, at):
    return {
        "task_id": task_id,
        "status": "applied",
        "result": {"id": "dom-1"},
        "outcomes": [
            {
                "status": "applied",
                "at": at,
                "dispatched": {
                    "kind": "assign_domain_role",
                    "destination": {
                        "domain": "dom-1",
                        "role": role,
                        "principals": [{"id": principal, "type": "Group"}],
                    },
                    "after": None,
                },
            }
        ],
    }


def test_a_domain_role_replaced_by_the_tools_own_later_change_is_not_drift():
    """Demo dry run: one group planned as both admin and contributor of a domain; the
    later write is what Fabric shows, which is not a change made in Fabric."""

    from sempy_labs.migration._purview_to_fabric._effects import (
        effect_kept,
        effect_present,
        replaced_by_own_change,
    )

    admins = _role_task("role|a", "Admins", "GRP-1", "2026-12-15T02:29:01+00:00")
    contributors = _role_task(
        "role|c", "Contributors", "grp-1", "2026-12-15T02:29:05+00:00"
    )
    tasks = [admins, contributors]
    fabric = _Roles(["Contributors|grp-1"])
    assert effect_present(fabric, admins) is False
    assert replaced_by_own_change(fabric, admins, tasks) is contributors
    assert effect_kept(fabric, admins, tasks) is True
    assert effect_kept(fabric, contributors, tasks) is True
    # Not explained by the tool: an earlier write, someone else's role, or nothing.
    assert effect_kept(_Roles(["Admins|grp-1"]), contributors, tasks) is False
    assert effect_kept(_Roles([]), admins, tasks) is False
    assert effect_kept(_Roles(["Contributors|grp-2"]), admins, tasks) is False


def test_unsupported_hierarchy_depth_needs_a_flattening_decision():
    session, _, _ = _session(
        extra_domains=[{"id": "dom-z", "name": "Iberia", "parentId": fakes.DOMAIN_EMEA}]
    )
    op = _domain_op(session.plan(), "Iberia")
    assert op["status"] == "needs_decision" and "depth 3" in op["blockers"][0]
    plan = session.decide(op["op_id"], "hierarchy", "flatten")
    flattened = _domain_op(plan, "Iberia")
    assert flattened["status"] == "ready"
    assert flattened["depends_on"] == [_domain_op(plan, "Sales")["op_id"]]


# FR-25 workspace -> domain ------------------------------------------------------------------------
def test_consistent_workspace_is_assigned_and_whole_workspace_impact_is_shown():
    session, _, _ = _session()
    op = _op(session.plan(), f"workspace_domain|{fakes.WS_SALES}")
    assert op["status"] == "ready"
    assert op["depends_on"] == [_domain_op(session.plan(), "Sales")["op_id"]]
    assert any("whole workspace moves" in w and "Ops" in w for w in op["warnings"])
    assert any("recorded for undo" in n for n in op["irreversible"])


def test_a_migrated_lakehouses_sql_endpoint_is_not_reported_as_another_item():
    # Live: Items - List Items returns each lakehouse's SQL analytics endpoint as a
    # separate "SQLEndpoint" item with the lakehouse's name.
    fabric = fakes.FakeFabric()
    fabric.items[fakes.WS_SALES].append(
        {"id": "sql-1", "type": "SQLEndpoint", "displayName": "lh_sales", "tags": []}
    )
    session, _, _ = _session(fabric)
    op = _op(session.plan(), f"workspace_domain|{fakes.WS_SALES}")
    moves = next(w for w in op["warnings"] if "whole workspace moves" in w)
    assert "Ops (Dashboard)" in moves
    assert "SQLEndpoint" not in moves


def test_workspace_domain_comes_from_the_data_products_of_its_assets():
    # Live: Unified Catalog data assets have no domain; data products do.
    session, _, _ = _session(uc_domains_via_products=True)
    op = _op(session.plan(), f"workspace_domain|{fakes.WS_SALES}")
    assert op["status"] == "ready"
    assert op["depends_on"] == [_domain_op(session.plan(), "Sales")["op_id"]]


def _hierarchy_fabric(emea_parent):
    fabric = fakes.FakeFabric()
    fabric.domains += [
        {
            "id": "f-sales",
            "displayName": "Sales",
            "description": "",
            "parentDomainId": None,
        },
        {
            "id": "f-emea",
            "displayName": "Sales EMEA",
            "description": "",
            "parentDomainId": emea_parent,
        },
    ]
    return fabric


def test_reusing_a_subdomain_under_another_parent_is_explained():
    session, _, _ = _session(_hierarchy_fabric(fakes.FABRIC_FINANCE))
    session.decide(_domain_op(session.plan(), "Sales")["op_id"], "reuse", "f-sales")
    plan = session.decide(
        _domain_op(session.plan(), "Sales EMEA")["op_id"], "reuse", "f-emea"
    )
    warnings = " ".join(_domain_op(plan, "Sales EMEA")["warnings"])
    assert "sits under 'Finance', while Purview places it under 'Sales'" in warnings


def test_reusing_a_matching_hierarchy_has_no_hierarchy_warning():
    session, _, _ = _session(_hierarchy_fabric("f-sales"))
    session.decide(_domain_op(session.plan(), "Sales")["op_id"], "reuse", "f-sales")
    plan = session.decide(
        _domain_op(session.plan(), "Sales EMEA")["op_id"], "reuse", "f-emea"
    )
    assert not any(
        "Fabric hierarchy" in w for w in _domain_op(plan, "Sales EMEA")["warnings"]
    )


def _mixed_workspace(session):
    events = next(m["source_key"] for m in session.matches() if m["name"] == "events")
    return session.decide(
        events, "match", {"workspace_id": fakes.WS_SALES, "item_id": fakes.ITEM_OTHER}
    )


def test_mixed_domains_in_one_workspace_are_never_chosen_automatically():
    session, _, _ = _session()
    op = _op(_mixed_workspace(session), f"workspace_domain|{fakes.WS_SALES}")
    assert op["status"] == "needs_decision"
    assert {c["value"] for c in op["choices"]} == {
        f"unified_catalog:governance_domain:{fakes.DOMAIN_SALES}",
        f"unified_catalog:governance_domain:{fakes.DOMAIN_FIN}",
    }


def test_reused_domain_effects_are_disclosed_or_block_until_reviewed():
    fabric = fakes.FakeFabric()
    fabric.tags = [
        {
            "id": "t-dom",
            "displayName": "Old",
            "scope": {"type": "Domain", "domainId": "old-domain"},
        }
    ]
    fabric._item(fakes.WS_SALES, fakes.ITEM_OTHER)["tags"] = [
        {"id": "t-dom", "displayName": "Old"}
    ]
    session, _, _ = _session(fabric)
    _mixed_workspace(session)
    session.decide(
        _domain_op(session.plan(), "Finance")["op_id"], "reuse", fakes.FABRIC_FINANCE
    )
    plan = session.decide(
        f"workspace_domain|{fakes.WS_SALES}",
        "domain",
        f"unified_catalog:governance_domain:{fakes.DOMAIN_FIN}",
    )
    op = _op(plan, f"workspace_domain|{fakes.WS_SALES}")
    assert any("domain-scoped tag" in w for w in op["warnings"])
    assert op["status"] == "blocked" and "default sensitivity label" in " ".join(
        op["warnings"]
    )
    session.approve()
    assert f"workspace_domain|{fakes.WS_SALES}" not in session.approved_operations()

    plan = session.decide(op["op_id"], "attest", True)
    attested = _op(plan, f"workspace_domain|{fakes.WS_SALES}")
    assert (
        attested["status"] == "ready"
        and attested["attestation"]["actor"] == "adi@contoso.com"
    )

    fabric.default_labels_readable = True
    fabric.default_labels[fakes.FABRIC_FINANCE] = fakes.LABEL_GENERAL
    op = _op(session.plan(), f"workspace_domain|{fakes.WS_SALES}")
    assert any(
        "applies to new items" in w and "does not relabel every item" in w
        for w in op["warnings"]
    )


# FR-26 descriptions ---------------------------------------------------------------------------------
def test_empty_item_description_receives_the_source_value():
    session, _, _ = _session()
    op = _op(session.plan(), f"item_description|{LH}")
    assert (
        op["status"] == "ready"
        and op["before"] == ""
        and op["after"] == "Curated sales data"
    )


def test_existing_description_is_kept_unless_overwrite_is_chosen():
    session, fabric, _ = _session()
    op = _op(session.plan(), f"item_description|{DS}")
    assert op["status"] == "excluded" and not op["included"]
    session.approve()
    session.execute()
    assert (
        fabric._item(fakes.WS_SALES, fakes.ITEM_DS)["description"]
        == "Existing curated text"
    )
    plan = session.decide(op["op_id"], "overwrite", True)
    assert _op(plan, f"item_description|{DS}")["status"] == "ready"


@pytest.mark.parametrize("length,ok", [(256, True), (257, False)])
def test_item_descriptions_are_limited_to_256_without_truncation(length, ok):
    session, _, _ = _session()
    plan = session.decide(f"item_description|{LH}", "value", "y" * length)
    op = _op(plan, f"item_description|{LH}")
    assert (op["status"] == "ready") is ok
    assert len(op["after"]) == length


def test_table_metadata_is_not_appended_to_the_item():
    session, _, _ = _session()
    plan = session.plan()
    assert _op(plan, f"item_description|{LH}")["after"] == "Curated sales data"
    deferred = {d["capability"] for d in plan["deferred"]}
    assert {
        "Table and column descriptions",
        "Table and column tag assignments",
        "Table and column sensitivity labels",
    } <= deferred


# FR-27 / FR-28 labels ---------------------------------------------------------------------------------
def test_label_operation_discloses_propagation_and_skips_identical_labels():
    session, fabric, _ = _session()
    op = _op(session.plan(), f"item_label|{LH}")
    assert op["status"] == "ready" and op["after"] == {
        "label_id": fakes.LABEL_CONFIDENTIAL
    }
    assert any("automatically generated related items" in n for n in op["irreversible"])
    fabric.item_labels[fakes.ITEM_LH] = fakes.LABEL_CONFIDENTIAL
    assert _op(session.plan(), f"item_label|{LH}")["status"] == "noop"


@pytest.mark.parametrize(
    "existing,status", [(fakes.LABEL_HIGHLY, "blocked"), (fakes.LABEL_GENERAL, "ready")]
)
def test_existing_labels_are_never_downgraded_automatically(existing, status):
    fabric = fakes.FakeFabric()
    fabric.item_labels[fakes.ITEM_LH] = existing
    session, _, _ = _session(fabric)
    assert _op(session.plan(), f"item_label|{LH}")["status"] == status


def test_labels_need_a_user_identity_and_verifiable_policy():
    fabric = fakes.FakeFabric()
    fabric.service_principal = True
    session, _, _ = _session(fabric)
    op = _op(session.plan(), f"item_label|{LH}")
    assert op["status"] == "blocked" and "user identity" in " ".join(op["blockers"])
    fabric.service_principal = False
    fabric.labels_readable = False
    op = _op(session.plan(), f"item_label|{LH}")
    assert op["status"] == "blocked" and "reviewer" in " ".join(op["blockers"])
    assert (
        _op(session.decide(op["op_id"], "attest", True), f"item_label|{LH}")["status"]
        == "ready"
    )


def test_only_global_label_ids_are_interpreted_as_sensitivity_labels():
    assert source_label_of(
        {"payload": {"attributes": {"sensitivityLabel": fakes.LABEL_GENERAL}}}
    ) == (fakes.LABEL_GENERAL, None)
    assert source_label_of(
        {"payload": {"sensitivityLabel": "Confidential - GDPR"}}
    ) == (None, "Confidential - GDPR")
    assert source_label_of(
        {"payload": {"classifications": [{"typeName": "MICROSOFT.LABEL"}]}}
    ) == (None, None)


# FR-29 / FR-49 deferred metadata and tags ----------------------------------------------------------------
def test_only_native_asset_tags_become_fabric_tags():
    session, _, _ = _session()
    plan = session.plan()
    tag_ops = [
        op for op in plan["operations"] if op["kind"] in ("create_tag", "reuse_tag")
    ]
    assert sorted(op["destination"]["name"] for op in tag_ops) == [
        "finance-certified",
        "pii",
    ]
    deferred = {d["capability"]: d for d in plan["deferred"]}
    for capability in (
        "Glossary terms (Data Map)",
        "Classification definitions",
        "Critical data elements",
        "Term assignments",
    ):
        assert (
            "never" in deferred[capability]["reason"]
            or "no tag" in deferred[capability]["reason"].lower()
        )
    assert (
        "never promoted or certified" in deferred["Data-product endorsement"]["reason"]
    )
    assert "never turned into permissions" in deferred["Owners and contacts"]["reason"]


def test_existing_tag_is_offered_for_explicit_reuse_with_its_identity():
    fabric = fakes.FakeFabric()
    fabric.tags = [{"id": "tag-pii", "displayName": "PII", "scope": {"type": "Tenant"}}]
    session, _, _ = _session(fabric)
    op = _op(session.plan(), "tag|pii")
    assert op["kind"] == "reuse_tag" and op["destination"]["tag_id"] == "tag-pii"
    assert "tag-pii" in op["destination_label"] and "Tenant" in op["destination_label"]


def test_same_tag_name_in_several_scopes_needs_a_choice():
    fabric = fakes.FakeFabric()
    fabric.tags = [
        {
            "id": "pii-a",
            "displayName": "pii",
            "scope": {"type": "Domain", "domainId": "d-a"},
        },
        {
            "id": "pii-b",
            "displayName": "pii",
            "scope": {"type": "Domain", "domainId": "d-b"},
        },
    ]
    session, _, _ = _session(fabric)
    assert _op(session.plan(), "tag|pii")["status"] == "needs_decision"
    plan = session.decide("tag|pii", "reuse", "pii-b")
    assert _op(plan, "tag|pii")["destination"]["tag_id"] == "pii-b"
    # pii-b is scoped to a domain the item's workspace is not in.
    assert "not available" in " ".join(_op(plan, f"item_tags|{LH}")["blockers"])


def _finance_tag_fabric():
    fabric = fakes.FakeFabric()
    fabric.tags = [
        {
            "id": "pii-fin",
            "displayName": "pii",
            "scope": {"type": "Domain", "domainId": fakes.FABRIC_FINANCE},
        }
    ]
    return fabric


def test_domain_tags_are_checked_against_the_planned_workspace_domain():
    session, _, _ = _session(_finance_tag_fabric())
    _mixed_workspace(session)
    session.decide(
        _domain_op(session.plan(), "Finance")["op_id"], "reuse", fakes.FABRIC_FINANCE
    )
    move = f"workspace_domain|{fakes.WS_SALES}"
    plan = session.decide(
        move, "domain", f"unified_catalog:governance_domain:{fakes.DOMAIN_FIN}"
    )
    op = _op(plan, f"item_tags|{LH}")
    # The workspace is in no domain today, but the tags run after the move.
    assert move in op["depends_on"]
    assert "not available" not in " ".join(op["blockers"])


def test_parent_domain_tags_are_available_in_a_subdomain():
    fabric = _finance_tag_fabric()
    fabric.domains.append(
        {
            "id": "sub-fin",
            "displayName": "Payables",
            "description": "",
            "parentDomainId": fakes.FABRIC_FINANCE,
        }
    )
    fabric.workspace_domain[fakes.WS_SALES] = "sub-fin"
    session, _, _ = _session(fabric)
    plan = session.decide(f"workspace_domain|{fakes.WS_SALES}", "include", False)
    assert "not available" not in " ".join(_op(plan, f"item_tags|{LH}")["blockers"])
    fabric.workspace_domain[fakes.WS_SALES] = None
    session, _, _ = _session(fabric)
    plan = session.decide(f"workspace_domain|{fakes.WS_SALES}", "include", False)
    assert "not available" in " ".join(_op(plan, f"item_tags|{LH}")["blockers"])


def test_an_applied_domain_tag_keeps_its_scope():
    fabric = _finance_tag_fabric()
    session, _, _ = _session(fabric)
    session.approve()
    session.execute()
    assert session.state.get("tasks", "tag|pii")["status"] == contract.APPLIED
    op = _op(session.plan(), "tag|pii")
    assert op["status"] == "applied"
    assert op["destination"]["scope"] == {
        "type": "Domain",
        "domainId": fakes.FABRIC_FINANCE,
    }


def test_ten_tag_limit_blocks_additions_without_removing_tags():
    fabric = fakes.FakeFabric()
    fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["tags"] = [
        {"id": f"t{i}", "displayName": f"t{i}"} for i in range(9)
    ]
    session, _, _ = _session(fabric)
    op = _op(session.plan(), f"item_tags|{LH}")
    assert op["status"] == "blocked" and "exceed 10" in op["blockers"][0]
    session.approve()
    session.execute()
    assert len(fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["tags"]) == 9


def test_invalid_tag_names_are_blocked_without_substitution(monkeypatch):
    original = fakes.fabric_datamap_entities

    def entities():
        result = original()
        result["g-lh-sales"]["labels"] = [" leading", "x" * 41]
        return result

    monkeypatch.setattr(fakes, "fabric_datamap_entities", entities)
    session, _, _ = _session()
    plan = session.plan()
    for name in (" leading", "x" * 41):
        op = _op(plan, f"tag|{name.casefold()}")
        assert (
            op["status"] == "blocked"
            and "not a valid Fabric tag name" in op["blockers"][0]
        )


def test_a_change_without_a_required_input_is_never_ready():
    """Whatever planned it, a landing without its connection asks for one: it is not
    ready, approvable or counted as decided (live round 3)."""

    from sempy_labs.migration._purview_to_fabric._planning import (
        NEEDS_DECISION,
        READY,
        propagate_dependencies,
        ready_to_approve,
    )

    op = {
        "op_id": "shortcut|x",
        "title": "Shortcut to 'web_events'",
        "status": READY,
        "included": True,
        "depends_on": [],
        "blockers": [],
        "inputs": [
            {"aspect": "workspace", "value": "ws"},
            {"aspect": "lakehouse", "value": "", "planned": True},
            {"aspect": "connection", "value": ""},
        ],
    }
    assert not ready_to_approve(op)
    propagate_dependencies([op])
    assert op["status"] == NEEDS_DECISION
    assert op["blockers"] == [
        "Choose the Fabric connection to use, or create one. Source credentials are "
        "never reused."
    ]
    op["inputs"][2]["value"], op["status"], op["blockers"] = "conn", READY, []
    propagate_dependencies([op])
    assert op["status"] == READY and ready_to_approve(op)
