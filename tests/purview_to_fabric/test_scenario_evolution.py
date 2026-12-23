"""Continuous evolution (FR-12, FR-13, FR-31): several import rounds on one migration state.

Each scenario imports a subset, changes Purview (new, edited, renamed, moved and deleted
assets) and Fabric (edits made outside the tool), reassesses, approves more and repeats.
After every round the plan holds one operation per base operation, no write is repeated,
and generation chains stay contiguous and distinguishable (AC-13.2).
"""

import pytest

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._effects import dispatch_record
from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore
from tests.purview_to_fabric import fakes
from tests.purview_to_fabric import scenario_support as sc
from tests.purview_to_fabric.scenario_support import (
    DESC_LH,
    DESC_OPS,
    EMEA,
    FIN,
    LABEL_DS,
    LABEL_LH,
    SALES,
    TAG_FIN,
    TAG_GOLD,
    TAG_PII,
    TAGS_LH,
    WS,
)

TAGS_OPS = f"item_tags|{sc.OPS_ITEM}"
NOTEBOOK = "44444444-0000-0000-0000-0000000000aa"


def _start(fabric=None):
    fabric = fabric or fakes.FakeFabric()
    session, http = fakes.make_session(
        store=MemoryStateStore(), fabric=fabric, fabric_assets=True
    )
    session.connect()
    session.inventory()
    session.decide(FIN, "reuse", fakes.FABRIC_FINANCE)
    return session, fabric, http


def _imported(fabric=None):
    session, fabric, http = _start(fabric)
    session.approve()
    session.execute()
    return session, fabric, http


def _fingerprints(session):
    return {op_id: op["fingerprint"] for op_id, op in sc.ops(session).items()}


def _lh(fabric):
    return fabric._item(fakes.WS_SALES, fakes.ITEM_LH)


def _tag_names(fabric, item):
    names = {t["id"]: t["displayName"] for t in fabric.tags}
    return sorted(names.get(t["id"]) for t in item["tags"])


def _add_notebook(fabric):
    fabric.items[fakes.WS_SALES].append(
        {
            "id": NOTEBOOK,
            "type": "Notebook",
            "displayName": "Steward notebook",
            "description": "",
            "tags": [],
        }
    )


def _round(session, fabric):
    """Reassess, check the round invariants and return the report and the write mark."""

    report = session.reassess()
    sc.assert_round_invariants(session, fabric)
    return report, len(fabric.writes)


# The full multi-round journey -----------------------------------------------------------------------
def test_continuous_evolution_over_seven_rounds():
    session, fabric, http = _start()

    # Round 1: import definitions and one description only.
    first = [SALES, EMEA, FIN, TAG_PII, TAG_FIN, DESC_LH]
    session.approve(first)
    summary = session.execute()
    assert set(summary["applied"]) == set(first)
    assert [w[0] for w in fabric.writes] == [
        "create_domain",
        "create_domain",
        "set_item_description",
        "create_tag",
        "create_tag",
    ]  # the reused Finance domain is recorded, never written
    leftover = {WS, TAGS_LH, LABEL_LH, LABEL_DS}
    assert set(summary["not_approved"]) == leftover
    sc.assert_round_invariants(session, fabric)

    # Round 2: nothing changed - nothing new, same plan revision and fingerprints, no writes.
    prints = _fingerprints(session)
    revision = session.latest_plan()["revision"]
    report, mark = _round(session, fabric)
    assert report["source"] == {"new": [], "changed": [], "removed": []}
    assert report["new_work"] == [] and report["superseding"] == []
    assert report["drifted"] == [] and report["source_removed"] == []
    assert set(report["proposed_changes"]) == leftover  # still awaiting approval
    assert session.latest_plan()["revision"] == revision
    assert _fingerprints(session) == prints
    session.execute()
    assert len(fabric.writes) == mark

    # Round 3: approve the rest, then Purview and Fabric both change before execution.
    session.approve(sorted(leftover))
    sc.add_entity(http, sc.ops_dashboard_entity())
    sc.set_attribute(http, "g-lh-sales", "description", "Curated sales data v2")
    sc.set_entity_labels(http, "g-lh-sales", ["finance-certified", "pii", "gold"])
    sc.set_attribute(http, "g-lh-sales", "name", "lh_sales_curated")  # same GUID
    _lh(fabric)["description"] = "Edited by a steward"
    emea_id = sc.task(session, EMEA)["result"]["id"]
    fabric.domains = [d for d in fabric.domains if d["id"] != emea_id]
    _add_notebook(fabric)
    report, mark = _round(session, fabric)
    assert report["source"]["new"] == ["Ops"]
    assert "lh_sales_curated" in report["source"]["changed"]
    assert set(report["new_work"]) == {DESC_OPS, TAGS_OPS, TAG_GOLD}
    assert set(report["drifted"]) == {EMEA, DESC_LH}
    plan = sc.ops(session)
    # The renamed asset keeps its identity: same operations, same Fabric item.
    lh_match = next(
        m for m in session.matches() if m["source_key"] == "data_map:asset:g-lh-sales"
    )
    assert lh_match["status"] == "matched" and lh_match["item"]["id"] == fakes.ITEM_LH
    assert {TAGS_LH, LABEL_LH, WS} <= set(plan)
    # The steward's edit is a conflict needing a choice, never proposed for overwrite.
    gen2 = plan[f"gen2|{DESC_LH}"]
    assert gen2["supersedes"] == DESC_LH
    assert (gen2["status"], gen2["choice"]) == ("excluded", "keep")
    assert f"gen2|{DESC_LH}" not in report["proposed_changes"]
    assert (
        plan[EMEA]["status"] == "applied"
    )  # the deleted domain is reported, not recreated
    summary = session.execute()
    # Only approvals whose operations changed are refused; an unrelated one still runs.
    assert summary["applied"] == [LABEL_DS]
    assert set(summary["blocked"]) == {WS, TAGS_LH, LABEL_LH}
    assert sc.writes(fabric)[mark:] == [("set_label", fakes.LABEL_CONFIDENTIAL, 1)]
    for op_id in (WS, TAGS_LH, LABEL_LH):
        assert (
            "Changed since approval"
            in sc.task(session, op_id)["outcomes"][-1]["detail"]
        )
    assert _lh(fabric)["description"] == "Edited by a steward"

    # Round 4: approve everything ready again; the conflict and the deleted domain stay.
    session.approve()
    summary = session.execute()
    assert set(summary["applied"]) == {
        WS,
        TAGS_LH,
        LABEL_LH,
        TAG_GOLD,
        DESC_OPS,
        TAGS_OPS,
    }
    assert f"gen2|{DESC_LH}" not in summary["applied"]
    assert _lh(fabric)["description"] == "Edited by a steward"
    assert _tag_names(fabric, _lh(fabric)) == ["finance-certified", "gold", "pii"]
    assert emea_id not in [d["id"] for d in fabric.domains]
    assert [w for w in fabric.writes if w[0] == "create_domain"][2:] == []
    sc.assert_round_invariants(session, fabric)

    # Round 5: a tool-owned value changes in Purview; a tool-applied tag is removed in Fabric.
    sc.set_attribute(http, "g-ops", "description", "Operations dashboard v2")
    pii_id = sc.task(session, TAG_PII)["result"]["id"]
    _lh(fabric)["tags"] = [t for t in _lh(fabric)["tags"] if t["id"] != pii_id]
    report, mark = _round(session, fabric)
    assert f"gen2|{DESC_OPS}" in report["superseding"]
    assert f"gen2|{DESC_OPS}" in report["proposed_changes"]
    assert TAGS_LH in report["drifted"]
    session.approve([f"gen2|{DESC_OPS}"])
    session.execute()
    assert sc.writes(fabric)[mark:] == [
        ("set_item_description", fakes.ITEM_OTHER, "Operations dashboard v2")
    ]
    assert "pii" not in _tag_names(fabric, _lh(fabric))
    original, replacement = sc.task(session, DESC_OPS), sc.task(
        session, f"gen2|{DESC_OPS}"
    )
    assert original["status"] == replacement["status"] == contract.APPLIED
    assert replacement["supersedes"] == DESC_OPS
    assert dispatch_record(original)["after"] == "Operations dashboard"
    assert [
        c["task_id"] for c in session.undo_candidates() if DESC_OPS in c["task_id"]
    ] == [f"gen2|{DESC_OPS}"]

    # Round 6: the lakehouse moves to another domain and the model is deleted in Purview.
    sc.move_uc_asset(http, "g-lh-sales", fakes.DOMAIN_FIN)
    sc.remove_entity(http, "g-ds-revenue")
    report, mark = _round(session, fabric)
    assert "Revenue Model" in report["source"]["removed"]
    assert report["source_removed"] == [LABEL_DS]  # reported, never removed
    move = sc.ops(session)[f"gen2|{WS}"]
    assert move["supersedes"] == WS and move["status"] == "ready"
    assert move["destination"]["domain"] == {"op": FIN}
    session.execute()
    assert len(fabric.writes) == mark
    assert fabric.item_labels[fakes.ITEM_DS] == fakes.LABEL_CONFIDENTIAL
    assert (
        fabric.workspace_domain[fakes.WS_SALES]
        == sc.task(session, SALES)["result"]["id"]
    )

    # Round 7: decline the remaining proposals; an unchanged reassessment then proposes nothing.
    for op_id in session.reassess()["proposed_changes"]:
        session.decide(op_id, "include", False)
    report, mark = _round(session, fabric)
    revision = session.latest_plan()["revision"]
    report, mark = _round(session, fabric)
    assert report["proposed_changes"] == [] and report["new_work"] == []
    assert report["message"] == "Nothing new to change."
    assert report["source_removed"] == [LABEL_DS]  # still reported in later rounds
    assert session.latest_plan()["revision"] == revision
    session.approve()
    session.execute()
    assert len(fabric.writes) == mark


# Focused multi-round properties -----------------------------------------------------------------------
def test_unchanged_rounds_keep_plan_revision_fingerprints_and_writes_stable():
    session, fabric, _ = _imported()
    prints = _fingerprints(session)
    revision = session.latest_plan()["revision"]
    writes, snapshots = len(fabric.writes), set()
    for _ in range(4):
        report = session.reassess()
        snapshots.add(report["snapshot_id"])
        assert report["proposed_changes"] == [] and report["new_work"] == []
        assert report["drifted"] == [] and report["capability_changes"] == []
        session.approve()
        session.execute()
        assert session.latest_plan()["revision"] == revision
        assert _fingerprints(session) == prints
    assert len(snapshots) == 4  # every round really re-read Purview
    assert len(fabric.writes) == writes


def test_a_renamed_asset_or_item_is_matched_by_identity_never_by_name():
    session, fabric, http = _imported()
    plan_ids, writes = set(sc.ops(session)), len(fabric.writes)
    # Round 2: Purview renames the lakehouse to the name of another Fabric item.
    sc.set_attribute(http, "g-lh-sales", "name", "Revenue Model")
    report = session.reassess()
    assert report["new_work"] == [] and report["proposed_changes"] == []
    # Round 3: Fabric renames the item as well; Purview renames a domain.
    _lh(fabric)["displayName"] = "lh_sales_renamed"
    sc.edit_domains(
        http,
        lambda domains: [
            dict(d, name="Sales and Marketing") if d["id"] == fakes.DOMAIN_SALES else d
            for d in domains
        ],
    )
    report = session.reassess()
    assert report["new_work"] == [] and report["proposed_changes"] == []
    assert "Sales and Marketing" in report["source"]["changed"]
    # Round 4: execution after both renames changes nothing and creates no duplicate.
    session.approve()
    session.execute()
    assert set(sc.ops(session)) == plan_ids
    assert len(fabric.writes) == writes
    matched = {m["source_key"]: m["item"]["id"] for m in session.matches() if m["item"]}
    assert matched["data_map:asset:g-lh-sales"] == fakes.ITEM_LH
    assert matched["data_map:asset:g-ds-revenue"] == fakes.ITEM_DS
    sc.assert_round_invariants(session, fabric)


def test_approvals_are_invalidated_only_by_changes_to_their_own_operations():
    session, fabric, http = _start()
    session.approve([SALES, EMEA, DESC_LH, TAG_PII, TAG_FIN, TAGS_LH, LABEL_DS])
    # Round 2: unrelated source and destination changes.
    sc.add_entity(http, sc.ops_dashboard_entity())
    sc.edit_domains(
        http,
        lambda domains: domains
        + [{"id": "aaaaaaaa-0000-0000-0000-000000000009", "name": "Marketing"}],
    )
    fabric._item(fakes.WS_SALES, fakes.ITEM_SALES_A)["description"] = "Edited"
    session.reassess()
    summary = session.execute()
    assert set(summary["applied"]) == {
        SALES,
        EMEA,
        DESC_LH,
        TAG_PII,
        TAG_FIN,
        TAGS_LH,
        LABEL_DS,
    }
    assert summary["blocked"] == []
    # Round 3: an approval made before a change to its own source is refused.
    session.approve([LABEL_LH])
    sc.edit_entity(
        http,
        "g-lh-sales",
        lambda e: e["attributes"].__setitem__("sensitivityLabel", fakes.LABEL_HIGHLY),
    )
    session.reassess()
    writes = len(fabric.writes)
    summary = session.execute()
    assert summary["blocked"] == [LABEL_LH] and len(fabric.writes) == writes
    # Round 4: the refreshed review approves what is now planned.
    op = sc.ops(session)[LABEL_LH]
    assert op["after"] == {"label_id": fakes.LABEL_HIGHLY.lower()}
    session.approve([LABEL_LH])
    session.execute()
    assert fabric.item_labels[fakes.ITEM_LH] == fakes.LABEL_HIGHLY
    sc.assert_round_invariants(session, fabric)


def test_a_workspace_member_added_after_approval_needs_a_fresh_review():
    session, fabric, _ = _start()
    session.approve([SALES, EMEA, WS])
    _add_notebook(fabric)  # it would move with the workspace too
    summary = session.execute()
    assert WS not in summary["applied"]


def test_each_superseding_generation_keeps_its_predecessor_distinguishable():
    session, fabric, http = _start()
    session.approve([DESC_LH])
    session.execute()
    values = ["Curated sales data", "v2", "v3", "v4"]
    for generation, value in enumerate(values[1:], start=2):
        sc.set_attribute(http, "g-lh-sales", "description", value)
        report = session.reassess()
        current = f"gen{generation}|{DESC_LH}"
        assert report["superseding"] == [current]
        session.approve([current])
        session.execute()
        assert _lh(fabric)["description"] == value
        sc.assert_round_invariants(session, fabric)
    chain = [DESC_LH] + [f"gen{g}|{DESC_LH}" for g in range(2, 5)]
    for previous, current, value in zip([None] + chain, chain, values):
        record = sc.task(session, current)
        assert record["status"] == contract.APPLIED
        assert record.get("supersedes") == previous
        assert dispatch_record(record)["after"] == value
    assert [
        c["task_id"] for c in session.undo_candidates() if DESC_LH in c["task_id"]
    ] == [chain[-1]]
    # Nothing changed since: the latest generation is in place and nothing is proposed.
    assert session.reassess()["superseding"] == []


def test_deleted_source_objects_stay_reported_and_return_under_their_identity():
    session, fabric, http = _imported()
    before = (_lh(fabric)["description"], list(_lh(fabric)["tags"]))
    writes = len(fabric.writes)
    # Round 2: the lakehouse asset is deleted in Purview.
    sc.remove_entity(http, "g-lh-sales")
    report = session.reassess()
    assert "lh_sales" in report["source"]["removed"]
    assert {DESC_LH, TAGS_LH, LABEL_LH} <= set(report["source_removed"])
    # Round 3: still reported although this inventory saw no change.
    report = session.reassess()
    assert report["source"]["removed"] == []
    assert {DESC_LH, TAGS_LH, LABEL_LH} <= set(report["source_removed"])
    session.approve()
    session.execute()
    assert (_lh(fabric)["description"], _lh(fabric)["tags"]) == before
    assert fabric.item_labels[fakes.ITEM_LH] == fakes.LABEL_CONFIDENTIAL
    # Round 4: restored in Purview under the same GUID: the same operations, already done.
    http.routes = fakes.purview_routes(fabric_assets=True)
    report = session.reassess()
    assert report["source_removed"] == [] and report["new_work"] == []
    assert report["proposed_changes"] == []
    assert len(fabric.writes) == writes
    sc.assert_round_invariants(session, fabric)


def test_destination_edits_outside_the_tool_are_reported_every_round_never_reverted():
    session, fabric, http = _imported()
    sales_id = sc.task(session, SALES)["result"]["id"]
    emea_id = sc.task(session, EMEA)["result"]["id"]
    _lh(fabric)["description"] = "Edited by a steward"
    fabric.domains = [d for d in fabric.domains if d["id"] != emea_id]
    writes = len(fabric.writes)
    for _ in range(3):
        report = session.reassess()
        assert {DESC_LH, EMEA} <= set(report["drifted"])
        session.approve()
        session.execute()
        assert len(fabric.writes) == writes
        assert _lh(fabric)["description"] == "Edited by a steward"
        assert emea_id not in [d["id"] for d in fabric.domains]
        assert sales_id in [d["id"] for d in fabric.domains]
    # Only an explicit overwrite decision replaces the steward's text.
    session.decide(f"gen2|{DESC_LH}", "overwrite", True)
    session.approve([f"gen2|{DESC_LH}"])
    session.execute()
    assert _lh(fabric)["description"] == "Curated sales data"
    assert [w[0] for w in fabric.writes[writes:]] == ["set_item_description"]


def _remove_applied_tag(session, fabric):
    pii_id = sc.task(session, TAG_PII)["result"]["id"]
    _lh(fabric)["tags"] = [t for t in _lh(fabric)["tags"] if t["id"] != pii_id]
    return TAGS_LH


def _move_workspace_elsewhere(session, fabric):
    fabric.workspace_domain[fakes.WS_SALES] = fakes.FABRIC_FINANCE
    return WS


def _edit_description(session, fabric):
    _lh(fabric)["description"] = "Edited by a steward"
    return DESC_LH


_SILENT_REVERT = (
    "BUG: a divergent Fabric edit of a tool-applied {} is re-proposed as a ready "
    "superseding generation, so approve() reverts it without an explicit overwrite choice."
)


@pytest.mark.parametrize(
    "edit",
    [
        _edit_description,
        pytest.param(_remove_applied_tag),
        pytest.param(_move_workspace_elsewhere),
    ],
)
def test_a_blanket_approval_never_reverts_an_edit_made_in_fabric(edit):
    session, fabric, _ = _imported()
    base = edit(session, fabric)
    report = session.reassess()
    assert base in report["drifted"]
    writes = len(fabric.writes)
    session.approve()
    session.execute()
    assert fabric.writes[writes:] == []
    op = sc.ops(session)[f"gen2|{base}"]
    assert op["status"] in ("needs_decision", "excluded", "blocked")
