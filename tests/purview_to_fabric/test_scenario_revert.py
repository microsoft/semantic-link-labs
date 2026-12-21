"""Revert (FR-32..FR-34, FR-50, NFR-06): undoing what the tool did, and only that.

Every reversible operation kind the tool executes is undone once, with provenance, and
a repeated undo changes nothing. Unsafe reversals (later edits, reused resources,
dependants, labels) leave Fabric unchanged. The tenant this targets stamps a protected
default sensitivity label on every new item, so labels the item already had are kept.
"""

import inspect
from typing import Any, Callable, Dict, List, NamedTuple

import pytest

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._report import render_markdown
from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore
from tests.purview_to_fabric import fakes
from tests.purview_to_fabric import scenario_support as sc
from tests.purview_to_fabric.scenario_support import (
    DESC_LH,
    DESC_OPS,
    EMEA,
    FIN,
    LABEL_LH,
    LAKE,
    SALES,
    SQL,
    START,
    TAG_FIN,
    TAG_GOLD,
    TAG_PII,
    TAGS_LH,
    WS,
)

FIN_DESC = f"domain_description|unified_catalog:governance_domain:{fakes.DOMAIN_FIN}"
LAKE_KEY = (fakes.WORKSPACE_ID, fakes.LAKEHOUSE_LANDING, "Files", "landing")
LAKE_TARGET = {
    "adlsGen2": {
        "location": "https://contoso.dfs.core.windows.net",
        "subpath": "/raw/landing",
        "connectionId": fakes.CONN_ADLS,
    }
}
ACTOR = "adi@contoso.com"


class Case(NamedTuple):
    session: Any
    fabric: Any
    http: Any
    selection: List[str]
    kinds: List[str]
    present: Callable[[], bool]
    reverted: Callable[[], bool]
    decisions: Dict[Any, Any] = {}


def _session(fabric=None, before_inventory=None, landing=False):
    fabric = fabric or sc.ScenarioFabric()
    session, http = fakes.make_session(
        store=MemoryStateStore(),
        fabric=fabric,
        fabric_assets=True,
        landing_assets=landing,
    )
    if before_inventory:
        before_inventory(http)
    session.connect()
    session.inventory()
    return session, fabric, http


def _run(session, op_ids):
    session.approve(op_ids)
    session.execute()
    session.execute()  # a mirror start waits for a verified mirror identity
    for op_id in op_ids:
        assert sc.task(session, op_id)["status"] == contract.APPLIED, op_id


def _ids(records):
    return [r["id"] for r in records]


def _lh(fabric):
    return fabric._item(fakes.WS_SALES, fakes.ITEM_LH)


def _prepare_sql(session):
    session.decide(SQL, "connection", fakes.CONN_SQL)
    for key in sc.SQL_PREREQS:
        session.decide(SQL, f"prereq:{key}", True)
    session.decide(START, "prereq:source_access", True)


def _prepare_lake(session):
    session.decide(LAKE, "connection", fakes.CONN_ADLS)
    session.decide(LAKE, "lakehouse", fakes.LAKEHOUSE_LANDING)


# -- one builder per reversible operation kind ------------------------------------------------------
def _create_domain(fabric=None):
    session, fabric, http = _session(fabric)
    _run(session, [SALES, EMEA])
    sales, emea = (sc.task(session, t)["result"]["id"] for t in (SALES, EMEA))
    return Case(
        session,
        fabric,
        http,
        [EMEA],
        ["delete_domain"],
        lambda: emea in _ids(fabric.domains),
        lambda: emea not in _ids(fabric.domains) and sales in _ids(fabric.domains),
    )


def _finance(fabric):
    return next(d for d in fabric.domains if d["id"] == fakes.FABRIC_FINANCE)


def _reused_domain_description(fabric=None):
    def described(http):
        sc.edit_domains(
            http,
            lambda domains: [
                (
                    dict(d, description="Finance domain")
                    if d["id"] == fakes.DOMAIN_FIN
                    else d
                )
                for d in domains
            ],
        )

    session, fabric, http = _session(fabric, before_inventory=described)
    session.decide(FIN, "reuse", fakes.FABRIC_FINANCE)
    session.decide(FIN_DESC, "include", True)
    _run(session, [FIN, FIN_DESC])
    return Case(
        session,
        fabric,
        http,
        [FIN_DESC],
        ["restore_domain_description"],
        lambda: _finance(fabric)["description"] == "Finance domain",
        lambda: _finance(fabric)["description"] == "",
    )


def _assign_workspace(fabric=None):
    session, fabric, http = _session(fabric)
    _run(session, [SALES, EMEA, WS])
    sales = sc.task(session, SALES)["result"]["id"]
    return Case(
        session,
        fabric,
        http,
        [WS],
        ["restore_workspace_domain"],
        lambda: fabric.workspace_domain[fakes.WS_SALES] == sales,
        lambda: fabric.workspace_domain[fakes.WS_SALES] is None,
    )


def _item_description(fabric=None):
    session, fabric, http = _session(fabric)
    _run(session, [DESC_LH])
    return Case(
        session,
        fabric,
        http,
        [DESC_LH],
        ["restore_item_description"],
        lambda: _lh(fabric)["description"] == "Curated sales data",
        lambda: _lh(fabric)["description"] == "",
    )


def _create_tag(fabric=None):
    session, fabric, http = _session(fabric)
    _run(session, [TAG_PII])
    pii = sc.task(session, TAG_PII)["result"]["id"]
    return Case(
        session,
        fabric,
        http,
        [TAG_PII],
        ["delete_tag"],
        lambda: pii in _ids(fabric.tags),
        lambda: pii not in _ids(fabric.tags),
    )


def _apply_tags(fabric=None):
    session, fabric, http = _session(fabric)
    _run(session, [TAG_PII, TAG_FIN, TAGS_LH])
    return Case(
        session,
        fabric,
        http,
        [TAGS_LH],
        ["remove_item_tags"],
        lambda: len(_lh(fabric)["tags"]) == 2,
        lambda: _lh(fabric)["tags"] == [] and len(fabric.tags) == 2,
    )


def _mirror(session):
    return sc.task(session, SQL)["result"]["id"]


def _create_and_start_mirror(fabric=None):
    session, fabric, http = _session(fabric, landing=True)
    _prepare_sql(session)
    _run(session, [SQL, START])
    item = _mirror(session)
    return Case(
        session,
        fabric,
        http,
        [SQL, START],
        ["delete_mirror", "stop_mirror"],
        lambda: fabric.mirrors[item]["status"] == "Running",
        lambda: item not in fabric.mirrors
        and fabric._item(fakes.WORKSPACE_ID, item) is None,
        {(f"undo|{SQL}", "delete_data"): "delete"},
    )


def _start_mirror(fabric=None):
    session, fabric, http = _session(fabric, landing=True)
    _prepare_sql(session)
    _run(session, [SQL, START])
    item = _mirror(session)
    return Case(
        session,
        fabric,
        http,
        [START],
        ["stop_mirror"],
        lambda: fabric.mirrors[item]["status"] == "Running",
        lambda: fabric.mirrors[item]["status"] == "Stopped",
    )


def _create_shortcut(fabric=None):
    session, fabric, http = _session(fabric, landing=True)
    _prepare_lake(session)
    _run(session, [LAKE])
    storage = {k: list(v) for k, v in fabric.storage.items()}
    return Case(
        session,
        fabric,
        http,
        [LAKE],
        ["delete_shortcut"],
        lambda: LAKE_KEY in fabric.shortcuts,
        lambda: LAKE_KEY not in fabric.shortcuts and fabric.storage == storage,
    )


BUILDERS = {
    "create_domain": _create_domain,
    "set_domain_description": _reused_domain_description,
    "assign_workspace_domain": _assign_workspace,
    "set_item_description": _item_description,
    "create_tag": _create_tag,
    "apply_item_tags": _apply_tags,
    "create_mirror": _create_and_start_mirror,
    "start_mirror": _start_mirror,
    "create_shortcut": _create_shortcut,
}


# FR-33 every reversible kind, once, with provenance (AC-13.2, AC-33.4) ----------------------------------
@pytest.mark.parametrize("kind", sorted(BUILDERS))
def test_each_reversible_change_is_undone_once_with_provenance(kind):
    case = BUILDERS[kind]()
    session, fabric = case.session, case.fabric
    assert case.present()
    plan, summary = sc.undo(session, case.selection, decisions=case.decisions)
    ops = sc.by_reverses(plan)
    assert sorted(op["kind"] for op in ops.values()) == sorted(case.kinds)
    assert {op["status"] for op in ops.values()} == {"ready"}
    assert sorted(summary["applied"]) == sorted(f"undo|{t}" for t in case.selection)
    assert case.reverted()
    for task_id in case.selection:
        original, reversal = sc.task(session, task_id), sc.task(
            session, f"undo|{task_id}"
        )
        assert original["status"] == contract.REVERSED
        assert original["reversed_by"] == f"undo|{task_id}"
        assert original["outcomes"][-1]["status"] == contract.REVERSED
        assert any(o["status"] == contract.APPLIED for o in original["outcomes"])
        assert reversal["status"] == contract.APPLIED
        assert reversal["reverses"] == task_id
        assert reversal["outcomes"][-1]["actor"] == ACTOR
    sc.assert_history_consistent(session)
    assert "Reversals" in render_markdown(session.report())

    writes = len(fabric.writes)
    for _ in range(2):  # a repeated undo is a no-op (AC-33.4)
        plan, summary = sc.undo(session, case.selection, decisions=case.decisions)
        assert {op["status"] for op in plan["operations"]} == {"noop"}
        assert summary["applied"] == []
    assert len(fabric.writes) == writes and case.reverted()


# FR-34 unsafe reversal: edits made in Fabric after the migration ---------------------------------------------
def _rename_domain(case):
    emea = sc.task(case.session, EMEA)["result"]["id"]
    next(d for d in case.fabric.domains if d["id"] == emea)["displayName"] = "EMEA"
    return "renamed"


def _edit_domain_description(case):
    _finance(case.fabric)["description"] = "Edited by a domain admin"
    return "changed after the migration wrote it"


def _move_workspace(case):
    case.fabric.workspace_domain[fakes.WS_SALES] = fakes.FABRIC_FINANCE
    return "moved after the migration assigned it"


def _rename_tag(case):
    pii = sc.task(case.session, TAG_PII)["result"]["id"]
    next(t for t in case.fabric.tags if t["id"] == pii)["displayName"] = "PII-reviewed"
    return "renamed"


def _retarget_shortcut(case):
    case.fabric.shortcuts[LAKE_KEY]["target"]["adlsGen2"]["subpath"] = "/raw/other"
    return "point elsewhere"


def _stop_replication(case):
    case.fabric.mirrors[_mirror(case.session)]["status"] = "Stopped"
    return None  # nothing left to reverse


@pytest.mark.parametrize(
    "kind, edit",
    [
        ("create_domain", _rename_domain),
        ("set_domain_description", _edit_domain_description),
        ("assign_workspace_domain", _move_workspace),
        ("create_tag", _rename_tag),
        ("create_shortcut", _retarget_shortcut),
        ("start_mirror", _stop_replication),
    ],
)
def test_a_later_fabric_edit_is_kept_by_undo(kind, edit):
    case = BUILDERS[kind]()
    reason = edit(case)
    state, writes = sc.fabric_state(case.fabric), len(case.fabric.writes)
    plan, summary = sc.undo(case.session, case.selection)
    op = sc.by_reverses(plan)[case.selection[0]]
    if reason is None:
        assert op["status"] == "noop"
    else:
        assert op["status"] == "blocked"
        assert reason in " ".join(op["blockers"])
    assert summary["applied"] == []
    assert sc.fabric_state(case.fabric) == state
    assert len(case.fabric.writes) == writes
    assert sc.task(case.session, case.selection[0])["status"] == contract.APPLIED


@pytest.mark.parametrize(
    "kind, edit",
    [
        ("create_domain", _rename_domain),
        ("set_domain_description", _edit_domain_description),
        ("assign_workspace_domain", _move_workspace),
        ("create_shortcut", _retarget_shortcut),
    ],
)
def test_an_edit_between_undo_approval_and_execution_is_kept(kind, edit):
    case = BUILDERS[kind]()
    sc.attest_blocked(case.session, case.session.plan_undo(case.selection))
    case.session.approve_undo()
    edit(case)
    state, writes = sc.fabric_state(case.fabric), len(case.fabric.writes)
    summary = case.session.execute_undo()
    assert summary["blocked"] == [f"undo|{case.selection[0]}"]
    assert sc.fabric_state(case.fabric) == state
    assert len(case.fabric.writes) == writes


# NFR-06 reused resources are never deleted ------------------------------------------------------------------
def test_a_reused_domain_is_kept_while_the_description_the_tool_wrote_is_restored():
    case = _reused_domain_description()
    plan, _ = sc.undo(case.session, [FIN, FIN_DESC])
    ops = sc.by_reverses(plan)
    assert (ops[FIN]["kind"], ops[FIN]["status"]) == ("keep", "noop")
    assert ops[FIN_DESC]["status"] == "ready"
    assert fakes.FABRIC_FINANCE in _ids(case.fabric.domains)
    assert case.reverted()
    assert sc.writes(case.fabric, "delete_domain") == []


def test_a_reused_shortcut_is_never_deleted():
    fabric = sc.ScenarioFabric()
    fabric.create_shortcut(*LAKE_KEY, LAKE_TARGET)
    fabric.writes.clear()
    session, fabric, _ = _session(fabric, landing=True)
    _prepare_lake(session)
    assert sc.ops(session)[LAKE]["kind"] == "reuse_shortcut"
    _run(session, [LAKE])
    plan, _ = sc.undo(session, [LAKE])
    assert (plan["operations"][0]["kind"], plan["operations"][0]["status"]) == (
        "keep",
        "noop",
    )
    assert LAKE_KEY in fabric.shortcuts and fabric.writes == []


def test_a_shortcut_that_appeared_before_dispatch_is_never_deleted():
    session, fabric, _ = _session(landing=True)
    _prepare_lake(session)
    session.approve([LAKE])
    read = fabric.get_shortcut

    def created_concurrently(workspace_id, lakehouse_id, path, name):
        # Another actor creates the same shortcut just before the tool's write.
        frame, dispatching = inspect.currentframe(), False
        while frame is not None and not dispatching:
            dispatching = frame.f_code.co_name == "_dispatch_landing"
            frame = frame.f_back
        if dispatching and LAKE_KEY not in fabric.shortcuts:
            fabric.shortcuts[LAKE_KEY] = {
                "path": "Files",
                "name": "landing",
                "target": {"type": "adlsGen2", **LAKE_TARGET},
            }
        return read(workspace_id, lakehouse_id, path, name)

    fabric.get_shortcut = created_concurrently
    session.execute()
    fabric.get_shortcut = read
    assert sc.task(session, LAKE)["result"].get("existing") is True
    assert sc.writes(fabric, "create_shortcut") == []
    sc.undo(session, [LAKE])
    assert LAKE_KEY in fabric.shortcuts


# FR-32 dependants block deletion ---------------------------------------------------------------------------
def _assign_workspace_to(case, domain_id):
    case.fabric.workspace_domain[fakes.WORKSPACE_ID] = domain_id
    return "Workspace"


def _add_subdomain(case, domain_id):
    case.fabric.domains.append(
        {
            "id": "55555555-9999-0000-0000-000000000001",
            "displayName": "Nordics",
            "description": "",
            "parentDomainId": domain_id,
        }
    )
    return "Subdomain 'Nordics'"


def _add_domain_tag(case, domain_id):
    case.fabric.tags.append(
        {
            "id": "t-regional",
            "displayName": "Regional",
            "scope": {"type": "Domain", "domainId": domain_id},
        }
    )
    return "Domain tag 'Regional'"


def _set_default_label(case, domain_id):
    case.fabric.default_labels_readable = True
    case.fabric.default_labels[domain_id] = fakes.LABEL_CONFIDENTIAL
    return "default sensitivity label was set"


@pytest.mark.parametrize(
    "dependant",
    [_assign_workspace_to, _add_subdomain, _add_domain_tag, _set_default_label],
)
def test_dependants_added_outside_the_tool_block_domain_deletion(dependant):
    case = _create_domain()
    emea = sc.task(case.session, EMEA)["result"]["id"]
    reason = dependant(case, emea)
    plan, summary = sc.undo(case.session, [EMEA])
    op = sc.by_reverses(plan)[EMEA]
    assert op["status"] == "blocked" and reason in " ".join(op["blockers"])
    assert summary["applied"] == []
    assert sc.writes(case.fabric, "delete_domain") == []
    assert emea in _ids(case.fabric.domains)


def test_a_tag_whose_tool_assignment_is_not_selected_is_kept():
    case = _apply_tags()
    pii = sc.task(case.session, TAG_PII)["result"]["id"]
    plan, summary = sc.undo(case.session, [TAG_PII])
    op = sc.by_reverses(plan)[TAG_PII]
    assert op["status"] == "blocked" and "lh_sales" in " ".join(op["blockers"])
    assert pii in _ids(case.fabric.tags) and summary["applied"] == []


def test_a_tag_applied_elsewhere_after_undo_approval_is_kept():
    case = _create_tag()
    pii = sc.task(case.session, TAG_PII)["result"]["id"]
    case.session.plan_undo([TAG_PII])
    case.session.approve_undo()
    fabric = case.fabric
    fabric._item(fakes.WS_SALES, fakes.ITEM_DS)["tags"].append(
        {"id": pii, "displayName": "pii"}
    )
    summary = case.session.execute_undo()
    assert summary["blocked"] == [f"undo|{TAG_PII}"]
    assert pii in _ids(fabric.tags) and sc.writes(fabric, "delete_tag") == []


# AC-34.3 sensitivity labels on a tenant with a default-label policy -----------------------------------------
def _label_session(item_labels, source_label=None, default=fakes.LABEL_CONFIDENTIAL):
    fabric = sc.DefaultLabelFabric(default_label=default, existing=item_labels)

    def relabel(http):
        if source_label:
            sc.set_attribute(http, "g-lh-sales", "sensitivityLabel", source_label)

    return _session(fabric, before_inventory=relabel)


def test_undo_never_removes_or_weakens_a_label_the_item_had_before_the_tool():
    # The default policy stamped Confidential; Purview says Highly Confidential.
    session, fabric, _ = _label_session(
        {fakes.ITEM_LH: fakes.LABEL_CONFIDENTIAL}, source_label=fakes.LABEL_HIGHLY
    )
    op = sc.ops(session)[LABEL_LH]
    assert op["status"] == "ready"
    assert op["before"] == {"label_id": fakes.LABEL_CONFIDENTIAL}
    _run(session, [LABEL_LH, DESC_LH])
    assert fabric.item_labels[fakes.ITEM_LH] == fakes.LABEL_HIGHLY
    labels_written = len(sc.writes(fabric, "set_label"))
    for _ in range(2):
        plan, summary = sc.undo(session, [LABEL_LH, DESC_LH])
        label = sc.by_reverses(plan)[LABEL_LH]
        assert (label["kind"], label["status"]) == ("manual_label", "manual")
        assert fakes.LABEL_CONFIDENTIAL in label["blockers"][0]
        assert "never removed or downgraded" in label["blockers"][0]
        assert f"undo|{LABEL_LH}" not in summary["applied"]
    assert len(sc.writes(fabric, "set_label")) == labels_written
    assert fabric.item_labels[fakes.ITEM_LH] == fakes.LABEL_HIGHLY
    assert sc.task(session, LABEL_LH)["status"] == contract.APPLIED
    assert sc.task(session, DESC_LH)["status"] == contract.REVERSED


@pytest.mark.parametrize(
    "stamped", [fakes.LABEL_CONFIDENTIAL, fakes.LABEL_CONFIDENTIAL.upper()]
)
def test_a_label_the_policy_already_stamped_is_a_noop_with_nothing_to_undo(stamped):
    # Purview's labels for the lakehouse and the model are both Confidential.
    session, fabric, _ = _label_session(
        {fakes.ITEM_LH: stamped, fakes.ITEM_DS: stamped}
    )
    plan = sc.ops(session)
    assert plan[LABEL_LH]["status"] == "noop"
    assert plan[f"item_label|{sc.DS}"]["status"] == "noop"
    session.approve()
    session.execute()
    assert sc.writes(fabric, "set_label") == []
    assert fabric.item_labels[fakes.ITEM_LH] == stamped
    assert not any("item_label" in t["task_id"] for t in session.undo_candidates())
    plan = session.plan_undo([LABEL_LH])
    assert plan["operations"] == [] and plan["unknown"] == [LABEL_LH]


@pytest.mark.parametrize(
    "source_label, status",
    [
        (fakes.LABEL_CONFIDENTIAL, "noop"),  # what the policy stamped
        (fakes.LABEL_GENERAL, "blocked"),  # would weaken the stamped label
        (fakes.LABEL_HIGHLY, "ready"),  # stronger: applied, never undone automatically
    ],
)
def test_a_mirror_the_tool_creates_keeps_its_policy_label(source_label, status):
    fabric = sc.DefaultLabelFabric(default_label=fakes.LABEL_CONFIDENTIAL)
    session, fabric, _ = _session(
        fabric,
        before_inventory=lambda http: sc.set_attribute(
            http, "g-sales-db", "sensitivityLabel", source_label
        ),
        landing=True,
    )
    _prepare_sql(session)
    _run(session, [SQL, START])
    item = _mirror(session)
    assert fabric.item_labels[item] == fakes.LABEL_CONFIDENTIAL  # stamped at creation
    label_op = f"item_label|{fakes.WORKSPACE_ID}/{item}"
    assert sc.ops(session)[label_op]["status"] == status
    session.approve()
    session.execute()
    expected = fakes.LABEL_HIGHLY if status == "ready" else fakes.LABEL_CONFIDENTIAL
    assert fabric.item_labels[item] == expected
    if status == "ready":
        plan, _ = sc.undo(session, [label_op])
        assert plan["operations"][0]["status"] == "manual"
        assert fakes.LABEL_CONFIDENTIAL in plan["operations"][0]["blockers"][0]
        assert fabric.item_labels[item] == fakes.LABEL_HIGHLY


# Undo after evolution: only what the tool did, in the selected generation -------------------------------------
def test_undo_after_evolution_reverses_only_the_selected_generation():
    session, fabric, http = _session()
    _run(session, [SALES, EMEA, TAG_PII, TAG_FIN, TAGS_LH, DESC_LH])
    first_tags = sorted(_ids(_lh(fabric)["tags"]))

    # Round 2: Purview adds a tag and a new description; a new asset appears too.
    sc.set_entity_labels(http, "g-lh-sales", ["finance-certified", "pii", "gold"])
    sc.set_attribute(http, "g-lh-sales", "description", "Curated sales data v2")
    sc.add_entity(http, sc.ops_dashboard_entity())
    session.reassess()
    _run(
        session,
        [TAG_GOLD, f"gen2|{TAGS_LH}", f"gen2|{DESC_LH}", DESC_OPS],
    )
    gold = sc.task(session, TAG_GOLD)["result"]["id"]
    candidates = {t["task_id"] for t in session.undo_candidates()}
    assert {f"gen2|{TAGS_LH}", f"gen2|{DESC_LH}", TAG_GOLD} <= candidates
    assert not {TAGS_LH, DESC_LH} & candidates  # superseded generations

    # Undo round 2's changes: round 1's tags and description come back, nothing else moves.
    plan, summary = sc.undo(session, [f"gen2|{TAGS_LH}", TAG_GOLD, f"gen2|{DESC_LH}"])
    assert sc.by_reverses(plan)[f"gen2|{TAGS_LH}"]["destination"]["tags"] == [gold]
    assert sorted(_ids(_lh(fabric)["tags"])) == first_tags
    assert gold not in _ids(fabric.tags)
    assert _lh(fabric)["description"] == "Curated sales data"
    assert fabric._item(fakes.WS_SALES, fakes.ITEM_OTHER)["description"] == (
        "Operations dashboard"
    )
    for gen1 in (TAGS_LH, DESC_LH):
        assert sc.task(session, gen1)["status"] == contract.APPLIED
        assert sc.task(session, f"gen2|{gen1}")["status"] == contract.REVERSED

    # Round 3: re-applying a reversed change is new work that waits for approval.
    writes = len(fabric.writes)
    report = session.reassess()
    assert f"gen3|{TAGS_LH}" in report["new_work"]
    assert any(
        "was reversed" in w for w in sc.ops(session)[f"gen3|{TAGS_LH}"]["warnings"]
    )
    assert sc.ops(session)[f"gen3|{DESC_LH}"]["status"] != "ready"
    session.execute()
    assert len(fabric.writes) == writes

    # Undo round 1 explicitly: only its own assignments and value are reversed.
    sc.undo(session, [TAGS_LH, DESC_LH, TAG_PII, TAG_FIN])
    assert _lh(fabric)["tags"] == [] and fabric.tags == []
    assert _lh(fabric)["description"] == ""
    assert fabric._item(fakes.WS_SALES, fakes.ITEM_OTHER)["description"] == (
        "Operations dashboard"
    )
    for task_id in (TAGS_LH, DESC_LH, f"gen2|{TAGS_LH}", f"gen2|{DESC_LH}"):
        assert sc.task(session, f"undo|{task_id}")["reverses"] == task_id
    sc.assert_history_consistent(session)


def test_undo_of_a_superseding_workspace_move_restores_the_earlier_generation():
    session, fabric, http = _session()
    session.decide(FIN, "reuse", fakes.FABRIC_FINANCE)
    session.approve()
    session.execute()
    sales = sc.task(session, SALES)["result"]["id"]
    assert fabric.workspace_domain[fakes.WS_SALES] == sales
    # Round 2: the lakehouse moves to Finance and the model is deleted in Purview.
    sc.move_uc_asset(http, "g-lh-sales", fakes.DOMAIN_FIN)
    sc.remove_entity(http, "g-ds-revenue")
    session.reassess()
    _run(session, [f"gen2|{WS}"])
    assert fabric.workspace_domain[fakes.WS_SALES] == fakes.FABRIC_FINANCE

    plan, _ = sc.undo(session, [f"gen2|{WS}"])
    assert sc.by_reverses(plan)[f"gen2|{WS}"]["after"] == {"domain_id": sales}
    assert (
        fabric.workspace_domain[fakes.WS_SALES] == sales
    )  # round 1's domain, not none
    assert sc.task(session, WS)["status"] == contract.APPLIED

    sc.undo(session, [WS])
    assert fabric.workspace_domain[fakes.WS_SALES] is None
    assert fakes.FABRIC_FINANCE in _ids(fabric.domains)  # the reused domain stays
    sc.assert_history_consistent(session)
