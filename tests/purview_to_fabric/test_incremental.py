"""Incremental re-planning equals a full re-plan for every kind of local change."""

import json
import os
import shutil

import pytest

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric import _rules as rules
from sempy_labs.migration._purview_to_fabric._proposals import (
    PlanContext,
    apply_direct,
)
from tests.purview_to_fabric import fakes


def _session():
    session, _ = fakes.make_session(fabric=fakes.FakeFabric(), fabric_assets=True)
    session.connect()
    session.inventory()
    session.plan()
    return session


def _ops(plan):
    return {op["op_id"]: op for op in plan["operations"]}


def _same_as_full(session, patched, expect="incremental"):
    """``patched`` (the plan a change returned) equals a full re-plan of the same state:
    every operation and field, every fingerprint, the plan fingerprint and signature
    (a full plan then saves no new revision) and the session's valid approvals."""

    assert session.last_plan_mode == expect
    full = session.plan()
    assert session.last_plan_mode == "full"
    assert contract.canonical_json(patched["operations"]) == contract.canonical_json(
        full["operations"]
    )
    assert patched["fingerprint"] == full["fingerprint"]
    assert patched["revision"] == full["revision"]
    assert patched["approved_now"] == full["approved_now"]
    return full


def _first(session, **fields):
    plan = session.plan()
    return next(
        op
        for op in plan["operations"]
        if all(op.get(k) == v for k, v in fields.items())
    )


def _direct(session, changes):
    return apply_direct(session, changes, ctx=PlanContext(session, session._replan()))[
        "plan"
    ]


def test_organization_changes_are_patched_like_a_full_plan():
    session = _session()
    op = _first(session, status="ready")["op_id"]
    _same_as_full(session, session.assign([op], actor="ren@contoso.com"))
    _same_as_full(session, session.set_wave([op], "Wave 1"))
    _same_as_full(session, session.set_priority([op], "high", rationale="Board report"))
    asset = _first(session, op_id=op)["source_keys"][0]
    _same_as_full(session, session.set_priority([asset], "critical"))
    _same_as_full(session, session.assign([op], actor=None))


def test_review_statuses_and_notes_are_patched_like_a_full_plan():
    session = _session()
    mirror = _first(session, kind="create_mirror")["op_id"]
    needs = _first(session, status="needs_decision")["op_id"]
    _same_as_full(
        session, _direct(session, [{"intent": "note", "op_id": needs, "value": "Hi"}])
    )
    _same_as_full(
        session,
        _direct(
            session,
            [{"intent": "review", "op_id": needs, "value": {"status": "acknowledged"}}],
        ),
    )
    deferred = _same_as_full(
        session,
        _direct(
            session,
            [
                {
                    "intent": "review",
                    "op_id": mirror,
                    "value": {"status": "deferred", "until": "Wave 2"},
                }
            ],
        ),
    )
    # The deferral holds the work that waits for it, exactly as a full plan does.
    assert not _ops(deferred)[mirror]["included"]
    assert any(
        mirror in op["depends_on"] and op["status"] == "deferred"
        for op in deferred["operations"]
    )
    _same_as_full(
        session,
        _direct(session, [{"intent": "review", "op_id": mirror, "value": None}]),
    )
    _same_as_full(
        session,
        _direct(
            session,
            [
                {
                    "intent": "review",
                    "op_id": mirror,
                    "value": {"status": "excluded", "reason": "Out of scope"},
                }
            ],
        ),
    )


def test_every_include_change_equals_a_full_plan():
    session = _session()
    modes = set()
    for op in list(session.plan()["operations"]):
        for value in (not op["included"], op["included"]):
            patched = session.decide(op["op_id"], "include", value)
            modes.add(session.last_plan_mode)
            _same_as_full(session, patched, expect=session.last_plan_mode)
    assert "incremental" in modes


def test_every_wave_and_assignment_equals_a_full_plan():
    session = _session()
    for op in list(session.plan()["operations"]):
        _same_as_full(session, session.set_wave([op["op_id"]], "W"))
        _same_as_full(session, session.assign([op["op_id"]], actor="ren@contoso.com"))


def test_a_rule_is_patched_like_a_full_plan():
    session = _session()
    plan = session.plan()
    ctx = PlanContext(session, plan)
    rows = rules.rows_for(session, plan, ctx)
    kind = _first(session, status="ready")["kind"]
    rule = rules.normalize_rule(
        {
            "name": "Ready work in Wave 1",
            "criteria": {"kind": kind},
            "action": {"intent": "wave", "value": "Wave 1"},
        }
    )
    result = rules.apply_rule(session, rows, rule, ctx)
    assert result["recorded"] >= 1
    _same_as_full(session, result["plan"])
    plan = session.plan()
    ctx = PlanContext(session, plan)
    rule = rules.normalize_rule(
        {
            "name": "Defer mirrors",
            "criteria": {"kind": "create_mirror"},
            "action": {"intent": "review", "value": {"status": "deferred"}},
        }
    )
    result = rules.apply_rule(session, rules.rows_for(session, plan, ctx), rule, ctx)
    assert result["recorded"] >= 1
    _same_as_full(session, result["plan"])


def test_only_the_changed_operations_lose_their_approval():
    session = _session()
    approval = session.approve()
    approved = set(approval["operations"])
    assert len(approved) >= 2
    op = sorted(approved)[0]
    plan = _same_as_full(session, session.set_wave([op], "Wave 9"))
    ops = _ops(plan)
    # An approval holds while the operation's fingerprint is the approved one.
    valid = {o for o, f in plan["approved_now"].items() if ops[o]["fingerprint"] == f}
    assert valid == approved - {op}


def test_a_definition_decision_is_patched_like_a_full_plan():
    """A decision only planning before landing reads (a domain's name, reuse or level,
    its settings, a description) plans those steps again and keeps landing as is."""

    session = _session()
    domain = _first(session, kind="create_domain")["op_id"]
    _same_as_full(session, session.decide(domain, "value", "Renamed"))
    _same_as_full(session, session.decide(domain, "value", None))
    plan = session.plan()
    for op in plan["operations"]:
        if (
            op.get("choice_aspect")
            and op["op_id"] in session._plan_cache.planner.definition_ids
        ):
            value = (op.get("recommendation") or {}).get("value")
            if value is None:
                value = next(
                    (c["value"] for c in op.get("choices") or [] if c.get("value")),
                    None,
                )
            if value is not None:
                _same_as_full(
                    session, session.decide(op["op_id"], op["choice_aspect"], value)
                )


def test_a_definition_decision_after_applied_work_plans_in_full():
    session = _session()
    session.approve()
    session.execute(max_ops=1)
    session.plan()
    domain = _first(session, kind="create_domain")["op_id"]
    _same_as_full(session, session.decide(domain, "value", "Renamed"), expect="full")


def test_changes_that_are_not_local_plan_in_full():
    session = _session()
    # An include on an operation whose 'included' other planning reads.
    cache = session._plan_cache
    for op_id in cache.planner.included_read:
        _same_as_full(session, session.decide(op_id, "include", False), expect="full")
    # An outcome recorded by another session changes what planning reads.
    session.approve()
    session.execute(max_ops=1)
    task = session.state.records("tasks")[0]
    session.state.update("tasks", task["record_id"], status="failed")
    ready = _first(session, status="ready")["op_id"]
    session.state.update("tasks", task["record_id"], status="applied")
    patched = session.decide(ready, "wave", "W2")
    assert "tasks" in session.last_plan_reason
    _same_as_full(session, patched, expect="full")


def test_a_conflict_appearing_plans_in_full():
    session = _session()
    op = _first(session, status="ready")["op_id"]
    session.set_wave([op], "A")
    record = session.state.records("decisions")[-1]
    # Another session's change from the same earlier state: a conflict.
    sibling = dict(record, record_id="other", decision_id="other")
    sibling["destination"] = {"value": "B"}
    session.state.put("decisions", sibling)
    _same_as_full(session, session.set_priority([op], "low"), expect="full")
    assert "Conflicting changes" in " ".join(
        _first(session, op_id=op)["blockers"] + _first(session, op_id=op)["warnings"]
    )


def _landing_session():
    session, _ = fakes.make_session(
        fabric=fakes.FakeFabric(), fabric_assets=True, landing_assets=True
    )
    session.connect()
    session.inventory()
    session.plan()
    return session


def test_a_shortcut_decision_is_patched_like_a_full_plan():
    session = _landing_session()
    op = "shortcut|data_map:asset:g-delta"
    for aspect, value in (
        ("connection", fakes.CONN_ADLS),
        ("lakehouse", fakes.LAKEHOUSE_LANDING),
        ("representation", "Files"),
        ("value", "renamed"),
    ):
        _same_as_full(session, session.decide(op, aspect, value))


def test_a_destination_map_change_replans_only_its_shortcuts():
    from sempy_labs.migration._purview_to_fabric import _destinations as dest

    session = _landing_session()
    ops = session.plan()["operations"]
    shortcut = next(o for o in ops if o["op_id"] == "shortcut|data_map:asset:g-delta")
    gid = shortcut.get("destination_group")
    if not gid:
        pytest.skip("the fake estate has no destination group")
    entry = {
        "workspace": {"id": "ws-fixed", "name": "Fixed"},
        "lakehouse": {"id": fakes.LAKEHOUSE_LANDING, "name": "lh"},
    }
    patched = session.decide(dest.subject(gid), dest.ASPECT, entry)
    assert session.last_plan_mode in ("incremental", "full")
    full = session.plan()
    assert contract.canonical_json(patched["operations"]) == contract.canonical_json(
        full["operations"]
    )


MIRROR = "mirror|azuresqldatabase|contoso.database.windows.net|sales"


def test_a_mirror_decision_is_patched_like_a_full_plan():
    session = _landing_session()
    for aspect, value in (
        ("connection", fakes.CONN_SQL),
        ("value", "sales_copy"),
        ("tables", []),
        ("scope", "all"),
        ("workspace", fakes.WS_SALES),
        ("prereq:cdc", True),
        ("connection", None),
    ):
        _same_as_full(session, session.decide(MIRROR, aspect, value))


def test_a_tagged_mirror_is_patched_like_a_full_plan(monkeypatch):
    from sempy_labs.migration._purview_to_fabric import _destinations as dest

    original = fakes.landing_entities

    def tagged():
        entities = original()
        entities["g-sales-db"]["labels"] = ["oltp"]
        return entities

    monkeypatch.setattr(fakes, "landing_entities", tagged)
    session = _landing_session()
    assert _first(session, op_id=MIRROR.replace("mirror|", "mirror_tags|"))
    for aspect, value in (("connection", fakes.CONN_SQL), ("value", "sales_copy")):
        _same_as_full(session, session.decide(MIRROR, aspect, value))
    gid = _first(session, op_id=MIRROR)["destination_group"]
    entry = {"workspace": {"id": fakes.WS_SALES, "name": "Sales EMEA"}}
    _same_as_full(session, session.decide(dest.subject(gid), dest.ASPECT, entry))


def test_a_destination_map_change_on_mirrors_is_patched_like_a_full_plan():
    from sempy_labs.migration._purview_to_fabric import _destinations as dest

    session = _landing_session()
    gid = _first(session, op_id=MIRROR)["destination_group"]
    entry = {"workspace": {"id": fakes.WS_SALES, "name": "Sales EMEA"}}
    _same_as_full(session, session.decide(dest.subject(gid), dest.ASPECT, entry))
    _same_as_full(session, session.decide(dest.subject(gid), dest.ASPECT, None))
    # A planned new workspace (and its domain) is added and removed with the entry.
    for entry in (
        {"workspace": {"new": {"name": "Mirrors", "capacity_id": "cap-1"}}},
        {
            "workspace": {
                "new": {
                    "name": "Commercial",
                    "capacity_id": "cap-1",
                    "domain_id": "d-1",
                }
            },
            "lakehouse": {"new": {"name": "lh_commercial"}},
        },
        None,
    ):
        _same_as_full(session, session.decide(dest.subject(gid), dest.ASPECT, entry))


def test_planned_creates_of_a_shortcut_group_are_patched_like_a_full_plan():
    from sempy_labs.migration._purview_to_fabric import _destinations as dest

    session = _landing_session()
    op = _first(session, op_id="shortcut|data_map:asset:g-delta")
    subject = dest.subject(op["destination_group"])
    new_ws = {
        "new": {
            "name": "Plant Ops",
            "capacity_id": "cap-1",
            "domain_id": "d-1",
            "domain_name": "Manufacturing",
        }
    }
    for entry in (
        {
            "workspace": {"id": fakes.WORKSPACE_ID, "name": "Migration"},
            "lakehouse": {"new": {"name": "lh_plant"}},
        },
        {"workspace": new_ws, "lakehouse": {"new": {"name": "lh_plant"}}},
        {"workspace": new_ws, "lakehouse": {"new": {"name": "lh_plant_2"}}},
        {
            "workspace": {"id": fakes.WORKSPACE_ID, "name": "Migration"},
            "lakehouse": {"id": fakes.LAKEHOUSE_LANDING, "name": "landing"},
        },
        {"workspace": new_ws, "lakehouse": {"new": {"name": "lh_plant"}}},
        None,
    ):
        patched = _same_as_full(session, session.decide(subject, dest.ASPECT, entry))
        kinds = {o["kind"] for o in patched["operations"]}
        assert ("create_workspace" in kinds) == bool(
            entry and "new" in entry["workspace"]
        )
    # One shortcut's own lakehouse while its group plans creates.
    _same_as_full(
        session,
        session.decide(
            subject,
            dest.ASPECT,
            {"workspace": new_ws, "lakehouse": {"new": {"name": "x"}}},
        ),
    )
    _same_as_full(
        session,
        session.decide(op["op_id"], "lakehouse", fakes.LAKEHOUSE_LANDING),
    )


def test_assigning_reuses_the_current_plan():
    session = _session()
    op = _first(session, status="ready")["op_id"]
    calls = []
    original = session.plan
    session.plan = lambda *a, **k: calls.append(1) or original(*a, **k)
    session.assign([op], actor="ren@contoso.com")
    session.set_wave([op], "W")
    session.set_priority([op], "low")
    assert calls == [] and session.last_plan_mode == "incremental"


# The real 131k-object state (optional): PV2FAB_REAL_STATE=<folder of a JSON state store>.
@pytest.mark.skipif(
    not os.environ.get("PV2FAB_REAL_STATE"), reason="set PV2FAB_REAL_STATE to run"
)
def test_incremental_equals_full_on_a_real_estate(tmp_path):
    from sempy_labs.migration._purview_to_fabric._state import JsonFileStateStore

    source = os.environ["PV2FAB_REAL_STATE"]
    for name in os.listdir(source):
        shutil.copy(os.path.join(source, name), tmp_path)
    migration_id = next(
        n[:-5]
        for n in os.listdir(tmp_path)
        if n.count(".") == 1 and n.endswith(".json")
    )
    with open(os.path.join(tmp_path, f"{migration_id}.json"), encoding="utf-8") as f:
        migration = json.load(f)["migration"][0]
    fabric = fakes.FakeFabric()
    fabric._tenant = migration["tenant_id"]
    session, _ = fakes.make_session(
        store=JsonFileStateStore(str(tmp_path)),
        fabric=fabric,
        token=fakes.FakeTokenProvider(tenant=migration["tenant_id"]),
        migration_id=migration_id,
    )
    session.purview_account = migration["source"]["purview_account"]
    assert not session.connect().get("blocked")
    plan = session.plan()
    shortcut = next(o for o in plan["operations"] if o["kind"] == "create_shortcut")
    mirror = next(o for o in plan["operations"] if o["kind"] == "create_mirror")
    _same_as_full(session, session.assign([shortcut["op_id"]], actor="ren@x.com"))
    _same_as_full(session, session.set_wave([shortcut["op_id"]], "Wave 1"))
    _same_as_full(session, session.set_priority([shortcut["op_id"]], "high"))
    for value in (
        {"status": "acknowledged"},
        {"status": "deferred", "until": "Wave 2"},
        None,
        {"status": "excluded", "reason": "Out of scope"},
        None,
    ):
        _same_as_full(
            session,
            _direct(
                session,
                [{"intent": "review", "op_id": mirror["op_id"], "value": value}],
            ),
        )
    _same_as_full(session, session.decide(shortcut["op_id"], "include", False))
    plan = session.plan()
    ctx = PlanContext(session, plan)
    rule = rules.normalize_rule(
        {
            "name": "Shortcuts in Wave 2",
            "criteria": {"kind": "create_shortcut"},
            "action": {"intent": "wave", "value": "Wave 2"},
        }
    )
    result = rules.apply_rule(session, rules.rows_for(session, plan, ctx), rule, ctx)
    _same_as_full(session, result["plan"])
    # Landing decisions: a connection, a mirror's tables, a destination-map entry.
    from sempy_labs.migration._purview_to_fabric import _destinations as dest

    _same_as_full(session, session.decide(shortcut["op_id"], "connection", "c-1"))
    _same_as_full(session, session.decide(mirror["op_id"], "scope", "all"))
    for kind in ("create_shortcut", "create_mirror"):
        op = next(
            o
            for o in session.plan()["operations"]
            if o["kind"] == kind and o.get("destination_group")
        )
        entry = {
            "workspace": {"id": fakes.WORKSPACE_ID, "name": "Migration"},
            "lakehouse": {"id": fakes.LAKEHOUSE_LANDING, "name": "landing"},
        }
        subject = dest.subject(op["destination_group"])
        planned = {
            "workspace": {
                "new": {"name": "Planned", "capacity_id": "cap-1", "domain_id": "d-1"}
            },
            "lakehouse": {"new": {"name": "lh_planned"}},
        }
        for value in (entry, planned, None):
            _same_as_full(session, session.decide(subject, dest.ASPECT, value))
