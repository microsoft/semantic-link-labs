"""Standard migration flows from the spec's User Journeys (area 1), one actor, phase by phase.

Each phase is planned, reviewed, approved and executed on its own (spec "User journeys":
"Plan, review, approve, and execute applies to each phase and to undo").
"""

import pytest

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore
from tests.purview_to_fabric import fakes

SQL = "mirror|azuresqldatabase|contoso.database.windows.net|sales"
START = "mirror_start|azuresqldatabase|contoso.database.windows.net|sales"
PHASES = ("definitions", "data", "associations")


def _session(store=None, fabric=None, **options):
    options.setdefault("fabric_assets", True)
    options.setdefault("landing_assets", True)
    session, http = fakes.make_session(
        store=store if store is not None else MemoryStateStore(),
        fabric=fabric or fakes.FakeFabric(),
        **options,
    )
    return session, http


def _connected(**options):
    session, http = _session(**options)
    assert not session.connect()["blocked"]
    session.inventory()
    return session, http, session.fabric


def _phase_ops(session, phase, status=None):
    return [
        op
        for op in session.plan()["operations"]
        if op["phase"] == phase and (status is None or op["status"] == status)
    ]


def _prepare_mirror(session):
    session.decide(SQL, "connection", fakes.CONN_SQL)
    for key in ("identity", "grants", "network", "target_protection"):
        session.decide(SQL, f"prereq:{key}", True)
    session.decide(
        SQL.replace("mirror|", "mirror_start|", 1), "prereq:source_access", True
    )


def _run(session, op_ids):
    session.approve(op_ids)
    for _ in range(10):
        if not session.execute().get("remaining"):
            break


# Inventory-only path (AC-11.1) ---------------------------------------------------------------
def test_inventory_and_coverage_only_change_nothing_anywhere():
    session, http, fabric = _connected()
    coverage = session.coverage()
    report = session.report()
    session.plan()
    assert coverage["visibility"]["complete"]
    assert coverage["total_objects"] == sum(coverage["by_disposition"].values())
    assert report
    assert fabric.writes == []
    assert http.mutating_calls() == []


# Definitions phase (FR-19, FR-20) --------------------------------------------------------------
def test_definitions_phase_runs_alone_and_creates_parents_before_children():
    session, _, fabric = _connected()
    ready = [op["op_id"] for op in _phase_ops(session, "definitions", "ready")]
    assert ready
    _run(session, ready)
    created = [w for w in fabric.writes if w[0] == "create_domain"]
    assert created
    names = [w[1]["name"] if isinstance(w[1], dict) else w[1] for w in created]
    assert names.index("Sales") < names.index("Sales EMEA")
    other_phases = {w[0] for w in fabric.writes} - {
        "create_domain",
        "create_tag",
        "update_domain_description",
    }
    assert not other_phases, other_phases
    for op_id in ready:
        assert session.state.get("tasks", op_id)["status"] == contract.APPLIED


# Data phase (FR-07, FR-21..FR-24) ------------------------------------------------------------
def test_data_phase_records_the_actual_landing_identity_and_readiness():
    session, _, fabric = _connected()
    op = next(o for o in _phase_ops(session, "data") if o["op_id"] == SQL)
    assert op["status"] == "needs_decision"  # connection and prerequisites first
    _prepare_mirror(session)
    _run(session, [SQL, START])
    session.execute()  # the start waits for a verified mirror identity (FR-24)
    task = session.state.get("tasks", SQL)
    assert task["status"] == contract.APPLIED
    assert (task["result"] or {}).get("id")
    assert session.state.get("tasks", START)["status"] == contract.APPLIED
    assert len([w for w in fabric.writes if w[0] == "create_mirror"]) == 1
    assert any(row["state"] for row in session.landing_readiness())


# Associations phase (FR-25..FR-27) -------------------------------------------------------------
def test_associations_follow_definitions_and_applied_is_distinct_from_deferred():
    session, _, _ = _connected()
    _run(session, [op["op_id"] for op in _phase_ops(session, "definitions", "ready")])
    ready = [op["op_id"] for op in _phase_ops(session, "associations", "ready")]
    assert ready
    _run(session, ready)
    statuses = {op["op_id"]: op["status"] for op in _phase_ops(session, "associations")}
    assert {statuses[op_id] for op_id in ready} <= {"applied", "noop"}
    assert set(statuses.values()) - {
        "applied",
        "noop",
    }, "the fixture keeps some associations deferred or undecided, which stay distinct"
    assert session.report()["operations"]["applied"] >= len(ready)


# One actor, every phase in order --------------------------------------------------------------
def test_one_actor_runs_every_phase_in_order_and_a_rerun_writes_nothing():
    session, http, fabric = _connected()
    _prepare_mirror(session)
    for phase in PHASES:
        _run(session, [op["op_id"] for op in _phase_ops(session, phase, "ready")])
    session.execute()
    writes = len(fabric.writes)
    assert writes
    again = session.execute()
    assert len(fabric.writes) == writes
    assert not again.get("applied")
    report = session.reassess()
    assert report["new_work"] == [] and report["drifted"] == []
    assert http.mutating_calls() == []


# Resume (FR-30, FR-17) ---------------------------------------------------------------------------
def test_an_interrupted_run_resumes_in_a_new_session_without_repeating_work():
    store, fabric = MemoryStateStore(), fakes.FakeFabric()
    first, _ = _session(store=store, fabric=fabric)
    first.connect()
    first.inventory()
    ready = [op["op_id"] for op in _phase_ops(first, "definitions", "ready")]
    first.approve(ready)
    first.execute(max_ops=1)
    done = len(fabric.writes)
    assert done == 1

    second, _ = _session(store=store, fabric=fabric)
    second.connect()
    remaining = [op["op_id"] for op in _phase_ops(second, "definitions", "ready")]
    assert remaining and set(remaining) < set(
        ready
    )  # the applied one is not offered again
    _run(second, remaining)
    created = [w for w in fabric.writes if w[0] == "create_domain"]
    assert len(created) == len({str(w[1]) for w in created})  # nothing created twice
    assert all(
        second.state.get("tasks", op_id)["status"] == contract.APPLIED
        for op_id in ready
    )


# Reinventory with no change (FR-31) ------------------------------------------------------------
@pytest.mark.parametrize("executed", [False, True])
def test_an_unchanged_reinventory_proposes_no_work(executed):
    session, _, fabric = _connected()
    if executed:
        _run(
            session, [op["op_id"] for op in _phase_ops(session, "definitions", "ready")]
        )
    revision = session.plan()["revision"]
    writes = len(fabric.writes)
    report = session.reassess()
    assert report["new_work"] == [] and report["drifted"] == []
    assert session.plan()["revision"] == revision
    assert len(fabric.writes) == writes
