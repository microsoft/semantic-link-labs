"""End-to-end offline journey from the spec's User Journeys: Adi starts, Ren continues.

Connect -> inventory -> definitions -> data -> associations -> handoff -> reassess
-> undo -> retirement readiness, across two actors sharing one migration state.
"""

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore
from tests.purview_to_fabric import fakes

SQL = "mirror|azuresqldatabase|contoso.database.windows.net|sales"
START = "mirror_start|azuresqldatabase|contoso.database.windows.net|sales"
LH = f"{fakes.WS_SALES}/{fakes.ITEM_LH}"
DESC = f"item_description|{LH}"
REN = "ren@contoso.com"


def _writes(fabric, kind):
    return [w for w in fabric.writes if w[0] == kind]


def _ops(session):
    return {op["op_id"]: op for op in session.plan()["operations"]}


def test_adi_to_ren_journey_offline():
    store, fabric = MemoryStateStore(), fakes.FakeFabric()

    # Connect and inventory (Adi): identity, scope and coverage are explicit.
    adi, adi_http = fakes.make_session(
        store=store, fabric=fabric, fabric_assets=True, landing_assets=True
    )
    connection = adi.connect()
    assert (
        not connection["blocked"] and connection["actor"]["name"] == "adi@contoso.com"
    )
    assert adi.preflight()["checks"]
    snapshot = adi.inventory()
    assert snapshot["status"] == contract.SNAPSHOT_COMPLETE
    assert adi.coverage()["visibility"]["complete"]
    plan = adi.plan()
    assert fabric.writes == []  # planning never writes (AC-11.1)

    # Definitions (Adi): a first wave of domain and tag definitions, approved on its own.
    definitions = [
        op["op_id"] for op in plan["operations"] if op["phase"] == "definitions"
    ]
    adi.set_wave(definitions, "Wave 1")
    later = [
        op["op_id"]
        for op in plan["operations"]
        if op["phase"] in ("data", "associations")
    ]
    adi.assign(later, actor=REN)
    adi.set_priority([DESC], "critical", rationale="Finance close")
    adi.approve(wave="Wave 1")
    adi.execute(wave="Wave 1")
    created_domains = len(_writes(fabric, "create_domain"))
    assert created_domains >= 2
    assert all(
        _ops(adi)[op_id]["status"]
        in ("applied", "needs_decision", "blocked", "noop", "deferred", "excluded")
        for op_id in definitions
    )
    assert _writes(fabric, "assign_workspace_domain") == []  # later work waits

    # Data (Ren, without Purview access): Ren's work, from saved state only (FR-45).
    fabric._actor = REN
    ren, ren_http = fakes.make_session(
        store=store,
        fabric=fabric,
        token=fakes.FakeTokenProvider(name=REN, fail=True),
        fabric_assets=True,
        landing_assets=True,
    )
    assert not ren.connect()["blocked"]
    mine = ren.work_view(mine=True)
    assert {row["op_id"] for row in mine["operations"]} == set(later)
    assert mine["source_freshness"]["verified"] is False
    assert ren.approved_operations(current_session=True) == {}
    ren.decide(SQL, "connection", fakes.CONN_SQL)
    for key in ("identity", "grants", "network", "target_protection"):
        ren.decide(SQL, f"prereq:{key}", True)
    ren.decide(START, "prereq:source_access", True)
    ren.approve([SQL, START])
    ren.execute(max_ops=1)  # interrupted after the first write
    assert len(_writes(fabric, "create_mirror")) == 1

    # Resume (Ren, new session): completed work is not repeated (FR-30).
    ren2, _ = fakes.make_session(
        store=store,
        fabric=fabric,
        token=fakes.FakeTokenProvider(name=REN, fail=True),
        fabric_assets=True,
        landing_assets=True,
    )
    ren2.connect()
    ren2.approve([START])
    ren2.execute()
    ren2.execute()  # the start waits for a verified mirror identity
    assert len(_writes(fabric, "create_mirror")) == 1
    assert ren2.state.get("tasks", START)["status"] == contract.APPLIED
    assert any(row["state"] for row in ren2.landing_readiness())

    # Associations (Ren): Ren approves Ren's executable subset; Adi's domains are reused.
    ren2.approve()
    ren2.execute()
    assert len(_writes(fabric, "create_domain")) == created_domains
    task = ren2.state.get("tasks", DESC)
    assert task["status"] == contract.APPLIED
    assert task["assignment"] == {"actor": REN, "scope": None}
    assert task["outcomes"][-1]["actor"] == REN
    assert _ops(ren2)[DESC]["priority"]["level"] == "critical"

    # Reassess (Adi, with Purview): nothing new is proposed for completed work (FR-31).
    fabric._actor = "adi@contoso.com"
    adi.connect()
    report = adi.reassess()
    assert DESC not in report["proposed_changes"]
    assert DESC not in report["new_work"]

    # Undo (Adi): reverse one tool-owned description; history keeps both (FR-32..FR-34).
    undo = adi.plan_undo([DESC])
    reversal = next(op for op in undo["operations"] if op["reverses"] == DESC)
    assert reversal["status"] == "ready"
    adi.approve_undo()
    adi.execute_undo()
    original = adi.state.get("tasks", DESC)
    assert original["status"] == contract.REVERSED
    assert adi.state.get("tasks", original["reversed_by"])["reverses"] == DESC
    writes = len(fabric.writes)
    adi.plan_undo([DESC])
    adi.approve_undo()
    adi.execute_undo()
    assert len(fabric.writes) == writes  # a repeated undo is a no-op

    # Retirement readiness: known outcomes only, never a verdict, nothing changed in Purview.
    readiness = adi.retirement_readiness()
    assert "not approval to retire Purview" in readiness["statement"]
    assert {c["status"] for c in readiness["continuity"]} == {"unknown"}
    assert adi_http.mutating_calls() == [] and ren_http.calls == []
