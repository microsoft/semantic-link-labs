"""Delegation (FR-44..FR-48), retirement readiness (FR-51), priorities (FR-52) and waves (FR-53)."""

import pytest

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._delegation import VISIBILITY_NOTICE
from sempy_labs.migration._purview_to_fabric._engine import MigrationBlockedError
from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore
from tests.purview_to_fabric import fakes

LH = f"{fakes.WS_SALES}/{fakes.ITEM_LH}"
SALES = f"domain|unified_catalog:governance_domain:{fakes.DOMAIN_SALES}"
EMEA = f"domain|unified_catalog:governance_domain:{fakes.DOMAIN_EMEA}"
WS = f"workspace_domain|{fakes.WS_SALES}"
DESC = f"item_description|{LH}"
TAG = "tag|finance-certified"
REN = "ren@contoso.com"
ADI = "adi@contoso.com"


def _adi(store=None, fabric=None, **options):
    store = store if store is not None else MemoryStateStore()
    fabric = fabric or fakes.FakeFabric()
    adi, http = fakes.make_session(
        store=store, fabric=fabric, fabric_assets=True, **options
    )
    adi.connect()
    adi.inventory()
    return adi, store, fabric, http


def _ren(store, fabric, purview=True):
    fabric._actor = REN
    token = fakes.FakeTokenProvider(name=REN, fail=not purview)
    ren, http = fakes.make_session(
        store=store, fabric=fabric, token=token, fabric_assets=True
    )
    ren.connect()
    return ren, http


def _ops(session):
    return {op["op_id"]: op for op in session.plan()["operations"]}


def _rows(view):
    return {row["op_id"]: row for row in view["operations"]}


def _writes(fabric, kind):
    return [w for w in fabric.writes if w[0] == kind]


# FR-44 Task assignment and scope ----------------------------------------------------------------
def test_tenant_and_workspace_tasks_record_actor_scope_and_needs():
    adi, *_ = _adi()
    adi.assign([SALES], actor=ADI)
    adi.assign([WS], scope=fakes.WS_SALES)
    rows = _rows(adi.work_view())
    assert rows[SALES]["assigned_actor"] == ADI and rows[SALES]["scope"] == "tenant"
    assert rows[WS]["assigned_scope"] == fakes.WS_SALES
    assert rows[WS]["scope"] == fakes.WS_SALES
    for row in (rows[SALES], rows[WS]):
        assert row["kind"] and row["destination"] and row["requires"]
    assert SALES in rows[WS]["depends_on"]


def test_an_assigned_task_with_an_unmet_prerequisite_is_not_shown_ready():
    adi, *_ = _adi()
    adi.decide(SALES, "include", False)
    adi.assign([WS], actor=REN)
    view = adi.work_view(actor=REN)
    row = _rows(view)[WS]
    assert row["status"] != "ready" and row["blockers"]
    dependency = {d["op_id"]: d for d in view["dependencies"]}[SALES]
    assert dependency["status"] == "excluded" and dependency["needed_by"] == [WS]


def test_reassignment_keeps_history_and_makes_the_approval_stale():
    adi, _, fabric, _ = _adi()
    approved = _ops(adi)[SALES]["fingerprint"]
    adi.approve([SALES])
    adi.assign([SALES], actor=REN)
    adi.assign([SALES], actor=ADI)
    op = _ops(adi)[SALES]
    assert op["assignment"] == {"actor": ADI, "scope": None}
    # The fingerprint is what the change does; the approval is stale apart from it.
    assert op["fingerprint"] == approved
    assert adi.plan()["approved_now"][SALES] != op["fingerprint"]
    adi.execute()
    assert _writes(fabric, "create_domain") == []
    assert (
        "assignment, wave or priority changed since approval"
        in adi.state.get("tasks", SALES)["outcomes"][-1]["detail"]
    )
    adi.assign([SALES])
    op = _ops(adi)[SALES]
    assert op["assignment"] is None
    assert [h["value"] for h in op["assignment_history"]] == [
        {"actor": REN, "scope": None},
        {"actor": ADI, "scope": None},
        None,
    ]


def test_unassigned_work_stays_visible_and_an_assignment_authorizes_nothing():
    adi, store, fabric, _ = _adi()
    adi.assign([SALES], actor=REN)
    view = adi.work_view()
    assert DESC in view["unassigned"] and SALES not in view["unassigned"]
    assert _rows(view)[DESC]["unassigned"]
    ren, _ = _ren(store, fabric)
    assert ren.approved_operations() == {}
    assert SALES in ren.execute()["not_approved"]
    assert fabric.writes == []


# FR-45 Delegated work view ------------------------------------------------------------------------
def test_ren_sees_scoped_work_with_prior_outcomes_without_reimporting():
    adi, store, fabric, _ = _adi()
    adi.approve([SALES, EMEA])
    adi.execute()
    adi.assign([WS], scope=fakes.WS_SALES)
    snapshots = len(adi.state.records("snapshots"))
    domains = len(_writes(fabric, "create_domain"))

    ren, http = _ren(store, fabric, purview=False)
    view = ren.work_view(scope=fakes.WS_SALES)
    assert WS in _rows(view) and SALES not in _rows(view)
    dependency = {d["op_id"]: d for d in view["dependencies"]}[SALES]
    assert dependency["outcome"]["status"] == contract.APPLIED
    assert dependency["outcome"]["actor"] == ADI
    assert len(ren.state.records("snapshots")) == snapshots
    assert len(_writes(fabric, "create_domain")) == domains
    assert http.calls == []


def test_saved_work_opens_without_purview_and_freshness_is_unverified():
    _, store, fabric, _ = _adi()
    ren, _ = _ren(store, fabric, purview=False)
    assert not ren.connection["blocked"]
    assert ren.connection["source_access"]["available"] is False
    freshness = ren.plan()["source_freshness"]
    assert freshness["verified"] is False and freshness["inventoried_at"]
    assert freshness["inventoried_by"] == ADI
    with pytest.raises(MigrationBlockedError, match="current Purview read"):
        ren.inventory()
    with pytest.raises(MigrationBlockedError, match="current Purview read"):
        ren.reassess()


def test_without_purview_a_new_migration_cannot_start():
    fabric = fakes.FakeFabric(actor=REN)
    ren, _ = fakes.make_session(
        fabric=fabric, token=fakes.FakeTokenProvider(name=REN, fail=True)
    )
    assert ren.connect()["blocked"]


def test_work_needing_a_source_read_stays_blocked_with_the_reason():
    adi, store, fabric, _ = _adi(deny_collections=True)
    ready_with_purview = {
        op_id for op_id, op in _ops(adi).items() if op["status"] == "ready"
    }
    ren, _ = _ren(store, fabric, purview=False)
    ops = _ops(ren)
    blocked = [
        op
        for op_id, op in ops.items()
        if op_id in ready_with_purview and op["status"] == "blocked"
    ]
    assert blocked
    assert all(
        "Needs a current Purview read" in " ".join(op["blockers"]) for op in blocked
    )
    ren.approve()
    assert not set(ren.approved_operations()) & {op["op_id"] for op in blocked}


def test_a_filtered_view_is_not_presented_as_access_control():
    adi, *_ = _adi()
    adi.assign([SALES], actor=ADI)
    adi.assign([EMEA], actor=REN)
    view = adi.work_view(actor=REN)
    assert set(_rows(view)) == {EMEA}
    assert (
        view["notice"] == VISIBILITY_NOTICE and "not access control" in view["notice"]
    )
    assert set(_rows(adi.work_view(mine=True))) == {SALES}


# FR-46 Delegated approval and authorization -------------------------------------------------------
def test_ren_must_approve_their_own_subset_after_adis_approval():
    adi, store, fabric, _ = _adi()
    adi.approve()
    adi.assign([SALES, EMEA], actor=REN)
    ren, _ = _ren(store, fabric)
    assert ren.execute()["applied"] == []
    ren.approve([SALES, EMEA])
    assert set(ren.execute()["applied"]) == {SALES, EMEA}
    assert {w[1] for w in _writes(fabric, "create_domain")} == {"Sales", "Sales EMEA"}


def test_a_recorded_approval_from_another_session_does_not_authorize():
    adi, store, fabric, _ = _adi()
    adi.approve([SALES])
    # Same actor, new session: the saved approval is shown but must be renewed.
    again, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
    again.connect()
    assert SALES in again.approved_operations()
    assert SALES not in again.approved_operations(current_session=True)
    assert SALES in again.execute()["not_approved"]
    assert fabric.writes == []


def test_forged_approvals_and_tampered_plans_never_authorize_writes():
    adi, store, fabric, _ = _adi()
    ren, _ = _ren(store, fabric)
    ren.approve([TAG])  # a real approval whose session ID a forger can copy
    plan = ren.plan()
    forged = contract.make_approval(
        ren.state.migration["migration_id"],
        plan,
        {op["op_id"]: op["fingerprint"] for op in plan["operations"]},
        REN,
    )
    document = store.documents[ren.state.migration["migration_id"]]
    forged["session_id"] = next(
        a["session_id"] for a in document["approvals"] if a.get("session_id")
    )
    document["approvals"].append(forged)
    tampered = 0
    for row in document["plan_operations"]:
        if row["op_id"] == SALES:
            row["operation"]["after"] = {"name": "Tampered", "description": "x"}
            tampered += 1
    assert tampered
    # Even in the session whose ID was copied, only what Ren approved runs.
    assert ren.execute()["applied"] == [TAG]
    assert _writes(fabric, "create_domain") == []
    ren.connect()
    assert ren.execute()["applied"] == []
    # Approving in this session uses the rebuilt plan, never the tampered record.
    ren.approve([SALES])
    ren.execute()
    assert [w[1] for w in _writes(fabric, "create_domain")] == ["Sales"]


# FR-47 Shared-state access boundary ---------------------------------------------------------------
class _DeniedStore(MemoryStateStore):
    def list_migrations(self):
        raise PermissionError("403 This request is not authorized")


def test_storage_read_denial_blocks_with_an_explanation():
    session, _ = fakes.make_session(store=_DeniedStore())
    connection = session.connect()
    assert connection["blocked"]
    assert "cannot be read with your access" in connection["message"]
    with pytest.raises(MigrationBlockedError):
        session.plan()


def test_read_only_state_blocks_decisions_approval_and_execution():
    _, store, fabric, _ = _adi()
    store.fail_saves = True
    ren, _ = _ren(store, fabric)
    assert ren.connection["read_only"]
    assert _ops(ren)[SALES]["status"] == "ready"  # still viewable
    with pytest.raises(MigrationBlockedError, match="may not allow updates"):
        ren.decide(SALES, "include", False)
    with pytest.raises(MigrationBlockedError):
        ren.approve()
    with pytest.raises(MigrationBlockedError):
        ren.execute()
    assert fabric.writes == []


def test_a_decision_that_cannot_be_saved_blocks_further_mutations():
    adi, store, fabric, _ = _adi()
    store.fail_saves = True
    with pytest.raises(MigrationBlockedError, match="could not be saved"):
        adi.decide(SALES, "include", False)
    store.fail_saves = False
    with pytest.raises(MigrationBlockedError):
        adi.approve()
    assert fabric.writes == []


# FR-48 Coordinated task progress ------------------------------------------------------------------
def test_independent_decisions_from_two_actors_are_both_kept():
    adi, store, fabric, _ = _adi()
    ren, _ = _ren(store, fabric)
    adi.decide(SALES, "value", "Sales & Marketing")
    ren.decide(EMEA, "include", False)
    adi.connect()
    actors = {
        (d["source_key"], d["provenance"]["actor"])
        for d in adi.state.records("decisions")
    }
    assert {(SALES, ADI), (EMEA, REN)} <= actors
    ops = _ops(adi)
    assert ops[SALES]["after"]["name"] == "Sales & Marketing"
    assert not ops[EMEA]["included"]


def test_concurrent_changes_from_the_same_state_wait_for_reconciliation():
    adi, store, fabric, _ = _adi()
    ren, _ = _ren(store, fabric)
    adi.decide(SALES, "value", "Sales A")
    # Ren's session read the state before Adi saved and cannot refresh it.
    stale_load, stale_collections = store.load, store.load_collections
    store.load = lambda migration_id: None
    store.load_collections = lambda migration_id, names: {}
    ren.decide(SALES, "value", "Sales B")
    store.load, store.load_collections = stale_load, stale_collections
    adi.connect()
    op = _ops(adi)[SALES]
    assert op["status"] == "needs_decision"
    assert "Conflicting changes to 'value'" in " ".join(op["blockers"])
    assert {d["destination"]["value"] for d in adi.state.records("decisions")} >= {
        "Sales A",
        "Sales B",
    }
    adi.approve()
    assert SALES not in adi.approved_operations(current_session=True)
    # Recording the intended value again, from the latest state, reconciles it.
    adi.decide(SALES, "value", "Sales B")
    assert _ops(adi)[SALES]["status"] == "ready"


# AC-42.3 Task links ----------------------------------------------------------------------------------
def test_executed_tasks_link_assignment_wave_plan_and_approval():
    adi, *_ = _adi()
    adi.assign([SALES], actor=ADI)
    adi.set_wave([SALES], "Wave 1")
    approval = adi.approve([SALES])
    adi.execute()
    task = adi.state.get("tasks", SALES)
    assert task["assignment"] == {"actor": ADI, "scope": None}
    assert task["wave"] == "Wave 1"
    assert task["approval"] == approval["approval_id"]
    assert task["plan_revision"] == adi.latest_plan()["revision"]


# FR-52 Priorities ---------------------------------------------------------------------------------
def _asset_key(session, op_id):
    return _ops(session)[op_id]["source_keys"][0]


def test_priorities_and_evidence_stay_with_the_work_and_unknown_is_not_inferred():
    adi, *_ = _adi()
    lakehouse = _asset_key(adi, DESC)
    adi.set_priority(
        [lakehouse],
        "critical",
        rationale="Month-end finance close",
        evidence="1,200 queries a week",
        evidence_source="Finance usage report (customer)",
    )
    adi.set_priority([EMEA], "low")
    ops = _ops(adi)
    priority = ops[DESC]["priority"]
    assert priority["level"] == "critical" and priority["basis"].startswith("asset")
    assert priority["evidence"] == "1,200 queries a week"
    assert priority["evidence_source"] == "Finance usage report (customer)"
    assert priority["by"] == ADI
    assert ops[EMEA]["priority"]["level"] == "low"
    assert ops[SALES]["priority"] is None
    assert _rows(adi.work_view())[SALES]["priority"] == "unknown"
    assert ops[EMEA]["included"] and ops[EMEA]["status"] == "ready"
    with pytest.raises(ValueError):
        adi.set_priority([SALES], "urgent")


def test_a_priority_change_is_visible_and_revalidates_approval():
    adi, _, fabric, _ = _adi()
    adi.approve([EMEA])
    adi.set_priority([EMEA], "high")
    op = _ops(adi)[EMEA]
    assert op["priority"]["level"] == "high"
    assert adi.plan()["approved_now"][EMEA] != op["fingerprint"]
    adi.execute()
    assert _writes(fabric, "create_domain") == []


# FR-53 Waves ---------------------------------------------------------------------------------------
def _waved(**options):
    adi, store, fabric, http = _adi(**options)
    adi.set_wave([SALES, EMEA], "Wave 1")
    adi.set_wave([WS], "Wave 2")
    adi.set_priority([SALES], "critical")
    return adi, store, fabric, http


def test_waves_keep_identity_operations_priority_and_status_across_sessions():
    adi, store, fabric, _ = _waved()
    again, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
    again.connect()
    waves = {w["wave"]: w for w in again.waves()}
    assert set(waves["Wave 1"]["operations"]) == {SALES, EMEA}
    assert waves["Wave 1"]["priority"] == "critical"
    assert waves["Wave 2"]["operations"] == [WS]
    assert waves["Wave 1"]["status"] == "not started"
    assert DESC in waves[None]["operations"]


def test_only_the_approved_wave_executes():
    adi, _, fabric, _ = _waved()
    adi.approve(wave="Wave 1")
    assert set(adi.approved_operations(current_session=True)) == {SALES, EMEA}
    summary = adi.execute(wave="Wave 1")
    assert set(summary["applied"]) == {SALES, EMEA}
    assert _writes(fabric, "assign_workspace_domain") == []
    waves = {w["wave"]: w for w in adi.waves()}
    assert waves["Wave 1"]["status"] == "complete"
    assert waves["Wave 2"]["status"] == "not started"


def test_a_later_wave_waits_for_its_prerequisite_in_an_earlier_wave():
    adi, _, fabric, _ = _waved()
    later = {w["wave"]: w for w in adi.waves()}["Wave 2"]
    prerequisite = later["external_prerequisites"][0]
    assert prerequisite["op_id"] == SALES and not prerequisite["done"]
    assert prerequisite["wave"] == "Wave 1"
    adi.approve(wave="Wave 2")
    summary = adi.execute(wave="Wave 2")
    assert WS in summary["blocked"] and fabric.writes == []
    assert "Waiting for" in adi.state.get("tasks", WS)["outcomes"][-1]["detail"]


def test_a_later_wave_reuses_the_prerequisite_completed_earlier():
    adi, _, fabric, _ = _waved()
    adi.approve(wave="Wave 1")
    adi.execute(wave="Wave 1")
    created = len(_writes(fabric, "create_domain"))
    adi.approve(wave="Wave 2")
    assert WS in adi.execute(wave="Wave 2")["applied"]
    assert len(_writes(fabric, "create_domain")) == created
    assert {w["wave"]: w for w in adi.waves()}["Wave 2"]["external_prerequisites"][0][
        "done"
    ]


def test_moving_work_between_waves_needs_fresh_approval_and_keeps_history():
    adi, _, fabric, _ = _waved()
    adi.approve(wave="Wave 1")
    adi.execute(wave="Wave 1", max_ops=1)
    done = next(iter(_writes(fabric, "create_domain")))[1]
    done_id = SALES if done == "Sales" else EMEA
    pending_id = EMEA if done_id == SALES else SALES
    history = list(adi.state.get("tasks", done_id)["outcomes"])
    adi.set_wave([pending_id, done_id], "Wave 3")
    ops = _ops(adi)
    assert ops[done_id]["status"] == "applied"
    assert adi.state.get("tasks", done_id)["outcomes"] == history
    assert not any(op.get("supersedes") == done_id for op in ops.values())
    assert adi.plan()["approved_now"][pending_id] != ops[pending_id]["fingerprint"]
    adi.execute(wave="Wave 3")
    assert len(_writes(fabric, "create_domain")) == 1


def test_an_interrupted_wave_resumes_without_repeating_work():
    adi, store, fabric, _ = _waved()
    adi.approve(wave="Wave 1")
    assert adi.execute(wave="Wave 1", max_ops=1)["remaining"]
    again, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
    again.connect()
    again.approve(wave="Wave 1")
    again.execute(wave="Wave 1")
    assert sorted(w[1] for w in _writes(fabric, "create_domain")) == [
        "Sales",
        "Sales EMEA",
    ]


def test_work_outside_the_running_wave_is_kept_and_not_executed():
    adi, _, fabric, _ = _waved()
    adi.approve()
    adi.execute(wave="Wave 1")
    assert _writes(fabric, "set_item_description") == []
    unassigned = {w["wave"]: w for w in adi.waves()}[None]
    assert DESC in unassigned["operations"]
    assert _ops(adi)[DESC]["included"] and _ops(adi)[DESC]["status"] == "ready"


# FR-51 Retirement readiness -----------------------------------------------------------------------
def test_the_checklist_shows_incomplete_visibility_gaps_and_pending_work():
    adi, *_ = _adi(deny_collections=True)
    adi.assign([SALES], actor=REN)
    readiness = adi.retirement_readiness()
    assert readiness["source"]["complete"] is False
    assert readiness["source"]["incomplete_scopes"]
    outstanding = {row["op_id"]: row for row in readiness["outstanding"]}
    assert outstanding[SALES]["assigned_actor"] == REN
    assert readiness["outstanding_by_assignee"][REN] >= 1
    assert readiness["outstanding_by_assignee"]["Unassigned"] >= 1
    assert isinstance(readiness["gaps"], list)


def test_continuity_evidence_is_distinguished_and_missing_evidence_is_unknown():
    adi, *_ = _adi()
    adi.record_continuity(
        "labels",
        "confirmed",
        evidence="Spot check of 20 items",
        source="Contoso security",
    )
    readiness = adi.record_continuity("dlp", "unverified")
    checks = {c["key"]: c for c in readiness["continuity"]}
    assert checks["labels"]["status"] == "confirmed"
    assert (
        checks["labels"]["source"] == "Contoso security"
        and checks["labels"]["by"] == ADI
    )
    assert checks["dlp"]["status"] == "unverified"
    assert checks["access"]["status"] == "unknown" and checks["access"]["security"]
    with pytest.raises(ValueError):
        adi.record_continuity("labels", "passed")


def test_a_complete_migration_is_never_declared_safe_to_retire():
    adi, *_ = _adi()
    for op in adi.plan()["operations"]:
        if op["status"] not in ("ready", "applied"):
            adi.decide(op["op_id"], "include", False)
    adi.approve()
    adi.execute()
    readiness = adi.retirement_readiness()
    assert readiness["all_known_tasks_complete"]
    statement = readiness["statement"]
    assert "not approval to retire Purview" in statement
    assert "does not assess tenant-wide completeness" in statement
    markdown = adi.readiness_markdown()
    assert statement in markdown and "unknown" in markdown


def test_the_checklist_changes_nothing_in_purview():
    adi, _, _, http = _adi()
    before = len(http.calls)
    adi.retirement_readiness()
    adi.readiness_markdown()
    assert len(http.calls) == before
    assert http.mutating_calls() == []


def _sibling_decisions(session, subject, aspect, values):
    """Two actors' decisions made from the same earlier state (no refresh between)."""

    for actor, value in zip(("adi@contoso.com", REN), values):
        record = contract.make_decision(
            session.state.migration["migration_id"],
            None,
            subject,
            aspect,
            {"value": value},
            actor,
        )
        record["based_on"] = None
        session.state.put("decisions", record)
    session.store.save(session.state)


def test_conflicting_asset_level_decisions_block_the_dependent_work():
    adi, *_ = _adi()
    asset = _asset_key(adi, DESC)
    _sibling_decisions(
        adi, asset, "priority", [{"level": "critical"}, {"level": "low"}]
    )
    op = _ops(adi)[DESC]
    assert op["status"] == "needs_decision"
    assert "Conflicting changes to 'priority'" in " ".join(op["blockers"])


def test_a_conflict_on_completed_work_keeps_it_complete():
    adi, *_ = _adi()
    adi.approve([SALES])
    adi.execute()
    _sibling_decisions(adi, SALES, "wave", ["Wave 1", "Wave 2"])
    op = _ops(adi)[SALES]
    assert op["status"] == "applied"
    assert "Conflicting changes to 'wave'" in " ".join(op["warnings"])
    assert SALES not in {r["op_id"] for r in adi.retirement_readiness()["outstanding"]}


def test_continuity_evidence_can_be_recorded_before_an_inventory_and_conflicts_show():
    session, _ = fakes.make_session()
    session.connect()
    readiness = session.record_continuity("labels", "confirmed", evidence="Checked")
    assert {c["key"]: c for c in readiness["continuity"]}["labels"][
        "status"
    ] == "confirmed"
    _sibling_decisions(
        session,
        "continuity|audit",
        "evidence",
        [{"status": "confirmed"}, {"status": "not_confirmed"}],
    )
    checks = {c["key"]: c for c in session.retirement_readiness()["continuity"]}
    assert checks["audit"]["status"] == "conflict"


def test_a_change_no_longer_ready_says_why_before_a_changed_assignment():
    """A blocked run gives its real reason (live round 3 said "assignment, wave or
    priority changed" for a change that was no longer ready)."""

    adi, _, fabric, _ = _adi()
    adi.approve([SALES])
    adi.assign([SALES], actor=REN)
    adi.decide(SALES, "review", {"status": "deferred"})
    adi.execute()
    assert _writes(fabric, "create_domain") == []
    detail = adi.state.get("tasks", SALES)["outcomes"][-1]["detail"]
    assert "assignment, wave or priority" not in detail
    assert "Kept for later or skipped" in detail
