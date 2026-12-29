"""Approved execution (FR-13..FR-18, FR-27, FR-37, FR-49) and leases (FR-14)."""

import json

import pytest

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric import _policy as policy
from sempy_labs.migration._purview_to_fabric._engine import MigrationBlockedError
from sempy_labs.migration._purview_to_fabric._execution import (
    ExecutionControl,
    Executor,
)
from sempy_labs.migration._purview_to_fabric._fabric import FabricReadCache
from sempy_labs.migration._purview_to_fabric._state import (
    JsonFileStateStore,
    LeaseUnavailableError,
    MemoryStateStore,
)
from tests.purview_to_fabric import fakes

LH = f"{fakes.WS_SALES}/{fakes.ITEM_LH}"
DS = f"{fakes.WS_SALES}/{fakes.ITEM_DS}"


def _approved(fabric=None, store=None, fabric_read_cache=None, **options):
    fabric = fabric or fakes.FakeFabric()
    session, http = fakes.make_session(
        fabric=fabric,
        store=store if store is not None else MemoryStateStore(),
        fabric_assets=True,
        fabric_read_cache=fabric_read_cache,
        **options,
    )
    session.connect()
    session.inventory()
    session.approve()
    return session, fabric


def _domain_op_id(session, name):
    return next(
        op["op_id"]
        for op in session.plan()["operations"]
        if op["title"] == f"Domain '{name}'"
    )


def _task(session, op_id):
    return session.state.get("tasks", op_id)


def _kinds(fabric):
    return [w[0] for w in fabric.writes]


# FR-11 approval gate -----------------------------------------------------------------------------
def test_only_the_approved_subset_and_its_approved_prerequisites_run():
    fabric = fakes.FakeFabric()
    session, _ = fakes.make_session(fabric=fabric, fabric_assets=True)
    session.connect()
    session.inventory()
    sales = _domain_op_id(session, "Sales")
    emea = _domain_op_id(session, "Sales EMEA")
    session.approve([emea])  # the child, without its parent
    summary = session.execute()
    assert fabric.writes == []
    assert emea in summary["blocked"]
    assert "not verified yet" in _task(session, emea)["outcomes"][-1]["detail"]
    session.approve([sales])
    session.execute()
    assert _kinds(fabric) == ["create_domain", "create_domain"]


@pytest.mark.parametrize("status", ["deferred", "excluded"])
@pytest.mark.parametrize("approved_before", [False, True])
def test_later_and_skipped_never_run_even_with_an_earlier_approval(
    status, approved_before
):
    session, _ = fakes.make_session(fabric=fakes.FakeFabric(), fabric_assets=True)
    session.connect()
    session.inventory()
    op_id = _domain_op_id(session, "Sales")
    if approved_before:
        session.approve([op_id])
    plan = session.decide(op_id, "review", {"status": status})
    op = next(row for row in plan["operations"] if row["op_id"] == op_id)
    approval = session.approve(fingerprints={op_id: op["fingerprint"]})
    assert op_id in approval["not_approved"]
    summary = session.execute()
    assert op_id not in summary["applied"]
    assert session.fabric.writes == []
    if approved_before:
        assert op_id in summary["blocked"]
        assert "reopen" in _task(session, op_id)["outcomes"][-1]["detail"]


def test_another_actors_approval_is_not_reused():
    store = MemoryStateStore()
    _approved(store=store)
    ren, _ = fakes.make_session(
        store=store,
        fabric=fakes.FakeFabric(actor="ren@contoso.com"),
        fabric_assets=True,
    )
    ren.connect()
    summary = ren.execute()
    assert summary["applied"] == [] and summary["not_approved"]
    assert ren.fabric.writes == []


@pytest.mark.parametrize("cached", [False, True])
def test_destination_change_after_approval_is_preserved_and_reported(cached):
    # With reused planning reads too, approved work is re-planned from fresh reads.
    cache = FabricReadCache(ttl_seconds=3600) if cached else None
    session, fabric = _approved(fabric_read_cache=cache)
    fabric._item(fakes.WS_SALES, fakes.ITEM_LH)[
        "description"
    ] = "Edited in Fabric by a steward"
    summary = session.execute()
    assert f"item_description|{LH}" in summary["blocked"]
    assert (
        fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["description"]
        == "Edited in Fabric by a steward"
    )
    assert (
        "Changed since approval"
        in _task(session, f"item_description|{LH}")["outcomes"][-1]["detail"]
    )


def _counting_reads(fabric):
    reads = []
    original = fabric.get_item

    def get_item(workspace_id, item_id):
        reads.append(item_id)
        return original(workspace_id, item_id)

    fabric.get_item = get_item
    return reads


def test_a_shared_read_cache_reuses_planning_reads_until_work_is_written():
    cache = FabricReadCache(ttl_seconds=3600)
    fabric = fakes.FakeFabric()
    reads = _counting_reads(fabric)
    session, _ = fakes.make_session(
        fabric=fabric,
        store=MemoryStateStore(),
        fabric_assets=True,
        fabric_read_cache=cache,
    )
    session.connect()
    session.inventory()
    first = session.plan()
    planned = len(reads)
    assert planned and session.plan()["fingerprint"] == first["fingerprint"]
    assert len(reads) == planned  # the re-plan read nothing again

    # Another session of the same identity reuses the reads as well.
    other, _ = fakes.make_session(
        fabric=fabric, store=session.store, fabric_read_cache=cache, fabric_assets=True
    )
    other.connect()
    other.plan()
    assert len(reads) == planned

    session.approve([f"item_description|{LH}"])
    mark = len(reads)
    session.execute()
    # Only the approved item is read again: to re-plan it, before its write and after.
    assert set(reads[mark:]) == {fakes.ITEM_LH}
    replanned = {op["op_id"]: op for op in session.plan()["operations"]}
    # The write is seen: nothing is left to do for it.
    assert replanned[f"item_description|{LH}"]["status"] in ("applied", "noop")


def test_a_workspace_domain_changed_right_before_the_write_is_kept():
    session, fabric = _approved()
    op = next(
        op
        for op in session.plan()["operations"]
        if op["kind"] == "assign_workspace_domain" and op["status"] == "ready"
    )
    workspace_id = op["destination"]["workspace_id"]
    original = fabric.get_workspace_domain
    calls = []

    def get_workspace_domain(ws):
        calls.append(ws)
        # The execution plan sees the approved value; someone changes it just after.
        if ws == workspace_id and len([c for c in calls if c == ws]) > 1:
            return "someone-elses-domain"
        return original(ws)

    fabric.get_workspace_domain = get_workspace_domain
    session.execute()
    assert not [w for w in fabric.writes if w[0] == "assign_workspace_domain"]
    assert "changed in Fabric after approval" in (
        _task(session, op["op_id"])["outcomes"][-1]["detail"]
    )


# FR-13 / FR-15 history and dependency order -------------------------------------------------------
def test_parents_are_created_first_and_history_survives_a_restart():
    store = MemoryStateStore()
    session, fabric = _approved(store=store)
    session.execute()
    creates = [w for w in fabric.writes if w[0] == "create_domain"]
    assert creates[0][1] == "Sales" and creates[1][1] == "Sales EMEA"
    assert creates[1][2] == next(
        d["id"] for d in fabric.domains if d["displayName"] == "Sales"
    )
    assert not any(
        "role" in kind.lower() for kind in _kinds(fabric)
    )  # owners never become roles

    reopened, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
    reopened.connect()
    task = _task(reopened, f"workspace_domain|{fakes.WS_SALES}")
    assert task["status"] == contract.APPLIED
    assert task["prior"] == {"domain_id": None}  # recorded for undo
    assert task["outcomes"][-1]["actor"] == "adi@contoso.com"
    assert reopened.latest_plan()["revision"] >= 1
    item_tags = _task(reopened, f"item_tags|{LH}")
    assert item_tags["scope"]["source_keys"] == ["data_map:asset:g-lh-sales"]
    assert len(item_tags["result"]["applied_tags"]) == 2


def test_rerunning_verifies_completed_work_instead_of_redoing_it():
    session, fabric = _approved()
    first = session.execute()
    writes = len(fabric.writes)
    second = session.execute()
    assert len(fabric.writes) == writes
    assert sorted(second["verified"]) == sorted(first["applied"])
    fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["description"] = "Changed later"
    assert f"item_description|{LH}" in session.execute()["drifted"]
    assert fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["description"] == "Changed later"


def test_failed_definition_keeps_dependents_blocked_with_the_cause():
    fabric = fakes.FakeFabric()
    fabric.fail["create_tag"] = [
        None,
        fakes.fabric_error("invalid", 400),
    ]  # 'pii' fails
    session, _ = _approved(fabric)
    summary = session.execute()
    assert "tag|pii" in summary["failed"]
    assert f"item_tags|{LH}" in summary["blocked"]
    assert (
        "'Tag 'pii'' (failed)"
        in _task(session, f"item_tags|{LH}")["outcomes"][-1]["detail"]
    )
    assert not any(w[0] == "apply_tags" for w in fabric.writes)


# FR-16 throttling and outages -----------------------------------------------------------------------
def test_throttling_stops_without_marking_complete_and_resumes_without_duplicates():
    fabric = fakes.FakeFabric()
    fabric.fail["create_domain"] = [
        fakes.fabric_error("throttled", 429, retry_after=600)
    ]
    session, _ = _approved(fabric)
    summary = session.execute()
    assert summary["stopped"] == "throttled" and summary["retry_after"] == 600
    sales = _domain_op_id(session, "Sales")
    assert _task(session, sales)["status"] == contract.PENDING
    assert fabric.domains[-1]["displayName"] == "Finance"  # nothing created
    session.execute()
    assert [w[1] for w in fabric.writes if w[0] == "create_domain"].count(
        "Sales"
    ) == 2  # throttled attempt + retry
    assert [d["displayName"] for d in fabric.domains].count("Sales") == 1


AADSTS = (
    "AdalAccessPassNotFoundOrVerifiedErrorCode: AADSTS130507: An access pass could "
    "not be found or verified for the user."
)


@pytest.mark.parametrize(
    "error",
    [
        RuntimeError(AADSTS),
        type("ClientAuthenticationError", (Exception,), {})("token request failed"),
    ],
)
def test_a_refused_sign_in_stops_the_run_pending_with_a_plain_message(error):
    from sempy_labs.migration._purview_to_fabric._fabric import classify_fabric_error
    from sempy_labs.migration._purview_to_fabric._redaction import plain_detail

    fabric = fakes.FakeFabric()
    fabric.fail["create_domain"] = [classify_fabric_error(error, write=True)]
    session, _ = _approved(fabric)
    summary = session.execute()
    sales = _domain_op_id(session, "Sales")
    assert summary["stopped"] == "auth" and summary["pending"] == [sales]
    assert not summary["failed"] and not summary["uncertain"]
    outcome = _task(session, sales)["outcomes"][-1]
    assert _task(session, sales)["status"] == contract.PENDING
    assert outcome["detail"].startswith("Fabric refused the notebook's sign-in")
    assert "AADSTS" not in outcome["detail"]
    assert type(error).__name__ in outcome["technical"]
    assert not [w for w in fabric.writes if w[0] != "create_domain"]  # run stopped
    # A re-run (signed in again) picks it up.
    summary = session.execute()
    assert sales in summary["applied"]
    # Outcomes recorded raw by an earlier release read plainly too.
    assert "AADSTS" not in plain_detail(AADSTS)


def test_a_missing_permission_is_not_mistaken_for_a_sign_in_failure():
    from sempy_labs.migration._purview_to_fabric._fabric import classify_fabric_error

    class Forbidden(Exception):
        status_code = 403

    assert classify_fabric_error(Forbidden("Forbidden"), True).kind == "denied"
    assert classify_fabric_error(Forbidden(AADSTS), True).kind == "denied"


def test_short_retry_after_is_honoured_in_place():
    fabric = fakes.FakeFabric()
    fabric.fail["create_domain"] = [fakes.fabric_error("throttled", 429, retry_after=0)]
    session, _ = _approved(fabric)
    summary = session.execute()
    assert (
        summary["stopped"] is None
        and _domain_op_id(session, "Sales") in summary["applied"]
    )


# FR-03 / AC-03.1 permission denial during execution ------------------------------------------------------
def test_denied_write_stays_pending_and_independent_work_continues():
    fabric = fakes.FakeFabric()
    fabric.fail["set_item_description"] = [fakes.fabric_error("denied", 403)]
    session, _ = _approved(fabric)
    summary = session.execute()
    assert f"item_description|{LH}" in summary["pending"]
    assert (
        "No other identity is used"
        in _task(session, f"item_description|{LH}")["outcomes"][-1]["detail"]
    )
    assert f"item_label|{LH}" in summary["applied"]
    applied_before = len(fabric.writes)
    again = session.execute()
    assert f"item_description|{LH}" in again["applied"]
    assert len(fabric.writes) == applied_before + 1


# FR-17 uncertain writes ----------------------------------------------------------------------------------
def test_uncertain_create_is_reconciled_before_any_retry():
    fabric = fakes.FakeFabric()
    fabric.fail["create_domain_after"] = [fakes.fabric_error("uncertain", 504)]
    session, _ = _approved(fabric)
    summary = session.execute()
    sales = _domain_op_id(session, "Sales")
    assert sales in summary["uncertain"]
    session.execute()
    assert _task(session, sales)["status"] == contract.APPLIED
    assert "Reconciled" in _task(session, sales)["outcomes"][-1]["detail"]
    assert [w[1] for w in fabric.writes if w[0] == "create_domain"].count("Sales") == 1


def test_uncertain_outcome_without_evidence_is_never_retried():
    fabric = fakes.FakeFabric()
    fabric.fail["create_domain_after"] = [fakes.fabric_error("uncertain", 504)]
    session, _ = _approved(fabric)
    session.execute()
    sales = _domain_op_id(session, "Sales")
    fabric.fail["list_domains"] = [fakes.fabric_error("denied", 403)] * 5
    session.execute()
    assert _task(session, sales)["status"] == contract.UNCERTAIN
    assert "authorized review" in _task(session, sales)["outcomes"][-1]["detail"]
    assert [w[1] for w in fabric.writes if w[0] == "create_domain"].count("Sales") == 1


def test_reconciliation_uses_what_was_dispatched_not_a_later_edit():
    fabric = fakes.FakeFabric()
    fabric.fail["create_domain_after"] = [fakes.fabric_error("uncertain", 504)]
    session, _ = _approved(fabric)
    session.execute()
    sales = _domain_op_id(session, "Sales")
    session.decide(sales, "value", "Revenue")  # renamed after the uncertain write
    session.execute()
    assert _task(session, sales)["status"] == contract.APPLIED
    assert "Reconciled" in _task(session, sales)["outcomes"][-1]["detail"]
    assert "Revenue" not in [w[1] for w in fabric.writes if w[0] == "create_domain"]


def test_ambiguous_reconciliation_creates_and_deletes_nothing():
    fabric = fakes.FakeFabric()
    fabric.fail["create_domain_after"] = [fakes.fabric_error("uncertain", 504)]
    session, _ = _approved(fabric)
    session.execute()
    fabric.domains.append(
        {
            "id": "someone-else",
            "displayName": "Sales",
            "description": "",
            "parentDomainId": None,
        }
    )
    session.execute()
    sales = _domain_op_id(session, "Sales")
    assert _task(session, sales)["status"] == contract.UNCERTAIN
    assert [d["displayName"] for d in fabric.domains].count("Sales") == 2
    assert [w[1] for w in fabric.writes if w[0] == "create_domain"].count("Sales") == 1


# FR-14 concurrent runs ---------------------------------------------------------------------------------------
def test_an_operation_claimed_by_another_session_is_not_executed():
    store = MemoryStateStore()
    first, fabric = _approved(store=store)
    second, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
    second.connect()
    sales = _domain_op_id(first, "Sales")
    second_holder = store.claim(
        first.state.migration["migration_id"],
        sales,
        second.session_id,
        "adi@contoso.com",
    )
    assert second_holder["owner"] == second.session_id
    summary = first.execute()
    assert {"op_id": sales, "actor": "adi@contoso.com"} in summary["other_session"]
    assert summary["conflicting_sessions"]  # this actor's other session still owns work
    assert not any(w[0] == "create_domain" and w[1] == "Sales" for w in fabric.writes)


def test_two_sessions_executing_the_same_approval_create_one_domain():
    store = MemoryStateStore()
    first, fabric = _approved(store=store)
    second, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
    second.connect()
    first.execute()
    second.execute()
    assert [d["displayName"] for d in fabric.domains].count("Sales") == 1


@pytest.mark.parametrize("kind", ["memory", "json"])
def test_a_stale_plan_never_repeats_or_overwrites_another_sessions_work(kind, tmp_path):
    store = (
        MemoryStateStore() if kind == "memory" else JsonFileStateStore(str(tmp_path))
    )
    first, fabric = _approved(store=store)
    second, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
    second.connect()
    stale = second.plan()  # read before the first session executes
    sales = _domain_op_id(second, "Sales")
    first.execute()
    assert _task(first, sales)["status"] == contract.APPLIED

    summary = Executor(
        second.state,
        store,
        fabric,
        second.session_id,
        "adi@contoso.com",
        ExecutionControl(),
        [],
    ).run(stale["operations"], second.approved_operations())
    second.store.save(second.state)
    assert sales in summary["verified"] and sales not in summary["applied"]
    assert [w[1] for w in fabric.writes if w[0] == "create_domain"].count("Sales") == 1
    stored = store.load(first.state.migration["migration_id"])
    assert stored.get("tasks", sales)["status"] == contract.APPLIED


def test_execute_adopts_records_saved_by_other_sessions():
    store = MemoryStateStore()
    first, fabric = _approved(store=store)
    second, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
    second.connect()
    first.execute()
    writes = len(fabric.writes)
    summary = second.execute()
    assert summary["applied"] == [] and len(fabric.writes) == writes
    assert all(
        _task(second, op_id)["status"] == contract.APPLIED
        for op_id in _task_ids(first, contract.APPLIED)
    )


def _task_ids(session, status):
    return [
        t["task_id"] for t in session.state.records("tasks") if t["status"] == status
    ]


def test_json_lease_takeover_has_a_single_winner(tmp_path):
    import threading

    store = JsonFileStateStore(str(tmp_path))
    for round_ in range(10):
        op_id = f"op|{round_}"
        store.claim("m", op_id, "crashed", "adi", ttl_seconds=-1)
        barrier = threading.Barrier(4)
        owners = []

        def take(owner):
            barrier.wait()
            owners.append(store.claim("m", op_id, owner, "adi")["owner"])

        threads = [threading.Thread(target=take, args=(f"s{i}",)) for i in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        # Every taker gets an answer (none crashes) and all see the same single winner.
        assert len(owners) == 4
        assert len(set(owners)) == 1 and owners[0] != "crashed"


def test_execution_stops_when_exclusive_claims_are_unavailable():
    # Nothing is sent to Fabric; the work stays pending for the next run.
    class NoLeases(MemoryStateStore):
        def claim(self, *args, **kwargs):
            raise LeaseUnavailableError("no conditional writes")

    session, fabric = _approved(store=NoLeases())
    summary = session.execute()
    assert summary["applied"] == [] and summary["blocked"] == []
    assert len(summary["pending"]) == 1 and summary["stopped"] == "state_lock"
    assert fabric.writes == []


def test_json_store_leases_are_exclusive_and_expire(tmp_path):
    store = JsonFileStateStore(str(tmp_path))
    assert store.claim("m", "op|1", "a", "adi")["owner"] == "a"
    assert store.claim("m", "op|1", "b", "ren")["owner"] == "a"
    store.release("m", "op|1", "a")
    assert store.claim("m", "op|1", "b", "ren", ttl_seconds=-1)["owner"] == "b"
    assert (
        store.claim("m", "op|1", "c", "kim")["owner"] == "c"
    )  # expired lease taken over


# FR-37 persistence failure ---------------------------------------------------------------------------------------
def test_unavailable_state_stops_dispatch_before_any_write():
    store = MemoryStateStore()
    session, fabric = _approved(store=store)
    store.fail_saves = True
    summary = session.execute()
    assert summary["stopped"] == "persistence_failure"
    assert fabric.writes == []
    with pytest.raises(MigrationBlockedError):
        session.execute()


def test_unrecorded_success_is_reconciled_after_restart():
    store = MemoryStateStore()
    session, fabric = _approved(store=store)
    sales = _domain_op_id(session, "Sales")
    create = fabric.create_domain

    def create_then_lose_storage(*args):
        result = create(*args)
        store.fail_saves = True
        return result

    fabric.create_domain = create_then_lose_storage
    summary = session.execute()
    assert summary["stopped"] == "persistence_failure"
    assert summary["last_operation"] == sales
    store.fail_saves = False
    fabric.create_domain = create

    resumed, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
    resumed.connect()
    assert (
        _task(resumed, sales)["status"] == contract.UNCERTAIN
    )  # what was durably known
    # Reconciling reads Fabric only, so it needs no fresh approval (FR-17).
    resumed.execute()
    assert _task(resumed, sales)["status"] == contract.APPLIED
    assert [d["displayName"] for d in fabric.domains].count("Sales") == 1


def test_untrusted_history_blocks_execution(tmp_path):
    store = JsonFileStateStore(str(tmp_path))
    session, _ = _approved(store=store)
    path = tmp_path / f"{session.state.migration['migration_id']}.json"
    document = json.loads(path.read_text(encoding="utf-8"))
    document["contract_version"] = contract.CONTRACT_VERSION + 1
    path.write_text(json.dumps(document), encoding="utf-8")
    reopened, _ = fakes.make_session(store=store, fabric_assets=True)
    connection = reopened.connect()
    assert connection["blocked"] and "cannot be used" in connection["message"]
    with pytest.raises(MigrationBlockedError):
        reopened.execute()


# FR-18 pause and cancel ----------------------------------------------------------------------------------------------
def test_pause_stops_scheduling_after_the_current_operation():
    session, fabric = _approved()
    create = fabric.create_domain

    def create_and_pause(*args):
        session.pause()
        return create(*args)

    fabric.create_domain = create_and_pause
    summary = session.execute()
    assert summary["stopped"] == "paused" and summary["remaining"]
    assert _kinds(fabric) == ["create_domain"]
    fabric.create_domain = create
    assert session.execute()["stopped"] is None  # resumes where it stopped


def test_batches_and_cancel_keep_completed_results_without_reversal():
    session, fabric = _approved()
    first = session.execute(max_ops=1)
    assert first["remaining"] and len(first["applied"]) == 1
    result = session.cancel()
    assert result["applied"] == first["applied"]
    assert "not reversed" in result["message"]
    assert session.execute()["applied"] == []
    assert len(fabric.writes) == 1
    assert session.approved_operations() == {}


# FR-27 labels ------------------------------------------------------------------------------------------------------------
def test_mixed_label_results_mark_only_successful_items():
    fabric = fakes.FakeFabric()
    fabric.label_failures = {fakes.ITEM_DS}
    session, _ = _approved(fabric)
    summary = session.execute()
    assert f"item_label|{LH}" in summary["applied"]
    assert f"item_label|{DS}" in summary["failed"]
    assert fabric.label_requests == [2]  # one batched request


def test_identical_label_is_a_no_op():
    fabric = fakes.FakeFabric()
    fabric.item_labels[fakes.ITEM_LH] = fakes.LABEL_CONFIDENTIAL
    session, _ = _approved(fabric)
    session.execute()
    assert _task(session, f"item_label|{LH}") is None  # nothing to approve or assign
    assert fabric.label_requests == [1]  # only the semantic model


def test_label_already_applied_after_approval_is_recorded_without_a_new_assignment():
    session, fabric = _approved()
    fabric.item_labels[fakes.ITEM_LH] = fakes.LABEL_CONFIDENTIAL
    session.execute()
    assert _task(session, f"item_label|{LH}")["result"]["noop"] is True
    assert fabric.label_requests == [1]


def _label_ops(count):
    return [
        {
            "op_id": f"item_label|ws/item-{i}",
            "kind": "set_item_label",
            "title": f"Label {i}",
            "source_keys": [],
            "destination": {
                "workspace_id": "ws",
                "item_id": f"item-{i}",
                "item_type": "Lakehouse",
            },
            "depends_on": [],
            "before": None,
            "after": {"label_id": fakes.LABEL_GENERAL},
            "fingerprint": "fp",
        }
        for i in range(count)
    ]


def _executor(label_calls):
    store = MemoryStateStore()
    state = contract.MigrationState()
    state.put("migration", contract.make_migration("t", "a", "w", "W", "adi"))
    fabric = fakes.FakeFabric()
    return (
        Executor(state, store, fabric, "s1", "adi", ExecutionControl(), label_calls),
        fabric,
    )


def test_label_requests_respect_batch_size_and_hourly_limit():
    executor, fabric = _executor([])
    summary = {k: [] for k in ("applied", "pending", "failed", "uncertain")}
    executor._run_labels(_label_ops(2001), summary)
    assert fabric.label_requests == [2000, 1]
    assert len(summary["applied"]) == 2001

    executor, fabric = _executor([executor.clock()] * 25)
    summary = {k: [] for k in ("applied", "pending", "failed", "uncertain")}
    executor._run_labels(_label_ops(3), summary)
    assert fabric.label_requests == []
    assert len(summary["pending"]) == 3 and summary["stopped"] == "throttled"


def test_label_requests_of_other_sessions_count_towards_the_hourly_limit():
    executor, fabric = _executor([])
    for _ in range(25):
        executor.state.put(
            "events",
            contract.make_event(
                "m", "label_request", "ren", {"epoch": executor.clock(), "items": 1}
            ),
        )
    summary = {k: [] for k in ("applied", "pending", "failed", "uncertain")}
    executor._run_labels(_label_ops(1), summary)
    assert fabric.label_requests == [] and summary["stopped"] == "throttled"

    executor, fabric = _executor([])
    executor._run_labels(_label_ops(1), summary)
    assert len(executor.state.records("events", kind="label_request")) == 1


# FR-11 approval of what was reviewed --------------------------------------------------------------
def test_approval_covers_only_operations_unchanged_since_review():
    session, _ = fakes.make_session(fabric=fakes.FakeFabric(), fabric_assets=True)
    session.connect()
    session.inventory()
    reviewed = {
        op["op_id"]: op["fingerprint"]
        for op in session.plan()["operations"]
        if op["status"] == "ready" and op["included"]
    }
    sales = _domain_op_id(session, "Sales")
    session.decide(sales, "value", "Sales EMEA")  # changed after the reviewer looked
    approval = session.approve(fingerprints=reviewed)
    assert sales in approval["not_approved"]
    assert sales not in session.approved_operations()
    assert session.approved_operations()


# FR-49 tags -----------------------------------------------------------------------------------------------------------------
def test_missing_tag_definition_permission_leaves_it_pending_for_handoff():
    fabric = fakes.FakeFabric()
    fabric.fail["create_tag"] = [fakes.fabric_error("denied", 403)] * 2
    session, _ = _approved(fabric)
    summary = session.execute()
    assert {"tag|finance-certified", "tag|pii"} <= set(summary["pending"])
    assert f"item_tags|{LH}" in summary["blocked"]
    assert not any(w[0] == "apply_tags" for w in fabric.writes)


def test_tags_are_applied_with_their_source_identity_recorded():
    session, fabric = _approved()
    session.execute()
    item_tags = {
        t["displayName"] for t in fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["tags"]
    }
    assert item_tags == {"finance-certified", "pii"}
    tag_task = _task(session, "tag|pii")
    assert tag_task["scope"]["source_keys"] == ["data_map:asset_tag:pii"]
    assert tag_task["result"]["id"] == next(
        t["id"] for t in fabric.tags if t["displayName"] == "pii"
    )


def test_a_replan_for_a_decision_reuses_reads_and_a_new_plan_reads_again():
    """A plan only a recorded decision caused (a policy, a mapping) reuses the last
    plan's Fabric reads, as an incremental plan does; an explicit plan reads again."""

    fabric = fakes.FakeFabric()
    reads = _counting_reads(fabric)
    session, _ = fakes.make_session(
        fabric=fabric, store=MemoryStateStore(), fabric_assets=True
    )
    session.connect()
    session.inventory()
    session.plan()
    planned = len(reads)
    assert planned
    value = policy.adopt("microsoft-default")
    value["mappings"] = {"concepts": {"glossary_term": {"to": "tag"}}}
    session.save_policy(value)  # changes the mappings: a full re-plan
    assert session.last_plan_mode == "full"
    assert len(reads) == planned
    session.plan()
    assert len(reads) == 2 * planned


def test_reopening_saves_once_when_the_preflight_is_unchanged():
    """Opening the tool saved twice (the connection, then the same preflight result);
    an unchanged preflight is not recorded again (Fabric round 14)."""

    store = MemoryStateStore()
    fabric = fakes.FakeFabric()
    session, _ = fakes.make_session(fabric=fabric, store=store)
    session.connect()
    session.preflight()
    again, _ = fakes.make_session(
        fabric=fabric,
        store=store,
        migration_id=session.state.migration["migration_id"],
    )
    saves = []
    original = store.save
    store.save = lambda state: saves.append(1) or original(state)
    again.connect()
    again.preflight()
    assert len(saves) == 1
    kinds = [e["kind"] for e in again.state.records("events")]
    assert kinds.count("preflight") == 1 and kinds.count("connected") == 2


def test_history_and_plan_names_hide_internal_keys():
    """An old reversal detail never shows the undo key, and a SAP S/4HANA name is
    kept whole rather than cut at its "/"."""

    from sempy_labs.migration._purview_to_fabric._glance_ui import _last_segment
    from sempy_labs.migration._purview_to_fabric._redaction import plain_detail

    assert (
        plain_detail("Reversed by undo|gen9|item_description|0517abc.")
        == "Reversed by undo."
    )
    assert _last_segment("sap://host/Sales (SAP S/4HANA)") == "Sales (SAP S/4HANA)"
    assert _last_segment("abfss://raw/sales/orders") == "orders"
