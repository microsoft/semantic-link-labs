"""The plan shown after a run equals a full re-plan, without planning everything again
where nothing the plan reads changed or only self-contained work was applied."""

from sempy_labs.migration._purview_to_fabric import _contract as contract
from tests.purview_to_fabric import fakes


def _session():
    session, _ = fakes.make_session(fabric=fakes.FakeFabric(), fabric_assets=True)
    session.connect()
    session.inventory()
    return session, session.plan()


def _ready(plan, kind):
    return next(
        op["op_id"]
        for op in plan["operations"]
        if op["kind"] == kind and op["status"] == "ready"
    )


def _same_as_full(session, after, expect):
    """``after`` equals a full plan of the same state (operations, fingerprints,
    revision and the session's valid approvals)."""

    assert session.last_plan_mode == expect, session.last_plan_reason
    full = session.plan()
    assert session.last_plan_mode == "full"
    assert contract.canonical_json(after["operations"]) == contract.canonical_json(
        full["operations"]
    )
    assert after["fingerprint"] == full["fingerprint"]
    assert after["revision"] == full["revision"]
    assert after["approved_now"] == full["approved_now"]
    assert after["tasks"] == full["tasks"]
    return full


def _run(session, plan, op_ids):
    session.approve(op_ids, plan=plan)
    session.execute()
    return session.plan_after_run()


def test_a_run_that_applied_nothing_reuses_its_plan():
    session, plan = _session()
    session.approve([], plan=plan)
    session.execute()
    executed = session._held_plan[0]
    after = session.plan_after_run()
    assert after is executed
    _same_as_full(session, after, "reused")


def test_an_applied_description_is_patched_like_a_full_plan():
    session, plan = _session()
    op_id = _ready(plan, "set_item_description")
    after = _run(session, plan, [op_id])
    assert session.state.get("tasks", op_id)["status"] == contract.APPLIED
    assert {op["op_id"]: op for op in after["operations"]}[op_id]["status"] == "noop"
    _same_as_full(session, after, "incremental")


def test_an_applied_label_is_patched_like_a_full_plan():
    session, plan = _session()
    op_id = _ready(plan, "set_item_label")
    after = _run(session, plan, [op_id])
    assert {op["op_id"]: op for op in after["operations"]}[op_id]["status"] == "noop"
    _same_as_full(session, after, "incremental")


def test_applied_work_others_depend_on_plans_in_full():
    session, plan = _session()
    op_id = _ready(plan, "create_domain")
    after = _run(session, plan, [op_id])
    assert op_id in session.last_plan_reason
    _same_as_full(session, after, "full")


def test_a_description_changed_in_fabric_meanwhile_plans_in_full():
    session, plan = _session()
    op_id = _ready(plan, "set_item_description")
    session.approve([op_id], plan=plan)
    session.execute()
    workspace_id, item_id = op_id.split("|", 1)[1].split("/")
    session.fabric._item(workspace_id, item_id)["description"] = "Someone else's"
    session.read_cache.invalidate([item_id])
    after = session.plan_after_run()
    assert "not in place" in session.last_plan_reason
    _same_as_full(session, after, "full")


def test_a_decision_after_the_run_is_not_reused():
    session, plan = _session()
    session.approve([], plan=plan)
    session.execute()
    op_id = _ready(plan, "set_item_description")
    session.decide(op_id, "value", "A new description")
    after = session.plan_after_run()
    assert session.last_plan_mode != "reused"
    _same_as_full(session, after, session.last_plan_mode)
