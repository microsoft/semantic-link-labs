"""Adi decides, Ren runs: work an actor cannot write is handed to someone who can
(FR-30, FR-44, FR-45, FR-11)."""

import pytest

from sempy_labs.migration._purview_to_fabric import _proposals as proposals
from sempy_labs.migration._purview_to_fabric._engine import MigrationBlockedError
from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore
from tests.purview_to_fabric import fakes, happy_path
from tests.purview_to_fabric.test_ask import ADI, REN, _person
from tests.purview_to_fabric.test_incremental import _same_as_full

DESC = f"item_description|{fakes.WS_SALES}/{fakes.ITEM_LH}"


def _fabric():
    fabric = fakes.FakeFabric(admin=True)
    fabric.roles = {
        ADI: {fakes.WORKSPACE_ID: "write", fakes.WS_SALES: "read"},
        REN: {fakes.WORKSPACE_ID: "write", fakes.WS_SALES: "write"},
    }
    fabric.principals[fakes.WS_SALES] = [
        {
            "object_id": "oid-ren",
            "type": "User",
            "name": "Ren",
            "upn": REN,
            "role": "Contributor",
        },
        {
            "object_id": "oid-adi",
            "type": "User",
            "name": "Adi",
            "upn": ADI,
            "role": "Viewer",
        },
    ]
    return fabric


def _ops(session):
    return {o["op_id"]: o for o in session.plan()["operations"]}


def test_ready_work_in_a_workspace_the_actor_cannot_write_is_blocked_for_them():
    store, fabric = MemoryStateStore(), _fabric()
    adi, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
    adi.connect()
    adi.inventory()
    op = _ops(adi)[DESC]
    assert op["status"] == "blocked"
    assert op["run_blocked"] == {
        "workspace_id": fakes.WS_SALES,
        "workspace_name": "Sales EMEA",
        "role": "Viewer",
        "ready": True,
        "need": "run",
        "open": [],
    }
    assert "Needs Contributor on 'Sales EMEA'; you have Viewer" in op["blockers"][-1]
    # Not approvable by Adi, alone or as part of "every ready operation".
    with pytest.raises(MigrationBlockedError):
        adi.approve([DESC])
    assert DESC not in adi.approve()["operations"]
    # Roles unknown: nothing is blocked before running (Fabric still refuses).
    fabric.roles = None
    adi.read_cache.invalidate()
    assert _ops(adi)[DESC]["status"] == "ready"


def test_domain_level_work_never_needs_someone_with_write_in_the_workspace():
    """Demo dry run: a Viewer of the workspace ran its domain work (the admin APIs
    need Fabric administrator, not a workspace role); only item writes there wait
    for someone with write, and the bucket counts only those."""

    store, fabric = MemoryStateStore(), _fabric()
    adi, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
    adi.connect()
    adi.inventory()
    ops = adi.plan()["operations"]
    domain_level = [
        o
        for o in ops
        if o["kind"]
        in ("assign_workspace_domain", "assign_domain_role", "create_domain")
    ]
    assert any(
        o["kind"] == "assign_workspace_domain"
        and o["destination"]["workspace_id"] == fakes.WS_SALES
        for o in domain_level
    )
    assert not any(o.get("run_blocked") for o in domain_level)
    assert all(
        o["kind"] in ("apply_item_tags", "set_item_description", "set_item_label")
        for o in ops
        if o.get("run_blocked")
    )
    checks = {c["operation"]: c for c in adi.preflight()["checks"]}
    assert checks["Assign workspaces to a domain"]["requires"] == "Fabric administrator"


def test_open_work_there_can_still_be_decided_and_says_who_runs_it():
    fabric = _fabric()
    fabric.roles[ADI] = {}  # no role in either workspace
    adi, _ = fakes.make_session(
        store=MemoryStateStore(), fabric=fabric, fabric_assets=True, landing_assets=True
    )
    adi.connect()
    adi.inventory()
    open_ = [
        op
        for op in adi.plan()["operations"]
        if op.get("run_blocked") and op["status"] == "needs_decision"
    ]
    assert open_
    for op in open_:
        assert not op["run_blocked"]["ready"]
        assert any("running it needs Contributor" in w for w in op["warnings"])


def test_incremental_plans_still_equal_full_plans_with_roles():
    store, fabric = MemoryStateStore(), _fabric()
    adi, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
    adi.connect()
    adi.inventory()
    adi.plan()
    _same_as_full(adi, adi.assign([DESC], actor=REN))


def test_adi_asks_ren_to_run_ren_approves_and_runs_and_adi_sees_the_outcome():
    store, fabric = MemoryStateStore(), _fabric()
    adi, aw = _person(store, fabric, ADI, inventory=True)
    (group,) = aw.tasks["handoff"]["blocked"]
    assert group["workspace"] == "Sales EMEA" and group["role"] == "Viewer"
    assert (
        group["writers"] == ["Ren \u00b7 ren@contoso.com"] and group["request"] is None
    )
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "run_ws": fakes.WS_SALES,
            "person": "Ren (ren@contoso.com)",
            "note": "You can write to Sales EMEA.",
            "label": f"{group['count']} operations in Sales EMEA",
        }
    )
    assert aw.status["kind"] == "success" and "approve and run" in aw.status["message"]
    waiting = aw.tasks["handoff"]["blocked"][0]["request"]
    assert waiting["to"] == "Ren" and waiting["mode"] == "run"
    record = proposals.asks(adi.session.state)[0]
    assert DESC in record["ask"]["op_ids"]

    ren, rw = _person(store, fabric, REN)
    (asked,) = rw.tasks["handoff"]["for_me"]
    # Named as Microsoft Entra names the sender, not by their sign-in. The tag
    # definitions the item tags need travel with them, so Ren can run all of it.
    handed = len(record["ask"]["op_ids"])
    assert handed == group["count"] + 2
    assert asked["by"] == "Adi" and asked["total"] == handed
    assert asked["ready"] == asked["total"]
    assert rw.home["asks"]["run_for_me"] == handed
    assert rw.home["asks"]["for_me"] == 0  # no decision is asked of Ren
    # AC-11: only what was shown is approved.
    ren.handle({"action": "ask_approve", "ask_id": asked["id"], "digest": "stale"})
    assert rw.status["kind"] == "error" and not ren.session.approved_operations()
    ren.handle(
        {"action": "ask_approve", "ask_id": asked["id"], "digest": asked["digest"]}
    )
    approved = ren.session.approved_operations(current_session=True)
    assert set(approved) == set(record["ask"]["op_ids"])
    for _ in range(10):
        ren.handle({"action": "execute"})
        if not rw.execution.get("running"):
            break
    assert any(w[0] == "set_item_description" for w in fabric.writes)
    answer = rw.decide["worklist"]["asks"]["answered"][0]["answer"]
    assert answer["action"] == "ran" and answer["by"] == "Ren"
    assert answer["outcomes"]["applied"] >= 1

    fabric._actor = ADI
    adi.handle({"action": "poll_reviews"})
    seen = aw.decide["worklist"]["asks"]["answered"][0]
    assert seen["answer"]["action"] == "ran" and seen["answer"]["by"] == "Ren"
    assert aw.home["asks"]["answered"][0]["answer"]["value_label"]
    assert aw.history["asks"][0]["answer"]["action"] == "ran"
    assert not aw.tasks["handoff"]["blocked"][0]["request"]


def test_the_happy_path_handoff_runs_every_shortcut():
    ren, rw, fabric = happy_path.ren_asked_to_run()
    (asked,) = rw.tasks["handoff"]["for_me"]
    # The Sales mirror is asked too; its connection and guided setup are still open.
    assert asked["ready"] == len(happy_path.SALES_SHORTCUTS) and asked["total"] == 9
    ren.handle(
        {"action": "ask_approve", "ask_id": asked["id"], "digest": asked["digest"]}
    )
    for _ in range(10):
        ren.handle({"action": "execute"})
        if not rw.execution.get("running"):
            break
    answer = rw.decide["worklist"]["asks"]["answered"][0]["answer"]
    assert answer["value_label"] == "4 applied, 5 still open"


def test_a_run_request_needs_blocked_work():
    store, fabric = MemoryStateStore(), _fabric()
    adi, aw = _person(store, fabric, ADI, inventory=True)
    adi.handle({"action": "ask", "mode": "run", "run_ws": "no-such-ws", "person": REN})
    assert aw.status["kind"] == "error" and not proposals.asks(adi.session.state)


def test_work_blocked_by_reads_a_viewer_cannot_make_is_still_handed_over():
    # Seen in Fabric: a Viewer cannot list the lakehouse's shortcuts, so the plan
    # blocked them for that read; "needs write" leads and they can be asked.
    adi, aw, _ = happy_path.adi_cannot_write()
    plan = adi.session.plan()["operations"]
    ops = [o for o in plan if o["kind"] == "create_shortcut" and o.get("run_blocked")]
    assert len(ops) == len(happy_path.SALES_SHORTCUTS)
    for op in ops:
        assert op["status"] == "blocked" and op["run_blocked"]["ready"]
        assert op["blockers"][0].startswith("Needs Contributor on 'Sales'")
        assert any(
            w.startswith("Existing shortcuts in the lakehouse cannot be read (denied")
            for w in op["warnings"]
        )
    (group,) = aw.tasks["handoff"]["blocked"]
    assert group["ready"] == len(ops) and group["role"] == "Viewer"
    # Work blocked for another reason (an open decision) is not asked to be run.
    others = [o for o in plan if o.get("run_blocked") and o["status"] == "blocked"]
    others = [o for o in others if o["kind"] != "create_shortcut"]
    assert others and not any(o["run_blocked"]["ready"] for o in others)
    assert all(o["blockers"][0].startswith("Needs Contributor") for o in others)


@pytest.mark.parametrize("decide_connection", [True, False])
def test_explore_and_overview_distinguish_write_access_from_open_decisions(
    decide_connection,
):
    adi, aw, _ = happy_path.adi_cannot_write(decide_connection)
    page = adi._change_page({"mode": "changes", "outcome": "write"})
    counts = page["facets"]["outcome"]
    shortcuts = {
        f"shortcut|data_map:asset:{guid}" for guid in happy_path.SALES_SHORTCUTS
    }
    expected = len(happy_path.SALES_SHORTCUTS) if decide_connection else 0
    assert counts.get("write", 0) == page["rows_total"] == expected
    assert aw.home["write"] == aw.policy["counts"]["write"] == expected
    assert counts["needs"] == aw.policy["counts"]["left"]
    assert all(r["becomes"]["outcome"] == "write" for r in page["rows"])
    if decide_connection:
        assert {r["key"] for r in page["rows"]} == shortcuts
    else:
        needs = adi._change_page({"mode": "changes", "outcome": "needs"})
        assert aw.decide["worklist"]["left"] > 0
        assert shortcuts <= {r["key"] for r in needs["rows"]}


def test_a_view_only_workspace_can_be_picked_and_ranks_below_writable_ones():
    adi, aw, fabric = happy_path.adi_cannot_write()
    gid = next(
        g
        for g in adi._dest_groups()
        if g["label"] == "Sales" and g["family"] == "shortcut"
    )["gid"]
    adi.handle({"action": "dest_pick", "gid": gid, "start": True})
    rows = aw.dest_pick["workspaces"]
    sales = next(w for w in rows if w["name"] == "Sales")
    assert sales["role"] == "Viewer" and not sales["writable"]
    flags = [w["writable"] for w in rows]
    assert flags == sorted(flags, reverse=True)
    # Its lakehouses are listed: reading is enough to choose one.
    names = [i["name"] for i in aw.dest_pick["items"]["rows"]]
    assert names == ["lh_sales", "lh_sales_archive"]
    rec = aw.dest_pick["rec"]["workspace"]
    assert rec["name"] == "Sales" and rec["view_only"]


def _ask_ren_to_run(adi, aw):
    (group,) = aw.tasks["handoff"]["blocked"]
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "run_ws": group["workspace_id"],
            "person": "Ren (ren@contoso.com)",
            "note": "Please choose the connection and run them.",
            "label": f"{group['count']} operations in Sales",
        }
    )
    return group


def test_work_with_decisions_still_open_is_handed_over_with_what_is_left():
    # Seen in Fabric: the shortcuts also lacked their connection, and the mirror its
    # connection and guided setup, so nothing was offered to someone who can write.
    adi, aw, _ = happy_path.adi_leaves_decisions()
    (group,) = aw.tasks["handoff"]["blocked"]
    assert group["workspace"] == "Sales" and group["count"] == 9
    # The mirror's start has its own step done by hand (the source server's access).
    assert (group["ready"], group["decide"], group["waits"]) == (0, 6, 3)
    assert group["open"] == {"connection": 5, "guided": 2}
    needs = {
        o["kind"]: o["run_blocked"]["need"]
        for o in adi.session.plan()["operations"]
        if o.get("run_blocked")
    }
    assert needs["create_shortcut"] == "decide" and needs["start_mirror"] == "decide"


def test_a_reopened_migration_shows_the_handoff_on_run():
    adi, aw, fabric = happy_path.adi_leaves_decisions()
    again, w2, _ = happy_path.controller(
        store=adi.session.store, fabric=fabric, actor=ADI, plan=False
    )
    again.handle({"action": "plan"})
    (group,) = w2.tasks["handoff"]["blocked"]
    assert group["count"] == 9 and group["decide"] == 6


def test_ren_decides_what_is_left_and_runs_it_and_adi_sees_the_progress():
    adi, aw, fabric = happy_path.adi_leaves_decisions()
    _ask_ren_to_run(adi, aw)
    ren, rw, _ = happy_path.controller(
        store=adi.session.store, fabric=fabric, actor=REN
    )
    (asked,) = rw.tasks["handoff"]["for_me"]
    assert (asked["total"], asked["ready"], asked["decide"]) == (9, 0, 6)
    assert asked["open"] == ["connection", "guided"]
    # The decisions lead Ren's Worklist (they are assigned to him).
    worklist = rw.decide["worklist"]
    assert worklist["asks"]["mine"] >= 1 and worklist["rows"][0]["mine"]
    lake = next(
        k
        for k, c in fabric.connections.items()
        if c.get("displayName") == "contososales lake"
    )
    ren._publish_plan(
        ren.session.decide_many(
            [
                (f"shortcut|data_map:asset:{g}", "connection", lake)
                for g in happy_path.SALES_SHORTCUTS
            ]
        )
    )
    (asked,) = rw.tasks["handoff"]["for_me"]
    assert asked["ready"] == len(happy_path.SALES_SHORTCUTS)
    ren.handle(
        {"action": "ask_approve", "ask_id": asked["id"], "digest": asked["digest"]}
    )
    for _ in range(10):
        ren.handle({"action": "execute"})
        if not rw.execution.get("running"):
            break
    assert sum(1 for w in fabric.writes if w[0] == "create_shortcut") == 4

    # The run is answered with what ran; the mirror work stays open, assigned to Ren.
    answer = rw.decide["worklist"]["asks"]["answered"][0]["answer"]
    assert (
        answer["action"] == "ran" and answer["value_label"] == "4 applied, 5 still open"
    )
    fabric._actor = ADI
    adi.handle({"action": "plan"})
    (group,) = aw.tasks["handoff"]["blocked"]
    assert group["count"] == 5 and group["request"] is None
    assert aw.home["asks"]["answered"][0]["answer"]["value_label"].startswith(
        "4 applied"
    )


def _finance_lake(fabric):
    return next(
        k
        for k, c in fabric.connections.items()
        if c.get("displayName") == "contosofin finance lake"
    )


def _ren_opens(ren):
    ren.handle({"action": "home_summary"})
    ren.handle({"action": "plan"})  # what Run and Decide send on first open


def test_ren_decides_the_connection_adi_left_from_his_worklist_then_runs_it():
    # The Fabric repro: Adi (Viewer) picked Finance as View only, excluded the mirror
    # and asked Ren to decide the connection and run the shortcuts.
    ren, rw, fabric = happy_path.ren_asked_to_decide_and_run()
    _ren_opens(ren)
    (asked,) = rw.tasks["handoff"]["for_me"]
    assert (asked["total"], asked["ready"], asked["decide"]) == (2, 0, 2)
    assert asked["open"] == ["connection"] and asked["held"] is None
    # Ren can write there: for him they are plain open decisions, not handed on.
    assert not rw.tasks["handoff"]["blocked"]
    ops = [o for o in ren.session.plan()["operations"] if o["op_id"] in asked_ops(ren)]
    assert {o["status"] for o in ops} == {"needs_decision"}
    assert not any(o.get("run_blocked") for o in ops)
    # 'Decide 2' lands on that decision: assigned to Ren, first in his Worklist.
    worklist = rw.decide["worklist"]
    card = worklist["rows"][0]
    assert worklist["asks"]["mine"] >= 1 and card["mine"] and card["type"] == "group"
    assert card["decisions"][0]["aspect"] == "connection" and card["count"] == 2
    ren.handle(
        {
            "action": "bulk",
            "op": "set",
            "intent": "input",
            "aspect": "connection",
            "value": _finance_lake(fabric),
            "selection": {
                "all": {
                    "wl": True,
                    "group": card["group"],
                    "sub": card["sub"],
                    "count": card["ops"],
                    "digest": card["digest"],
                }
            },
        }
    )
    (asked,) = rw.tasks["handoff"]["for_me"]
    assert (asked["ready"], asked["decide"]) == (2, 0), rw.status
    ren.handle(
        {"action": "ask_approve", "ask_id": asked["id"], "digest": asked["digest"]}
    )
    for _ in range(10):
        ren.handle({"action": "execute"})
        if not rw.execution.get("running"):
            break
    assert sum(1 for w in fabric.writes if w[0] == "create_shortcut") == 2
    answer = rw.decide["worklist"]["asks"]["answered"][0]["answer"]
    assert answer["action"] == "ran" and answer["value_label"] == "2 applied"


def asked_ops(ctl):
    from sempy_labs.migration._purview_to_fabric._proposals import asks

    return set(asks(ctl.session.state)[0]["ask"]["op_ids"])


def _ren_decides_and_runs(ren, rw, fabric):
    ren._publish_plan(
        ren.session.decide_many(
            [
                (f"shortcut|data_map:asset:{g}", "connection", _finance_lake(fabric))
                for g in happy_path.FINANCE_SHORTCUTS
            ]
        )
    )
    (asked,) = rw.tasks["handoff"]["for_me"]
    ren.handle(
        {"action": "ask_approve", "ask_id": asked["id"], "digest": asked["digest"]}
    )
    for _ in range(10):
        ren.handle({"action": "execute"})
        if not rw.execution.get("running"):
            break
    return asked


def test_a_listing_that_fails_for_the_person_asked_does_not_hold_the_work_back():
    # Seen in Fabric: Ren (Contributor) could not list the lakehouse's shortcuts, so
    # the decided shortcuts stayed blocked. Creating needs no listing: it is created
    # with the conflict policy 'Abort', and a name conflict is reported when it runs.
    ren, rw, fabric = happy_path.ren_asked_to_decide_and_run(ren_reads_denied=True)
    fabric.fail["get_shortcut"] = [fakes.fabric_error("failed", 500)] * 20
    _ren_opens(ren)
    (asked,) = rw.tasks["handoff"]["for_me"]
    assert asked["decide"] == 2 and asked["held"] is None
    card = rw.decide["worklist"]["rows"][0]
    assert card["mine"] and card["decisions"][0]["aspect"] == "connection"
    asked = _ren_decides_and_runs(ren, rw, fabric)
    assert (asked["ready"], asked["decide"]) == (2, 0)
    created = [w for w in fabric.writes if w[0] == "create_shortcut"]
    assert len(created) == 2 and not any(w[2] for w in created)  # never overwrite
    answer = rw.decide["worklist"]["asks"]["answered"][0]["answer"]
    assert answer["value_label"] == "2 applied"


def test_a_name_conflict_found_only_at_run_time_keeps_the_existing_shortcut():
    ren, rw, fabric = happy_path.ren_asked_to_decide_and_run(ren_reads_denied=True)
    fabric.fail["get_shortcut"] = [fakes.fabric_error("failed", 500)] * 20
    fabric.fail["create_shortcut"] = [fakes.fabric_error("conflict", 409)] * 20
    _ren_opens(ren)
    _ren_decides_and_runs(ren, rw, fabric)
    tasks = [ren.session.state.get("tasks", o) for o in asked_ops(ren)]
    assert {t["status"] for t in tasks} == {"blocked"}
    assert all("could not be read before" in t["outcomes"][-1]["detail"] for t in tasks)


def test_a_run_that_cannot_lock_the_state_changes_nothing_and_can_simply_run_again():
    # Seen in Fabric: Ren's run could not lock the migration state, every operation
    # ended 'blocked' and Adi read "Ren ran 3 operations: 3 blocked".
    from sempy_labs.migration._purview_to_fabric._state import LeaseUnavailableError

    ren, rw, fabric = happy_path.ren_asked_to_decide_and_run()
    _ren_opens(ren)
    store = ren.session.store
    claim = store.claim

    def no_lock(*args, **kwargs):
        raise LeaseUnavailableError(
            "The migration state could not be locked for this operation.",
            technical="Py4JJavaError: An error occurred while calling o8609.toString",
        )

    store.claim = no_lock
    _ren_decides_and_runs(ren, rw, fabric)
    assert not [w for w in fabric.writes if w[0] == "create_shortcut"]
    assert rw.status["kind"] == "error" and "run again" in rw.status["message"]
    assert "Py4J" not in rw.status["message"]
    tasks = [ren.session.state.get("tasks", o) for o in asked_ops(ren)]
    pending = [t for t in tasks if t]
    assert pending and {t["status"] for t in pending} == {"pending"}
    last = pending[0]["outcomes"][-1]
    assert (
        "Nothing was changed in Fabric" in last["detail"]
        and "o8609" in last["technical"]
    )
    # Not answered: nothing ran. Ren runs again and it is done.
    assert not rw.decide["worklist"]["asks"]["answered"]
    (asked,) = rw.tasks["handoff"]["for_me"]
    assert asked["ready"] == 2
    store.claim = claim
    for _ in range(10):
        ren.handle({"action": "execute"})
        if not rw.execution.get("running"):
            break
    assert len([w for w in fabric.writes if w[0] == "create_shortcut"]) == 2
    answer = rw.decide["worklist"]["asks"]["answered"][0]["answer"]
    assert answer["value_label"] == "2 applied"


def _opens_saved(store, fabric, actor):
    """``actor`` opens the migration in their own kernel: the saved plan is shown."""

    from sempy_labs.migration._purview_to_fabric import _widget
    from tests.purview_to_fabric.test_ask import _stand_in

    fabric._actor = actor
    widget = _stand_in()

    def factory(form):
        return fakes.make_session(
            store=store,
            fabric=fabric,
            fabric_assets=True,
            token=fakes.FakeTokenProvider(name=actor),
        )[0]

    ctl = _widget.MigrationController(
        widget, factory, lambda: [], lambda ws: [{"id": "lh", "name": "State"}]
    )
    ctl.handle(
        {
            "action": "connect",
            "form": {"purview_account": fakes.ACCOUNT, "lakehouse_id": "lh"},
        }
    )
    ctl.handle({"action": "plan", "saved": True})
    assert "saved plan" in widget.status["message"]
    return ctl, widget


def test_the_person_handed_work_is_checked_with_their_own_role_not_the_senders():
    """Demo dry run: Adi (Viewer) handed Sales work to Ren (Contributor); Ren's
    Requests page said Ren could not write there. The saved plan was evaluated for
    Adi; whoever opens it is checked with their own, fresh role read."""

    store, fabric = MemoryStateStore(), _fabric()
    adi, aw = _person(store, fabric, ADI, inventory=True)
    (group,) = aw.tasks["handoff"]["blocked"]
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "run_ws": fakes.WS_SALES,
            "person": "Ren (ren@contoso.com)",
            "label": f"{group['count']} changes in Sales EMEA",
        }
    )
    asked = proposals.asks(adi.session.state)[0]["ask"]["op_ids"]
    ren, rw = _opens_saved(store, fabric, REN)
    (request,) = rw.tasks["handoff"]["for_me"]
    assert request["no_write"] == 0 and not request["no_write_ws"]
    rows = {r["op_id"]: r for r in ren.rows}
    assert DESC in asked and rows[DESC]["status"] == "ready"
    assert not [o for o in asked if rows[o].get("run_blocked")]
    assert not [
        b
        for o in asked
        for b in rows[o].get("blockers") or []
        if "Needs Contributor" in b
    ]
    assert not rw.tasks["handoff"]["blocked"]
    # Adi, opening the same saved plan again, is still checked as a Viewer.
    adi2, aw2 = _opens_saved(store, fabric, ADI)
    assert {r["op_id"]: r for r in adi2.rows}[DESC]["status"] == "blocked"
    assert aw2.tasks["handoff"]["blocked"][0]["role"] == "Viewer"


class _KeepsRows(MemoryStateStore):
    """Keeps the plan rows it read and returns those same objects again, as the
    lakehouse store does in a Fabric notebook (the memory store copies them)."""

    def __init__(self):
        super().__init__()
        self.kept = {}

    def load_plan_operations(self, migration_id, plan_ids, op_ids=None):
        for plan_id in plan_ids:
            if (migration_id, plan_id) not in self.kept:
                self.kept[(migration_id, plan_id)] = super().load_plan_operations(
                    migration_id, [plan_id]
                )
        wanted = None if op_ids is None else set(op_ids)
        return [
            r
            for plan_id in plan_ids
            for r in self.kept[(migration_id, plan_id)]
            if wanted is None or r["op_id"] in wanted
        ]


def test_opening_a_handed_off_plan_as_the_receiver_never_alters_its_saved_rows():
    """Demo dry run: Adi handed work off, ran what he could and checked readiness;
    Ren's first open then failed with "Plan revision N cannot be read back exactly".
    Ren's permission check is an overlay: the saved rows and their hashes are kept."""

    from sempy_labs.migration._purview_to_fabric import _plan_storage as plan_storage

    store, fabric = _KeepsRows(), _fabric()
    adi, aw = _person(store, fabric, ADI, inventory=True)
    (group,) = aw.tasks["handoff"]["blocked"]
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "run_ws": fakes.WS_SALES,
            "person": "Ren (ren@contoso.com)",
            "label": f"{group['count']} changes in Sales EMEA",
        }
    )
    adi.handle({"action": "approve", "ready_digest": aw.plan["ready_digest"]})
    for _ in range(10):
        adi.handle({"action": "execute"})
        if not aw.execution.get("running"):
            break
    adi.handle({"action": "readiness"})

    ren, rw = _opens_saved(store, fabric, REN)
    assert rw.status["kind"] != "error"
    (request,) = rw.tasks["handoff"]["for_me"]
    assert request["no_write"] == 0
    session = ren.session
    latest = session.latest_plan()
    chain = session._chain(latest)
    rows = session._plan_rows(chain)
    assert all(plan_storage.op_hash(r["operation"]) == r["op_hash"] for r in rows)
    session._saved_ops = None
    assert len(session.saved_operations(plan=latest)) == latest["operation_count"]
    # Opening it again (Run, after a refresh) reads the same revision: no rebuild.
    ren.handle({"action": "plan", "saved": True})
    assert "saved plan" in rw.status["message"]
    assert session.latest_plan()["plan_id"] == latest["plan_id"]


def test_a_plan_saved_before_permission_marks_is_still_checked_again():
    from sempy_labs.migration._purview_to_fabric._engine import (
        legacy_actor_marks,
        undo_actor_marks,
    )

    needs = "Needs Contributor on 'Sales EMEA'; you have Viewer. Ask someone who can to run it."
    ops = [
        {
            "op_id": "a",
            "title": "Create shortcut",
            "status": "blocked",
            "blockers": [needs],
            "warnings": [],
        },
        {
            "op_id": "b",
            "title": "Start replication",
            "status": "blocked",
            "depends_on": ["a"],
            "blockers": ["Waiting for its prerequisite 'Create shortcut' (blocked)."],
            "warnings": [],
        },
        {
            "op_id": "c",
            "title": "Tag it",
            "status": "blocked",
            "depends_on": ["x"],
            "blockers": ["Waiting for its prerequisite 'Other' (blocked)."],
            "warnings": [
                "You can decide it, but running it needs Contributor on 'Sales EMEA' (you have Viewer)."
            ],
        },
    ]
    legacy_actor_marks(ops)
    undo_actor_marks(ops)
    assert [(o["status"], o["blockers"], o["warnings"]) for o in ops] == [
        ("ready", [], []),
        ("ready", [], []),
        # Waiting for something the check did not block: kept.
        ("blocked", ["Waiting for its prerequisite 'Other' (blocked)."], []),
    ]


def test_people_are_named_where_their_work_is_shown_not_by_their_sign_in():
    """Demo dry run: Results, History and the request card showed
    pv2fab-demo-presenter@... (and "Pv2Fab-demo-presenter" as an owner). Each person's own
    session records the name their token carries; others show that name."""

    store, fabric = MemoryStateStore(), _fabric()
    fabric.display_names = {ADI: "Adi Rao", REN: "Ren Tanaka"}
    # Microsoft Graph names people by object ID and sign-in, as in a notebook (the
    # owner's session need not have re-read the receiver's own connect event).
    entra = {"oid-ren": REN, "oid-adi": ADI}
    fabric.resolve_directory_names = lambda ids: {
        i: {"name": fabric.display_names[entra[i]], "upn": entra[i], "type": "User"}
        for i in ids
        if i in entra
    }
    fabric.resolve_user_names = lambda upns: {
        u: {"name": fabric.display_names.get(u)} for u in upns
    }
    adi, aw = _person(store, fabric, ADI, inventory=True)
    (group,) = aw.tasks["handoff"]["blocked"]
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "run_ws": fakes.WS_SALES,
            "person": "Ren (ren@contoso.com)",
            "label": f"{group['count']} changes in Sales EMEA",
        }
    )
    ren, rw = _person(store, fabric, REN)
    (asked,) = rw.tasks["handoff"]["for_me"]
    ren.handle(
        {"action": "ask_approve", "ask_id": asked["id"], "digest": asked["digest"]}
    )
    for _ in range(10):
        ren.handle({"action": "execute"})
        if not rw.execution.get("running"):
            break

    fabric._actor = ADI
    adi.handle({"action": "plan"})
    adi.handle({"action": "view", "view": "outcomes"})
    ran = [r for r in aw.view_outcomes["rows"] if r.get("outcome") == "applied"]
    assert ran and {r["outcome_actor"] for r in ran} == {"Ren Tanaka"}
    adi._publish_history()
    who = {r["actor"] for r in adi._lists["activity"]}
    assert {"Adi Rao", "Ren Tanaka"} <= who and not [w for w in who if "@" in w]
    # Verify > Report: who generated each past closeout.
    adi.handle({"action": "closeout"})
    assert [r["by"] for r in aw.closeout["reports"]] == ["Adi Rao"]
    assert aw.closeout["generated_by"] == "Adi Rao"
    # A sign-in nobody recorded a name for is left as it is.
    assert adi._person_label("someone@contoso.com") == "someone@contoso.com"


def test_who_can_write_survives_an_unnamed_person_and_a_failed_read(monkeypatch):
    store, fabric = MemoryStateStore(), _fabric()
    adi, aw = _person(store, fabric, ADI, inventory=True)
    adi._writers_cache = {}

    def unnamed(rows):
        raise RuntimeError("Microsoft Graph is not available")

    monkeypatch.setattr(adi.session, "entra_named", unnamed)
    assert adi._writers(fakes.WS_SALES) == ["Ren \u00b7 ren@contoso.com"]
    adi._writers_cache = {}
    real = fabric.list_workspace_principals
    monkeypatch.setattr(
        fabric,
        "list_workspace_principals",
        lambda ws: (_ for _ in ()).throw(RuntimeError("throttled")),
    )
    assert adi._writers(fakes.WS_SALES) is None
    monkeypatch.setattr(fabric, "list_workspace_principals", real)
    monkeypatch.setattr(type(adi), "_WRITERS_RETRY_SECONDS", 0.0)
    assert adi._writers(fakes.WS_SALES) == ["Ren \u00b7 ren@contoso.com"]


def test_a_review_poll_keeps_what_an_open_hand_off_form_suggests():
    # Seen as a stuck "loading" hand-off form: a review poll republished the hand-off
    # state while the form waited for its suggestion, dropping it.
    adi, aw, _ = happy_path.adi_cannot_write()
    op = next(o for o in adi.session.plan()["operations"] if o.get("run_blocked"))
    key = '{"op_id": "x"}'
    adi.handle({"action": "handoff_suggest", "key": key, "op_id": op["op_id"]})
    suggest = aw.tasks["handoff"]["suggest"]
    assert suggest["key"] == key and suggest["groups"]
    adi._review_token = object()
    adi.handle({"action": "poll_reviews"})
    assert aw.tasks["handoff"]["suggest"] == suggest


def test_a_handoff_to_someone_who_can_write_reaches_them_outside_the_people_list():
    """Seen live: Ren could write to the destination but had no role on the
    migration workspace. Picking him from "can write" stored only his label, so the
    request never reached him and nobody could run the work."""

    store, fabric = MemoryStateStore(), _fabric()
    fabric.principals[fakes.WORKSPACE_ID] = [
        p for p in fabric.principals[fakes.WORKSPACE_ID] if p["upn"] != REN
    ]
    adi, aw = _person(store, fabric, ADI, inventory=True)
    (group,) = aw.tasks["handoff"]["blocked"]
    (writer,) = group["writers"]
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "run_ws": fakes.WS_SALES,
            "person": writer,
            "label": f"{group['count']} operations in Sales EMEA",
        }
    )
    assert aw.status["kind"] == "success"
    record = proposals.asks(adi.session.state)[0]
    assert record["ask"]["assignee"]["principal"]["object_id"] == "oid-ren"

    ren, rw = _person(store, fabric, REN)
    (asked,) = rw.tasks["handoff"]["for_me"]
    assert asked["ready"] == asked["total"] > 0
    assert len(rw.home["asks"]["inbox"]) == 1


def test_a_request_stored_with_a_picked_label_only_still_reaches_that_person():
    """The live lab record: the label "Name · upn" without an identity. It is matched
    by the address in it, so the stranded work reaches the person."""

    store, fabric = MemoryStateStore(), _fabric()
    adi, aw = _person(store, fabric, ADI, inventory=True)
    (group,) = aw.tasks["handoff"]["blocked"]
    label = "P2F Ren (migration operator) \u00b7 ren@contoso.com"
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "run_ws": fakes.WS_SALES,
            "person": label,
            "label": "Sales EMEA",
        }
    )
    record = proposals.asks(adi.session.state)[0]
    assert record["ask"]["assignee"] == {"actor": label, "principal": None}

    ren, rw = _person(store, fabric, REN)
    (asked,) = rw.tasks["handoff"]["for_me"]
    assert asked["ready"] == asked["total"] > 0


def test_a_handoff_to_a_name_nobody_signs_in_with_is_refused():
    store, fabric = MemoryStateStore(), _fabric()
    adi, aw = _person(store, fabric, ADI, inventory=True)
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "run_ws": fakes.WS_SALES,
            "person": "Ren Tanaka",
            "label": "Sales EMEA",
        }
    )
    assert aw.status["kind"] == "error"
    assert "could not be matched to a person" in aw.status["message"]
    assert proposals.asks(adi.session.state) == []
    assert aw.tasks["handoff"]["blocked"][0]["request"] is None
    with pytest.raises(ValueError, match="could not be matched"):
        proposals.ask_person(
            adi.session, "worklist|x", {"actor": "Ren Tanaka"}, mode="decide"
        )


@pytest.mark.parametrize(
    "actor, matches",
    [
        ("ren@contoso.com", True),
        ("Ren Tanaka \u00b7 REN@contoso.com", True),
        ("Ren Tanaka (ren@contoso.com)", True),
        ("Ren Tanaka", False),
        ("Adi \u00b7 adi@contoso.com", False),
    ],
)
def test_requests_are_matched_by_identity_or_address_never_by_a_name_alone(
    actor, matches
):
    from sempy_labs.migration._purview_to_fabric._delegation import (
        assignment_matches,
    )

    ren = {"tenant_id": "t", "object_id": "oid-ren", "name": "ren@contoso.com"}
    assert assignment_matches({"actor": actor, "principal": None}, ren) is matches
    guest = {"object_id": "g", "name": "ren_contoso.com#EXT#@fabrikam.onmicrosoft.com"}
    # A B2B guest signs in as ren_contoso.com#EXT#@...: the same person.
    assert assignment_matches({"actor": actor, "principal": None}, guest) is matches


def test_the_owner_sees_a_handed_off_run_on_the_next_review_poll():
    """Live round 4: after Ren ran the changes handed to him, Adi's Run counts, Results
    and Requests kept the earlier outcome ("blocked", "0 of 1 run") until Refresh plan.
    """

    store, fabric = MemoryStateStore(), _fabric()
    adi, aw = _person(store, fabric, ADI, inventory=True)
    (group,) = aw.tasks["handoff"]["blocked"]
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "run_ws": fakes.WS_SALES,
            "person": "Ren (ren@contoso.com)",
            "label": f"{group['count']} operations in Sales EMEA",
        }
    )
    handed = proposals.asks(adi.session.state)[0]["ask"]["op_ids"]
    applied = aw.plan["stats"]["applied"]

    ren, rw = _person(store, fabric, REN)
    (asked,) = rw.tasks["handoff"]["for_me"]
    ren.handle(
        {"action": "ask_approve", "ask_id": asked["id"], "digest": asked["digest"]}
    )
    for _ in range(10):
        ren.handle({"action": "execute"})
        if not rw.execution.get("running"):
            break
    ran = [
        o
        for o in handed
        if (ren.session.state.get("tasks", o) or {}).get("status") == "applied"
    ]
    assert ran

    fabric._actor = ADI
    adi.handle({"action": "poll_reviews"})
    assert aw.plan["stats"]["applied"] == applied + len(ran)
    rows = {r["op_id"]: r for r in adi.rows}
    assert all(rows[o]["outcome"] == "applied" for o in ran if o in rows)
    assert (
        not aw.tasks["handoff"]["blocked"]
        or not aw.tasks["handoff"]["blocked"][0]["request"]
    )


def _hand_to_the_writer(store, fabric):
    adi, aw = _person(store, fabric, ADI, inventory=True)
    (group,) = aw.tasks["handoff"]["blocked"]
    (writer,) = group["writers"]
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "run_ws": fakes.WS_SALES,
            "person": writer,
            "label": f"{group['count']} operations in Sales EMEA",
        }
    )
    return aw.status


def test_the_handoff_message_uses_the_role_on_the_migration_workspace():
    """Live round 4: Ren, a Contributor on the migration workspace and picked from the
    destination's writers, was said to "have the Contributor role … can read it but not
    save the decision"."""

    status = _hand_to_the_writer(MemoryStateStore(), _fabric())
    assert status["kind"] == "success" and "not save" not in status["message"]

    fabric = _fabric()
    fabric.principals[fakes.WORKSPACE_ID] = [
        p for p in fabric.principals[fakes.WORKSPACE_ID] if p["upn"] != REN
    ]
    status = _hand_to_the_writer(MemoryStateStore(), fabric)
    assert "No role on the migration workspace is recorded" in status["message"]
    assert "Contributor role" not in status["message"]


def test_managed_identities_are_not_offered_as_people():
    """Live round 4: the handoff offered the SQL server's managed identity (a
    Contributor so it can replicate) as someone to hand the work to."""

    store, fabric = MemoryStateStore(), _fabric()
    identity = {
        "object_id": "oid-sql-mi",
        "type": "ServicePrincipal",
        "name": "contoso-sql",
        "upn": None,
        "role": "Contributor",
    }
    for ws in (fakes.WS_SALES, fakes.WORKSPACE_ID):
        fabric.principals.setdefault(ws, []).append(dict(identity))
    adi, aw = _person(store, fabric, ADI, inventory=True)
    (group,) = aw.tasks["handoff"]["blocked"]
    assert not [w for w in group["writers"] if "contoso-sql" in w]
    assert "oid-sql-mi" not in {p["object_id"] for p in adi._people()["people"]}


def test_a_request_whose_changes_all_ran_reads_ran_not_waiting(monkeypatch):
    """Live round 4: between polls, Requests showed "1 of 1 run" next to "Waiting".
    The label comes from the same task states as the counts."""

    store, fabric = MemoryStateStore(), _fabric()
    adi, aw = _person(store, fabric, ADI, inventory=True)
    (group,) = aw.tasks["handoff"]["blocked"]
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "run_ws": fakes.WS_SALES,
            "person": "Ren (ren@contoso.com)",
            "label": f"{group['count']} operations in Sales EMEA",
        }
    )
    (mine,) = adi._handoff()["by_me"]
    assert mine["status"] == "waiting" and mine["applied"] < mine["total"]

    state = adi.session.state
    get = state.get

    def applied(table, key, *args, **kwargs):
        if table == "tasks":
            return {"status": "applied"}
        return get(table, key, *args, **kwargs)

    # Ren's run is in the tasks; the request record is not resolved yet.
    monkeypatch.setattr(state, "get", applied)
    (mine,) = adi._handoff()["by_me"]
    assert mine["open"] and mine["applied"] == mine["total"]
    assert mine["status"] == "ran" and mine["waiting"] == 0
