"""Hand off (UX v3): proactive hand offs, the receiver's run mode, and every state
transition of a hand off: create, run, send back, decline, withdraw, reassign and
close (FR-44, AC-44.12, AC-45.7, AC-46.6, AC-13.4)."""

from concurrent.futures import Future
import time

import pytest

from sempy_labs.migration._purview_to_fabric import _proposals as proposals
from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore
from tests.purview_to_fabric import fakes
from tests.purview_to_fabric.happy_path import ren_asked_to_run, ren_cold_start
from tests.purview_to_fabric.test_ask import ADI, REN, _person
from tests.purview_to_fabric.test_handoff import _fabric

KAI = "kai@contoso.com"


def _setup():
    store, fabric = MemoryStateStore(), _fabric()
    fabric.roles[KAI] = {fakes.WORKSPACE_ID: "write", fakes.WS_SALES: "write"}
    adi, aw = _person(store, fabric, ADI, inventory=True)
    return store, fabric, adi, aw


def _hand_ready(adi, aw, person=REN, **extra):
    ready = [r["op_id"] for r in adi.rows if r["status"] == "ready"]
    assert ready
    adi.handle(
        dict(
            {
                "action": "ask",
                "mode": "run",
                "person": person,
                "selection": {"op_ids": ready},
                "note": "Please run these.",
                "due": "2026-12-31",
                "decide": "them",
            },
            **extra,
        )
    )
    assert aw.status["kind"] == "success", aw.status
    return ready


def _record(ctl):
    return next(
        c
        for c in proposals.asks(ctl.session.state)
        if (c.get("ask") or {}).get("mode") == "run"
    )


def test_a_proactive_hand_off_leaves_the_senders_approval_list():
    store, fabric, adi, aw = _setup()
    before = aw.plan["stats"]["ready"]
    ready = _hand_ready(adi, aw)
    assert aw.plan["stats"]["ready"] == before - len(ready)
    assert all(r.get("handed") == "Ren" for r in adi.rows if r["op_id"] in ready)
    record = _record(adi)
    assert record["ask"]["due"] == "2026-12-31" and record["ask"]["decide"] == "them"
    hf = aw.tasks["handoff"]
    (mine,) = hf["by_me"]
    assert mine["open"] and mine["to"] == "Ren" and mine["waiting"] == len(ready)
    assert hf["waiting"] == len(ready) and hf["waiting_people"] == ["Ren"]
    assert hf["is_owner"] and not hf["run_mode"]
    # Approving everything ready no longer includes them.
    adi.handle({"action": "approve", "ready_digest": aw.plan["ready_digest"]})
    assert not set(ready) & set(adi.session.approved_operations())


def test_the_receiver_gets_run_mode_and_a_request_with_its_changes():
    store, fabric, adi, aw = _setup()
    ready = _hand_ready(adi, aw)
    ren, rw = _person(store, fabric, REN)
    hf = rw.tasks["handoff"]
    assert hf["run_mode"] and not hf["is_owner"] and hf["owner"] == ADI
    (asked,) = hf["for_me"]
    assert asked["total"] == len(ready) and asked["ready"] == len(ready)
    assert asked["due"] == "2026-12-31" and asked["decide_by"] == "them"
    assert {c["op"] for c in asked["changes"]} == set(ready)
    assert sum(n for _, n in asked["kinds"]) == len(ready)
    # Not handed for Ren: they are in his approval list.
    assert not any(r.get("handed") for r in ren.rows)
    ren.handle(
        {"action": "ask_approve", "ask_id": asked["id"], "digest": asked["digest"]}
    )
    for _ in range(10):
        ren.handle({"action": "execute"})
        if not rw.execution.get("running"):
            break
    # Closed when nothing is left: the results flow back to Adi.
    assert not rw.tasks["handoff"]["for_me"]
    fabric._actor = ADI
    adi.handle({"action": "plan"})
    (mine,) = aw.tasks["handoff"]["by_me"]
    assert not mine["open"] and mine["answer"]["action"] == "ran"
    assert mine["applied"] == len(ready) and aw.tasks["handoff"]["waiting"] == 0


def test_receiver_approves_and_runs_only_ready_changes_without_replanning(monkeypatch):
    ren, rw, _ = ren_asked_to_run(decide="me")
    (asked,) = rw.tasks["handoff"]["for_me"]
    assert asked["decide_by"] == "me" and asked["decide"] > 0
    ready = {c["op"] for c in asked["changes"] if c["status"] == "ready"}
    assert len(ready) == asked["ready"] and 0 < len(ready) < asked["total"]

    def no_rebuild(*args, **kwargs):
        pytest.fail("Approving the reviewed request must not rebuild the plan or views")

    with monkeypatch.context() as patch:
        patch.setattr(ren.session, "plan", no_rebuild)
        patch.setattr(ren, "_publish_plan", no_rebuild)
        ren.handle(
            {
                "action": "ask_approve",
                "ask_id": asked["id"],
                "digest": asked["digest"],
                "seq": 1,
            }
        )
    assert rw.done["ok"] and not rw.busy
    assert rw.tasks["handoff"]["for_me"][0]["approved"] == len(ready)
    assert set(ren.session.execute()["applied"]) == ready


@pytest.mark.parametrize(
    "change,label,reason",
    [
        ({"included": False}, "Excluded", "not included"),
        ({"status": "noop"}, "No change", "nothing to run"),
        ({"review": {"status": "deferred"}}, "Later", "deferred"),
        ({"handed": "Kai"}, "Handed off", "assigned to Kai"),
    ],
)
def test_receiver_counts_and_explains_each_ineligible_change(change, label, reason):
    store, fabric, adi, aw = _setup()
    chosen = [r["op_id"] for r in adi.rows if r["status"] == "ready"][:3]
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "person": REN,
            "selection": {"op_ids": chosen},
        }
    )
    assert aw.status["kind"] == "success"
    ren, rw = _person(store, fabric, REN)
    row = next(r for r in ren.rows if r["op_id"] == chosen[2])
    row.update(change)
    ren._publish_handoff()
    (request,) = rw.tasks["handoff"]["for_me"]
    assert request["total"] == 3 and request["ready"] == 2
    by_id = {c["op"]: c for c in request["changes"]}
    assert sum(c["ready"] for c in by_id.values()) == request["ready"]
    assert by_id[chosen[2]]["readiness_label"] == label
    assert reason in by_id[chosen[2]]["why"]
    ren.handle(
        {"action": "ask_approve", "ask_id": request["id"], "digest": request["digest"]}
    )
    assert rw.status["kind"] == "success"
    assert set(ren.session.approved_operations()) == set(chosen[:2])


def test_receiver_does_not_count_an_ineligible_approval_as_ready():
    ren, rw, _ = ren_asked_to_run()
    (request,) = rw.tasks["handoff"]["for_me"]
    row = next(r for r in ren.rows if r["op_id"] == request["changes"][0]["op"])
    row.update(status="noop", approval="approved")
    ren._publish_handoff()
    (request,) = rw.tasks["handoff"]["for_me"]
    assert request["approved"] == sum(
        c["ready"] and c["approval"] == "approved" for c in request["changes"]
    )


def test_slow_receiver_approval_releases_busy_state_with_an_error(monkeypatch):
    ren, rw, _ = ren_asked_to_run(decide="me")
    (asked,) = rw.tasks["handoff"]["for_me"]
    monkeypatch.setattr(ren, "time_limits", {"ask_approve": 0.05})

    def wait_for_storage(*args, **kwargs):
        time.sleep(0.25)
        pytest.fail("The approval should have been interrupted")

    monkeypatch.setattr(ren.session, "approve", wait_for_storage)
    ren.handle(
        {
            "action": "ask_approve",
            "ask_id": asked["id"],
            "digest": asked["digest"],
            "seq": 1,
        }
    )
    assert not rw.busy and not rw.done["ok"]
    assert "Approval did not finish in time" in rw.status["message"]


def test_receiver_startup_reports_a_saved_plan_read_failure_and_can_retry(monkeypatch):
    ren, rw, _ = ren_cold_start()
    before = ren.session.latest_plan()["plan_id"]
    ren.handle({"action": "home_summary", "seq": 1})
    assert rw.tasks["handoff"]["run_mode"] and rw.tasks["handoff"]["loading"]

    def failed_read(**kwargs):
        raise OSError("State storage is unavailable.")

    with monkeypatch.context() as patch:
        patch.setattr(ren.session, "saved_plan", failed_read)
        ren.handle({"action": "plan", "saved": True, "seq": 2})

    handoff = rw.tasks["handoff"]
    assert not rw.done["ok"] and not handoff["loading"]
    assert "State storage is unavailable" in handoff["error"]
    assert handoff["for_me"] and not rw.plan.get("plan_id")
    assert ren.session.latest_plan()["plan_id"] == before

    ren.handle({"action": "plan", "saved": True, "seq": 3})
    assert rw.done["ok"] and rw.plan["plan_id"] == before
    assert rw.tasks["handoff"]["for_me"][0]["changes"]


@pytest.mark.parametrize("slow", [False, True])
def test_owner_overview_after_receiver_applies_a_handoff(monkeypatch, slow):
    store, fabric, adi, aw = _setup()
    ready = _hand_ready(adi, aw)
    ren, rw = _person(store, fabric, REN)
    (asked,) = rw.tasks["handoff"]["for_me"]
    ren.handle(
        {"action": "ask_approve", "ask_id": asked["id"], "digest": asked["digest"]}
    )
    (applied,) = ren.session.execute(max_ops=1)["applied"]
    returned = [op_id for op_id in ready if op_id != applied]
    assert returned
    ren.handle(
        {
            "action": "handoff_send_back",
            "ask_id": asked["id"],
            "note": "The remaining changes need review.",
            "op_ids": returned,
        }
    )
    assert rw.status["kind"] == "success"
    owner, widget = _person(store, fabric, ADI, plan=False)
    read = owner.session.saved_plan

    def history():
        pytest.fail("Overview startup must not wait for History")

    def saved_plan(**kwargs):
        assert widget.busy
        assert widget.home["saved_overview"]["changes"] > 0
        assert "Checking the saved plan" in widget.status["message"]
        if slow:
            time.sleep(0.25)
        return read(**kwargs)

    monkeypatch.setattr(owner.session, "saved_plan", saved_plan)
    owner._history_due = True
    monkeypatch.setattr(owner, "_publish_history_views", history)
    owner.time_limits = {"home_summary": 0.1 if slow else 2}
    started = time.monotonic()
    owner.handle({"action": "home_summary", "seq": 1})
    assert time.monotonic() - started < 2
    assert not widget.busy and not widget.home.get("loading")
    assert not widget.tasks.get("handoff", {}).get("run_mode")
    if slow:
        assert not widget.done["ok"]
        assert "did not finish" in widget.home["startup_error"]
        assert widget.home["saved_overview"]["revision"]
    else:
        assert widget.done["ok"]
        assert widget.home.get("queues") or widget.home["saved_overview"]["revision"]
        assert widget.home["asks"]["for_me"] == 1
        assert not widget.home.get("startup_error")


def test_owner_overview_is_stopped_by_its_default_time_limit_when_a_read_hangs(
    monkeypatch,
):
    """Demo: after Ren's run, Adi's Overview stayed on 'Reading your migration
    summary...' with no progress. Home has a time limit of its own (no instance
    override here) and a stuck background read cannot outlast it."""

    from sempy_labs.migration._purview_to_fabric import _widget

    store, fabric, adi, aw = _setup()
    _hand_ready(adi, aw)
    owner, widget = _person(store, fabric, ADI, plan=False)
    assert owner.time_limits == {}
    default = owner._time_limit("home_summary")
    assert default is not None and default <= 60
    # The same default path, shortened so the test is quick.
    monkeypatch.setitem(_widget.ACTION_TIME_LIMITS, "home_summary", 0.5)
    owner.session.state.defer("comments", Future())  # never answers
    started = time.monotonic()
    owner.handle({"action": "home_summary", "seq": 1})
    assert time.monotonic() - started < 5
    assert not widget.done["ok"] and not widget.busy
    assert not widget.home.get("loading")
    assert "did not finish" in widget.home["startup_error"]
    assert widget.home["saved_overview"]["revision"]


def test_receiver_startup_reports_failed_deferred_requests_read():
    ren, rw, _ = ren_cold_start()
    comments = Future()
    comments.set_exception(PermissionError("Cannot read saved requests."))
    ren.session.state.defer("comments", comments)

    ren.handle({"action": "home_summary", "seq": 1})

    assert not rw.done["ok"]
    assert "Cannot read saved requests" in rw.home["asks"]["error"]
    assert rw.home["startup_error"] == rw.home["asks"]["error"]


def test_the_owner_never_gets_run_mode_unless_asked_for_it():
    store, fabric, adi, aw = _setup()
    assert not aw.tasks["handoff"]["run_mode"]
    aw.form = {"view_mode": "requests"}
    adi.handle({"action": "plan"})
    hf = aw.tasks["handoff"]
    assert hf["run_mode"] and hf["forced"]


def test_older_state_without_an_owner_uses_the_creator():
    store, fabric, adi, aw = _setup()
    state = adi.session.state
    migration = dict(state.migration)
    migration.pop("owner")
    assert proposals.migration_owner(type(state)()) == {"actor": None}
    state.put("migration", migration)
    assert proposals.migration_owner(state) == {"actor": ADI}
    assert proposals.is_owner(state, {"name": ADI})
    assert not proposals.is_owner(state, {"name": REN, "object_id": "oid-ren"})


def test_send_back_returns_the_named_changes_to_the_sender():
    store, fabric, adi, aw = _setup()
    ready = _hand_ready(adi, aw)
    ren, rw = _person(store, fabric, REN)
    (asked,) = rw.tasks["handoff"]["for_me"]
    ren.handle(
        {
            "action": "handoff_send_back",
            "ask_id": asked["id"],
            "note": "The first one needs another connection.",
            "op_ids": ready[:1],
        }
    )
    assert rw.status["kind"] == "success" and "Sent 1 change(s) back" in (
        rw.status["message"]
    )
    closed = adi.session.state.get("comments", asked["id"])
    state = ren.session.state
    closed = state.get("comments", asked["id"])
    assert closed["resolution"]["action"] == "sent_back"
    assert closed["resolution"]["note"] == "The first one needs another connection."
    back = next(
        c for c in proposals.asks(state) if (c.get("ask") or {}).get("returned")
    )
    assert back["ask"]["mode"] == "decide" and back["ask"]["op_ids"] == ready[:1]
    assert back["ask"]["returned"]["action"] == "sent_back"
    assert not rw.tasks["handoff"]["for_me"]
    fabric._actor = ADI
    adi.handle({"action": "plan"})
    assert aw.home["asks"]["for_me"] == 1
    assert not any(r.get("handed") for r in adi.rows)
    (inbox,) = aw.home["asks"]["inbox"]
    assert "sent back" in inbox["label"]


def test_decline_needs_a_reason_and_returns_everything():
    store, fabric, adi, aw = _setup()
    ready = _hand_ready(adi, aw)
    ren, rw = _person(store, fabric, REN)
    (asked,) = rw.tasks["handoff"]["for_me"]
    ren.handle({"action": "handoff_decline", "ask_id": asked["id"], "note": " "})
    assert rw.status["kind"] == "error"
    with pytest.raises(ValueError):
        proposals.return_ask(ren.session, asked["id"], "declined", "")
    ren.handle(
        {"action": "handoff_decline", "ask_id": asked["id"], "note": "On leave."}
    )
    assert rw.status["kind"] == "success"
    back = next(
        c
        for c in proposals.asks(ren.session.state)
        if (c.get("ask") or {}).get("returned")
    )
    assert set(back["ask"]["op_ids"]) == set(ready)
    assert back["ask"]["returned"]["action"] == "declined"
    assert back["text"] == "On leave."


def test_withdraw_brings_the_changes_back_to_the_senders_approval_list():
    store, fabric, adi, aw = _setup()
    before = aw.plan["stats"]["ready"]
    _hand_ready(adi, aw)
    adi.handle({"action": "ask_withdraw", "ask_id": _record(adi)["comment_id"]})
    assert aw.plan["stats"]["ready"] == before
    assert not any(r.get("handed") for r in adi.rows)
    assert aw.tasks["handoff"]["waiting"] == 0


def test_reassign_gives_the_hand_off_to_someone_else():
    store, fabric, adi, aw = _setup()
    _hand_ready(adi, aw)
    record = _record(adi)
    adi.handle(
        {"action": "ask_reassign", "ask_id": record["comment_id"], "person": KAI}
    )
    assert aw.status["kind"] == "success", aw.status
    record = adi.session.state.get("comments", record["comment_id"])
    assert record["ask"]["assignee"]["actor"] == KAI
    assert REN in record["ask"]["reassigned"][0]["from"]
    assert {r.get("handed") for r in adi.rows if r.get("handed")} == {KAI}
    ren, rw = _person(store, fabric, REN)
    assert not rw.tasks["handoff"]["for_me"] and not rw.tasks["handoff"]["run_mode"]
    kai, kw = _person(store, fabric, KAI)
    assert len(kw.tasks["handoff"]["for_me"]) == 1
    # A closed request cannot be reassigned.
    adi.handle({"action": "ask_withdraw", "ask_id": record["comment_id"]})
    with pytest.raises(ValueError):
        proposals.reassign_ask(adi.session, record["comment_id"], {"actor": REN})


def test_a_hand_off_of_nothing_left_is_refused():
    store, fabric, adi, aw = _setup()
    ready = _hand_ready(adi, aw)
    # Already handed: nothing more to hand off.
    adi.handle(
        {"action": "ask", "mode": "run", "person": KAI, "selection": {"op_ids": ready}}
    )
    assert aw.status["kind"] == "error"
    assert len([c for c in proposals.asks(adi.session.state)]) == 1


def test_suggestions_and_bulk_hand_off_each_workspace_to_its_writer():
    store, fabric, adi, aw = _setup()
    adi.handle({"action": "handoff_suggest", "run_ws": fakes.WS_SALES, "key": "k"})
    sug = aw.tasks["handoff"]["suggest"]
    assert sug["key"] == "k" and sug["total"] >= 1
    (group,) = sug["groups"]
    assert group["workspace"] == "Sales EMEA"
    assert group["suggested"] == "Ren \u00b7 ren@contoso.com" and group["writers_known"]
    adi.handle({"action": "handoff_bulk", "run_ws": fakes.WS_SALES})
    assert aw.status["kind"] == "success", aw.status
    record = _record(adi)
    assert record["ask"]["assignee"]["actor"].startswith("Ren")
    assert record["subject"].endswith(f"|run.{fakes.WS_SALES}")
    assert aw.tasks["handoff"]["blocked"][0]["request"]["to"] == "Ren"


def test_hand_off_names_a_workspace_fabric_does_not_name_for_this_person():
    """Audit final8: Fabric names no workspace Adi cannot read, yet the dialog, Run and
    the request (Requests, the receiver's page) name it as Explore does, never by ID."""

    from tests.purview_to_fabric import happy_path

    adi, aw, fabric = happy_path.adi_leaves_decisions()
    sales = next(w["id"] for w in fabric.list_workspaces() if w["name"] == "Sales")
    fabric.workspace_name = lambda workspace_id: None
    adi._scope_names.clear()
    adi.handle({"action": "plan"})
    (blocked,) = [
        g for g in aw.tasks["handoff"]["blocked"] if g["workspace_id"] == sales
    ]
    assert blocked["workspace"] == "Sales"
    adi.handle({"action": "handoff_suggest", "run_ws": sales, "key": "k"})
    (group,) = aw.tasks["handoff"]["suggest"]["groups"]
    assert group["workspace"] == "Sales" and group["open"]
    adi.handle({"action": "handoff_bulk", "run_ws": sales, "decide": "me"})
    assert aw.status["kind"] == "success", aw.status
    record = _record(adi)
    assert "Sales" in record["ask"]["label"] and sales not in record["ask"]["label"]
    assert record["ask"]["decide"] == "me"


def test_the_agent_api_hands_off_sends_back_and_declines():
    store, fabric, adi, aw = _setup()
    from sempy_labs.migration._purview_to_fabric._agent import PurviewToFabricSession

    ready = [r["op_id"] for r in adi.rows if r["status"] == "ready"]
    api = PurviewToFabricSession(adi.session)
    view = api.handoff(ready, REN, note="Over to you", due="2026-12-01", decide="me")
    assert view["ask"]["mode"] == "run" and view["ask"]["op_ids"] == ready
    assert view["ask"]["due"] == "2026-12-01" and view["ask"]["decide"] == "me"
    again = api.reassign(view["comment_id"], KAI)
    assert again["ask"]["assignee"]["actor"] == KAI
    back = api.send_back(view["comment_id"], "Not mine", ready[:1])
    assert back["ask"]["returned"]["action"] == "sent_back"
    assert back["ask"]["op_ids"] == ready[:1]
    second = api.handoff(ready, REN)
    declined = api.decline(second["comment_id"], "No time")
    assert declined["ask"]["returned"]["action"] == "declined"


def test_the_agent_api_lists_explore_nodes_with_handed_off_counts():
    store, fabric, adi, aw = _setup()
    from sempy_labs.migration._purview_to_fabric._agent import PurviewToFabricSession

    ready = [r["op_id"] for r in adi.rows if r["status"] == "ready"]
    api = PurviewToFabricSession(adi.session)
    api.handoff(ready, REN)
    for lens in ("source", "destination", "concept"):
        rows = api.query("explore", {"lens": lens}, limit=1000)["rows"]
        assert sum(r["changes"] for r in rows) == len(adi.rows)
        assert sum(r["handed"] for r in rows) == len(ready)
    with pytest.raises(ValueError):
        api.query("explore", {"lens": "nope"})


def test_the_receiver_sees_the_sender_by_name_before_any_lookup(monkeypatch):
    """Demo: Ren's request read '7 changes from pv2fab-demo-presenter@...'. The sender's
    own session recorded the name its notebook token carries; the receiver's first
    view uses it, without asking Microsoft Graph."""

    monkeypatch.setattr(
        fakes.FakeFabric,
        "display_names",
        {"adi@contoso.com": "Adi Rao", "ren@contoso.com": "Ren Tanaka"},
        raising=False,
    )
    ren, rw, fabric = ren_cold_start()

    def no_lookup(*args, **kwargs):
        raise AssertionError("the first view must not wait on Microsoft Graph")

    monkeypatch.setattr(fabric, "resolve_user_names", no_lookup, raising=False)
    monkeypatch.setattr(fabric, "resolve_directory_names", no_lookup, raising=False)
    ren.handle({"action": "home_summary", "seq": 1})
    (asked,) = rw.tasks["handoff"]["for_me"]
    assert asked["by"] == "Adi Rao" and "@" not in asked["by"]


def test_a_notebook_token_without_upn_still_records_the_person_name():
    from sempy_labs.migration._purview_to_fabric._auth import identity_from_claims

    user = identity_from_claims(
        {"name": "Adi Rao", "unique_name": "adi@contoso.com", "oid": "1"}
    )
    app = identity_from_claims({"app_displayname": "pv2fab-sp", "appid": "abc"})
    assert user["display_name"] == "Adi Rao" and app["display_name"] is None


def test_receiver_resolves_unrecorded_sender_with_notebook_identity(monkeypatch):
    ren, rw, fabric = ren_cold_start()
    looked_up = []

    def notebook_name(upn):
        looked_up.append(upn)
        return "Adi Rao"

    monkeypatch.setattr(fabric, "notebook_user_name", notebook_name)
    ren.handle({"action": "home_summary", "seq": 1})
    assert not looked_up
    ren.handle({"action": "plan", "saved": True, "seq": 2})
    assert looked_up == ["adi@contoso.com"]
    assert rw.tasks["handoff"]["for_me"][0]["by"] == "Adi Rao"


def test_receiver_who_can_write_runs_what_the_viewer_owner_handed_off():
    """Demo: Adi (Viewer on Sales EMEA) handed Ren (Contributor) the shortcuts there.
    Ren's approval and run use Ren's own permissions, never the marks saved for Adi:
    everything handed is approved and applied, nothing ends blocked or still open."""

    from tests.purview_to_fabric.test_handoff import _KeepsRows, _opens_saved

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
    assert aw.status["kind"] == "success", aw.status

    ren, rw = _opens_saved(store, fabric, REN)
    (asked,) = rw.tasks["handoff"]["for_me"]
    assert asked["no_write"] == 0
    assert asked["ready"] == asked["total"], asked["changes"]
    ren.handle(
        {"action": "ask_approve", "ask_id": asked["id"], "digest": asked["digest"]}
    )
    assert rw.status["kind"] != "error", rw.status
    assert rw.tasks["handoff"]["for_me"][0]["approved"] == asked["total"]
    handed = {c["op"] for c in asked["changes"]}
    applied, blocked = set(), set()
    for _ in range(10):
        ren.handle({"action": "execute"})
        summary = rw.execution.get("summary") or {}
        applied |= set(summary.get("applied") or [])
        blocked |= set(summary.get("blocked") or [])
        if not rw.execution.get("running"):
            break
    assert not blocked & handed, blocked
    tasks = {t["task_id"]: t for t in ren.session.state.records("tasks")}
    assert all((tasks.get(op) or {}).get("status") == "applied" for op in handed), {
        op: (tasks.get(op) or {}).get("status") for op in handed
    }


def test_receiver_runs_a_scoped_shortcut_handoff_and_later_stays_with_the_owner():
    """Demo: Adi (Viewer on Sales) picked shortcuts in Explore and handed them to Ren
    (Contributor); one of them is kept for later. Only the runnable ones are handed
    off (the dialog and the status say so), and Ren approves and applies them all."""

    from tests.purview_to_fabric.happy_path import SALES_SHORTCUTS, adi_cannot_write
    from tests.purview_to_fabric.happy_path import controller

    adi, aw, fabric = adi_cannot_write()
    shortcuts = [f"shortcut|data_map:asset:{g}" for g in SALES_SHORTCUTS]
    later = shortcuts[0]
    adi._publish_plan(
        adi.session.decide_many([(later, "review", {"status": "deferred"})])
    )
    picked = shortcuts[:4]
    adi.handoff_suggest({"key": "k", "selection": {"op_ids": picked}})
    suggest = aw.tasks["handoff"]["suggest"]
    assert suggest["total"] == 3 and suggest["kept"] == 1
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "person": "Ren (ren@contoso.com)",
            "selection": {"op_ids": picked},
        }
    )
    assert aw.status["kind"] == "success", aw.status
    assert "1 kept for later or skipped was not handed off" in aw.status["message"]

    ren, rw, _ = controller(
        store=adi.session.store, fabric=fabric, actor="ren@contoso.com"
    )
    (asked,) = rw.tasks["handoff"]["for_me"]
    handed = {c["op"] for c in asked["changes"]}
    assert later not in handed and set(shortcuts[1:4]) <= handed
    assert asked["ready"] == asked["total"], asked["changes"]
    assert all(c["readiness_label"] == "Ready" for c in asked["changes"])
    ren.handle(
        {"action": "ask_approve", "ask_id": asked["id"], "digest": asked["digest"]}
    )
    assert rw.tasks["handoff"]["for_me"][0]["approved"] == asked["total"]
    for _ in range(10):
        ren.handle({"action": "execute"})
        if not rw.execution.get("running"):
            break
    assert rw.execution["run"]["applied"] == len(handed), rw.execution
    assert rw.execution["run"]["blocked"] == 0


def test_receiver_can_see_and_send_back_blocked_finished_shortcuts():
    from tests.purview_to_fabric.happy_path import (
        SALES_SHORTCUTS,
        adi_cannot_write,
        controller,
    )

    adi, aw, fabric = adi_cannot_write()
    picked = [f"shortcut|data_map:asset:{g}" for g in SALES_SHORTCUTS[:3]]
    adi._publish_plan(
        adi.session.decide_many([(picked[0], "review", {"status": "deferred"})])
    )
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "person": "Ren (ren@contoso.com)",
            "selection": {"op_ids": picked},
            "label": "3 selected changes",
        }
    )
    assert aw.status["kind"] == "success", aw.status
    ren, rw, _ = controller(store=adi.session.store, fabric=fabric, actor=REN)
    (asked,) = rw.tasks["handoff"]["for_me"]
    ren.handle(
        {"action": "ask_approve", "ask_id": asked["id"], "digest": asked["digest"]}
    )
    # Fabric reports a name conflict at write time, after approval and preflight.
    fabric.fail["create_shortcut"] = [
        fakes.fabric_error("conflict", 409) for _ in range(2)
    ]
    for _ in range(10):
        ren.handle({"action": "execute"})
        if not rw.execution.get("running"):
            break
    (finished,) = rw.tasks["handoff"]["done_for_me"]
    assert finished["total"] == 2 and finished["results"] == {"blocked": 2}
    assert len(finished["blocked_changes"]) == 2 and finished["can_send_back"]
    assert all(
        "already exists; it is kept, not overwritten" in r["reason"]
        for r in finished["blocked_changes"]
    )

    back_action = {"action": "handoff_send_back", "ask_id": asked["id"]}
    fabric._actor = ADI
    adi.handle(back_action)
    assert aw.status["kind"] == "error"
    fabric._actor = REN
    ren.handle(back_action)
    assert rw.status["kind"] == "success", rw.status
    (finished,) = rw.tasks["handoff"]["done_for_me"]
    assert finished["returned"] and not finished["can_send_back"]
    assert finished["answer"]["action"] == "ran"
    ren.handle(back_action)
    assert rw.status["kind"] == "error"
    (returned,) = [
        c for c in proposals.asks(ren.session.state) if c["ask"].get("returned")
    ]
    assert set(returned["ask"]["op_ids"]) == set(picked[1:])
    assert returned["ask"]["label"].endswith("sent back 2 blocked changes")


def test_receiver_who_cannot_use_the_senders_connection_sees_why_before_and_after():
    """Demo on bfb31a6d: Ren (Contributor) opened Adi's saved plan; 2 handed shortcuts
    read "Ready", were approved, then ended "2 blocked" with no reason, under a card
    saying "3 selected changes". Fabric connections are per person: Ren could not
    use Adi's. The receiver's view checks the connection for Ren, and a run that
    blocks on it says so instead of "changed since approval"."""

    from tests.purview_to_fabric.happy_path import (
        SALES_SHORTCUTS,
        adi_cannot_write,
        controller,
    )

    adi, aw, fabric = adi_cannot_write()
    picked = [f"shortcut|data_map:asset:{g}" for g in SALES_SHORTCUTS[:3]]
    adi._publish_plan(
        adi.session.decide_many([(picked[0], "review", {"status": "deferred"})])
    )
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "person": "Ren (ren@contoso.com)",
            "selection": {"op_ids": picked},
            "label": "3 selected changes",
        }
    )
    assert aw.status["kind"] == "success", aw.status
    (connection,) = {
        i["value"]
        for op in adi.session.plan()["operations"]
        if op["op_id"] in picked
        for i in op["inputs"]
        if i["aspect"] == "connection"
    }

    def opens():
        ren, rw, _ = controller(
            store=adi.session.store, fabric=fabric, actor=REN, plan=False
        )
        ren.handle({"action": "plan", "saved": True})
        (asked,) = rw.tasks["handoff"]["for_me"]
        return ren, rw, asked

    # Before approval: the rows say Ren cannot use the connection; nothing is ready.
    fabric.connection_denied = {connection}
    _, _, asked = opens()
    assert asked["total"] == 2 and asked["label"] == "2 selected changes"
    assert asked["ready"] == 0
    assert all(
        "Connection 'contososales lake' cannot be used by your identity" in c["why"]
        for c in asked["changes"]
    ), asked["changes"]

    # Shared, approved, then refused again before the run: the run says why.
    fabric.connection_denied = set()
    ren, rw, asked = opens()
    assert asked["ready"] == 2, asked["changes"]
    ren.handle(
        {"action": "ask_approve", "ask_id": asked["id"], "digest": asked["digest"]}
    )
    assert rw.status["kind"] == "success", rw.status
    fabric.connection_denied = {connection}
    for _ in range(10):
        ren.handle({"action": "execute"})
        if not rw.execution.get("running"):
            break
    (finished,) = rw.tasks["handoff"]["done_for_me"]
    assert finished["total"] == 2 and finished["results"] == {"blocked": 2}
    assert finished["can_send_back"]
    assert all(
        r["reason"].startswith("Connection ")
        and "cannot be used by your identity" in r["reason"]
        for r in finished["blocked_changes"]
    ), finished["blocked_changes"]


def test_receiver_runs_handed_shortcuts_that_already_exist_where_the_owner_cannot_look():
    """Demo on 50cd2821: Adi (Viewer) handed Ren 2 Ready shortcuts; Ren approved and
    ran them: "2 blocked · Changed since approval". An earlier take had created them:
    Adi cannot list the lakehouse's shortcuts, so his saved plan creates them; Ren's
    run sees them and reuses them. The approved end state is there: nothing blocks."""

    from tests.purview_to_fabric.happy_path import SALES_SHORTCUTS, adi_cannot_write
    from tests.purview_to_fabric.happy_path import controller
    from tests.purview_to_fabric.test_handoff import _KeepsRows

    store = _KeepsRows()
    adi, aw, fabric = adi_cannot_write()
    adi.session.store.__class__ = type(store)
    picked = [f"shortcut|data_map:asset:{g}" for g in SALES_SHORTCUTS[:2]]
    ops = {o["op_id"]: o for o in adi.session.plan()["operations"]}
    for op_id in picked:
        d = ops[op_id]["destination"]
        fabric.create_shortcut(
            d["workspace_id"], d["lakehouse_id"], d["path"], d["name"], d["target"]
        )

    def owner_cannot_list(read):
        def wrapped(*args, **kwargs):
            if fabric._actor in (None, ADI):
                raise fakes.fabric_error("denied", 403)
            return read(*args, **kwargs)

        return wrapped

    fabric.list_shortcuts = owner_cannot_list(fabric.list_shortcuts)
    fabric.get_shortcut = owner_cannot_list(fabric.get_shortcut)
    # The owner's migration is saved in a lakehouse-like store, then handed off.
    adi.session.store.kept = {}
    adi.session.refresh_fabric_reads()
    adi.handle({"action": "plan"})
    assert {
        o["kind"] for o in adi.session.plan()["operations"] if o["op_id"] in picked
    } == {"create_shortcut"}
    content = {
        o["op_id"]: o["fingerprint"]
        for o in adi.session.plan()["operations"]
        if o["op_id"] in picked
    }
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "person": "Ren (ren@contoso.com)",
            "selection": {"op_ids": picked},
            "label": "2 selected changes",
        }
    )
    assert aw.status["kind"] == "success", aw.status
    # The handoff assigns them to Ren; what they do, their fingerprint, is the same.
    handed = {o["op_id"]: o for o in adi.session.plan()["operations"]}
    assert all(handed[o]["assignment"] for o in picked)
    assert {o: handed[o]["fingerprint"] for o in picked} == content

    ren, rw, _ = controller(
        store=adi.session.store, fabric=fabric, actor=REN, plan=False
    )
    ren.handle({"action": "plan", "saved": True})
    (asked,) = rw.tasks["handoff"]["for_me"]
    assert asked["ready"] == asked["total"] == 2, asked["changes"]
    ren.handle(
        {"action": "ask_approve", "ask_id": asked["id"], "digest": asked["digest"]}
    )
    assert rw.status["kind"] == "success", rw.status
    for _ in range(10):
        ren.handle({"action": "execute"})
        if not rw.execution.get("running"):
            break
    assert rw.execution["run"]["blocked"] == 0, rw.execution
    tasks = {t["task_id"]: t for t in ren.session.state.records("tasks")}
    assert all(tasks[o]["status"] == "applied" for o in picked), {
        o: tasks[o]["outcomes"][-1] for o in picked
    }


def test_receiver_runs_file_folder_shortcuts_read_in_another_order(monkeypatch):
    """Demo on e17acee2: Ren's run of Adi's handed CSV-folder shortcuts ended
    "Changed since approval (source)". A folder's source is its files' versions,
    listed in the order the inventory was read: the lakehouse store returned them in
    another order to Ren than Adi had. The order never changes what is approved."""

    from sempy_labs.migration._purview_to_fabric import _landing
    from tests.purview_to_fabric.happy_path import SALES_SHORTCUTS, adi_cannot_write
    from tests.purview_to_fabric.happy_path import controller
    from tests.purview_to_fabric.test_handoff import _KeepsRows

    owner = next(
        cls
        for cls in vars(_landing).values()
        if isinstance(cls, type) and "_new_op" in vars(cls)
    )
    new_op = owner._new_op
    fabric_box = {}

    def folder_of_two(self, op_id, kind, title, **fields):
        if kind == "create_shortcut" and fields.get("source_hashes"):
            files = sorted(fields["source_hashes"] + ["f" * 64])
            # Adi's session read the folder's files in one order, Ren's in another.
            reverse = getattr(fabric_box.get("fabric"), "_actor", None) in (None, ADI)
            fields["source_hashes"] = sorted(files, reverse=reverse)
        return new_op(self, op_id, kind, title, **fields)

    monkeypatch.setattr(owner, "_new_op", folder_of_two)
    store = _KeepsRows()
    adi, aw, fabric = adi_cannot_write()
    fabric_box["fabric"] = fabric
    adi.session.store.__class__ = type(store)
    adi.session.store.kept = {}
    picked = [f"shortcut|data_map:asset:{g}" for g in SALES_SHORTCUTS[:2]]
    adi.session.refresh_fabric_reads()
    adi.handle({"action": "plan"})
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "person": "Ren (ren@contoso.com)",
            "selection": {"op_ids": picked},
            "label": "2 selected changes",
        }
    )
    assert aw.status["kind"] == "success", aw.status

    ren, rw, _ = controller(
        store=adi.session.store, fabric=fabric, actor=REN, plan=False
    )
    ren.handle({"action": "plan", "saved": True})
    (asked,) = rw.tasks["handoff"]["for_me"]
    assert asked["ready"] == asked["total"] == 2, asked["changes"]
    ren.handle(
        {"action": "ask_approve", "ask_id": asked["id"], "digest": asked["digest"]}
    )
    assert rw.status["kind"] == "success", rw.status
    for _ in range(10):
        ren.handle({"action": "execute"})
        if not rw.execution.get("running"):
            break
    tasks = {t["task_id"]: t for t in ren.session.state.records("tasks")}
    assert all(tasks[o]["status"] == "applied" for o in picked), {
        o: tasks[o]["outcomes"][-1]["detail"] for o in picked
    }


def test_receiver_take_with_one_unusable_connection_explains_what_was_not_run(
    monkeypatch,
):
    """Demo on e17acee2: Ren's run of Adi's 2 handed folder shortcuts ended "1 blocked
    · 1 still open". invoices was blocked by its files read in another order (fixed
    above); campaigns reads through 'Contoso ADLS marketing', which Ren cannot use: it
    showed Blocked, Approve covered 1, so it never ran and stayed open, with no
    reason on the Finished card. Now invoices applies and the card says why
    campaigns was not run."""

    from sempy_labs.migration._purview_to_fabric import _landing
    from tests.purview_to_fabric.happy_path import SALES_SHORTCUTS, adi_cannot_write
    from tests.purview_to_fabric.happy_path import controller
    from tests.purview_to_fabric.test_handoff import _KeepsRows

    owner = next(
        cls
        for cls in vars(_landing).values()
        if isinstance(cls, type) and "_new_op" in vars(cls)
    )
    new_op = owner._new_op
    fabric_box = {}

    def folder_of_two(self, op_id, kind, title, **fields):
        if kind == "create_shortcut" and fields.get("source_hashes"):
            files = sorted(fields["source_hashes"] + ["f" * 64])
            reverse = getattr(fabric_box.get("fabric"), "_actor", None) in (None, ADI)
            fields["source_hashes"] = sorted(files, reverse=reverse)
        return new_op(self, op_id, kind, title, **fields)

    monkeypatch.setattr(owner, "_new_op", folder_of_two)
    adi, aw, fabric = adi_cannot_write()
    fabric_box["fabric"] = fabric
    adi.session.store.__class__ = _KeepsRows
    adi.session.store.kept = {}
    invoices, campaigns = [f"shortcut|data_map:asset:{g}" for g in SALES_SHORTCUTS[:2]]
    lake = next(c for c in fabric.connections.values())
    marketing = dict(lake, id="conn-marketing", displayName="Contoso ADLS marketing")
    fabric.connections["conn-marketing"] = marketing
    adi._publish_plan(
        adi.session.decide_many([(campaigns, "connection", "conn-marketing")])
    )
    adi.session.refresh_fabric_reads()
    adi.handle({"action": "plan"})
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "person": "Ren (ren@contoso.com)",
            "selection": {"op_ids": [invoices, campaigns]},
            "label": "2 selected changes",
        }
    )
    assert aw.status["kind"] == "success", aw.status
    # Ren is a User on the lake connection, not on the marketing one.
    fabric.connection_denied = {"conn-marketing"}

    ren, rw, _ = controller(
        store=adi.session.store, fabric=fabric, actor=REN, plan=False
    )
    ren.handle({"action": "plan", "saved": True})
    (asked,) = rw.tasks["handoff"]["for_me"]
    assert asked["total"] == 2 and asked["ready"] == 1, asked["changes"]
    ren.handle(
        {"action": "ask_approve", "ask_id": asked["id"], "digest": asked["digest"]}
    )
    assert rw.status["kind"] == "success", rw.status
    for _ in range(10):
        ren.handle({"action": "execute"})
        if not rw.execution.get("running"):
            break
    (finished,) = rw.tasks["handoff"]["done_for_me"]
    assert finished["results"] == {"applied": 1, "still open": 1}, finished
    (not_run,) = finished["open_changes"]
    assert "cannot be used by your identity" in not_run["reason"], not_run


def test_handed_changes_show_who_has_them_and_have_their_own_filter():
    """Final demo takes: Adi's Explore rows did not visibly say who the changes were
    handed to. Rows carry the name, and the Outcome filter has "Handed off"."""

    from tests.purview_to_fabric.happy_path import SALES_SHORTCUTS, adi_cannot_write

    adi, aw, fabric = adi_cannot_write()
    # Ren's Entra name is his full name, as in the demo tenant.
    for people in fabric.principals.values():
        for p in people:
            if p.get("upn") == REN:
                p["name"] = "Ren Tanaka"
    adi._people_cache = None
    picked = [f"shortcut|data_map:asset:{g}" for g in SALES_SHORTCUTS[:2]]
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "person": "Ren Tanaka (ren@contoso.com)",
            "selection": {"op_ids": picked},
            "label": "2 selected changes",
        }
    )
    assert aw.status["kind"] == "success", aw.status
    for mode in ("changes", "objects"):
        adi.handle({"action": "objects", "mode": mode, "outcome": "", "offset": 0})
        assert aw.objects["facets"]["handed"] == {"count": 2}, mode
        adi.handle({"action": "objects", "outcome": "handed", "offset": 0})
        rows = aw.objects["rows"]
        assert aw.objects["rows_total"] == 2, (mode, rows)
        assert all(r.get("handed") == "Ren Tanaka" for r in rows), rows


def test_owner_opening_after_the_receivers_run_sees_their_own_view():
    """v11 demo on d1667f7c: after Ren ran 2 handed changes, a fresh Adi session
    showed "1 decision to make · 81% decided · 3 applied" (Plan had shown 0 open and
    Run 6 applied, Ren applied 2 more). Ren's run had saved the plan it re-planned
    with Ren's reads (Ren cannot read Fabric domains or list Adi's connections) as
    the latest revision; Adi's session showed it. The owner plans from their own
    reads: what is open and applied agrees with what they saw, plus Ren's run."""

    from tests.purview_to_fabric.happy_path import SALES_SHORTCUTS, adi_cannot_write
    from tests.purview_to_fabric.happy_path import controller

    adi, aw, fabric = adi_cannot_write()
    for name in ("list_domains", "list_connections"):
        read = getattr(fabric, name)

        def refused(*args, _read=read, **kwargs):
            if fabric._actor == REN:
                raise fakes.fabric_error("denied", 403)
            return _read(*args, **kwargs)

        setattr(fabric, name, refused)
    adi.session.approve([r["op_id"] for r in adi.rows if r.get("status") == "ready"])
    for _ in range(10):
        adi.handle({"action": "execute"})
        if not aw.execution.get("running"):
            break
    adi.handle({"action": "plan"})
    before = {k: v for k, v in aw.home["queues"].items() if v}
    picked = [f"shortcut|data_map:asset:{g}" for g in SALES_SHORTCUTS[:2]]
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "person": "Ren (ren@contoso.com)",
            "selection": {"op_ids": picked},
            "label": "2 selected changes",
        }
    )
    assert aw.status["kind"] == "success", aw.status

    ren, rw, _ = controller(
        store=adi.session.store, fabric=fabric, actor=REN, plan=False
    )
    ren.handle({"action": "plan", "saved": True})
    (asked,) = rw.tasks["handoff"]["for_me"]
    ren.handle(
        {"action": "ask_approve", "ask_id": asked["id"], "digest": asked["digest"]}
    )
    for _ in range(10):
        ren.handle({"action": "execute"})
        if not rw.execution.get("running"):
            break
    assert rw.execution["run"]["applied"] == 2, rw.execution

    adi2, aw2, _ = controller(
        store=adi.session.store, fabric=fabric, actor=ADI, plan=False
    )
    adi2.handle({"action": "plan", "saved": True})
    applied = sum(
        1 for t in adi2.session.state.records("tasks") if t.get("status") == "applied"
    )
    assert aw2.home["applied"] == applied, (aw2.home["applied"], applied)
    after = {k: v for k, v in aw2.home["queues"].items() if v}
    # Only Ren's 2 changes moved (to done); nothing reopened.
    assert after.get("needs", 0) <= before.get("needs", 0), (before, after)
    assert after.get("done", 0) == before.get("done", 0) + 2, (before, after)
    assert adi2.session.latest_plan()["created_by"] == ADI


def test_receiver_row_explains_a_prerequisite_outside_the_request():
    """A handed change whose prerequisite is neither applied nor in the request is
    not counted as ready (it would end blocked, "not run"): its row says why."""

    ren, rw, _ = ren_asked_to_run()
    (asked,) = rw.tasks["handoff"]["for_me"]
    rows = [r for r in ren.rows if r["op_id"] in {c["op"] for c in asked["changes"]}]
    target = next(r for r in rows if r["status"] == "ready")
    outside = next(r for r in ren.rows if r["op_id"] not in {x["op_id"] for x in rows})
    target["depends_on"] = list(target.get("depends_on") or []) + [outside["op_id"]]
    outside["status"], outside["outcome"] = "ready", None
    ren._publish_handoff()
    (asked,) = rw.tasks["handoff"]["for_me"]
    change = next(c for c in asked["changes"] if c["op"] == target["op_id"])
    assert not change["ready"] and change["readiness_label"] == "Waiting"
    assert outside["title"] in change["why"]
    assert asked["ready"] == sum(c["ready"] for c in asked["changes"])


def test_an_undone_shortcut_run_again_keeps_its_own_decisions_and_handoff_counts():
    """Live round 3: a shortcut landing in a lakehouse the plan creates was applied,
    undone and planned again (gen2); its connection was then decided on gen2 and it
    was handed to Ren. Ren saw "Waiting for Adi to decide 1" for a decided change,
    and once gen2 had a task of its own its decisions were read from the base
    operation instead: a different connection, so a phantom new generation."""

    from sempy_labs.migration._purview_to_fabric import _destinations as dest
    from sempy_labs.migration._purview_to_fabric._queues import open_decisions

    store, fabric, adi, aw = _setup()
    base = "shortcut|data_map:asset:g-lake"
    gen2 = f"gen2|{base}"

    def decide(ctl, subject, aspect, value):
        ctl.handle(
            {"action": "decide", "subject": subject, "aspect": aspect, "value": value}
        )

    def row(ctl, op_id):
        return next(r for r in ctl.rows if r["op_id"] == op_id)

    def run(ctl, widget):
        ctl.handle({"action": "execute"})
        while widget.execution.get("running"):
            ctl.handle({"action": "execute_continue"})

    decide(
        adi,
        dest.subject(row(adi, base)["destination_group"]),
        dest.ASPECT,
        {
            "workspace": {"id": fakes.WORKSPACE_ID, "name": "Migration"},
            "lakehouse": {"new": {"name": "lh_lake"}},
        },
    )
    decide(adi, base, "connection", fakes.CONN_ADLS)
    assert row(adi, base)["status"] == "ready"
    adi.handle({"action": "approve", "ready_digest": aw.plan["ready_digest"]})
    run(adi, aw)
    adi.handle({"action": "undo_plan", "task_ids": [base]})
    for op in adi._lists["undo"]:
        decide(adi, op["op_id"], "attest", True)
    adi.handle({"action": "undo_approve"})
    adi.handle({"action": "undo_execute"})
    adi.handle({"action": "plan"})
    decide(adi, gen2, "connection", fakes.CONN_SQL)
    sent = row(adi, gen2)
    assert sent["status"] == "ready" and sent["decision_source"] == "you"
    # Its lakehouse was created by the first run: named as existing, nothing to decide.
    assert sent["destination_label"] == "Files/landing in lakehouse 'lh_lake'"
    assert open_decisions(sent) == []
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "person": REN,
            "selection": {"op_ids": [gen2]},
            "decide": "me",
        }
    )
    ren, rw = _person(store, fabric, REN)
    (asked,) = rw.tasks["handoff"]["for_me"]
    assert (asked["ready"], asked["decide"], asked["open"]) == (1, 0, [])
    ren.handle({"action": "approve", "ready_digest": rw.plan["ready_digest"]})
    run(ren, rw)
    assert ren.session.state.get("tasks", gen2)["status"] == "applied"
    ren.handle({"action": "plan"})
    again = [r for r in ren.rows if r["op_id"].endswith(base)]
    assert [r["op_id"] for r in again] == [gen2]
    connection = next(i for i in again[0]["inputs"] if i["aspect"] == "connection")
    assert connection["value"] == fakes.CONN_SQL


def test_a_new_request_does_not_count_an_earlier_requests_blocked_run():
    """Live round 4: a change handed off again showed "Results 1 blocked" on the new
    request before anything ran, carried over from the earlier request's attempt."""

    from tests.purview_to_fabric.happy_path import (
        SALES_SHORTCUTS,
        adi_cannot_write,
        controller,
    )

    adi, aw, fabric = adi_cannot_write()
    picked = [f"shortcut|data_map:asset:{SALES_SHORTCUTS[0]}"]

    def hand_off():
        adi.handle(
            {
                "action": "ask",
                "mode": "run",
                "person": "Ren (ren@contoso.com)",
                "selection": {"op_ids": picked},
                "label": "1 selected change",
            }
        )
        assert aw.status["kind"] == "success", aw.status

    hand_off()
    ren, rw, _ = controller(store=adi.session.store, fabric=fabric, actor=REN)
    (asked,) = rw.tasks["handoff"]["for_me"]
    ren.handle(
        {"action": "ask_approve", "ask_id": asked["id"], "digest": asked["digest"]}
    )
    fabric.fail["create_shortcut"] = [fakes.fabric_error("conflict", 409)]
    for _ in range(10):
        ren.handle({"action": "execute"})
        if not rw.execution.get("running"):
            break
    (finished,) = rw.tasks["handoff"]["done_for_me"]
    assert finished["results"] == {"blocked": 1}
    fabric.fail.pop("create_shortcut", None)
    ren.handle({"action": "handoff_send_back", "ask_id": asked["id"]})
    assert rw.status["kind"] == "success", rw.status

    adi, aw, _ = controller(store=adi.session.store, fabric=fabric, actor=ADI)
    hand_off()
    ren, rw, _ = controller(store=adi.session.store, fabric=fabric, actor=REN)
    (again,) = rw.tasks["handoff"]["for_me"]
    assert again["id"] != asked["id"]
    assert again["results"] == {}, again["results"]
    assert not any(c["blocked"] for c in again["changes"]), again["changes"]
