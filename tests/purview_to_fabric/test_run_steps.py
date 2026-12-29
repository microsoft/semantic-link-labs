"""Run as four steps (UX v3): waves, the pre-run check, manual task and result filters."""

from tests.purview_to_fabric import happy_path


def _run_everything(c, w):
    c.handle(
        {
            "action": "approve",
            "ready_digest": w.plan["ready_digest"],
            "count": w.plan["stats"]["ready"],
        }
    )
    assert w.plan["stats"]["approved"] > 0
    c.handle({"action": "execute"})


def test_waves_follow_dependency_order_and_count_what_ran():
    c, w, _ = happy_path.controller()
    assert w.plan["stats"]["waves"] == []
    c.handle(
        {
            "action": "approve",
            "ready_digest": w.plan["ready_digest"],
            "count": w.plan["stats"]["ready"],
        }
    )
    waves = w.plan["stats"]["waves"]
    keys = [x["key"] for x in waves]
    assert keys == sorted(
        keys, key=["structure", "landing", "metadata", "access"].index
    )
    assert sum(x["approved"] for x in waves) == w.plan["stats"]["approved"]
    c.handle({"action": "execute"})
    waves = w.plan["stats"]["waves"]
    assert sum(x["applied"] for x in waves) == w.plan["stats"]["applied"] > 0
    assert not any(x["approved"] for x in waves)


def test_pre_run_check_counts_changes_waiting_for_a_connection():
    c, w, _ = happy_path.controller()
    waiting = [
        r
        for r in c.rows
        if r["status"] == "needs_decision"
        and any("connection" in b.lower() for b in r["blockers"])
    ]
    assert waiting and w.plan["stats"]["needs_connection"] == len(waiting)


def test_manual_tasks_filter_to_do_done_and_mine():
    c, w, _ = happy_path.controller()
    c.handle({"action": "view", "view": "manual", "show": ""})
    every = w.view_manual
    assert every["todo"] + every["done"] == every["total"] > 0
    c.handle({"action": "view", "view": "manual", "show": "mine"})
    assert w.view_manual["total"] == every["mine"]
    assert all(r.get("assigned_to_me") for r in w.view_manual["rows"])
    c.handle({"action": "view", "view": "manual", "show": "done"})
    assert w.view_manual["total"] == every["done"]


def test_results_show_landing_and_filter_created_but_not_ready():
    c, w, _ = happy_path.controller()
    c.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    _run_everything(c, w)
    c.handle({"action": "view", "view": "outcomes", "query": ""})
    rows = w.view_outcomes["rows"]
    landed = [r for r in rows if r["kind"] in ("create_shortcut", "create_mirror")]
    assert landed and all(r["landing"] == "unchecked" for r in landed)
    assert all(
        r["landing"] is None
        for r in rows
        if r["kind"] not in ("create_shortcut", "create_mirror")
    )
    # One landing reported not ready: only it is created but not ready.
    w.landing = {"rows": [{"title": landed[0]["title"], "state": "replicating"}]}
    c.handle({"action": "view", "view": "outcomes", "landing": "not_ready"})
    assert [r["op_id"] for r in w.view_outcomes["rows"]] == [landed[0]["op_id"]]
    assert w.view_outcomes["not_ready"] == 1


def test_mirrors_deferred_by_an_accepted_suggestion_are_no_manual_tasks():
    # Live round 3: an agent's "Defer unreachable mirrors", accepted by the owner,
    # still left those mirrors (and their start) in Run's manual tasks and Verify.
    from sempy_labs.migration._purview_to_fabric._agent import PurviewToFabricSession

    c, w, _ = happy_path.controller()
    c.handle({"action": "view", "view": "manual", "show": ""})
    before = {r["op_id"] for r in w.view_manual["rows"]}
    mirror = next(op for op in before if op.startswith("mirror|azuresqldatabase|"))
    agent = PurviewToFabricSession(c.session, agent="GitHub Copilot")
    agent.propose(
        [{"intent": "review", "op_id": mirror, "value": {"status": "deferred"}}],
        rationale="The source is not reachable yet.",
    )
    c.handle({"action": "poll_reviews"})
    row = w.view_suggestions["rows"][0]
    c.handle(
        {
            "action": "suggestion_accept",
            "items": [f"{row['proposal_id']}|{row['change_id']}"],
        }
    )
    c.handle({"action": "view", "view": "manual", "show": ""})
    after = {r["op_id"] for r in w.view_manual["rows"]}
    start = mirror.replace("mirror|", "mirror_start|", 1)
    assert start in before
    assert after == before - {mirror, start}
    assert w.view_manual["todo"] + w.view_manual["done"] == len(after)
