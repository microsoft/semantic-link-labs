"""Large-estate triage in the tool: work queues, groups, hiding, bulk changes, details."""

import copy
import json

from sempy_labs.migration._purview_to_fabric import _widget
from tests.purview_to_fabric import fakes
from tests.purview_to_fabric.test_widget import _stand_in


def _controller():
    widget = _stand_in()
    fabric = fakes.FakeFabric()
    session, _ = fakes.make_session(fabric=fabric, fabric_assets=True)
    controller = _widget.MigrationController(
        widget, lambda form: session, lambda: [], lambda ws: []
    )
    controller.handle(
        {
            "action": "connect",
            "form": {"purview_account": fakes.ACCOUNT, "lakehouse_id": "lh"},
        }
    )
    controller.handle({"action": "inventory"})
    controller.handle({"action": "plan"})
    return controller, widget, session, fabric


def _queue(controller, widget, queue, **params):
    controller.handle(
        dict({"action": "view", "view": "groups", "queue": queue}, **params)
    )
    return widget.view_groups


def test_operations_are_triaged_in_queues_and_groups():
    controller, widget, *_ = _controller()
    queues = widget.decide["queues"]
    assert queues["needs"] and queues["ready"]
    assert sum(
        queues[q] for q in ("needs", "ready", "blocked", "drifted", "done", "hidden")
    ) == len(controller.rows)
    page = _queue(controller, widget, "needs")
    assert page["rows_total"] == queues["needs"]
    assert sum(g["count"] for g in page["rows"]) == queues["needs"]
    group = page["rows"][0]
    assert sum(s["count"] for s in group["subs"]) == group["count"]
    facets = widget.decide["facets"]
    assert {v for v, _, _ in facets["kind"]} == {g["kind"] for g in page["rows"]}
    kind = facets["kind"][0][0]
    controller.handle({"action": "view", "view": "groups", "kind": kind})
    assert {g["kind"] for g in widget.view_groups["rows"]} == {kind}
    controller.handle(
        {
            "action": "view",
            "view": "items",
            "group": group["key"],
            "sub": group["subs"][0]["key"],
        }
    )
    controller.handle({"action": "view", "view": "groups", "queue": "needs"})
    controller.handle(
        {
            "action": "view",
            "view": "items",
            "group": group["key"],
            "sub": group["subs"][0]["key"],
        }
    )
    assert widget.view_items["total"] == group["subs"][0]["count"]


def test_hidden_operations_leave_the_plan_and_resurface_when_their_source_changes():
    controller, widget, session, _ = _controller()
    ready = next(r for r in controller.rows if r["queue"] == "ready")
    digest = widget.plan["ready_digest"]
    controller.handle(
        {
            "action": "bulk",
            "op": "defer",
            "until": "Wave 2",
            "selection": {"op_ids": [ready["op_id"]]},
        }
    )
    assert widget.status["message"].startswith("Deferred 1 change(s)")
    row = next(r for r in controller.rows if r["op_id"] == ready["op_id"])
    assert row["queue"] == "hidden" and row["review"]["status"] == "deferred"
    assert row["review"]["until"] == "Wave 2" and not row["included"]
    # Approving what was shown before the deferral approves nothing (FR-11).
    controller.handle({"action": "approve", "ready_digest": digest})
    assert "nothing was approved" in widget.status["message"]
    hidden_before = _queue(controller, widget, "ready")["rows_total"]
    shown = _queue(controller, widget, "ready", show_hidden=True)["rows_total"]
    assert shown == hidden_before + 1 and widget.decide["hidden"] == 1

    # Excluding needs a reason; acknowledging a needs-decision operation hides it.
    needs = next(r for r in controller.rows if r["queue"] == "needs")
    controller.handle(
        {"action": "bulk", "op": "exclude", "selection": {"op_ids": [needs["op_id"]]}}
    )
    assert "needs a reason" in widget.status["message"]
    controller.handle(
        {
            "action": "bulk",
            "op": "acknowledge",
            "selection": {"op_ids": [needs["op_id"]]},
        }
    )
    assert (
        next(r for r in controller.rows if r["op_id"] == needs["op_id"])["queue"]
        == "hidden"
    )

    # The deferred operation's source changes in a new inventory: it comes back, flagged.
    state = session.state
    snapshot = state.latest_snapshot()
    op = controller._ctx.ops[ready["op_id"]]
    for key in op["source_keys"]:
        record = state.get("source_objects", f"{snapshot['snapshot_id']}|{key}")
        state.update(
            "source_objects", record["record_id"], payload_hash="changed-in-purview"
        )
    controller.handle({"action": "plan"})
    row = next(r for r in controller.rows if r["op_id"] == ready["op_id"])
    assert row["resurfaced"] and row["queue"] == "needs"
    controller.handle(
        {"action": "bulk", "op": "reopen", "selection": {"op_ids": [ready["op_id"]]}}
    )
    row = next(r for r in controller.rows if r["op_id"] == ready["op_id"])
    assert row["review"] is None and row["included"]


def test_bulk_changes_cover_exactly_the_matching_operations():
    controller, widget, *_ = _controller()
    page = _queue(controller, widget, "needs")
    group = (
        next(g for g in page["rows"] if g["count"] > 1)
        if any(g["count"] > 1 for g in page["rows"])
        else page["rows"][0]
    )
    stale = {"all": {"group": group["key"], "sub": "", "count": group["count"] + 5}}
    controller.handle(
        {"action": "bulk", "op": "wave", "wave": "W1", "selection": stale}
    )
    assert "changed (now" in widget.status["message"]
    assert not any(r.get("wave") == "W1" for r in controller.rows)
    exact = {"all": {"group": group["key"], "sub": "", "count": group["count"]}}
    controller.handle(
        {"action": "bulk", "op": "wave", "wave": "W1", "selection": exact}
    )
    assert sum(1 for r in controller.rows if r.get("wave") == "W1") == group["count"]


def test_a_group_decision_is_checked_per_operation():
    controller, widget, *_ = _controller()
    page = _queue(controller, widget, "needs")
    group = next(
        g
        for g in page["rows"]
        if (g.get("decisions") or [{}])[0].get("aspect") == "connection"
    )
    controller.handle(
        {
            "action": "bulk",
            "op": "set",
            "intent": "input",
            "aspect": "connection",
            "value": "conn-1",
            "selection": {
                "all": {"group": group["key"], "sub": "", "count": group["count"]}
            },
        }
    )
    assert "Recorded the change for" in widget.status["message"]
    decided = [r for r in controller.rows if r["kind"] == group["kind"]]
    assert all(
        any(
            i.get("aspect") == "connection" and i.get("value") == "conn-1"
            for i in controller._ctx.ops[r["op_id"]]["inputs"]
        )
        for r in decided
        if r["op_id"] in controller._ctx.ops
        and controller._ctx.ops[r["op_id"]].get("inputs")
    )


def test_the_detail_panel_explains_an_operation_and_records_small_edits():
    controller, widget, *_ = _controller()
    row = next(r for r in controller.rows if r["kind"] == "set_item_description")
    controller.handle({"action": "detail", "op_id": row["op_id"]})
    detail = widget.detail
    assert detail["operation"]["op_id"] == row["op_id"] and detail["source_objects"]
    assert "value" in detail["allowed"]
    controller.handle(
        {
            "action": "decide",
            "subject": row["op_id"],
            "aspect": "value",
            "value": "Edited before applying",
        }
    )
    assert widget.detail["operation"]["after"] == "Edited before applying"
    assert widget.detail["decisions"][-1]["aspect"] == "value"
    controller.handle({"action": "detail", "op_id": ""})
    assert widget.detail == {}


def test_large_estates_reach_the_browser_in_small_messages():
    """A 10k-operation plan over 130k objects: every value sent stays small."""

    class Recorder(type(_stand_in())):
        def __setattr__(self, name, value):
            super().__setattr__(name, value)
            if name != "sent":
                self.sent.append((name, len(json.dumps(value, default=str))))

    widget = Recorder(**vars(_stand_in()), sent=[])
    session, _ = fakes.make_session(fabric=fakes.FakeFabric(), fabric_assets=True)
    controller = _widget.MigrationController(
        widget, lambda form: session, lambda: [], lambda ws: []
    )
    controller.handle(
        {
            "action": "connect",
            "form": {"purview_account": fakes.ACCOUNT, "lakehouse_id": "lh"},
        }
    )
    controller.handle({"action": "inventory"})
    small = session.plan()
    coverage = session.coverage()
    assets = []
    for i in range(130_000 // len(coverage["assets"]) + 1):
        for a in coverage["assets"]:
            assets.append(
                dict(
                    a,
                    object_key=f"{a['object_key']}#{i}",
                    qualified_name=f"https://acct{i % 300}.dfs.core.windows.net/c/{i}",
                )
            )
    assets = assets[:130_000]
    ops = []
    n = 0
    while len(ops) < 10_000:
        for op in small["operations"]:
            op = copy.deepcopy(op)
            op["op_id"] = f"{op['op_id']}#{n}"
            op["base_op"] = op["op_id"]
            op["source_keys"] = [
                f"{k}#{n % len(assets)}" for k in op.get("source_keys") or []
            ]
            op["depends_on"] = []
            ops.append(op)
        n += 1
    ops = ops[:10_000]
    session.coverage = lambda *a, **k: dict(coverage, assets=assets)
    session.plan = lambda progress=None: dict(
        small, operations=ops, tasks={}, approved={}, approved_now={}
    )
    widget.sent.clear()
    controller.handle({"action": "inventory"})
    controller.handle({"action": "plan"})
    for queue in ("needs", "ready", "blocked", "hidden"):
        controller.handle(
            {"action": "view", "view": "groups", "queue": queue, "show_hidden": True}
        )
    group = widget.view_groups["rows"][0] if widget.view_groups["rows"] else None
    if group:
        controller.handle(
            {
                "action": "view",
                "view": "items",
                "group": group["key"],
                "sub": group["subs"][0]["key"],
            }
        )
    controller.handle({"action": "detail", "op_id": ops[0]["op_id"]})
    controller.handle({"action": "explore", "path": []})
    controller.handle(
        {"action": "explore", "path": [widget.explore["rows"][0]["name"]]}
    )
    controller.handle({"action": "mark_seen"})
    biggest = max(widget.sent, key=lambda s: s[1])
    assert biggest[1] <= _widget.PAGE_BYTES, biggest
    assert len(widget.view_groups["rows"]) <= 20
    assert all(len(g["subs"]) <= 25 for g in widget.view_groups["rows"])


def _group_with(controller, widget, aspect):
    page = _queue(controller, widget, "needs")
    return next(
        g
        for g in page["rows"]
        if any(d["aspect"] == aspect for d in g.get("decisions") or [])
    )


def test_a_rule_records_exactly_what_its_preview_showed_and_keeps_exceptions():
    controller, widget, session, _ = _controller()
    group = _group_with(controller, widget, "connection")
    members = [
        r
        for r in controller.rows
        if r["queue"] == "needs" and r["kind"] == group["kind"]
    ]
    exception = members[0]["op_id"]
    controller.handle(
        {
            "action": "decide",
            "subject": exception,
            "aspect": "connection",
            "value": "own-conn",
        }
    )
    group = _group_with(controller, widget, "connection")
    scope = {"group": group["key"], "sub": "", "count": group["count"]}
    action = {"intent": "input", "aspect": "connection", "value": "rule-conn"}
    controller.handle(
        {
            "action": "rule_preview",
            "scope": scope,
            "name": "Mirrors use rule-conn",
            "rule_action": action,
        }
    )
    preview = widget.decide["rule_preview"]
    assert (
        preview["count"] >= 1 and preview["rule"]["criteria"]["kind"] == group["kind"]
    )
    controller.handle({"action": "rule_save", "count": preview["count"] + 1})
    assert "not the" in widget.status["message"]
    controller.handle(
        {
            "action": "rule_preview",
            "scope": scope,
            "name": "Mirrors use rule-conn",
            "rule_action": action,
        }
    )
    preview = widget.decide["rule_preview"]
    # Same count, other operations: refused by identity (AC-73.2, AC-79.4).
    controller.handle(
        {"action": "rule_save", "count": preview["count"], "digest": "other-ops"}
    )
    assert "different operations" in widget.status["message"]
    assert widget.decide["rules"] == []
    controller.handle(
        {
            "action": "rule_preview",
            "scope": scope,
            "name": "Mirrors use rule-conn",
            "rule_action": action,
        }
    )
    preview = widget.decide["rule_preview"]
    controller.handle(
        {"action": "rule_save", "count": preview["count"], "digest": preview["digest"]}
    )
    assert f"recorded {preview['count']} decision(s)" in widget.status["message"]
    rule = widget.decide["rules"][0]
    assert rule["covers"] == preview["count"] and rule["pending"] == 0
    decisions = session.state.records("decisions")
    by_rule = [
        d
        for d in decisions
        if (d["provenance"].get("rule") or {}).get("id") == rule["id"]
        and d["choice"] != "rule"
    ]
    assert len(by_rule) == preview["count"]
    own = [
        d
        for d in decisions
        if d["source_key"] == exception and d["choice"] == "connection"
    ]
    assert own[-1]["destination"]["value"] == "own-conn"
    covered = [r for r in controller.rows if r.get("rule") == rule["name"]]
    assert len(covered) == preview["count"] and all(
        r["op_id"] != exception for r in covered
    )
    controller.handle({"action": "rule_remove", "rule_id": rule["id"]})
    assert widget.decide["rules"] == []


def test_an_agent_can_propose_a_rule_that_a_person_accepts():
    from sempy_labs.migration._purview_to_fabric._agent import PurviewToFabricSession

    controller, widget, session, _ = _controller()
    agent = PurviewToFabricSession(session, agent="Rule Agent")
    agent.plan()
    kind = next(r["kind"] for r in controller.rows if r["queue"] == "ready")
    proposal = agent.propose(
        [
            {
                "intent": "rule",
                "value": {
                    "name": "Ready work in Wave 1",
                    "criteria": {"kind": kind},
                    "action": {"intent": "wave", "value": "Wave 1"},
                },
            }
        ],
        rationale="Group the ready work.",
    )
    session.provenance = None
    controller.handle({"action": "plan"})
    row = widget.view_suggestions["rows"][0]
    controller.handle(
        {
            "action": "suggestion_accept",
            "items": [f"{row['proposal_id']}|{row['change_id']}"],
        }
    )
    # Accepting shows the rule's preview on the current plan; nothing applies yet (AC-73.7).
    waved = [r for r in controller.rows if r["kind"] == kind]
    assert waved and not any(r.get("wave") == "Wave 1" for r in waved)
    preview = widget.decide["rule_preview"]
    assert preview["suggested"]["proposal_id"] == row["proposal_id"]
    assert preview["count"] == len(waved)
    assert widget.suggestions["open_total"] == 1
    controller.handle(
        {"action": "rule_save", "count": preview["count"], "digest": preview["digest"]}
    )
    waved = [r for r in controller.rows if r["kind"] == kind]
    assert all(r["wave"] == "Wave 1" for r in waved)
    assert widget.suggestions["open_total"] == 0
    rule_decision = next(
        d
        for d in session.state.records("decisions")
        if d["choice"] == "wave" and d["provenance"].get("rule")
    )
    assert (
        rule_decision["provenance"]["suggested"]["provenance"]["agent"] == "Rule Agent"
    )
    assert proposal["changes"] == 1


def test_saved_views_are_shared_through_the_migration_state():
    controller, widget, session, _ = _controller()
    kind = widget.decide["facets"]["kind"][0][0]
    controller.handle(
        {
            "action": "view",
            "view": "groups",
            "queue": "needs",
            "kind": kind,
            "query": "a",
        }
    )
    controller.handle({"action": "view_save", "name": "My backlog"})
    view = widget.decide["views"][0]
    assert view["name"] == "My backlog" and view["params"]["kind"] == kind
    controller.handle({"action": "view", "view": "groups", "queue": "ready"})
    controller.handle({"action": "view_open", "id": view["id"]})
    assert (
        widget.view_groups["params"]["kind"] == kind
        and widget.view_groups["params"]["queue"] == "needs"
    )
    other = _widget.MigrationController(
        _stand_in(), lambda form: session, lambda: [], lambda ws: []
    )
    other.session = session
    other._publish_plan()
    assert other.widget.decide["views"][0]["name"] == "My backlog"
    controller.handle({"action": "view_delete", "id": view["id"]})
    assert widget.decide["views"] == []


def test_operations_from_new_or_changed_sources_are_flagged():
    controller, widget, session, _ = _controller()
    controller.handle({"action": "inventory"})
    state = session.state
    latest = state.latest_snapshot()
    row = next(
        r for r in controller.rows if controller._ctx.ops[r["op_id"]].get("source_keys")
    )
    key = controller._ctx.ops[row["op_id"]]["source_keys"][0]
    record = state.get("source_objects", f"{latest['snapshot_id']}|{key}")
    state.update("source_objects", record["record_id"], payload_hash="edited")
    controller.handle({"action": "plan"})
    flagged = [r for r in controller.rows if r.get("changed")]
    assert row["op_id"] in {r["op_id"] for r in flagged} and widget.decide[
        "changed"
    ] == len(flagged)
    controller.handle(
        {"action": "view", "view": "groups", "queue": "", "changed": True}
    )
    assert widget.view_groups["rows_total"] == len(
        [r for r in flagged if r["queue"] != "hidden"]
    )


def test_the_connections_a_person_can_use_are_offered():
    controller, widget, *_ = _controller()
    controller.handle({"action": "load_connections"})
    assert widget.connections and {"id", "name", "type"} <= set(widget.connections[0])


def test_home_shows_the_funnel_blockers_and_progress():
    controller, widget, *_ = _controller()
    home = widget.home
    assert (
        home["operations"] == len(controller.rows)
        and home["objects"] > home["assets"] > 0
    )
    assert home["queues"]["needs"] == widget.decide["queues"]["needs"]
    assert sum(p["total"] for p in home["progress"]) == len(controller.rows)
    assert (
        home["blockers"]
        and home["blockers"][0]["count"] >= home["blockers"][-1]["count"]
    )
    assert home["since"]["first"]


def test_since_your_last_visit_follows_the_person_by_identity():
    from sempy_labs.migration._purview_to_fabric._agent import PurviewToFabricSession

    controller, widget, session, fabric = _controller()
    controller.handle({"action": "mark_seen"})
    since = widget.home["since"]
    assert (
        not since["first"]
        and since["proposals"] == 0
        and since["decisions_by_others"] == 0
    )
    agent = PurviewToFabricSession(session, agent="Night agent")
    agent.plan()
    op = next(r["op_id"] for r in controller.rows if r["queue"] == "ready")
    agent.propose(
        [{"intent": "wave", "op_id": op, "value": "W"}], rationale="Overnight review."
    )
    session.provenance = None
    other, _ = fakes.make_session(
        store=session.store,
        fabric=fabric,
        token=fakes.FakeTokenProvider(name="ren@contoso.com"),
    )
    fabric._actor = "ren@contoso.com"
    other.connect()
    other.decide(op, "include", False)
    fabric._actor = None
    controller.handle({"action": "plan"})
    since = widget.home["since"]
    assert since["proposals"] == 1 and since["suggested_changes"] == 1
    assert since["decisions_by_others"] >= 1
    subject = controller._visit_subject()
    assert subject.endswith("|oid-adi")


def test_groups_are_sorted_by_impact():
    controller, widget, *_ = _controller()
    page = _queue(controller, widget, "needs", sort="count")
    smallest = page["rows"][-1]
    rows = [r for r in controller.rows if queues_key(r) == smallest["key"]]
    controller.handle(
        {
            "action": "bulk",
            "op": "priority",
            "level": "critical",
            "selection": {"op_ids": [rows[0]["op_id"]]},
        }
    )
    page = _queue(controller, widget, "needs")
    assert (
        page["rows"][0]["key"] == smallest["key"] and page["rows"][0]["critical"] == 1
    )
    assert (
        _queue(controller, widget, "needs", sort="count")["rows"][0]["count"]
        >= page["rows"][0]["count"]
    )


def queues_key(row):
    from sempy_labs.migration._purview_to_fabric import _queues

    return _queues.group_key(row)


def test_the_current_view_exports_as_csv_in_small_messages(monkeypatch):
    import csv
    import io
    from types import SimpleNamespace

    controller, widget, *_ = _controller()
    sent = []

    class Recorder(SimpleNamespace):
        def __setattr__(self, name, value):
            if name == "export":
                sent.append(value)
            super().__setattr__(name, value)

    controller.widget = widget = Recorder(**vars(widget))
    monkeypatch.setattr(_widget, "EXPORT_CHUNK", 300)
    _queue(controller, widget, "needs")
    controller.handle({"action": "export"})
    assert len(sent) > 1 and all(len(c["data"]) <= 300 for c in sent)
    assert [c["index"] for c in sent] == list(range(sent[0]["total"]))
    rows = list(csv.DictReader(io.StringIO("".join(c["data"] for c in sent))))
    assert len(rows) == widget.decide["rows_total"]
    assert {r["queue"] for r in rows} == {"needs"}


def test_explore_drills_down_from_source_to_account():
    controller, widget, *_ = _controller()
    controller.handle({"action": "explore", "path": []})
    level = widget.explore
    assert sum(r["count"] for r in level["rows"]) == len(controller.rows)
    source = next(
        r for r in level["rows"] if r["name"] not in ("Definitions", "Other metadata")
    )
    controller.handle({"action": "explore", "path": [source["name"]]})
    assert widget.explore["path"] == [source["name"]]
    assert sum(r["count"] for r in widget.explore["rows"]) == source["count"]


def test_drill_down_and_blocker_links_open_exactly_what_they_count():
    controller, widget, *_ = _controller()
    # Two accounts of one source, one named like the start of the other.
    rows = [
        r
        for r in controller.rows
        if r.get("account") == "contoso" and r["source"] == "Azure SQL Database"
    ]
    assert len(rows) >= 2
    rows[1]["account"] = "contoso2"
    controller.handle({"action": "explore", "path": []})
    narrowed = False
    for source in list(widget.explore["rows"]):
        controller.handle({"action": "explore", "path": [source["name"]]})
        entries = list(widget.explore["rows"])
        narrowed = narrowed or len(entries) > 1
        for entry in entries:
            assert entry["sub"]
            for queue, count in entry["queues"].items():
                page = _queue(
                    controller,
                    widget,
                    queue,
                    source=source["name"],
                    query="",
                    sub=entry["sub"],
                    sub_label=entry["name"],
                )
                assert page["rows_total"] == count, (source["name"], entry["name"])
    assert narrowed
    assert widget.decide["params"]["sub_label"]
    home = widget.home
    assert home["blockers"]
    for blocker in home["blockers"]:
        page = _queue(
            controller,
            widget,
            blocker["queue"],
            kind=blocker["kind"] or "",
            reason=blocker["reason"],
            reason_label=blocker["text"],
            query="",
        )
        assert page["rows_total"] == blocker["count"], blocker
    # Another queue starts without the exact scope.
    assert _queue(controller, widget, "needs")["params"].get("reason") is None


def test_all_matching_is_checked_by_membership_not_only_the_count():
    controller, widget, *_ = _controller()
    page = _queue(controller, widget, "needs")
    group = page["rows"][0]
    assert group["digest"] and all(s["digest"] for s in group["subs"])
    swapped = {
        "all": {
            "group": group["key"],
            "sub": "",
            "count": group["count"],
            "digest": "a-different-set-of-the-same-size",
        }
    }
    controller.handle(
        {"action": "bulk", "op": "wave", "wave": "W1", "selection": swapped}
    )
    assert "changed (now" in widget.status["message"]
    assert not any(r.get("wave") == "W1" for r in controller.rows)
    total = widget.decide["rows_total"]
    everything = {
        "all": {"count": total, "digest": widget.decide["rows_digest"]},
    }
    controller.handle(
        {"action": "bulk", "op": "wave", "wave": "W1", "selection": everything}
    )
    assert sum(1 for r in controller.rows if r.get("wave") == "W1") == total


def _change_sources(session, controller, op_id, value):
    state = session.state
    snapshot = state.latest_snapshot()
    for key in controller._ctx.ops[op_id]["source_keys"]:
        record = state.get("source_objects", f"{snapshot['snapshot_id']}|{key}")
        state.update("source_objects", record["record_id"], payload_hash=value)


def test_since_last_visit_compares_people_by_id_and_counts_new_resurfacing_only():
    controller, widget, session, _ = _controller()
    ready = [r["op_id"] for r in controller.rows if r["queue"] == "ready"][:2]
    assert len(ready) == 2
    controller.handle({"action": "bulk", "op": "defer", "selection": {"op_ids": ready}})
    # The first resurfaces before the visit; that is not news afterwards.
    _change_sources(session, controller, ready[0], "changed-before-the-visit")
    controller.handle({"action": "plan"})
    controller.handle({"action": "mark_seen"})
    assert widget.home["since"]["resurfaced"] == 0
    controller.handle({"action": "inventory"})
    _change_sources(session, controller, ready[0], "changed-before-the-visit")
    _change_sources(session, controller, ready[1], "changed-after-the-visit")
    controller.handle({"action": "plan"})
    assert sum(1 for r in controller.rows if r.get("resurfaced")) == 2
    assert widget.home["since"]["resurfaced"] == 1

    # A renamed person is still the same person; a namesake is someone else.
    actor = dict(session.connection["actor"])
    session.connection["actor"] = dict(actor, name="Adi (renamed)")
    session.decide_many([("test|renamed", "note", "mine")], replan=False)
    assert controller._since_last_visit()["decisions_by_others"] == 0
    session.connection["actor"] = dict(actor, object_id="oid-namesake")
    session.decide_many([("test|namesake", "note", "theirs")], replan=False)
    session.connection["actor"] = actor
    assert controller._since_last_visit()["decisions_by_others"] == 1


def test_undo_reopens_exactly_what_a_defer_of_all_matching_hid():
    controller, widget, *_ = _controller()
    _queue(controller, widget, "ready")
    total = widget.decide["rows_total"]
    shown = {"all": {"count": total, "digest": widget.decide["rows_digest"]}}
    controller.handle(
        {"action": "bulk", "op": "defer", "undo_key": "u1", "selection": shown}
    )
    assert _queue(controller, widget, "ready")["rows_total"] == 0
    controller.handle(
        {"action": "bulk", "op": "reopen", "selection": {"undo_key": "u1"}}
    )
    assert _queue(controller, widget, "ready")["rows_total"] == total
    controller.handle(
        {"action": "bulk", "op": "reopen", "selection": {"undo_key": "unknown"}}
    )
    assert "can no longer be undone" in widget.status["message"]


def test_export_chunks_stay_within_the_message_budget_with_non_ascii_names():
    text = "op_id,title\n" + "".join(
        f"op{i},Données für Ünïcode ✓ {'é' * (i % 300)}\n" for i in range(2000)
    )
    text += "long," + "ü" * 5000 + "\n"
    chunks = _widget._export_chunks(text, 4000)
    assert "".join(chunks) == text and len(chunks) > 1
    assert all(len(json.dumps(c)) <= 4000 + 2 for c in chunks)


def test_a_conditional_access_block_points_to_the_service_principal():
    controller, widget, *_ = _controller()

    def blocked(tenant, prompt):
        def provider():
            raise RuntimeError(
                "AADSTS53003: Access has been blocked by Conditional Access policies."
            )

        return provider

    controller.device_code_provider = blocked
    controller.handle({"action": "device_sign_in", "form": {}})
    assert widget.device_code["state"] == "failed"
    assert "Conditional Access" in widget.status["message"]
    assert "service principal" in widget.status["message"]


def test_saving_a_view_with_an_existing_name_updates_it():
    controller, widget, *_ = _controller()
    _queue(controller, widget, "needs")
    controller.handle({"action": "view_save", "name": "P1 view"})
    first = widget.decide["views"][0]
    _queue(controller, widget, "ready")
    controller.handle({"action": "view_save", "name": " p1 VIEW "})
    assert "Updated the view" in widget.status["message"]
    views = widget.decide["views"]
    assert len(views) == 1 and views[0]["id"] == first["id"]
    assert views[0]["params"]["queue"] == "ready"
    controller.handle({"action": "view_save", "name": "FinalCheck view"})
    assert sorted(v["name"] for v in widget.decide["views"]) == [
        "FinalCheck view",
        "p1 VIEW",
    ]


def test_deferring_says_which_waiting_work_is_held_and_undo_brings_it_back():
    controller, widget, *_ = _controller()
    mirror = next(r for r in controller.rows if r["kind"] == "create_mirror")
    hidden = widget.decide["queues"]["hidden"]
    controller.handle(
        {"action": "bulk", "op": "defer", "selection": {"op_ids": [mirror["op_id"]]}}
    )
    assert "1 that wait for them are held with them" in widget.status["message"]
    assert widget.decide["queues"]["hidden"] == hidden + 2
    controller.handle(
        {"action": "bulk", "op": "reopen", "selection": {"op_ids": [mirror["op_id"]]}}
    )
    assert widget.decide["queues"]["hidden"] == hidden
    assert "that wait for them are back" in widget.status["message"]


def test_the_detail_panel_leaves_out_what_it_never_shows():
    controller, widget, *_ = _controller()
    mirror = next(r for r in controller.rows if r["kind"] == "create_mirror")
    controller.handle({"action": "detail", "op_id": mirror["op_id"]})
    op = widget.detail["operation"]
    assert op["op_id"] == mirror["op_id"] and op.get("fingerprint")
    assert not {"source_hashes", "source_keys", "destination"} & set(op)


def test_a_saved_rule_says_where_the_operations_it_covers_went():
    controller, widget, *_ = _controller()
    group = _group_with(controller, widget, "connection")
    scope = {"group": group["key"], "sub": "", "count": group["count"]}
    controller.handle(
        {
            "action": "rule_preview",
            "scope": scope,
            "name": "Use conn",
            "rule_action": {"intent": "input", "aspect": "connection", "value": "c1"},
        }
    )
    preview = widget.decide["rule_preview"]
    controller.handle(
        {"action": "rule_save", "count": preview["count"], "digest": preview["digest"]}
    )
    covered = [r for r in controller.rows if r.get("rule") == "Use conn"]
    assert covered and all(r["queue"] != "needs" for r in covered)
    assert "The changes it covers are now in:" in widget.status["message"]


def test_after_saving_a_rule_decide_lists_what_it_covers_in_every_queue():
    controller, widget, *_ = _controller()
    page = _queue(controller, widget, "needs")
    group = page["rows"][0]
    scope = {"group": group["key"], "count": group["count"], "digest": group["digest"]}
    for name, action in (
        ("Wave it", {"intent": "wave", "aspect": "wave", "value": "Wave 1"}),
        ("Defer it", {"intent": "review", "aspect": "review", "value": "deferred"}),
    ):
        _queue(controller, widget, "needs")
        group = widget.view_groups["rows"][0]
        scope = dict(scope, group=group["key"], count=group["count"])
        scope["digest"] = group["digest"]
        controller.handle(
            {
                "action": "rule_preview",
                "scope": scope,
                "name": name,
                "rule_action": action,
            }
        )
        preview = widget.decide["rule_preview"]
        controller.handle(
            {
                "action": "rule_save",
                "count": preview["count"],
                "digest": preview["digest"],
            }
        )
        params = widget.decide["params"]
        assert params["rule"] == name and params["queue"] == ""
        assert widget.decide["rows_total"] == preview["count"]
        assert sum(g["ruled"] for g in widget.view_groups["rows"]) == preview["count"]
    # The first rule still lists its operations although a second rule covers them too.
    controller.handle(
        {
            "action": "view",
            "view": "groups",
            "queue": "",
            "rule": "Wave it",
            "show_hidden": True,
        }
    )
    assert widget.decide["rows_total"] >= 1


def test_overriding_a_rule_makes_an_exception_and_removing_the_rule_ends_its_list():
    controller, widget, session, _ = _controller()
    group = _group_with(controller, widget, "connection")
    scope = {"group": group["key"], "count": group["count"], "digest": group["digest"]}
    controller.handle(
        {
            "action": "rule_preview",
            "scope": scope,
            "name": "Conn rule",
            "rule_action": {
                "intent": "input",
                "aspect": "connection",
                "value": "88888888-0000-0000-0000-000000000001",
            },
        }
    )
    preview = widget.decide["rule_preview"]
    controller.handle(
        {"action": "rule_save", "count": preview["count"], "digest": preview["digest"]}
    )
    op = next(r for r in controller.rows if "Conn rule" in (r.get("rules") or []))
    controller.handle({"action": "detail", "op_id": op["op_id"]})
    # A valid connection of its own: an exception, shown on the operation.
    controller.handle(
        {
            "action": "decide",
            "subject": op["op_id"],
            "aspect": "connection",
            "value": "88888888-0000-0000-0000-000000000002",
            "seq": 7,
        }
    )
    assert widget.done == {"seq": 7, "action": "decide", "ok": True}
    shown = widget.detail["operation"]
    assert not shown.get("rule") and shown["rule_exceptions"] == ["Conn rule"]
    assert "rule 'Conn rule' no longer covers it" in widget.status["message"]
    assert widget.decide["rules"][0]["exceptions"] == 1
    # A connection that cannot be used is recorded, and the status says it blocks the work.
    controller.handle(
        {
            "action": "decide",
            "subject": op["op_id"],
            "aspect": "connection",
            "value": "88888888-0000-0000-0000-000000000009",
        }
    )
    assert widget.status["kind"] == "warning"
    assert "It is blocked: Connection 88888888" in widget.status["message"]
    # Removing the rule ends the 'Covered by rule' list.
    assert widget.decide["params"].get("rule") == "Conn rule"
    controller.handle(
        {"action": "rule_remove", "rule_id": widget.decide["rules"][0]["id"], "seq": 8}
    )
    assert widget.decide["rules"] == [] and not widget.decide["params"].get("rule")
    assert widget.decide["params"]["queue"] == "needs"
    assert widget.done["seq"] == 8 and widget.done["ok"]


def test_a_failed_request_is_reported_as_done_with_an_error():
    controller, widget, *_ = _controller()
    controller.handle(
        {
            "action": "bulk",
            "op": "exclude",
            "selection": {"op_ids": [controller.rows[0]["op_id"]]},
            "seq": 3,
        }
    )
    assert widget.done == {"seq": 3, "action": "bulk", "ok": False}


def test_unset_clears_a_group_decision_and_reopens_the_items():
    controller, widget, *_ = _controller()
    page = _queue(controller, widget, "needs")
    group = next(
        g
        for g in page["rows"]
        if (g.get("decisions") or [{}])[0].get("aspect") == "connection"
    )
    scope = {"all": {"group": group["key"], "sub": "", "count": group["count"]}}
    before = controller._worklist()["items_open"]
    base = {"action": "bulk", "intent": "input", "aspect": "connection"}
    controller.handle(
        dict(base, op="set", value="conn-1", selection=scope, undo_key="u1")
    )
    assert controller._worklist()["items_open"] < before
    controller.handle(dict(base, op="unset", selection={"undo_key": "u1"}))
    assert controller._worklist()["items_open"] == before
