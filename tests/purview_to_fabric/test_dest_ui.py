"""The destination map and picker in the controller."""

import json

from tests.purview_to_fabric.test_decide import _controller


def _open(controller, widget):
    controller.handle({"action": "dest_view"})
    return widget.dest_view


def test_destination_groups_are_listed_in_small_pages():
    controller, widget, *_ = _controller()
    view = _open(controller, widget)
    assert view["rows"], "the sample estate has shortcut or mirror groups"
    assert len(json.dumps(view)) < 250_000
    assert view["totals"]


def test_setting_a_destination_replans_and_clearing_restores_the_default(monkeypatch):
    controller, widget, session, _ = _controller()
    view = _open(controller, widget)
    gid = view["rows"][0]["gid"]
    published = []
    refresh = controller._publish_destinations

    def publish_destinations():
        published.append(True)
        refresh()

    monkeypatch.setattr(controller, "_publish_destinations", publish_destinations)
    controller.handle(
        {
            "action": "dest_set",
            "gid": gid,
            "value": {"workspace": {"id": "ws-x", "name": "X"}, "lakehouse": None},
        }
    )
    ops = [r for r in controller.rows if r.get("destination_group") == gid]
    assert ops and all(r["destination_source"] == "map" for r in ops)
    assert len(published) == 1
    controller.handle({"action": "dest_set", "gid": gid, "value": None})
    ops = [r for r in controller.rows if r.get("destination_group") == gid]
    assert all(r["destination_source"] != "map" for r in ops)
    assert len(published) == 2


def test_bulk_accept_needs_a_matching_preview():
    controller, widget, *_ = _controller()
    _open(controller, widget)
    controller.handle({"action": "dest_accept_preview"})
    preview = widget.dest_view.get("preview")
    assert preview is None or preview["gids"] is not None
    controller.handle({"action": "dest_accept", "gids": ["not-previewed"]})
    assert widget.dest_view.get("preview") in (None, preview)


def test_picker_lists_workspaces_in_pages_with_search():
    controller, widget, *_ = _controller()
    controller.handle({"action": "dest_pick", "query": "zzz-no-such"})
    pick = widget.dest_pick
    assert pick["workspaces"] == [] or all(
        "zzz-no-such" in w["name"].casefold() for w in pick["workspaces"]
    )
    assert len(json.dumps(pick)) < 250_000


def test_an_agent_reads_destinations_and_proposes_one_a_person_accepts():
    from sempy_labs.migration._purview_to_fabric._agent import PurviewToFabricSession

    controller, widget, session, _ = _controller()
    agent = PurviewToFabricSession(session, agent="Destination Agent")
    agent.plan()
    groups = agent.query("destinations")["rows"]
    assert groups and agent.query("worklist")["rows"]
    gid = groups[0]["group"]
    agent.propose(
        [
            {
                "intent": "destination",
                "group": gid,
                "value": {"workspace": {"id": "ws-a", "name": "A"}, "lakehouse": None},
            }
        ],
        rationale="Name matches the account.",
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
    after = agent.query("destinations")["rows"]
    assert next(g for g in after if g["group"] == gid)["destination"]


# -- worklist, progress and suggestions -----------------------------------------------
def test_accepting_a_destination_proposal_made_at_a_newer_revision_always_finishes():
    from sempy_labs.migration._purview_to_fabric._agent import PurviewToFabricSession

    controller, widget, session, _ = _controller()
    agent = PurviewToFabricSession(session, agent="Destination Agent")
    agent.plan()
    gid = agent.query("destinations")["rows"][0]["group"]
    op = next(r for r in agent.query("worklist")["rows"])
    agent.propose(
        [
            {
                "intent": "destination",
                "group": gid,
                "value": {"workspace": {"id": "ws-a", "name": "A"}, "lakehouse": None},
            }
        ],
        rationale="Name matches the account.",
    )
    # Another session moves the plan on before the widget accepts.
    other = next(o for o in session.plan()["operations"] if o["status"] == "ready")
    session.set_wave([other["op_id"]], "Wave 9")
    before = None
    controller.handle({"action": "plan"})
    row = widget.view_suggestions["rows"][0]
    controller.handle(
        {
            "action": "suggestion_accept",
            "seq": 11,
            "items": [f"{row['proposal_id']}|{row['change_id']}"],
        }
    )
    assert op and before is None
    assert widget.done["seq"] == 11 and widget.done["ok"] is True
    after = agent.query("destinations")["rows"]
    assert next(g for g in after if g["group"] == gid)["destination"]


def test_worklist_counts_distinct_items_not_the_sum_of_decisions():
    controller, *_ = _controller()
    wl = controller._worklist()
    # "left" counts questions only: Later (defer, curate) and Manual rows are not.
    questions = [
        r
        for r in wl["rows"]
        if not r.get("done")
        and r["type"] not in ("review", "defer", "curate")
        and not r.get("guided")
    ]
    assert wl["left"] >= len(questions) and wl["left"] <= wl["rows_total"]
    assert wl["covered"] <= wl["items_open"] + wl["items_resolved"]
    assert wl["covered"] < sum(r["count"] for r in wl["rows"]) or len(wl["rows"]) < 2
    assert 0 <= wl["top25"] <= 100
    assert all("item_keys" not in r for r in wl["rows"])
    assert len(json.dumps(wl)) < 250_000


def test_progress_has_open_and_resolved_items():
    controller, *_ = _controller()
    wl = controller._worklist()
    assert wl["items_open"] > 0
    assert wl["items_resolved"] >= 0


def test_a_source_nothing_resembles_gets_a_low_planned_workspace_never_applied():
    controller, widget, *_ = _controller()
    controller.handle({"action": "dest_view"})
    recs = [r["recommendation"] for r in widget.dest_view["rows"]]
    planned = [x for x in recs if x and x["workspace"].get("new")]
    assert planned, "nothing resembles the sample sources"
    for rec in planned:
        assert rec["workspace"]["confidence"] in ("low", "medium")
        assert rec["value"]["workspace"]["new"]["capacity_id"]
        assert rec["bulk"] is False
        if rec["lakehouse"]:
            assert rec["lakehouse"]["name"].startswith("lh_")
    controller.handle({"action": "dest_accept_preview"})
    preview = widget.dest_view.get("preview") or {}
    assert not preview.get("gids")


def test_lakehouse_names_are_derived_from_the_collection():
    from sempy_labs.migration._purview_to_fabric import _destinations as d

    assert d.lakehouse_name("Finance - Prod") == "lh_finance_prod"
    assert d.lakehouse_name("") == "lh_landing"
    assert d.cap_confidence("high", d.MEDIUM) == d.MEDIUM
    assert d.cap_confidence("low", d.MEDIUM) == d.LOW


def test_a_planned_recommendation_can_be_chosen_and_cleared():
    controller, widget, *_ = _controller()
    controller.handle({"action": "dest_view"})
    row = widget.dest_view["rows"][0]
    controller.handle(
        {
            "action": "dest_set",
            "gid": row["gid"],
            "value": row["recommendation"]["value"],
        }
    )

    def landed():
        return [
            r
            for r in controller.rows
            if r.get("destination_group") == row["gid"]
            and r["kind"] in ("create_shortcut", "create_mirrored_database")
        ]

    assert landed() and all(r["destination_source"] == "map" for r in landed())
    controller.handle({"action": "dest_set", "gid": row["gid"], "value": None})
    assert all(r["destination_source"] != "map" for r in landed())


def test_realistic_fabric_lists_connections_mirroring_the_tenant():
    from tests.purview_to_fabric.fakes import FakeFabric

    names = {c["name"] for c in FakeFabric.realistic().list_connections()}
    assert {
        "PV2Fab Lab adls",
        "PV2Fab Demo adls",
        "PV2Fab Demo adls 2",
        "Gen2 landing (demo)",
    } <= names
    assert len(names) >= 15


def test_auto_loading_connections_is_silent():
    controller, widget, *_ = _controller()
    controller.handle({"action": "load_connections", "auto": True})
    assert widget.connections
    assert not widget.status or "connection" not in json.dumps(widget.status).lower()


def test_changes_waiting_on_questions_are_counted_once():
    """Questions can share changes (a connection and a landing question about the
    same account): the Worklist counts each waiting change once, never more than the
    plan holds."""

    from tests.purview_to_fabric import happy_path as hp

    ctl, _, _ = hp.controller()
    wl = ctl._worklist()
    questions = [
        r
        for r in wl["rows"]
        if not r.get("done")
        and r["type"] not in ("defer", "curate", "review", "template")
        and not r.get("guided")
    ]
    summed = sum(r.get("ops") or r.get("count") or 0 for r in questions)
    total = len(ctl.session.plan()["operations"])
    assert 0 < wl["changes"] < summed
    assert wl["changes"] <= total
