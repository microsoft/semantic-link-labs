"""Migration closeout (FR-90, TS-66): a per-field account, the gate and STALE."""

import csv
import io

import pytest

from sempy_labs.migration._purview_to_fabric import _closeout as closeout
from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._agent import PurviewToFabricSession
from sempy_labs.migration._purview_to_fabric._engine import MigrationBlockedError
from tests.purview_to_fabric import fakes
from tests.purview_to_fabric.happy_path import controller


def _migrated(**options):
    fabric = fakes.FakeFabric()
    session, _ = fakes.make_session(fabric=fabric, fabric_assets=True, **options)
    session.connect()
    session.inventory()
    session.approve()
    session.execute()
    session.execute()
    return session, fabric


def test_every_populated_field_has_exactly_one_of_the_five_outcomes():
    session, fabric = _migrated()
    writes = len(fabric.writes)
    view = session.closeout()
    assert len(fabric.writes) == writes  # AC-90.6: nothing written to Fabric
    assert set(view["counts"]) == set(closeout.OUTCOMES)
    assert sum(view["counts"].values()) == view["total"] == len(view["rows"])
    assert {r["outcome"] for r in view["rows"]} <= set(closeout.OUTCOMES)
    assert view["counts"]["migrated"] > 0 and view["counts"]["kept"] > 0
    assert len({r["record_id"] for r in view["rows"]}) == len(view["rows"])
    later = [r for r in view["rows"] if r["field"] in ("term", "cls", "product")]
    assert later and all(r["outcome"] == "kept" for r in later)
    assert all("coming later" in r["note"] for r in later)
    assert view["fingerprint"] and view["plan_fingerprint"]
    assert view["reads_complete"] is True


def test_a_field_changed_in_fabric_after_migration_is_kept_not_migrated():
    session, fabric = _migrated()
    before = session.closeout()["counts"]
    fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["description"] = "Changed in Fabric"
    after = session.closeout()["counts"]
    assert after["migrated"] == before["migrated"] - 1
    assert after["kept"] == before["kept"] + 1


def test_a_destination_that_cannot_be_checked_is_unverifiable_never_migrated():
    op = {"op_id": "o", "status": "applied", "source_keys": ["k"]}
    task = {"task_id": "o", "status": contract.APPLIED}
    assert closeout._op_outcome(op, task, {"o": None}, [])[0] == "unverifiable"
    assert closeout._op_outcome(op, task, {"o": True}, [])[0] == "migrated"
    assert closeout._op_outcome(op, task, {"o": True}, ["o"])[0] == "transformed"
    assert closeout._op_outcome(op, task, {"o": False}, [])[0] == "kept"
    assert closeout._op_outcome(op, None, {}, [])[0] == "kept"
    warned = dict(op, warnings=["Unverified: Fabric could not be read"])
    assert closeout._op_outcome(warned, task, {"o": True}, [])[0] == "unverifiable"
    record = {"fingerprint": "f", "reads_complete": True}
    record["counts"] = {o: 0 for o in closeout.OUTCOMES}
    record["counts"]["unverifiable"] = 1
    gate = closeout.gate(record, [], {"fingerprint": "f"}, True)
    assert not gate["complete"]
    assert not next(c for c in gate["checks"] if c["key"] == "all_verified")["ok"]


def test_a_field_whose_scope_was_not_read_is_unverifiable_never_absent():
    session, _ = _migrated()
    state = session._require_connected()
    sid = state.latest_snapshot()["snapshot_id"]
    extractions = [
        dict(e, status=contract.PARTIAL) if e["entity"] == "data_map_assets" else e
        for e in state.records("extractions", snapshot_id=sid)
    ]
    rows = closeout.build_rows(
        state.records("source_objects", snapshot_id=sid),
        state.records("relationships", snapshot_id=sid),
        extractions,
        session.plan()["operations"],
        {t["task_id"]: t for t in state.records("tasks")},
        {},
        [],
    )
    unverifiable = [r for r in rows if r["outcome"] == "unverifiable"]
    assert unverifiable and not any(r["outcome"] == "migrated" for r in unverifiable)
    assert all("data_map_assets" in r["note"] for r in unverifiable)
    unread = closeout.unread_scopes(extractions)
    assert [u["entity"] for u in unread] == ["data_map_assets"]


def test_incomplete_reads_name_the_scope_the_error_and_the_next_action():
    session, _ = fakes.make_session(fabric_assets=True, deny_data_assets=True)
    session.connect()
    session.inventory()
    view = session.closeout()
    assert view["reads_complete"] is False
    message = view["unread_scopes"][0]["message"]
    assert "Data assets" in message and "AUTHORIZATION" in message
    assert "rerun the inventory" in message
    gate = view["gate"]
    assert not gate["complete"]
    assert not next(c for c in gate["checks"] if c["key"] == "reads_complete")["ok"]


def test_the_gate_needs_a_persons_acceptance_bound_to_the_fingerprint():
    session, fabric = _migrated()
    view = session.closeout()
    gate = view["gate"]
    assert not gate["complete"]
    assert [c["key"] for c in gate["checks"] if not c["ok"]] == ["kept_accepted"]
    assert "retire" not in gate["statement"].lower() or "not" in gate["statement"]
    with pytest.raises(MigrationBlockedError, match="not the latest closeout"):
        session.accept_kept("not-the-fingerprint")
    session.provenance = {"via": "agent"}
    with pytest.raises(MigrationBlockedError, match="Only a person"):
        session.accept_kept(view["fingerprint"])
    session.provenance = None
    writes = len(fabric.writes)
    gate = session.accept_kept(view["fingerprint"], note="Owners stay in Purview")
    assert gate["complete"] and gate["accepted"]
    assert len(fabric.writes) == writes


def test_an_agent_cannot_accept_the_kept_fields():
    session, _ = _migrated()
    agent = PurviewToFabricSession(session, agent="Test Agent", model="model-1")
    with pytest.raises(AttributeError, match="stay with a person"):
        agent.accept_kept
    rows = agent.query("closeout")["rows"]
    assert rows and {"source_key", "field", "outcome"} <= set(rows[0])


def test_the_closeout_shows_stale_after_a_decision_or_a_new_inventory():
    session, _ = _migrated()
    view = session.closeout()
    assert not session.closeout_gate()["stale"]
    op = next(
        o for o in session.plan()["operations"] if o["status"] == "needs_decision"
    )
    session.decide(op["op_id"], "include", False)
    gate = session.closeout_gate()
    assert gate["stale"] and gate["stale_reasons"] and not gate["complete"]
    with pytest.raises(MigrationBlockedError, match="STALE"):
        session.accept_kept(view["fingerprint"])
    session.decide(op["op_id"], "include", True)
    fresh = session.closeout()
    session.accept_kept(fresh["fingerprint"])
    assert session.closeout_gate()["complete"]
    session.inventory()
    gate = session.closeout_gate()
    assert gate["stale"] and not gate["complete"] and not gate["accepted"]


def test_exports_are_small_hold_no_values_and_are_named_by_content():
    session, fabric = _migrated()
    session.closeout()
    descriptions = [
        o.get("description")
        for o in session._require_connected().records("source_objects")
        if o.get("description")
    ]
    summary = session.closeout_csv()
    full = session.closeout_csv(full=True)
    html = session.closeout_html()
    assert "\r" not in summary
    assert len(summary.splitlines()) < len(full.splitlines())
    head = next(csv.reader(io.StringIO(full)))
    assert "value_hash" in head and "outcome" in head
    for text in (summary, full, html):
        assert not any(d in text for d in descriptions)
        assert "Bearer" not in text and "token" not in text.lower()
    assert "STALE" not in html
    name = closeout.evidence_name(summary, "csv")
    assert name == closeout.evidence_name(summary, "csv")
    assert name != closeout.evidence_name(full, "csv")
    session.inventory()
    assert "STALE" in closeout.to_html(
        dict(session._closeout_view(**_held(session)), gate=session.closeout_gate())
    )


def _held(session):
    held = session._closeout
    return {"record": held["record"], "rows": held["rows"], "unread": held["unread"]}


def test_the_widget_generates_accepts_and_exports_the_closeout():
    ctl, widget, fabric = controller()
    ctl.handle({"action": "closeout"})
    card = widget.closeout
    assert card["fingerprint"] and card["total"] == sum(card["counts"].values())
    assert not card["complete"] and card["unread_total"] == 0
    ctl.handle({"action": "closeout_export", "format": "summary"})
    assert widget.export["name"].startswith("purview-to-fabric-closeout-")
    ctl.handle({"action": "closeout_accept", "fingerprint": card["fingerprint"]})
    assert widget.closeout["accepted"]


def test_an_accepted_closeout_shows_stale_after_a_curation_defer_and_refresh():
    # The Fabric repro (AC-90.4): accept, defer what nobody curates, Refresh plan.
    from tests.purview_to_fabric.happy_path import with_uncurated

    ctl, widget, _ = with_uncurated()
    ctl.handle({"action": "closeout"})
    ctl.handle(
        {"action": "closeout_accept", "fingerprint": widget.closeout["fingerprint"]}
    )
    assert not widget.closeout["stale"]
    row = next(r for r in widget.decide["worklist"]["rows"] if r["type"] == "curate")
    ctl.handle({"action": "curation_defer", "gid": row["gid"], "digest": row["digest"]})
    ctl.handle({"action": "plan"})
    assert widget.closeout["stale"] and not widget.closeout["complete"]
    # Opening Readiness rechecks it too.
    widget.closeout = dict(widget.closeout, stale=False)
    ctl.handle({"action": "readiness"})
    assert widget.closeout["stale"]


def test_a_summary_export_after_a_restart_reads_nothing_again():
    ctl, widget, fabric = controller()
    ctl.handle({"action": "closeout"})
    session = ctl.session
    expected = session.closeout_csv()
    session._closeout = None  # a new kernel holds no closeout rows
    session.closeout = lambda: (_ for _ in ()).throw(AssertionError("regenerated"))
    assert session.closeout_csv() == expected


def test_a_closeout_from_an_older_build_is_regenerated_once_for_its_summary():
    ctl, widget, fabric = controller()
    ctl.handle({"action": "closeout"})
    session = ctl.session
    # As saved by an older build: no summary counts with the record.
    event = session._latest_event("closeout_generated")
    for key in ("summary", "presence", "overrides"):
        event["properties"].pop(key)
    session._closeout = None
    calls = []
    real = session.closeout

    def counted():
        calls.append(1)
        return real()

    session.closeout = counted
    first = session.closeout_csv()
    assert calls == [1]
    session._closeout = None  # a new kernel
    assert session.closeout_csv() == first and calls == [1]


def test_every_field_after_a_restart_reads_neither_fabric_nor_plans(monkeypatch):
    ctl, widget, fabric = controller()
    ctl.handle({"action": "closeout"})
    session = ctl.session
    expected = session.closeout_csv(full=True)
    events = len(session.state.records("events", kind="closeout_generated"))
    session._closeout = None  # a new kernel
    for name in ("plan", "refresh_fabric_reads", "closeout"):
        monkeypatch.setattr(
            session, name, lambda *a, **k: (_ for _ in ()).throw(AssertionError(name))
        )
    assert session.closeout_csv(full=True) == expected
    assert len(session.state.records("events", kind="closeout_generated")) == events
