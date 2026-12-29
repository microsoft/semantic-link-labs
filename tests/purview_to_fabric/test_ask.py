"""Asking someone else to decide or review a Worklist decision (FR-44, FR-45)."""

import pytest

from sempy_labs.migration._purview_to_fabric import _proposals as proposals
from sempy_labs.migration._purview_to_fabric import _widget
from sempy_labs.migration._purview_to_fabric._agent import PurviewToFabricSession
from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore
from tests.purview_to_fabric import fakes, happy_path
from tests.purview_to_fabric.test_widget import _stand_in

ADI, REN = "adi@contoso.com", "ren@contoso.com"
NOTE = "Please confirm with Finance."


def _person(store, fabric, name, inventory=False, *, plan=True):
    fabric._actor = name
    widget = _stand_in()

    def factory(form):
        return fakes.make_session(
            store=store,
            fabric=fabric,
            fabric_assets=True,
            token=fakes.FakeTokenProvider(name=name),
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
    if inventory:
        ctl.handle({"action": "inventory"})
    if plan:
        ctl.handle({"action": "plan"})
    return ctl, widget


def _rows(widget):
    return widget.decide["worklist"]["rows"]


def _ask_review(adi, aw):
    """Adi asks Ren to review their choice to reuse the Fabric domain 'Finance'."""

    row = next(r for r in _rows(aw) if r.get("rec_choice"))
    rec = row["rec_choice"]
    adi.handle(
        {
            "action": "ask",
            "row": row["id"],
            "person": "Ren (ren@contoso.com)",
            "note": NOTE,
            "mode": "review",
            "label": "Finance domain",
            "value": {
                "kind": "set",
                "intent": "choice",
                "aspect": "reuse",
                "value": rec["value"],
            },
            "value_label": rec["text"],
        }
    )
    return row, rec


def _confirm(ctl, row, rec):
    ctl.handle(
        {
            "action": "bulk",
            "op": "set",
            "selection": {
                "all": {
                    "group": row["group"],
                    "sub": row["sub"],
                    "wl": True,
                    "count": row["ops"],
                    "digest": row["digest"],
                }
            },
            "intent": "choice",
            "aspect": "reuse",
            "value": rec["value"],
            "undo_key": "u1",
            "ask_id": row["request"]["id"],
            "ask_action": "confirmed",
            "ask_label": rec["text"],
        }
    )


def test_adi_asks_ren_ren_confirms_and_adi_sees_who_answered():
    store, fabric = MemoryStateStore(), fakes.FakeFabric()
    adi, aw = _person(store, fabric, ADI, inventory=True)
    row, rec = _ask_review(adi, aw)
    assert aw.status["kind"] == "success" and "Asked Ren" in aw.status["message"]
    mine = next(r for r in _rows(aw) if r["id"] == row["id"])
    assert mine["request"]["to"] == "Ren" and mine["request"]["by_me"]
    assert not mine["mine"] and mine["request"]["mode"] == "review"
    # The decision's operations are assigned to Ren, by tenant and object ID.
    op = adi.session.plan()["operations"]
    assigned = [o for o in op if (o.get("assignment") or {}).get("actor")]
    assert assigned and all(
        o["assignment"]["principal"]["object_id"] == "oid-ren" for o in assigned
    )

    ren, rw = _person(store, fabric, REN)
    first = _rows(rw)[0]
    assert first["id"] == row["id"] and first["mine"]
    assert (
        first["request"]["note"] == NOTE
        and first["request"]["value_label"] == rec["text"]
    )
    assert rw.decide["worklist"]["asks"]["mine"] == 1
    assert rw.home["asks"]["for_me"] == 1 and rw.home["asks"]["from"] == ["Adi"]

    _confirm(ren, first, rec)
    assert rw.status["kind"] == "success"
    assert not any(r["id"] == row["id"] for r in _rows(rw))
    answer = rw.decide["worklist"]["asks"]["answered"][0]["answer"]
    assert answer["action"] == "confirmed" and answer["by"] == "Ren"

    # Adi notices it without re-planning: who answered, what and when.
    adi.handle({"action": "poll_reviews"})
    answered = aw.decide["worklist"]["asks"]["answered"][0]
    assert (
        answered["answer"]["by"] == "Ren"
        and answered["answer"]["action"] == "confirmed"
    )
    assert answered["answer"]["value_label"] == rec["text"]
    card = next(r for r in _rows(aw) if r["id"] == row["id"])
    assert "request" not in card and card["answered"]["answer"]["by"] == "Ren"
    assert aw.home["asks"]["answered"][0]["label"] == "Finance domain"
    history = aw.history["asks"][0]
    assert history["to"] == "Ren" and history["answer"]["action"] == "confirmed"
    # Recorded under Ren's own name.
    decision = adi.session.state.records("comments")[0]["resolution"]
    assert decision["by_identity"]["object_id"] == "oid-ren"


def test_asking_assigns_but_changes_nothing_else_in_the_plan():
    store, fabric = MemoryStateStore(), fakes.FakeFabric()
    adi, aw = _person(store, fabric, ADI, inventory=True)
    before = {o["op_id"]: o for o in adi.session.plan()["operations"]}
    row, _ = _ask_review(adi, aw)
    after = {o["op_id"]: o for o in adi.session.plan()["operations"]}
    assert set(before) == set(after)
    changed = {k for k in after if after[k]["fingerprint"] != before[k]["fingerprint"]}
    assert changed <= set(adi._wl_ops[row["id"]])
    for k in after:
        assert after[k]["status"] == before[k]["status"]
        assert after[k].get("after") == before[k].get("after")


def test_a_concept_deferral_can_be_asked_without_any_operation():
    store, fabric = MemoryStateStore(), fakes.FakeFabric()
    adi, aw = _person(store, fabric, ADI, inventory=True)
    revision = aw.plan["revision"]
    adi.handle(
        {
            "action": "ask",
            "row": "defer.glossary_terms",
            "person": "ren@contoso.com",
            "mode": "decide",
            "label": "Glossary terms: keep for later",
        }
    )
    assert aw.plan["revision"] == revision
    ren, rw = _person(store, fabric, REN)
    row = next(r for r in _rows(rw) if r["id"] == "defer.glossary_terms")
    assert row["mine"] and row["request"]["mode"] == "decide"
    ren.handle(
        {
            "action": "concept_defer",
            "kind": "glossary_terms",
            "value": True,
            "ask_id": row["request"]["id"],
            "ask_label": "Kept for later",
        }
    )
    answer = rw.decide["worklist"]["asks"]["answered"][0]["answer"]
    assert answer["action"] == "decided" and answer["value_label"] == "Kept for later"


def test_a_failed_decision_does_not_answer_and_a_request_can_be_withdrawn():
    store, fabric = MemoryStateStore(), fakes.FakeFabric()
    adi, aw = _person(store, fabric, ADI, inventory=True)
    row, rec = _ask_review(adi, aw)
    ask = next(r for r in _rows(aw) if r["id"] == row["id"])["request"]
    # The browser's summary no longer matches: nothing is recorded or answered.
    stale = dict(row, digest="stale", request=ask)
    _confirm(adi, stale, rec)
    assert aw.status["kind"] == "error"
    assert proposals.asks(adi.session.state)[0].get("resolved_by") is None
    adi.handle({"action": "ask_withdraw", "ask_id": ask["id"]})
    record = proposals.asks(adi.session.state)[0]
    assert record["resolution"]["action"] == "withdrawn"
    assert "request" not in next(r for r in _rows(aw) if r["id"] == row["id"])


def test_a_review_needs_the_choice_and_someone_to_ask():
    store, fabric = MemoryStateStore(), fakes.FakeFabric()
    adi, aw = _person(store, fabric, ADI, inventory=True)
    row = _rows(aw)[0]
    adi.handle({"action": "ask", "row": row["id"], "person": "", "mode": "decide"})
    assert aw.status["kind"] == "error" and "who" in aw.status["message"]
    adi.handle({"action": "ask", "row": row["id"], "person": REN, "mode": "review"})
    assert aw.status["kind"] == "error" and "answer" in aw.status["message"]
    adi.handle({"action": "ask", "row": "gone.row", "person": REN})
    assert aw.status["kind"] == "error" and "changed" in aw.status["message"]
    assert not proposals.asks(adi.session.state)


def test_agents_ask_and_read_the_same_requests():
    store, fabric = MemoryStateStore(), fakes.FakeFabric()
    adi, aw = _person(store, fabric, ADI, inventory=True)
    row = next(r for r in _rows(aw) if r.get("rec_choice"))
    agent = PurviewToFabricSession(adi.session)
    view = agent.ask(
        adi._wl_ops[row["id"]],
        "ren@contoso.com",
        note=NOTE,
        subject="worklist|" + row["id"],
        label="Finance domain",
    )
    assert view["ask"]["assignee"]["principal"]["object_id"] == "oid-ren"
    assert [a["comment_id"] for a in agent.asks(open_only=True)] == [view["comment_id"]]
    adi.handle({"action": "poll_reviews"})
    adi.handle({"action": "view", "view": "groups"})
    card = next(r for r in _rows(aw) if r["id"] == row["id"])
    assert (
        card["request"]["id"] == view["comment_id"] and card["request"]["to"] == "Ren"
    )
    answered = agent.answer(view["comment_id"], "decided", "Reuse 'Finance'")
    assert answered["resolution"]["value_label"] == "Reuse 'Finance'"
    with pytest.raises(ValueError):
        agent.ask(adi._wl_ops[row["id"]], {"object_id": "oid-nobody"})


def test_the_happy_path_assignee_sees_the_request_first():
    ctl, widget, _ = happy_path.ren_controller()
    first = _rows(widget)[0]
    assert first["label"] == "Sales" and first["mine"]
    assert first["request"]["note"] == happy_path.SALES_NOTE
    assert widget.home["asks"]["for_me"] == 1


# Home on open, review after the fact, and what Accept covers ---------------------------
def test_home_shows_the_saved_plan_summary_before_the_plan_is_loaded():
    ctl, widget, _ = happy_path.ren_arrives()
    assert ctl._ctx is None and not ctl.rows
    ctl.handle({"action": "home_summary"})
    home = widget.home
    assert home["saved"]["revision"] and home["operations"] and home["queues"]
    # Microsoft Graph can't name the sender here: their sign-in is shown instead.
    assert home["asks"]["for_me"] == 1
    assert home["asks"]["from"] == ["adi@contoso.com"]
    assert home["since"]["tracked"]
    # Nothing was planned: the controller still has no plan loaded.
    assert ctl._ctx is None and not ctl.rows and not getattr(widget, "plan", None)
    fresh, fw, _ = happy_path.controller(plan=False)
    fresh.handle({"action": "home_summary"})
    assert fw.home["partial"] and fw.home["plan_state"] == "none"


def _decided_sales(adi, aw):
    row = next(r for r in _rows(aw) if r["type"] == "dest" and r["label"] == "Sales")
    rec = row["rec"]
    value = {
        "workspace": {"id": rec["workspace"]["id"], "name": rec["workspace"]["name"]},
        "lakehouse": {"id": rec["lakehouse"]["id"], "name": rec["lakehouse"]["name"]},
    }
    adi.handle({"action": "dest_set", "gid": row["gid"], "value": value})
    assert not any(r["id"] == row["id"] for r in _rows(aw))
    return row


def test_a_decided_destination_can_be_asked_for_review():
    adi, aw, fabric = happy_path.controller()
    row = _decided_sales(adi, aw)
    adi.handle(
        {
            "action": "ask",
            "gid": row["gid"],
            "person": "Ren (ren@contoso.com)",
            "mode": "review",
            "label": "Where it lands: Sales",
            "value": {"kind": "current"},
            "value_label": "Sales > lh_sales",
        }
    )
    assert aw.status["kind"] == "success"
    waiting = next(r for r in _rows(aw) if r["id"] == row["id"])
    assert waiting["type"] == "review" and waiting["request"]["to"] == "Ren"
    left = aw.decide["worklist"]["left"]

    ren, rw, _ = happy_path.controller(
        store=adi.session.store, fabric=fabric, actor=REN
    )
    first = _rows(rw)[0]
    assert first["type"] == "review" and first["mine"] and first["gid"] == row["gid"]
    assert rw.decide["worklist"]["left"] == left  # a review is not a decision left
    revision = rw.plan["revision"]
    ren.handle(
        {
            "action": "ask_answer",
            "ask_id": first["request"]["id"],
            "ask_label": "Sales > lh_sales",
        }
    )
    assert rw.plan["revision"] == revision
    assert not any(r["type"] == "review" for r in _rows(rw))
    adi.handle({"action": "poll_reviews"})
    answer = aw.decide["worklist"]["asks"]["answered"][0]["answer"]
    assert answer["by"] == "Ren" and answer["action"] == "confirmed"


def test_one_applied_operation_can_be_asked_for_review_from_its_details():
    adi, aw, _ = happy_path.controller()
    op = next(r for r in adi.rows if r["status"] != "needs_decision")
    adi.handle(
        {
            "action": "ask",
            "op_id": op["op_id"],
            "person": REN,
            "mode": "review",
            "label": op["title"],
            "value": {"kind": "current"},
            "value_label": op.get("destination_label"),
        }
    )
    review = next(r for r in _rows(aw) if r["id"] == f"op.{op['op_id']}")
    assert review["type"] == "review" and review["op_id"] == op["op_id"]


def test_accepting_a_suggestion_says_what_it_decides():
    adi, aw, _ = happy_path.controller()
    row = next(r for r in _rows(aw) if r["type"] == "dest" and r["label"] == "Sales")
    rec = row["rec"]
    PurviewToFabricSession(adi.session).propose(
        [
            {
                "intent": "destination",
                "group": row["gid"],
                "value": {
                    "workspace": {"id": rec["workspace"]["id"]},
                    "lakehouse": {"id": rec["lakehouse"]["id"]},
                },
            }
        ],
        "Land Sales",
    )
    adi.handle({"action": "poll_reviews"})
    (change,) = adi._lists["suggestions"]
    assert change["covers"] == {
        "count": 5,
        "text": "4 shortcuts and 1 mirrored database",
    }
    assert aw.suggestions["proposals"][0]["covers"] == change["covers"]["text"]
