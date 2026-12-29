"""Every action ends: a time limit stops a stuck step with a clear error, and long
steps report their stages (seen in Fabric: a decision ran for ten minutes with no
update and never finished)."""

import time

import pytest

from sempy_labs.migration._purview_to_fabric._watchdog import (
    ActionTimedOut,
    time_limit,
)
from tests.purview_to_fabric.test_decide import _controller


def _statuses(controller):
    seen = []
    real = controller._status

    def record(message, kind="info"):
        seen.append((kind, message))
        real(message, kind)

    controller._status = record
    return seen


def test_a_decision_reports_its_stages_and_ends_with_its_own_message():
    controller, widget, session, _ = _controller()
    seen = _statuses(controller)
    op = next(r["op_id"] for r in controller.rows if r["status"] == "ready")
    controller.handle(
        {"action": "decide", "subject": op, "aspect": "wave", "value": "W1", "seq": 1}
    )
    messages = [m for _, m in seen]
    for stage in (
        "Reading changes others recorded\u2026",
        "Updating the plan for what changed\u2026",
        "Saving to the migration state\u2026",
    ):
        assert stage in messages
    assert widget.status["kind"] == "success" and widget.done["ok"]
    assert session.progress is None


def test_a_stage_message_never_stays_after_a_step_without_its_own():
    controller, widget, session, _ = _controller()
    before = widget.status
    controller.load_connections = lambda data: session._stage("Reading connections")
    controller.handle({"action": "load_connections", "seq": 2})
    assert widget.status is before


def test_a_stuck_step_is_stopped_with_a_clear_error_and_the_tool_stays_usable():
    controller, widget, session, _ = _controller()
    controller.time_limits = {"decide": 0.3}
    real = session._replan

    def stuck():
        session._stage("Planning every operation again")
        while True:
            time.sleep(0.01)

    session._replan = stuck
    op = next(r["op_id"] for r in controller.rows if r["status"] == "ready")
    started = time.monotonic()
    controller.handle(
        {"action": "decide", "subject": op, "aspect": "wave", "value": "W2", "seq": 3}
    )
    assert time.monotonic() - started < 10
    assert widget.status["kind"] == "error"
    assert (
        "was stopped while: planning every operation again" in widget.status["message"]
    )
    assert widget.done == {"seq": 3, "action": "decide", "ok": False}
    assert widget.busy is False and session._plan_cache is None
    # What was recorded is kept, and the next step works.
    assert any(
        d["source_key"] == op and d["choice"] == "wave"
        for d in session.state.records("decisions")
    )
    session._replan = real
    controller.handle(
        {"action": "decide", "subject": op, "aspect": "wave", "value": "W3", "seq": 4}
    )
    assert widget.done["ok"] and widget.status["kind"] == "success"


def test_a_step_that_ends_in_time_is_never_interrupted_later():
    with time_limit(0.2):
        pass
    deadline = time.monotonic() + 0.5
    while time.monotonic() < deadline:
        sum(range(1000))


def test_the_limit_is_not_swallowed_by_best_effort_code():
    with pytest.raises(ActionTimedOut):
        with time_limit(0.2):
            while True:
                try:
                    time.sleep(0.01)
                except Exception:
                    pass
