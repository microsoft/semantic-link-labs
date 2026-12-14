"""Notebook actions keep incidental dependency output in diagnostics."""

import json
import logging
import sys
import threading
import warnings

import pytest

from sempy_labs.migration._purview_to_fabric import _timings, _widget
from sempy_labs.migration._purview_to_fabric._quiet import capture_output, quiet_output
from tests.purview_to_fabric import fakes
from tests.purview_to_fabric.test_widget import _stand_in


def test_main_widget_actions_do_not_print_or_log_at_info(monkeypatch, capsys, caplog):
    """Exercise the real fake-backed flow with noisy dependency output at each step."""

    widget = _stand_in()
    fabric = fakes.FakeFabric()
    session, _ = fakes.make_session(fabric=fabric, fabric_assets=True)
    controller = _widget.MigrationController(
        widget, lambda form: session, lambda: [], lambda ws: []
    )
    original = controller._handle

    def noisy_action(data):
        print(f"stdout from {data['action']}")
        print("password=synthetic-secret", file=sys.stderr)
        warnings.warn("dependency warning", UserWarning)
        _timings.message("diagnostic timing message")
        return original(data)

    monkeypatch.setattr(controller, "_handle", noisy_action)
    caplog.set_level(logging.INFO)
    # Pre-bound handlers (as used in Fabric) must not receive timing INFO records.
    handler = logging.StreamHandler(sys.stderr)
    root = logging.getLogger()
    root.addHandler(handler)
    try:
        controller.handle(
            {
                "action": "connect",
                "form": {"purview_account": fakes.ACCOUNT, "lakehouse_id": "lh"},
            }
        )
        controller.handle({"action": "inventory"})
        controller.handle({"action": "plan"})
        controller.handle({"action": "policy_adopt", "profile": "microsoft-default"})
        controller.handle(
            {
                "action": "decide",
                "subject": "tag|pii",
                "aspect": "include",
                "value": False,
            }
        )
        controller.handle({"action": "approve"})
        controller.handle({"action": "execute"})
        while widget.execution.get("running"):
            controller.handle({"action": "execute_continue"})
        description = f"item_description|{fakes.WS_SALES}/{fakes.ITEM_LH}"
        controller.handle({"action": "undo_plan", "task_ids": [description]})
        undo = controller._lists["undo"][0]
        assert undo["status"] == "ready"
        controller.handle(
            {
                "action": "undo_approve",
                "fingerprints": {undo["op_id"]: undo["fingerprint"]},
            }
        )
        controller.handle({"action": "undo_execute"})
    finally:
        root.removeHandler(handler)

    assert "1 reversed" in widget.status["message"]
    assert capsys.readouterr() == ("", "")
    assert not [r for r in caplog.records if r.levelno >= logging.INFO]
    diagnostics = json.loads(widget.diagnostics)["action_output"]
    captured = json.dumps(diagnostics)
    assert "stdout from connect" in captured
    assert "UserWarning: dependency warning" in captured
    assert "synthetic-secret" not in captured
    assert "<redacted>" in captured
    # Explicit support reports still print, including the captured diagnostics.
    report = _timings.report(1)
    assert "undo_execute" in report and "dependency warning" in report
    assert capsys.readouterr().out.strip() == report


def test_capture_restores_streams_and_warnings_after_failure(capsys):
    original = (sys.stdout, sys.stderr, warnings.showwarning, list(warnings.filters))
    with pytest.raises(RuntimeError, match="action failed"):
        with capture_output() as output:
            print("before failure")
            warnings.warn("warning before failure")
            raise RuntimeError("action failed")
    assert (sys.stdout, sys.stderr, warnings.showwarning, warnings.filters) == original
    assert capsys.readouterr() == ("", "")
    assert "before failure" in output.diagnostic()
    assert "warning before failure" in output.diagnostic()


def test_capture_bounds_and_redacts_diagnostics():
    with capture_output() as output:
        print("password=synthetic-secret")
        sys.stderr.write("x" * output.limit + "password=another-secret")
    diagnostic = output.diagnostic()
    assert len(output.getvalue()) == output.limit
    assert "synthetic-secret" not in diagnostic and "another-secret" not in diagnostic
    assert "<redacted>" in diagnostic and "[Further output omitted]" in diagnostic


def test_dependency_handler_bound_during_capture_still_works_afterward(capsys):
    """A retained dependency handler must not write into a detached buffer."""

    with capture_output() as output:
        handler = logging.StreamHandler(sys.stderr)
        handler.emit(
            logging.makeLogRecord({"msg": "captured", "levelno": logging.INFO})
        )
    handler.emit(logging.makeLogRecord({"msg": "visible", "levelno": logging.WARNING}))
    assert capsys.readouterr() == ("", "visible\n")
    assert output.diagnostic().strip() == "captured"


def test_background_helper_outliving_capture_restores_both_streams(capsys):
    """A late worker exit must not restore the action's now-detached buffer."""

    original = (sys.stdout, sys.stderr)
    entered, leave = threading.Event(), threading.Event()

    def helper():
        with quiet_output():
            print("helper during action")
            entered.set()
            leave.wait()
            print("helper after action")

    worker = threading.Thread(target=helper)
    try:
        with capture_output() as output:
            worker.start()
            assert entered.wait(5)
            print("action output")
    finally:
        leave.set()
        worker.join(5)
    assert not worker.is_alive()
    assert (sys.stdout, sys.stderr) == original
    assert capsys.readouterr() == ("", "")
    assert "helper during action" in output.diagnostic()
    assert "helper after action" not in output.diagnostic()
    print("still visible")
    assert capsys.readouterr().out == "still visible\n"


def test_failed_action_still_reports_error_in_widget(capsys):
    def factory(form):
        print("dependency failed")
        warnings.warn("dependency warning")
        raise ValueError("Cannot connect to this account")

    widget = _stand_in()
    controller = _widget.MigrationController(widget, factory, lambda: [], lambda ws: [])
    controller.handle(
        {
            "action": "connect",
            "form": {"purview_account": fakes.ACCOUNT, "lakehouse_id": "lh"},
            "seq": 1,
        }
    )
    assert capsys.readouterr() == ("", "")
    assert widget.status["kind"] == "error"
    assert "Cannot connect to this account" in widget.status["message"]
    assert not widget.done["ok"]
