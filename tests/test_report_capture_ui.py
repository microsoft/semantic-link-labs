import pandas as pd
import pytest

from sempy_labs import _report_capture_ui as capture_ui


def _logs(*rows):
    return pd.DataFrame(
        rows,
        columns=[
            "Event Class",
            "Event Subclass",
            "Text Data",
            "Request ID",
            "Duration",
            "Cpu Time",
        ],
    )


class FakeTrace:
    def __init__(self):
        self.logs = _logs()
        self.started = self.dropped = False

    def start(self):
        self.started = True

    def drop(self):
        self.dropped = True


@pytest.fixture
def traced(monkeypatch):
    trace, calls = FakeTrace(), {}

    class Connection:
        def create_trace(self, events):
            calls["events"] = sorted(events)
            return trace

        def disconnect_and_dispose(self):
            calls["disposed"] = True

    def evaluate_dax(**kwargs):
        # The warm-up query shows up in the trace.
        trace.logs = _logs(("QueryEnd", "", "EVALUATE {1}", "w", 1, 0))

    monkeypatch.setattr(
        "sempy.fabric.create_trace_connection", lambda **kw: Connection()
    )
    monkeypatch.setattr("sempy.fabric.evaluate_dax", evaluate_dax)
    monkeypatch.setattr(
        "sempy_labs.semantic_model._dax_perf._get_trace_logs", lambda t: t.logs
    )
    monkeypatch.setattr(
        "sempy_labs.report._generate_embed_token.generate_embed_token",
        lambda dataset_ids, report_ids: calls.update(
            token_for=(dataset_ids, report_ids)
        )
        or "tok",
    )
    monkeypatch.setattr(
        capture_ui, "_embed_url", lambda report: f"embed/{report['id']}"
    )
    monkeypatch.setattr(capture_ui.time, "sleep", lambda _: None)
    return trace, calls


def test_capture_collects_each_reports_queries_grouped_in_order(traced):
    trace, calls = traced
    capture = capture_ui.ReportQueryCapture("ds", "ws")
    payload = capture.start(
        [
            {
                "id": "r1",
                "name": "Sales",
                "workspace": "Finance",
                "workspaceId": "ws",
                "embedUrl": "u1",
            },
            {"id": "r2", "name": "Ops", "workspace": "Ops", "workspaceId": "ws2"},
        ]
    )
    assert payload["token"] == "tok" and calls["token_for"] == (["ds"], ["r1", "r2"])
    assert [r["embedUrl"] for r in payload["reports"]] == ["u1", "embed/r2"]
    assert calls["events"] == ["QueryEnd", "VertiPaqSEQueryEnd"] and trace.started

    trace.logs = pd.concat(
        [
            trace.logs,
            _logs(
                ("QueryEnd", "", "EVALUATE B", "1", 40, 30),
                ("VertiPaqSEQueryEnd", "", "", "2", 15, 0),
                ("QueryEnd", "", "EVALUATE A", "2", 20, 10),
            ),
        ],
        ignore_index=True,
    )
    assert capture.checkpoint(payload["nonce"], "Sales") == 2
    trace.logs = pd.concat(
        # The engine's wait-time suffix is dropped, so this is another run of B.
        [
            trace.logs,
            _logs(("QueryEnd", "", "EVALUATE B\n[WaitTime: 0 ms]", "3", 60, 50)),
        ],
        ignore_index=True,
    )
    assert capture.checkpoint(payload["nonce"], "Ops") == 1
    with pytest.raises(RuntimeError):
        capture.checkpoint("stale", "Ops")

    first, second = capture.finish()
    assert (
        first["query"],
        first["executions"],
        first["durationMs"],
        first["avgMs"],
    ) == ("EVALUATE B", 2, 60, 50)
    assert (first["cpuMs"], first["report"]) == (50, "Sales, Ops")
    assert (second["query"], second["executions"], second["report"]) == (
        "EVALUATE A",
        1,
        "Sales",
    )
    assert first["tokens"][0] == {"text": "EVALUATE", "kind": "keyword"}
    assert trace.dropped and calls["disposed"] and not capture.active


def test_failed_start_releases_the_trace(traced, monkeypatch):
    trace, calls = traced
    monkeypatch.setattr(
        "sempy_labs.report._generate_embed_token.generate_embed_token",
        lambda **kw: None,
    )
    capture = capture_ui.ReportQueryCapture("ds", "ws")
    with pytest.raises(RuntimeError, match="embed token"):
        capture.start(
            [{"id": "r1", "name": "Sales", "workspaceId": "ws", "embedUrl": "u"}]
        )
    assert not capture.active


def test_reports_from_every_workspace_are_listed_once(monkeypatch):
    monkeypatch.setattr(
        "sempy_labs.semantic_model._find_unused_objects._list_downstream_reports",
        lambda ds, ws: [
            {"id": "R1", "name": "Sales", "workspace": "Finance", "workspace_id": "ws"},
            {"id": "r2", "name": "Board", "workspace": "Exec", "workspace_id": "ws2"},
        ],
    )
    monkeypatch.setattr(
        "sempy_labs.semantic_model._dax_perf._list_reports_for_capture",
        lambda ds, ws: [
            {"id": "r1", "name": "Sales", "embed_url": "https://embed/r1"},
            {"id": "r3", "name": "Draft", "embed_url": "https://embed/r3"},
        ],
    )
    reports = capture_ui.list_capture_reports("ds", "ws", "Finance")
    assert [(r["name"], r["workspace"], r["embedUrl"]) for r in reports] == [
        ("Board", "Exec", ""),
        ("Draft", "Finance", "https://embed/r3"),
        ("Sales", "Finance", "https://embed/r1"),
    ]
