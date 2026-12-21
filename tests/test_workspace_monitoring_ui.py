import pandas as pd
import pytest

from sempy_labs import _workspace_monitoring_ui as monitoring_ui


@pytest.fixture
def monitoring(monkeypatch):
    calls = {}

    def query(query, workspace):
        calls.update(query=query, workspace=workspace)
        if "result" not in calls:
            raise ValueError("'Monitoring KQL database' is not a valid KQLDatabase.")
        return calls["result"]

    monkeypatch.setattr("sempy_labs._kusto.query_workspace_monitoring", query)
    monkeypatch.setattr(
        monitoring_ui.ui,
        "_picker_items_from_api",
        lambda url: [{"id": "AB-12", "name": "Sales report"}],
    )
    return calls


def test_queries_are_cleaned_and_reports_resolved(monitoring):
    monitoring["result"] = pd.DataFrame(
        {
            "Query": ["EVALUATE {1}\n[WaitTime: 0 ms]", "", "DEFINE VAR x = 1"],
            "Executions": [3, 1, 2],
            "Failures": [2, 0, float("nan")],
            "AvgDurationMs": [12.5, 1.0, float("nan")],
            "Timestamp": ["2026-12-16T07:00:00Z", None, None],
            "DurationMs": [20, 1, 5],
            "CpuTimeMs": [16, 0, None],
            "ExecutingUser": ["a@contoso.com", "", None],
            "ReportId": ["ab-12", "", "zz"],
            "VisualId": ["v1", "", ""],
        }
    )
    result = monitoring_ui.read_monitoring_queries("ws", "Sales", "7d", 999)

    assert monitoring["workspace"] == "ws"
    assert "ago(7d)" in monitoring["query"] and "top 200 " in monitoring["query"]
    assert result["enabled"] and result["grouped"]
    first, second = result["rows"]
    assert first["query"] == "EVALUATE {1}"
    assert first["tokens"][0] == {"text": "EVALUATE", "kind": "keyword"}
    assert (first["report"], first["visualId"], first["executions"]) == (
        "Sales report",
        "v1",
        3,
    )
    assert first["failures"] == 2 and second["failures"] == 0
    assert second["avgMs"] is None and second["cpuMs"] is None
    assert second["user"] == "" and second["report"] == ""


def test_disabled_monitoring_is_reported_not_raised(monitoring):
    result = monitoring_ui.read_monitoring_queries("ws", "Sales", grouped=False)
    assert result == {"grouped": False, "range": "1d", "enabled": False, "rows": []}


def test_kql_rejects_unknown_ranges_and_escapes_the_model_name():
    with pytest.raises(ValueError):
        monitoring_ui.monitoring_queries_kql("Sales", "1d | take 1")
    kql = monitoring_ui.monitoring_queries_kql('Sa"les\\', grouped=False)
    assert 'ItemName == "Sa\\"les\\\\"' in kql
    assert "summarize" not in kql
    assert "Failures = toint(Failed)" in kql
    assert "Failures = countif(Failed)" in monitoring_ui.monitoring_queries_kql("Sales")
