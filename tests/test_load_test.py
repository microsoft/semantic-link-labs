import base64
import csv
import json
import threading
import time
from functools import partial
from pathlib import Path
from unittest.mock import Mock

import pytest

from sempy_labs.semantic_model import _load_test as lt
from sempy_labs.semantic_model import _load_test_engine as engine
from sempy_labs.semantic_model import _load_test_workload as workload


class FakeSession:
    """Stands in for an ADOMD.NET connection."""

    def __init__(self, server, connection_string):
        self.server, self.connection_string = server, connection_string
        self.cancelled = threading.Event()

    def execute(self, query, activity_id, skip_results):
        return self.server.execute(self, query, activity_id, skip_results)

    def query(self, text):
        return self.server.rows[text]

    def cancel(self):
        self.cancelled.set()

    def close(self):
        pass


class FakeServer:
    def __init__(self, latency=0.01, fail=None, rows=None):
        self.latency, self.fail = latency, fail or (lambda query, call: None)
        self.rows = rows or {}
        self.lock = threading.Lock()
        self.connections, self.calls, self.active, self.peak = [], [], {}, {}

    def connect(self, connection_string):
        with self.lock:
            self.connections.append(connection_string)
        return FakeSession(self, connection_string)

    def execute(self, session, query, activity_id, skip_results):
        key = session.connection_string
        with self.lock:
            self.calls.append((query, activity_id, skip_results))
            call = len(self.calls)
            self.active[key] = self.active.get(key, 0) + 1
            self.peak[key] = max(self.peak.get(key, 0), self.active[key])
        try:
            if session.cancelled.wait(self.latency):
                raise RuntimeError("The operation was cancelled.")
            error = self.fail(query, call)
            if error:
                raise RuntimeError(error)
            return 3
        finally:
            with self.lock:
                self.active[key] -= 1


def config(**overrides):
    values = dict(
        load_test_name="Baseline",
        target_workspace='Sales "EU"',
        target_dataset="Sales",
        users=[{"effectiveUserName": "a@contoso.com", "roles": "Readers,Sales"}],
        queries=["EVALUATE {1}", "EVALUATE {2}", "EVALUATE {3}"],
        target_replica="readonly",
        concurrent_users=2,
        duration_seconds=1,
        user_ramp_time_sec=0,
        concurrent_queries_per_user=2,
        pause_between_iterations_ms=20,
        pause_between_queries_ms=0,
        enable_tracing=False,
    )
    values.update(overrides)
    return engine.LoadTestConfig(**values)


def run(tmp_path, server, timeout=10, **overrides):
    test = engine.LoadTest(
        config(**overrides), tmp_path, "run.csv", connect=server.connect
    )
    test.start()
    assert test.join(timeout)
    return test


def test_activity_id_matches_dotnet_guid_layout_and_encodes_sequence():
    # Expected value produced by .NET's Guid(byte[]) for the same bytes.
    activity = engine.make_activity_id("run-x", 258)
    assert str(activity) == "4e7b3671-2e0c-4138-ab92-b08d00000102"
    assert int(str(activity).replace("-", "")[24:], 16) == 258


def test_connection_string_quotes_values_and_targets_replica():
    cfg = config()
    text = engine.build_connection_string(
        cfg.endpoint, cfg.target_dataset, cfg.users[0], "App/run"
    )
    assert (
        'Data Source="powerbi://api.powerbi.com/v1.0/myorg/Sales ""EU""?readonly"'
        in text
    )
    assert (
        'EffectiveUserName="a@contoso.com"' in text and 'Roles="Readers,Sales"' in text
    )
    assert "CustomData" not in text and 'Application Name="App/run"' in text


def test_engine_runs_closed_loop_and_writes_compatible_artifacts(tmp_path):
    server = FakeServer()
    test = run(
        tmp_path,
        server,
        users=[{"effectiveUserName": "a@contoso.com"}, {"customData": "EU"}],
    )

    assert test.phase == "Done" and test.error is None
    # The identity check (as the user, then without impersonation to list the
    # model's roles) plus two connections for each of the two users.
    assert len(server.connections) == 6
    assert all("?readonly" in c for c in server.connections)
    assert sum(test.run_id in c for c in server.connections) == 4
    # Each user keeps two queries in flight on its two connections.
    assert sorted(server.peak.values()) == [2, 2]

    with test.csv_path.open(newline="") as stream:
        assert stream.readline() == engine.EXECUTIONS_HEADER
        stream.seek(0)
        rows = list(csv.DictReader(stream))
    summary = test.summary
    assert (
        len(rows) == summary["totalExecutions"] == summary["successfulExecutions"] > 6
    )
    assert {(r["UserIndex"], r["UserEmail"]) for r in rows} == {
        ("0", "a@contoso.com"),
        ("1", "cd:EU"),
    }
    assert {r["RowCount"] for r in rows} == {"3"}
    seqs = sorted(int(r["QuerySeq"]) for r in rows)
    assert seqs == list(range(1, len(rows) + 1))
    assert {str(engine.make_activity_id(test.run_id, s)) for s in seqs} == {
        str(a) for _, a, _ in server.calls
    }
    full = json.loads(test.result_path.read_text())
    assert len(full["executions"]) == len(rows)
    assert {"duration", "perUser", "timeline", "qps"} <= set(full)

    result = test.result()
    assert result.returncode == 0 and result.error_envelope is None
    assert result.result_envelope["summary"] is summary
    snapshot = test.snapshot()
    assert snapshot["phase"] == "Done" and snapshot["successful"] == len(rows)
    assert {"qps", "inFlight", "activeUsers", "durationMsP95"} <= set(snapshot)


@pytest.mark.parametrize("policy", ["continue", "abort"])
def test_error_policy(tmp_path, policy):
    server = FakeServer(
        fail=lambda query, _: "Bad DAX" if query == "EVALUATE {2}" else None
    )
    test = run(tmp_path, server, error_policy=policy, duration_seconds=5)
    assert test.summary["failedExecutions"] >= 1
    if policy == "continue":
        assert test.phase == "Done" and test.summary["successfulExecutions"] > 0
    else:
        assert test.phase == "Failed" and "Bad DAX" in test.error
        assert test.result().error_envelope["message"] == test.error


def test_lost_connection_is_recorded_and_retried_once(tmp_path):
    server = FakeServer(
        fail=lambda _, call: (
            "The connection either timed out or was lost." if call == 1 else None
        )
    )
    test = run(tmp_path, server, concurrent_users=1, concurrent_queries_per_user=1)
    with test.csv_path.open(newline="") as stream:
        rows = list(csv.DictReader(stream))
    assert rows[0]["Outcome"] == "Error" and rows[1]["Outcome"] == "Success"
    assert rows[0]["QueryIndex"] == rows[1]["QueryIndex"] == "0"
    # The identity check (two connections), the user's connection and one reconnect.
    assert len(server.connections) == 4


def test_cancel_drains_and_abort_cancels_in_flight_commands(tmp_path):
    server = FakeServer(latency=30)
    test = engine.LoadTest(
        config(duration_seconds=60, concurrent_users=1, concurrent_queries_per_user=1),
        tmp_path,
        "run.csv",
        connect=server.connect,
    )
    test.start()
    while not server.calls:
        time.sleep(0.01)
    test.cancel()
    assert not test.join(0.2)
    test.abort()
    assert test.join(5)
    assert test.phase == "Cancelled" and test.result().returncode == 130


def test_no_connected_users_fails_with_connection_errors(tmp_path):
    def refuse(_):
        raise RuntimeError("Access denied password=secret")

    test = engine.LoadTest(config(), tmp_path, "run.csv", connect=refuse).start()
    assert test.join(5)
    assert test.phase == "Failed"
    assert "No users connected" in test.error and "Access denied" in test.error
    assert "secret" not in test.error


def test_trace_is_scoped_to_the_run_and_failures_are_warnings(tmp_path):
    server = FakeServer()
    traces = []

    def trace(connection_string, path):
        traces.append(connection_string)
        return Mock(events=0)

    test = engine.LoadTest(
        config(enable_tracing=True),
        tmp_path / "a",
        "run.csv",
        connect=server.connect,
        trace=trace,
    ).start()
    assert test.join(15)
    assert "?readonly" in traces[0] and test.application in traces[0]
    assert test.trace_path.read_text() == engine.TRACE_HEADER

    def broken(*_):
        raise RuntimeError("Trace permission required")

    test = engine.LoadTest(
        config(enable_tracing=True),
        tmp_path / "b",
        "run.csv",
        connect=server.connect,
        trace=broken,
    ).start()
    assert test.join(15)
    assert test.phase == "Done" and not test.trace_path.exists()
    assert "Trace permission required" in test.warnings[0]


def test_probe_reports_identity_and_lists_roles_without_impersonation():
    server = FakeServer(
        rows={
            engine._IDENTITY_QUERY: [["a@contoso.com", "EU"]],
            engine._ACTIVE_ROLES_QUERY: [
                ["Other", "X"],
                ["Sales", "Readers,CustomData=EU"],
            ],
            engine._MODEL_ROLES_QUERY: [["readers"], ["Admins"]],
        }
    )
    cfg = config()
    info = engine.probe_identity(
        cfg, {"effectiveUserName": "a@contoso.com"}, connect=server.connect
    )
    assert info["ok"] and info["userPrincipalName"] == "a@contoso.com"
    assert info["activeRoles"] == ["Readers"]
    assert info["modelRoles"] == ["Admins", "readers"]
    # Roles are listed on a connection without the impersonation.
    assert "EffectiveUserName" not in server.connections[1]

    server.rows[engine._ACTIVE_ROLES_QUERY] = [["Sales", "*,Readers"]]
    assert engine.probe_identity(cfg, {}, connect=server.connect)["activeRoles"] == [
        "*"
    ]


def test_performance_analyzer_export_keeps_visuals_and_warns_about_cache(capsys):
    def lifecycle(visual_id):
        return {
            "name": "Visual Container Lifecycle",
            "metrics": {
                "visualId": visual_id,
                "visualTitle": visual_id,
                "visualType": "card",
            },
        }

    export = "\ufeff" + json.dumps(
        {
            "version": "1",
            "events": [
                lifecycle("cached"),
                lifecycle("sales"),
                {"name": "Execute DAX Query", "metrics": {"QueryText": "EVALUATE {1}"}},
                {"name": "Execute DAX Query", "metrics": {"QueryText": "EVALUATE {2}"}},
            ],
        }
    )
    queries, visuals = workload.normalize_queries_with_visuals(export)
    assert queries == ["EVALUATE {1}", "EVALUATE {2}"]
    assert visuals[0]["visualId"] == "sales" and visuals[1] is None
    assert "cached" in capsys.readouterr().err

    jsonl = "\n".join(
        [
            json.dumps(
                {"eventClass": "QueryBegin", "cols": {"TextData": "EVALUATE {1}"}}
            ),
            json.dumps(
                {"eventClass": "QueryEnd", "cols": {"TextData": "EVALUATE {1}"}}
            ),
            "not json",
        ]
    )
    assert workload.normalize_queries_jsonl(jsonl) == (["EVALUATE {1}"], [None])
    assert workload.normalize_users(
        json.dumps(
            ["b@contoso.com", {"Roles": ["A", "B"], "CUSTOMDATA": "EU"}, {}, {"x": 1}]
        )
    ) == [
        {"effectiveUserName": "b@contoso.com", "customData": "", "roles": ""},
        {"effectiveUserName": "", "customData": "EU", "roles": "A,B"},
        {"effectiveUserName": "", "customData": "", "roles": ""},
    ]


def test_auto_discovery_ignores_the_users_file(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "builtin").mkdir()
    (tmp_path / "builtin" / "users.json").write_text('["a@contoso.com"]')
    (tmp_path / "builtin" / "workload.json").write_text('["EVALUATE {1}"]')
    queries, _, source = workload.load_queries(None, [], users_file="users.json")
    assert queries == ["EVALUATE {1}"] and "auto-discovered" in source
    (tmp_path / "builtin" / "more.jsonl").write_text("")
    with pytest.raises(FileNotFoundError, match="not found"):
        workload.load_queries("missing.json", [])
    assert workload.load_queries(None, [])[2] == "inline queries"


@pytest.fixture
def setup():
    return {
        "name": "Baseline",
        "workspace": "ws",
        "dataset": "ds",
        "identity": "current",
        "source": "dax",
        "queries": ["EVALUATE {1}", "EVALUATE {2}"],
        "concurrent_users": 2,
        "duration_seconds": 1,
        "user_ramp_time_sec": 0,
        "concurrent_queries_per_user": 2,
        "pause_between_iterations_ms": 20,
        "pause_between_queries_ms": 0,
        "tracing": False,
        "skip_results": True,
        "replica": "readonly",
        "policy": "abort",
        "save": False,
        "log_file": "test.csv",
        "log_folder": "",
        "user_number": 1,
    }


@pytest.mark.parametrize(
    "key,value",
    [
        ("concurrent_users", 0),
        ("duration_seconds", 1.5),
        ("user_ramp_time_sec", 31),
        ("pause_between_queries_ms", -1),
        ("log_file", "../test.csv"),
    ],
)
def test_rejects_invalid_setup_before_launch(setup, key, value, monkeypatch):
    monkeypatch.setattr(
        lt, "resolve_workspace_name_and_id", lambda _: ("Finance", "ws")
    )
    monkeypatch.setattr(lt, "resolve_dataset_name_and_id", lambda *_: ("Sales", "ds"))
    with pytest.raises(ValueError):
        lt._start({**setup, key: value}, False)


@pytest.fixture
def widget(monkeypatch, tmp_path, setup):
    display = Mock()
    monkeypatch.setattr("IPython.display.display", display)
    monkeypatch.setattr(
        lt, "resolve_workspace_name_and_id", lambda _: ("Finance", "ws")
    )
    monkeypatch.setattr(lt, "resolve_dataset_name_and_id", lambda *_: ("Sales", "ds"))
    monkeypatch.setattr(lt.ui, "list_picker_workspaces", lambda *_: [])
    monkeypatch.setattr(lt.ui, "list_picker_datasets", lambda *_: [])
    probe = Mock(return_value={"ok": True})
    monkeypatch.setattr(lt, "probe_identity", probe)
    server = FakeServer()
    monkeypatch.setattr(
        lt, "LoadTest", partial(engine.LoadTest, connect=server.connect)
    )
    monkeypatch.setattr(lt._Run, "charts", lambda self: {"time": [0]})
    lt.load_test("Sales")
    view = display.call_args.args[0]
    setup["log_folder"] = str(tmp_path)

    def send(action, data=None):
        view.pending_action = {"action": action, "data": data or {}}
        view.run += 1
        return view.reply

    def finish(timeout=10):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            reply = send("poll")
            if "report" in reply:
                return reply
            time.sleep(0.05)
        raise AssertionError("The run did not finish.")

    send.view, send.finish, send.server, send.probe = view, finish, server, probe
    return send


def test_widget_needs_no_install_and_runs_in_process(widget, setup):
    assert "install" not in widget.view.initial
    started = widget("start", setup)
    # The first identity is checked by the engine, so the start doesn't wait.
    assert started["running"] and "probe" not in started
    assert "Stop" in widget("start", setup)["error"]
    reply = widget.finish()
    assert reply["metrics"]["probe"]["ok"]
    cfg = widget.probe.call_args.args[0]
    assert cfg.target_workspace == "Finance" and cfg.error_policy == "abort"
    assert cfg.skip_results and not cfg.enable_tracing
    report = reply["report"]
    assert not reply["running"] and report["phase"] == "Completed"
    assert report["summary"]["successfulExecutions"] > 0
    assert report["charts"] == {"time": [0]}
    assert all(call[2] for call in widget.server.calls)
    assert set(report["files"]) == {"test.csv", "test.log", "result.json"}
    download = widget("download", {"name": "test.csv", "offset": 0})
    assert base64.b64decode(download["chunk"]).startswith(b"RunId,UserIndex")
    assert "error" in widget("download", {"name": "../other.csv", "offset": 0})


def test_identity_check_uses_the_selected_identity(widget, setup):
    setup.update(
        identity="inline",
        users_json='["a@contoso.com", {"roles": "Sales"}]',
        user_number=2,
    )
    reply = widget("probe", setup)
    assert reply["probe"]["userIndex"] == 1
    assert widget.probe.call_args.args[1] == {
        "effectiveUserName": "",
        "customData": "",
        "roles": "Sales",
    }
    setup["user_number"] = 3
    assert "1 to 2" in widget("probe", setup)["error"]


def test_stop_drains_only_the_active_run(widget, setup):
    widget("start", {**setup, "duration_seconds": 60})
    stopped = widget("stop")
    assert stopped["stopping"]
    # A run stopped while preparing can finish within the stop reply.
    report = stopped.get("report") or widget.finish()["report"]
    assert report["phase"] == "Stopped"


def test_uploaded_visuals_reach_delta_and_failures_stay_visible(
    widget, setup, monkeypatch
):
    export = {
        "events": [
            {"name": "Visual Container Lifecycle", "metrics": {"visualId": "visual"}},
            {"name": "Execute DAX Query", "metrics": {"QueryText": "EVALUATE {1}"}},
        ]
    }
    setup.update(
        source="upload",
        filename="report.json",
        content=json.dumps(export),
        save=True,
        destination="other",
        lakehouse="History",
        schema="",
    )
    lakehouse = Mock(sql_endpoint_id=None, abfss="abfss://lake")
    resolve = Mock(return_value=lakehouse)
    monkeypatch.setattr(
        "sempy_labs.semantic_model._load_test_persist.resolve_lakehouse", resolve
    )
    persisted = []

    def persist(run, result):
        persisted.append((run.visuals, result.run_id, Path(result.csv_path).exists()))
        raise RuntimeError("Write denied")

    monkeypatch.setattr(lt._Run, "persist", persist)
    assert widget("start", setup)["visuals"] == 1
    resolve.assert_called_once_with("History", "other", None)
    report = widget.finish()["report"]
    assert persisted == [
        (
            [{"visualId": "visual", "visualTitle": "", "visualType": ""}],
            report["runId"],
            True,
        )
    ]
    assert report["phase"] == "Completed"
    assert "Write denied" in report["warnings"][0]


def test_widget_close_aborts_a_run_that_does_not_drain(widget, setup, monkeypatch):
    widget.server.latency = 60
    monkeypatch.setattr(lt, "_STOP_GRACE_SECONDS", 0.2)
    threads = []
    real_thread = threading.Thread

    def thread(*args, **kwargs):
        created = real_thread(*args, **kwargs)
        threads.append(created)
        return created

    widget("start", {**setup, "duration_seconds": 60})
    while not widget.server.calls:
        time.sleep(0.01)
    monkeypatch.setattr(lt.threading, "Thread", thread)
    widget.view.close()
    threads[0].join(timeout=10)
    assert not threads[0].is_alive()


def test_format_dax_keeps_blank_queries_and_returns_tokens(widget, monkeypatch):
    calls = []

    def fake_format(expressions):
        expressions = [expressions] if isinstance(expressions, str) else expressions
        calls.append(list(expressions))
        return [e.upper() for e in expressions]

    monkeypatch.setattr("sempy_labs._daxformatter._format_dax", fake_format)
    reply = widget("format", {"queries": ["evaluate {1}", "  ", "evaluate {2}"]})
    assert reply["queries"] == ["EVALUATE {1}", "  ", "EVALUATE {2}"]
    assert calls == [["evaluate {1}", "evaluate {2}"]]
    assert reply["tokens"][0][0] == {"text": "EVALUATE", "kind": "keyword"}
    assert reply["tokens"][1] == [{"text": "  ", "kind": ""}]


def test_format_dax_names_queries_the_formatter_rejects(widget, monkeypatch):
    def fake_format(expressions):
        expressions = [expressions] if isinstance(expressions, str) else expressions
        # The formatter drops expressions with syntax errors.
        return [e.upper() for e in expressions if "(" not in e]

    monkeypatch.setattr("sempy_labs._daxformatter._format_dax", fake_format)
    reply = widget(
        "format", {"queries": ["evaluate {1}", "evaluate ROW(", "evaluate {2}"]}
    )
    assert "could not format query 2" in reply["error"]


def test_dax_is_highlighted_outside_the_action_queue(widget):
    run = widget.view.run
    widget.view.highlight_request = {"seq": 3, "items": {"7": "EVALUATE {1}"}}
    assert widget.view.run == run
    highlights = widget.view.highlights
    assert highlights["seq"] == 3
    assert "".join(span["text"] for span in highlights["items"]["7"]) == "EVALUATE {1}"


def test_chart_series_share_a_time_axis_and_include_engine_cpu(tmp_path):
    from sempy_labs.semantic_model._load_test_charts import run_series

    csv_path = tmp_path / "run.csv"
    rows = [engine.EXECUTIONS_HEADER.strip()]
    # 12 s run -> 1 s buckets; bucket 2 has no successes.
    for start, outcome, duration, users in [
        (100, "Success", 40, 1),
        (900, "Success", 60, 2),
        (1500, "Error", 5, 2),
        (2500, "Error", 7, 3),
        (11500, "Success", 30, 3),
    ]:
        stamp = f"2026-01-01T00:00:{start // 1000:02d}.{start % 1000:03d}Z"
        rows.append(
            f"run,0,,0,1,1,{stamp},{stamp},{start},{duration},{outcome},1,-1,,{users}"
        )
    csv_path.write_text("\n".join(rows) + "\n")
    trace_path = tmp_path / "run.trace.csv"
    metrics = json.dumps({"totalCpuTimeMs": 500, "durationMs": 1000}).replace('"', '""')
    trace_path.write_text(
        engine.TRACE_HEADER
        + f'run,2026-01-01T00:00:02.000Z,ExecutionMetrics,0,0,,,,r,a,,"{metrics}"\n'
    )

    series = run_series(csv_path, trace_path)
    assert series["bucketSeconds"] == 1 and series["time"][:3] == [0, 1, 2]
    assert (
        series["meanMs"][0] == 50
        and series["minMs"][0] == 40
        and series["maxMs"][0] == 60
    )
    assert series["meanMs"][2] is None and series["errorQps"][1:3] == [1, 1]
    assert series["successQps"][0] == 2 and series["activeUsers"][2] == 3
    # The last bucket is half a second wide.
    assert series["successQps"][-1] == 2
    assert series["cpu"]["peak"] == 0.5 and series["cpu"]["throttlePerSecond"] is None


def _fake_lakehouse_api(monkeypatch, default_schema, schemas=()):
    import sempy_labs._helper_functions as helpers

    class Response:
        def __init__(self, body):
            self.body = body

        def json(self):
            return self.body

    def api(request, client="fabric"):
        if client == "onelake":
            return Response({"schemas": [{"name": n} for n in schemas]})
        properties = {"sqlEndpointProperties": {"id": "sql"}}
        if default_schema:
            properties["defaultSchema"] = default_schema
        return Response({"properties": properties})

    monkeypatch.setattr(helpers, "_base_api", api)
    monkeypatch.setattr(
        helpers, "resolve_workspace_name_and_id", lambda w: ("Finance", "ws")
    )
    monkeypatch.setattr(helpers, "resolve_workspace_id", lambda w: "ws")
    monkeypatch.setattr(
        helpers, "resolve_lakehouse_name_and_id", lambda lakehouse, w: ("History", "lh")
    )


@pytest.mark.parametrize(
    "default_schema,requested,expected",
    [
        ("", "sales", ""),
        ("dbo", None, "dbo"),
        ("other", "", "dbo"),
        ("dbo", "loadtests", "loadtests"),
    ],
)
def test_destination_schema_only_applies_to_schema_enabled_lakehouses(
    monkeypatch, default_schema, requested, expected
):
    from sempy_labs.semantic_model._load_test_persist import resolve_lakehouse

    _fake_lakehouse_api(monkeypatch, default_schema)
    info = resolve_lakehouse("lh", "ws", requested)
    assert info.schema == expected
    assert info.table_base.endswith("/Tables" + (f"/{expected}" if expected else ""))


def test_lakehouse_info_lists_schemas_for_schema_enabled_lakehouses(
    widget, monkeypatch
):
    _fake_lakehouse_api(monkeypatch, "dbo", ["sales", "dbo"])
    reply = widget("lakehouse_info", {"destination": "ws", "lakehouse_id": "lh"})
    assert reply["schemaEnabled"] and reply["schemas"] == ["dbo", "sales"]
    _fake_lakehouse_api(monkeypatch, "")
    reply = widget("lakehouse_info", {"destination": "ws", "lakehouse_id": "lh"})
    assert reply["schemaEnabled"] is False and reply["schemas"] == []


def test_uploaded_users_file_is_used_instead_of_a_path(setup):
    setup.update(
        identity="file",
        users_file="",
        users_content='["a@contoso.com", {"roles": ["Sales"]}]',
    )
    assert lt._users(setup) == [
        {"effectiveUserName": "a@contoso.com", "customData": "", "roles": ""},
        {"effectiveUserName": "", "customData": "", "roles": "Sales"},
    ]


def test_model_roles_are_listed_or_explained(widget, monkeypatch):
    import pandas as pd
    import sempy.fabric as fabric

    monkeypatch.setattr(
        fabric,
        "get_roles",
        lambda **_: pd.DataFrame({"Role": ["sales", "Admins", "sales"]}),
    )
    reply = widget("roles", {"workspace": "ws", "dataset": "ds"})
    assert reply["roles"] == ["Admins", "sales"] and "error" not in reply

    def denied(**_):
        raise RuntimeError("Write permission required")

    monkeypatch.setattr(fabric, "get_roles", denied)
    reply = widget("roles", {"workspace": "ws", "dataset": "ds"})
    assert reply["roles"] is None and "Write permission" in reply["rolesError"]
    assert "error" not in reply


def test_list_without_destination_keeps_the_lakehouse_selection(widget):
    reply = widget("list", {"workspace": "ws", "destination": ""})
    assert "lakehouses" not in reply and "models" in reply


def test_unsupported_trace_column_is_parsed_from_the_service_error():
    wanted = {136: ("ExecutionMetrics", [0, 2, 28])}
    message = (
        "The event Id=136 does not contain the column Id=2. Please refer to "
        "product documentation for a list of available event columns."
    )
    assert engine._unsupported_trace_column(message, wanted) == (136, 2)
    # Pairs that weren't requested, or other errors, are not retried.
    assert (
        engine._unsupported_trace_column(message.replace("Id=2", "Id=5"), wanted)
        is None
    )
    assert engine._unsupported_trace_column("Access denied", wanted) is None


def test_monitoring_selection_becomes_the_workload(setup):
    setup.update(
        source="monitoring",
        monitoring=[
            {"query": "EVALUATE {1}", "visualId": "v1"},
            {"query": "EVALUATE {2}", "visualId": ""},
        ],
    )
    queries, visuals, source = lt._scenario(setup)
    assert queries == ["EVALUATE {1}", "EVALUATE {2}"]
    assert visuals == [{"visualId": "v1", "visualTitle": "", "visualType": ""}, None]
    assert source == "workspace monitoring"
    setup["monitoring"] = []
    with pytest.raises(ValueError, match="Select at least one query"):
        lt._scenario(setup)


def test_widget_reads_workspace_monitoring_for_the_model(widget, monkeypatch):
    calls = []

    def read(*args):
        calls.append(args)
        return {"enabled": True, "rows": []}

    monkeypatch.setattr(lt.monitoring_ui, "read_monitoring_queries", read)
    send = widget
    reply = send(
        "monitoring",
        {
            "workspace": "ws",
            "dataset": "ds",
            "dataset_name": "Sales",
            "range": "3d",
            "top": 20,
            "grouped": False,
        },
    )
    assert calls == [("ws", "Sales", "3d", 20, False)]
    assert reply["dataset"] == "ds" and reply["monitoring"]["enabled"]


class QuerySession:
    """ADOMD stand-in whose Cancel only affects the running command."""

    def __init__(self):
        self.stop, self.running, self.closed = (
            threading.Event(),
            threading.Event(),
            False,
        )

    def execute(self, query, activity_id, skip_results):
        if query == "slow":
            self.running.set()
            if self.stop.wait(5):
                self.stop.clear()
                raise RuntimeError("The operation was cancelled.")
        if query == "bad":
            raise RuntimeError("Syntax error at token 'X'")
        return 2

    def cancel(self):
        self.stop.set()

    def close(self):
        self.closed = True


def _wait(predicate, timeout=5):
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline
        time.sleep(0.01)


def test_query_run_reports_each_query_and_cancels_running_and_queued():
    session = QuerySession()
    items = [
        {"key": k, "label": k.title(), "query": q}
        for k, q in (
            ("ok", "EVALUATE {1}"),
            ("bad", "bad"),
            ("slow", "slow"),
            ("later", "EVALUATE {2}"),
        )
    ]
    run = lt._QueryRun(config(), items, connect=lambda _: session)
    assert session.running.wait(5)
    run.cancel("later")
    run.cancel("slow")
    _wait(lambda: not run.active)
    status = {item["key"]: item for item in run.status()["items"]}
    assert status["ok"]["status"] == "succeeded" and status["ok"]["rows"] == 2
    assert (
        status["bad"]["status"] == "failed" and "Syntax error" in status["bad"]["error"]
    )
    assert status["slow"]["status"] == "cancelled" and "error" not in status["slow"]
    assert status["later"]["status"] == "cancelled"
    _wait(lambda: session.closed)
    assert not run.status()["active"]


def test_query_run_finishes_before_the_session_closes():
    release = threading.Event()

    class SlowClose(QuerySession):
        def close(self):
            release.wait(5)
            super().close()

    session = SlowClose()
    items = [{"key": "a", "label": "A", "query": "EVALUATE {1}"}]
    run = lt._QueryRun(config(), items, connect=lambda _: session)
    _wait(lambda: not run.status()["active"])
    assert run.status()["items"][0]["status"] == "succeeded" and not session.closed
    release.set()
    _wait(lambda: session.closed)


def test_query_run_fails_every_query_when_it_cannot_connect():
    calls = []

    def connect(connection_string):
        calls.append(connection_string)
        raise RuntimeError("Access denied")

    items = [
        {"key": str(i), "label": str(i), "query": "EVALUATE {1}"} for i in range(3)
    ]
    run = lt._QueryRun(config(), items, connect=connect)
    _wait(lambda: not run.active)
    assert len(calls) == 1 and "a@contoso.com" in calls[0]
    assert {(i["status"], i["error"]) for i in run.status()["items"]} == {
        ("failed", "Access denied")
    }


def test_widget_runs_queries_in_the_background(widget, setup, monkeypatch):
    session = QuerySession()
    monkeypatch.setattr(
        lt, "_QueryRun", partial(lt._QueryRun, connect=lambda _: session)
    )
    send = widget
    reply = send(
        "query_run",
        {**setup, "items": [{"key": "e1", "label": "Query 1", "query": "slow"}]},
    )
    assert reply["queryRun"]["active"] and reply["queryRun"]["items"][0]["key"] == "e1"
    assert session.running.wait(5)
    assert "Wait for the running queries" in send("start", setup)["error"]
    assert send("query_cancel", {"key": "e1"})["queryRun"]["items"][0]["key"] == "e1"
    _wait(lambda: not send("query_poll")["queryRun"]["active"])
    assert send("query_poll")["queryRun"]["items"][0]["status"] == "cancelled"
    # Without editor items the workload's own queries run.
    reply = send("query_run", setup)
    assert [item["key"] for item in reply["queryRun"]["items"]] == ["q1", "q2"]


def test_repeated_query_runs_resolve_the_model_once(widget, setup, monkeypatch):
    calls = []
    monkeypatch.setattr(
        lt, "resolve_dataset_name_and_id", lambda *a: calls.append(a) or ("Sales", "ds")
    )
    monkeypatch.setattr(
        lt, "_QueryRun", partial(lt._QueryRun, connect=lambda _: QuerySession())
    )
    send = widget
    for _ in range(2):
        send(
            "query_run",
            {
                **setup,
                "items": [{"key": "e1", "label": "Query 1", "query": "EVALUATE {1}"}],
            },
        )
        _wait(lambda: not send("query_poll")["queryRun"]["active"])
    assert len(calls) == 1


def test_report_capture_selection_becomes_the_workload(setup):
    setup.update(
        source="report", report_queries=[{"query": "EVALUATE {1}", "visualId": ""}]
    )
    queries, visuals, source = lt._scenario(setup)
    assert (queries, visuals, source) == (["EVALUATE {1}"], [None], "report capture")
    setup["report_queries"] = []
    with pytest.raises(ValueError, match="Capture queries from a report"):
        lt._scenario(setup)


def test_widget_captures_report_queries(widget, setup, monkeypatch):
    started = []

    class Capture:
        active = True

        def __init__(self, dataset, workspace):
            self.target = (dataset, workspace)

        def start(self, reports):
            started.append((self.target, reports))
            return {"nonce": "n", "token": "t", "reports": reports}

        def checkpoint(self, nonce, report_name):
            return 2

        def finish(self):
            self.active = False
            return [{"query": "EVALUATE {1}"}]

        def stop(self):
            self.active = False

    monkeypatch.setattr(
        lt.capture_ui,
        "list_capture_reports",
        lambda ds, ws, name: [
            {"id": "r1", "name": "Sales"},
            {"id": "r2", "name": "Ops"},
        ],
    )
    monkeypatch.setattr(lt.capture_ui, "ReportQueryCapture", Capture)
    send = widget
    assert (
        len(send("capture_reports", {"workspace": "ws", "dataset": "ds"})["reports"])
        == 2
    )
    reply = send(
        "capture_start", {"workspace": "ws", "dataset": "ds", "reports": ["r2", "gone"]}
    )
    assert started == [(("ds", "ws"), [{"id": "r2", "name": "Ops"}])]
    assert reply["payload"]["nonce"] == "n"
    assert "report capture" in send("start", setup)["error"]
    assert (
        send("capture_checkpoint", {"nonce": "n", "report_name": "Ops"})["count"] == 2
    )
    assert send("capture_finish", {"dataset": "ds"})["rows"] == [
        {"query": "EVALUATE {1}"}
    ]
    assert "error" in send("capture_checkpoint", {"nonce": "n", "report_name": "Ops"})


def test_finished_runs_can_be_reopened_with_their_files(widget, setup):
    widget("start", setup)
    first = widget.finish()
    widget("start", {**setup, "name": "Peak", "log_file": "peak.csv"})
    second = widget.finish()
    runs = widget.view.past_runs
    assert [r["name"] for r in runs] == ["Peak", "Baseline"]
    assert [r["runId"] for r in runs] == [second["runId"], first["runId"]]
    assert runs[1]["phase"] == "Completed" and runs[1]["users"] == 2
    view = widget("run_view", {"runId": first["runId"]})["view"]
    assert view["report"]["summary"]["successfulExecutions"] > 0
    assert view["start"]["queries"] == 2 and view["start"]["probe"]["ok"]
    # Each run keeps its own files.
    download = widget(
        "download", {"runId": first["runId"], "name": "test.csv", "offset": 0}
    )
    assert download["runId"] == first["runId"] and download["chunk"]
    assert "error" in widget(
        "download", {"runId": second["runId"], "name": "test.csv", "offset": 0}
    )


def test_tokens_are_fetched_on_the_creating_thread_and_renewed_near_expiry(monkeypatch):
    fetched = []
    cache = engine.TokenCache(
        lambda _: fetched.append(threading.current_thread()) or len(fetched)
    )
    seen = []
    worker = threading.Thread(target=lambda: seen.append(cache(None)))
    worker.start()
    worker.join()
    assert seen == [1] and fetched == [threading.current_thread()]
    monkeypatch.setattr(engine, "_seconds_left", lambda token: 3600)
    cache.renew()
    assert cache() == 1
    monkeypatch.setattr(engine, "_seconds_left", lambda token: 60)
    cache.renew()
    assert cache() == 2


def test_a_hung_query_is_cancelled_so_the_test_ends(tmp_path, monkeypatch):
    monkeypatch.setattr(engine, "_DRAIN_SECONDS", 0.2)
    server = FakeServer(latency=120)
    started = time.monotonic()
    test = run(tmp_path, server, concurrent_users=1, concurrent_queries_per_user=1)
    assert time.monotonic() - started < 10
    assert "cancelling their queries" in test.log_path.read_text()


def test_users_stuck_connecting_are_abandoned_with_a_clear_warning(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(engine, "_DRAIN_SECONDS", 0.1)
    monkeypatch.setattr(engine, "_CANCEL_SECONDS", 0.1)
    never = threading.Event()

    def connect(connection_string):
        never.wait(120)

    test = engine.LoadTest(
        config(concurrent_users=1, concurrent_queries_per_user=1),
        tmp_path,
        "run.csv",
        connect=connect,
        probe=Mock(return_value={"ok": True}),
    ).start()
    assert test.join(10)
    assert any("abandoned" in w for w in test.warnings)
    assert "No queries ran: 0 of 1 virtual users connected." in test.warnings
    never.set()


def test_the_duration_excludes_the_identity_check(tmp_path):
    def slow_probe(*args, **kwargs):
        time.sleep(0.6)
        return {"ok": True}

    test = engine.LoadTest(
        config(concurrent_users=1, concurrent_queries_per_user=1),
        tmp_path,
        "run.csv",
        connect=FakeServer().connect,
        probe=slow_probe,
    ).start()
    assert test.join(10)
    first = min(r.start_ms for r in test._results)
    assert first < 400 and test.probe == {"ok": True}
