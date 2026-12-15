import base64
import csv
import json
from pathlib import Path
import signal
import subprocess
import sys
import threading
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from sempy_labs.semantic_model import _load_test as lt


@pytest.fixture
def setup():
    return {
        "name": "Baseline",
        "workspace": "ws",
        "dataset": "ds",
        "identity": "current",
        "source": "dax",
        "queries": ["EVALUATE {1}", "EVALUATE {2}"],
        "concurrent_users": 5,
        "duration_seconds": 30,
        "user_ramp_time_sec": 3,
        "concurrent_queries_per_user": 2,
        "pause_between_iterations_ms": 1000,
        "pause_between_queries_ms": 25,
        "tracing": False,
        "skip_results": True,
        "replica": "readonly",
        "policy": "abort",
        "save": False,
        "log_file": "test.csv",
        "log_folder": "",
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
def test_rejects_invalid_setup_before_launch(setup, key, value):
    with pytest.raises(ValueError):
        lt._start(Mock(), {**setup, key: value}, False)


def test_auto_discovery_excludes_users_and_does_not_run_sample_on_failure(setup):
    runtime = Mock()
    runtime.load_queries.return_value = ([], [], "multiple resources")
    setup.update(source="auto", identity="file", users_file="users.json")
    with pytest.raises(ValueError, match="multiple resources"):
        lt._scenario(runtime, setup)
    assert runtime.load_queries.call_args.kwargs["users_file"] == "users.json"


def test_identity_probe_uses_selected_user_and_replica():
    runtime = Mock()
    cfg = SimpleNamespace(
        users=[{}, {"roles": "Sales"}],
        xmla="endpoint",
        target_dataset="Sales",
        target_replica="readonly",
    )
    lt._probe(runtime, Mock(), cfg, 2)
    args = runtime.probe_user.call_args.kwargs
    assert args["user"] == {"roles": "Sales"}
    assert args["replica"] == "readonly"
    with pytest.raises(ValueError, match="1 to 2"):
        lt._probe(runtime, Mock(), cfg, 0)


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
    lt.load_test("Sales")
    view = display.call_args.args[0]
    boot = SimpleNamespace(
        token="notebook-only",
        dotnet="dotnet",
        loadgen_dll="LoadGen.dll",
        lakehouse=None,
    )
    runtime = Mock()
    runtime.notebook.bootstrap.return_value = boot
    runtime.RunConfig.side_effect = lambda **kw: SimpleNamespace(xmla="endpoint", **kw)
    runtime.RunResult.side_effect = SimpleNamespace
    runtime.probe_user.return_value = {"ok": True}
    monkeypatch.setattr(
        lt,
        "importlib",
        SimpleNamespace(import_module=lambda _: runtime, util=lt.importlib.util),
    )
    process = Mock()
    process.poll.return_value = None
    launch = Mock(return_value=process)
    monkeypatch.setattr(lt.subprocess, "Popen", launch)
    setup["log_folder"] = str(tmp_path)

    def send(action, data=None):
        view.pending_action = {"action": action, "data": data or {}}
        view.run += 1
        return view.reply

    send.view = view
    return send, runtime, launch


def test_widget_runs_cli_once_streams_progress_and_downloads_results(
    widget, setup, monkeypatch
):
    send, runtime, launch = widget
    assert send("start", setup)["running"]
    assert "Stop" in send("start", setup)["error"]
    launch.assert_called_once()
    cmd = launch.call_args.args[0]
    assert "notebook-only" not in cmd
    assert launch.call_args.kwargs["env"]["PBI_TOKEN"] == "notebook-only"
    assert "--no-trace" in cmd and "--skip-results" in cmd
    assert cmd[cmd.index("--error-policy") + 1] == "abort"
    assert cmd[cmd.index("--concurrent-queries-per-user") + 1] == "2"
    inputs = Path(cmd[cmd.index("--queries-file") + 1])
    assert json.loads(inputs.read_text()) == setup["queries"]
    directory = Path(cmd[cmd.index("--log-dir") + 1])
    events = Path(launch.call_args.kwargs["stdout"].name)
    events.write_text('{"type":"started","runId":"run1"}\n{"type":"progress","qps":')
    assert send("poll")["runId"].startswith("run-")
    with events.open("a") as stream:
        stream.write("12}\n")
    assert send("poll")["metrics"]["qps"] == 12
    with events.open("a") as stream:
        stream.write('{"type":"result","summary":{"successfulExecutions":45}}\n')
    (directory / "test.csv").write_text("rows")
    launch.return_value.poll.return_value = 0
    monkeypatch.setattr(lt._Run, "charts", lambda self: "chart")
    report = send("poll")["report"]
    assert report["phase"] == "Completed"
    assert report["summary"]["successfulExecutions"] == 45
    assert not inputs.exists()
    runtime.write_run.assert_not_called()
    download = send("download", {"name": "test.csv", "offset": 0})
    assert base64.b64decode(download["chunk"]) == b"rows"
    assert "error" in send("download", {"name": "../other.csv", "offset": 0})


def test_stop_drains_only_the_active_run(widget, setup):
    send, _, launch = widget
    send("start", setup)
    assert send("stop")["stopping"]
    launch.return_value.send_signal.assert_called_once_with(signal.SIGINT)
    launch.return_value.poll.return_value = 130
    assert send("poll")["report"]["phase"] == "Stopped"


def test_uploaded_visual_metadata_reaches_delta_and_errors_remain_visible(
    widget, setup, monkeypatch
):
    send, runtime, launch = widget
    setup.update(
        source="upload",
        filename="report.json",
        content="{}",
        save=True,
        destination="other",
        lakehouse="History",
        schema="",
    )
    visuals = [{"visualId": "visual"}]
    runtime.normalize_queries_with_visuals.return_value = (["EVALUATE {1}"], visuals)
    boot = runtime.notebook.bootstrap.return_value
    boot.lakehouse = SimpleNamespace(sql_endpoint_id=None)
    persist = Mock(side_effect=RuntimeError("Write denied"))
    monkeypatch.setattr(lt._Run, "persist", lambda self, result: persist(self.visuals))
    assert send("start", setup)["visuals"] == 1
    runtime.notebook.bootstrap.assert_called_once_with(
        lakehouse_name="History", lakehouse_workspace="other", lakehouse_schema=""
    )
    Path(launch.call_args.kwargs["stdout"].name).write_text(
        '{"type":"started","runId":"run1"}\n{"type":"error","message":"DAX error"}\n'
    )
    launch.return_value.poll.return_value = 1
    report = send("poll")["report"]
    persist.assert_called_once_with(visuals)
    assert report["phase"] == "Failed"
    assert report["error"] == "DAX error"
    assert "Write denied" in report["warnings"][0]


def test_colliding_engine_ids_are_replaced_in_both_csv_artifacts(
    widget, setup, monkeypatch
):
    send, runtime, launch = widget
    setup.update(save=True, destination="ws", lakehouse="History", schema="")
    runtime.notebook.bootstrap.return_value.lakehouse = SimpleNamespace(
        sql_endpoint_id=None
    )
    saved = []

    def persist(run, result):
        limit = csv.field_size_limit(sys.maxsize)
        try:
            with run.csv.open(newline="") as executions, run.trace.open(
                newline=""
            ) as trace:
                saved.append(
                    (
                        result.run_id,
                        list(csv.DictReader(executions)),
                        list(csv.DictReader(trace)),
                    )
                )
        finally:
            csv.field_size_limit(limit)
        return {}

    monkeypatch.setattr(lt._Run, "persist", persist)
    for _ in range(2):
        launch.return_value.poll.return_value = None
        send("start", setup)
        cmd = launch.call_args.args[0]
        directory = Path(cmd[cmd.index("--log-dir") + 1])
        (directory / "test.csv").write_text(
            'RunId,ErrorMessage\nrun-same,"multi\nline"\n'
        )
        (directory / "test.trace.csv").write_text(
            'RunId,TextData\nrun-same,"' + "x" * 140000 + '"\n'
        )
        Path(launch.call_args.kwargs["stdout"].name).write_text(
            '{"type":"started","runId":"run-same"}\n'
            '{"type":"result","summary":{}}\n'
        )
        launch.return_value.poll.return_value = 0
        report = send("poll")["report"]
        assert report["runId"] == saved[-1][0]
    assert saved[0][0] != saved[1][0]
    for run_id, executions, traces in saved:
        assert executions == [{"RunId": run_id, "ErrorMessage": "multi\nline"}]
        assert traces == [{"RunId": run_id, "TextData": "x" * 140000}]


def test_widget_close_escalates_and_reaps_without_polling(widget, setup, monkeypatch):
    send, _, launch = widget
    threads = []
    real_thread = threading.Thread

    def thread(*args, **kwargs):
        result = real_thread(*args, **kwargs)
        threads.append(result)
        return result

    monkeypatch.setattr(lt.threading, "Thread", thread)
    process = launch.return_value
    process.wait.side_effect = [
        subprocess.TimeoutExpired("loadgen", 30),
        subprocess.TimeoutExpired("loadgen", 5),
        0,
    ]
    send("start", setup)
    cmd = launch.call_args.args[0]
    inputs = Path(cmd[cmd.index("--queries-file") + 1])
    send.view.close()
    threads[0].join(timeout=5)
    assert not threads[0].is_alive()
    process.send_signal.assert_called_once_with(signal.SIGINT)
    process.terminate.assert_called_once()
    process.kill.assert_called_once()
    assert process.wait.call_count == 3
    assert not inputs.exists()


def test_invalid_artifact_blocks_delta_persistence(widget, setup, monkeypatch):
    send, runtime, launch = widget
    setup.update(save=True, destination="ws", lakehouse="History", schema="")
    runtime.notebook.bootstrap.return_value.lakehouse = SimpleNamespace(
        sql_endpoint_id=None
    )
    persist = Mock()
    monkeypatch.setattr(lt._Run, "persist", persist)
    send("start", setup)
    cmd = launch.call_args.args[0]
    directory = Path(cmd[cmd.index("--log-dir") + 1])
    csv_path = directory / "test.csv"
    csv_path.write_text("WrongColumn\nvalue\n")
    Path(launch.call_args.kwargs["stdout"].name).write_text(
        '{"type":"started","runId":"run-same"}\n'
        '{"type":"result","summary":{}}\n'
    )
    launch.return_value.poll.return_value = 0
    report = send("poll")["report"]
    persist.assert_not_called()
    assert any("Run ID update failed" in warning for warning in report["warnings"])
    assert csv_path.read_text() == "WrongColumn\nvalue\n"
