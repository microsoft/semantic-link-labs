"""Interactive FabricDaxLoadTest client for Fabric notebooks."""

import base64
from collections import deque
from contextlib import redirect_stderr, redirect_stdout
import csv
from dataclasses import asdict
from datetime import datetime, timezone
import importlib
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import threading
from time import monotonic
from types import ModuleType
from typing import Any, Optional
from uuid import UUID, uuid4

from sempy._utils._log import log

from sempy_labs import _ui_components as ui
from sempy_labs._helper_functions import (
    resolve_dataset_name_and_id,
    resolve_workspace_name_and_id,
)

_UPSTREAM = "https://github.com/dbrownems/FabricDaxLoadTest"
_INSTALL = (
    f"%pip install {_UPSTREAM}/releases/download/v0.12.11/"
    "fdlt_runtime-0.12.11-py3-none-any.whl"
    "#sha256=9401354c49ec43756c846af97f88ea8effe0899b85a3ee1616e2bf066f4d7937"
)
_LOAD_OPTIONS = {
    "concurrent_users": "--users",
    "duration_seconds": "--duration",
    "user_ramp_time_sec": "--ramp-time",
    "concurrent_queries_per_user": "--concurrent-queries-per-user",
    "pause_between_iterations_ms": "--pause-iterations",
    "pause_between_queries_ms": "--pause-queries",
}


def _read_onelake(path: str) -> str:
    import notebookutils

    # fs.head truncates large Performance Analyzer exports and traces.
    with tempfile.TemporaryDirectory() as folder:
        local = Path(folder) / "scenario"
        notebookutils.fs.cp(path, local.as_uri(), False)
        return local.read_text(encoding="utf-8-sig")


def _source_path(value: str) -> str:
    path = value.strip()
    if (
        not path
        or ".." in path.split("/")
        or not (
            path.startswith(("abfss://", "/lakehouse/default/Files/"))
            or "/" not in path.removeprefix("builtin/")
        )
    ):
        raise ValueError(
            "Use a notebook resource name, /lakehouse/default/Files/ path or abfss:// URL."
        )
    return path


def _users(runtime: ModuleType, data: dict) -> list[dict]:
    mode = data["identity"]
    if mode == "current":
        return [{}]
    if mode == "file":
        path = _source_path(data["users_file"])
        users, label = runtime.load_users(path, [], read_abfss=_read_onelake)
        if "no users listed" in label:
            raise ValueError("The user file contains no identities.")
    elif mode == "inline":
        users = runtime.normalize_users(data["users_json"])
    else:
        raise ValueError("Choose an identity source.")
    if not users:
        raise ValueError("Provide at least one identity or select the notebook user.")
    return users


def _scenario(runtime: ModuleType, data: dict) -> tuple[list, list, str]:
    mode = data["source"]
    if mode == "dax":
        queries = [q.strip() for q in data["queries"] if q.strip()]
        visuals, source = [None] * len(queries), "DAX editor"
    elif mode == "upload":
        source = data["filename"]
        parser = (
            runtime.normalize_queries_jsonl
            if source.lower().endswith(".jsonl")
            else runtime.normalize_queries_with_visuals
        )
        queries, visuals = parser(data["content"])
    elif mode in ("file", "auto"):
        queries, visuals, source = runtime.load_queries(
            _source_path(data["queries_file"]) if mode == "file" else None,
            [],
            users_file=(
                _source_path(data["users_file"]) if data["identity"] == "file" else None
            ),
            read_abfss=_read_onelake,
        )
    else:
        raise ValueError("Choose a workload source.")
    if not queries or any(not query.strip() for query in queries):
        raise ValueError(
            f"No DAX queries found in {source}. Select a file or enter DAX."
        )
    return queries, visuals, source


def _settings(data: dict) -> dict:
    options = {}
    for key in _LOAD_OPTIONS:
        minimum = 0 if "pause" in key or "ramp" in key else 1
        value = data.get(key)
        if type(value) is not int or not minimum <= value <= 2147483647:
            raise ValueError(
                f"{key.replace('_', ' ')} must be an integer >= {minimum}."
            )
        options[key] = value
    if options["user_ramp_time_sec"] > options["duration_seconds"]:
        raise ValueError("Ramp-up cannot be longer than the test.")
    if not data["name"].strip():
        raise ValueError("Enter a test name.")
    if data["replica"] not in ("", "readonly") or data["policy"] not in (
        "continue",
        "abort",
    ):
        raise ValueError("Invalid replica or error policy.")
    filename = data["log_file"]
    if filename and (
        Path(filename).name != filename
        or not filename.endswith(".csv")
        or filename.startswith(("-", "."))
    ):
        raise ValueError("Use a CSV filename without a folder, e.g. baseline.csv.")
    folder = data["log_folder"]
    if folder and not (Path(folder).is_absolute() or folder.startswith("abfss://")):
        raise ValueError("Enter an absolute log directory or an abfss:// URL.")
    return options


def _probe(runtime: ModuleType, boot: Any, cfg: Any, index: int) -> dict:
    if not 1 <= index <= len(cfg.users):
        raise ValueError(f"Choose an identity from 1 to {len(cfg.users)}.")
    return runtime.probe_user(
        dotnet=boot.dotnet,
        loadgen_dll=boot.loadgen_dll,
        xmla=cfg.xmla,
        dataset=cfg.target_dataset,
        token=boot.token,
        user=cfg.users[index - 1],
        replica=cfg.target_replica,
    )


class _Run:
    """One LoadGen process. Widget polls keep Spark and trait updates on the kernel."""

    def __init__(
        self, runtime: ModuleType, boot: Any, cfg: Any, visuals: list, data: dict
    ):
        self.runtime, self.boot, self.cfg = runtime, boot, cfg
        self.visuals = visuals
        folder = data["log_folder"]
        self.remote = folder if folder.startswith("abfss://") else ""
        local = None if self.remote or not folder else Path(folder)
        if local:
            local.mkdir(parents=True, exist_ok=True)
        self.copy_logs = local is None
        self.directory = Path(tempfile.mkdtemp(prefix="fdlt-run-", dir=local))
        self.csv = self.directory / (
            data["log_file"] or f"LoadTest.{cfg.concurrent_users}u.csv"
        )
        self.trace = self.csv.with_suffix(".trace.csv")
        self.started = datetime.now(timezone.utc)
        self.run_id = None
        self.unique_run_id = f"run-{uuid4().hex}"
        self.result = None
        self.error = None
        self.metrics = {}
        self.stop_requested: Optional[float] = None
        self.closing = False
        self.offset = 0
        # Keep query text and identities private. Read progress locally, even
        # when a lakehouse mount won't expose new file contents until close.
        self.inputs = tempfile.TemporaryDirectory(prefix="fdlt-inputs-")
        staging = Path(self.inputs.name)
        self.events = staging / "progress.jsonl"
        self.diagnostics = staging / "loadgen.stderr"
        queries = staging / "queries.json"
        users = staging / "users.json"
        queries.write_text(json.dumps(cfg.queries), encoding="utf-8")
        users.write_text(json.dumps(cfg.users), encoding="utf-8")
        # The notebook runner doesn't expose --error-policy, --log-file or a
        # process handle for cancellation. Use the wheel's JSON progress CLI.
        command = [
            boot.dotnet,
            boot.loadgen_dll,
            "--json-progress",
            "--xmla",
            cfg.xmla,
            "--dataset",
            cfg.target_dataset,
            "--queries-file",
            str(queries),
            "--users-file",
            str(users),
            "--log-dir",
            str(self.directory),
            "--log-file",
            self.csv.name,
            "--error-policy",
            data["policy"],
        ]
        for key, flag in _LOAD_OPTIONS.items():
            command.extend([flag, str(getattr(cfg, key))])
        if cfg.target_replica:
            command.extend(["--replica", cfg.target_replica])
        if cfg.skip_results:
            command.append("--skip-results")
        if not cfg.enable_tracing:
            command.append("--no-trace")
        with self.events.open("wb") as out, self.diagnostics.open("wb") as err:
            self.process = subprocess.Popen(
                command,
                stdout=out,
                stderr=err,
                env={**os.environ, "PBI_TOKEN": boot.token},
                start_new_session=True,
            )

    def stop(self) -> None:
        if self.process.poll() is None and self.stop_requested is None:
            self.stop_requested = monotonic()
            try:
                self.process.send_signal(signal.SIGINT)
            except ProcessLookupError:
                pass

    def close(self) -> None:
        if self.closing:
            return
        self.closing = True
        self.stop()

        def reap() -> None:
            try:
                remaining = (
                    max(0, 30 - (monotonic() - self.stop_requested))
                    if self.stop_requested is not None
                    else 0
                )
                try:
                    self.process.wait(timeout=remaining)
                except subprocess.TimeoutExpired:
                    self.process.terminate()
                    try:
                        self.process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        self.process.kill()
                        self.process.wait()
            finally:
                self.inputs.cleanup()

        threading.Thread(target=reap, daemon=True).start()

    def poll(self) -> Optional[Any]:
        code = self.process.poll()
        if code is None and self.stop_requested is not None:
            # Match the runtime's drain and termination deadlines.
            waiting = monotonic() - self.stop_requested
            if waiting > 35:
                self.process.kill()
            elif waiting > 30:
                self.process.terminate()
        with self.events.open("rb") as stream:
            stream.seek(self.offset)
            for line in stream:
                if not line.endswith(b"\n") and code is None:
                    break
                self.offset += len(line)
                if not line.strip():
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError as exc:
                    self.error = {"message": f"Invalid LoadGen progress message: {exc}"}
                    continue
                kind = event.get("type")
                if kind == "started" and event.get("runId"):
                    self.run_id = self.unique_run_id
                elif kind == "progress":
                    self.metrics = event
                elif kind == "result":
                    self.result = event
                elif kind == "error":
                    self.error = event
        if importlib.util.find_spec("psutil"):
            import psutil

            self.metrics.update(
                driverCpuPct=psutil.cpu_percent(),
                driverMemPct=psutil.virtual_memory().percent,
            )
        if code is None:
            return None
        with self.diagnostics.open(encoding="utf-8", errors="replace") as stream:
            tail = list(deque(stream, maxlen=1000))
        self.inputs.cleanup()
        if self.stop_requested is not None:
            code = 130
        elif not self.error and (code != 0 or not self.result):
            self.error = {
                "message": "".join(tail[-10:]).strip()
                or f"LoadGen exited without a result (exit code {code})."
            }
        return self.runtime.RunResult(
            run_id=self.run_id,
            staging_id=self.directory.name,
            run_local_dir=str(self.directory),
            csv_path=str(self.csv),
            trace_csv_path=str(self.trace),
            log_file=self.csv.name,
            returncode=code,
            started_at=self.started,
            ended_at=datetime.now(timezone.utc),
            result_envelope=self.result,
            error_envelope=self.error,
            stderr_tail=tail,
        )

    def persist(self, result: Any) -> dict:
        from pyspark.sql import SparkSession

        boot, cfg = self.boot, self.cfg
        summary = self.runtime.write_run(
            SparkSession.builder.getOrCreate(),
            table_base=boot.lakehouse.table_base,
            workspace_id=boot.workspace_id,
            workspace_name=boot.workspace_name,
            notebook_id=boot.ctx.get("currentNotebookId") or boot.ctx.get("notebookId"),
            # The runtime derives the test ID from this label. A single
            # notebook can host multiple independently named widget tests.
            notebook_name=(
                f"{boot.notebook_name} - {cfg.load_test_name}"
                if boot.notebook_name
                else cfg.load_test_name
            ),
            load_test_name=cfg.load_test_name,
            target_workspace=cfg.target_workspace,
            target_dataset=cfg.target_dataset,
            target_replica=cfg.target_replica,
            xmla=cfg.xmla,
            queries=cfg.queries,
            query_visuals=self.visuals,
            user_count=cfg.concurrent_users,
            duration_sec=cfg.duration_seconds,
            ramp_sec=cfg.user_ramp_time_sec,
            concurrent_queries_per_user=cfg.concurrent_queries_per_user,
            pause_iter_ms=cfg.pause_between_iterations_ms,
            pause_query_ms=cfg.pause_between_queries_ms,
            skip_results=cfg.skip_results,
            run=result,
            runtime_version=boot.runtime_version,
        )
        return asdict(summary)

    def _identify_artifacts(self) -> None:
        for path in (self.csv, self.trace):
            if not path.exists():
                continue
            limit = csv.field_size_limit()
            try:
                csv.field_size_limit(sys.maxsize)
                with path.open(newline="", encoding="utf-8-sig") as source:
                    reader = csv.reader(source)
                    header = next(reader, None)
                    if header is None:
                        continue
                    index = header.index("RunId")
                    temporary = None
                    try:
                        with tempfile.NamedTemporaryFile(
                            mode="w",
                            newline="",
                            encoding="utf-8",
                            dir=path.parent,
                            delete=False,
                        ) as target:
                            temporary = Path(target.name)
                            writer = csv.writer(target)
                            writer.writerow(header)
                            for row in reader:
                                row[index] = self.run_id
                                writer.writerow(row)
                        temporary.replace(path)
                    finally:
                        if temporary is not None:
                            temporary.unlink(missing_ok=True)
            finally:
                csv.field_size_limit(limit)

    def archive(self) -> str:
        import notebookutils

        base = self.remote or f"{self.boot.lakehouse.abfss}/Files/run-logs"
        remote = f"{base.rstrip('/')}/{self.run_id}"
        notebookutils.fs.mkdirs(remote)
        for file in self.directory.glob("*"):
            if file.suffix == ".log" or file == self.trace:
                if (
                    notebookutils.fs.cp(file.as_uri(), f"{remote}/{file.name}", False)
                    is False
                ):
                    raise OSError(f"Unable to copy {file.name} to {remote}.")
        return remote

    def charts(self) -> str:
        with redirect_stdout(io.StringIO()):
            figure = self.runtime.plot_run(
                self.csv,
                title=self.cfg.load_test_name,
                trace_csv_path=self.trace if self.trace.exists() else None,
            )
        image = io.BytesIO()
        figure.savefig(image, format="png")
        return base64.b64encode(image.getvalue()).decode("ascii")

    def finish(self, result: Any) -> dict:
        stopped = result.returncode == 130
        failed = self.error is not None
        report = {
            "phase": "Stopped" if stopped else "Failed" if failed else "Completed",
            "runId": self.run_id,
            "directory": str(self.directory),
            "summary": (self.result or {}).get("summary"),
            "warnings": [],
        }
        if failed and not stopped:
            report["error"] = self.error.get("message") or "LoadGen failed."
        # Failures in optional post-processing must not obscure the run or
        # prevent access to the other artifacts.
        lakehouse = self.boot.lakehouse
        artifacts_identified = True
        if self.run_id:
            try:
                self._identify_artifacts()
            except Exception as exc:
                artifacts_identified = False
                report["warnings"].append(f"Run ID update failed: {exc}")
        if self.run_id and lakehouse and artifacts_identified:
            try:
                report["delta"] = self.persist(result)
            except Exception as exc:
                report["warnings"].append(f"Delta write failed: {exc}")
            if "delta" in report and lakehouse.sql_endpoint_id:
                try:
                    self.runtime.env.refresh_sql_endpoint_metadata(
                        lakehouse.workspace_id,
                        lakehouse.sql_endpoint_id,
                        self.boot.token,
                    )
                except Exception as exc:
                    report["warnings"].append(f"SQL endpoint refresh failed: {exc}")
        if self.run_id and self.copy_logs and (self.remote or lakehouse):
            try:
                report["archive"] = self.archive()
            except Exception as exc:
                report["warnings"].append(f"Log copy failed: {exc}")
        if self.csv.exists():
            try:
                report["chart"] = self.charts()
            except Exception as exc:
                report["warnings"].append(f"Charts unavailable: {exc}")
        if self.cfg.enable_tracing and not self.trace.exists():
            report["warnings"].append(
                "No engine trace was captured. Check XMLA trace permissions."
            )
        return report


def _start(
    runtime: ModuleType, data: dict, probe_only: bool
) -> tuple[Optional[_Run], dict]:
    options = _settings(data)
    workspace, ws_id = resolve_workspace_name_and_id(data["workspace"])
    dataset, _ = resolve_dataset_name_and_id(data["dataset"], ws_id)
    users = _users(runtime, data)
    save = data["save"] and not probe_only
    if save and not data["lakehouse"]:
        raise ValueError("Choose a lakehouse for Delta results.")
    if save and data["schema"] and any(c in data["schema"] for c in "/\\.:"):
        raise ValueError("Enter a schema name, not a path.")
    cfg = runtime.RunConfig(
        load_test_name=data["name"].strip(),
        target_workspace=workspace,
        target_dataset=dataset,
        target_replica=data["replica"],
        users=users,
        skip_results=data["skip_results"],
        enable_tracing=data["tracing"],
        **options,
    )
    warnings = io.StringIO()
    if not probe_only:
        with redirect_stderr(warnings):
            cfg.queries, visuals, source = _scenario(runtime, data)
    with redirect_stdout(io.StringIO()):
        boot = runtime.notebook.bootstrap(
            lakehouse_name=data["lakehouse"] if save else None,
            lakehouse_workspace=data["destination"] if save else None,
            lakehouse_schema=data["schema"] if save else None,
        )
    if probe_only:
        return None, {"probe": _probe(runtime, boot, cfg, data["user_number"])}
    try:
        probe = _probe(runtime, boot, cfg, 1)
    except (OSError, RuntimeError) as exc:
        probe = {"ok": False, "error": str(exc)}
    return _Run(runtime, boot, cfg, visuals, data), {
        "probe": probe,
        "source": source,
        "queries": len(cfg.queries),
        "visuals": sum(v is not None for v in visuals),
        "identities": len(users),
        "warning": warnings.getvalue().strip(),
    }


def _assets() -> tuple[str, str]:
    root = ".slls-load"
    css = (
        f"{root} {{{ui.LIGHT_THEME_VARS}}} {root}.dark {{{ui.DARK_THEME_VARS}}}"
        + ui.SEARCH_SELECT_CSS
        + ui.scoped_header_css(root)
        + ui.scoped_attribution_css(root)
        + ui.scoped_button_press_css(root)
        + ui.fullscreen_css(root, "load-fullscreen")
        + Path(__file__).with_suffix(".css").read_text(encoding="utf-8")
    )
    header = ui.render_header_html(
        "DAX load test",
        workspace_name="Configure a workload",
        title_icon=ui.ICONS["activity"],
        theme_btn_id="load-theme",
        fullscreen_btn_id="load-full",
    )
    icons = (
        "sun",
        "moon",
        "fullscreen",
        "fullscreen_exit",
        "play",
        "stop",
        "refresh",
        "plus",
        "trash",
        "sliders",
        "users",
        "database",
        "code",
        "download",
        "upload",
    )
    js = (
        ui.SEARCH_SELECT_JS
        + ui.fullscreen_setup_js()
        + Path(__file__)
        .with_suffix(".js")
        .read_text(encoding="utf-8")
        .replace("__HEADER__", header)
        .replace(
            "__CREDIT__", ui.render_attribution_html([("FabricDaxLoadTest", _UPSTREAM)])
        )
        .replace("__ICONS__", json.dumps({key: ui.ICONS[key] for key in icons}))
    )
    return js, css


@log
def load_test(
    dataset: Optional[str | UUID] = None,
    workspace: Optional[str | UUID] = None,
    dark_mode: bool = False,
) -> None:
    """
    Opens an interactive DAX load tester in a Fabric PySpark notebook.

    Uses the `FabricDaxLoadTest <https://github.com/dbrownems/FabricDaxLoadTest>`_
    release wheel (installation instructions appear in the widget), .NET 8
    and the notebook user's XMLA permissions. Choose a model, enter DAX or
    import a Performance Analyzer JSON or trace JSONL file, and review the
    load before starting. Keep the output open until the run finishes.
    Results stay on the driver unless a log folder or lakehouse is selected.

    Parameters
    ----------
    dataset : str | uuid.UUID, default=None
        Semantic model name or ID. If omitted, select a model in the widget.
        A workspace's only model is selected automatically.
    workspace : str | uuid.UUID, default=None
        Fabric workspace name or ID. Defaults to the attached lakehouse's
        workspace, or the notebook's workspace if no lakehouse is attached.
    dark_mode : bool, default=False
        Whether to open the widget in dark mode.

    Returns
    -------
    None
        Displays the interactive tool in the notebook.

    Raises
    ------
    ImportError
        If anywidget is not installed.
    """
    try:
        import anywidget
        import traitlets
    except ImportError as exc:
        raise ImportError("Install anywidget with %pip install anywidget.") from exc
    from IPython.display import display

    ws_name, ws_id = resolve_workspace_name_and_id(workspace)
    ds_name, ds_id = (
        resolve_dataset_name_and_id(dataset, ws_id) if dataset is not None else ("", "")
    )
    js, css = _assets()
    active: Optional[_Run] = None

    class _LoadTest(anywidget.AnyWidget):
        _esm = js
        _css = css
        dark_mode = traitlets.Bool().tag(sync=True)
        initial = traitlets.Dict().tag(sync=True)
        pending_action = traitlets.Dict().tag(sync=True)
        run = traitlets.Int().tag(sync=True)
        reply = traitlets.Dict().tag(sync=True)

        def close(self) -> None:
            if active is not None:
                active.close()
            super().close()

    widget = _LoadTest(
        dark_mode=dark_mode,
        initial={
            "workspace": str(ws_id),
            "dataset": str(ds_id),
            "workspaces": ui.list_picker_workspaces(str(ws_id), ws_name),
            "models": ui.list_picker_datasets(str(ws_id), str(ds_id), ds_name),
            "install": "" if importlib.util.find_spec("fdlt_runtime") else _INSTALL,
        },
    )
    artifacts: dict[str, Path] = {}

    def dispatch(action: str, data: dict) -> dict:
        nonlocal active
        if active is not None:
            if action == "stop":
                active.stop()
            elif action != "poll":
                raise ValueError("Stop the current test before starting another.")
            result = active.poll()
            progress = {
                "metrics": active.metrics,
                "runId": active.run_id,
                "stopping": active.stop_requested is not None,
            }
            if result is not None:
                completed, active = active, None
                progress["report"] = completed.finish(result)
                files = (
                    completed.csv,
                    completed.csv.with_suffix(".log"),
                    completed.trace,
                    completed.directory / "result.json",
                )
                artifacts.clear()
                artifacts.update({p.name: p for p in files if p.is_file()})
                progress["report"]["files"] = list(artifacts)
            return progress
        if action == "download":
            path = artifacts[data["name"]]
            # Keep individual notebook messages small even for large traces.
            with path.open("rb") as stream:
                stream.seek(data["offset"])
                chunk = stream.read(512 * 1024)
                offset = stream.tell()
            return {
                "name": path.name,
                "chunk": base64.b64encode(chunk).decode("ascii"),
                "offset": offset,
                "done": offset >= path.stat().st_size,
            }
        if action == "list":
            return {
                "workspaces": ui.list_picker_workspaces(str(ws_id), ws_name),
                "models": ui.list_picker_datasets(data["workspace"]),
                "lakehouses": (
                    ui.list_picker_lakehouses(data["destination"])
                    if data.get("destination")
                    else []
                ),
            }
        if action == "lakehouses":
            return {"lakehouses": ui.list_picker_lakehouses(data["destination"])}
        if action not in ("preview", "probe", "start"):
            raise ValueError("No active load test.")
        runtime = importlib.import_module("fdlt_runtime")
        if action == "preview":
            warnings = io.StringIO()
            with redirect_stderr(warnings):
                queries, visuals, source = _scenario(runtime, data)
            return {
                "source": source,
                "count": len(queries),
                "visuals": sum(v is not None for v in visuals),
                "sample": queries[0][:3000],
                "warning": warnings.getvalue().strip(),
            }
        active, response = _start(runtime, data, action == "probe")
        return response

    def handle() -> None:
        request = widget.pending_action
        action = request["action"]
        try:
            response = dispatch(action, request.get("data", {}))
        except Exception as exc:
            response = {"error": str(exc) or type(exc).__name__}
        widget.reply = {
            "seq": widget.run,
            "action": action,
            "running": active is not None,
            **response,
        }

    widget.observe(lambda _: ui.run_widget_task(handle), names=["run"])
    display(widget)
