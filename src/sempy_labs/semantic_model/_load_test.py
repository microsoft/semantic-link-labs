"""Interactive DAX load tester for Fabric notebooks."""

import base64
from contextlib import redirect_stderr
from dataclasses import asdict
from datetime import datetime, timezone
import importlib.util
import io
import json
from pathlib import Path
import tempfile
import threading
from time import perf_counter
from typing import Any, Optional
import uuid
from uuid import UUID

from sempy._utils._log import log

from sempy_labs import _ui_components as ui
from sempy_labs import _query_picker_ui as picker_ui
from sempy_labs import _report_capture_ui as capture_ui
from sempy_labs import _workspace_monitoring_ui as monitoring_ui
from sempy_labs._helper_functions import (
    resolve_dataset_name_and_id,
    resolve_workspace_name_and_id,
)
from sempy_labs.semantic_model import _load_test_workload as workload
from sempy_labs.semantic_model._load_test_engine import (
    APPLICATION,
    AdomdSession,
    LoadTest,
    LoadTestConfig,
    RunResult,
    _message,
    build_connection_string,
    probe_identity,
    redact,
    token_factory,
)

# The engine is a port of FabricDaxLoadTest; credited in the widget footer.
_CREDIT = ("FabricDaxLoadTest", "https://github.com/dbrownems/FabricDaxLoadTest")
_LOAD_OPTIONS = (
    "concurrent_users",
    "duration_seconds",
    "user_ramp_time_sec",
    "concurrent_queries_per_user",
    "pause_between_iterations_ms",
    "pause_between_queries_ms",
)
# Graceful drain before in-flight commands are cancelled.
_STOP_GRACE_SECONDS = 30
_MAX_QUERY_ERROR = 2000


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


def _users(data: dict) -> list[dict]:
    mode = data["identity"]
    if mode == "current":
        return [{}]
    if mode == "file" and data.get("users_content"):
        users = workload.normalize_users(data["users_content"])
    elif mode == "file":
        path = _source_path(data["users_file"])
        users, label = workload.load_users(path, [], read_remote=_read_onelake)
        if "no users listed" in label:
            raise ValueError("The user file contains no identities.")
    elif mode == "inline":
        users = workload.normalize_users(data["users_json"])
    else:
        raise ValueError("Choose an identity source.")
    if not users:
        raise ValueError("Provide at least one identity or select the notebook user.")
    return users


def _scenario(data: dict) -> tuple[list, list, str]:
    mode = data["source"]
    if mode == "dax":
        queries = [q.strip() for q in data["queries"] if q.strip()]
        visuals, source = [None] * len(queries), "DAX editor"
    elif mode in ("monitoring", "report"):
        picked = data.get("monitoring" if mode == "monitoring" else "report_queries")
        selected = [item for item in picked or [] if str(item["query"]).strip()]
        if not selected:
            raise ValueError(
                "Select at least one query from workspace monitoring."
                if mode == "monitoring"
                else "Capture queries from a report and select at least one."
            )
        queries = [str(item["query"]).strip() for item in selected]
        visuals = [
            (
                {"visualId": str(item["visualId"]), "visualTitle": "", "visualType": ""}
                if item.get("visualId")
                else None
            )
            for item in selected
        ]
        source = "workspace monitoring" if mode == "monitoring" else "report capture"
    elif mode == "upload":
        source = data["filename"]
        parser = (
            workload.normalize_queries_jsonl
            if source.lower().endswith(".jsonl")
            else workload.normalize_queries_with_visuals
        )
        queries, visuals = parser(data["content"])
    elif mode in ("file", "auto"):
        queries, visuals, source = workload.load_queries(
            _source_path(data["queries_file"]) if mode == "file" else None,
            [],
            users_file=(
                _source_path(data["users_file"])
                if data["identity"] == "file" and not data.get("users_content")
                else None
            ),
            read_remote=_read_onelake,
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


def _probe(cfg: LoadTestConfig, index: int) -> dict:
    if not 1 <= index <= len(cfg.users):
        raise ValueError(f"Choose an identity from 1 to {len(cfg.users)}.")
    return {**probe_identity(cfg, cfg.users[index - 1]), "userIndex": index - 1}


def _notebook_context() -> dict:
    try:
        import notebookutils

        return dict(notebookutils.runtime.context)
    except Exception:
        return {}


class _Run:
    """One in-process load test. Widget polls keep Spark and trait updates on the kernel."""

    def __init__(self, cfg: LoadTestConfig, visuals: list, data: dict, lakehouse: Any):
        self.cfg, self.visuals, self.lakehouse = cfg, visuals, lakehouse
        folder = data["log_folder"]
        self.remote = folder if folder.startswith("abfss://") else ""
        local = None if self.remote or not folder else Path(folder)
        if local:
            local.mkdir(parents=True, exist_ok=True)
        self.copy_logs = local is None
        self.directory = Path(tempfile.mkdtemp(prefix="load-test-", dir=local))
        self.engine = LoadTest(
            cfg,
            self.directory,
            data["log_file"] or f"LoadTest.{cfg.concurrent_users}u.csv",
            probe=probe_identity,
        )
        self.csv, self.trace = self.engine.csv_path, self.engine.trace_path
        self.run_id = self.engine.run_id
        self.closing = False
        self.engine.start()

    @property
    def stopping(self) -> bool:
        return self.engine.cancelled

    def stop(self) -> None:
        if not self.engine.done():
            self.engine.cancel()

    def close(self) -> None:
        if self.closing:
            return
        self.closing = True
        self.stop()

        def reap() -> None:
            if not self.engine.join(_STOP_GRACE_SECONDS):
                self.engine.abort()
                self.engine.join()

        threading.Thread(target=reap, daemon=True).start()

    def poll(self) -> tuple[dict, Optional[RunResult]]:
        # Polls run on the notebook thread, where tokens can be fetched.
        self.engine.renew_token()
        metrics = self.engine.snapshot()
        if importlib.util.find_spec("psutil"):
            import psutil

            metrics.update(
                driverCpuPct=psutil.cpu_percent(),
                driverMemPct=psutil.virtual_memory().percent,
            )
        if not self.engine.done():
            return metrics, None
        return metrics, self.engine.result()

    def persist(self, result: RunResult) -> dict:
        from pyspark.sql import SparkSession
        from sempy_labs._a_lib_info import lib_version
        from sempy_labs.semantic_model._load_test_persist import write_run

        cfg, context = self.cfg, _notebook_context()
        workspace_name, workspace_id = resolve_workspace_name_and_id(None)
        notebook = (context.get("currentNotebookName") or "").strip()
        summary = write_run(
            SparkSession.builder.getOrCreate(),
            table_base=self.lakehouse.table_base,
            workspace_id=str(workspace_id),
            workspace_name=workspace_name,
            notebook_id=context.get("currentNotebookId") or context.get("notebookId"),
            # A notebook can host several independently named widget tests.
            notebook_name=(
                f"{notebook} - {cfg.load_test_name}" if notebook else cfg.load_test_name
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
            runtime_version=f"semantic-link-labs {lib_version}",
        )
        return asdict(summary)

    def archive(self) -> str:
        import notebookutils

        base = self.remote or f"{self.lakehouse.abfss}/Files/run-logs"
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

    def charts(self) -> dict:
        from sempy_labs.semantic_model._load_test_charts import run_series

        return run_series(self.csv, self.trace if self.trace.exists() else None)

    def finish(self, result: RunResult) -> dict:
        stopped = result.returncode == 130
        failed = self.engine.error is not None
        report = {
            "phase": "Stopped" if stopped else "Failed" if failed else "Completed",
            "runId": self.run_id,
            "directory": str(self.directory),
            "summary": self.engine.summary,
            "warnings": list(self.engine.warnings),
        }
        if failed:
            report["error"] = self.engine.error
        # Failures in optional post-processing must not obscure the run or
        # prevent access to the other artifacts.
        lakehouse = self.lakehouse
        if lakehouse:
            try:
                report["delta"] = self.persist(result)
            except Exception as exc:
                report["warnings"].append(f"Delta write failed: {exc}")
            if "delta" in report and lakehouse.sql_endpoint_id:
                try:
                    from sempy_labs.sql_endpoint import refresh_sql_endpoint_metadata

                    refresh_sql_endpoint_metadata(
                        item=lakehouse.lakehouse_id,
                        type="Lakehouse",
                        workspace=lakehouse.workspace_id,
                    )
                except Exception as exc:
                    report["warnings"].append(f"SQL endpoint refresh failed: {exc}")
        if self.copy_logs and (self.remote or lakehouse):
            try:
                report["archive"] = self.archive()
            except Exception as exc:
                report["warnings"].append(f"Log copy failed: {exc}")
        ran = bool((self.engine.summary or {}).get("totalExecutions"))
        if self.csv.exists() and ran:
            try:
                report["charts"] = self.charts()
            except Exception as exc:
                report["warnings"].append(f"Charts unavailable: {exc}")
        trace_failed = any(w.startswith("Engine trace") for w in self.engine.warnings)
        if self.cfg.enable_tracing and not self.trace.exists() and not trace_failed:
            report["warnings"].append(
                "No engine trace was captured. Check XMLA trace permissions."
            )
        return report


class _QueryRun:
    """
    Runs DAX queries once, one at a time, on a worker thread. The kernel stays
    free, so widget polls read the progress and cancellations reach the
    running command.
    """

    def __init__(self, cfg: LoadTestConfig, items: list[dict], connect: Any = None):
        self.items = [
            {"key": str(item["key"]), "label": str(item["label"]), "status": "queued"}
            for item in items
        ]
        self._queries = [str(item["query"]) for item in items]
        self._lock = threading.Lock()
        self._cancelled: set = set()
        self._running: Optional[str] = None
        self._finished = False
        self._session: Any = None
        self._tokens = None
        if connect is None:
            # Tokens are fetched on the notebook thread; the worker only reads them.
            refresh = self._tokens = token_factory()

            def connect(connection_string: str) -> AdomdSession:
                return AdomdSession(connection_string, refresh)

        self._connect = connect
        self._connection_string = build_connection_string(
            cfg.endpoint, cfg.target_dataset, cfg.users[0], f"{APPLICATION}/query"
        )
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    @property
    def active(self) -> bool:
        # Closing the session can take seconds; the run is over before that.
        return not self._finished and self._thread.is_alive()

    def _skipped(self, key: str) -> bool:
        return "*" in self._cancelled or key in self._cancelled

    def _run(self) -> None:
        try:
            for item, query in zip(self.items, self._queries):
                with self._lock:
                    if self._skipped(item["key"]):
                        item["status"] = "cancelled"
                        continue
                    item["status"], self._running = "running", item["key"]
                started = perf_counter()
                try:
                    if self._session is None:
                        self._session = self._connect(self._connection_string)
                    update = {
                        "status": "succeeded",
                        "rows": self._session.execute(query, uuid.uuid4(), False),
                    }
                except Exception as exc:
                    update = (
                        {"status": "cancelled"}
                        if self._skipped(item["key"])
                        else {
                            "status": "failed",
                            "error": redact(_message(exc))[:_MAX_QUERY_ERROR],
                        }
                    )
                with self._lock:
                    item.update(
                        update, durationMs=round((perf_counter() - started) * 1000, 1)
                    )
                    self._running = None
                if self._session is None:
                    # Without a connection the remaining queries can't run.
                    with self._lock:
                        for rest in self.items:
                            if rest["status"] == "queued":
                                rest.update(update)
                    break
        finally:
            with self._lock:
                self._finished = True
            if self._session is not None:
                self._session.close()

    def cancel(self, key: Optional[str] = None) -> None:
        """Cancels one query (or all of them when ``key`` is None)."""
        with self._lock:
            self._cancelled.add(key or "*")
            for item in self.items:
                if item["status"] == "queued" and key in (None, item["key"]):
                    item["status"] = "cancelled"
            running = self._running
        if running is not None and key in (None, running) and self._session:
            self._session.cancel()

    def status(self) -> dict:
        # Called from widget polls on the notebook thread.
        if self._tokens is not None and self.active:
            try:
                self._tokens.renew()
            except Exception:
                pass
        with self._lock:
            return {"active": self.active, "items": [dict(i) for i in self.items]}


def _query_config(data: dict, names: dict) -> LoadTestConfig:
    """
    The target and identity for running queries outside a load test.
    ``names`` caches resolved workspace and model names so repeated runs
    start without REST calls.
    """
    if data["replica"] not in ("", "readonly"):
        raise ValueError("Invalid replica.")
    key = (data["workspace"], data["dataset"])
    if key not in names:
        workspace, ws_id = resolve_workspace_name_and_id(data["workspace"])
        names[key] = (workspace, resolve_dataset_name_and_id(data["dataset"], ws_id)[0])
    workspace, dataset = names[key]
    return LoadTestConfig(
        load_test_name="",
        target_workspace=workspace,
        target_dataset=dataset,
        target_replica=data["replica"],
        users=_users(data)[:1],
    )


def _query_items(data: dict) -> list[dict]:
    """The queries to run: the given editor queries or the workload's queries."""
    if data.get("items"):
        items = [item for item in data["items"] if str(item["query"]).strip()]
        if not items:
            raise ValueError("Enter DAX to run.")
        return items
    queries, _, _ = _scenario(data)
    return [
        {"key": f"q{i}", "label": f"Query {i}", "query": query}
        for i, query in enumerate(queries, 1)
    ]


def _config(data: dict) -> LoadTestConfig:
    options = _settings(data)
    workspace, ws_id = resolve_workspace_name_and_id(data["workspace"])
    dataset, _ = resolve_dataset_name_and_id(data["dataset"], ws_id)
    return LoadTestConfig(
        load_test_name=data["name"].strip(),
        target_workspace=workspace,
        target_dataset=dataset,
        target_replica=data["replica"],
        users=_users(data),
        skip_results=data["skip_results"],
        enable_tracing=data["tracing"],
        error_policy=data["policy"],
        **options,
    )


def _start(data: dict, probe_only: bool) -> tuple[Optional[_Run], dict]:
    cfg = _config(data)
    if probe_only:
        return None, {"probe": _probe(cfg, data["user_number"])}
    save = data["save"]
    if save and not (data.get("lakehouse_id") or data["lakehouse"]):
        raise ValueError("Choose a lakehouse for Delta results.")
    if save and data["schema"] and any(c in data["schema"] for c in "/\\.:"):
        raise ValueError("Enter a schema name, not a path.")
    warnings = io.StringIO()
    with redirect_stderr(warnings):
        cfg.queries, visuals, source = _scenario(data)
    lakehouse = None
    if save:
        from sempy_labs.semantic_model._load_test_persist import resolve_lakehouse

        lakehouse = resolve_lakehouse(
            data.get("lakehouse_id") or data["lakehouse"],
            data["destination"] or None,
            data["schema"] or None,
        )
    # The engine checks the first identity as its warm-up connection, so the
    # test starts without waiting for it; the result arrives with the polls.
    return _Run(cfg, visuals, data, lakehouse), {
        "source": source,
        "queries": len(cfg.queries),
        "visuals": sum(v is not None for v in visuals),
        "identities": len(cfg.users),
        "warning": warnings.getvalue().strip(),
    }


def _model_roles(data: dict) -> dict:
    """The model's role names, or why they couldn't be listed."""
    import sempy.fabric as fabric

    try:
        roles = fabric.get_roles(dataset=data["dataset"], workspace=data["workspace"])
    except Exception as exc:
        return {"roles": None, "rolesError": str(exc) or type(exc).__name__}
    return {"roles": sorted(roles["Role"].astype(str).unique(), key=str.lower)}


def _monitoring(data: dict) -> dict:
    """The DAX queries workspace monitoring captured for the chosen model."""
    return {
        "dataset": data["dataset"],
        "monitoring": monitoring_ui.read_monitoring_queries(
            data["workspace"],
            str(data["dataset_name"]),
            str(data.get("range") or "1d"),
            data.get("top") or 50,
            bool(data.get("grouped", True)),
        ),
    }


def _dax_spans(text: str) -> list:
    """Splits DAX into ``{text, kind}`` spans for syntax coloring."""
    from sempy_labs.semantic_model._dax_perf import _classify_dax_spans

    return _classify_dax_spans(text)


def _format_queries(queries: list[str]) -> list[str]:
    """Formats DAX queries with DAX Formatter, leaving blank queries as they are."""
    from sempy_labs._daxformatter import _format_dax

    indexes = [i for i, query in enumerate(queries) if query.strip()]
    if not indexes:
        return list(queries)
    texts = [queries[i] for i in indexes]
    formatted = _format_dax(texts)
    if len(formatted) != len(texts):
        # Queries with syntax errors are dropped from a batch response, so
        # format individually to find them.
        formatted, failed = [], []
        for number, text in zip(indexes, texts):
            result = _format_dax(text)
            formatted.append(result[0] if result else text)
            if not result:
                failed.append(str(number + 1))
        if failed:
            raise ValueError(
                f"DAX Formatter could not format query {', '.join(failed)}. "
                "Check the DAX for syntax errors."
            )
    result = list(queries)
    for i, text in zip(indexes, formatted):
        result[i] = text.replace("\r\n", "\n").replace("\r", "\n")
    return result


def _assets() -> tuple[str, str]:
    root = ".slls-load"
    css = (
        f"{root} {{{ui.LIGHT_THEME_VARS}{ui.SYNTAX_HIGHLIGHT_VARS}}} "
        f"{root}.dark {{{ui.DARK_THEME_VARS}}}"
        + ui.SEARCH_SELECT_CSS
        + ui.CHART_CSS
        + ui.SWITCH_CSS
        + ui.MULTI_SELECT_CSS
        + ui.scoped_header_css(root)
        + ui.scoped_attribution_css(root)
        + ui.scoped_button_press_css(root)
        + ui.scoped_info_dialog_css(root)
        + ui.fullscreen_css(root, "load-fullscreen")
        + Path(__file__).with_suffix(".css").read_text(encoding="utf-8")
        + picker_ui.scoped_query_picker_css(root)
        + monitoring_ui.scoped_workspace_monitoring_css(root)
        + capture_ui.scoped_report_capture_css(root)
    )
    header = ui.render_header_html(
        "DAX Load Test",
        workspace_name="No semantic model selected",
        title_icon=ui.ICONS["activity"],
        theme_btn_id="load-theme",
        fullscreen_btn_id="load-full",
        picker_btn_id="load-picker",
        picker_label="Change model / workspace",
        extra_buttons=[
            {
                "id": "load-history",
                "icon": ui.ICONS["history"],
                "title": "Previous runs",
                "base": "sl-change-btn",
            }
        ],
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
        "arrow_left",
        "history",
        "activity",
        "check_circle",
        "error_circle",
        "zap",
        "flame",
        "cpu",
        "server",
        "info",
        "camera",
        "workspace",
        "semantic_model",
        "daxformatter",
        "layers",
        "shield_check",
        "file",
    )
    js = (
        ui.SEARCH_SELECT_JS
        + ui.MULTI_SELECT_JS
        + ui.CHART_JS
        + ui.TABLE_COLUMN_RESIZE_JS
        + picker_ui.QUERY_PICKER_JS
        + monitoring_ui.WORKSPACE_MONITORING_JS
        + capture_ui.REPORT_CAPTURE_JS
        + ui.fullscreen_setup_js()
        + ui.INFO_DIALOG_JS
        + Path(__file__)
        .with_suffix(".js")
        .read_text(encoding="utf-8")
        .replace("__HEADER__", header)
        .replace("__CREDIT__", ui.render_attribution_html([_CREDIT]))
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
    Opens an interactive DAX load tester in a Fabric notebook.

    Simulates concurrent report users against a semantic model's XMLA
    endpoint with the notebook user's permissions (or a Service Principal set
    with ``sempy_labs.service_principal_authentication``); nothing else needs
    to be installed. Choose a model, enter DAX, select queries captured by
    workspace monitoring or captured from the model's reports (each report is
    opened out of sight and every page viewed, as in the DAX Perf Optimizer),
    or import a Performance Analyzer JSON or trace JSONL file, run each query
    once to check it (and cancel it if needed), and review the load before
    starting.
    Effective identities, roles and CustomData, read-only replicas, engine
    tracing and Delta run history are supported. Keep the output open until
    the run finishes. Results stay on the driver unless a log folder or
    lakehouse is selected.

    The load engine is based on `FabricDaxLoadTest <https://github.com/dbrownems/FabricDaxLoadTest>`_.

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
    queries: Optional[_QueryRun] = None
    names: dict = {}
    # Report query capture: the listed reports per model and the running capture.
    capture_reports: dict = {}
    capture: Optional[capture_ui.ReportQueryCapture] = None

    class _LoadTest(anywidget.AnyWidget):
        _esm = js
        _css = css
        dark_mode = traitlets.Bool().tag(sync=True)
        initial = traitlets.Dict().tag(sync=True)
        pending_action = traitlets.Dict().tag(sync=True)
        run = traitlets.Int().tag(sync=True)
        reply = traitlets.Dict().tag(sync=True)
        # Syntax coloring runs outside the action queue so typing never waits.
        highlight_request = traitlets.Dict().tag(sync=True)
        highlights = traitlets.Dict().tag(sync=True)
        # Finished runs (newest first) the setup screen can reopen.
        past_runs = traitlets.List().tag(sync=True)

        def close(self) -> None:
            if active is not None:
                active.close()
            if queries is not None:
                queries.cancel()
            if capture is not None:
                capture.stop()
            super().close()

    widget = _LoadTest(
        dark_mode=dark_mode,
        initial={
            "workspace": str(ws_id),
            "dataset": str(ds_id),
            "workspaces": ui.list_picker_workspaces(str(ws_id), ws_name),
            "models": ui.list_picker_datasets(str(ws_id), str(ds_id), ds_name),
        },
    )
    # Finished runs by ID: their results view and downloadable files.
    runs: dict[str, dict] = {}
    # What the start reply showed for each running test.
    started: dict[str, dict] = {}

    def dispatch(action: str, data: dict) -> dict:
        nonlocal active, queries, capture
        if active is not None:
            if action == "stop":
                active.stop()
            elif action != "poll":
                raise ValueError("Stop the current test before starting another.")
            metrics, result = active.poll()
            progress = {
                "metrics": metrics,
                "runId": active.run_id,
                "stopping": active.stopping,
            }
            if result is not None:
                completed, active = active, None
                report = progress["report"] = completed.finish(result)
                files = (
                    completed.csv,
                    completed.csv.with_suffix(".log"),
                    completed.trace,
                    completed.directory / "result.json",
                )
                run_files = {p.name: p for p in files if p.is_file()}
                report["files"] = list(run_files)
                cfg = completed.cfg
                view = {
                    "runId": completed.run_id,
                    "name": cfg.load_test_name,
                    "dataset": cfg.target_dataset,
                    "workspace": cfg.target_workspace,
                    "users": cfg.concurrent_users,
                    "durationSeconds": cfg.duration_seconds,
                    "finishedAt": datetime.now(timezone.utc).isoformat(
                        timespec="seconds"
                    ),
                    "phase": report["phase"],
                }
                runs[completed.run_id] = {
                    "files": run_files,
                    "view": {
                        **view,
                        "start": {
                            **started.pop(completed.run_id, {}),
                            "probe": completed.engine.probe,
                        },
                        "report": report,
                    },
                }
                widget.past_runs = [view] + list(widget.past_runs)
            return progress
        if action == "run_view":
            return {"view": runs[data["runId"]]["view"]}
        if action == "download":
            run_id = data.get("runId") or next(reversed(runs), None)
            path = runs[run_id]["files"][data["name"]]
            # Keep individual notebook messages small even for large traces.
            with path.open("rb") as stream:
                stream.seek(data["offset"])
                chunk = stream.read(512 * 1024)
                offset = stream.tell()
            return {
                "runId": run_id,
                "name": path.name,
                "chunk": base64.b64encode(chunk).decode("ascii"),
                "offset": offset,
                "done": offset >= path.stat().st_size,
            }
        if action == "list":
            lists = {
                "workspaces": ui.list_picker_workspaces(str(ws_id), ws_name),
                "models": ui.list_picker_datasets(data["workspace"]),
            }
            # Without a destination the current lakehouse selection is kept.
            if data.get("destination"):
                lists["lakehouses"] = ui.list_picker_lakehouses(data["destination"])
            return lists
        if action == "lakehouses":
            return {"lakehouses": ui.list_picker_lakehouses(data["destination"])}
        if action == "roles":
            return {"dataset": data["dataset"], **_model_roles(data)}
        if action == "monitoring":
            return _monitoring(data)
        if action == "capture_reports":
            reports = capture_ui.list_capture_reports(
                data["dataset"], data["workspace"], data.get("workspace_name") or ""
            )
            capture_reports[data["dataset"]] = reports
            return {"dataset": data["dataset"], "reports": reports}
        if action == "capture_start":
            if queries is not None and queries.active:
                raise ValueError("Wait for the running queries or cancel them.")
            listed = {r["id"]: r for r in capture_reports.get(data["dataset"], [])}
            if capture is not None:
                capture.stop()
            capture = capture_ui.ReportQueryCapture(data["dataset"], data["workspace"])
            payload = capture.start([listed[i] for i in data["reports"] if i in listed])
            return {"dataset": data["dataset"], "payload": payload}
        if action == "capture_checkpoint":
            if capture is None:
                raise ValueError("The report capture is no longer running.")
            return {"count": capture.checkpoint(data["nonce"], data["report_name"])}
        if action == "capture_finish":
            rows = capture.finish() if capture is not None else []
            capture = None
            return {"dataset": data.get("dataset"), "rows": rows}
        if action == "lakehouse_info":
            from sempy_labs.semantic_model._load_test_persist import (
                lakehouse_schemas,
            )

            return lakehouse_schemas(data["destination"], data["lakehouse_id"])
        if action == "format":
            queries = _format_queries([str(q) for q in data["queries"]])
            return {
                "queries": queries,
                "tokens": [_dax_spans(q) for q in queries],
                "index": data.get("index"),
            }
        if action == "query_run":
            if queries is not None and queries.active:
                raise ValueError("Wait for the running queries or cancel them.")
            if capture is not None and capture.active:
                raise ValueError("Wait for the report capture to finish or stop it.")
            warnings = io.StringIO()
            with redirect_stderr(warnings):
                items = _query_items(data)
            queries = _QueryRun(_query_config(data, names), items)
            return {
                "queryRun": queries.status(),
                "warning": warnings.getvalue().strip(),
            }
        if action in ("query_poll", "query_cancel"):
            if queries is None:
                return {"queryRun": {"active": False, "items": []}}
            if action == "query_cancel":
                queries.cancel(data.get("key"))
            return {"queryRun": queries.status()}
        if action not in ("probe", "start"):
            raise ValueError("No active load test.")
        if action == "start" and queries is not None and queries.active:
            raise ValueError("Wait for the running queries or cancel them.")
        if action == "start" and capture is not None and capture.active:
            raise ValueError("Wait for the report capture to finish or stop it.")
        active, response = _start(data, action == "probe")
        if active is not None:
            started[active.run_id] = response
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

    def highlight() -> None:
        request = widget.highlight_request or {}
        widget.highlights = {
            "seq": request.get("seq"),
            "items": {
                key: _dax_spans(str(text))
                for key, text in (request.get("items") or {}).items()
            },
        }

    widget.observe(lambda _: ui.run_widget_task(handle), names=["run"])
    widget.observe(lambda _: ui.run_widget_task(highlight), names=["highlight_request"])
    display(widget)
