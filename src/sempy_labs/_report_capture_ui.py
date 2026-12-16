"""
Report query capture shared by interactive tools.

Captures the DAX queries a report's visuals send, the way the DAX Perf
Optimizer does: the kernel traces the semantic model while the browser opens
each report out of sight and views every page.

Kernel side
    :func:`list_capture_reports` lists the reports bound to the model, in any
    workspace. :class:`ReportQueryCapture` starts the trace and returns the
    embed payload (``start``), collects the queries after each report
    (``checkpoint``) and returns the captured rows (``finish``), grouped by
    query in the format of :mod:`sempy_labs._query_picker_ui`.

Frontend (anywidget ESM)
    Embed :data:`REPORT_CAPTURE_JS` and :func:`scoped_report_capture_css`,
    plus the query picker's assets and ``SEARCH_SELECT_JS``/``MULTI_SELECT_JS``
    (and their CSS) from :mod:`sempy_labs._ui_components`. Create it with
    ``sllsCreateReportCapture({ onStart, onCheckpoint, onFinish, actions })``.
    The host owns the kernel round trips: pass the report list to
    ``setReports``; ``onStart(reportIds)`` starts the capture and the host
    passes the payload to ``capture(payload)``; ``onCheckpoint(report, index)``
    must return a promise that settles once the kernel has collected that
    report's queries; ``onFinish({ error, cancelled })`` finishes it and the
    host passes the rows to ``setResult`` (or calls ``fail()``).
    ``selected()`` returns the chosen rows in capture order.
"""

from datetime import datetime, timezone
import time
from typing import Optional
import uuid

from sempy_labs import _ui_components as ui
from sempy_labs._query_picker_ui import query_spans

# Only what's needed to time each query and its storage engine work.
_CAPTURE_EVENTS = ("QueryEnd", "VertiPaqSEQueryEnd")
_ICONS = ("camera", "report", "info", "stop")


def list_capture_reports(
    dataset_id: str, workspace_id: str, workspace_name: str = ""
) -> list[dict]:
    """
    Lists the reports bound to a semantic model, in any workspace.

    Parameters
    ----------
    dataset_id : str
        The semantic model ID.
    workspace_id : str
        The model's workspace ID.
    workspace_name : str, default=""
        The model's workspace name, used for reports found only in it.

    Returns
    -------
    list[dict]
        ``{"id", "name", "workspace", "workspaceId", "embedUrl"}`` dicts sorted
        by workspace and name. ``embedUrl`` may be empty; :class:`ReportQueryCapture`
        looks it up when the capture starts.
    """
    from sempy_labs.semantic_model._dax_perf import _list_reports_for_capture
    from sempy_labs.semantic_model._find_unused_objects import (
        _list_downstream_reports,
    )

    reports: dict = {}
    try:
        for report in _list_downstream_reports(dataset_id, workspace_id):
            reports[report["id"].lower()] = {
                "id": report["id"],
                "name": report["name"],
                "workspace": report["workspace"],
                "workspaceId": report["workspace_id"],
                "embedUrl": "",
            }
    except Exception:
        pass
    # The downstream relations API is in preview; the model's own workspace
    # is also listed directly (with embed URLs).
    try:
        for report in _list_reports_for_capture(dataset_id, workspace_id):
            entry = reports.setdefault(
                report["id"].lower(),
                {
                    "id": report["id"],
                    "name": report["name"],
                    "workspace": workspace_name,
                    "workspaceId": workspace_id,
                    "embedUrl": "",
                },
            )
            entry["embedUrl"] = entry["embedUrl"] or report["embed_url"]
            entry["workspace"] = entry["workspace"] or workspace_name
    except Exception:
        pass
    return sorted(
        reports.values(), key=lambda r: (r["workspace"].lower(), r["name"].lower())
    )


def _embed_url(report: dict) -> str:
    from sempy_labs._helper_functions import _base_api

    try:
        return _base_api(
            request=f"/v1.0/myorg/groups/{report['workspaceId']}/reports/{report['id']}",
            client="fabric_sp",
        ).json()["embedUrl"]
    except Exception:
        return (
            "https://app.powerbi.com/reportEmbed"
            f"?reportId={report['id']}&groupId={report['workspaceId']}"
        )


class ReportQueryCapture:
    """
    Kernel half of a report query capture: a trace on the semantic model whose
    new ``QueryEnd`` events are collected after the browser views each report.

    Parameters
    ----------
    dataset_id : str
        The semantic model ID.
    workspace_id : str
        The model's workspace ID.
    """

    def __init__(self, dataset_id: str, workspace_id: str):
        self.dataset_id, self.workspace_id = str(dataset_id), str(workspace_id)
        self.nonce = ""
        self._connection = None
        self._trace = None
        self._baseline = 0
        self._queries: list[dict] = []

    @property
    def active(self) -> bool:
        return self._trace is not None

    def start(self, reports: list[dict]) -> dict:
        """
        Starts the trace and returns the browser payload for the reports.

        Parameters
        ----------
        reports : list[dict]
            Reports from :func:`list_capture_reports`.

        Returns
        -------
        dict
            ``{"nonce", "token", "reports"}`` for ``capture(payload)``.
        """
        import sempy.fabric as fabric
        from sempy_labs.report._generate_embed_token import generate_embed_token
        from sempy_labs.semantic_model._dax_perf import _TEST_EVENT_SCHEMA

        if not reports:
            raise ValueError("Select at least one report.")
        self.stop()
        try:
            reports = [
                {
                    "id": r["id"],
                    "name": r["name"],
                    "workspace": r.get("workspace", ""),
                    "embedUrl": r.get("embedUrl") or _embed_url(r),
                }
                for r in reports
            ]
            token = generate_embed_token(
                dataset_ids=[self.dataset_id], report_ids=[r["id"] for r in reports]
            )
            if not token:
                raise RuntimeError("Power BI did not return an embed token.")
            self._connection = fabric.create_trace_connection(
                dataset=self.dataset_id, workspace=self.workspace_id
            )
            self._trace = self._connection.create_trace(
                {event: _TEST_EVENT_SCHEMA[event] for event in _CAPTURE_EVENTS}
            )
            self._trace.start()
            self._baseline = self._warm_up()
        except Exception:
            self.stop()
            raise
        self.nonce = uuid.uuid4().hex
        self._queries = []
        return {"nonce": self.nonce, "token": token, "reports": reports}

    def _logs(self):
        from sempy_labs.semantic_model._dax_perf import _get_trace_logs

        return _get_trace_logs(self._trace)

    def _warm_up(self) -> int:
        """
        Waits until the new trace records a query, so the first report's
        queries aren't missed, and returns the log length to start from.
        """
        import sempy.fabric as fabric

        try:
            fabric.evaluate_dax(
                dataset=self.dataset_id,
                workspace=self.workspace_id,
                dax_string="EVALUATE {1}",
            )
        except Exception:
            return 0
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            time.sleep(0.2)
            logs = self._logs()
            if logs is not None and "QueryEnd" in set(
                logs.get("Event Class", logs.get("EventClass", []))
            ):
                return len(logs)
        return 0

    def _check(self, nonce: str) -> None:
        if not self.active or nonce != self.nonce:
            raise RuntimeError("The report capture is no longer running.")

    def checkpoint(self, nonce: str, report_name: str) -> int:
        """
        Collects the queries traced since the previous checkpoint.

        Parameters
        ----------
        nonce : str
            The capture's nonce from :meth:`start`.
        report_name : str
            The report the browser just viewed.

        Returns
        -------
        int
            The number of queries collected for the report.
        """
        from sempy_labs.semantic_model._dax_perf import (
            _captured_queries_from_df,
            _clean_monitoring_query,
        )

        self._check(nonce)
        # Let the last page's trace events arrive.
        time.sleep(0.8)
        logs = self._logs()
        start, total = self._baseline, 0 if logs is None else len(logs)
        new = logs.iloc[start:].reset_index(drop=True) if total > start else None
        self._baseline = max(total, start)
        stamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
        captured = _captured_queries_from_df(new) if new is not None else []
        # The engine appends e.g. "[WaitTime: 0 ms]", which isn't part of the query.
        captured = [
            {**item, "dax_query": query}
            for item in captured
            if (query := _clean_monitoring_query(item["dax_query"]))
        ]
        self._queries.extend(
            {**item, "report": report_name, "timestamp": stamp} for item in captured
        )
        return len(captured)

    def finish(self, nonce: Optional[str] = None) -> list[dict]:
        """
        Stops the trace and returns the captured queries, one row per query
        in the order first seen.

        Parameters
        ----------
        nonce : str, default=None
            The capture's nonce; when given it must match :meth:`start`.

        Returns
        -------
        list[dict]
            Query picker rows with runs, max and average duration, the CPU of
            the slowest run, the last capture time and the reports.
        """
        if nonce is not None and nonce != self.nonce:
            raise RuntimeError("The report capture is no longer running.")
        self.stop()
        groups: dict = {}
        for item in self._queries:
            groups.setdefault(item["dax_query"], []).append(item)
        rows = []
        for query, runs in groups.items():
            slowest = max(runs, key=lambda run: run["duration"])
            reports = list(
                dict.fromkeys(run["report"] for run in runs if run["report"])
            )
            rows.append(
                {
                    "query": query,
                    "tokens": query_spans(query),
                    "executions": len(runs),
                    "durationMs": slowest["duration"],
                    "avgMs": sum(run["duration"] for run in runs) / len(runs),
                    "cpuMs": slowest["cpu"],
                    "timestamp": runs[-1]["timestamp"],
                    "report": ", ".join(reports),
                }
            )
        self._queries = []
        return rows

    def stop(self) -> None:
        """Drops the trace and closes its connection."""
        trace, connection = self._trace, self._connection
        self._trace = self._connection = None
        if trace is not None:
            try:
                trace.drop()
            except Exception:
                pass
        if connection is not None:
            try:
                connection.disconnect_and_dispose()
            except Exception:
                pass


def scoped_report_capture_css(root_selector: str) -> str:
    """
    Returns the capture controls' CSS scoped to a widget.

    Parameters
    ----------
    root_selector : str
        A CSS selector for the host widget's root container.

    Returns
    -------
    str
        The scoped CSS.
    """
    from pathlib import Path

    css = Path(__file__).with_suffix(".css").read_text(encoding="utf-8")
    return ui._scope_css(root_selector, css)


def _load_js() -> str:
    from pathlib import Path

    js = Path(__file__).with_suffix(".js").read_text(encoding="utf-8")
    for key in _ICONS:
        js = js.replace(f"__SLLS_ICON_{key.upper()}__", ui.ICONS[key])
    return js


REPORT_CAPTURE_JS: str = _load_js()
