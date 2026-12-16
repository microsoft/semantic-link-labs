"""
Workspace Monitoring query picker shared by interactive tools.

Lists the DAX queries that workspace monitoring captured for a semantic model
(as in the Tools app's workspace monitoring pane) and lets the user select
them.

Kernel side
    :func:`read_monitoring_queries` runs the KQL query and returns a
    JSON-ready payload for the frontend.

Frontend (anywidget ESM)
    Embed :data:`WORKSPACE_MONITORING_JS` in the widget's module and
    :func:`scoped_workspace_monitoring_css` in its stylesheet, then create the
    picker with ``sllsCreateWorkspaceMonitoring({ onLoad, onChange, actions })``
    and append its ``el``. Queries are only collected when the user selects
    "Collect queries"; changing the range, top or grouping does not reload.
    The host owns the kernel round trip: ``onLoad``
    receives ``{ range, top, grouped }`` and the host passes the payload of
    :func:`read_monitoring_queries` back with ``setResult``. The controller
    also exposes ``setLoading(flag)``, ``reset()``, ``selected()`` (the
    selected rows, slowest first) and ``loaded``.

    The host stylesheet must include ``SWITCH_CSS`` and
    ``SYNTAX_HIGHLIGHT_VARS`` from :mod:`sempy_labs._ui_components`. Include
    ``TABLE_COLUMN_RESIZE_JS`` in the module for resizable columns.
"""

from pathlib import Path
from typing import Any, Optional
from uuid import UUID

from sempy_labs import _ui_components as ui

# Fixed KQL timespans, as in the Tools app, so the range can't inject KQL.
MONITORING_RANGES = ("15m", "1h", "4h", "12h", "1d", "3d", "7d", "30d")
MAX_MONITORING_ROWS = 200
# Only the start of each query is colored; the rest is shown as plain text.
_COLOR_CHARS = 1500
_ICONS = ("search", "activity", "info", "external_link", "check_circle", "error_circle")


def monitoring_queries_kql(
    dataset_name: str, time_range: str = "1d", top: int = 50, grouped: bool = True
) -> str:
    """
    Returns the KQL that reads a semantic model's slowest recent DAX queries.

    Parameters
    ----------
    dataset_name : str
        The semantic model name (workspace monitoring logs the item name).
    time_range : str, default="1d"
        One of :data:`MONITORING_RANGES`.
    top : int, default=50
        The maximum number of rows, slowest first.
    grouped : bool, default=True
        If True, repeated runs of the same query are folded into one row with
        their run count, failed-run count, average duration and the details
        of the slowest run.

    Returns
    -------
    str
        The KQL query for the workspace monitoring database.
    """
    if time_range not in MONITORING_RANGES:
        raise ValueError("Choose a workspace monitoring time range.")
    name = (
        dataset_name.replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\n", "\\n")
        .replace("\r", "\\r")
    )
    kql = (
        "SemanticModelLogs\n"
        '| where OperationName == "QueryEnd" and '
        '(EventText startswith "EVALUATE" or EventText startswith "DEFINE")\n'
        f'| where ItemName == "{name}"\n'
        f"| where Timestamp >= ago({time_range})\n"
        # The engine appends e.g. "[WaitTime: 0 ms]", which differs per run.
        r'| extend Query = trim_end(@"\s*\[WaitTime:[^\]]*\]\s*", EventText)'
        "\n| extend ctx = parse_json(dynamic_to_json(ApplicationContext))\n"
        "| extend ReportId = tostring(ctx.Sources[0].ReportId), "
        "VisualId = tostring(ctx.Sources[0].VisualId)\n"
        # QueryEnd's Status is "Succeeded" or "Failed"; error codes are negative.
        '| extend Failed = Status =~ "Failed" or coalesce(StatusCode, 0) < 0\n'
    )
    if grouped:
        kql += (
            "| summarize Executions = count(), Failures = countif(Failed), "
            "AvgDurationMs = avg(DurationMs), Timestamp = max(Timestamp), "
            "arg_max(DurationMs, CpuTimeMs, ExecutingUser, ReportId, VisualId) "
            "by Query\n"
        )
    else:
        kql += (
            "| project Timestamp, DurationMs, CpuTimeMs, ExecutingUser, "
            "ReportId, VisualId, Query, Failures = toint(Failed)\n"
        )
    return kql + f"| top {int(top)} by DurationMs desc"


def _number(value: Any) -> Optional[float]:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number == number and abs(number) != float("inf") else None


def _text(value: Any) -> str:
    return "" if value is None or value != value else str(value)


def read_monitoring_queries(
    workspace: str | UUID,
    dataset_name: str,
    time_range: str = "1d",
    top: int = 50,
    grouped: bool = True,
) -> dict:
    """
    Reads the DAX queries workspace monitoring captured for a semantic model.

    Parameters
    ----------
    workspace : str | uuid.UUID
        The Fabric workspace name or ID of the semantic model.
    dataset_name : str
        The semantic model name.
    time_range : str, default="1d"
        One of :data:`MONITORING_RANGES`.
    top : int, default=50
        The maximum number of rows (1 to :data:`MAX_MONITORING_ROWS`).
    grouped : bool, default=True
        If True, repeated runs of the same query are folded into one row.

    Returns
    -------
    dict
        ``{"enabled", "grouped", "range", "rows"}`` for the frontend picker.
        ``enabled`` is False when workspace monitoring is not turned on for
        the workspace. Each row holds the query text and its syntax spans,
        timestamp, duration, CPU time, user, report, visual and ``failures``
        (failed runs; 0 or 1 when not grouped).
    """
    from sempy_labs._kusto import query_workspace_monitoring
    from sempy_labs.semantic_model._dax_perf import (
        _classify_dax_spans,
        _clean_monitoring_query,
    )

    try:
        top = min(MAX_MONITORING_ROWS, max(1, int(top)))
    except (TypeError, ValueError):
        top = 50
    kql = monitoring_queries_kql(dataset_name, time_range, top, grouped)
    reply = {"grouped": grouped, "range": time_range}
    try:
        df = query_workspace_monitoring(query=kql, workspace=workspace)
    except Exception as exc:
        # The database only exists once monitoring is enabled on the workspace.
        if "Monitoring KQL database" in str(exc):
            return {**reply, "enabled": False, "rows": []}
        raise
    records = df.to_dict("records")
    reports = {}
    if any(_text(record.get("ReportId")) for record in records):
        try:
            reports = {
                item["id"].lower(): item["name"]
                for item in ui._picker_items_from_api(
                    f"/v1/workspaces/{workspace}/reports"
                )
            }
        except Exception:
            pass
    rows = []
    for record in records:
        query = _clean_monitoring_query(_text(record.get("Query")))
        if not query:
            continue
        report_id = _text(record.get("ReportId"))
        rows.append(
            {
                "query": query,
                "tokens": _classify_dax_spans(query[:_COLOR_CHARS]),
                "timestamp": _text(record.get("Timestamp")),
                "durationMs": _number(record.get("DurationMs")),
                "avgMs": _number(record.get("AvgDurationMs")),
                "cpuMs": _number(record.get("CpuTimeMs")),
                "executions": _number(record.get("Executions")),
                # Failed runs: a count when grouped, otherwise 0 or 1.
                "failures": int(_number(record.get("Failures")) or 0),
                "user": _text(record.get("ExecutingUser")),
                "reportId": report_id,
                "report": reports.get(report_id.lower(), ""),
                "visualId": _text(record.get("VisualId")),
            }
        )
    return {**reply, "enabled": True, "rows": rows}


def scoped_workspace_monitoring_css(root_selector: str) -> str:
    """
    Returns the picker's CSS (and column-resize handles) scoped to a widget.

    Parameters
    ----------
    root_selector : str
        A CSS selector for the host widget's root container. Add it after the
        host's own CSS so the picker's rules take precedence.

    Returns
    -------
    str
        The scoped CSS.
    """
    css = Path(__file__).with_suffix(".css").read_text(encoding="utf-8")
    return ui._scope_css(root_selector, css) + ui.scoped_table_column_resize_css(
        root_selector
    )


def _load_js() -> str:
    js = Path(__file__).with_suffix(".js").read_text(encoding="utf-8")
    for key in _ICONS:
        js = js.replace(f"__SLLS_ICON_{key.upper()}__", ui.ICONS[key])
    return js


WORKSPACE_MONITORING_JS: str = _load_js()
