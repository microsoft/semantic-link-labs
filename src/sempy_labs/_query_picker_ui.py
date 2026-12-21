"""
Selectable query table shared by interactive tools.

Lists DAX queries with their timings and lets the user pick some of them, with
search, sortable and resizable columns, select-all and row actions. Used by
the workspace monitoring picker (:mod:`sempy_labs._workspace_monitoring_ui`)
and report query capture (:mod:`sempy_labs._report_capture_ui`).

Frontend (anywidget ESM)
    Embed :data:`QUERY_PICKER_JS` once in the widget's module (after
    ``TABLE_COLUMN_RESIZE_JS`` from :mod:`sempy_labs._ui_components` for
    resizable columns) and :func:`scoped_query_picker_css` in its stylesheet,
    after the tool's own CSS. Create the table with
    ``sllsCreateQueryPicker({ actions, onChange, searchPlaceholder })`` and
    append its ``el``. ``setRows(rows, { grouped, select })`` shows rows,
    ``setHint({ icon, title, text, link })`` shows a message instead, and
    ``selected()`` returns the chosen rows in their original order.

Rows
    ``query`` (DAX) and ``tokens`` (:func:`query_spans`) are required. The
    optional ``failures``, ``executions``, ``durationMs``, ``avgMs``,
    ``cpuMs``, ``timestamp``, ``user``, ``report``/``reportId`` and
    ``visualId`` fill columns, which are hidden when no row has a value.
    The host stylesheet must include ``SYNTAX_HIGHLIGHT_VARS``.
"""

from pathlib import Path

from sempy_labs import _ui_components as ui

# Only the start of each query is colored; the rest is shown as plain text.
_COLOR_CHARS = 1500
_ICONS = ("search", "external_link", "check_circle", "error_circle")


def query_spans(query: str) -> list:
    """
    Returns syntax-coloring spans for the start of a DAX query.

    Parameters
    ----------
    query : str
        The DAX query.

    Returns
    -------
    list
        ``{"text", "kind"}`` spans covering up to the first 1,500 characters.
    """
    from sempy_labs.semantic_model._dax_perf import _classify_dax_spans

    return _classify_dax_spans(query[:_COLOR_CHARS])


def scoped_query_picker_css(root_selector: str) -> str:
    """
    Returns the table's CSS (and column-resize handles) scoped to a widget.

    Parameters
    ----------
    root_selector : str
        A CSS selector for the host widget's root container.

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


QUERY_PICKER_JS: str = _load_js()
