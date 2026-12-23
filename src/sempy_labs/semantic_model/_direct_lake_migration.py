import re
from typing import Optional
from uuid import UUID
from sempy._utils._log import log
from sempy_labs._ui_components import display_widget, silent_ui

# Source types offered by the migration wizard (mirrors the reference tool).
_MIGRATION_SOURCE_TYPES = ["Lakehouse", "Warehouse"]

_DIRECT_LAKE_DOCS_URL = (
    "https://learn.microsoft.com/power-bi/enterprise/directlake-overview"
    "#known-issues-and-limitations"
)

# A field-parameter field reference looks like 'Table'[Column], Table[Column]
# or [Measure] inside a NAMEOF() call.
_FP_FIELD_REGEX = re.compile(r"(?:'(?P<tq>[^']+)'|(?P<tu>\w+))?\[(?P<o>[^\]]+)\]")


def _mig_key(table_name: str, object_name: str) -> str:
    """Build the "table|object" key used to track removed columns/measures."""
    return f"{table_name}|{object_name}"


def _default_entity_name(table_name: str) -> str:
    """Name of the delta table a model table maps to when no override is given."""
    import sempy_labs._icons as icons

    name = table_name
    for char in icons.special_characters:
        name = name.replace(char, "")
    return name


def _table_mapping(table_mappings, table_name, default_schema, default_entity):
    """Resolve the (schema, entity) a model table maps to, applying any
    per-table override captured on the wizard's Configure screen."""
    override = (table_mappings or {}).get(table_name) or {}
    schema = (override.get("schema") or "").strip() or default_schema
    entity = (override.get("table") or "").strip() or default_entity
    return schema, entity


def _split_top_level(text: str):
    """Split a string on commas that sit at the top level (outside any
    parentheses, braces, brackets, or string literal)."""
    parts = []
    depth = 0
    in_string = False
    start = 0
    for i, ch in enumerate(text):
        if in_string:
            if ch == '"':
                in_string = False
            continue
        if ch == '"':
            in_string = True
        elif ch in "({[":
            depth += 1
        elif ch in ")}]":
            depth -= 1
        elif ch == "," and depth == 0:
            parts.append(text[start:i])
            start = i + 1
    parts.append(text[start:])
    return parts


def _find_matching_paren(text, open_index):
    """Return the index of the ')' matching the '(' at open_index (ignoring
    parentheses inside string literals)."""
    depth = 0
    in_string = False
    for i in range(open_index, len(text)):
        c = text[i]
        if in_string:
            if c == '"':
                in_string = False
            continue
        if c == '"':
            in_string = True
        elif c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
            if depth == 0:
                return i
    return -1


def _first_top_level_arg(inner):
    """Return the first top-level (comma-separated) argument within a call's
    argument list, ignoring commas nested in brackets or strings."""
    depth = 0
    in_string = False
    for i, c in enumerate(inner):
        if in_string:
            if c == '"':
                in_string = False
            continue
        if c == '"':
            in_string = True
        elif c in "({[":
            depth += 1
        elif c in ")}]":
            depth -= 1
        elif c == "," and depth == 0:
            return inner[:i]
    return inner


def _strip_range_filters(m):
    """Remove every ``Table.SelectRows(src, each ...)`` step whose predicate
    references the incremental-refresh RangeStart/RangeEnd parameters, replacing
    it with its source argument (best-effort). Mirrors the reference tool."""
    if not m:
        return m or ""
    token = "Table.SelectRows("
    result = m
    for _guard in range(200):
        rewritten = False
        search_from = 0
        while True:
            idx = result.find(token, search_from)
            if idx < 0:
                break
            open_p = idx + len(token) - 1
            close_p = _find_matching_paren(result, open_p)
            if close_p < 0:
                search_from = idx + len(token)
                continue
            inner = result[open_p + 1 : close_p]
            lowered = inner.lower()
            if "rangestart" in lowered or "rangeend" in lowered:
                first_arg = _first_top_level_arg(inner).strip()
                result = result[:idx] + first_arg + result[close_p + 1 :]
                rewritten = True
                break
            search_from = idx + len(token)
        if not rewritten:
            break
    return result


def _partition_query(partition):
    """The M / native-query text backing a partition, or None (e.g. for a
    calculated partition)."""
    src = partition.Source
    expr = getattr(src, "Expression", None)
    if expr:
        return expr
    query = getattr(src, "Query", None)
    if query:
        return query
    return None


def _row_removed_reference(row, removed_tables, removed_columns, removed_measures):
    """Return the field reference (e.g. 'Sales'[Amount]) in a field-parameter
    row that points at a dropped object, or None when every reference in the
    row survives the migration."""
    for m in _FP_FIELD_REGEX.finditer(row):
        table = m.group("tq") or m.group("tu") or ""
        obj = m.group("o")
        if table:
            if (
                table in removed_tables
                or _mig_key(table, obj) in removed_columns
                or _mig_key(table, obj) in removed_measures
            ):
                return m.group(0).strip()
        else:
            # A measure reference with no table qualifier (e.g. [Sales]).
            suffix = f"|{obj}"
            if any(k.endswith(suffix) for k in removed_measures):
                return m.group(0).strip()
    return None


def _rewrite_field_parameter_dax(
    dax, removed_tables, removed_columns, removed_measures
):
    """Rewrite a field-parameter table-constructor DAX, dropping the individual
    rows whose field references a migrated-away object. Returns a tuple of the
    rewritten DAX (empty string when every row was dropped) and the list of
    removed field references."""
    removed = []
    if not dax:
        return dax, removed
    open_i = dax.find("{")
    close_i = dax.rfind("}")
    if open_i < 0 or close_i <= open_i:
        return dax, removed
    prefix = dax[: open_i + 1]
    suffix = dax[close_i:]
    body = dax[open_i + 1 : close_i]
    kept = []
    for row in _split_top_level(body):
        if not row.strip():
            continue
        dead = _row_removed_reference(
            row, removed_tables, removed_columns, removed_measures
        )
        if dead is not None:
            removed.append(dead)
        else:
            kept.append(row.strip())
    if not kept:
        return "", removed
    return prefix + "\n\t" + ",\n\t".join(kept) + "\n" + suffix, removed


def _expand_dependents(
    dep_df,
    removed_tables,
    removed_columns,
    removed_measures,
    unsupported,
    calc_tables=None,
):
    """Transitively add measures / calculated columns that reference a removed
    object to the removal sets (mirrors the reference migration tool). Calculated
    tables listed in ``calc_tables`` which reference a removed object are removed
    as well (field parameters are excluded as their DAX is rewritten instead)."""
    if dep_df is None or getattr(dep_df, "empty", True):
        return
    calc_tables = calc_tables or set()

    def _clean(v):
        # Coerce None / NaN (v != v) to an empty string.
        return "" if v is None or (isinstance(v, float) and v != v) else str(v)

    rows = [
        {
            "table": _clean(r["Table Name"]),
            "object": _clean(r["Object Name"]),
            "type": _clean(r["Object Type"]).upper().replace(" ", "_"),
            "ref_table": _clean(r["Referenced Table"]),
            "ref_object": _clean(r["Referenced Object"]),
        }
        for _, r in dep_df.iterrows()
    ]

    def _is_removed_ref(ref_table, ref_object):
        if ref_table in removed_tables:
            return True
        key = _mig_key(ref_table, ref_object)
        return key in removed_columns or key in removed_measures

    changed = True
    while changed:
        changed = False
        for r in rows:
            if r["table"] in removed_tables:
                continue
            if not _is_removed_ref(r["ref_table"], r["ref_object"]):
                continue
            key = _mig_key(r["table"], r["object"])
            reason = (
                f"Depends on '{r['ref_table']}'"
                + (f"[{r['ref_object']}]" if r["ref_object"] else "")
                + ", which is not migrated."
            )
            if "MEASURE" in r["type"] and key not in removed_measures:
                removed_measures.add(key)
                changed = True
                unsupported.append(
                    {
                        "category": "Dependent object",
                        "table": r["table"],
                        "name": r["object"],
                        "reason": reason,
                    }
                )
            elif "CALC_COLUMN" in r["type"] and key not in removed_columns:
                removed_columns.add(key)
                changed = True
                unsupported.append(
                    {
                        "category": "Dependent object",
                        "table": r["table"],
                        "name": r["object"],
                        "reason": reason,
                    }
                )
            elif "CALC_TABLE" in r["type"] and r["table"] in calc_tables:
                removed_tables.add(r["table"])
                changed = True
                unsupported.append(
                    {
                        "category": "Calculated table",
                        "table": r["table"],
                        "name": r["table"],
                        "reason": reason,
                    }
                )


def _resolve_field_parameter_removals(
    dep_df,
    field_parameters,
    removed_tables,
    removed_columns,
    removed_measures,
    unsupported,
    calc_tables=None,
):
    """Alternate dependency expansion and field-parameter rewriting until the
    removal sets stabilize.

    Emptying a field parameter removes it, which may remove calculated tables
    (and measures / calculated columns) depending on it, which may in turn
    invalidate references in other field parameters. Each field parameter is
    therefore rewritten from its original DAX on every pass.

    ``field_parameters`` (table name -> DAX) is updated in place: emptied field
    parameters are deleted (and added to ``removed_tables``) and the surviving
    ones are set to their rewritten DAX. Returns a dict mapping each surviving
    field parameter to a tuple of its original DAX and the list of removed
    field references.
    """
    originals = dict(field_parameters)
    removed_refs_by_table = {}
    while True:
        _expand_dependents(
            dep_df,
            removed_tables,
            removed_columns,
            removed_measures,
            unsupported,
            calc_tables,
        )
        emptied = False
        for tname in list(field_parameters.keys()):
            rewritten, removed_refs = _rewrite_field_parameter_dax(
                originals[tname],
                removed_tables,
                removed_columns,
                removed_measures,
            )
            if rewritten is None or not rewritten.strip():
                # Every field referenced a dropped object — drop the table.
                del field_parameters[tname]
                removed_refs_by_table.pop(tname, None)
                removed_tables.add(tname)
                unsupported.append(
                    {
                        "category": "Field parameter",
                        "table": tname,
                        "name": tname,
                        "reason": "Every field references an object that is not migrated.",
                    }
                )
                emptied = True
                continue
            field_parameters[tname] = rewritten
            removed_refs_by_table[tname] = removed_refs
        if not emptied:
            break

    return {
        tname: (originals[tname], removed_refs_by_table[tname])
        for tname in field_parameters
    }


_WIDGET_CSS = """
.slls-mdl {
    --slls-bg-solid: #ffffff;
    --slls-surface: rgba(255, 255, 255, 0.85);
    --slls-surface-2: rgba(0, 0, 0, 0.025);
    --slls-border: rgba(0, 0, 0, 0.08);
    --slls-border-strong: rgba(0, 0, 0, 0.14);
    --slls-text: #1d1d1f;
    --slls-text-secondary: #6e6e73;
    --slls-text-tertiary: #8a8a8e;
    --slls-accent: #007AFF;
    --slls-accent-hover: #0a6cdb;
    --slls-accent-soft: rgba(0, 122, 255, 0.12);
    --slls-orange: #FF9500;
    --slls-orange-soft: rgba(255, 149, 0, 0.14);
    --slls-success: #34c759;
    --slls-success-soft: rgba(52, 199, 89, 0.14);
    --slls-danger: #ff3b30;
    --slls-danger-soft: rgba(255, 59, 48, 0.12);
    --slls-radius: 14px;
    --slls-radius-sm: 8px;
    --slls-shadow: 0 1px 2px rgba(0,0,0,0.04), 0 8px 24px rgba(0,0,0,0.06);
    --ui-bg-solid: var(--slls-bg-solid);
    --ui-bg: var(--slls-bg-solid);
    --ui-bg-secondary: var(--slls-surface-2);
    --ui-surface: var(--slls-surface);
    --ui-surface-2: var(--slls-surface-2);
    --ui-border: var(--slls-border);
    --ui-border-strong: var(--slls-border-strong);
    --ui-text: var(--slls-text);
    --ui-text-secondary: var(--slls-text-secondary);
    --ui-text-tertiary: var(--slls-text-tertiary);
    --ui-accent: var(--slls-accent);
    --ui-accent-soft: var(--slls-accent-soft);
    --ui-shadow-lg: var(--slls-shadow);
    font-family: -apple-system, BlinkMacSystemFont, "SF Pro Text", "SF Pro Display",
        "Helvetica Neue", Helvetica, Arial, sans-serif;
    -webkit-font-smoothing: antialiased;
    color: var(--slls-text);
    width: 100%;
    max-width: 960px;
    background: var(--slls-bg-solid);
    border: 1px solid var(--slls-border);
    border-radius: var(--slls-radius);
    box-shadow: var(--slls-shadow);
    padding: 24px;
    box-sizing: border-box;
    position: relative;
}
@media (prefers-color-scheme: dark) { .slls-mdl.slls-mdl-auto { --slls-bg-solid: #1c1c1e; --slls-surface: rgba(255,255,255,0.04); --slls-surface-2: rgba(255,255,255,0.03); --slls-border: rgba(255,255,255,0.08); --slls-border-strong: rgba(255,255,255,0.16); --slls-text: #f5f5f7; --slls-text-secondary: #a1a1a6; --slls-text-tertiary: #6e6e73; --slls-accent-soft: rgba(10,132,255,0.18); --slls-accent: #0A84FF; --slls-shadow: 0 1px 2px rgba(0,0,0,0.4), 0 8px 24px rgba(0,0,0,0.5); } }
.slls-mdl.slls-mdl-dark { --slls-bg-solid: #1c1c1e; --slls-surface: rgba(255,255,255,0.04); --slls-surface-2: rgba(255,255,255,0.03); --slls-border: rgba(255,255,255,0.08); --slls-border-strong: rgba(255,255,255,0.16); --slls-text: #f5f5f7; --slls-text-secondary: #a1a1a6; --slls-text-tertiary: #6e6e73; --slls-accent-soft: rgba(10,132,255,0.18); --slls-accent: #0A84FF; --slls-shadow: 0 1px 2px rgba(0,0,0,0.4), 0 8px 24px rgba(0,0,0,0.5); }
.slls-mdl * { box-sizing: border-box; }

/* Fullscreen: fill the viewport and drop the framing chrome. Notebook hosts
   often block the native Fullscreen API, so a CSS overlay (position: fixed
   covering the viewport) is the reliable primary mechanism; native fullscreen
   is attempted as a best-effort enhancement. */
.slls-mdl.slls-mdl-fs { position: fixed; inset: 0; z-index: 2147483000; width: 100vw; height: 100vh; max-width: none; margin: 0; border: none; border-radius: 0; box-shadow: none; overflow: auto; }
.slls-mdl:fullscreen, .slls-mdl:-webkit-full-screen { width: 100vw; height: 100vh; max-width: none; margin: 0; border: none; border-radius: 0; box-shadow: none; overflow: auto; }

.slls-mdl-header { display: flex; align-items: center; gap: 12px; margin-bottom: 18px; flex-wrap: wrap; }
.slls-mdl-badge { display: inline-flex; align-items: center; justify-content: center; width: 40px; height: 40px; border-radius: 12px; background: var(--slls-accent-soft); color: var(--slls-accent); flex-shrink: 0; }
.slls-mdl-badge svg { width: 22px; height: 22px; }
.slls-mdl-titlewrap { display: flex; flex-direction: column; min-width: 0; }
.slls-mdl-head-spacer { flex: 1 1 auto; }
.slls-mdl-title { font-size: 20px; font-weight: 600; letter-spacing: -0.01em; line-height: 1.15; }
.slls-mdl-subtitle { font-size: 12px; color: var(--slls-text-secondary); margin-top: 2px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; max-width: 620px; }
.slls-mdl-subtitle .slls-mdl-sep { color: var(--slls-text-tertiary); margin: 0 6px; }
.slls-mdl-subtitle b { color: var(--slls-text); font-weight: 500; }
.slls-mdl-hdr-ctrls { display: flex; align-items: center; gap: 8px; }

.slls-mdl-steps { display: flex; align-items: center; gap: 6px; margin-bottom: 18px; flex-wrap: wrap; }
.slls-mdl-step { display: flex; align-items: center; gap: 7px; font-size: 12.5px; color: var(--slls-text-tertiary); }
.slls-mdl-step-dot { width: 22px; height: 22px; border-radius: 50%; display: inline-flex; align-items: center; justify-content: center; font-size: 12px; font-weight: 600; border: 1px solid var(--slls-border-strong); background: var(--slls-surface); }
.slls-mdl-step.is-active { color: var(--slls-text); font-weight: 600; }
.slls-mdl-step.is-active .slls-mdl-step-dot { background: var(--slls-accent); border-color: var(--slls-accent); color: #fff; }
.slls-mdl-step.is-done .slls-mdl-step-dot { background: var(--slls-success); border-color: var(--slls-success); color: #fff; }
.slls-mdl-step-line { width: 22px; height: 1px; background: var(--slls-border-strong); }

.slls-mdl-select, .slls-mdl-input {
    appearance: none; -webkit-appearance: none;
    background: var(--slls-surface);
    border: 1px solid var(--slls-border-strong);
    border-radius: 999px;
    padding: 8px 14px;
    font-size: 13.5px;
    color: var(--slls-text);
    font-family: inherit;
    width: 100%;
    transition: border-color 120ms ease, box-shadow 120ms ease;
}
.slls-mdl-select {
    cursor: pointer;
    padding-right: 32px;
    background-image: url("data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='10' height='6' viewBox='0 0 10 6'><path fill='%236e6e73' d='M0 0l5 6 5-6z'/></svg>");
    background-repeat: no-repeat;
    background-position: right 12px center;
    text-overflow: ellipsis; overflow: hidden; white-space: nowrap;
}
.slls-mdl-select:hover, .slls-mdl-input:hover { border-color: var(--slls-text-tertiary); }
.slls-mdl-select:focus, .slls-mdl-input:focus { outline: none; border-color: var(--slls-accent); box-shadow: 0 0 0 3px var(--slls-accent-soft); }
.slls-mdl-select option, .slls-mdl-select optgroup { background: #ffffff; color: #1d1d1f; }
@media (prefers-color-scheme: dark) { .slls-mdl.slls-mdl-auto .slls-mdl-select option { background: #2c2c2e; color: #f5f5f7; } }
.slls-mdl.slls-mdl-dark .slls-mdl-select option { background: #2c2c2e; color: #f5f5f7; }
.slls-mdl-input::placeholder { color: var(--slls-text-tertiary); }
.slls-mdl-input:disabled { opacity: 0.5; cursor: not-allowed; }

.slls-mdl-btn {
    appearance: none;
    border: 1px solid var(--slls-border-strong);
    background: var(--slls-surface);
    color: var(--slls-text);
    font-family: inherit; font-size: 13.5px; font-weight: 500;
    padding: 8px 16px;
    border-radius: 999px;
    cursor: pointer;
    display: inline-flex; align-items: center; gap: 7px;
    transition: background 120ms ease, border-color 120ms ease, transform 80ms ease, box-shadow 120ms ease, opacity 120ms ease;
}
.slls-mdl-btn svg { width: 15px; height: 15px; }
.slls-mdl-btn:hover { background: var(--slls-surface-2); border-color: var(--slls-text-tertiary); }
.slls-mdl-btn:active { transform: scale(0.97); }
.slls-mdl-btn:disabled { opacity: 0.4; cursor: not-allowed; }
.slls-mdl-btn-primary { background: var(--slls-accent); border-color: var(--slls-accent); color: #fff; }
.slls-mdl-btn-primary:hover { background: var(--slls-accent-hover); border-color: var(--slls-accent-hover); }
.slls-mdl-btn-icon { width: 32px; height: 32px; padding: 0; justify-content: center; border-radius: 50%; }
.slls-mdl-btn-icon svg { width: 17px; height: 17px; }

.slls-mdl-body { min-height: 220px; }
.slls-mdl-footer { display: flex; align-items: center; justify-content: space-between; gap: 12px; margin-top: 22px; }
.slls-mdl-footer-end { justify-content: flex-end; }

/* Model / workspace picker ("connect" screen) */
.slls-mdl-picker { display: flex; align-items: flex-start; justify-content: stretch; min-height: 430px; }
.slls-mdl-picker-panel { width: 100%; padding: 16px; border: 1px solid var(--slls-border); border-radius: 14px; background: var(--slls-surface); }
.slls-mdl-picker-top { display: flex; align-items: center; justify-content: space-between; gap: 16px; margin-bottom: 14px; }
.slls-mdl-picker-head { min-width: 0; }
.slls-mdl-picker-title { margin: 0; font-size: 14px; font-weight: 600; color: var(--slls-text); }
.slls-mdl-picker-sub { font-size: 12.5px; color: var(--slls-text-secondary); margin-top: 3px; }
.slls-mdl-picker-reload { display: inline-flex; align-items: center; justify-content: center; flex: 0 0 auto; width: 32px; height: 32px; padding: 0; border: 1px solid var(--slls-border-strong); border-radius: 50%; background: var(--slls-surface); color: var(--slls-text); cursor: pointer; }
.slls-mdl-picker-reload:hover { border-color: var(--slls-text-tertiary); background: var(--slls-surface-2); }
.slls-mdl-picker-reload:disabled { opacity: 0.5; cursor: not-allowed; }
.slls-mdl-picker-reload svg { width: 14px; height: 14px; }
.slls-mdl-picker-reload.is-loading svg { animation: slls-mdl-spin 0.8s linear infinite; }
.slls-mdl-picker-fields { display: flex; align-items: flex-end; gap: 10px; flex-wrap: wrap; }
.slls-mdl-picker-field { display: flex; flex: 1 1 240px; flex-direction: column; gap: 5px; min-width: 0; }
.slls-mdl-picker-field .slls-ss-btn { border-radius: 999px; padding: 7px 12px 7px 15px; background: var(--slls-surface); font-size: 13.5px; }
.slls-mdl-picker-field .slls-ss-panel { z-index: 90; }
.slls-mdl-picker-actions { display: flex; align-items: center; gap: 10px; flex: 0 0 auto; }
@media (max-width: 640px) {
    .slls-mdl-picker { min-height: 360px; }
    .slls-mdl-picker-fields { align-items: stretch; flex-direction: column; }
    .slls-mdl-picker-actions { justify-content: flex-end; }
}

.slls-mdl-field { display: flex; flex-direction: column; gap: 5px; margin-bottom: 14px; }
.slls-mdl-label { font-size: 11px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.04em; color: var(--slls-text-tertiary); }
.slls-mdl-grid { display: grid; grid-template-columns: minmax(0, 1fr) minmax(0, 1fr); gap: 14px; margin-bottom: 14px; }
.slls-mdl-grid > .slls-mdl-field { margin-bottom: 0; min-width: 0; }

.slls-mdl-stats { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 12px; margin-bottom: 18px; }
.slls-mdl-stat { border: 1px solid var(--slls-border); border-radius: var(--slls-radius-sm); background: var(--slls-surface); padding: 14px 16px; display: flex; flex-direction: column; gap: 4px; }
.slls-mdl-stat-label { font-size: 11px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.04em; color: var(--slls-text-tertiary); }
.slls-mdl-stat-value { font-size: 26px; font-weight: 600; letter-spacing: -0.02em; }
.slls-mdl-stat.is-ok { border-color: rgba(52,199,89,0.3); background: var(--slls-success-soft); }
.slls-mdl-stat.is-ok .slls-mdl-stat-value { color: var(--slls-success); }
.slls-mdl-stat.is-warn { border-color: rgba(255,149,0,0.3); background: var(--slls-orange-soft); }
.slls-mdl-stat.is-warn .slls-mdl-stat-value { color: var(--slls-orange); }

.slls-mdl-link { display: inline-flex; align-items: center; gap: 6px; color: var(--slls-accent); font-size: 13px; font-weight: 500; text-decoration: none; margin-bottom: 14px; }
.slls-mdl-link:hover { text-decoration: underline; }
.slls-mdl-link svg { width: 14px; height: 14px; }

.slls-mdl-group { border: 1px solid var(--slls-border); border-radius: var(--slls-radius-sm); overflow: hidden; margin-bottom: 12px; }
.slls-mdl-group-head { background: var(--slls-surface-2); padding: 8px 14px; font-size: 12.5px; font-weight: 600; }
.slls-mdl-group-item { padding: 8px 14px; border-top: 1px solid var(--slls-border); display: flex; flex-direction: column; gap: 2px; }
.slls-mdl-group-item .slls-mdl-obj { font-size: 13px; }
.slls-mdl-group-item .slls-mdl-obj .slls-mdl-tblname { color: var(--slls-text-tertiary); }
.slls-mdl-group-item .slls-mdl-reason { font-size: 11.5px; color: var(--slls-text-secondary); }

.slls-mdl-note { display: flex; align-items: flex-start; gap: 10px; border-radius: var(--slls-radius-sm); padding: 12px 14px; margin-bottom: 14px; font-size: 12.5px; line-height: 1.45; }
.slls-mdl-note svg { width: 16px; height: 16px; flex-shrink: 0; margin-top: 1px; }
.slls-mdl-note-warn { background: var(--slls-orange-soft); color: var(--slls-text); }
.slls-mdl-note-warn svg { color: var(--slls-orange); }
.slls-mdl-note-err { background: var(--slls-danger-soft); color: var(--slls-text); }
.slls-mdl-note-err svg { color: var(--slls-danger); }
.slls-mdl-note-info { background: var(--slls-accent-soft); color: var(--slls-text); }
.slls-mdl-note-info svg { color: var(--slls-accent); }

.slls-mdl-radio { display: flex; align-items: flex-start; gap: 10px; border: 1px solid var(--slls-border-strong); border-radius: var(--slls-radius-sm); padding: 12px 14px; cursor: pointer; margin-bottom: 10px; transition: border-color 120ms ease, background 120ms ease; }
.slls-mdl-radio:hover { background: var(--slls-surface-2); }
.slls-mdl-radio.is-selected { border-color: var(--slls-accent); background: var(--slls-accent-soft); }
.slls-mdl-radio input { margin-top: 3px; accent-color: var(--slls-accent); }
.slls-mdl-radio-title { font-size: 13.5px; font-weight: 500; }
.slls-mdl-radio-desc { font-size: 12px; color: var(--slls-text-secondary); line-height: 1.4; margin-top: 2px; }

.slls-mdl-code { background: var(--slls-surface-2); border: 1px solid var(--slls-border); border-radius: var(--slls-radius-sm); padding: 12px 14px; font-family: "SF Mono", ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 12px; line-height: 1.5; white-space: pre-wrap; word-break: break-word; max-height: 260px; overflow: auto; margin-bottom: 14px; }
.slls-mdl-plan { border: 1px solid var(--slls-border); border-radius: var(--slls-radius-sm); overflow: hidden; margin-bottom: 14px; }
.slls-mdl-plan-row { padding: 8px 14px; border-top: 1px solid var(--slls-border); display: flex; align-items: center; gap: 8px; font-size: 13px; }
.slls-mdl-plan-row:first-child { border-top: none; }
.slls-mdl-plan-row svg { width: 15px; height: 15px; color: var(--slls-text-tertiary); flex-shrink: 0; }
.slls-mdl-plan-row .slls-mdl-cols { color: var(--slls-text-tertiary); font-size: 12px; margin-left: auto; }

.slls-mdl-rpt-row { padding: 9px 14px; border-top: 1px solid var(--slls-border); display: flex; align-items: center; gap: 12px; font-size: 13px; }
.slls-mdl-rpt-row:first-child { border-top: none; }
.slls-mdl-rpt-name { flex: 1; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.slls-mdl-rpt-row .slls-mdl-pill { margin-left: auto; flex-shrink: 0; }
.slls-mdl-rpt-head { display: flex; align-items: center; justify-content: space-between; margin: 4px 0 8px 0; }
.slls-mdl-linkbtn { background: none; border: none; color: var(--slls-accent); font-family: inherit; font-size: 12.5px; font-weight: 500; cursor: pointer; padding: 0; }
.slls-mdl-linkbtn:disabled { color: var(--slls-text-tertiary); cursor: default; }

/* iOS-style toggle switch */
.slls-mdl-switch { position: relative; display: inline-block; width: 36px; height: 20px; flex-shrink: 0; }
.slls-mdl-switch input { opacity: 0; width: 0; height: 0; position: absolute; margin: 0; }
.slls-mdl-switch-slider { position: absolute; inset: 0; background: var(--slls-border-strong); border-radius: 999px; cursor: pointer; transition: background 150ms ease; }
.slls-mdl-switch-slider::before { content: ""; position: absolute; height: 16px; width: 16px; left: 2px; top: 2px; background: #fff; border-radius: 50%; box-shadow: 0 1px 2px rgba(0,0,0,0.25); transition: transform 150ms ease; }
.slls-mdl-switch input:checked + .slls-mdl-switch-slider { background: var(--slls-accent); }
.slls-mdl-switch input:checked + .slls-mdl-switch-slider::before { transform: translateX(16px); }
.slls-mdl-switch input:disabled + .slls-mdl-switch-slider { opacity: 0.5; cursor: default; }

.slls-mdl-table { width: 100%; border-collapse: collapse; font-size: 12.5px; margin-bottom: 14px; }
.slls-mdl-table th, .slls-mdl-table td { text-align: left; padding: 7px 10px; border-bottom: 1px solid var(--slls-border); }
.slls-mdl-table th { font-size: 11px; text-transform: uppercase; letter-spacing: 0.04em; color: var(--slls-text-tertiary); font-weight: 600; }
.slls-mdl-pill { display: inline-block; padding: 1px 8px; border-radius: 999px; font-size: 11px; font-weight: 600; }
.slls-mdl-pill-ok { background: var(--slls-success-soft); color: var(--slls-success); }
.slls-mdl-pill-no { background: var(--slls-danger-soft); color: var(--slls-danger); }
.slls-mdl-pill-warn { background: var(--slls-orange-soft); color: var(--slls-orange); }

.slls-mdl-center { display: flex; flex-direction: column; align-items: center; justify-content: center; gap: 12px; padding: 40px 12px; text-align: center; color: var(--slls-text-secondary); }
.slls-mdl-center svg { width: 40px; height: 40px; }
.slls-mdl-center .slls-mdl-big { font-size: 17px; font-weight: 600; color: var(--slls-text); }
.slls-mdl-success-icon { color: var(--slls-success); }

.slls-mdl-spin { width: 16px; height: 16px; border: 2px solid var(--slls-border-strong); border-top-color: var(--slls-accent); border-radius: 50%; display: inline-block; animation: slls-mdl-spin 0.7s linear infinite; }
@keyframes slls-mdl-spin { to { transform: rotate(360deg); } }

.slls-mdl-steplist { margin: 6px 0 14px 0; padding-left: 18px; }
.slls-mdl-steplist li { font-size: 12.5px; line-height: 1.6; color: var(--slls-text-secondary); }
.slls-mdl-steplist li b { color: var(--slls-text); font-weight: 500; }
.slls-mdl-sec-title { font-size: 13.5px; font-weight: 600; margin: 4px 0 8px 0; }

/* Migration change / kept sections */
.slls-mdl-lead { font-size: 13px; color: var(--slls-text-secondary); line-height: 1.45; margin: 20px 0 10px; }
.slls-mdl-lead b { color: var(--slls-text); font-weight: 600; }
.slls-mdl-change { border: 1px solid var(--slls-border); border-radius: var(--slls-radius-sm); padding: 12px 14px; margin-bottom: 10px; }
.slls-mdl-change-head { display: flex; align-items: center; gap: 10px; margin-bottom: 6px; flex-wrap: wrap; }
.slls-mdl-change-title { font-size: 14px; font-weight: 600; }
.slls-mdl-change-detail { font-size: 12.5px; color: var(--slls-text-secondary); line-height: 1.45; }
.slls-mdl-chip { display: inline-flex; align-items: center; padding: 2px 9px; border-radius: 999px; font-size: 11px; font-weight: 600; background: var(--slls-accent-soft); color: var(--slls-accent); white-space: nowrap; }
.slls-mdl-removed { font-size: 12.5px; color: var(--slls-text-secondary); margin-top: 8px; display: flex; align-items: center; gap: 6px; flex-wrap: wrap; }
.slls-mdl-refpill { font-family: "SF Mono", ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 11.5px; background: var(--slls-danger-soft); color: var(--slls-danger); padding: 1px 6px; border-radius: 4px; }
.slls-mdl-colpill { font-family: "SF Mono", ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 11.5px; background: var(--slls-accent-soft); color: var(--slls-accent); padding: 1px 6px; border-radius: 4px; }
.slls-mdl-details { margin-top: 8px; }
.slls-mdl-details > summary { cursor: pointer; list-style: none; color: var(--slls-accent); font-size: 13px; font-weight: 500; display: inline-flex; align-items: center; gap: 6px; user-select: none; }
.slls-mdl-details > summary::-webkit-details-marker { display: none; }
.slls-mdl-details > summary::before { content: "\\25B6"; font-size: 9px; }
.slls-mdl-details[open] > summary::before { content: "\\25BC"; }
.slls-mdl-details .slls-mdl-code { margin-top: 8px; margin-bottom: 0; }
.slls-mdl-cat { border: 1px solid var(--slls-border); border-radius: var(--slls-radius-sm); overflow: hidden; margin-bottom: 10px; }
.slls-mdl-cat > summary { cursor: pointer; list-style: none; background: var(--slls-surface-2); padding: 10px 14px; font-size: 13px; font-weight: 600; display: flex; align-items: center; gap: 8px; user-select: none; }
.slls-mdl-cat > summary::-webkit-details-marker { display: none; }
.slls-mdl-cat > summary::before { content: "\\25B6"; font-size: 9px; color: var(--slls-text-tertiary); }
.slls-mdl-cat[open] > summary::before { content: "\\25BC"; }
.slls-mdl-cat-sub { font-weight: 400; font-size: 12px; color: var(--slls-text-tertiary); margin-left: auto; }

/* Per-table source schema / table mapping */
.slls-mdl-map { padding: 12px 14px; }
.slls-mdl-map-note { font-size: 12.5px; color: var(--slls-text-secondary); line-height: 1.45; margin-bottom: 10px; }
.slls-mdl-map-head, .slls-mdl-map-row { display: grid; grid-template-columns: minmax(0, 1.1fr) minmax(0, 1fr) minmax(0, 1.2fr); gap: 8px; align-items: center; }
.slls-mdl-map-head { font-size: 11px; text-transform: uppercase; letter-spacing: 0.04em; color: var(--slls-text-tertiary); font-weight: 600; }
.slls-mdl-map-head { padding-bottom: 6px; border-bottom: 1px solid var(--slls-border); margin-bottom: 8px; }
.slls-mdl-map-row + .slls-mdl-map-row { margin-top: 6px; }
.slls-mdl-map-name { font-size: 12.5px; font-weight: 500; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.slls-mdl-map .slls-mdl-input { font-size: 12.5px; padding: 5px 8px; }
.slls-mdl-map-actions { display: flex; justify-content: flex-end; margin-top: 10px; }

/* Copy-to-clipboard code block */
.slls-mdl-copywrap { position: relative; }
.slls-mdl-copybtn { position: absolute; top: 6px; right: 6px; z-index: 1; font-size: 11px; padding: 4px 10px; gap: 5px; }
.slls-mdl-copybtn svg { width: 13px; height: 13px; }
.slls-mdl-copywrap .slls-mdl-code { padding-right: 82px; }

/* Code syntax highlighting (DAX / M / Python) */
.slls-hl-com { color: #6e7781; font-style: italic; }
.slls-hl-str { color: #c0392b; }
.slls-hl-num { color: #a04900; }
.slls-hl-kw { color: #cf222e; }
.slls-hl-fn { color: #0057b7; }
.slls-hl-ref { color: #1d1d1f; }
.slls-hl-tbl { color: #1d1d1f; }
.slls-mdl.slls-mdl-dark .slls-hl-com { color: #6a737d; }
.slls-mdl.slls-mdl-dark .slls-hl-str { color: #e06c75; }
.slls-mdl.slls-mdl-dark .slls-hl-num { color: #d19a66; }
.slls-mdl.slls-mdl-dark .slls-hl-kw { color: #ff7b72; }
.slls-mdl.slls-mdl-dark .slls-hl-fn { color: #4fc1ff; }
.slls-mdl.slls-mdl-dark .slls-hl-ref { color: #d4d4d4; }
.slls-mdl.slls-mdl-dark .slls-hl-tbl { color: #d4d4d4; }
@media (prefers-color-scheme: dark) {
    .slls-mdl.slls-mdl-auto .slls-hl-com { color: #6a737d; }
    .slls-mdl.slls-mdl-auto .slls-hl-str { color: #e06c75; }
    .slls-mdl.slls-mdl-auto .slls-hl-num { color: #d19a66; }
    .slls-mdl.slls-mdl-auto .slls-hl-kw { color: #ff7b72; }
    .slls-mdl.slls-mdl-auto .slls-hl-fn { color: #4fc1ff; }
    .slls-mdl.slls-mdl-auto .slls-hl-ref { color: #d4d4d4; }
    .slls-mdl.slls-mdl-auto .slls-hl-tbl { color: #d4d4d4; }
}
"""


_WIDGET_JS = r"""
function render({ model, el }) {
    const root = document.createElement("div");
    root.className = "slls-mdl";
    el.appendChild(root);
    // Embedded in a host tool (the Semantic Explorer): the host shows the title,
    // owns the model, theme and full screen, and is handed "open_model" (open
    // the new model) and "converted" (the model was converted in place).
    const EMBEDDED = model.get("embedded") === true;
    if (EMBEDDED) root.classList.add("slls-mdl-embedded");
    const hook = (name) => (EMBEDDED && typeof model.get(name) === "function" ? model.get(name) : null);

    const IC = {
        database: `__IC_DATABASE__`,
        check: `__IC_CHECK__`,
        alert: `__IC_ALERT__`,
        ext: `__IC_EXT__`,
        close: `__IC_CLOSE__`,
        back: `__IC_BACK__`,
        sun: `__IC_SUN__`,
        moon: `__IC_MOON__`,
        table: `__IC_TABLE__`,
        chevron: `__IC_CHEVRON__`,
        fullscreen: `__IC_FULLSCREEN__`,
        fullscreen_exit: `__IC_FULLSCREEN_EXIT__`,
        field_parameter: `__IC_FIELD_PARAMETER__`,
        calculation_group: `__IC_CALCULATION_GROUP__`,
        calculated_table: `__IC_CALCULATED_TABLE__`,
        database_zap: `__IC_DATABASE_ZAP__`,
        swap: `__IC_SWAP__`,
        refresh: `__IC_REFRESH__`,
    };

    function esc(s) {
        return String(s ?? "").replace(/[&<>"']/g, (c) => ({
            "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
        }[c]));
    }

    // --- Lightweight syntax highlighting for DAX / M / Python code blocks ---
    const HL_RULES = {
        dax: [
            { cls: "com", re: `//[^\\n]*|/\\*[\\s\\S]*?\\*/` },
            { cls: "str", re: `"(?:[^"]|"")*"` },
            { cls: "tbl", re: `'(?:[^']|'')*'` },
            { cls: "ref", re: `\\[[^\\]]*\\]` },
            { cls: "kw", re: `\\b(?:VAR|RETURN|EVALUATE|DEFINE|MEASURE|ORDER|BY|START|AT|TRUE|FALSE|NOT|IN|AND|OR)\\b` },
            { cls: "fn", re: `[A-Za-z_][A-Za-z0-9_.]*(?=\\s*\\()` },
            { cls: "num", re: `\\b\\d+(?:\\.\\d+)?\\b` },
        ],
        m: [
            { cls: "com", re: `//[^\\n]*|/\\*[\\s\\S]*?\\*/` },
            { cls: "str", re: `"(?:[^"]|"")*"` },
            { cls: "ref", re: `#"(?:[^"]|"")*"` },
            { cls: "kw", re: `\\b(?:let|in|each|if|then|else|true|false|null|type|meta|and|or|not|as|is|try|otherwise|error|section|shared)\\b` },
            { cls: "fn", re: `[A-Za-z_][A-Za-z0-9_.]*(?=\\s*\\()` },
            { cls: "num", re: `\\b\\d+(?:\\.\\d+)?\\b` },
        ],
        python: [
            { cls: "com", re: `#[^\\n]*` },
            { cls: "str", re: `"[^"]*"|'[^']*'` },
            { cls: "kw", re: `\\b(?:import|from|as|def|return|class|for|while|if|elif|else|with|try|except|finally|None|True|False|and|or|not|in|is|lambda|yield|raise|pass|break|continue|global|nonlocal|assert|del)\\b` },
            { cls: "fn", re: `[A-Za-z_][A-Za-z0-9_]*(?=\\s*\\()` },
            { cls: "num", re: `\\b\\d+(?:\\.\\d+)?\\b` },
        ],
    };

    function hlCode(code, lang) {
        const src = String(code == null ? "" : code);
        const rules = HL_RULES[lang];
        if (!rules) return esc(src);
        const re = new RegExp(rules.map((r) => "(" + r.re + ")").join("|"), "g");
        let out = "", last = 0, m;
        while ((m = re.exec(src)) !== null) {
            if (m.index > last) out += esc(src.slice(last, m.index));
            let gi = 1;
            while (gi < m.length && m[gi] === undefined) gi++;
            out += `<span class="slls-hl-${rules[gi - 1].cls}">${esc(m[0])}</span>`;
            last = re.lastIndex;
            if (re.lastIndex === m.index) re.lastIndex++;
        }
        if (last < src.length) out += esc(src.slice(last));
        return out;
    }

    function applyTheme() {
        root.classList.remove("slls-mdl-dark", "slls-mdl-auto");
        if (model.get("dark_mode")) root.classList.add("slls-mdl-dark");
    }
    applyTheme();
    model.on("change:dark_mode", applyTheme);

    // --- Fullscreen ---
    // Notebook hosts (VS Code, Jupyter, Fabric) frequently sandbox the widget
    // output. Toggle a CSS overlay on the root (reliable) and additionally
    // attempt the native Fullscreen API (best-effort).
    let fsMode = false;
    function setFullscreen(on) {
        fsMode = on;
        root.classList.toggle("slls-mdl-fs", on);
        try {
            if (on) {
                const req = root.requestFullscreen || root.webkitRequestFullscreen;
                if (req) { const p = req.call(root); if (p && p.catch) p.catch(() => {}); }
            } else {
                const ex = document.exitFullscreen || document.webkitExitFullscreen;
                if (ex && (document.fullscreenElement || document.webkitFullscreenElement)) {
                    const p = ex.call(document); if (p && p.catch) p.catch(() => {});
                }
            }
        } catch (e) { /* native fullscreen blocked; CSS overlay handles it */ }
        route();
    }
    function onFsChange() {
        // If the user left native fullscreen (Esc / F11), drop the overlay too.
        const nativeOn = !!(document.fullscreenElement || document.webkitFullscreenElement);
        if (!nativeOn && fsMode) { fsMode = false; root.classList.remove("slls-mdl-fs"); route(); }
    }
    document.addEventListener("fullscreenchange", onFsChange);
    document.addEventListener("webkitfullscreenchange", onFsChange);
    document.addEventListener("keydown", (e) => { if (e.key === "Escape" && fsMode) setFullscreen(false); });

    function runAction(action, extra) {
        model.set("pending_action", Object.assign({ action: action }, extra || {}));
        model.set("run", (model.get("run") || 0) + 1);
        model.save_changes();
    }

    function busy() { return model.get("busy") === true; }

    const connected = () => model.get("connected") === true;
    // The picker ("connect") screen replaces the wizard whenever no model is
    // connected, or the user reopens it to switch models.
    let pickerReopen = false;
    let pickWs = "";
    let pickDs = "";
    // Kept outside the model so re-renders don't collapse the mapping panel.
    let mapOpen = false;
    const showPicker = () => !connected() || pickerReopen;

    function openPicker() {
        pickerReopen = true;
        pickWs = model.get("workspace_id") || "";
        pickDs = connected() ? "" : pickDs;
        ensureDatasets(pickWs);
        route();
    }

    function ensureDatasets(wsId) {
        if (!wsId) return;
        const map = model.get("datasets") || {};
        if (map[wsId] === undefined) runAction("list_datasets", { workspace_id: wsId });
    }

    function reloadPickerLists() {
        runAction("reload_picker", { workspace_id: pickWs });
    }

    function themeBtn() {
        const dark = model.get("dark_mode");
        return `<button class="slls-mdl-btn slls-mdl-btn-icon" data-r="theme" title="Toggle theme" aria-label="Toggle theme">${dark ? IC.sun : IC.moon}</button>`;
    }

    function infoBtn() {
        return sllsFontSizeButtonHtml("slls-mdl-btn slls-mdl-btn-icon") + `<button class="slls-mdl-btn slls-mdl-btn-icon" data-r="info" title="About this tool" aria-label="About this tool">${SLLS_INFO_ICON}</button>`;
    }

    function fsBtn() {
        const label = fsMode ? "Exit full screen" : "Toggle full screen";
        return `<button class="slls-mdl-btn slls-mdl-btn-icon" data-r="fullscreen" title="${label}" aria-label="${label}">${fsMode ? IC.fullscreen_exit : IC.fullscreen}</button>`;
    }

    function headerHtml() {
        if (EMBEDDED) return "";
        const picking = showPicker();
        const ds = model.get("dataset_name") || "Semantic model";
        const ws = model.get("workspace_name") || "";
        const sub = connected() && (model.get("dataset_name") || "")
            ? (ws ? `<b>${esc(ds)}</b><span class="slls-mdl-sep">·</span>${esc(ws)}` : `<b>${esc(ds)}</b>`)
            : `Select a semantic model to migrate`;
        const changeBtn = (connected() && !picking)
            ? `<button class="slls-mdl-btn slls-mdl-btn-icon" data-r="change-model" title="Change semantic model / workspace" aria-label="Change semantic model / workspace">${IC.swap}</button>`
            : "";
        return `<div class="slls-mdl-header">
            <span class="slls-mdl-badge">${IC.database_zap}</span>
            <div class="slls-mdl-titlewrap">
                <div class="slls-mdl-title">Migrate to Direct Lake</div>
                <div class="slls-mdl-subtitle">${sub}</div>
            </div>
            ${changeBtn}
            <div class="slls-mdl-head-spacer"></div>
            <div class="slls-mdl-hdr-ctrls">${infoBtn()}${fsBtn()}${themeBtn()}</div>
        </div>`;
    }

    const STEPS = [
        { key: "analyze", label: "Analyze" },
        { key: "configure", label: "Configure" },
        { key: "preview", label: "Preview" },
        { key: "done", label: "Created" },
    ];

    // The rebind step is only relevant for a newly created model (not an
    // in-place conversion) that has downstream reports bound to the original.
    function hasRebindStep() {
        const a = model.get("analysis") || {};
        return !isInPlace() && (a.reports || []).length > 0;
    }

    function stepList() {
        const steps = STEPS.slice();
        if (hasRebindStep()) steps.push({ key: "rebind", label: "Rebind reports" });
        return steps;
    }

    function stepsHtml() {
        const steps = stepList();
        const cur = model.get("screen") || "analyze";
        const curIdx = steps.findIndex((s) => s.key === cur);
        let out = '<div class="slls-mdl-steps">';
        steps.forEach((s, i) => {
            let cls = "slls-mdl-step";
            if (i === curIdx) cls += " is-active";
            else if (i < curIdx) cls += " is-done";
            const dot = i < curIdx ? IC.check : String(i + 1);
            out += `<div class="${cls}"><span class="slls-mdl-step-dot">${dot}</span>${esc(s.label)}</div>`;
            if (i < steps.length - 1) out += '<span class="slls-mdl-step-line"></span>';
        });
        out += "</div>";
        return out;
    }

    function statusHtml() {
        const st = model.get("status") || {};
        if (!st.message || st.kind !== "error") return "";
        return `<div class="slls-mdl-note slls-mdl-note-err">${IC.alert}<div>${esc(st.message)}</div></div>`;
    }

    function analyzeHtml() {
        const a = model.get("analysis") || {};
        if (busy() && !a.ready) {
            return `<div class="slls-mdl-center"><span class="slls-mdl-spin"></span><div>Analyzing the model…</div></div>`;
        }
        if (!a.ready) {
            return `<div class="slls-mdl-center"><div>No analysis yet.</div><button class="slls-mdl-btn slls-mdl-btn-primary" data-r="analyze">Analyze model</button></div>`;
        }
        const dropped = a.droppedTables || 0;
        let out = `<div class="slls-mdl-stats">
            <div class="slls-mdl-stat"><span class="slls-mdl-stat-label">Tables</span><span class="slls-mdl-stat-value">${a.totalTables || 0}</span></div>
            <div class="slls-mdl-stat is-ok"><span class="slls-mdl-stat-label">Will migrate</span><span class="slls-mdl-stat-value">${a.migratedTables || 0}</span></div>
            <div class="slls-mdl-stat ${dropped > 0 ? "is-warn" : ""}"><span class="slls-mdl-stat-label">Will be dropped</span><span class="slls-mdl-stat-value">${dropped}</span></div>
        </div>`;
        out += `<a class="slls-mdl-link" href="${esc(a.docsUrl || "")}" target="_blank" rel="noopener noreferrer">${IC.ext}Direct Lake considerations and limitations</a>`;

        if (a.isDirectLake) {
            out += `<div class="slls-mdl-note slls-mdl-note-err">${IC.alert}<div>This model already uses Direct Lake and cannot be migrated.</div></div>`;
        }

        function detailsBlock(label, code, lang) {
            return `<details class="slls-mdl-details"><summary>${esc(label)}</summary><div class="slls-mdl-code">${hlCode(code || "", lang)}</div></details>`;
        }

        const changes = a.changes || [];
        const reshaped = changes.filter((c) => c.category === "reshape");
        const keptFp = changes.filter((c) => c.category === "kept" && c.kind === "Field parameter");
        const keptCg = changes.filter((c) => c.category === "kept" && c.kind === "Calculation group");
        const keptCc = changes.filter((c) => c.category === "kept" && c.kind === "Calculated column");
        const keptCt = changes.filter((c) => c.category === "kept" && c.kind === "Calculated table");

        // Tables reshaped into a single partition (data preserved).
        if (reshaped.length > 0) {
            out += `<div class="slls-mdl-lead">These tables will be <b>reshaped into a single partition</b> (their data is preserved):</div>`;
            reshaped.forEach((c) => {
                out += `<div class="slls-mdl-change"><div class="slls-mdl-change-head"><span class="slls-mdl-chip">${esc(c.kind)}</span><span class="slls-mdl-change-title">${esc(c.table)}</span></div>`;
                if (c.detail) out += `<div class="slls-mdl-change-detail">${esc(c.detail)}</div>`;
                if (c.expression) out += detailsBlock("View expression", c.expression, "m");
                out += `</div>`;
            });
        }

        // Objects kept in the new model (calculated tables, calculation groups,
        // field parameters and calculated columns).
        if (keptCt.length + keptFp.length + keptCg.length + keptCc.length > 0) {
            out += `<div class="slls-mdl-lead">These objects are <b>kept in the new model</b> (calculated tables, calculation groups, field parameters and calculated columns are supported in Direct Lake on OneLake):</div>`;
            keptCt.forEach((c) => {
                out += `<div class="slls-mdl-change"><div class="slls-mdl-change-head"><span class="slls-mdl-chip">Calculated table</span><span class="slls-mdl-change-title">${esc(c.table)}</span></div>`;
                if (c.detail) out += `<div class="slls-mdl-change-detail">${esc(c.detail)}</div>`;
                const cols = c.columns || [];
                if (cols.length > 0) {
                    out += `<div class="slls-mdl-removed"><span>Calculated column${cols.length === 1 ? "" : "s"}:</span>${cols.map((n) => `<span class="slls-mdl-colpill">${esc(n)}</span>`).join("")}</div>`;
                }
                if (c.expression) out += detailsBlock("View DAX", c.expression, "dax");
                out += `</div>`;
            });
            keptFp.forEach((c) => {
                out += `<div class="slls-mdl-change"><div class="slls-mdl-change-head"><span class="slls-mdl-chip">Field parameter</span><span class="slls-mdl-change-title">${esc(c.table)}</span></div>`;
                if (c.detail) out += `<div class="slls-mdl-change-detail">${esc(c.detail)}</div>`;
                const refs = c.removedReferences || [];
                if (refs.length > 0) {
                    out += `<div class="slls-mdl-removed"><span>Removed reference${refs.length === 1 ? "" : "s"}:</span>${refs.map((r) => `<span class="slls-mdl-refpill">${esc(r)}</span>`).join("")}</div>`;
                    out += detailsBlock("View original DAX", c.originalExpression, "dax");
                    out += detailsBlock("View updated DAX", c.expression, "dax");
                } else if (c.expression) {
                    out += detailsBlock("View DAX", c.expression, "dax");
                }
                out += `</div>`;
            });
            keptCg.forEach((c) => {
                out += `<div class="slls-mdl-change"><div class="slls-mdl-change-head"><span class="slls-mdl-chip">Calculation group</span><span class="slls-mdl-change-title">${esc(c.table)}</span></div>`;
                if (c.detail) out += `<div class="slls-mdl-change-detail">${esc(c.detail)}</div>`;
                out += `</div>`;
            });
            keptCc.forEach((c) => {
                out += `<div class="slls-mdl-change"><div class="slls-mdl-change-head"><span class="slls-mdl-chip">Calculated column</span><span class="slls-mdl-change-title">${esc(c.table)}</span></div>`;
                if (c.detail) out += `<div class="slls-mdl-change-detail">${esc(c.detail)}</div>`;
                const cols = c.columns || [];
                if (cols.length > 0) {
                    out += `<div class="slls-mdl-removed"><span>Column${cols.length === 1 ? "" : "s"}:</span>${cols.map((n) => `<span class="slls-mdl-colpill">${esc(n)}</span>`).join("")}</div>`;
                }
                out += `</div>`;
            });
            if (keptCt.length > 0) {
                out += `<div class="slls-mdl-note slls-mdl-note-info">${IC.alert}<div>Calculated tables are supported in Direct Lake on OneLake (preview) and use the <b>Import</b> storage mode: refresh the new model to calculate them, and again whenever the data they depend on changes. <a href="https://learn.microsoft.com/fabric/fundamentals/direct-lake-overview#considerations-and-limitations" target="_blank" rel="noopener noreferrer">Learn more</a></div></div>`;
            }
            if (keptCc.length > 0) {
                out += `<div class="slls-mdl-note slls-mdl-note-info">${IC.alert}<div>Calculated columns in Direct Lake support the <b>User Context</b> <a href="https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.calculatedcolumn.expressioncontext" target="_blank" rel="noopener noreferrer">expression context</a> only. They are evaluated at query time (not materialized) and cannot be used in relationships. <a href="https://learn.microsoft.com/power-bi/transform-model/desktop-calculated-columns#materialization-and-performance" target="_blank" rel="noopener noreferrer">Learn more</a></div></div>`;
            }
        }

        // Objects that won't be migrated — one collapsible section per category.
        const groups = a.unsupportedGroups || [];
        if (groups.length > 0) {
            out += `<div class="slls-mdl-lead">The following objects are not supported in Direct Lake and <b>will not be migrated</b> (objects that depend on them are dropped too):</div>`;
            groups.forEach((g) => {
                out += `<details class="slls-mdl-cat" open><summary>${esc(g.category)} (${g.items.length})</summary>`;
                g.items.forEach((it) => {
                    const tbl = it.table ? `<span class="slls-mdl-tblname">${esc(it.table)} · </span>` : "";
                    out += `<div class="slls-mdl-group-item"><span class="slls-mdl-obj">${tbl}${esc(it.name)}</span>${it.reason ? `<span class="slls-mdl-reason">${esc(it.reason)}</span>` : ""}</div>`;
                });
                out += `</details>`;
            });
        }
        return out;
    }

    function optionsHtml(list, selected, placeholder, lockPlaceholder) {
        let out = "";
        if (placeholder) {
            // A locked placeholder is a prompt, not a value: it shows until
            // something is picked but is kept out of the dropdown list.
            const hasSelection = (list || []).some((it) => it.id === selected);
            const attrs = lockPlaceholder ? ` disabled hidden${hasSelection ? "" : " selected"}` : "";
            out += `<option value=""${attrs}>${esc(placeholder)}</option>`;
        }
        (list || []).forEach((it) => {
            out += `<option value="${esc(it.id)}"${it.id === selected ? " selected" : ""}>${esc(it.name)}</option>`;
        });
        return out;
    }

    function currentSourceItems() {
        const ws = model.get("source_workspace_id");
        const type = model.get("source_type") || "Lakehouse";
        const map = model.get("source_items") || {};
        return map[`${ws}::${type}`];
    }

    function currentBackupItems() {
        const ws = model.get("backup_workspace_id");
        const map = model.get("source_items") || {};
        return map[`${ws}::Lakehouse`];
    }

    function canConvertInPlace() {
        return (model.get("analysis") || {}).canConvertInPlace === true;
    }

    function isInPlace() {
        return canConvertInPlace() && model.get("conversion_mode") === "in_place";
    }

    // Per-table source schema / table overrides are only meaningful for a
    // Warehouse or a schema-enabled Lakehouse.
    function schemaSupported() {
        const type = model.get("source_type") || "Lakehouse";
        return !(type === "Lakehouse" && model.get("lakehouse_schema_enabled") === false);
    }

    function entityTables() {
        return (model.get("analysis") || {}).entityTables || [];
    }

    function tableMappings() {
        return model.get("table_mappings") || {};
    }

    function mappingsPayload() {
        return schemaSupported() ? tableMappings() : {};
    }

    function defaultSchema() {
        return (model.get("schema") || "").trim();
    }

    // A row counts as customized only when its effective schema/table differs
    // from the default, so changing the schema above doesn't mark every row.
    function mappingOverrideCount() {
        const maps = tableMappings();
        const defSchema = defaultSchema();
        return entityTables().filter((t) => {
            const m = maps[t.name] || {};
            const s = (m.schema || "").trim();
            const tbl = (m.table || "").trim();
            return (s && s !== defSchema) || (tbl && tbl !== t.entity);
        }).length;
    }

    function tableMappingHtml() {
        const rows = entityTables();
        if (!schemaSupported() || rows.length === 0) return "";
        const maps = tableMappings();
        const defSchema = defaultSchema();
        const overrides = mappingOverrideCount();

        let out = `<details class="slls-mdl-cat" data-r="map-details"${mapOpen ? " open" : ""} style="margin-top:8px;">`;
        out += `<summary>Table mapping (optional)<span class="slls-mdl-cat-sub" data-r="map-sub">${mappingSubText(overrides, rows.length)}</span></summary>`;
        out += `<div class="slls-mdl-map">`;
        out += `<div class="slls-mdl-map-note">Every row is pre-filled with the schema above and the model table's default source table name.`;
        out += ` Edit a row to point that table at a different schema or source table.</div>`;
        out += `<div class="slls-mdl-map-head"><span>Model table</span><span>Source schema</span><span>Source table</span></div>`;
        rows.forEach((t, i) => {
            const m = maps[t.name] || {};
            const s = (m.schema || "").trim() || defSchema;
            const tbl = (m.table || "").trim() || t.entity;
            out += `<div class="slls-mdl-map-row">
                <span class="slls-mdl-map-name" title="${esc(t.name)}">${esc(t.name)}</span>
                <input class="slls-mdl-input" data-map-idx="${i}" data-map-kind="schema" value="${esc(s)}" placeholder="${esc(defSchema || "dbo")}" />
                <input class="slls-mdl-input" data-map-idx="${i}" data-map-kind="table" value="${esc(tbl)}" placeholder="${esc(t.entity)}" />
            </div>`;
        });
        out += `<div class="slls-mdl-map-actions"><button class="slls-mdl-btn" data-r="map-reset"${overrides === 0 ? " disabled" : ""}>Reset to defaults</button></div>`;
        out += `</div></details>`;
        return out;
    }

    function mappingSubText(overrides, total) {
        return overrides === 0 ? "Using defaults" : `${overrides} of ${total} customized`;
    }

    // The mapping inputs deliberately don't re-render (that would steal focus),
    // so the summary and Reset button are refreshed in place instead.
    function refreshMappingChrome() {
        const overrides = mappingOverrideCount();
        const sub = root.querySelector('[data-r="map-sub"]');
        if (sub) sub.textContent = mappingSubText(overrides, entityTables().length);
        const btn = root.querySelector('[data-r="map-reset"]');
        if (btn) btn.disabled = overrides === 0;
    }

    // Rows without a schema override follow the schema box above as it's typed.
    function syncMappingSchemas() {
        const rows = entityTables();
        const maps = tableMappings();
        const defSchema = defaultSchema();
        root.querySelectorAll('[data-map-kind="schema"]').forEach((node) => {
            const row = rows[Number(node.getAttribute("data-map-idx"))];
            if (!row) return;
            if (!((maps[row.name] || {}).schema || "").trim()) node.value = defSchema;
            node.placeholder = defSchema || "dbo";
        });
        refreshMappingChrome();
    }

    function configureHtml() {
        const workspaces = model.get("workspaces") || [];
        const type = model.get("source_type") || "Lakehouse";
        const srcItems = currentSourceItems();
        const schema = model.get("schema") || "";
        const schemaDisabled = type === "Lakehouse" && model.get("lakehouse_schema_enabled") === false;
        const movement = model.get("data_movement") || "manual";
        const typeLower = type.toLowerCase();
        const inPlace = isInPlace();

        let out = "";

        // Conversion mode — only offered when nothing is dropped, so the
        // existing model can be safely converted in place.
        if (canConvertInPlace()) {
            const mode = model.get("conversion_mode") || "new";
            out += `<div class="slls-mdl-sec-title">Conversion mode</div>`;
            out += `<label class="slls-mdl-radio ${mode === "new" ? "is-selected" : ""}">
                <input type="radio" name="cm" data-r="cm-new"${mode === "new" ? " checked" : ""} />
                <span><span class="slls-mdl-radio-title">Create a new Direct Lake model</span><span class="slls-mdl-radio-desc"> Leave the current model untouched and create a brand new Direct Lake semantic model.</span></span>
            </label>`;
            out += `<label class="slls-mdl-radio ${mode === "in_place" ? "is-selected" : ""}">
                <input type="radio" name="cm" data-r="cm-inplace"${mode === "in_place" ? " checked" : ""} />
                <span><span class="slls-mdl-radio-title">Convert this model in place</span><span class="slls-mdl-radio-desc"> Alter the current model into Direct Lake. A backup of the existing model (.bim) is saved to a lakehouse first. Available because no objects will be dropped.</span></span>
            </label>`;
        }

        if (inPlace) {
            out += `<div class="slls-mdl-note slls-mdl-note-info" style="margin-top:10px;">${IC.alert}<div>The <b>${esc(model.get("dataset_name") || "current model")}</b> model will be converted to Direct Lake in place. A backup of its current definition is saved below before any changes are made.</div></div>`;
        } else {
            out += `<div class="slls-mdl-field"${canConvertInPlace() ? ' style="margin-top:10px;"' : ""}>
                <span class="slls-mdl-label">New model name</span>
                <input class="slls-mdl-input" data-r="name" value="${esc(model.get("new_model_name") || "")}" placeholder="My model (Direct Lake)" />
            </div>`;
            out += `<div class="slls-mdl-field">
                <span class="slls-mdl-label">Target workspace</span>
                <select class="slls-mdl-select" data-r="target_ws">${optionsHtml(workspaces, model.get("target_workspace_id"), "Select a workspace…")}</select>
            </div>`;
        }

        out += `<div class="slls-mdl-grid">
            <div class="slls-mdl-field">
                <span class="slls-mdl-label">Source type</span>
                <select class="slls-mdl-select" data-r="src_type">
                    ${(model.get("source_types") || []).map((t) => `<option value="${esc(t)}"${t === type ? " selected" : ""}>${esc(t)}</option>`).join("")}
                </select>
            </div>
            <div class="slls-mdl-field">
                <span class="slls-mdl-label">Source workspace</span>
                <select class="slls-mdl-select" data-r="src_ws">${optionsHtml(workspaces, model.get("source_workspace_id"), "Select a workspace…")}</select>
            </div>
        </div>`;

        const itemsPlaceholder = srcItems === undefined
            ? "Loading…"
            : (srcItems.length === 0 ? `No ${typeLower}s found` : `Select a ${typeLower}…`);
        const srcOptions = optionsHtml(srcItems || [], model.get("source_item_id"), itemsPlaceholder, true);
        out += `<div class="slls-mdl-grid">
            <div class="slls-mdl-field">
                <span class="slls-mdl-label">${esc(type)}</span>
                <select class="slls-mdl-select" data-r="src_item"${srcItems === undefined ? " disabled" : ""}>${srcOptions}</select>
            </div>
            <div class="slls-mdl-field">
                <span class="slls-mdl-label">Schema ${schemaDisabled ? "(not used)" : "(required)"}</span>
                <input class="slls-mdl-input" data-r="schema" value="${esc(schemaDisabled ? "" : schema)}"${schemaDisabled ? " disabled" : ""} placeholder="${schemaDisabled ? "Not a schema-enabled lakehouse" : "dbo"}" />
                ${schemaDisabled ? "" : `<span class="slls-mdl-radio-desc">Applied to every table, unless a table is given its own schema in the table mapping below.</span>`}
            </div>
        </div>`;

        out += tableMappingHtml();

        // Backup destination for the in-place conversion.
        if (inPlace) {
            const backupItems = currentBackupItems();
            const backupPlaceholder = backupItems === undefined
                ? "Loading…"
                : (backupItems.length === 0 ? "No lakehouses found" : "Select a lakehouse…");
            const backupOptions = optionsHtml(backupItems || [], model.get("backup_lakehouse_id"), backupPlaceholder, true);
            out += `<div class="slls-mdl-sec-title" style="margin-top:8px;">Backup of the existing model</div>`;
            out += `<div class="slls-mdl-grid">
                <div class="slls-mdl-field">
                    <span class="slls-mdl-label">Backup workspace</span>
                    <select class="slls-mdl-select" data-r="backup_ws">${optionsHtml(workspaces, model.get("backup_workspace_id"), "Select a workspace…")}</select>
                </div>
                <div class="slls-mdl-field">
                    <span class="slls-mdl-label">Backup lakehouse</span>
                    <select class="slls-mdl-select" data-r="backup_lh"${backupItems === undefined ? " disabled" : ""}>${backupOptions}</select>
                </div>
            </div>`;
            out += `<div class="slls-mdl-field">
                <span class="slls-mdl-label">Backup file name / path</span>
                <input class="slls-mdl-input" data-r="backup_path" value="${esc(model.get("backup_file_path") || "")}" placeholder="My model.bim" />
                <span class="slls-mdl-radio-desc">Saved to the lakehouse's Files (e.g. <b>backups/My model.bim</b>).</span>
            </div>`;
        }

        out += `<div class="slls-mdl-sec-title" style="margin-top:8px;">Load the data</div>`;
        out += `<label class="slls-mdl-radio ${movement === "manual" ? "is-selected" : ""}">
            <input type="radio" name="mv" data-r="mv-manual"${movement === "manual" ? " checked" : ""} />
            <span><span class="slls-mdl-radio-title">I'll move the data myself</span><span class="slls-mdl-radio-desc"> Load each table into the ${esc(typeLower)} as a delta table whose name matches the model's table (spaces become underscores), then refresh the model.</span></span>
        </label>`;
        out += `<label class="slls-mdl-radio ${movement === "pqt" ? "is-selected" : ""}">
            <input type="radio" name="mv" data-r="mv-pqt"${movement === "pqt" ? " checked" : ""} />
            <span><span class="slls-mdl-radio-title">Generate a Power Query template (.pqt)</span><span class="slls-mdl-radio-desc"> Save a .pqt to the attached lakehouse's Files, then import it as a Dataflow Gen2 to load the data.</span></span>
        </label>`;

        if (movement === "pqt") {
            out += `<div class="slls-mdl-field" style="margin-top:6px;">
                <span class="slls-mdl-label">Template name</span>
                <input class="slls-mdl-input" data-r="template" value="${esc(model.get("template_name") || "")}" placeholder="Template name" />
            </div>`;
        }
        return out;
    }

    function previewHtml() {
        const p = model.get("preview") || {};
        if (busy() && !p.ready) {
            return `<div class="slls-mdl-center"><span class="slls-mdl-spin"></span><div>Building the preview…</div></div>`;
        }
        if (!p.ready) return `<div class="slls-mdl-center"><div>No preview yet.</div></div>`;
        let out;
        if (p.inPlace) {
            out = `<div class="slls-mdl-note slls-mdl-note-info">${IC.database}<div>The <b>${esc(model.get("dataset_name") || "")}</b> model will be <b>converted to Direct Lake in place</b>. ${p.pqt ? "A Power Query template (.pqt) will also be saved to the lakehouse to load the data." : "No data is moved — only the model's storage mode is changed."}</div></div>`;
            const bkLh = p.backupLakehouse || "the selected lakehouse";
            const bkPath = p.backupPath || (model.get("dataset_name") + ".bim");
            out += `<div class="slls-mdl-note slls-mdl-note-warn">${IC.alert}<div>A backup of the current model is saved to <b>${esc(bkLh)}</b> at <b>Files/${esc(bkPath)}</b> before it is altered.</div></div>`;
        } else {
            out = `<div class="slls-mdl-note slls-mdl-note-info">${IC.database}<div>This is the plan for <b>${esc(model.get("new_model_name") || "")}</b>. ${p.pqt ? "A Power Query template (.pqt) will also be saved to the lakehouse to load the data." : "No data is moved — only the model structure is created."}</div></div>`;
        }
        if (p.expression) {
            out += `<div class="slls-mdl-sec-title">Source connection (Power Query M)</div>`;
            out += `<div class="slls-mdl-code">${hlCode(p.expression, "m")}</div>`;
        }
        const tables = p.tables || [];
        out += `<div class="slls-mdl-sec-title">Tables to ${p.inPlace ? "convert" : "create"} (${tables.length})</div>`;
        out += `<div class="slls-mdl-plan">`;
        tables.forEach((t) => {
            const icon = t.kind === "fieldParameter" ? IC.field_parameter
                : t.kind === "calculationGroup" ? IC.calculation_group
                : t.kind === "calculatedTable" ? IC.calculated_table
                : IC.table;
            const countLabel = t.kind === "calculationGroup"
                ? `${t.columnCount} calculation item${t.columnCount === 1 ? "" : "s"}`
                : `${t.columnCount} column${t.columnCount === 1 ? "" : "s"}`;
            out += `<div class="slls-mdl-plan-row">${icon}<span>${esc(t.name)}</span><span class="slls-mdl-cols">${countLabel}</span></div>`;
        });
        if (tables.length === 0) out += `<div class="slls-mdl-plan-row"><span>No eligible tables.</span></div>`;
        out += `</div>`;
        return out;
    }

    function doneHtml() {
        const r = model.get("result") || {};
        let out;
        if (r.inPlace) {
            out = `<div class="slls-mdl-center"><span class="slls-mdl-success-icon">${IC.check}</span><div class="slls-mdl-big">Model converted</div><div><b>${esc(r.createdModel || "")}</b> was converted to Direct Lake mode in place.</div></div>`;
            if (r.backupPath) {
                out += `<div class="slls-mdl-note slls-mdl-note-info">${IC.database}<div>A backup of the original model was saved to <b>${esc(r.backupPath)}</b>.</div></div>`;
            }
        } else {
            out = `<div class="slls-mdl-center"><span class="slls-mdl-success-icon">${IC.check}</span><div class="slls-mdl-big">Model created</div><div><b>${esc(r.createdModel || "")}</b> was created in Direct Lake mode.</div></div>`;
        }

        const warnings = r.warnings || [];
        warnings.forEach((w) => {
            out += `<div class="slls-mdl-note slls-mdl-note-warn">${IC.alert}<div>${esc(w)}</div></div>`;
        });

        if (r.datasetId && r.targetWorkspaceId) {
            const modelUrl = `https://app.powerbi.com/groups/${encodeURIComponent(r.targetWorkspaceId)}/modeling/${encodeURIComponent(r.datasetId)}/modelView`;
            out += `<div><a class="slls-mdl-link" href="${esc(modelUrl)}" target="_blank" rel="noopener noreferrer">${IC.ext}Open the semantic model in Power BI</a></div>`;
            if (!r.inPlace && hook("open_model")) {
                out += `<div><button class="slls-mdl-btn" data-r="open-new-model" type="button" title="Open the new Direct Lake model in the Semantic Explorer">${IC.database_zap} Open the new model in the explorer</button></div>`;
            }
        }

        if (r.pqt && r.targetWorkspaceId) {
            out += `<a class="slls-mdl-link" href="https://app.powerbi.com/groups/${esc(r.targetWorkspaceId)}" target="_blank" rel="noopener noreferrer">${IC.ext}Open the workspace in Fabric</a>`;
        }

        out += `<div class="slls-mdl-sec-title">Load the data</div>`;
        if (r.pqt) {
            out += `<div class="slls-mdl-note slls-mdl-note-info">${IC.database}<div>Make sure <a href="https://www.microsoft.com/download/details.aspx?id=105222" target="_blank" rel="noopener noreferrer">OneLake file explorer</a> is installed and fully synced — it is needed to load the .pqt into a Dataflow Gen2.</div></div>`;
            out += `<ol class="slls-mdl-steplist">
                <li>Open the target workspace in Fabric.</li>
                <li>Choose <b>+ New item</b> and select <b>Dataflow Gen2</b>.</li>
                <li>Select <b>Import from a Power Query template</b> and pick <b>${esc(r.pqtFileName || "the .pqt")}</b>.</li>
                <li>Configure credentials, save the dataflow, then run it to load the data.</li>
            </ol>`;
        } else {
            out += `<ol class="slls-mdl-steplist">
                <li>Load each table into the ${esc((r.sourceType || "lakehouse").toLowerCase())} as a delta table whose name matches the model's table (spaces become underscores).</li>
            </ol>`;
        }

        // Refresh the model — the wizard does not auto-refresh; the user runs
        // this once the data is loaded.
        out += `<div class="slls-mdl-sec-title">Refresh the model</div>`;
        // Calculated tables in Direct Lake on OneLake need a cloud connection
        // which must be set up before the model is refreshed.
        const calcTables = r.calcTables || [];
        if (calcTables.length > 0) {
            const n = calcTables.length;
            out += `<div class="slls-mdl-note slls-mdl-note-warn">${IC.alert}<div>This model contains ${n} calculated table${n === 1 ? "" : "s"}. <b>Before refreshing the model</b>, open the semantic model's settings in the Power BI service and, under <b>Data access</b> &rarr; <b>Gateway and cloud connections</b> &rarr; <b>Cloud connections</b>, create a new connection and select it for use by the semantic model.</div></div>`;
            out += `<div class="slls-mdl-removed"><span>Calculated table${n === 1 ? "" : "s"}:</span>${calcTables.map((t) => `<span class="slls-mdl-colpill">${esc(t)}</span>`).join("")}</div>`;
        }
        out += `<div class="slls-mdl-change-detail" style="margin-bottom:8px;">Once the data is loaded${calcTables.length > 0 ? " and the cloud connection is in use" : ""}, refresh (reframe) the model by running this code:</div>`;
        out += `<div class="slls-mdl-copywrap">` +
            `<button class="slls-mdl-btn slls-mdl-copybtn" data-r="copy-refresh"><svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="9" y="9" width="13" height="13" rx="2" ry="2"/><path d="M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1"/></svg>Copy</button>` +
            `<div class="slls-mdl-code">${hlCode(r.refreshCode || "", "python")}</div></div>`;

        const rows = r.validation || [];
        if (rows.length > 0) {
            out += `<div class="slls-mdl-sec-title">Migration validation</div>`;
            out += `<table class="slls-mdl-table"><thead><tr><th>Object type</th><th>Migrated</th><th>Total</th><th>Status</th></tr></thead><tbody>`;
            rows.forEach((v) => {
                let cell;
                if (v.total === 0) {
                    cell = "—";
                } else if (v.migrated === 0) {
                    cell = `<span class="slls-mdl-pill slls-mdl-pill-no">None</span>`;
                } else if (v.migrated >= v.total) {
                    cell = `<span class="slls-mdl-pill slls-mdl-pill-ok">Complete</span>`;
                } else {
                    cell = `<span class="slls-mdl-pill slls-mdl-pill-warn">Partial</span>`;
                }
                out += `<tr><td>${esc(v.objectType)}</td><td>${v.migrated}</td><td>${v.total}</td><td>${cell}</td></tr>`;
            });
            out += `</tbody></table>`;
        }

        // The rebind reports flow lives on its own step (see rebindHtml); when
        // the model has downstream reports, the footer offers to continue there.
        if (!r.inPlace && (r.reports || []).length > 0) {
            const n = (r.reports || []).length;
            out += `<div class="slls-mdl-note slls-mdl-note-info">${IC.database}<div>${n} report${n === 1 ? " is" : "s are"} bound to <b>${esc(model.get("dataset_name") || "")}</b>. Continue to the <b>Rebind reports</b> step to point ${n === 1 ? "it" : "them"} at <b>${esc(r.createdModel || "")}</b>.</div></div>`;
        }
        return out;
    }

    function rebindHtml() {
        const r = model.get("result") || {};
        const reports = r.reports || [];
        if (reports.length === 0) {
            return `<div class="slls-mdl-center"><div>No reports are bound to this model.</div></div>`;
        }
        const selected = model.get("selected_reports") || [];
        const rebind = model.get("rebind_result") || {};
        const resByName = {};
        (rebind.results || []).forEach((x) => { resByName[x.name] = x; });
        const b = busy();
        const allSelected = selected.length === reports.length;

        let out = `<div class="slls-mdl-change-detail" style="margin-bottom:10px;">These reports are currently bound to <b>${esc(model.get("dataset_name") || "")}</b>. Toggle the ones you want to rebind to the new <b>${esc(r.createdModel || "")}</b> Direct Lake model, then select <b>Rebind selected reports</b>.</div>`;

        out += `<div class="slls-mdl-rpt-head">
            <span class="slls-mdl-sec-title" style="margin:0;">Reports (${reports.length})</span>
            <button class="slls-mdl-linkbtn" data-r="rpt-toggle-all"${b ? " disabled" : ""}>${allSelected ? "Clear all" : "Select all"}</button>
        </div>`;

        out += `<div class="slls-mdl-plan">`;
        reports.forEach((rp) => {
            const on = selected.indexOf(rp.id) !== -1;
            const res = resByName[rp.name];
            let status = "";
            if (res) status = res.ok
                ? `<span class="slls-mdl-pill slls-mdl-pill-ok">Rebound</span>`
                : `<span class="slls-mdl-pill slls-mdl-pill-no">Failed</span>`;
            out += `<div class="slls-mdl-rpt-row">`
                + `<label class="slls-mdl-switch"><input type="checkbox" data-rpt="${esc(rp.id)}"${on ? " checked" : ""}${b ? " disabled" : ""} /><span class="slls-mdl-switch-slider"></span></label>`
                + `<span class="slls-mdl-rpt-name">${esc(rp.name)}</span>`
                + status
                + `</div>`;
        });
        out += `</div>`;

        (rebind.results || []).forEach((x) => {
            if (!x.ok && x.error) out += `<div class="slls-mdl-note slls-mdl-note-warn">${IC.alert}<div>${esc(x.name)}: ${esc(x.error)}</div></div>`;
        });
        if (rebind.done && (rebind.results || []).some((x) => x.ok)) {
            const okCount = (rebind.results || []).filter((x) => x.ok).length;
            out += `<div class="slls-mdl-note slls-mdl-note-info">${IC.check}<div>${okCount} report${okCount === 1 ? "" : "s"} rebound to <b>${esc(r.createdModel || "")}</b>.</div></div>`;
        }
        return out;
    }

    function footerHtml() {
        const screen = model.get("screen") || "analyze";
        const a = model.get("analysis") || {};
        const p = model.get("preview") || {};
        const b = busy();
        const spin = `<span class="slls-mdl-spin"></span>`;
        if (screen === "analyze") {
            const canGo = a.ready && !a.isDirectLake && !b;
            return `<div class="slls-mdl-footer slls-mdl-footer-end">
                <button class="slls-mdl-btn slls-mdl-btn-primary" data-r="to-configure"${canGo ? "" : " disabled"}>Accept and continue ${IC.chevron}</button>
            </div>`;
        }
        if (screen === "configure") {
            const noSource = !model.get("source_item_id");
            const srcLabel = (model.get("source_type") || "Lakehouse").toLowerCase();
            const previewAttrs = (b || noSource ? " disabled" : "")
                + (noSource ? ` title="Select a ${esc(srcLabel)} first"` : "");
            return `<div class="slls-mdl-footer">
                <button class="slls-mdl-btn" data-r="to-analyze">${IC.back} Back</button>
                <button class="slls-mdl-btn slls-mdl-btn-primary" data-r="to-preview"${previewAttrs}>${b ? spin : ""} Preview model</button>
            </div>`;
        }
        if (screen === "preview") {
            const createLabel = isInPlace() ? "Convert to Direct Lake" : "Create Direct Lake model";
            return `<div class="slls-mdl-footer">
                <button class="slls-mdl-btn" data-r="to-configure2">${IC.back} Back</button>
                <button class="slls-mdl-btn slls-mdl-btn-primary" data-r="create"${b || !p.ready ? " disabled" : ""}>${b ? spin : IC.database} ${createLabel}</button>
            </div>`;
        }
        if (screen === "done") {
            // Offer to continue to the rebind step when the model has reports.
            if (hasRebindStep()) {
                return `<div class="slls-mdl-footer slls-mdl-footer-end">
                    <button class="slls-mdl-btn slls-mdl-btn-primary" data-r="to-rebind"${b ? " disabled" : ""}>Rebind reports ${IC.chevron}</button>
                </div>`;
            }
            return "";
        }
        if (screen === "rebind") {
            const selected = model.get("selected_reports") || [];
            return `<div class="slls-mdl-footer">
                <button class="slls-mdl-btn" data-r="to-done"${b ? " disabled" : ""}>${IC.back} Back</button>
                <button class="slls-mdl-btn slls-mdl-btn-primary" data-r="rebind"${b || selected.length === 0 ? " disabled" : ""}>${b ? spin : ""} Rebind selected report${selected.length === 1 ? "" : "s"}</button>
            </div>`;
        }
        return "";
    }

    function bodyHtml() {
        const screen = model.get("screen") || "analyze";
        if (screen === "configure") return configureHtml();
        if (screen === "preview") return previewHtml();
        if (screen === "done") return doneHtml();
        if (screen === "rebind") return rebindHtml();
        return analyzeHtml();
    }

    function pickerHtml() {
        if (!pickWs) pickWs = model.get("workspace_id") || "";
        const spin = `<span class="slls-mdl-spin"></span>`;
        return `<div class="slls-mdl-picker">
            <div class="slls-mdl-picker-panel">
                <div class="slls-mdl-picker-top">
                    <div class="slls-mdl-picker-head">
                        <h2 class="slls-mdl-picker-title">Connect to a semantic model</h2>
                        <div class="slls-mdl-picker-sub">Select a workspace and import/DirectQuery semantic model to migrate.</div>
                    </div>
                    <button class="slls-mdl-picker-reload${busy() ? " is-loading" : ""}" type="button" data-r="pick-reload" title="Reload workspaces and semantic models" aria-label="Reload workspaces and semantic models"${busy() ? " disabled" : ""}>${IC.refresh}</button>
                </div>
                <div class="slls-mdl-picker-fields">
                    <label class="slls-mdl-picker-field"><span class="slls-mdl-label">Workspace</span><span data-r="pick-ws-mount"></span></label>
                    <label class="slls-mdl-picker-field"><span class="slls-mdl-label">Semantic model</span><span data-r="pick-ds-mount"></span></label>
                    <div class="slls-mdl-picker-actions">
                        ${connected() ? `<button class="slls-mdl-btn" data-r="pick-cancel">Cancel</button>` : ""}
                        <button class="slls-mdl-btn slls-mdl-btn-primary" data-r="pick-connect"${(!pickDs || busy()) ? " disabled" : ""}>${busy() ? spin : ""} Connect</button>
                    </div>
                </div>
            </div>
        </div>`;
    }

    function route() {
        if (showPicker()) {
            root.innerHTML = headerHtml()
                + statusHtml()
                + `<div class="slls-mdl-body">${pickerHtml()}</div>`;
            wire();
            return;
        }
        const screen = model.get("screen") || "analyze";
        root.innerHTML = headerHtml()
            + stepsHtml()
            + statusHtml()
            + `<div class="slls-mdl-body">${bodyHtml()}</div>`
            + footerHtml();
        wire();
    }

    function on(sel, ev, fn) {
        const node = root.querySelector(sel);
        if (node) node.addEventListener(ev, fn);
    }

    function wire() {
        on('[data-r="open-new-model"]', "click", () => {
            const r = model.get("result") || {};
            const open = hook("open_model");
            if (open) open(r.targetWorkspaceId, r.datasetId, r.createdModel || "");
        });
        on('[data-r="theme"]', "click", () => {
            model.set("dark_mode", !model.get("dark_mode"));
            model.save_changes();
            route();
        });
        on('[data-r="fullscreen"]', "click", () => setFullscreen(!fsMode));
        on('[data-r="info"]', "click", () => sllsShowToolInfo(root, SLLS_TOOL_INFO));
        sllsApplyFontSize(root);
        on('[data-r="analyze"]', "click", () => runAction("analyze"));

        // Model / workspace picker ("connect" screen).
        on('[data-r="change-model"]', "click", () => openPicker());
        on('[data-r="pick-reload"]', "click", () => reloadPickerLists());
        const workspaceMount = root.querySelector('[data-r="pick-ws-mount"]');
        const datasetMount = root.querySelector('[data-r="pick-ds-mount"]');
        if (workspaceMount && datasetMount) {
            const workspaces = model.get("workspaces") || [];
            const datasets = (model.get("datasets") || {})[pickWs];
            const workspacePicker = createSearchSelect({
                placeholder: "Select a workspace\u2026",
                searchPlaceholder: "Filter workspaces\u2026",
                ariaLabel: "Workspace",
                emptyLabel: busy() ? "Loading workspaces\u2026" : "No workspaces",
                onChange: (option) => { pickWs = option.value; pickDs = ""; ensureDatasets(pickWs); route(); },
            });
            const datasetPicker = createSearchSelect({
                placeholder: "Select a semantic model\u2026",
                searchPlaceholder: "Filter semantic models\u2026",
                ariaLabel: "Semantic model",
                emptyLabel: !pickWs ? "Select a workspace first\u2026" : (datasets === undefined ? "Loading semantic models\u2026" : "No semantic models"),
                onChange: (option) => { pickDs = option.value; route(); },
            });
            workspaceMount.replaceWith(workspacePicker.el);
            datasetMount.replaceWith(datasetPicker.el);
            workspacePicker.setOptions(workspaces.map((item) => ({ value: item.id, label: item.name })), pickWs);
            datasetPicker.setOptions((datasets || []).map((item) => ({ value: item.id, label: item.name })), pickDs);
            workspacePicker.setDisabled(busy());
            datasetPicker.setDisabled(!pickWs || datasets === undefined || busy());
        }
        on('[data-r="pick-cancel"]', "click", () => { pickerReopen = false; route(); });
        on('[data-r="pick-connect"]', "click", () => {
            if (!pickDs) return;
            const workspaces = model.get("workspaces") || [];
            const ds = (model.get("datasets") || {})[pickWs] || [];
            const wsName = (workspaces.find((w) => w.id === pickWs) || {}).name || "";
            const dsName = (ds.find((d) => d.id === pickDs) || {}).name || "";
            runAction("connect", { workspace_id: pickWs, dataset_id: pickDs, workspace_name: wsName, dataset_name: dsName });
        });

        on('[data-r="copy-refresh"]', "click", (e) => {
            const btn = e.currentTarget;
            const code = (model.get("result") || {}).refreshCode || "";
            let ok = false;
            try {
                if (navigator.clipboard && navigator.clipboard.writeText) {
                    navigator.clipboard.writeText(code); ok = true;
                }
            } catch (err) { /* fall through to the textarea fallback */ }
            if (!ok) {
                try {
                    const ta = document.createElement("textarea");
                    ta.value = code; ta.style.position = "fixed"; ta.style.opacity = "0";
                    root.appendChild(ta); ta.focus(); ta.select();
                    document.execCommand("copy"); root.removeChild(ta); ok = true;
                } catch (err) { /* clipboard unavailable in this host */ }
            }
            if (ok) {
                const orig = btn.innerHTML;
                btn.textContent = "Copied!";
                setTimeout(() => { btn.innerHTML = orig; }, 1400);
            }
        });

        on('[data-r="to-configure"]', "click", () => { model.set("screen", "configure"); model.save_changes(); requestSourceItems(); if (isInPlace()) requestBackupItems(); });
        on('[data-r="to-analyze"]', "click", () => { model.set("screen", "analyze"); model.save_changes(); });
        on('[data-r="to-configure2"]', "click", () => { model.set("screen", "configure"); model.save_changes(); });
        on('[data-r="to-rebind"]', "click", () => { model.set("screen", "rebind"); model.save_changes(); });
        on('[data-r="to-done"]', "click", () => { model.set("screen", "done"); model.save_changes(); });

        root.querySelectorAll('[data-rpt]').forEach((node) => {
            node.addEventListener("change", (e) => {
                const id = e.target.getAttribute("data-rpt");
                let sel = (model.get("selected_reports") || []).slice();
                if (e.target.checked) { if (sel.indexOf(id) === -1) sel.push(id); }
                else { sel = sel.filter((x) => x !== id); }
                model.set("selected_reports", sel);
                model.save_changes();
                route();
            });
        });
        on('[data-r="rpt-toggle-all"]', "click", () => {
            const reports = (model.get("result") || {}).reports || [];
            const sel = model.get("selected_reports") || [];
            const all = sel.length === reports.length;
            model.set("selected_reports", all ? [] : reports.map((rp) => rp.id));
            model.save_changes();
            route();
        });
        on('[data-r="rebind"]', "click", () => {
            const sel = model.get("selected_reports") || [];
            if (!sel.length) return;
            runAction("rebind_reports", { report_ids: sel });
        });

        on('[data-r="cm-new"]', "change", () => { model.set("conversion_mode", "new"); model.save_changes(); route(); });
        on('[data-r="cm-inplace"]', "change", () => { model.set("conversion_mode", "in_place"); model.save_changes(); requestBackupItems(); route(); });
        on('[data-r="backup_ws"]', "change", (e) => { model.set("backup_workspace_id", e.target.value); model.set("backup_lakehouse_id", ""); model.save_changes(); requestBackupItems(); route(); });
        on('[data-r="backup_lh"]', "change", (e) => { model.set("backup_lakehouse_id", e.target.value); model.save_changes(); });
        on('[data-r="backup_path"]', "input", (e) => { model.set("backup_file_path", e.target.value); model.save_changes(); });

        on('[data-r="name"]', "input", (e) => { model.set("new_model_name", e.target.value); model.save_changes(); });
        on('[data-r="target_ws"]', "change", (e) => { model.set("target_workspace_id", e.target.value); model.save_changes(); });
        on('[data-r="src_type"]', "change", (e) => {
            model.set("source_type", e.target.value);
            model.set("source_item_id", "");
            model.save_changes();
            requestSourceItems();
            route();
        });
        on('[data-r="src_ws"]', "change", (e) => {
            model.set("source_workspace_id", e.target.value);
            model.set("source_item_id", "");
            model.save_changes();
            requestSourceItems();
            route();
        });
        on('[data-r="src_item"]', "change", (e) => {
            const val = e.target.value;
            model.set("source_item_id", val);
            model.save_changes();
            if (!val) { route(); return; }
            const type = model.get("source_type") || "Lakehouse";
            if (type === "Lakehouse") {
                // Determine whether the lakehouse is schema-enabled; the backend
                // sets lakehouse_schema_enabled (and defaults the schema to dbo).
                runAction("check_lakehouse_schema", { item_id: val, workspace_id: model.get("source_workspace_id") });
            } else {
                // Warehouses are always schema-based; require a schema (dbo).
                model.set("lakehouse_schema_enabled", true);
                if (!(model.get("schema") || "").trim()) model.set("schema", "dbo");
                model.save_changes();
                route();
            }
        });
        on('[data-r="schema"]', "input", (e) => { model.set("schema", e.target.value); model.save_changes(); syncMappingSchemas(); });
        on('[data-r="map-details"]', "toggle", (e) => { mapOpen = e.target.open; });
        on('[data-r="map-reset"]', "click", () => { model.set("table_mappings", {}); model.save_changes(); route(); });
        root.querySelectorAll("[data-map-idx]").forEach((node) => {
            node.addEventListener("input", (e) => {
                const rows = entityTables();
                const row = rows[Number(e.target.getAttribute("data-map-idx"))];
                if (!row) return;
                const kind = e.target.getAttribute("data-map-kind");
                const value = e.target.value.trim();
                const isDefault = kind === "schema" ? value === defaultSchema() : value === row.entity;
                const maps = Object.assign({}, model.get("table_mappings") || {});
                const entry = Object.assign({}, maps[row.name] || {});
                // Only deviations from the default are stored, so an empty or
                // default-valued box falls back to the schema box above.
                if (!value || isDefault) delete entry[kind];
                else entry[kind] = value;
                if (!entry.schema && !entry.table) delete maps[row.name];
                else maps[row.name] = entry;
                model.set("table_mappings", maps);
                model.save_changes();
                refreshMappingChrome();
            });
        });
        on('[data-r="mv-manual"]', "change", () => { model.set("data_movement", "manual"); model.save_changes(); route(); });
        on('[data-r="mv-pqt"]', "change", () => { model.set("data_movement", "pqt"); model.save_changes(); route(); });
        on('[data-r="template"]', "input", (e) => { model.set("template_name", e.target.value); model.save_changes(); });

        on('[data-r="to-preview"]', "click", () => {
            const name = (model.get("new_model_name") || "").trim();
            const ws = model.get("target_workspace_id");
            const item = model.get("source_item_id");
            const type = model.get("source_type") || "Lakehouse";
            const schemaVal = (model.get("schema") || "").trim();
            const schemaRequired = type === "Warehouse" || model.get("lakehouse_schema_enabled") !== false;
            const inPlace = isInPlace();
            if (inPlace) {
                if (!item) {
                    model.set("status", { message: "A Direct Lake source is required.", kind: "error" });
                    model.save_changes();
                    route();
                    return;
                }
                const backupLh = model.get("backup_lakehouse_id");
                // The lakehouse must be one of the selected backup workspace's.
                const backupListed = (currentBackupItems() || []).some((it) => it.id === backupLh);
                if (!backupLh || !backupListed || !(model.get("backup_file_path") || "").trim()) {
                    model.set("status", { message: "A backup lakehouse and file name/path are required for an in-place conversion.", kind: "error" });
                    model.save_changes();
                    route();
                    return;
                }
            } else if (!name || !ws || !item) {
                model.set("status", { message: "New model name, target workspace, and a source are required.", kind: "error" });
                model.save_changes();
                route();
                return;
            }
            if (schemaRequired && !schemaVal) {
                model.set("status", { message: "A schema is required for the selected source (e.g. 'dbo').", kind: "error" });
                model.save_changes();
                route();
                return;
            }
            runAction("preview", {
                conversion_mode: inPlace ? "in_place" : "new",
                new_model_name: name,
                target_workspace_id: ws,
                source_type: model.get("source_type"),
                source_workspace_id: model.get("source_workspace_id"),
                source_item_id: item,
                schema: model.get("schema") || "",
                table_mappings: mappingsPayload(),
                data_movement: model.get("data_movement") || "manual",
                backup_workspace_id: model.get("backup_workspace_id"),
                backup_lakehouse_id: model.get("backup_lakehouse_id"),
                backup_file_path: (model.get("backup_file_path") || "").trim(),
            });
        });

        on('[data-r="create"]', "click", () => {
            runAction("create", {
                conversion_mode: isInPlace() ? "in_place" : "new",
                new_model_name: (model.get("new_model_name") || "").trim(),
                target_workspace_id: model.get("target_workspace_id"),
                source_type: model.get("source_type"),
                source_workspace_id: model.get("source_workspace_id"),
                source_item_id: model.get("source_item_id"),
                schema: model.get("schema") || "",
                table_mappings: mappingsPayload(),
                data_movement: model.get("data_movement") || "manual",
                backup_workspace_id: model.get("backup_workspace_id"),
                backup_lakehouse_id: model.get("backup_lakehouse_id"),
                backup_file_path: (model.get("backup_file_path") || "").trim(),
                template_name: (model.get("template_name") || "").trim(),
            });
        });
    }

    function requestSourceItems() {
        const ws = model.get("source_workspace_id");
        const type = model.get("source_type") || "Lakehouse";
        if (!ws) return;
        const map = model.get("source_items") || {};
        if (map[`${ws}::${type}`] !== undefined) return;
        runAction("list_source_items", { workspace_id: ws, source_type: type });
    }

    function requestBackupItems() {
        const ws = model.get("backup_workspace_id");
        if (!ws) return;
        const map = model.get("source_items") || {};
        if (map[`${ws}::Lakehouse`] !== undefined) return;
        runAction("list_source_items", { workspace_id: ws, source_type: "Lakehouse" });
    }

    [
        "screen", "busy", "status", "analysis", "preview", "result",
        "workspaces", "source_items", "source_type", "source_workspace_id",
        "source_item_id", "data_movement", "lakehouse_schema_enabled",
        "dataset_name", "workspace_name", "conversion_mode",
        "backup_workspace_id", "backup_lakehouse_id",
        "selected_reports", "rebind_result",
        "connected", "datasets",
    ].forEach((name) => model.on("change:" + name, route));

    // connect_done fires on every successful connect (including switching to a
    // new model while already connected) so the picker always closes.
    model.on("change:connect_done", () => { pickerReopen = false; route(); });

    route();

    // Only auto-analyze once a model is connected; when launched without a
    // dataset the picker is shown first and analysis waits for a connect.
    const a0 = model.get("analysis") || {};
    if (EMBEDDED) {
        // Shown afresh each time, on the model as currently saved.
        if (connected()) runAction("analyze", { reset: true, include_workspaces: true });
    } else if (connected() && !a0.ready) {
        runAction("analyze");
    }

    // An in-place conversion changed the host's model, which reloads it.
    if (EMBEDDED) {
        let converted = null;
        model.on("change:result", () => {
            const r = model.get("result") || {};
            if (!r.inPlace || !r.datasetId || converted === r.datasetId + "|" + (r.backupPath || "")) return;
            converted = r.datasetId + "|" + (r.backupPath || "");
            const fn = hook("converted");
            if (fn) fn();
        });
    }
}
export default { render };
"""


def _dl_migration_traits(traitlets) -> dict:
    """
    The migration wizard's synced traits, except ``dark_mode`` (which a host
    widget may share with it).
    """

    return {
        "screen": traitlets.Unicode("analyze").tag(sync=True),
        "connected": traitlets.Bool(False).tag(sync=True),
        "connect_done": traitlets.Int(0).tag(sync=True),
        "dataset_id": traitlets.Unicode("").tag(sync=True),
        "dataset_name": traitlets.Unicode("").tag(sync=True),
        "workspace_id": traitlets.Unicode("").tag(sync=True),
        "workspace_name": traitlets.Unicode("").tag(sync=True),
        "new_model_name": traitlets.Unicode("").tag(sync=True),
        "target_workspace_id": traitlets.Unicode("").tag(sync=True),
        "conversion_mode": traitlets.Unicode("new").tag(sync=True),
        "backup_workspace_id": traitlets.Unicode("").tag(sync=True),
        "backup_lakehouse_id": traitlets.Unicode("").tag(sync=True),
        "backup_file_path": traitlets.Unicode("").tag(sync=True),
        "source_type": traitlets.Unicode("Lakehouse").tag(sync=True),
        "source_types": traitlets.List().tag(sync=True),
        "source_workspace_id": traitlets.Unicode("").tag(sync=True),
        "source_item_id": traitlets.Unicode("").tag(sync=True),
        "schema": traitlets.Unicode("").tag(sync=True),
        "lakehouse_schema_enabled": traitlets.Bool(True).tag(sync=True),
        "table_mappings": traitlets.Dict().tag(sync=True),
        "data_movement": traitlets.Unicode("manual").tag(sync=True),
        "template_name": traitlets.Unicode("").tag(sync=True),
        "workspaces": traitlets.List().tag(sync=True),
        "source_items": traitlets.Dict().tag(sync=True),
        "datasets": traitlets.Dict().tag(sync=True),
        "analysis": traitlets.Dict().tag(sync=True),
        "preview": traitlets.Dict().tag(sync=True),
        "result": traitlets.Dict().tag(sync=True),
        "selected_reports": traitlets.List().tag(sync=True),
        "rebind_result": traitlets.Dict().tag(sync=True),
        "status": traitlets.Dict().tag(sync=True),
        "busy": traitlets.Bool(False).tag(sync=True),
        "pending_action": traitlets.Dict().tag(sync=True),
        "run": traitlets.Int(0).tag(sync=True),
    }


def _dl_migration_attach(
    widget,
    workspace_name: Optional[str],
    workspace_id: str,
    dataset_name: str = "",
    dataset_id: str = "",
    load: bool = True,
):
    """
    Runs the migration wizard's kernel side against ``widget``: its own widget,
    or a host widget's prefixed copies of its traits (see
    :func:`_dl_migration_traits`). Sets the initial state, which must happen
    before the widget is displayed. With ``load`` False the workspace list is
    not fetched until the wizard asks for it.

    Returns
    -------
    tuple
        The ``run`` trait observer which handles the frontend's actions, and a
        function pointing the wizard at another semantic model.
    """

    import sempy.fabric as fabric
    from sempy_labs.tom import connect_semantic_model
    from sempy_labs.directlake._generate_shared_expression import (
        generate_shared_expression,
    )

    workspace_id = str(workspace_id or "")
    dataset_id = str(dataset_id or "")
    dataset_name = dataset_name or ""
    # When no dataset is supplied the wizard opens on the model/workspace picker
    # and stays disconnected until the user chooses a model to migrate.
    connected = bool(dataset_id)

    # ---------------- Catalog helpers ----------------
    def _pick_columns(df, preferred_id, preferred_name):
        cols = list(df.columns)
        if not cols:
            return None, None
        id_col = next((c for c in preferred_id if c in cols), cols[0])
        name_col = next((c for c in preferred_name if c in cols), cols[-1])
        return id_col, name_col

    def _list_workspaces_payload():
        return _list_picker_workspaces(workspace_id, workspace_name)

    def _list_source_items_payload(ws_id, source_type):
        try:
            dfI = fabric.list_items(workspace=ws_id, item_type=source_type)
        except Exception:
            return []
        id_col, name_col = _pick_columns(dfI, ["Id"], ["Display Name", "Name"])
        if id_col is None or name_col is None:
            return []
        rows = [
            {"id": str(r[id_col]), "name": str(r[name_col])} for _, r in dfI.iterrows()
        ]
        rows.sort(key=lambda x: x["name"].lower())
        return rows

    def _list_datasets_payload(ws_id):
        return _list_picker_datasets(ws_id)

    def _model_exists(name, ws_id):
        """True if a semantic model with ``name`` already exists in ``ws_id``
        (case-insensitive). Best-effort: returns False if the list fails."""
        name = (name or "").strip()
        if not name:
            return False
        try:
            dfD = fabric.list_datasets(workspace=ws_id)
        except Exception:
            return False
        name_col = next((c for c in ["Dataset Name", "Name"] if c in dfD.columns), None)
        if name_col is None:
            return False
        existing = {str(v).strip().lower() for v in dfD[name_col]}
        return name.lower() in existing

    # ---------------- Migration plan ----------------
    def _compute_migration_plan(tom):
        """Classifies every table/column for Direct Lake migration and resolves
        field-parameter / calculation-group dependencies. Mirrors the reference
        migration tool (m-kovalsky/Two)."""
        import Microsoft.AnalysisServices.Tabular as TOM
        from sempy_labs.tom._model import _supports_expression_context

        # Calculation dependencies drive the transitive removal of measures /
        # calculated columns. Best-effort: skip the expansion if unavailable.
        try:
            from sempy_labs._model_dependencies import (
                get_model_calc_dependencies,
            )

            dep_df = get_model_calc_dependencies(
                dataset=dataset_id, workspace=workspace_id
            )
        except Exception:
            dep_df = None

        total = 0
        removed_tables = set()
        removed_columns = set()
        removed_measures = set()
        field_parameters = {}  # table name -> calculated-table DAX expression
        calc_groups = []
        calc_tables = set()  # calculated (DAX) tables kept as calculated tables
        changes = []
        unsupported = []

        # --- Table-level classification ---
        for t in tom.model.Tables:
            total += 1
            tname = t.Name
            is_calc = any(
                getattr(p, "SourceType", None) == TOM.PartitionSourceType.Calculated
                for p in t.Partitions
            )

            # Calculation groups are supported in Direct Lake — kept unchanged.
            if t.CalculationGroup is not None:
                calc_groups.append(tname)
                changes.append(
                    {
                        "table": tname,
                        "kind": "Calculation group",
                        "category": "kept",
                        "detail": (
                            "Kept unchanged in import mode (calculation groups "
                            "are supported in Direct Lake."
                        ),
                    }
                )
                continue

            # Field parameters are supported in Direct Lake — kept as calculated
            # tables. Dead field references are pruned from their DAX below.
            if is_calc and tom.is_field_parameter(table_name=tname):
                expr = ""
                for p in t.Partitions:
                    if (
                        getattr(p, "SourceType", None)
                        == TOM.PartitionSourceType.Calculated
                    ):
                        e = p.Source.Expression
                        if e and e.strip():
                            expr = e
                            break
                field_parameters[tname] = expr
                continue

            # Other calculated (DAX) tables — including those which reference
            # Direct Lake tables — are supported in Direct Lake on OneLake
            # (preview) and are kept as calculated tables (Import storage mode).
            # Auto date/time tables are not migrated.
            if is_calc:
                if tom.is_auto_date_table(table_name=tname):
                    removed_tables.add(tname)
                    unsupported.append(
                        {
                            "category": "Auto date/time table",
                            "table": tname,
                            "name": tname,
                            "reason": (
                                "Auto date/time tables are not supported in the "
                                "Direct Lake migration process. Create a proper "
                                "date table instead."
                            ),
                        }
                    )
                else:
                    calc_tables.add(tname)
                continue

            # Aggregation tables are not supported.
            if any(c.AlternateOf is not None for c in t.Columns):
                removed_tables.add(tname)
                unsupported.append(
                    {
                        "category": "Aggregation",
                        "table": tname,
                        "name": tname,
                        "reason": "Aggregation tables are not supported in Direct Lake.",
                    }
                )
                continue

            # Incremental-refresh tables collapse to a single partition: take the
            # policy's source expression and strip the RangeStart/RangeEnd
            # filters so the partition loads the whole table.
            refresh_policy = t.RefreshPolicy
            if refresh_policy is not None and getattr(
                refresh_policy, "SourceExpression", None
            ):
                changes.append(
                    {
                        "table": tname,
                        "kind": "Incremental refresh",
                        "category": "reshape",
                        "detail": (
                            "Incremental refresh removed: the source query's "
                            "RangeStart/RangeEnd filters were stripped so the "
                            "partition loads the full table."
                        ),
                        "expression": _strip_range_filters(
                            refresh_policy.SourceExpression
                        ),
                    }
                )
                continue

            # Multi-partition tables are reduced to a single partition by keeping
            # the first partition.
            if t.Partitions.Count > 1:
                first = list(t.Partitions)[0]
                changes.append(
                    {
                        "table": tname,
                        "kind": "Kept first partition",
                        "category": "reshape",
                        "detail": (
                            f"The {t.Partitions.Count} partitions were reduced "
                            f"to a single partition; the first partition "
                            f"'{first.Name}' was kept and the other "
                            f"{t.Partitions.Count - 1} dropped."
                        ),
                        "expression": _partition_query(first) or "",
                    }
                )
                continue

        # --- Column-level unsupported features (within surviving tables) ---
        # Calculated columns are supported in Direct Lake on OneLake (preview)
        # with the 'UserContext' expression context only. Setting that property
        # requires a TOM version which exposes CalculatedColumn.ExpressionContext.
        supports_expression_context = _supports_expression_context()
        for t in tom.model.Tables:
            tname = t.Name
            # Calculated tables use the Import storage mode, so their columns
            # (including calculated columns) are kept as is.
            if (
                tname in removed_tables
                or tname in field_parameters
                or tname in calc_tables
                or t.CalculationGroup is not None
            ):
                continue
            for c in t.Columns:
                if c.Type == TOM.ColumnType.RowNumber:
                    continue
                if c.Type == TOM.ColumnType.Calculated:
                    if not supports_expression_context:
                        removed_columns.add(_mig_key(tname, c.Name))
                        unsupported.append(
                            {
                                "category": "Calculated column",
                                "table": tname,
                                "name": c.Name,
                                "reason": (
                                    "Calculated columns in Direct Lake require the "
                                    "'User Context' expression context, which is not "
                                    "supported by the installed version of the "
                                    "Tabular Object Model (requires "
                                    "Microsoft.AnalysisServices v19.117.0 or later)."
                                ),
                            }
                        )
                elif c.DataType == TOM.DataType.Binary:
                    removed_columns.add(_mig_key(tname, c.Name))
                    unsupported.append(
                        {
                            "category": "Binary column",
                            "table": tname,
                            "name": c.Name,
                            "reason": "Columns of data type Binary are not supported in Direct Lake.",
                        }
                    )

        # --- Transitive dependents + field-parameter DAX rewrite ---
        # Repeated until the removal sets stabilize, as emptying a field
        # parameter can remove calculated tables referenced by other field
        # parameters (and vice versa).
        field_parameter_rewrites = _resolve_field_parameter_removals(
            dep_df,
            field_parameters,
            removed_tables,
            removed_columns,
            removed_measures,
            unsupported,
            calc_tables,
        )
        for tname, (original, removed_refs) in field_parameter_rewrites.items():
            rewritten = field_parameters[tname]
            if removed_refs:
                n = len(removed_refs)
                detail = (
                    f"Kept as a calculated table; removed {n} field "
                    f"reference{'' if n == 1 else 's'} pointing at objects that "
                    f"are not migrated: {', '.join(removed_refs)}."
                )
                changes.append(
                    {
                        "table": tname,
                        "kind": "Field parameter",
                        "category": "kept",
                        "detail": detail,
                        "expression": rewritten,
                        "originalExpression": original,
                        "removedReferences": removed_refs,
                    }
                )
            else:
                changes.append(
                    {
                        "table": tname,
                        "kind": "Field parameter",
                        "category": "kept",
                        "detail": "Kept as a calculated table (field parameters are supported in Direct Lake).",
                        "expression": rewritten,
                    }
                )

        calc_tables -= removed_tables

        # --- Calculated tables kept in the new model ---
        for tname in sorted(calc_tables):
            t = tom.model.Tables[tname]
            expr = next(
                (
                    p.Source.Expression
                    for p in t.Partitions
                    if getattr(p, "SourceType", None)
                    == TOM.PartitionSourceType.Calculated
                ),
                "",
            )
            kept_cc = [
                c.Name
                for c in t.Columns
                if c.Type == TOM.ColumnType.Calculated
                and _mig_key(tname, c.Name) not in removed_columns
            ]
            detail = (
                "Kept as a calculated table (Import storage mode). Calculated "
                "tables, including those which reference Direct Lake tables, are "
                "supported in Direct Lake on OneLake (preview)."
            )
            if kept_cc:
                n = len(kept_cc)
                detail += (
                    f" Its {n} calculated column{'' if n == 1 else 's'} "
                    f"{'is' if n == 1 else 'are'} kept as is."
                )
            changes.append(
                {
                    "table": tname,
                    "kind": "Calculated table",
                    "category": "kept",
                    "detail": detail,
                    "expression": expr or "",
                    "columns": kept_cc,
                }
            )

        # --- Calculated columns kept in the new model ---
        # Only calculated columns within regular (data) tables are kept; those
        # within calculated tables (incl. field parameters) are not migrated.
        # Direct Lake calculated columns only support the 'UserContext'
        # expression context: they are evaluated at query time (not materialized)
        # and respect RLS/OLS.
        if supports_expression_context:
            for t in tom.model.Tables:
                tname = t.Name
                if (
                    tname in removed_tables
                    or tname in field_parameters
                    or t.CalculationGroup is not None
                    or any(
                        getattr(p, "SourceType", None)
                        == TOM.PartitionSourceType.Calculated
                        for p in t.Partitions
                    )
                ):
                    continue
                kept_cc = [
                    c.Name
                    for c in t.Columns
                    if c.Type == TOM.ColumnType.Calculated
                    and _mig_key(tname, c.Name) not in removed_columns
                ]
                if not kept_cc:
                    continue
                n = len(kept_cc)
                changes.append(
                    {
                        "table": tname,
                        "kind": "Calculated column",
                        "category": "kept",
                        "detail": (
                            f"Kept {n} calculated column{'' if n == 1 else 's'} "
                            "with the Expression Context set to User Context (the "
                            "only expression context supported in Direct Lake). "
                            "They are evaluated at query time, are not "
                            "materialized and respect RLS/OLS."
                        ),
                        "columns": kept_cc,
                    }
                )

        # --- Relationships using calculated columns ---
        # Calculated columns are not materialized in Direct Lake so they cannot
        # be used in relationships. Calculated columns within calculated tables
        # (Import storage mode) are materialized and can be used.
        try:
            for r in tom.model.Relationships:
                if (
                    r.FromTable.Name in removed_tables
                    or r.ToTable.Name in removed_tables
                ):
                    continue
                calc_cols = [
                    f"'{tbl.Name}'[{col.Name}]"
                    for tbl, col in (
                        (r.FromTable, r.FromColumn),
                        (r.ToTable, r.ToColumn),
                    )
                    if col.Type == TOM.ColumnType.Calculated
                    and tbl.Name not in calc_tables
                ]
                if calc_cols:
                    unsupported.append(
                        {
                            "category": "Relationship",
                            "table": r.FromTable.Name,
                            "name": (
                                f"'{r.FromTable.Name}'[{r.FromColumn.Name}] → "
                                f"'{r.ToTable.Name}'[{r.ToColumn.Name}]"
                            ),
                            "reason": (
                                f"Uses the calculated column {', '.join(calc_cols)}. "
                                "Calculated columns in Direct Lake are not "
                                "materialized and cannot be used in relationships."
                            ),
                        }
                    )
        except Exception:
            pass

        # --- Security (RLS / OLS) referencing removed objects ---
        # Roles, RLS, OLS and role members are copied to the migrated model. The
        # only exceptions are RLS filters that reference an object which is not
        # migrated, and OLS set on a table/column which is not migrated.
        try:
            for role in tom.model.Roles:
                for tp in role.TablePermissions:
                    perm_table = tp.Table.Name if tp.Table is not None else ""

                    # RLS: a filter expression referencing a removed object.
                    filt = getattr(tp, "FilterExpression", None)
                    if filt and filt.strip():
                        dead = (
                            perm_table
                            if perm_table in removed_tables
                            else _row_removed_reference(
                                filt,
                                removed_tables,
                                removed_columns,
                                removed_measures,
                            )
                        )
                        if dead is not None:
                            unsupported.append(
                                {
                                    "category": "Security (RLS)",
                                    "table": perm_table,
                                    "name": role.Name,
                                    "reason": (
                                        f"The row-level security filter on "
                                        f"'{perm_table}' references an object that "
                                        f"is not migrated; this filter is not "
                                        f"carried over."
                                    ),
                                }
                            )

                    # OLS at the table level (the whole table is hidden).
                    if (
                        perm_table in removed_tables
                        and str(getattr(tp, "MetadataPermission", "")) == "None"
                    ):
                        unsupported.append(
                            {
                                "category": "Security (OLS)",
                                "table": perm_table,
                                "name": role.Name,
                                "reason": (
                                    f"Object-level security hides '{perm_table}', "
                                    f"which is not migrated; this permission is not "
                                    f"carried over."
                                ),
                            }
                        )

                    # OLS at the column level.
                    for cp in tp.ColumnPermissions:
                        col = getattr(cp, "Column", None)
                        if col is None:
                            continue
                        col_name = col.Name
                        if (
                            perm_table in removed_tables
                            or _mig_key(perm_table, col_name) in removed_columns
                        ) and str(getattr(cp, "MetadataPermission", "")) == "None":
                            unsupported.append(
                                {
                                    "category": "Security (OLS)",
                                    "table": perm_table,
                                    "name": f"{role.Name}: {col_name}",
                                    "reason": (
                                        f"Object-level security hides "
                                        f"'{perm_table}'[{col_name}], which is not "
                                        f"migrated; this permission is not carried "
                                        f"over."
                                    ),
                                }
                            )
        except Exception:
            pass

        return {
            "totalTables": total,
            "removedTables": removed_tables,
            "removedColumns": removed_columns,
            "removedMeasures": removed_measures,
            "fieldParameters": field_parameters,
            "calcGroups": calc_groups,
            "calcTables": sorted(calc_tables),
            "changes": changes,
            "unsupported": unsupported,
        }

    # ---------------- Analysis ----------------
    def _analyze_model():
        with connect_semantic_model(
            dataset=dataset_id, workspace=workspace_id, readonly=True
        ) as tom:
            is_dl = tom.is_direct_lake()
            plan = _compute_migration_plan(tom)
            # Tables that become Direct Lake entity partitions — the only ones
            # that map to a source schema/table.
            _calc_groups = set(plan["calcGroups"])
            _calc_tables = set(plan["calcTables"])
            entity_tables = [
                {"name": t.Name, "entity": _default_entity_name(t.Name)}
                for t in tom.model.Tables
                if t.Name not in plan["removedTables"]
                and t.Name not in plan["fieldParameters"]
                and t.Name not in _calc_groups
                and t.Name not in _calc_tables
            ]

        # Group the unsupported objects by category (in a stable order).
        order = [
            "Calculated table",
            "Auto date/time table",
            "Aggregation",
            "Field parameter",
            "Calculated column",
            "Binary column",
            "Dependent object",
            "Relationship",
            "Security (RLS)",
            "Security (OLS)",
        ]
        grouped = {}
        for u in plan["unsupported"]:
            grouped.setdefault(u["category"], []).append(
                {
                    "table": u.get("table", ""),
                    "name": u["name"],
                    "reason": u["reason"],
                }
            )
        groups = []
        for cat in order:
            if cat in grouped:
                groups.append({"category": cat, "items": grouped.pop(cat)})
        for cat, items in grouped.items():
            groups.append({"category": cat, "items": items})

        total = plan["totalTables"]
        dropped = len(plan["removedTables"])
        migrated = total - dropped

        # An in-place conversion (altering the existing model rather than
        # creating a new one) is only offered when nothing is dropped: no
        # tables, columns, measures or other objects are lost, so the existing
        # model can be safely converted to Direct Lake.
        can_in_place = bool(
            not is_dl
            and not plan["removedTables"]
            and not plan["removedColumns"]
            and not plan["removedMeasures"]
            and not plan["unsupported"]
        )

        return {
            "ready": True,
            "isDirectLake": bool(is_dl),
            "totalTables": total,
            "migratedTables": migrated,
            "droppedTables": dropped,
            "canConvertInPlace": can_in_place,
            "changes": plan["changes"],
            "unsupportedGroups": groups,
            "entityTables": entity_tables,
            "reports": _list_bindable_reports(),
            "docsUrl": _DIRECT_LAKE_DOCS_URL,
        }

    # ---------------- Preview ----------------
    def _build_preview(data):
        import Microsoft.AnalysisServices.Tabular as TOM

        src_type = data.get("source_type") or "Lakehouse"
        src_ws = data.get("source_workspace_id") or workspace_id
        src_id = data.get("source_item_id")
        try:
            expression = generate_shared_expression(
                item=src_id,
                item_type=src_type,
                workspace=src_ws,
                use_sql_endpoint=False,
            )
        except Exception as e:
            expression = f"(Could not generate the source expression: {e})"

        tables = []
        with connect_semantic_model(
            dataset=dataset_id, workspace=workspace_id, readonly=True
        ) as tom:
            plan = _compute_migration_plan(tom)
            removed = plan["removedTables"]
            removed_cols = plan["removedColumns"]
            field_params = plan["fieldParameters"]
            calc_groups = set(plan["calcGroups"])
            calc_tables = set(plan["calcTables"])
            for t in tom.model.Tables:
                tname = t.Name
                if tname in removed:
                    continue
                if tname in calc_tables:
                    col_count = sum(
                        1
                        for c in t.Columns
                        if c.Type != TOM.ColumnType.RowNumber
                        and _mig_key(tname, c.Name) not in removed_cols
                    )
                    tables.append(
                        {
                            "name": tname,
                            "columnCount": col_count,
                            "kind": "calculatedTable",
                        }
                    )
                    continue
                if tname in field_params:
                    col_count = sum(
                        1 for c in t.Columns if c.Type != TOM.ColumnType.RowNumber
                    )
                    tables.append(
                        {
                            "name": tname,
                            "columnCount": col_count,
                            "kind": "fieldParameter",
                        }
                    )
                    continue
                if tname in calc_groups:
                    ci_count = (
                        t.CalculationGroup.CalculationItems.Count
                        if t.CalculationGroup is not None
                        else 0
                    )
                    tables.append(
                        {
                            "name": tname,
                            "columnCount": ci_count,
                            "kind": "calculationGroup",
                        }
                    )
                    continue
                col_count = sum(
                    1
                    for c in t.Columns
                    if c.Type != TOM.ColumnType.RowNumber
                    and _mig_key(tname, c.Name) not in removed_cols
                )
                tables.append(
                    {"name": tname, "columnCount": col_count, "kind": "table"}
                )

        in_place = data.get("conversion_mode") == "in_place"
        backup_lh_name = ""
        if in_place:
            backup_ws = data.get("backup_workspace_id") or workspace_id
            backup_lh = data.get("backup_lakehouse_id")
            key = f"{backup_ws}::Lakehouse"
            for it in (widget.source_items or {}).get(key, []):
                if it.get("id") == backup_lh:
                    backup_lh_name = it.get("name", "")
                    break

        return {
            "ready": True,
            "expression": expression,
            "tables": tables,
            "pqt": data.get("data_movement") == "pqt",
            "inPlace": in_place,
            "backupLakehouse": backup_lh_name,
            "backupPath": (data.get("backup_file_path") or "").strip(),
        }

    # ---------------- Create ----------------
    def _validation_to_rows(df):
        if df is None or df.empty or "Object Type" not in df.columns:
            return []
        rows = []
        for obj_type, grp in df.groupby("Object Type"):
            total = len(grp)
            migrated = int(grp["Migrated"].sum()) if "Migrated" in grp.columns else 0
            rows.append(
                {
                    "objectType": str(obj_type),
                    "migrated": migrated,
                    "total": total,
                }
            )
        rows.sort(key=lambda x: x["objectType"].lower())
        return rows

    def _list_bindable_reports():
        """List the reports (in the source model's workspace) that are currently
        bound to the original semantic model. These can be rebound to the newly
        created Direct Lake model. Best-effort: returns [] on any failure."""
        try:
            from sempy_labs.report import list_reports

            dfR = list_reports(workspace=workspace_id)
        except Exception:
            return []
        if dfR is None or dfR.empty:
            return []

        id_col = "Report Id" if "Report Id" in dfR.columns else "Id"
        name_col = "Report Name" if "Report Name" in dfR.columns else "Name"
        if id_col not in dfR.columns or "Dataset Id" not in dfR.columns:
            return []
        has_dsw = "Dataset Workspace Id" in dfR.columns

        rows = []
        for _, r in dfR.iterrows():
            if str(r.get("Dataset Id")) != dataset_id:
                continue
            dsw = str(r.get("Dataset Workspace Id") or "") if has_dsw else ""
            if dsw and dsw != workspace_id:
                continue
            rows.append({"id": str(r.get(id_col)), "name": str(r.get(name_col) or "")})
        rows.sort(key=lambda x: x["name"].lower())
        return rows

    def _rebind_reports(report_ids):
        """Rebind the selected reports (by ID) from the original model to the
        newly created Direct Lake model. Returns a per-report status list."""
        from sempy_labs.report import report_rebind

        r = dict(widget.result or {})
        new_name = r.get("createdModel")
        target_ws = r.get("targetWorkspaceId") or workspace_id
        report_ws = r.get("reportWorkspaceId") or workspace_id
        name_by_id = {rp["id"]: rp["name"] for rp in (r.get("reports") or [])}

        results = []
        for rid in report_ids or []:
            rname = name_by_id.get(rid, rid)
            try:
                report_rebind(
                    report=rid,
                    dataset=new_name,
                    report_workspace=report_ws,
                    dataset_workspace=target_ws,
                    verbose=False,
                )
                results.append({"name": rname, "ok": True, "error": ""})
            except Exception as e:
                results.append({"name": rname, "ok": False, "error": str(e)})
        return {"done": True, "results": results}

    def _save_backup_bim(backup_ws, backup_lh, file_path):
        """Save the existing model's Model.bim to the chosen lakehouse's Files
        area. Returns the relative path ('Files/...') that was written."""
        import os
        import json
        from sempy_labs._helper_functions import _mount
        from sempy_labs._generate_semantic_model import (
            get_semantic_model_definition,
        )

        bim = get_semantic_model_definition(
            dataset=dataset_id,
            workspace=workspace_id,
            format="TMSL",
            return_dataframe=False,
        )

        rel = (file_path or "").strip().lstrip("/")
        if not rel:
            rel = f"{dataset_name}.bim"
        if not rel.lower().endswith(".bim"):
            rel = f"{rel}.bim"

        local_path = _mount(lakehouse=backup_lh, workspace=backup_ws)
        full_path = os.path.join(local_path, "Files", rel)
        os.makedirs(os.path.dirname(full_path), exist_ok=True)
        with open(full_path, "w") as f:
            json.dump(bim, f, indent=4)
        return f"Files/{rel}"

    def _run_in_place_conversion(data):
        """Convert the existing import/DirectQuery model to Direct Lake in place,
        after saving a backup of its Model.bim to a lakehouse. Only offered when
        nothing is dropped, so every table/column/measure is preserved."""
        from sempy_labs.migration._create_pqt_file import create_pqt_file
        import sempy_labs._icons as icons

        target_ws = workspace_id
        src_type = data.get("source_type") or "Lakehouse"
        src_ws = data.get("source_workspace_id") or workspace_id
        src_id = data.get("source_item_id")
        movement = data.get("data_movement") or "manual"
        schema = (data.get("schema") or "").strip()
        table_mappings = data.get("table_mappings") or {}
        template_name = (
            data.get("template_name") or ""
        ).strip() or "PowerQueryTemplate"
        backup_ws = data.get("backup_workspace_id") or workspace_id
        backup_lh = data.get("backup_lakehouse_id")
        backup_file_path = (data.get("backup_file_path") or "").strip()

        warnings = []
        backup_path = ""
        pqt_file_name = ""

        # 1) Save a backup of the existing model before altering it.
        listed = _list_source_items_payload(backup_ws, "Lakehouse")
        if not backup_lh or (
            listed and not any(it.get("id") == str(backup_lh) for it in listed)
        ):
            raise ValueError(
                "The backup lakehouse is not in the selected backup workspace, so "
                "the in-place conversion was not performed. Select the backup "
                "lakehouse again."
            )
        try:
            backup_path = _save_backup_bim(backup_ws, backup_lh, backup_file_path)
        except Exception as e:
            # If the backup fails, abort — an in-place conversion without a
            # backup is not safe.
            raise RuntimeError(
                f"The Model.bim backup could not be saved, so the in-place "
                f"conversion was not performed: {e}"
            )

        # 2) Optionally generate the Power Query template into the lakehouse.
        if movement == "pqt":
            try:
                create_pqt_file(
                    dataset=dataset_id,
                    workspace=workspace_id,
                    file_name=template_name,
                    verbose=False,
                )
                pqt_file_name = f"{template_name}.pqt"
            except Exception as e:
                warnings.append(f"Could not create the Power Query template: {e}")

        # 3) Resolve the shared source expression (DatabaseQuery).
        expression = generate_shared_expression(
            item=src_id,
            item_type=src_type,
            workspace=src_ws,
            use_sql_endpoint=False,
        )

        # 4) Resolve which tables are field parameters / calculation groups so
        #    they are left unchanged during the conversion.
        field_parameters = {}
        calc_groups = set()
        calc_tables = []
        try:
            with connect_semantic_model(
                dataset=dataset_id, workspace=workspace_id, readonly=True
            ) as src_tom:
                _plan = _compute_migration_plan(src_tom)
                field_parameters = _plan["fieldParameters"]
                calc_groups = set(_plan["calcGroups"])
                calc_tables = list(_plan["calcTables"])
        except Exception as e:
            warnings.append(f"Resolving model objects: {e}")

        # 5) Convert every regular table's partition(s) to a Direct Lake entity
        #    partition. Field parameters and calculation groups are kept as-is.
        converted = 0
        import Microsoft.AnalysisServices.Tabular as TOM
        from sempy_labs.tom._model import _set_expression_context

        with connect_semantic_model(
            dataset=dataset_id, workspace=workspace_id, readonly=False
        ) as tom:
            tom.set_annotation(
                object=tom.model, name="__PBI_TimeIntelligenceEnabled", value="0"
            )
            tom.set_annotation(
                object=tom.model, name="PBI_QueryOrder", value='["DatabaseQuery"]'
            )
            if not any(e.Name == "DatabaseQuery" for e in tom.model.Expressions):
                tom.add_expression("DatabaseQuery", expression=expression)
                tom.set_annotation(
                    object=tom.model.Expressions["DatabaseQuery"],
                    name="PBI_IncludeFutureArtifacts",
                    value="False",
                )
            else:
                tom.model.Expressions["DatabaseQuery"].Expression = expression

            for t in tom.model.Tables:
                tname = t.Name
                if tname in field_parameters or tname in calc_groups:
                    continue
                if t.CalculationGroup is not None:
                    continue
                # Calculated (DAX) tables are kept as is (Import storage mode).
                if any(
                    p.SourceType == TOM.PartitionSourceType.Calculated
                    for p in t.Partitions
                ):
                    continue

                tbl_schema, ent_name = _table_mapping(
                    table_mappings, tname, schema, _default_entity_name(tname)
                )

                # An incremental-refresh policy references the import partitions;
                # remove it before converting to a Direct Lake entity partition.
                if getattr(t, "RefreshPolicy", None) is not None:
                    t.RefreshPolicy = None

                # Align each data column's source column to the delta table's
                # physical column name (spaces -> underscores, strip specials).
                for c in t.Columns:
                    if c.Type != TOM.ColumnType.Data:
                        continue
                    src = (c.SourceColumn or "").replace(" ", "_")
                    for char in icons.special_characters:
                        src = src.replace(char, "")
                    if src.endswith("_"):
                        src = src[:-1]
                    if src:
                        c.SourceColumn = src

                # Calculated columns in Direct Lake only support the
                # 'UserContext' expression context (compat level >= 1705).
                for c in t.Columns:
                    if c.Type == TOM.ColumnType.Calculated:
                        _set_expression_context(tom.model, c, "UserContext")

                # Replace the existing partition(s) with a single entity
                # partition in Direct Lake mode.
                for p in list(t.Partitions):
                    t.Partitions.Remove(p)
                tom.add_entity_partition(
                    table_name=tname,
                    entity_name=ent_name,
                    schema_name=tbl_schema or None,
                )
                converted += 1

        target_ws_name = next(
            (w["name"] for w in (widget.workspaces or []) if w.get("id") == target_ws),
            target_ws,
        )
        refresh_code = (
            "import sempy_labs as labs\n\n"
            "labs.refresh_semantic_model(\n"
            f'    dataset="{dataset_name}",\n'
            f'    workspace="{target_ws_name}",\n'
            ")"
        )

        return {
            "createdModel": dataset_name,
            "datasetId": dataset_id,
            "inPlace": True,
            "sourceType": src_type,
            "targetWorkspaceId": target_ws,
            "convertedTables": converted,
            "calcTables": calc_tables,
            "backupPath": backup_path,
            "pqt": movement == "pqt",
            "pqtFileName": pqt_file_name,
            "refreshCode": refresh_code,
            "warnings": warnings,
            "validation": [],
        }

    def _run_migration(data):
        if data.get("conversion_mode") == "in_place":
            return _run_in_place_conversion(data)

        from sempy_labs._generate_semantic_model import create_blank_semantic_model
        from sempy_labs.migration._create_pqt_file import create_pqt_file
        from sempy_labs.migration._migrate_tables_columns_to_semantic_model import (
            migrate_tables_columns_to_semantic_model,
        )
        from sempy_labs.migration._migrate_calctables_to_lakehouse import (
            migrate_field_parameters,
        )
        from sempy_labs.migration._migrate_calctables_to_semantic_model import (
            migrate_calc_tables_to_semantic_model,
        )
        from sempy_labs.migration._migrate_model_objects_to_semantic_model import (
            migrate_model_objects_to_semantic_model,
        )
        from sempy_labs.migration._migration_validation import migration_validation

        new_name = (data.get("new_model_name") or "").strip()
        target_ws = data.get("target_workspace_id") or workspace_id
        src_type = data.get("source_type") or "Lakehouse"
        src_ws = data.get("source_workspace_id") or workspace_id
        src_id = data.get("source_item_id")
        movement = data.get("data_movement") or "manual"
        schema = (data.get("schema") or "").strip()
        table_mappings = data.get("table_mappings") or {}
        template_name = (
            data.get("template_name") or ""
        ).strip() or "PowerQueryTemplate"

        warnings = []
        pqt_file_name = ""

        # 1) Optionally generate the Power Query template into the lakehouse.
        if movement == "pqt":
            try:
                create_pqt_file(
                    dataset=dataset_id,
                    workspace=workspace_id,
                    file_name=template_name,
                    verbose=False,
                )
                pqt_file_name = f"{template_name}.pqt"
            except Exception as e:
                warnings.append(f"Could not create the Power Query template: {e}")

        # 2) Create the blank Direct Lake model.
        create_blank_semantic_model(
            dataset=new_name, workspace=target_ws, overwrite=True, verbose=False
        )

        # 3) Migrate tables/columns and dependent objects. Each step is
        #    best-effort so a single failure doesn't abort the whole flow.
        def _step(fn, label, **kwargs):
            try:
                fn(**kwargs)
            except Exception as e:
                warnings.append(f"{label}: {e}")

        lakehouse = src_id if src_type == "Lakehouse" else None
        lakehouse_ws = src_ws if src_type == "Lakehouse" else None

        _step(
            migrate_tables_columns_to_semantic_model,
            "Migrate tables/columns",
            dataset=dataset_name,
            new_dataset=new_name,
            workspace=workspace_id,
            new_dataset_workspace=target_ws,
            lakehouse=lakehouse,
            lakehouse_workspace=lakehouse_ws,
            verbose=False,
        )
        _step(
            migrate_calc_tables_to_semantic_model,
            "Migrate calculated tables",
            dataset=dataset_name,
            new_dataset=new_name,
            workspace=workspace_id,
            new_dataset_workspace=target_ws,
            verbose=False,
        )
        _step(
            migrate_field_parameters,
            "Migrate field parameters",
            dataset=dataset_name,
            new_dataset=new_name,
            workspace=workspace_id,
            new_dataset_workspace=target_ws,
            verbose=False,
        )
        _step(
            migrate_model_objects_to_semantic_model,
            "Migrate model objects",
            dataset=dataset_name,
            new_dataset=new_name,
            workspace=workspace_id,
            new_dataset_workspace=target_ws,
            verbose=False,
        )

        # 3b) Post-process the new model. Drop the objects that depend on
        #     non-migrated objects (measures, calculated columns and calculated
        #     tables), apply the rewritten field-parameter DAX (dead references
        #     removed), and stamp the schema onto each Direct Lake entity
        #     partition (the helpers leave it blank).
        removed_measures = set()
        removed_columns = set()
        removed_calc_tables = set()
        kept_calc_tables = set()
        field_parameters = {}
        try:
            with connect_semantic_model(
                dataset=dataset_id, workspace=workspace_id, readonly=True
            ) as src_tom:
                _plan = _compute_migration_plan(src_tom)
                removed_measures = _plan["removedMeasures"]
                removed_columns = _plan["removedColumns"]
                field_parameters = _plan["fieldParameters"]
                kept_calc_tables = set(_plan["calcTables"])
                removed_calc_tables = {
                    n
                    for n in _plan["removedTables"]
                    if src_tom.is_calculated_table(table_name=n)
                    and not src_tom.is_field_parameter(table_name=n)
                }
        except Exception as e:
            warnings.append(f"Resolving non-migrated objects: {e}")

        try:
            import Microsoft.AnalysisServices.Tabular as TOM

            with connect_semantic_model(
                dataset=new_name, workspace=target_ws, readonly=False
            ) as new_tom:
                # Apply the rewritten field-parameter DAX so references to
                # objects that were not migrated (e.g. a calculated table) are
                # removed — otherwise the field parameter fails on refresh.
                for t in new_tom.model.Tables:
                    new_expr = field_parameters.get(t.Name)
                    if not new_expr:
                        continue
                    for p in t.Partitions:
                        if p.SourceType == TOM.PartitionSourceType.Calculated:
                            p.Source.Expression = new_expr
                # Drop measures that depend on objects that were not migrated.
                for t in new_tom.model.Tables:
                    for mname in [m.Name for m in t.Measures]:
                        if _mig_key(t.Name, mname) in removed_measures:
                            t.Measures.Remove(t.Measures[mname])
                # Drop calculated columns that depend on objects that were not
                # migrated.
                for c in [
                    c
                    for c in new_tom.all_columns()
                    if c.Type == TOM.ColumnType.Calculated
                    and _mig_key(c.Parent.Name, c.Name) in removed_columns
                ]:
                    new_tom.remove_object(c)
                # Drop calculated tables that depend on objects that were not
                # migrated (along with their relationships and security).
                for tname in [
                    t.Name
                    for t in new_tom.model.Tables
                    if t.Name in removed_calc_tables
                ]:
                    for r in [
                        r
                        for r in new_tom.model.Relationships
                        if r.FromTable.Name == tname or r.ToTable.Name == tname
                    ]:
                        new_tom.remove_object(r)
                    for role in new_tom.model.Roles:
                        for tp in [
                            tp
                            for tp in role.TablePermissions
                            if tp.Table is not None and tp.Table.Name == tname
                        ]:
                            role.TablePermissions.Remove(tp)
                    new_tom.remove_object(new_tom.model.Tables[tname])
                # Stamp the schema/entity onto each Direct Lake entity partition.
                for t in new_tom.model.Tables:
                    for p in t.Partitions:
                        if p.SourceType == TOM.PartitionSourceType.Entity:
                            tbl_schema, ent_name = _table_mapping(
                                table_mappings,
                                t.Name,
                                schema,
                                p.Source.EntityName or _default_entity_name(t.Name),
                            )
                            p.Source.SchemaName = tbl_schema
                            p.Source.EntityName = ent_name
                # Calculated tables which made it into the new model.
                created_calc_tables = sorted(
                    t.Name for t in new_tom.model.Tables if t.Name in kept_calc_tables
                )
        except Exception as e:
            warnings.append(f"Post-migration cleanup: {e}")
            created_calc_tables = sorted(kept_calc_tables)

        new_dataset_id = ""
        try:
            from sempy_labs._helper_functions import resolve_dataset_id

            new_dataset_id = str(resolve_dataset_id(new_name, target_ws))
        except Exception as e:
            warnings.append(f"Resolving the new semantic model's ID: {e}")

        # 4) Validate the migration.
        validation = []
        try:
            dfV = migration_validation(
                dataset=dataset_name,
                new_dataset=new_name,
                workspace=workspace_id,
                new_dataset_workspace=target_ws,
                verbose=False,
            )
            validation = _validation_to_rows(dfV)
        except Exception as e:
            warnings.append(f"Migration validation: {e}")

        target_ws_name = next(
            (w["name"] for w in (widget.workspaces or []) if w.get("id") == target_ws),
            target_ws,
        )
        refresh_code = (
            "import sempy_labs as labs\n\n"
            "labs.refresh_semantic_model(\n"
            f'    dataset="{new_name}",\n'
            f'    workspace="{target_ws_name}",\n'
            ")"
        )

        return {
            "createdModel": new_name,
            "datasetId": new_dataset_id,
            "calcTables": created_calc_tables,
            "sourceType": src_type,
            "targetWorkspaceId": target_ws,
            "reportWorkspaceId": workspace_id,
            "reports": _list_bindable_reports(),
            "pqt": movement == "pqt",
            "pqtFileName": pqt_file_name,
            "refreshCode": refresh_code,
            "warnings": warnings,
            "validation": validation,
        }

    # ---------------- Initial widget state ----------------
    lists_loaded = {"on": bool(load)}
    workspaces_payload = (
        _list_workspaces_payload()
        if load
        else [{"id": workspace_id, "name": str(workspace_name or "")}]
    )
    # When starting on the picker, prefetch the current workspace's semantic
    # models so the model dropdown populates at once.
    initial_datasets = (
        {}
        if connected or not load
        else {workspace_id: _list_datasets_payload(workspace_id)}
    )
    widget.screen = "analyze"
    widget.connected = connected
    widget.dataset_id = dataset_id
    widget.dataset_name = dataset_name
    widget.workspace_id = workspace_id
    widget.workspace_name = workspace_name or ""
    widget.source_type = "Lakehouse"
    widget.source_types = list(_MIGRATION_SOURCE_TYPES)
    widget.schema = ""
    widget.lakehouse_schema_enabled = True
    widget.data_movement = "manual"
    widget.backup_lakehouse_id = ""
    widget.workspaces = workspaces_payload
    widget.source_items = {}
    widget.datasets = initial_datasets

    def _reset_wizard():
        """Starts the wizard over for the current model, with its defaults."""

        widget.new_model_name = f"{dataset_name} (Direct Lake)"
        widget.template_name = f"{dataset_name} data load"
        widget.backup_file_path = f"{dataset_name}.bim"
        widget.target_workspace_id = workspace_id
        widget.source_workspace_id = workspace_id
        widget.backup_workspace_id = workspace_id
        # The backup lakehouse belongs to the previous backup workspace.
        widget.backup_lakehouse_id = ""
        widget.source_item_id = ""
        widget.table_mappings = {}
        widget.conversion_mode = "new"
        widget.analysis = {}
        widget.preview = {}
        widget.result = {}
        widget.selected_reports = []
        widget.rebind_result = {}
        widget.status = {}
        widget.screen = "analyze"

    _reset_wizard()

    # ---------------- Action dispatcher ----------------
    def _on_run(_change):
        nonlocal dataset_id, dataset_name, workspace_id, workspace_name
        data = dict(widget.pending_action or {})
        action = data.get("action")
        if not action:
            return
        widget.busy = True
        try:
            if action == "analyze":
                widget.status = {}
                # A host embedding the wizard starts it afresh each time it is
                # shown, and asks for the workspace list along with it (two
                # actions sent at once can be merged into one).
                if data.get("reset"):
                    _reset_wizard()
                if data.get("include_workspaces") and not lists_loaded["on"]:
                    widget.workspaces = _list_workspaces_payload()
                    lists_loaded["on"] = True
                widget.analysis = _analyze_model()

            elif action == "list_workspaces":
                widget.workspaces = _list_workspaces_payload()

            elif action == "list_datasets":
                ws_id = data.get("workspace_id")
                if not ws_id:
                    return
                new_map = dict(widget.datasets)
                if data.get("force") or ws_id not in new_map:
                    new_map[str(ws_id)] = _list_datasets_payload(ws_id)
                    widget.datasets = new_map

            elif action == "reload_picker":
                # Refresh both the workspace list and the selected workspace's
                # semantic models in a single round-trip (used by the picker's
                # Reload button).
                widget.workspaces = _list_workspaces_payload()
                ws_id = data.get("workspace_id")
                if ws_id:
                    new_map = dict(widget.datasets)
                    new_map[str(ws_id)] = _list_datasets_payload(ws_id)
                    widget.datasets = new_map

            elif action == "connect":
                target_ws = data.get("workspace_id")
                target_ds = data.get("dataset_id")
                if not target_ws or not target_ds:
                    widget.status = {
                        "message": "Select a workspace and semantic model.",
                        "kind": "error",
                    }
                    return
                # Repoint the closure-captured identifiers so every helper
                # (analysis, preview, migration, rebind) targets the newly
                # chosen model / workspace.
                workspace_id = str(target_ws)
                dataset_id = str(target_ds)
                workspace_name = data.get("workspace_name") or workspace_name
                dataset_name = data.get("dataset_name") or dataset_name
                widget.workspace_id = workspace_id
                widget.workspace_name = workspace_name
                widget.dataset_id = dataset_id
                widget.dataset_name = dataset_name
                # Reset the wizard for the new model and seed sensible defaults.
                _reset_wizard()
                widget.analysis = _analyze_model()
                widget.connected = True
                widget.connect_done = widget.connect_done + 1

            elif action == "list_source_items":
                ws_id = data.get("workspace_id")
                src_type = data.get("source_type")
                if not ws_id or not src_type:
                    return
                items = _list_source_items_payload(ws_id, src_type)
                key = f"{ws_id}::{src_type}"
                new_map = dict(widget.source_items)
                new_map[key] = items
                widget.source_items = new_map

            elif action == "check_lakehouse_schema":
                # A schema-enabled lakehouse requires a schema (default 'dbo');
                # a non-schema-enabled lakehouse has the schema box disabled.
                item_id = data.get("item_id")
                ws_id = data.get("workspace_id") or workspace_id
                enabled = False
                if item_id:
                    try:
                        from sempy_labs.lakehouse._schemas import is_schema_enabled

                        enabled = bool(
                            is_schema_enabled(lakehouse=item_id, workspace=ws_id)
                        )
                    except Exception:
                        enabled = False
                widget.lakehouse_schema_enabled = enabled
                if enabled:
                    if not (widget.schema or "").strip():
                        widget.schema = "dbo"
                else:
                    widget.schema = ""

            elif action == "preview":
                widget.status = {}
                # A new-model migration must not overwrite an existing model; an
                # in-place conversion alters the current model, so this check is
                # skipped.
                if data.get("conversion_mode") != "in_place":
                    new_name = (data.get("new_model_name") or "").strip()
                    target_ws = data.get("target_workspace_id") or workspace_id
                    if _model_exists(new_name, target_ws):
                        widget.status = {
                            "message": (
                                f"A semantic model named '{new_name}' already "
                                "exists in the target workspace. Choose a "
                                "different name."
                            ),
                            "kind": "error",
                        }
                        return
                widget.preview = _build_preview(data)
                widget.screen = "preview"

            elif action == "create":
                widget.status = {}
                widget.rebind_result = {}
                result = _run_migration(data)
                widget.result = result
                # Pre-select all reports bound to the original model (only
                # applies to a new-model migration, not an in-place conversion).
                reports = result.get("reports") or []
                widget.selected_reports = [rp["id"] for rp in reports]
                widget.screen = "done"

            elif action == "rebind_reports":
                widget.status = {}
                report_ids = data.get("report_ids") or []
                if report_ids:
                    widget.rebind_result = _rebind_reports(report_ids)

        except Exception as e:
            widget.status = {"message": f"Error: {e}", "kind": "error"}
        finally:
            widget.busy = False

    def follow_model(
        target_workspace_name, target_workspace_id, target_name, target_id
    ):
        """Points the wizard at another semantic model; it is analyzed when shown."""

        nonlocal dataset_id, dataset_name, workspace_id, workspace_name
        target_workspace_id = str(target_workspace_id or "")
        target_id = str(target_id or "")
        if (target_workspace_id, target_id) == (workspace_id, dataset_id):
            return
        workspace_id, dataset_id = target_workspace_id, target_id
        workspace_name = str(target_workspace_name or "")
        dataset_name = str(target_name or "")
        widget.workspace_id = workspace_id
        widget.workspace_name = workspace_name
        widget.dataset_id = dataset_id
        widget.dataset_name = dataset_name
        _reset_wizard()
        widget.connected = bool(dataset_id)
        widget.connect_done = widget.connect_done + 1

    return _on_run, follow_model


@log
@silent_ui
def migrate_to_direct_lake(
    dataset: Optional[str | UUID] = None,
    workspace: Optional[str | UUID] = None,
    dark_mode: bool = False,
):
    """
    Generates an interactive wizard to migrate an import/DirectQuery semantic model to Direct Lake.

    The wizard follows a guided, four-step flow: it analyzes the source model
    (showing which tables migrate and which are dropped), lets you configure the
    new model name, target workspace and Direct Lake source (Lakehouse or
    Warehouse), previews the plan, and then creates the new Direct Lake semantic
    model. It orchestrates the Semantic Link Labs migration functions
    (:func:`sempy_labs.migration.create_pqt_file`,
    :func:`sempy_labs.create_blank_semantic_model`,
    :func:`sempy_labs.migration.migrate_tables_columns_to_semantic_model` and the
    related ``migrate_*`` helpers) under the hood.

    Calculated columns within regular (data) tables are migrated as
    `Direct Lake on OneLake calculated columns <https://learn.microsoft.com/power-bi/transform-model/desktop-calculated-columns#materialization-and-performance>`_ (preview)
    with their `expression context <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.calculatedcolumn.expressioncontext>`_
    set to 'UserContext' — the only expression context supported for calculated columns in Direct Lake. These columns are evaluated
    at query time (not materialized), so relationships which use calculated columns are not migrated. Migrating calculated columns requires
    a version of the Tabular Object Model which supports the ExpressionContext property (Microsoft.AnalysisServices v19.117.0 or later);
    otherwise they are reported as not migrated.

    `Calculated tables <https://learn.microsoft.com/fabric/fundamentals/direct-lake-overview#considerations-and-limitations>`_ (including those which
    reference Direct Lake tables) are supported in Direct Lake on OneLake (preview) and are migrated as calculated tables (Import storage mode),
    including their calculated columns (as is). Calculated tables which reference objects that are not migrated, as well as auto date/time tables,
    are not migrated. The new model must be refreshed for the calculated tables to be calculated.

    Parameters
    ----------
    dataset : str | uuid.UUID, default=None
        Name or ID of the import/DirectQuery semantic model to migrate.
        Defaults to None which opens the wizard on a workspace / semantic model
        picker so the model to migrate can be chosen interactively.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID in which the source semantic model
        exists. Defaults to None which resolves to the workspace of the attached
        lakehouse or, if no lakehouse is attached, the workspace of the notebook.
    dark_mode : bool, default=False
        If True, renders the wizard with a dark color theme. If False, renders
        with a light color theme.
    """

    try:
        import anywidget
        import traitlets
    except ImportError as e:
        raise ImportError(
            "The 'migrate_to_direct_lake' function requires the 'anywidget' package. "
            "Install it with: pip install anywidget"
        ) from e

    from sempy_labs._helper_functions import (
        resolve_workspace_name_and_id,
        resolve_dataset_name_and_id,
    )

    workspace_name, workspace_id = resolve_workspace_name_and_id(workspace)
    workspace_id = str(workspace_id)
    if dataset is not None:
        dataset_name, dataset_id = resolve_dataset_name_and_id(dataset, workspace_id)
        dataset_id = str(dataset_id)
    else:
        dataset_name, dataset_id = "", ""

    MigrateDirectLakeWidget = type(
        "MigrateDirectLakeWidget",
        (anywidget.AnyWidget,),
        {
            "_esm": _WIDGET_JS,
            "_css": _WIDGET_CSS,
            "dark_mode": traitlets.Bool(False).tag(sync=True),
            **_dl_migration_traits(traitlets),
        },
    )
    widget = MigrateDirectLakeWidget(dark_mode=bool(dark_mode))
    on_run, _ = _dl_migration_attach(
        widget, workspace_name, workspace_id, dataset_name, dataset_id
    )
    widget.observe(on_run, names=["run"])

    display_widget(widget)


from sempy_labs._ui_components import (  # noqa: E402
    ICONS as _UI_ICONS,
    SEARCH_SELECT_CSS as _UI_SEARCH_SELECT_CSS,
    SEARCH_SELECT_JS as _UI_SEARCH_SELECT_JS,
    list_picker_datasets as _list_picker_datasets,
    list_picker_workspaces as _list_picker_workspaces,
    scoped_button_press_css as _ui_scoped_button_press_css,
    tool_info_js as _ui_tool_info_js,
)

_WIDGET_CSS += """
/* Embedded in a host tool's window (see the "embedded" model key). */
.slls-mdl.slls-mdl-embedded { max-width: none; border: none; border-radius: 0; box-shadow: none; padding: 14px 18px 0; }
/* The window scrolls; the step's buttons stay in view at its bottom edge. */
.slls-mdl-embedded .slls-mdl-footer {
    position: sticky; bottom: 0; z-index: 5; margin: 14px -18px 0; padding: 10px 18px;
    background: var(--slls-bg-solid); border-top: 1px solid var(--slls-border);
}
.slls-mdl-embedded .slls-mdl-body { min-height: 160px; }
.slls-mdl-embedded .slls-mdl-header { margin-bottom: 12px; }
.slls-mdl-embedded .slls-mdl-steps { margin-bottom: 12px; }
/* Compact analysis: smaller stat cards and result panels show more at once. */
.slls-mdl-embedded .slls-mdl-stats { gap: 8px; margin-bottom: 10px; }
.slls-mdl-embedded .slls-mdl-stat { padding: 7px 12px; gap: 1px; }
.slls-mdl-embedded .slls-mdl-stat-label { font-size: 10px; }
.slls-mdl-embedded .slls-mdl-stat-value { font-size: 18px; line-height: 1.2; }
.slls-mdl-embedded .slls-mdl-link { font-size: 12.5px; margin-bottom: 8px; }
.slls-mdl-embedded .slls-mdl-lead { font-size: 12.5px; margin: 12px 0 6px; }
.slls-mdl-embedded .slls-mdl-change { padding: 7px 12px; margin-bottom: 6px; }
.slls-mdl-embedded .slls-mdl-change-head { gap: 8px; margin-bottom: 2px; }
.slls-mdl-embedded .slls-mdl-change-title { font-size: 13px; }
.slls-mdl-embedded .slls-mdl-change-detail { font-size: 12px; line-height: 1.4; }
.slls-mdl-embedded .slls-mdl-chip { padding: 1px 8px; font-size: 10.5px; }
.slls-mdl-embedded .slls-mdl-removed { font-size: 12px; margin-top: 4px; gap: 4px; }
.slls-mdl-embedded .slls-mdl-details { margin-top: 4px; }
.slls-mdl-embedded .slls-mdl-details > summary { font-size: 12px; }
.slls-mdl-embedded .slls-mdl-details .slls-mdl-code { margin-top: 6px; }
.slls-mdl-embedded .slls-mdl-code { padding: 8px 12px; font-size: 11.5px; max-height: 220px; margin-bottom: 8px; }
.slls-mdl-embedded .slls-mdl-cat { margin-bottom: 6px; }
.slls-mdl-embedded .slls-mdl-cat > summary { padding: 6px 12px; font-size: 12.5px; }
.slls-mdl-embedded .slls-mdl-group-item { padding: 5px 12px; gap: 0; }
.slls-mdl-embedded .slls-mdl-group-item .slls-mdl-obj { font-size: 12.5px; }
.slls-mdl-embedded .slls-mdl-group-item .slls-mdl-reason { font-size: 11px; }
.slls-mdl-embedded .slls-mdl-note { padding: 8px 12px; margin-bottom: 8px; font-size: 12px; }
.slls-mdl-embedded .slls-mdl-note a { color: var(--slls-accent); }
.slls-mdl-embedded .slls-mdl-group { margin-bottom: 8px; }
.slls-mdl-embedded .slls-mdl-group-head { padding: 6px 12px; }
.slls-mdl-embedded .slls-mdl-radio { padding: 8px 12px; margin-bottom: 6px; }
.slls-mdl-embedded .slls-mdl-field { margin-bottom: 10px; }
.slls-mdl-embedded .slls-mdl-map { padding: 8px 12px; }
"""
_WIDGET_CSS += _UI_SEARCH_SELECT_CSS + _ui_scoped_button_press_css(".slls-mdl")

_WIDGET_JS = (
    _ui_tool_info_js("migrate_to_direct_lake")
    + _UI_SEARCH_SELECT_JS
    + "\n"
    + _WIDGET_JS.replace("__IC_DATABASE__", _UI_ICONS["database"])
    .replace("__IC_CHECK__", _UI_ICONS["check_circle"])
    .replace("__IC_ALERT__", _UI_ICONS["alert"])
    .replace("__IC_EXT__", _UI_ICONS["external_link"])
    .replace("__IC_CLOSE__", _UI_ICONS["close"])
    .replace("__IC_BACK__", _UI_ICONS["back"])
    .replace("__IC_SUN__", _UI_ICONS["sun"])
    .replace("__IC_MOON__", _UI_ICONS["moon"])
    .replace("__IC_TABLE__", _UI_ICONS["table"])
    .replace("__IC_CHEVRON__", _UI_ICONS["chevron_right"])
    .replace("__IC_FULLSCREEN__", _UI_ICONS["fullscreen"])
    .replace("__IC_FULLSCREEN_EXIT__", _UI_ICONS["fullscreen_exit"])
    .replace("__IC_FIELD_PARAMETER__", _UI_ICONS["field_parameter"])
    .replace("__IC_CALCULATION_GROUP__", _UI_ICONS["calculation_group"])
    .replace("__IC_CALCULATED_TABLE__", _UI_ICONS["calculated_table"])
    .replace("__IC_DATABASE_ZAP__", _UI_ICONS["database_zap"])
    .replace("__IC_SWAP__", _UI_ICONS["swap"])
    .replace("__IC_REFRESH__", _UI_ICONS["refresh"])
)
