from typing import Optional
from uuid import UUID
import pandas as pd
from sempy._utils._log import log
from sempy_labs._ui_components import display_widget, silence_output

from sempy_labs._ui_components import (
    ICONS as _UI_ICONS,
    LIGHT_THEME_VARS as _UI_LIGHT_VARS,
    DARK_THEME_VARS as _UI_DARK_VARS,
    list_picker_datasets as _list_picker_datasets,
    list_picker_workspaces as _list_picker_workspaces,
    render_attribution_html as _ui_render_attribution_html,
    reset_fabric_session_timeout as _reset_fabric_session_timeout,
    scoped_attribution_css as _ui_scoped_attribution_css,
    scoped_button_press_css as _ui_scoped_button_press_css,
    scoped_header_css as _ui_scoped_header_css,
    tool_info_js as _ui_tool_info_js,
)

# The maximum number of models a single bulk scan may target. Keeps the run time
# and the comparison report readable.
_MAX_BULK_MODELS = 10

# An analysis runs as a series of short steps, each a separate widget message, so
# the notebook can take the user's Cancel between them. This is how long a step
# keeps evaluating rules before reporting progress.
_SCAN_STEP_SECONDS = 0.5

# Work started from a widget is not notebook activity, so Fabric could end the
# session part-way through a long analysis. Its idle timeout is reset this often
# while an analysis runs.
_KEEP_ALIVE_SECONDS = 240


_WIDGET_CSS = (
    """
.slls-bpa {
"""
    + _UI_LIGHT_VARS
    + """
    --slls-radius: 14px;
    --slls-radius-sm: 8px;
    --slls-error: #ff3b30;
    --slls-error-soft: rgba(255, 59, 48, 0.12);
    --slls-warning: #ff9500;
    --slls-warning-soft: rgba(255, 149, 0, 0.14);
    --slls-info: #0071e3;
    --slls-info-soft: rgba(0, 113, 227, 0.12);
    --slls-success: #34c759;
    --slls-success-soft: rgba(52, 199, 89, 0.14);
    --slls-syn-keyword: #ad3da4;
    --slls-syn-string: #d12f1b;
    --slls-syn-number: #272ad8;
    --slls-syn-comment: #707f8c;
    --slls-syn-builtin: #3900a0;
    --slls-syn-fn: #4b21b0;
    --slls-syn-type: #0b4f79;
    --slls-syn-prop: #326d74;
    --slls-syn-op: #6e6e73;
    font-family: -apple-system, BlinkMacSystemFont, "SF Pro Text", "SF Pro Display",
        "Helvetica Neue", Helvetica, Arial, sans-serif;
    -webkit-font-smoothing: antialiased;
    -moz-osx-font-smoothing: grayscale;
    color: var(--ui-text);
    width: 100%;
    max-width: 1100px;
    background: var(--ui-bg-solid);
    border: 1px solid var(--ui-border);
    border-radius: var(--slls-radius);
    box-shadow: var(--ui-shadow-md);
    padding: 24px;
    box-sizing: border-box;
    position: relative;
}
@media (prefers-color-scheme: dark) {
    .slls-bpa.slls-bpa-auto {
"""
    + _UI_DARK_VARS
    + """
        --slls-error: #ff453a;
        --slls-error-soft: rgba(255, 69, 58, 0.18);
        --slls-warning: #ff9f0a;
        --slls-warning-soft: rgba(255, 159, 10, 0.18);
        --slls-info: #0A84FF;
        --slls-info-soft: rgba(10, 132, 255, 0.18);
        --slls-success: #30d158;
        --slls-success-soft: rgba(48, 209, 88, 0.18);
        --slls-syn-keyword: #ff7ab2;
        --slls-syn-string: #ff8170;
        --slls-syn-number: #d9c97c;
        --slls-syn-comment: #7f8c98;
        --slls-syn-builtin: #dabaff;
        --slls-syn-fn: #b281eb;
        --slls-syn-type: #4eb0cc;
        --slls-syn-prop: #6bdfff;
        --slls-syn-op: #a5a5ac;
    }
}
.slls-bpa.slls-bpa-dark {
"""
    + _UI_DARK_VARS
    + """
    --slls-error: #ff453a;
    --slls-error-soft: rgba(255, 69, 58, 0.18);
    --slls-warning: #ff9f0a;
    --slls-warning-soft: rgba(255, 159, 10, 0.18);
    --slls-info: #0A84FF;
    --slls-info-soft: rgba(10, 132, 255, 0.18);
    --slls-success: #30d158;
    --slls-success-soft: rgba(48, 209, 88, 0.18);
    --slls-syn-keyword: #ff7ab2;
    --slls-syn-string: #ff8170;
    --slls-syn-number: #d9c97c;
    --slls-syn-comment: #7f8c98;
    --slls-syn-builtin: #dabaff;
    --slls-syn-fn: #b281eb;
    --slls-syn-type: #4eb0cc;
    --slls-syn-prop: #6bdfff;
    --slls-syn-op: #a5a5ac;
}
.slls-bpa * { box-sizing: border-box; }

/* Fullscreen: fill the whole screen and drop the framing chrome. Notebook
   hosts often block the native Fullscreen API, so a CSS overlay (position:
   fixed covering the viewport) is used as the reliable primary mechanism. */
.slls-bpa:fullscreen, .slls-bpa:-webkit-full-screen { width: 100vw; height: 100vh; max-width: none;
    max-height: none; border: none; border-radius: 0; box-shadow: none; overflow-y: auto; }
.slls-bpa.slls-bpa-fs { position: fixed; inset: 0; z-index: 2147483000; width: 100vw; height: 100vh;
    max-width: none; max-height: none; margin: 0; border: none; border-radius: 0; box-shadow: none; overflow-y: auto; }

/* ---------------- Header ---------------- */
/* The right padding keeps the wrapping header clear of the pinned text-size,
   info, theme and full-screen buttons (four 32px buttons, the 8px gaps between
   them and the header's own 12px gap). */
.slls-bpa-header { display: flex; align-items: center; gap: 12px; margin-bottom: 18px; flex-wrap: wrap;
    position: relative; min-height: 44px; padding-right: 164px; }
.slls-bpa-head-pin { position: absolute; top: 0; right: 0; height: 44px; display: flex; align-items: center; gap: 8px; }
/* Capped beside the 40px title icon, so a narrow header truncates the title
   rather than wrapping it below the icon. */
.slls-bpa-titlewrap { display: flex; flex-direction: column; min-width: 0; max-width: calc(100% - 52px); }
.slls-bpa-head-spacer { flex: 1 1 auto; }
.slls-bpa-title { font-size: 22px; font-weight: 600; letter-spacing: -0.01em; line-height: 1.15; display: flex; align-items: center; gap: 10px; }
.slls-bpa-title-icon {
    display: inline-flex; align-items: center; justify-content: center;
    width: 40px; height: 40px; flex: 0 0 auto;
    border: 1px solid var(--ui-border);
    border-radius: 10px;
    background: var(--ui-surface-2);
    color: var(--ui-accent);
}
.slls-bpa-title-icon svg { display: block; width: 27px; height: 27px; stroke-width: 1.5; }
.slls-bpa-subtitle { font-size: 12.5px; color: var(--ui-text-secondary); margin-top: 3px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; max-width: 640px; }
.slls-bpa-subtitle b { color: var(--ui-text); font-weight: 500; }
.slls-bpa-subtitle .slls-bpa-sep { color: var(--ui-text-tertiary); margin: 0 6px; }

/* ---------------- Controls ---------------- */
.slls-bpa-input {
    appearance: none; -webkit-appearance: none;
    background: var(--ui-surface);
    border: 1px solid var(--ui-border-strong);
    border-radius: 999px;
    padding: 7px 14px;
    font-size: 13.5px;
    color: var(--ui-text);
    font-family: inherit;
    transition: border-color 120ms ease, box-shadow 120ms ease;
}
.slls-bpa-input:hover { border-color: var(--ui-text-tertiary); }
.slls-bpa-input:focus { outline: none; border-color: var(--ui-accent); box-shadow: 0 0 0 3px var(--ui-accent-soft); }
.slls-bpa-input::placeholder { color: var(--ui-text-tertiary); }

.slls-bpa-btn {
    appearance: none;
    border: 1px solid var(--ui-border-strong);
    background: var(--ui-surface);
    color: var(--ui-text);
    font-family: inherit; font-size: 13.5px; font-weight: 500;
    padding: 7px 16px;
    border-radius: 999px;
    cursor: pointer;
    display: inline-flex; align-items: center; gap: 7px;
    transition: background 120ms ease, border-color 120ms ease, transform 80ms ease, opacity 120ms ease;
}
.slls-bpa-btn:hover { background: var(--ui-surface-2); border-color: var(--ui-text-tertiary); }
.slls-bpa-btn:active { transform: scale(0.97); }
.slls-bpa-btn:disabled { opacity: 0.4; cursor: not-allowed; }
.slls-bpa-btn-primary { background: var(--ui-accent); border-color: var(--ui-accent); color: #fff; }
.slls-bpa-btn-primary:hover { background: var(--ui-accent-hover); border-color: var(--ui-accent-hover); }
.slls-bpa-btn-icon { width: 32px; height: 32px; padding: 0; justify-content: center; border-radius: 50%; }
.slls-bpa-btn-sm { font-size: 12.5px; padding: 4px 11px; border-radius: 7px; }
.slls-bpa-btn-sm.slls-bpa-btn-icon-sm { width: 30px; height: 30px; padding: 0; justify-content: center; border-radius: 7px; }
.slls-bpa-lang { display: inline-flex; align-items: center; gap: 6px; color: var(--ui-text-tertiary); }
.slls-bpa-lang-icon { display: inline-flex; }
.slls-bpa-lang .slls-bpa-ss { width: 190px; }
.slls-bpa-lang .slls-bpa-ss-btn { padding: 5px 10px 5px 12px; font-size: 12.5px; }
.slls-bpa-lang .slls-bpa-ss-panel { left: auto; right: 0; }
.slls-bpa-main-rule-count { padding: 4px 10px; border: 1px solid var(--ui-border); border-radius: 999px;
    background: var(--ui-bg-secondary); color: var(--ui-text-secondary); font-size: 11.5px; font-variant-numeric: tabular-nums; white-space: nowrap; }
/* Anything that offers or advertises an automatic fix. */
.slls-bpa-btn-fix { color: var(--slls-success); border-color: transparent; background: var(--slls-success-soft); }
.slls-bpa-btn-fix:hover { color: var(--slls-success); border-color: var(--slls-success); background: var(--slls-success-soft); }
/* Destructive confirmations (e.g. discarding the staged fixes). */
.slls-bpa-btn-danger { color: var(--slls-error); border-color: transparent; background: var(--slls-error-soft); }
.slls-bpa-btn-danger:hover { color: var(--slls-error); border-color: var(--slls-error); background: var(--slls-error-soft); }
.slls-bpa-fix-badge { display: inline-flex; align-items: center; gap: 5px; flex-shrink: 0; cursor: default;
    padding: 3px 9px; border-radius: 7px; font-size: 11.5px; font-weight: 500;
    color: var(--slls-success); background: var(--slls-success-soft); }

.slls-bpa-toolbar { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
.slls-bpa-section { border: 1px solid var(--ui-border); border-radius: var(--slls-radius); background: var(--ui-surface); padding: 16px; margin-top: 14px; }
.slls-bpa-section h3 { margin: 0 0 12px 0; font-size: 14px; font-weight: 600; display: flex; align-items: center; gap: 8px; }
.slls-bpa-section h3 .slls-bpa-count { color: var(--ui-text-tertiary); font-weight: 400; font-size: 12.5px; }
.slls-bpa-hint { font-size: 12.5px; color: var(--ui-text-tertiary); margin: 8px 2px 0 2px; }

.slls-bpa-segmented { display: inline-flex; background: var(--ui-bg-secondary); border-radius: 999px; padding: 3px; gap: 2px; }
.slls-bpa-segmented button { appearance: none; border: none; background: transparent; color: var(--ui-text-secondary); font-family: inherit; font-size: 13px; font-weight: 500;
    padding: 6px 14px; border-radius: 999px; cursor: pointer; transition: background 120ms ease, color 120ms ease; }
.slls-bpa-segmented button.active { background: var(--ui-bg-solid); color: var(--ui-text); box-shadow: var(--ui-shadow-sm); }

/* ---------------- Category summary cards (clickable filters) ---------------- */
.slls-bpa-catgrid { display: grid; grid-template-columns: repeat(auto-fill, minmax(160px, 1fr)); gap: 8px; margin-top: 10px; }
.slls-bpa-cat { display: flex; align-items: center; gap: 9px; border: 1px solid var(--ui-border); border-radius: var(--slls-radius-sm); background: var(--ui-bg-solid);
    padding: 9px 11px; cursor: pointer; text-align: left; font-family: inherit; transition: background 120ms ease, border-color 120ms ease; }
.slls-bpa-cat:hover { background: var(--ui-surface-2); }
.slls-bpa-cat.active { border-color: var(--ui-accent); box-shadow: 0 0 0 1px var(--ui-accent); }
.slls-bpa-cat-icon { color: var(--ui-text-tertiary); display: inline-flex; flex-shrink: 0; }
.slls-bpa-cat.active .slls-bpa-cat-icon { color: var(--ui-accent); }
.slls-bpa-cat-body { display: flex; flex-direction: column; gap: 2px; min-width: 0; flex: 1; }
.slls-bpa-cat-name { font-size: 13px; font-weight: 500; color: var(--ui-text); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.slls-bpa-cat-counts { display: flex; align-items: center; gap: 9px; font-size: 11.5px; color: var(--ui-text-tertiary); font-variant-numeric: tabular-nums; }
.slls-bpa-cat-counts span { display: inline-flex; align-items: center; gap: 3px; }

/* ---------------- Severity presentation ---------------- */
.slls-bpa-sev-error { color: var(--slls-error); }
.slls-bpa-sev-warning { color: var(--slls-warning); }
.slls-bpa-sev-info { color: var(--slls-info); }

/* ---------------- Multi-select dropdown filter ---------------- */
.slls-bpa-ms { position: relative; display: inline-flex; }
.slls-bpa-ms-btn { appearance: none; background: var(--ui-surface); border: 1px solid var(--ui-border-strong); border-radius: 999px;
    padding: 7px 12px 7px 15px; font-size: 13.5px; font-family: inherit; color: var(--ui-text); cursor: pointer;
    display: inline-flex; align-items: center; gap: 8px; transition: border-color 120ms ease, box-shadow 120ms ease; }
.slls-bpa-ms-btn:hover { border-color: var(--ui-text-tertiary); }
.slls-bpa-ms-btn:focus-visible { outline: none; border-color: var(--ui-accent); box-shadow: 0 0 0 3px var(--ui-accent-soft); }
.slls-bpa-ms-btn.filtered { border-color: var(--ui-accent); background: var(--ui-accent-soft); }
.slls-bpa-ms-label { white-space: nowrap; }
.slls-bpa-ms-caret { display: inline-flex; color: var(--ui-text-tertiary); transform: rotate(90deg); transition: transform 140ms ease; }
.slls-bpa-ms.open .slls-bpa-ms-caret { transform: rotate(-90deg); }
.slls-bpa-ms-panel { display: none; position: absolute; top: calc(100% + 6px); left: 0; z-index: 60; min-width: 210px;
    max-height: 300px; overflow-y: auto; padding: 5px; background: var(--ui-bg-solid); border: 1px solid var(--ui-border);
    border-radius: 10px; box-shadow: var(--ui-shadow-lg); }
.slls-bpa-ms.open .slls-bpa-ms-panel { display: block; }
.slls-bpa-ms-opt { display: flex; align-items: center; gap: 9px; width: 100%; padding: 6px 9px; border: none; background: transparent;
    color: var(--ui-text); font-family: inherit; font-size: 13px; text-align: left; border-radius: 6px; cursor: pointer; }
.slls-bpa-ms-opt:hover { background: var(--ui-surface-2); }
.slls-bpa-ms-check { width: 16px; height: 16px; border-radius: 4px; border: 1px solid var(--ui-border-strong); flex-shrink: 0;
    display: inline-flex; align-items: center; justify-content: center; color: transparent; transition: background 120ms ease, border-color 120ms ease; }
.slls-bpa-ms-opt.checked .slls-bpa-ms-check { background: var(--ui-accent); border-color: var(--ui-accent); color: #fff; }
.slls-bpa-ms-opt-label { display: inline-flex; align-items: center; gap: 7px; min-width: 0; flex: 1; }
.slls-bpa-ms-clear { width: 100%; padding: 6px 9px; margin-bottom: 3px; border: none; background: transparent; color: var(--ui-accent);
    font-family: inherit; font-size: 12.5px; font-weight: 500; text-align: left; border-radius: 6px; cursor: pointer; }
.slls-bpa-ms-clear:hover { background: var(--ui-surface-2); }
.slls-bpa-ms-empty { padding: 8px 10px; font-size: 12.5px; color: var(--ui-text-tertiary); }

/* ---------------- Searchable select (workspace / model pickers) ---------------- */
.slls-bpa-field { display: flex; flex-direction: column; gap: 5px; min-width: 0; }
.slls-bpa-field-label { font-size: 11px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.6px;
    color: var(--ui-text-tertiary); padding-left: 4px; }
.slls-bpa-ss { position: relative; display: flex; }
.slls-bpa-ss-btn { appearance: none; width: 100%; background: var(--ui-surface); border: 1px solid var(--ui-border-strong);
    border-radius: 999px; padding: 7px 12px 7px 15px; font-size: 13.5px; font-family: inherit; color: var(--ui-text);
    cursor: pointer; display: inline-flex; align-items: center; gap: 8px; transition: border-color 120ms ease, box-shadow 120ms ease; }
.slls-bpa-ss-btn:hover:not(:disabled) { border-color: var(--ui-text-tertiary); }
.slls-bpa-ss-btn:focus-visible { outline: none; border-color: var(--ui-accent); box-shadow: 0 0 0 3px var(--ui-accent-soft); }
.slls-bpa-ss-btn:disabled { opacity: 0.5; cursor: not-allowed; }
.slls-bpa-ss-value { flex: 1; min-width: 0; text-align: left; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.slls-bpa-ss-value.placeholder { color: var(--ui-text-tertiary); }
.slls-bpa-ss-caret { display: inline-flex; color: var(--ui-text-tertiary); transform: rotate(90deg); transition: transform 140ms ease; }
.slls-bpa-ss.open .slls-bpa-ss-caret { transform: rotate(-90deg); }
.slls-bpa-ss-panel { display: none; position: absolute; top: calc(100% + 6px); left: 0; right: 0; z-index: 70; min-width: 240px;
    padding: 6px; background: var(--ui-bg-solid); border: 1px solid var(--ui-border); border-radius: 12px; box-shadow: var(--ui-shadow-lg); }
.slls-bpa-ss.open .slls-bpa-ss-panel { display: block; }
.slls-bpa-ss-searchwrap { position: relative; display: flex; align-items: center; margin-bottom: 5px; }
.slls-bpa-ss-searchwrap .slls-bpa-ss-searchicon { position: absolute; left: 11px; color: var(--ui-text-tertiary); display: inline-flex; pointer-events: none; }
.slls-bpa-ss-search { width: 100%; appearance: none; background: var(--ui-bg-secondary); border: 1px solid transparent; border-radius: 8px;
    padding: 7px 10px 7px 31px; font-size: 13px; font-family: inherit; color: var(--ui-text); }
.slls-bpa-ss-search::placeholder { color: var(--ui-text-tertiary); }
.slls-bpa-ss-search:focus { outline: none; border-color: var(--ui-accent); }
.slls-bpa-ss-list { max-height: 240px; overflow-y: auto; }
.slls-bpa-ss-opt { display: block; width: 100%; padding: 7px 10px; border: none; background: transparent; color: var(--ui-text);
    font-family: inherit; font-size: 13px; text-align: left; border-radius: 7px; cursor: pointer;
    overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.slls-bpa-ss-opt:hover, .slls-bpa-ss-opt.active { background: var(--ui-surface-2); }
.slls-bpa-ss-opt.selected { color: var(--ui-accent); font-weight: 500; }
.slls-bpa-ss-empty { padding: 9px 10px; font-size: 12.5px; color: var(--ui-text-tertiary); }

/* ---------------- Rule groups ---------------- */
.slls-bpa-groups { display: flex; flex-direction: column; gap: 8px; margin-top: 12px; }
.slls-bpa-group { border: 1px solid var(--ui-border); border-radius: var(--slls-radius-sm); background: var(--ui-bg-solid); overflow: hidden; }
.slls-bpa-group-head { display: flex; align-items: center; gap: 9px; padding: 9px 12px; }
.slls-bpa-group-toggle { display: flex; align-items: center; gap: 9px; flex: 1; min-width: 0; background: transparent; border: none; padding: 0; cursor: pointer;
    font-family: inherit; text-align: left; color: inherit; }
.slls-bpa-caret { display: inline-flex; color: var(--ui-text-tertiary); transition: transform 140ms ease; flex-shrink: 0; }
.slls-bpa-caret.open { transform: rotate(90deg); }
.slls-bpa-group-name { flex: 1; min-width: 0; font-size: 13.5px; font-weight: 500; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.slls-bpa-badge { flex-shrink: 0; background: var(--ui-bg-secondary); color: var(--ui-text-secondary); border-radius: 999px; padding: 2px 9px; font-size: 11.5px; font-variant-numeric: tabular-nums; }
.slls-bpa-icon { display: inline-flex; align-items: center; justify-content: center; flex-shrink: 0; }
.slls-bpa-info-btn { background: transparent; border: none; padding: 2px; cursor: help; color: var(--ui-text-tertiary); display: inline-flex; border-radius: 4px; transition: color 120ms ease; }
.slls-bpa-info-btn:hover { color: var(--ui-text); }

.slls-bpa-violations { border-top: 1px solid var(--ui-border); max-height: 340px; overflow-y: auto; }
.slls-bpa-violation { display: flex; align-items: center; gap: 10px; padding: 7px 12px 7px 34px; border-bottom: 1px solid var(--ui-border); font-size: 12.5px; }
.slls-bpa-violation:last-child { border-bottom: none; }
.slls-bpa-otype { flex-shrink: 0; background: var(--ui-bg-secondary); color: var(--ui-text-tertiary); border-radius: 5px; padding: 2px 7px; font-size: 11px; }
.slls-bpa-oname { min-width: 0; flex: 1; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; font-weight: 500; }

/* ---------------- Fix preview ---------------- */
.slls-bpa-fix { border-top: 1px solid var(--ui-border); background: var(--ui-surface-2); padding: 12px; }
.slls-bpa-fix-list { display: flex; flex-direction: column; gap: 4px; max-height: 280px; overflow-y: auto; margin-bottom: 10px; }
.slls-bpa-fix-item { flex: 0 0 auto; display: flex; align-items: flex-start; gap: 9px; padding: 6px 8px; border-radius: 6px; font-size: 12.5px; cursor: pointer; }
.slls-bpa-fix-item:hover { background: var(--ui-surface-2); }
.slls-bpa-fix-item input { margin-top: 3px; flex-shrink: 0; }
.slls-bpa-fix-body { min-width: 0; flex: 1; }
.slls-bpa-fix-name { display: block; font-weight: 500; word-break: break-all; }
.slls-bpa-fix-diff { display: block; color: var(--ui-text-tertiary); word-break: break-all; margin-top: 2px; font-size: 11.5px;
    font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace; }
.slls-bpa-fix-before { color: var(--slls-error); text-decoration: line-through; }
.slls-bpa-fix-after { color: var(--slls-success); }
.slls-bpa-fix-actions { display: flex; justify-content: flex-end; gap: 8px; }

/* ---------------- Staged fixes ---------------- */
/* A compact pill directly under the header rather than a full-width bar. */
.slls-bpa-savebar { display: none; align-items: center; gap: 10px; margin-bottom: 14px; padding: 6px 7px 6px 14px;
    width: fit-content; max-width: 100%; border-radius: 999px;
    background: var(--slls-warning-soft); border: 1px solid var(--slls-warning); color: var(--ui-text); }
.slls-bpa-savebar.show { display: inline-flex; }
.slls-bpa-savebar-label { min-width: 0; display: flex; align-items: center; gap: 9px; font-size: 13px; white-space: nowrap; }
.slls-bpa-pending-dot { width: 9px; height: 9px; border-radius: 50%; background: var(--slls-warning); flex-shrink: 0;
    box-shadow: 0 0 0 3px var(--slls-warning-soft); }
.slls-bpa-savebar-review { appearance: none; border: none; background: transparent; color: var(--ui-text); font-family: inherit;
    font-size: 12.5px; font-weight: 500; text-decoration: underline; cursor: pointer; padding: 0; }
.slls-bpa-modal.slls-bpa-staged-modal { max-width: 640px; }
.slls-bpa-staged { border: 1px solid var(--ui-border); border-radius: var(--slls-radius-sm);
    background: var(--ui-bg-solid); max-height: 55vh; overflow-y: auto; }
.slls-bpa-staged-row { display: flex; align-items: center; gap: 10px; padding: 8px 12px; border-bottom: 1px solid var(--ui-border); font-size: 12.5px; }
.slls-bpa-staged-row:last-child { border-bottom: none; }
.slls-bpa-staged-main { flex: 1; min-width: 0; }
.slls-bpa-staged-rule { font-weight: 500; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.slls-bpa-staged-obj { color: var(--ui-text-tertiary); font-size: 11.5px; margin-top: 1px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.slls-bpa-staged-row button { appearance: none; border: none; background: transparent; color: var(--ui-text-tertiary); cursor: pointer;
    display: inline-flex; padding: 3px; border-radius: 6px; flex-shrink: 0; transition: color 120ms ease, background 120ms ease; }
.slls-bpa-staged-row button:hover { color: var(--slls-error); background: var(--slls-error-soft); }
.slls-bpa-group.staged .slls-bpa-group-name { color: var(--ui-text-tertiary); }

/* ---------------- Rule change history ---------------- */
.slls-bpa-history-row { display: flex; align-items: center; gap: 10px; padding: 8px 12px;
    border-bottom: 1px solid var(--ui-border); font-size: 12.5px; }
.slls-bpa-history-row:last-child { border-bottom: none; }
.slls-bpa-history-index { flex-shrink: 0; min-width: 22px; text-align: right;
    color: var(--ui-text-tertiary); font-variant-numeric: tabular-nums; }
.slls-bpa-history-main { flex: 1; min-width: 0; }
.slls-bpa-history-label { font-weight: 500; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.slls-bpa-history-time { color: var(--ui-text-tertiary); font-size: 11.5px; margin-top: 1px;
    font-variant-numeric: tabular-nums; }
.slls-bpa-history-latest { flex-shrink: 0; padding: 2px 9px; border-radius: 7px; font-size: 11.5px;
    font-weight: 500; color: var(--ui-accent); background: var(--ui-accent-soft); }

/* ---------------- Bulk report ---------------- */
.slls-bpa-bulk-list { display: flex; flex-direction: column; gap: 8px; margin-top: 12px; }
.slls-bpa-bulk-row { display: flex; align-items: center; gap: 12px; border: 1px solid var(--ui-border); border-radius: var(--slls-radius-sm);
    background: var(--ui-bg-solid); padding: 11px 14px; cursor: pointer; font-family: inherit; text-align: left; color: inherit;
    transition: background 120ms ease, border-color 120ms ease; }
.slls-bpa-bulk-row:hover { background: var(--ui-surface-2); border-color: var(--ui-border-strong); }
.slls-bpa-bulk-row.active { border-color: var(--ui-accent); box-shadow: 0 0 0 1px var(--ui-accent); }
.slls-bpa-bulk-main { min-width: 0; flex: 1.4; display: flex; flex-direction: column; gap: 2px; }
.slls-bpa-bulk-name { font-size: 13.5px; font-weight: 500; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.slls-bpa-bulk-ws { font-size: 11.5px; color: var(--ui-text-tertiary); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.slls-bpa-bulk-counts { display: flex; align-items: center; gap: 12px; flex-shrink: 0; font-size: 12.5px; font-variant-numeric: tabular-nums; }
.slls-bpa-bulk-counts span { display: inline-flex; align-items: center; gap: 4px; }
.slls-bpa-bar { flex: 1; min-width: 90px; height: 6px; border-radius: 999px; background: var(--ui-bg-secondary); overflow: hidden; display: flex; }
.slls-bpa-bar i { display: block; height: 100%; }
.slls-bpa-bar .e { background: var(--slls-error); }
.slls-bpa-bar .w { background: var(--slls-warning); }
.slls-bpa-bar .i { background: var(--slls-info); }
.slls-bpa-bulk-total { flex-shrink: 0; width: 54px; text-align: right; font-size: 15px; font-weight: 600; font-variant-numeric: tabular-nums; }

/* Inline detail: the violations of the model selected in the comparison report. */
.slls-bpa-detail { display: none; margin-top: 18px; padding-top: 16px; border-top: 1px solid var(--ui-border); }
.slls-bpa-detail.show { display: block; }
.slls-bpa-detail-head { display: flex; align-items: center; justify-content: flex-end; gap: 8px; margin-bottom: 12px; }

/* Progress while an analysis runs. */
.slls-bpa-progress { display: none; margin-top: 14px; margin-bottom: 6px; padding: 12px 14px;
    border: 1px solid var(--ui-border); border-radius: var(--slls-radius-sm); background: var(--ui-bg-tertiary); }
.slls-bpa-progress.show { display: block; }
.slls-bpa-progress-head { display: flex; align-items: center; gap: 10px; margin-bottom: 9px; font-size: 12.5px; }
.slls-bpa-progress-label { flex: 1; min-width: 0; color: var(--ui-text-secondary); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.slls-bpa-progress-count { flex-shrink: 0; font-weight: 600; color: var(--ui-text); font-variant-numeric: tabular-nums; }
.slls-bpa-progress-cancel { flex-shrink: 0; }
.slls-bpa-progress-track { height: 6px; border-radius: 999px; background: var(--ui-bg-secondary); overflow: hidden; }
.slls-bpa-progress-fill { height: 100%; width: 0%; border-radius: 999px; background: var(--ui-accent); transition: width 220ms ease; }
/* Used for a single-model run, where there are no steps to count. */
.slls-bpa-progress-fill.slls-bpa-progress-pending { width: 35%; transition: none; animation: slls-bpa-sweep 1.2s ease-in-out infinite; }
@keyframes slls-bpa-sweep { 0% { margin-left: -35%; } 100% { margin-left: 100%; } }

/* ---------------- Multi-model picker (workspace / model tree) ----------------
   The list scrolls, so every row must opt out of flex shrinking - otherwise the
   cards are squashed to fit the container's max-height and become unreadable. */
.slls-bpa-tree { display: flex; flex-direction: column; gap: 8px; margin-top: 12px; max-height: 460px; overflow-y: auto; padding-right: 2px; }
.slls-bpa-tree-ws { flex: 0 0 auto; border: 1px solid var(--ui-border); border-radius: var(--slls-radius-sm); background: var(--ui-bg-solid); overflow: hidden; }
.slls-bpa-tree-head { display: flex; align-items: center; gap: 10px; width: 100%; min-height: 44px; padding: 11px 14px; background: transparent; border: none;
    color: var(--ui-text); font-family: inherit; font-size: 13.5px; font-weight: 600; line-height: 1.35; text-align: left; cursor: pointer; transition: background 120ms ease; }
.slls-bpa-tree-head:hover { background: var(--ui-surface-2); }
.slls-bpa-tree-caret { display: inline-flex; color: var(--ui-text-tertiary); flex-shrink: 0; transition: transform 140ms ease; }
.slls-bpa-tree-caret.open { transform: rotate(90deg); }
.slls-bpa-tree-name { flex: 1; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.slls-bpa-tree-count { flex-shrink: 0; background: var(--ui-accent-soft); color: var(--ui-accent); border-radius: 999px;
    padding: 1px 9px; font-size: 11.5px; font-weight: 500; font-variant-numeric: tabular-nums; }
.slls-bpa-tree-models { border-top: 1px solid var(--ui-border); }
.slls-bpa-tree-model { display: flex; align-items: center; gap: 11px; min-height: 40px; padding: 8px 14px 8px 36px;
    border-bottom: 1px solid var(--ui-border); font-size: 13px; line-height: 1.35; }
.slls-bpa-tree-model:last-child { border-bottom: none; }
.slls-bpa-tree-model.selected { background: var(--ui-accent-soft); }
.slls-bpa-tree-modelname { flex: 1; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; cursor: pointer; }
.slls-bpa-tree-msg { padding: 11px 14px 11px 36px; font-size: 12.5px; color: var(--ui-text-tertiary); }
.slls-bpa-selcount { font-weight: 600; color: var(--ui-text); }

/* Summary of the models picked for a multi-model scan. */
.slls-bpa-selected { display: none; margin-top: 12px; padding: 11px 13px; border: 1px solid var(--ui-border);
    border-radius: var(--slls-radius-sm); background: var(--ui-bg-tertiary); }
.slls-bpa-selected.show { display: block; }
.slls-bpa-selected-head { display: flex; align-items: center; gap: 10px; margin-bottom: 9px; }
.slls-bpa-selected-title { flex: 1; min-width: 0; font-size: 11px; font-weight: 600; text-transform: uppercase;
    letter-spacing: 0.6px; color: var(--ui-text-tertiary); }
.slls-bpa-selected-clear { appearance: none; border: none; background: transparent; color: var(--ui-accent);
    font-family: inherit; font-size: 12px; font-weight: 500; padding: 2px 6px; border-radius: 6px; cursor: pointer; }
.slls-bpa-selected-clear:hover { background: var(--ui-surface-2); }
.slls-bpa-selected-list { display: flex; flex-wrap: wrap; gap: 7px; }
.slls-bpa-selchip { display: inline-flex; align-items: center; gap: 6px; max-width: 380px; padding: 4px 6px 4px 12px;
    border-radius: 999px; background: var(--ui-accent-soft); color: var(--ui-accent); font-size: 12.5px; line-height: 1.5; }
.slls-bpa-selchip-text { min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.slls-bpa-selchip-model { font-weight: 600; }
.slls-bpa-selchip-sep { opacity: 0.5; margin: 0 5px; }
.slls-bpa-selchip-ws { opacity: 0.85; }
.slls-bpa-selchip button { appearance: none; border: none; background: transparent; color: inherit; cursor: pointer;
    display: inline-flex; padding: 2px; border-radius: 50%; opacity: 0.6; flex-shrink: 0; transition: opacity 120ms ease; }
.slls-bpa-selchip button:hover { opacity: 1; }

/* ---------------- Rules panel (overlay) ----------------
   Fixed to the viewport (not the widget) so the panel is always visible,
   however tall the results list is or how far it is scrolled.
   The z-index sits above the full-screen overlay and the rule-info popover. */
.slls-bpa-overlay { display: none; position: fixed; inset: 0; background: rgba(0,0,0,0.45); z-index: 2147483002;
    align-items: flex-start; justify-content: center; padding: 24px 16px; overflow-y: auto; }
.slls-bpa-overlay.show { display: flex; }
/* A modal opened from another modal (e.g. the rule change history, opened from
   the rule editor) has to sit above it. */
.slls-bpa-overlay-top { z-index: 2147483004; }
/* Auto margins centre the modal but collapse to 0 once it outgrows the
   viewport, so a tall modal stays scrollable from its top edge. */
.slls-bpa-modal { background: var(--ui-bg-solid); color: var(--ui-text); border: 1px solid var(--ui-border); border-radius: var(--slls-radius);
    box-shadow: var(--ui-shadow-lg); width: 100%; max-width: 1040px; padding: 22px 24px; margin: auto; }
.slls-bpa-modal h2 { margin: 0 0 4px 0; font-size: 17px; font-weight: 600; display: flex; align-items: center; gap: 9px; }
.slls-bpa-modal h2 .slls-bpa-icon { color: var(--ui-accent); }
.slls-bpa-modal h2 .slls-bpa-icon svg { width: 18px; height: 18px; }
.slls-bpa-modal-sub { font-size: 12.5px; color: var(--ui-text-secondary); margin-bottom: 14px; }
.slls-bpa-rule-editor-modal { position: relative; }
.slls-bpa-rule-editor-close { position: absolute; top: 16px; right: 18px; }
.slls-bpa-rule-editor-modal > h2,.slls-bpa-rule-editor-modal > .slls-bpa-modal-sub { padding-right: 42px; }
/* The picker modal reuses the select screen's section, which the modal already frames. */
.slls-bpa-picker-modal { position: relative; max-width: 720px; }
.slls-bpa-picker-modal > .slls-bpa-section { border: none; background: transparent; padding: 0; margin-top: 0; }
.slls-bpa-picker-modal > .slls-bpa-section > h3 { padding-right: 42px; }
.slls-bpa-picker-close { position: absolute; top: 16px; right: 18px; }
.slls-bpa-modal-footer { display: flex; justify-content: flex-end; gap: 8px; margin-top: 16px; }
.slls-bpa-rulelist { max-height: 68vh; min-height: 320px; overflow-y: auto; border: 1px solid var(--ui-border); border-radius: var(--slls-radius-sm); }
.slls-bpa-rule-count { font-size: 11.5px; color: var(--ui-text-tertiary); margin-bottom: 7px; }
.slls-bpa-rule-download-needed { color: var(--ui-accent); border-color: var(--ui-accent); background: var(--ui-accent-soft); }
.slls-bpa-rule-download-needed:hover { color: var(--ui-accent); border-color: var(--ui-accent-hover); background: var(--ui-accent-soft); }
.slls-bpa-rule-download-cue { display: none; align-items: center; gap: 8px; margin: 10px 0 12px; padding: 9px 11px;
    border: 1px solid var(--ui-accent); border-radius: var(--slls-radius-sm); background: var(--ui-accent-soft);
    color: var(--ui-accent); font-size: 12.5px; }
.slls-bpa-rule-download-cue.show { display: flex; }
.slls-bpa-rule-status { display: none; margin-bottom: 12px; padding: 8px 10px; border-radius: var(--slls-radius-sm); font-size: 12.5px; }
.slls-bpa-rule-status.show { display: block; animation: slls-bpa-fade 200ms ease; }
.slls-bpa-rule-status.success { color: var(--slls-success); background: var(--slls-success-soft); }
.slls-bpa-rule-status.info { color: var(--ui-accent); background: var(--ui-accent-soft); }
.slls-bpa-rule-status.error { color: var(--slls-error); background: var(--slls-error-soft); }

/* Problems reported by an imported ruleset. */
.slls-bpa-issues { display: none; margin-bottom: 12px; padding: 10px 12px; border-radius: var(--slls-radius-sm); font-size: 12.5px; }
.slls-bpa-issues.show { display: block; }
.slls-bpa-issues.error { background: var(--slls-error-soft); color: var(--slls-error); }
.slls-bpa-issues.warning { background: var(--slls-warning-soft); color: var(--slls-warning); }
.slls-bpa-issues-head { display: flex; align-items: center; gap: 8px; font-weight: 600; }
.slls-bpa-issues-title { flex: 1; min-width: 0; }
.slls-bpa-issues-dismiss { appearance: none; border: none; background: transparent; color: inherit; cursor: pointer;
    display: inline-flex; padding: 2px; border-radius: 6px; opacity: 0.7; flex-shrink: 0; }
.slls-bpa-issues-dismiss:hover { opacity: 1; }
.slls-bpa-issues-list { margin: 8px 0 0 0; padding-left: 20px; max-height: 170px; overflow-y: auto; color: var(--ui-text); }
.slls-bpa-issues-list li { margin-bottom: 3px; line-height: 1.45; }
.slls-bpa-rule { display: flex; align-items: flex-start; gap: 10px; padding: 9px 12px; border-bottom: 1px solid var(--ui-border); }
.slls-bpa-rule:last-child { border-bottom: none; }
.slls-bpa-rule-body { min-width: 0; flex: 1; }
.slls-bpa-rule-delete { flex-shrink: 0; color: var(--ui-text-tertiary); }
.slls-bpa-rule-delete:hover { color: var(--slls-error); border-color: var(--slls-error); background: var(--slls-error-soft); }
.slls-bpa-rule-name { font-size: 13px; font-weight: 500; display: flex; align-items: center; gap: 7px; }
.slls-bpa-rule-meta { font-size: 11.5px; color: var(--ui-text-tertiary); margin-top: 2px; }
.slls-bpa-rule-desc { font-size: 12px; color: var(--ui-text-secondary); margin-top: 4px; line-height: 1.45; }
.slls-bpa-rule-exprtoggle { display: inline-flex; align-items: center; gap: 4px; margin-top: 6px; padding: 2px 6px 2px 2px;
    background: none; border: none; border-radius: 5px; cursor: pointer; font: inherit; font-size: 11.5px;
    color: var(--ui-text-tertiary); transition: color 140ms ease, background 140ms ease; }
.slls-bpa-rule-exprtoggle:hover { color: var(--ui-text); background: var(--ui-bg-secondary); }
.slls-bpa-rule-expr { display: flex; align-items: flex-start; gap: 6px; margin-top: 5px; padding: 5px 8px; border-radius: 6px;
    background: var(--ui-bg-secondary); color: var(--ui-text-secondary); font-size: 11.5px; line-height: 1.5;
    white-space: pre-wrap; word-break: break-word; overflow-x: auto;
    font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace; }
.slls-bpa-rule-expr > .slls-bpa-icon { flex-shrink: 0; margin-top: 2px; }
.slls-bpa-rule-expr > code { flex: 1; min-width: 0; font: inherit; white-space: pre-wrap; word-break: break-word; }
.slls-bpa-rule-fixexpr { color: var(--slls-success); background: var(--slls-success-soft); }
.slls-bpa-syn-kw { color: var(--slls-syn-keyword); }
.slls-bpa-syn-string { color: var(--slls-syn-string); }
.slls-bpa-syn-number { color: var(--slls-syn-number); }
.slls-bpa-syn-comment { color: var(--slls-syn-comment); font-style: italic; }
.slls-bpa-syn-builtin { color: var(--slls-syn-builtin); }
.slls-bpa-syn-fn { color: var(--slls-syn-fn); }
.slls-bpa-syn-type { color: var(--slls-syn-type); }
.slls-bpa-syn-prop { color: var(--slls-syn-prop); }
.slls-bpa-syn-op { color: var(--slls-syn-op); }
.slls-bpa-switch { position: relative; width: 36px; height: 21px; flex-shrink: 0; margin-top: 1px; }
.slls-bpa-switch input { opacity: 0; width: 0; height: 0; position: absolute; }
.slls-bpa-switch i { position: absolute; inset: 0; background: var(--ui-border-strong); border-radius: 999px; cursor: pointer; transition: background 140ms ease; }
.slls-bpa-switch i::after { content: ""; position: absolute; width: 17px; height: 17px; left: 2px; top: 2px; background: #fff; border-radius: 50%;
    transition: transform 140ms ease; box-shadow: 0 1px 2px rgba(0,0,0,0.25); }
.slls-bpa-switch input:checked + i { background: var(--ui-accent); }
.slls-bpa-switch input:checked + i::after { transform: translateX(15px); }

/* ---------------- Rule info popover ---------------- */
.slls-bpa-popover {
    position: fixed; z-index: 2147483001; max-width: 320px;
    background: #ffffff; color: #1d1d1f;
    border: 1px solid rgba(0,0,0,0.10); border-radius: 12px;
    box-shadow: 0 1px 1px rgba(0,0,0,0.04), 0 10px 30px rgba(0,0,0,0.18);
    padding: 12px 14px; font-size: 12.5px; line-height: 1.5;
    opacity: 0; transition: opacity 120ms ease;
    font-family: -apple-system, BlinkMacSystemFont, "SF Pro Text", "Helvetica Neue", Helvetica, Arial, sans-serif;
}
@media (prefers-color-scheme: dark) { .slls-bpa-popover { background: #2c2c2e; color: #f5f5f7; border-color: rgba(255,255,255,0.12); } }
.slls-bpa-popover.dark { background: #2c2c2e; color: #f5f5f7; border-color: rgba(255,255,255,0.12); }
.slls-bpa-popover.show { opacity: 1; }
.slls-bpa-popover b { display: block; margin-bottom: 5px; font-size: 13px; }
.slls-bpa-popover a { color: #0071e3; text-decoration: none; display: inline-flex; align-items: center; gap: 5px; margin-top: 8px; }
.slls-bpa-popover a:hover { text-decoration: underline; }

/* ---------------- Status / empty / misc ---------------- */
.slls-bpa-status { margin-top: 14px; margin-bottom: 6px; padding: 10px 14px; border-radius: var(--slls-radius-sm); font-size: 13.5px; display: none; }
.slls-bpa-status.show { display: block; animation: slls-bpa-fade 200ms ease; }
.slls-bpa-status.success { background: var(--slls-success-soft); color: var(--slls-success); }
.slls-bpa-status.error { background: var(--slls-error-soft); color: var(--slls-error); }
.slls-bpa-status.info { background: var(--ui-accent-soft); color: var(--ui-accent); }
@keyframes slls-bpa-fade { from { opacity: 0; transform: translateY(-4px); } to { opacity: 1; transform: translateY(0); } }
.slls-bpa-empty { padding: 40px 16px; text-align: center; color: var(--ui-text-tertiary); font-size: 13.5px; display: flex; flex-direction: column; align-items: center; gap: 12px; }
.slls-bpa-empty .slls-bpa-empty-icon { color: var(--slls-success); transform: scale(2.2); margin-bottom: 8px; }
/* While a scan runs the content dims, but the widget's own background must stay
   opaque - otherwise the page behind shows through in full-screen mode. The
   view-only controls (theme, full screen) stay clickable throughout. */
.slls-bpa-busy { pointer-events: none; }
.slls-bpa-busy > *:not(.slls-bpa-overlay):not(.slls-bpa-progress) { opacity: 0.55; transition: opacity 120ms ease; }
/* The progress panel keeps its cancel button live while everything else is inert. */
.slls-bpa-busy .slls-bpa-progress { pointer-events: auto; }
.slls-bpa-busy .slls-bpa-view-btn { pointer-events: auto; }
.slls-bpa-screen { display: none; }
.slls-bpa-screen.show { display: block; }
/* Reserve vertical room under the pickers so their dropdowns have somewhere to
   open without pushing past the bottom of the notebook output area. */
.slls-bpa-screen.slls-bpa-screen-select.show { min-height: 420px; }
.slls-bpa-searchwrap { position: relative; display: inline-flex; align-items: center; }
.slls-bpa-searchwrap .slls-bpa-searchicon { position: absolute; left: 12px; color: var(--ui-text-tertiary); display: inline-flex; pointer-events: none; }
.slls-bpa-searchwrap .slls-bpa-searchicon svg { width: 15px; height: 15px; }
.slls-bpa-searchwrap .slls-bpa-input { padding-left: 32px; min-width: 240px; }
"""
)
_WIDGET_CSS += _ui_scoped_header_css(".slls-bpa")
_WIDGET_CSS += """
/* Embedded in a host tool's sidebar (see the "embedded" model key). */
.slls-bpa.slls-bpa-embedded { max-width: none; border: none; border-radius: 0; box-shadow: none;
    padding: 12px; background: transparent; }
.slls-bpa-embedded > .slls-bpa-header, .slls-bpa-embedded .sl-attribution,
.slls-bpa-embedded .slls-bpa-screen-select > .slls-bpa-section { display: none; }
.slls-bpa-rule-editor-lang { margin-left: auto; }
.slls-bpa-embedded .slls-bpa-catgrid { grid-template-columns: repeat(auto-fill, minmax(130px, 1fr)); gap: 6px; }
.slls-bpa-embedded .slls-bpa-cat { padding: 6px 9px; gap: 8px; }
.slls-bpa-embedded .slls-bpa-toolbar { flex-wrap: wrap; }
/* The filter box shrinks (and the severity picker wraps below it) instead of
   overflowing into the severity picker. */
.slls-bpa-embedded .slls-bpa-searchwrap { flex: 1 1 160px; min-width: 0; }
.slls-bpa-embedded .slls-bpa-searchwrap .slls-bpa-input { width: 100%; min-width: 0; }
/* Compact rule panels, so more of them fit in the sidebar. */
.slls-bpa-embedded .slls-bpa-groups { gap: 5px; margin-top: 10px; }
.slls-bpa-embedded .slls-bpa-group-head { padding: 4px 8px 4px 10px; gap: 7px; min-height: 32px; }
.slls-bpa-embedded .slls-bpa-group-toggle { gap: 7px; }
.slls-bpa-embedded .slls-bpa-group-name { font-size: 12.5px; }
.slls-bpa-embedded .slls-bpa-badge { padding: 1px 7px; font-size: 11px; }
.slls-bpa-embedded .slls-bpa-btn-fix { padding: 2px 8px; gap: 5px; font-size: 11.5px; border-radius: 6px; }
.slls-bpa-embedded .slls-bpa-btn-fix svg { width: 12px; height: 12px; }
.slls-bpa-embedded .slls-bpa-violation { padding: 5px 10px 5px 30px; font-size: 12px; }
.slls-bpa-embedded-start { padding: 36px 12px; display: flex; flex-direction: column; align-items: center; gap: 14px;
    text-align: center; color: var(--ui-text-secondary); font-size: 13px; }
.slls-bpa-embedded-start-icon { display: inline-flex; color: var(--ui-text-tertiary); }
.slls-bpa-embedded-start-icon svg { width: 40px; height: 40px; }
.slls-bpa-violation-link { cursor: pointer; }
.slls-bpa-violation-link:hover { background: var(--ui-surface-2); }
.slls-bpa-violation-link:focus-visible { outline: 2px solid var(--ui-accent); outline-offset: -2px; }
.slls-bpa-host-toolbar { display: inline-flex; align-items: center; gap: 2px; }
.slls-bpa-host-toolbar .slls-bpa-btn-icon { width: 28px; height: 28px; border: none; background: transparent;
    color: var(--ui-text-secondary); }
.slls-bpa-host-toolbar .slls-bpa-btn-icon:hover:not(:disabled) { background: var(--ui-surface-2); color: var(--ui-text); }
.slls-bpa-host-toolbar .slls-bpa-btn-icon svg { width: 15px; height: 15px; }
"""
_WIDGET_CSS += _ui_scoped_button_press_css(".slls-bpa")
# The shared press feedback shrinks a button about its centre. On a full-width
# row that pulls the edges (the caret / severity icon) out from under the
# pointer, so the press and release land on different elements and the click
# is lost. These rows keep the darkening but not the shrink.
_WIDGET_CSS += """
.slls-bpa button.slls-bpa-group-toggle:not(:disabled):active,
.slls-bpa button.slls-bpa-tree-head:not(:disabled):active,
.slls-bpa button.slls-bpa-bulk-row:not(:disabled):active { transform: none; }
"""
_WIDGET_CSS += _ui_scoped_attribution_css(".slls-bpa")


_WIDGET_JS = r"""
function render({ model, el }) {
    const root = document.createElement("div");
    root.className = "slls-bpa";

    function applyTheme() {
        root.classList.remove("slls-bpa-dark", "slls-bpa-auto");
        const dm = model.get("dark_mode");
        if (dm === true) root.classList.add("slls-bpa-dark");
        else if (dm === null || dm === undefined) root.classList.add("slls-bpa-auto");
    }
    applyTheme();
    model.on("change:dark_mode", applyTheme);
    el.appendChild(root);

    // Embedded in a host tool (the Semantic Explorer's sidebar): there is no
    // header or model picker; the host's model is analyzed, the analyzer's
    // actions go in the host's toolbar, and staged fixes and clicked violations
    // are handed to the host ("stage_fixes" / "reveal").
    const EMBEDDED = model.get("embedded") === true;
    const hostToolbar = EMBEDDED ? model.get("toolbar") || null : null;
    if (EMBEDDED) root.classList.add("slls-bpa-embedded");

    // Icons injected from sempy_labs._ui_components.ICONS (single source of truth).
    const ICON = {
        shield: `__SLLS_ICON_SHIELD_CHECK__`,
        bpa: `__SLLS_ICON_BEST_PRACTICE_ANALYZER__`,
        globe: `__SLLS_ICON_GLOBE__`,
        sun: `__SLLS_ICON_SUN__`,
        moon: `__SLLS_ICON_MOON__`,
        swap: `__SLLS_ICON_SWAP__`,
        refresh: `__SLLS_ICON_REFRESH__`,
        search: `__SLLS_ICON_SEARCH__`,
        wand: `__SLLS_ICON_WAND__`,
        eye: `__SLLS_ICON_EYE__`,
        eyeOff: `__SLLS_ICON_EYE_OFF__`,
        save: `__SLLS_ICON_SAVE__`,
        undo: `__SLLS_ICON_UNDO__`,
        redo: `__SLLS_ICON_REDO__`,
        history: `__SLLS_ICON_HISTORY__`,
        reset: `__SLLS_ICON_RESET__`,
        upload: `__SLLS_ICON_UPLOAD__`,
        download: `__SLLS_ICON_DOWNLOAD__`,
        trash: `__SLLS_ICON_TRASH__`,
        info: `__SLLS_ICON_INFO__`,
        alert: `__SLLS_ICON_ALERT__`,
        error: `__SLLS_ICON_ERROR_CIRCLE__`,
        checkCircle: `__SLLS_ICON_CHECK_CIRCLE__`,
        external: `__SLLS_ICON_EXTERNAL_LINK__`,
        close: `__SLLS_ICON_CLOSE__`,
        caret: `__SLLS_ICON_CARET_RIGHT__`,
        check: `__SLLS_ICON_CHECK__`,
        play: `__SLLS_ICON_PLAY__`,
        settings: `__SLLS_ICON_SETTINGS__`,
        sliders: `__SLLS_ICON_SLIDERS__`,
        activity: `__SLLS_ICON_ACTIVITY__`,
        code: `__SLLS_ICON_CODE__`,
        pencil: `__SLLS_ICON_PENCIL__`,
        text: `__SLLS_ICON_TEXT_TYPE__`,
        expand: `__SLLS_ICON_EXPAND_ROWS__`,
        collapse: `__SLLS_ICON_COLLAPSE_ROWS__`,
        fullscreen: `__SLLS_ICON_FULLSCREEN__`,
        fullscreen_exit: `__SLLS_ICON_FULLSCREEN_EXIT__`,
    };

    const CATEGORY_ICON = {
        "Performance": ICON.activity,
        "Error Prevention": ICON.shield,
        "DAX Expressions": ICON.code,
        "Maintenance": ICON.settings,
        "Formatting": ICON.pencil,
        "Naming Conventions": ICON.text,
    };
    const SEVERITIES = ["Error", "Warning", "Info"];
    const SEVERITY_ORDER = { Error: 0, Warning: 1, Info: 2 };
    const CATEGORY_ORDER = {
        "Performance": 0,
        "Error Prevention": 1,
        "DAX Expressions": 2,
        "Maintenance": 3,
        "Formatting": 4,
        "Naming Conventions": 5,
    };
    function categoryRank(category) {
        const rank = CATEGORY_ORDER[category];
        return rank === undefined ? 99 : rank;
    }

    function severityIcon(severity) {
        if (severity === "Error") return ICON.error;
        if (severity === "Warning") return ICON.alert;
        return ICON.info;
    }
    function severityClass(severity) {
        if (severity === "Error") return "slls-bpa-sev-error";
        if (severity === "Warning") return "slls-bpa-sev-warning";
        return "slls-bpa-sev-info";
    }
    function severityTitle(severity) {
        if (severity === "Error") return "Error \u2014 a serious issue that should be fixed.";
        if (severity === "Warning") return "Warning \u2014 a best-practice issue worth reviewing.";
        return "Info \u2014 an informational suggestion.";
    }
    function plural(n, word) { return `${n} ${word}${n === 1 ? "" : "s"}`; }

    function iconSpan(svg, cls, title) {
        const span = document.createElement("span");
        span.className = "slls-bpa-icon" + (cls ? ` ${cls}` : "");
        span.innerHTML = svg || "";
        if (title) { span.title = title; span.setAttribute("aria-label", title); }
        return span;
    }

    // ------------------------------------------------------------------
    // Minimal Python syntax highlighter, used to colour the rule
    // expressions shown in the rule editor.
    // ------------------------------------------------------------------
    const PY_KEYWORDS = new Set([
        "False", "None", "True", "and", "as", "assert", "async", "await", "break", "class",
        "continue", "def", "del", "elif", "else", "except", "finally", "for", "from", "global",
        "if", "import", "in", "is", "lambda", "nonlocal", "not", "or", "pass", "raise",
        "return", "try", "while", "with", "yield"]);
    const PY_BUILTINS = new Set([
        "abs", "all", "any", "bool", "dict", "enumerate", "float", "getattr", "int", "isinstance",
        "len", "list", "max", "min", "range", "round", "set", "sorted", "str", "sum", "tuple", "zip"]);
    // Order matters: comments and strings are matched before identifiers so that a
    // string prefix such as the `r` of r"..." is not mistaken for a name.
    const PY_TOKEN_RE = new RegExp([
        "(#[^\\n]*)",
        "([rRbBfFuU]{0,2}(?:'''[\\s\\S]*?'''|\"\"\"[\\s\\S]*?\"\"\"|'(?:\\\\.|[^'\\\\\\n])*'|\"(?:\\\\.|[^\"\\\\\\n])*\"))",
        "(\\b\\d[\\d_]*(?:\\.\\d+)?\\b)",
        "([A-Za-z_][A-Za-z0-9_]*)",
        "([+\\-*/%=<>!&|^~]+)",
    ].join("|"), "g");

    function highlightPython(code) {
        const frag = document.createDocumentFragment();
        const push = (text, cls) => {
            if (!text) return;
            if (!cls) { frag.appendChild(document.createTextNode(text)); return; }
            const span = document.createElement("span");
            span.className = cls;
            span.textContent = text;
            frag.appendChild(span);
        };
        let last = 0;
        let m;
        PY_TOKEN_RE.lastIndex = 0;
        while ((m = PY_TOKEN_RE.exec(code)) !== null) {
            push(code.slice(last, m.index), "");
            last = PY_TOKEN_RE.lastIndex;
            const text = m[0];
            if (m[1]) { push(text, "slls-bpa-syn-comment"); }
            else if (m[2]) { push(text, "slls-bpa-syn-string"); }
            else if (m[3]) { push(text, "slls-bpa-syn-number"); }
            else if (m[4]) {
                const before = code.slice(0, m.index).replace(/\s+$/, "");
                const after = code.slice(last).replace(/^\s+/, "");
                const isCall = after.startsWith("(");
                if (PY_KEYWORDS.has(text)) push(text, "slls-bpa-syn-kw");
                else if (before.endsWith(".")) push(text, isCall ? "slls-bpa-syn-fn" : "slls-bpa-syn-prop");
                else if (PY_BUILTINS.has(text)) push(text, "slls-bpa-syn-builtin");
                else if (isCall) push(text, "slls-bpa-syn-fn");
                else if (/^[A-Z]/.test(text)) push(text, "slls-bpa-syn-type");
                else push(text, "");
            } else {
                push(text, "slls-bpa-syn-op");
            }
        }
        push(code.slice(last), "");
        return frag;
    }

    function codeBlock(code, cls, title, icon) {
        const wrap = document.createElement("div");
        wrap.className = cls;
        if (icon) wrap.appendChild(iconSpan(icon));
        const el = document.createElement("code");
        el.appendChild(highlightPython(code));
        wrap.appendChild(el);
        if (title) wrap.title = title;
        return wrap;
    }
    function makeButton(label, cls, icon) {
        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = `slls-bpa-btn${cls ? " " + cls : ""}`;
        if (icon) btn.appendChild(iconSpan(icon));
        if (label) {
            const span = document.createElement("span");
            span.textContent = label;
            btn.appendChild(span);
        }
        return btn;
    }
    function clear(node) { while (node.firstChild) node.removeChild(node.firstChild); }

    // Multi-select dropdown filter. `options` are `{ value, label, icon, iconClass }`
    // descriptors; an empty selection means "all".
    const openDropdowns = new Set();
    // Translated user interface text for the selected language (see ui_strings).
    function tr(key, fallback) {
        return (model.get("ui_strings") || {})[key] || fallback;
    }

    function createMultiSelect(allLabel, ariaLabel, onChange) {
        const wrap = document.createElement("div");
        wrap.className = "slls-bpa-ms";

        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = "slls-bpa-ms-btn";
        btn.setAttribute("aria-haspopup", "listbox");
        btn.setAttribute("aria-label", ariaLabel);
        const label = document.createElement("span");
        label.className = "slls-bpa-ms-label";
        btn.appendChild(label);
        btn.appendChild(iconSpan(ICON.caret, "slls-bpa-ms-caret"));
        wrap.appendChild(btn);

        const panel = document.createElement("div");
        panel.className = "slls-bpa-ms-panel";
        panel.setAttribute("role", "listbox");
        wrap.appendChild(panel);

        const selected = new Set();
        let options = [];
        let signature = null;

        function close() {
            wrap.classList.remove("open");
            btn.setAttribute("aria-expanded", "false");
        }
        function open() {
            for (const other of openDropdowns) if (other !== close) other();
            wrap.classList.add("open");
            btn.setAttribute("aria-expanded", "true");
        }
        openDropdowns.add(close);

        function renderLabel() {
            if (selected.size === 0) label.textContent = allLabel;
            else if (selected.size === 1) {
                const only = [...selected][0];
                const option = options.find((o) => o.value === only);
                label.textContent = option ? option.label : only;
            } else label.textContent = `${selected.size} selected`;
            btn.classList.toggle("filtered", selected.size > 0);
        }

        function renderPanel() {
            clear(panel);
            if (selected.size > 0) {
                const clearBtn = document.createElement("button");
                clearBtn.type = "button";
                clearBtn.className = "slls-bpa-ms-clear";
                clearBtn.textContent = "Clear selection";
                clearBtn.addEventListener("click", () => {
                    selected.clear();
                    renderLabel();
                    renderPanel();
                    onChange();
                });
                panel.appendChild(clearBtn);
            }
            if (options.length === 0) {
                const empty = document.createElement("div");
                empty.className = "slls-bpa-ms-empty";
                empty.textContent = "No options";
                panel.appendChild(empty);
                return;
            }
            for (const option of options) {
                const row = document.createElement("button");
                row.type = "button";
                row.className = "slls-bpa-ms-opt" + (selected.has(option.value) ? " checked" : "");
                row.setAttribute("role", "option");
                row.setAttribute("aria-selected", String(selected.has(option.value)));
                const box = document.createElement("span");
                box.className = "slls-bpa-ms-check";
                box.innerHTML = ICON.check;
                row.appendChild(box);
                const text = document.createElement("span");
                text.className = "slls-bpa-ms-opt-label";
                if (option.icon) text.appendChild(iconSpan(option.icon, option.iconClass));
                const name = document.createElement("span");
                name.textContent = option.label;
                text.appendChild(name);
                row.appendChild(text);
                if (option.title) row.title = option.title;
                row.addEventListener("click", () => {
                    if (selected.has(option.value)) selected.delete(option.value);
                    else selected.add(option.value);
                    renderLabel();
                    renderPanel();
                    onChange();
                });
                panel.appendChild(row);
            }
        }

        btn.addEventListener("click", (ev) => {
            ev.stopPropagation();
            if (wrap.classList.contains("open")) close();
            else open();
        });
        panel.addEventListener("click", (ev) => ev.stopPropagation());

        renderLabel();
        renderPanel();

        return {
            el: wrap,
            selected,
            close,
            setAllLabel(text) {
                allLabel = text;
                renderLabel();
            },
            setOptions(next) {
                const nextSignature = next.map((o) => `${o.value}\u0001${o.label}`).join("\u0000");
                if (nextSignature === signature) return;
                signature = nextSignature;
                options = next;
                // Drop selections whose option no longer exists.
                const valid = new Set(next.map((o) => o.value));
                for (const value of [...selected]) {
                    if (!valid.has(value)) selected.delete(value);
                }
                renderLabel();
                renderPanel();
            },
            reset() {
                if (selected.size === 0) return;
                selected.clear();
                renderLabel();
                renderPanel();
            },
        };
    }
    document.addEventListener("click", () => {
        for (const close of openDropdowns) close();
    });

    // Searchable single-select. `options` are `{ value, label }` descriptors.
    // Returns a controller exposing the current value plus option management.
    // The option list never grows past this, and shrinks further when the space
    // below the picker is tight.
    const MAX_LIST_HEIGHT = 240;
    const MIN_LIST_HEIGHT = 120;
    function createSearchSelect(placeholder, searchPlaceholder, ariaLabel, emptyLabel, onChange) {
        const wrap = document.createElement("div");
        wrap.className = "slls-bpa-ss";

        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = "slls-bpa-ss-btn";
        btn.setAttribute("aria-haspopup", "listbox");
        btn.setAttribute("aria-label", ariaLabel);
        const valueLabel = document.createElement("span");
        valueLabel.className = "slls-bpa-ss-value";
        btn.appendChild(valueLabel);
        btn.appendChild(iconSpan(ICON.caret, "slls-bpa-ss-caret"));
        wrap.appendChild(btn);

        const panel = document.createElement("div");
        panel.className = "slls-bpa-ss-panel";
        const searchWrap = document.createElement("div");
        searchWrap.className = "slls-bpa-ss-searchwrap";
        searchWrap.appendChild(iconSpan(ICON.search, "slls-bpa-ss-searchicon"));
        const search = document.createElement("input");
        search.className = "slls-bpa-ss-search";
        search.type = "search";
        search.placeholder = searchPlaceholder;
        search.setAttribute("aria-label", searchPlaceholder);
        searchWrap.appendChild(search);
        panel.appendChild(searchWrap);
        const list = document.createElement("div");
        list.className = "slls-bpa-ss-list";
        list.setAttribute("role", "listbox");
        panel.appendChild(list);
        wrap.appendChild(panel);

        let options = [];
        let value = "";
        // Index into `shown` (the currently filtered options) for keyboard navigation.
        let activeIndex = -1;
        let shown = [];

        function close() {
            wrap.classList.remove("open");
            btn.setAttribute("aria-expanded", "false");
            activeIndex = -1;
        }
        function open() {
            for (const other of openDropdowns) if (other !== close) other();
            wrap.classList.add("open");
            btn.setAttribute("aria-expanded", "true");
            search.value = "";
            // Always drops downward; the list is capped to whatever room is left
            // below the picker so it scrolls instead of overflowing the widget.
            const rect = btn.getBoundingClientRect();
            const room = window.innerHeight - rect.bottom - 70;
            list.style.maxHeight =
                `${Math.max(MIN_LIST_HEIGHT, Math.min(MAX_LIST_HEIGHT, room))}px`;
            activeIndex = -1;
            renderList();
            setActive(shown.findIndex((o) => o.value === value));
            search.focus();
        }
        openDropdowns.add(close);

        function selectedOption() {
            return options.find((o) => o.value === value) || null;
        }
        function renderValue() {
            const option = selectedOption();
            const text = option ? option.label : (options.length === 0 ? emptyLabel : placeholder);
            valueLabel.textContent = text;
            valueLabel.classList.toggle("placeholder", !option);
            valueLabel.title = option ? option.label : "";
            btn.disabled = options.length === 0;
        }
        function setActive(index) {
            const rows = list.querySelectorAll(".slls-bpa-ss-opt");
            if (rows.length === 0) { activeIndex = -1; return; }
            activeIndex = Math.max(0, Math.min(index, rows.length - 1));
            rows.forEach((row, i) => row.classList.toggle("active", i === activeIndex));
            rows[activeIndex].scrollIntoView({ block: "nearest" });
        }
        function commit(option) {
            const changed = value !== option.value;
            value = option.value;
            renderValue();
            close();
            btn.focus();
            if (changed) onChange(option);
        }
        function renderList() {
            clear(list);
            const term = search.value.trim().toLowerCase();
            shown = term
                ? options.filter((o) => o.label.toLowerCase().includes(term))
                : options;
            if (shown.length === 0) {
                const empty = document.createElement("div");
                empty.className = "slls-bpa-ss-empty";
                empty.textContent = options.length === 0 ? "No items" : "No matches";
                list.appendChild(empty);
                activeIndex = -1;
                return;
            }
            for (const option of shown) {
                const row = document.createElement("button");
                row.type = "button";
                row.tabIndex = -1;
                row.className = "slls-bpa-ss-opt" + (option.value === value ? " selected" : "");
                row.setAttribute("role", "option");
                row.setAttribute("aria-selected", String(option.value === value));
                row.textContent = option.label;
                row.title = option.label;
                row.addEventListener("click", () => commit(option));
                list.appendChild(row);
            }
            if (activeIndex >= 0) setActive(activeIndex);
        }

        btn.addEventListener("click", (ev) => {
            ev.stopPropagation();
            if (wrap.classList.contains("open")) close();
            else open();
        });
        btn.addEventListener("keydown", (ev) => {
            if (ev.key === "ArrowDown" || ev.key === "ArrowUp") {
                ev.preventDefault();
                if (!wrap.classList.contains("open")) open();
            }
        });
        panel.addEventListener("click", (ev) => ev.stopPropagation());
        search.addEventListener("input", () => { activeIndex = -1; renderList(); setActive(0); });
        search.addEventListener("keydown", (ev) => {
            if (ev.key === "ArrowDown") {
                ev.preventDefault();
                setActive(activeIndex + 1);
            } else if (ev.key === "ArrowUp") {
                ev.preventDefault();
                setActive(activeIndex <= 0 ? 0 : activeIndex - 1);
            } else if (ev.key === "Home") {
                ev.preventDefault();
                setActive(0);
            } else if (ev.key === "End") {
                ev.preventDefault();
                setActive(shown.length - 1);
            } else if (ev.key === "Enter") {
                ev.preventDefault();
                if (activeIndex >= 0 && shown[activeIndex]) commit(shown[activeIndex]);
            } else if (ev.key === "Escape") {
                ev.stopPropagation();
                ev.preventDefault();
                close();
                btn.focus();
            } else if (ev.key === "Tab") {
                // Collapse first so Tab continues on to the next picker / button
                // rather than stepping through the option list.
                ev.preventDefault();
                close();
                btn.focus();
            }
        });

        renderValue();

        return {
            el: wrap,
            get value() { return value; },
            get label() { const o = selectedOption(); return o ? o.label : ""; },
            setOptions(next, nextValue) {
                options = next;
                if (nextValue !== undefined) value = nextValue;
                if (!options.some((o) => o.value === value)) value = "";
                renderValue();
                renderList();
            },
            setEmptyLabel(text) {
                emptyLabel = text;
                renderValue();
                renderList();
            },
        };
    }

    function runAction(action, extra) {
        model.set("pending_action", Object.assign({ action }, extra || {}));
        model.set("run", (model.get("run") || 0) + 1);
        model.save_changes();
    }

    // ------------------------------------------------------------------
    // Header
    // ------------------------------------------------------------------
    const header = document.createElement("div");
    header.className = "slls-bpa-header";
    root.appendChild(header);

    header.appendChild(iconSpan(ICON.bpa, "slls-bpa-title-icon"));

    const titleWrap = document.createElement("div");
    titleWrap.className = "slls-bpa-titlewrap";
    header.appendChild(titleWrap);

    const title = document.createElement("div");
    title.className = "slls-bpa-title";
    const titleText = document.createElement("span");
    titleText.textContent = "Best Practice Analyzer";
    title.appendChild(titleText);
    titleWrap.appendChild(title);

    const subtitle = document.createElement("div");
    subtitle.className = "slls-bpa-subtitle";
    titleWrap.appendChild(subtitle);

    const changeModelBtn = makeButton("", "sl-change-btn", ICON.swap);
    changeModelBtn.title = "Change semantic model / workspace";
    changeModelBtn.setAttribute("aria-label", "Change semantic model / workspace");
    changeModelBtn.style.display = "none";
    changeModelBtn.addEventListener("click", () => {
        // Staged fixes belong to the model they were staged against, so warn
        // before switching (which throws them away).
        if (stagedFixes.size > 0) openDiscardConfirm();
        else openSelectPicker();
    });
    header.appendChild(changeModelBtn);

    // Pushes the remaining header actions to the right edge.
    const headSpacer = document.createElement("div");
    headSpacer.className = "slls-bpa-head-spacer";
    header.appendChild(headSpacer);

    // Optional language of the rule names, categories and descriptions.
    const langWrap = document.createElement("div");
    langWrap.className = "slls-bpa-lang";
    langWrap.title = "Language of the rule names, categories and descriptions";
    langWrap.appendChild(iconSpan(ICON.globe, "slls-bpa-lang-icon"));
    const langSelect = createSearchSelect(
        "English", "Search languages", "Rule language", "English",
        (option) => runAction("set_language", { language: option.value }),
    );
    langWrap.appendChild(langSelect.el);
    header.appendChild(langWrap);
    function renderLanguage() {
        langSelect.setOptions(model.get("languages") || [], model.get("language") || "");
    }
    renderLanguage();
    model.on("change:languages", renderLanguage);
    // A switch the backend rejected leaves the picker on the language in effect.
    model.on("change:busy", () => { if (!model.get("busy")) renderLanguage(); });

    const mainRuleCount = document.createElement("span");
    mainRuleCount.className = "slls-bpa-main-rule-count";
    mainRuleCount.setAttribute("role", "status");
    mainRuleCount.setAttribute("aria-live", "polite");
    mainRuleCount.textContent = "Rules loading\u2026";
    header.appendChild(mainRuleCount);

    const rulesBtn = makeButton("", "slls-bpa-btn-icon", ICON.sliders);
    rulesBtn.title = "Edit rules";
    rulesBtn.setAttribute("aria-label", "Edit rules");
    rulesBtn.addEventListener("click", () => openRulesPanel());
    header.appendChild(rulesBtn);

    const rerunBtn = makeButton("", "slls-bpa-btn-icon", ICON.refresh);
    rerunBtn.title = "Re-run the analysis";
    rerunBtn.setAttribute("aria-label", "Re-run the analysis");
    rerunBtn.style.display = "none";
    rerunBtn.addEventListener("click", () => rerun());
    header.appendChild(rerunBtn);

    const themeBtn = makeButton("", "sl-theme-btn slls-bpa-view-btn", "");
    function renderThemeBtn() {
        const isDark = model.get("dark_mode") === true;
        themeBtn.innerHTML = isDark ? ICON.sun : ICON.moon;
        themeBtn.title = isDark ? "Switch to light mode" : "Switch to dark mode";
        themeBtn.setAttribute("aria-label", themeBtn.title);
    }
    themeBtn.addEventListener("click", () => {
        model.set("dark_mode", !(model.get("dark_mode") === true));
        model.save_changes();
    });
    model.on("change:dark_mode", renderThemeBtn);
    renderThemeBtn();
    // The text-size, info, theme and full-screen buttons are pinned to the
    // top-right corner, so they stay there however narrow the analyzer is and the
    // rest wraps. The header's right padding reserves their width.
    const headPin = document.createElement("div");
    headPin.className = "slls-bpa-head-pin";
    header.appendChild(headPin);
    headPin.appendChild(themeBtn);

    // ------------------------------------------------------------------
    // Fullscreen
    // Notebook hosts (VS Code, Jupyter, Fabric) frequently sandbox the widget
    // output, so the native Fullscreen API silently rejects. A CSS overlay that
    // covers the viewport is therefore the reliable primary mechanism, with
    // native fullscreen attempted as a best-effort enhancement.
    // ------------------------------------------------------------------
    let fsMode = false;
    const fullscreenBtn = makeButton("", "sl-theme-btn slls-bpa-view-btn", "");
    function renderFullscreenBtn() {
        fullscreenBtn.innerHTML = fsMode ? ICON.fullscreen_exit : ICON.fullscreen;
        fullscreenBtn.title = fsMode ? "Exit full screen" : "Full screen";
        fullscreenBtn.setAttribute("aria-label", fullscreenBtn.title);
    }
    function nativeExitFullscreen() {
        const ex = document.exitFullscreen || document.webkitExitFullscreen;
        if (ex && (document.fullscreenElement || document.webkitFullscreenElement)) {
            const p = ex.call(document);
            if (p && p.catch) p.catch(() => {});
        }
    }
    function setFullscreen(on) {
        fsMode = on;
        root.classList.toggle("slls-bpa-fs", on);
        try {
            if (on) {
                const req = root.requestFullscreen || root.webkitRequestFullscreen;
                if (req) { const p = req.call(root); if (p && p.catch) p.catch(() => {}); }
            } else {
                nativeExitFullscreen();
            }
        } catch (e) { /* native fullscreen unavailable; the CSS overlay covers it */ }
        renderFullscreenBtn();
    }
    fullscreenBtn.addEventListener("click", () => setFullscreen(!fsMode));
    document.addEventListener("fullscreenchange", onFullscreenChange);
    document.addEventListener("webkitfullscreenchange", onFullscreenChange);
    document.addEventListener("keydown", onEscapeKey);
    function onFullscreenChange() {
        // Fires only when the native fullscreen state changes; if the user left
        // it (Esc / F11), drop the CSS overlay too.
        const nativeOn = !!(document.fullscreenElement || document.webkitFullscreenElement);
        if (!nativeOn && fsMode) {
            fsMode = false;
            root.classList.remove("slls-bpa-fs");
            renderFullscreenBtn();
        }
    }
    function onEscapeKey(e) {
        if (e.key !== "Escape") return;
        // Close whichever modal is open first, then leave full screen.
        if (historyOverlay.classList.contains("show")) closeHistory();
        else if (stagedOverlay.classList.contains("show")) closeStaged();
        else if (discardOverlay.classList.contains("show")) closeDiscardConfirm();
        else if (selectOverlay.classList.contains("show")) closeSelectPicker();
        else if (overlay.classList.contains("show")) overlay.classList.remove("show");
        else if (fsMode) setFullscreen(false);
    }
    renderFullscreenBtn();
    headPin.insertBefore(sllsToolInfoButton(root, SLLS_TOOL_INFO), headPin.firstChild);
    headPin.insertBefore(sllsFontSizeButton(root), headPin.firstChild);
    headPin.appendChild(fullscreenBtn);

    if (EMBEDDED) {
        // The violations get the room: the rule language is chosen in the rule
        // editor (see openRulesPanel), which also shows the rule counts.
        langWrap.remove();
        mainRuleCount.remove();
        if (hostToolbar) {
            hostToolbar.classList.add("slls-bpa-host-toolbar");
            hostToolbar.append(rulesBtn, rerunBtn);
        }
    }

    // Sits directly under the header and holds the staged-fixes pill.
    const topSlot = document.createElement("div");
    root.appendChild(topSlot);

    // ------------------------------------------------------------------
    // Status banner
    // ------------------------------------------------------------------
    const status = document.createElement("div");
    status.className = "slls-bpa-status";
    root.appendChild(status);
    let statusTimer = null;
    let activeRuleStatus = null;
    let ruleStatusTimer = null;
    function setStatus(message, kind) {
        if (statusTimer) { window.clearTimeout(statusTimer); statusTimer = null; }
        if (!message) { status.classList.remove("show"); return; }
        status.className = `slls-bpa-status show ${kind || "info"}`;
        status.textContent = message;
        // Confirmations are transient; errors stay until the next action.
        if (kind !== "error") {
            statusTimer = window.setTimeout(() => {
                status.classList.remove("show");
                statusTimer = null;
            }, 6000);
        }
    }
    model.on("change:status", () => {
        const s = model.get("status") || {};
        if (activeRuleStatus && overlay.classList.contains("show")) {
            setStatus("", "");
            if (ruleStatusTimer) window.clearTimeout(ruleStatusTimer);
            activeRuleStatus.className = `slls-bpa-rule-status show ${s.kind || "info"}`;
            activeRuleStatus.textContent = s.message || "";
            ruleStatusTimer = window.setTimeout(() => {
                activeRuleStatus.classList.remove("show");
                ruleStatusTimer = null;
            }, 3500);
        } else {
            setStatus(s.message || "", s.kind);
        }
    });
    // ------------------------------------------------------------------
    // Analyses
    // An analysis runs in the notebook as a series of short steps. Each progress
    // report is answered with the next step, or with a cancel, so the notebook
    // receives the user's Cancel between two steps. The frontend therefore always
    // knows whether an analysis is running, and never waits on the notebook
    // forever: when it stops responding (e.g. its session ended) the analysis
    // can be abandoned.
    // ------------------------------------------------------------------
    const SCAN_RESEND_MS = 15000;   // silence before the last message is resent
    const SCAN_STALL_MS = 45000;    // silence before the user is told
    const SCAN_CANCEL_MS = 6000;    // silence after Cancel before giving up waiting
    const SCAN_SESSION_MS = 4000;   // silence after the connection dropped
    let scan = null;
    let scanTimer = null;
    let scanCounter = 0;
    // Analyses given up on, whose late progress reports are answered with a cancel.
    const abandonedScans = new Set();
    // Set when an analysis was given up on while the notebook was still busy, so
    // the analyzer is usable again before the notebook catches up.
    let busyReleased = false;

    function isBusy() {
        return scan !== null || (model.get("busy") === true && !busyReleased);
    }
    function renderBusy() {
        root.classList.toggle("slls-bpa-busy", isBusy());
        // Outside the analyzer (in the host's toolbar), so disabled explicitly.
        if (hostToolbar) rulesBtn.disabled = rerunBtn.disabled = isBusy();
    }
    model.on("change:busy", () => {
        if (model.get("busy") !== true) busyReleased = false;
        renderBusy();
    });

    function sendScanMessage(action, extra) {
        scan.lastMessage = [action, extra];
        scan.activeAt = Date.now();
        runAction(action, extra);
    }

    function startScan(action, extra, label) {
        if (scan) abandonScan();
        scanCounter += 1;
        const job = `${Date.now().toString(36)}-${scanCounter}-${Math.random().toString(36).slice(2, 8)}`;
        scan = {
            job,
            label: label || "",
            progress: null,
            seq: null,
            activeAt: 0,
            resentAt: 0,
            cancelling: false,
            cancelAt: 0,
            stalled: false,
            disconnectedAt: 0,
        };
        busyReleased = false;
        sendScanMessage(action, Object.assign({ job }, extra));
        if (scanTimer === null) scanTimer = window.setInterval(checkScan, 1000);
        renderBusy();
        renderProgress();
    }

    function endScan() {
        scan = null;
        if (scanTimer !== null) { window.clearInterval(scanTimer); scanTimer = null; }
        renderBusy();
        renderProgress();
    }

    function abandonScan() {
        if (!scan) return;
        abandonedScans.add(scan.job);
        if (model.get("busy") === true) busyReleased = true;
        endScan();
    }

    function cancelScan() {
        if (!scan || scan.cancelling) return;
        scan.cancelling = true;
        scan.cancelAt = Date.now();
        // Sent right away: the notebook handles it as soon as the step in
        // progress is done, and keeps whatever the analysis found so far.
        sendScanMessage("scan_cancel", { job: scan.job });
        renderProgress();
    }

    function onScanProgress() {
        const p = model.get("progress") || {};
        if (!p.job) return;
        if (scan && p.job === scan.job) {
            scan.stalled = false;
            scan.activeAt = Date.now();
            if (p.ended) { endScan(); return; }
            if (p.seq !== scan.seq) {
                scan.seq = p.seq;
                scan.progress = p;
                if (!scan.cancelling) sendScanMessage("scan_step", { job: scan.job, seq: p.seq });
            }
            renderProgress();
        } else if (abandonedScans.has(p.job)) {
            if (p.ended) abandonedScans.delete(p.job);
            else runAction("scan_cancel", { job: p.job });
        }
    }
    model.on("change:progress", onScanProgress);

    // The notebook's kernel, when the host exposes it (JupyterLab, VS Code).
    function kernelGone() {
        try {
            const manager = model.widget_manager;
            const kernel = manager && manager.kernel;
            if (!kernel) return false;
            if (kernel.isDisposed) return true;
            return ["dead", "restarting", "autorestarting"].indexOf(kernel.status) >= 0;
        } catch (e) {
            return false;
        }
    }
    model.on("comm_live_update", () => {
        if (scan) scan.disconnectedAt = Date.now();
    });

    function checkScan() {
        if (!scan) return;
        const now = Date.now();
        const silent = now - scan.activeAt;
        const sessionLost = kernelGone()
            || (scan.disconnectedAt && scan.activeAt <= scan.disconnectedAt
                && now - scan.disconnectedAt > SCAN_SESSION_MS);
        if (sessionLost) {
            abandonScan();
            setStatus(
                "The notebook session ended, so the analysis stopped. Run the cell again to restart the analyzer.",
                "error",
            );
            return;
        }
        if (scan.cancelling) {
            if (now - scan.cancelAt > SCAN_CANCEL_MS && silent > SCAN_CANCEL_MS) {
                abandonScan();
                setStatus(
                    "Analysis cancelled. The notebook is not responding; if its session has ended, run the cell again.",
                    "info",
                );
            }
            return;
        }
        if (silent > SCAN_RESEND_MS && now - scan.resentAt > SCAN_RESEND_MS) {
            // The reply may have been lost: the message is resent. The notebook
            // ignores it if it already handled it, and reports its progress again.
            scan.resentAt = now;
            runAction(scan.lastMessage[0], scan.lastMessage[1]);
        }
        const stalled = silent > SCAN_STALL_MS;
        if (stalled !== scan.stalled) {
            scan.stalled = stalled;
            renderProgress();
        }
    }

    // ------------------------------------------------------------------
    // Scan progress
    // ------------------------------------------------------------------
    const progress = document.createElement("div");
    progress.className = "slls-bpa-progress";
    const progressHead = document.createElement("div");
    progressHead.className = "slls-bpa-progress-head";
    const progressLabel = document.createElement("span");
    progressLabel.className = "slls-bpa-progress-label";
    const progressCount = document.createElement("span");
    progressCount.className = "slls-bpa-progress-count";
    progressHead.appendChild(progressLabel);
    progressHead.appendChild(progressCount);
    const cancelRunBtn = makeButton("Cancel", "slls-bpa-btn-sm slls-bpa-progress-cancel", ICON.close);
    cancelRunBtn.title = "Stop the analysis";
    cancelRunBtn.addEventListener("click", () => {
        if (!scan) return;
        // Waiting on a notebook which stopped responding is pointless.
        if (scan.stalled) {
            abandonScan();
            setStatus("Analysis cancelled.", "info");
            return;
        }
        cancelScan();
    });
    progressHead.appendChild(cancelRunBtn);
    progress.appendChild(progressHead);
    const progressTrack = document.createElement("div");
    progressTrack.className = "slls-bpa-progress-track";
    const progressFill = document.createElement("div");
    progressFill.className = "slls-bpa-progress-fill";
    progressFill.setAttribute("role", "progressbar");
    progressFill.setAttribute("aria-valuemin", "0");
    progressFill.setAttribute("aria-valuemax", "100");
    progressTrack.appendChild(progressFill);
    progress.appendChild(progressTrack);
    root.appendChild(progress);

    function renderProgress() {
        if (!scan) {
            progress.classList.remove("show");
            return;
        }
        progress.classList.add("show");
        cancelRunBtn.disabled = scan.cancelling;
        cancelRunBtn.lastChild.textContent = scan.cancelling ? "Cancelling\u2026" : "Cancel";

        const p = scan.progress || {};
        const name = p.current || scan.label;
        const models = Number(p.model_total) || 0;
        const index = Math.min(Number(p.model_index) || 0, models);
        const rules = Number(p.rule_total) || 0;
        const ruleShare = rules ? Math.min(Number(p.rule_done) || 0, rules) / rules : 0;
        const bulk = p.bulk === true || models > 1;

        if (scan.cancelling) {
            progressLabel.textContent = "Cancelling the analysis\u2026";
        } else if (scan.stalled) {
            progressLabel.textContent = "Waiting for the notebook to respond\u2026";
        } else if (p.phase === "scanning") {
            progressLabel.textContent = name ? `Analyzing ${name}\u2026` : "Analyzing\u2026";
        } else {
            progressLabel.textContent = name ? `Connecting to ${name}\u2026` : "Starting the analysis\u2026";
        }

        let share = null;
        if (bulk && models) {
            share = (index + ruleShare) / models;
            progressCount.textContent = `${Math.min(index + 1, models)} of ${models}`;
        } else if (p.phase === "scanning" && rules) {
            share = ruleShare;
            progressCount.textContent = `${Math.round(share * 100)}%`;
        } else {
            progressCount.textContent = "";
        }

        if (share === null) {
            // Nothing to measure yet (connecting to the model): the bar sweeps.
            progressFill.classList.add("slls-bpa-progress-pending");
            progressFill.style.width = "";
            progressFill.removeAttribute("aria-valuenow");
            return;
        }
        progressFill.classList.remove("slls-bpa-progress-pending");
        const pct = Math.round(share * 100);
        progressFill.style.width = `${pct}%`;
        progressFill.setAttribute("aria-valuenow", String(pct));
    }

    // ==================================================================
    // SELECT SCREEN
    // ==================================================================
    const selectScreen = document.createElement("div");
    selectScreen.className = "slls-bpa-screen slls-bpa-screen-select";
    root.appendChild(selectScreen);

    const selectSection = document.createElement("div");
    selectSection.className = "slls-bpa-section";
    selectScreen.appendChild(selectSection);

    if (EMBEDDED) {
        const start = document.createElement("div");
        start.className = "slls-bpa-embedded-start";
        start.appendChild(iconSpan(ICON.bpa, "slls-bpa-embedded-start-icon"));
        const text = document.createElement("div");
        text.textContent = "Run the Best Practice Analyzer on this model.";
        start.appendChild(text);
        const runEmbeddedBtn = makeButton("Run analysis", "slls-bpa-btn-primary", ICON.play);
        runEmbeddedBtn.addEventListener("click", () => rerun());
        start.appendChild(runEmbeddedBtn);
        selectScreen.appendChild(start);
    }

    const selectHeading = document.createElement("h3");
    selectHeading.textContent = "Analyze a semantic model";
    selectSection.appendChild(selectHeading);

    const modeRow = document.createElement("div");
    modeRow.className = "slls-bpa-toolbar";
    modeRow.style.marginBottom = "14px";
    selectSection.appendChild(modeRow);

    const modeToggle = document.createElement("div");
    modeToggle.className = "slls-bpa-segmented";
    const singleModeBtn = document.createElement("button");
    singleModeBtn.type = "button";
    singleModeBtn.textContent = "Single model";
    const bulkModeBtn = document.createElement("button");
    bulkModeBtn.type = "button";
    bulkModeBtn.textContent = "Multiple models";
    modeToggle.appendChild(singleModeBtn);
    modeToggle.appendChild(bulkModeBtn);
    modeRow.appendChild(modeToggle);

    // Refetches the workspaces, the models of the selected workspace and any
    // workspace already expanded in the multi-model picker.
    const reloadBtn = makeButton("", "sl-reload-btn", ICON.refresh);
    reloadBtn.title = "Reload workspaces and semantic models";
    reloadBtn.setAttribute("aria-label", reloadBtn.title);
    reloadBtn.addEventListener("click", () => {
        runAction("reload_lists", { workspace_id: model.get("workspace_id") || "" });
    });
    modeRow.appendChild(reloadBtn);

    let bulkMode = false;
    // key `${workspaceId}\u0000${datasetId}` -> target descriptor
    const bulkSelection = new Map();
    // Workspace ids whose model list has been expanded (and therefore loaded).
    const bulkExpanded = new Set();

    const pickerBar = document.createElement("div");
    pickerBar.className = "slls-bpa-toolbar";
    pickerBar.style.alignItems = "flex-end";
    selectSection.appendChild(pickerBar);

    function pickerField(labelText, control, minWidth) {
        const field = document.createElement("div");
        field.className = "slls-bpa-field";
        field.style.minWidth = minWidth;
        const label = document.createElement("span");
        label.className = "slls-bpa-field-label";
        label.textContent = labelText;
        field.appendChild(label);
        field.appendChild(control);
        return field;
    }

    const wsSelect = createSearchSelect(
        "Select a workspace\u2026", "Filter workspaces\u2026", "Workspace",
        "Loading workspaces\u2026",
        (option) => {
            model.set("workspace_id", option.value);
            model.set("dataset_id", "");
            model.save_changes();
            dsSelect.setOptions([], "");
            dsSelect.setEmptyLabel("Loading semantic models\u2026");
            runAction("list_datasets", { workspace_id: option.value });
        });
    pickerBar.appendChild(pickerField("Workspace", wsSelect.el, "240px"));

    const dsSelect = createSearchSelect(
        "Select a semantic model\u2026", "Filter models\u2026", "Semantic model",
        "Select a workspace first\u2026",
        (option) => {
            model.set("dataset_id", option.value);
            model.save_changes();
            updateSelectState();
        });
    pickerBar.appendChild(pickerField("Semantic model", dsSelect.el, "260px"));

    const runBtn = makeButton("Run analysis", "slls-bpa-btn-primary", ICON.play);
    pickerBar.appendChild(runBtn);

    // ---- Multi-model picker: expandable workspaces with their models ----
    const bulkPane = document.createElement("div");
    bulkPane.style.display = "none";
    selectSection.appendChild(bulkPane);

    const bulkBar = document.createElement("div");
    bulkBar.className = "slls-bpa-toolbar";
    bulkPane.appendChild(bulkBar);

    const bulkSearchWrap = document.createElement("div");
    bulkSearchWrap.className = "slls-bpa-searchwrap";
    bulkSearchWrap.style.flex = "1";
    bulkSearchWrap.appendChild(iconSpan(ICON.search, "slls-bpa-searchicon"));
    const bulkSearch = document.createElement("input");
    bulkSearch.className = "slls-bpa-input";
    bulkSearch.type = "search";
    bulkSearch.style.width = "100%";
    bulkSearch.placeholder = "Search workspaces and models\u2026";
    bulkSearch.setAttribute("aria-label", "Search workspaces and models");
    bulkSearchWrap.appendChild(bulkSearch);
    bulkBar.appendChild(bulkSearchWrap);

    const bulkRunBtn = makeButton("Run analysis", "slls-bpa-btn-primary", ICON.play);
    bulkBar.appendChild(bulkRunBtn);

    // Summary of everything picked so far, so the chosen models (and the
    // workspace each one lives in) stay visible while browsing other workspaces.
    const bulkSelected = document.createElement("div");
    bulkSelected.className = "slls-bpa-selected";
    bulkPane.appendChild(bulkSelected);

    const bulkSelectedHead = document.createElement("div");
    bulkSelectedHead.className = "slls-bpa-selected-head";
    const bulkSelectedTitle = document.createElement("span");
    bulkSelectedTitle.className = "slls-bpa-selected-title";
    bulkSelectedHead.appendChild(bulkSelectedTitle);
    const bulkClearBtn = document.createElement("button");
    bulkClearBtn.type = "button";
    bulkClearBtn.className = "slls-bpa-selected-clear";
    bulkClearBtn.textContent = "Clear all";
    bulkSelectedHead.appendChild(bulkClearBtn);
    bulkSelected.appendChild(bulkSelectedHead);

    const bulkSelectedList = document.createElement("div");
    bulkSelectedList.className = "slls-bpa-selected-list";
    bulkSelected.appendChild(bulkSelectedList);

    const bulkTree = document.createElement("div");
    bulkTree.className = "slls-bpa-tree";
    bulkPane.appendChild(bulkTree);

    const selectHint = document.createElement("div");
    selectHint.className = "slls-bpa-hint";
    selectSection.appendChild(selectHint);

    function renderWorkspaces() {
        const items = model.get("workspaces") || [];
        if (items.length > 0) wsSelect.setEmptyLabel("No workspaces");
        wsSelect.setOptions(
            items.map((ws) => ({ value: ws.id, label: ws.name })),
            model.get("workspace_id") || "",
        );
        renderBulkTree();
    }
    function renderDatasets() {
        const items = model.get("datasets") || [];
        dsSelect.setEmptyLabel(model.get("workspace_id")
            ? "No semantic models in workspace"
            : "Select a workspace first\u2026");
        dsSelect.setOptions(
            items.map((ds) => ({ value: ds.id, label: ds.name })),
            model.get("dataset_id") || "",
        );
        updateSelectState();
    }

    function bulkKey(workspaceId, datasetId) {
        return `${workspaceId}\u0000${datasetId}`;
    }

    function toggleBulkModel(workspace, dataset) {
        const key = bulkKey(workspace.id, dataset.id);
        if (bulkSelection.has(key)) {
            bulkSelection.delete(key);
        } else {
            if (bulkSelection.size >= MAX_BULK) return;
            bulkSelection.set(key, {
                workspace_id: workspace.id,
                workspace_name: workspace.name,
                dataset_id: dataset.id,
                dataset_name: dataset.name,
            });
        }
        renderBulkTree();
        updateSelectState();
    }

    function renderBulkTree() {
        clear(bulkTree);
        const term = bulkSearch.value.trim().toLowerCase();
        const workspaces = model.get("workspaces") || [];
        const loaded = model.get("workspace_datasets") || {};
        const maxReached = bulkSelection.size >= MAX_BULK;

        const shown = workspaces.filter((ws) => {
            if (!term) return true;
            if (ws.name.toLowerCase().includes(term)) return true;
            const models = loaded[ws.id];
            return Array.isArray(models)
                && models.some((ds) => ds.name.toLowerCase().includes(term));
        });

        if (shown.length === 0) {
            const empty = document.createElement("div");
            empty.className = "slls-bpa-tree-msg";
            empty.style.paddingLeft = "14px";
            empty.textContent = workspaces.length === 0
                ? "No workspaces available."
                : "No workspaces or models match the search.";
            bulkTree.appendChild(empty);
            return;
        }

        for (const ws of shown) {
            const box = document.createElement("div");
            box.className = "slls-bpa-tree-ws";

            const isOpen = bulkExpanded.has(ws.id);
            const head = document.createElement("button");
            head.type = "button";
            head.className = "slls-bpa-tree-head";
            head.setAttribute("aria-expanded", String(isOpen));
            head.appendChild(iconSpan(ICON.caret, `slls-bpa-tree-caret${isOpen ? " open" : ""}`));
            const name = document.createElement("span");
            name.className = "slls-bpa-tree-name";
            name.textContent = ws.name;
            name.title = ws.name;
            head.appendChild(name);
            const selectedHere = [...bulkSelection.keys()]
                .filter((k) => k.startsWith(`${ws.id}\u0000`)).length;
            if (selectedHere > 0) {
                const count = document.createElement("span");
                count.className = "slls-bpa-tree-count";
                count.textContent = `${selectedHere} selected`;
                head.appendChild(count);
            }
            head.addEventListener("click", () => {
                if (bulkExpanded.has(ws.id)) {
                    bulkExpanded.delete(ws.id);
                } else {
                    bulkExpanded.add(ws.id);
                    // Models are only listed the first time a workspace is expanded.
                    if (!Array.isArray((model.get("workspace_datasets") || {})[ws.id])) {
                        runAction("load_workspace_datasets", { workspace_id: ws.id });
                    }
                }
                renderBulkTree();
            });
            box.appendChild(head);

            if (isOpen) {
                const models = loaded[ws.id];
                const list = document.createElement("div");
                list.className = "slls-bpa-tree-models";
                if (!Array.isArray(models)) {
                    const msg = document.createElement("div");
                    msg.className = "slls-bpa-tree-msg";
                    msg.textContent = "Loading semantic models\u2026";
                    list.appendChild(msg);
                } else {
                    const visible = term
                        ? models.filter((ds) => ds.name.toLowerCase().includes(term)
                            || ws.name.toLowerCase().includes(term))
                        : models;
                    if (visible.length === 0) {
                        const msg = document.createElement("div");
                        msg.className = "slls-bpa-tree-msg";
                        msg.textContent = models.length === 0
                            ? "No semantic models in this workspace."
                            : "No models match the search.";
                        list.appendChild(msg);
                    }
                    for (const ds of visible) {
                        const key = bulkKey(ws.id, ds.id);
                        const selected = bulkSelection.has(key);
                        const row = document.createElement("div");
                        row.className = "slls-bpa-tree-model" + (selected ? " selected" : "");

                        const toggle = document.createElement("label");
                        toggle.className = "slls-bpa-switch";
                        const box2 = document.createElement("input");
                        box2.type = "checkbox";
                        box2.checked = selected;
                        box2.disabled = !selected && maxReached;
                        box2.setAttribute("aria-label", `Select ${ds.name}`);
                        box2.addEventListener("change", () => toggleBulkModel(ws, ds));
                        toggle.appendChild(box2);
                        toggle.appendChild(document.createElement("i"));
                        toggle.title = !selected && maxReached
                            ? `Maximum of ${MAX_BULK} models selected`
                            : `Include "${ds.name}" in the analysis`;
                        row.appendChild(toggle);

                        const modelName = document.createElement("span");
                        modelName.className = "slls-bpa-tree-modelname";
                        modelName.textContent = ds.name;
                        modelName.title = ds.name;
                        modelName.addEventListener("click", () => {
                            if (!selected && maxReached) return;
                            toggleBulkModel(ws, ds);
                        });
                        row.appendChild(modelName);
                        list.appendChild(row);
                    }
                }
                box.appendChild(list);
            }

            bulkTree.appendChild(box);
        }
    }

    function renderBulkSelection() {
        bulkSelected.classList.toggle("show", bulkSelection.size > 0);
        bulkSelectedTitle.textContent =
            `${plural(bulkSelection.size, "model")} selected`;
        clear(bulkSelectedList);
        // Group by workspace so the same workspace is not repeated needlessly,
        // then list one chip per model showing both names.
        const targets = [...bulkSelection.entries()].sort((a, b) =>
            a[1].workspace_name.localeCompare(b[1].workspace_name)
            || a[1].dataset_name.localeCompare(b[1].dataset_name));
        for (const [key, target] of targets) {
            const chip = document.createElement("div");
            chip.className = "slls-bpa-selchip";
            const text = document.createElement("span");
            text.className = "slls-bpa-selchip-text";
            text.title = `${target.dataset_name} \u2022 ${target.workspace_name}`;
            const modelName = document.createElement("span");
            modelName.className = "slls-bpa-selchip-model";
            modelName.textContent = target.dataset_name;
            const sep = document.createElement("span");
            sep.className = "slls-bpa-selchip-sep";
            sep.textContent = "\u2022";
            const wsName = document.createElement("span");
            wsName.className = "slls-bpa-selchip-ws";
            wsName.textContent = target.workspace_name;
            text.appendChild(modelName);
            text.appendChild(sep);
            text.appendChild(wsName);
            chip.appendChild(text);

            const remove = document.createElement("button");
            remove.type = "button";
            remove.innerHTML = ICON.close;
            remove.title = `Remove ${target.dataset_name}`;
            remove.setAttribute("aria-label", `Remove ${target.dataset_name}`);
            remove.addEventListener("click", () => {
                bulkSelection.delete(key);
                renderBulkTree();
                updateSelectState();
            });
            chip.appendChild(remove);
            bulkSelectedList.appendChild(chip);
        }
    }

    function updateSelectState() {
        singleModeBtn.classList.toggle("active", !bulkMode);
        bulkModeBtn.classList.toggle("active", bulkMode);
        pickerBar.style.display = bulkMode ? "none" : "";
        bulkPane.style.display = bulkMode ? "" : "none";
        if (bulkMode) {
            bulkRunBtn.disabled = bulkSelection.size === 0;
            selectHint.innerHTML =
                `Select up to ${MAX_BULK} semantic models across workspaces. ` +
                `<span class="slls-bpa-selcount">${bulkSelection.size}/${MAX_BULK} selected</span>`;
            renderBulkSelection();
        } else {
            runBtn.disabled = !dsSelect.value;
            selectHint.textContent = "";
        }
    }

    function startRun() {
        closeSelectPicker();
        resetFilters();
        if (bulkMode) {
            startScan("run_bulk", {
                targets: [...bulkSelection.values()],
                disabled_rules: [...disabledRules],
            });
        } else {
            startScan("run_scan", {
                workspace_id: wsSelect.value,
                workspace_name: wsSelect.label,
                dataset_id: dsSelect.value,
                dataset_name: dsSelect.label,
                disabled_rules: [...disabledRules],
            }, dsSelect.label);
        }
    }

    singleModeBtn.addEventListener("click", () => { bulkMode = false; updateSelectState(); });
    bulkModeBtn.addEventListener("click", () => {
        bulkMode = true;
        updateSelectState();
        renderBulkTree();
    });
    bulkSearch.addEventListener("input", renderBulkTree);
    bulkClearBtn.addEventListener("click", () => {
        bulkSelection.clear();
        renderBulkTree();
        updateSelectState();
    });
    runBtn.addEventListener("click", startRun);
    bulkRunBtn.addEventListener("click", startRun);

    model.on("change:workspaces", renderWorkspaces);
    model.on("change:datasets", renderDatasets);
    model.on("change:workspace_datasets", renderBulkTree);

    // Reached from the results screen: the picker opens over the report instead
    // of replacing it, so closing it leaves the results exactly as they were.
    const selectOverlay = document.createElement("div");
    selectOverlay.className = "slls-bpa-overlay";
    root.appendChild(selectOverlay);
    selectOverlay.addEventListener("click", (ev) => {
        if (ev.target === selectOverlay) closeSelectPicker();
    });

    const selectModal = document.createElement("div");
    selectModal.className = "slls-bpa-modal slls-bpa-picker-modal";
    selectOverlay.appendChild(selectModal);

    const selectCloseBtn = makeButton(
        "", "slls-bpa-btn-sm slls-bpa-btn-icon-sm slls-bpa-picker-close", ICON.close);
    selectCloseBtn.title = "Close and return to the results";
    selectCloseBtn.setAttribute("aria-label", selectCloseBtn.title);
    selectCloseBtn.addEventListener("click", closeSelectPicker);
    selectModal.appendChild(selectCloseBtn);

    // The picker lives on the select screen, so it is moved in and back out
    // rather than duplicated (its state and listeners travel with the node).
    function openSelectPicker() {
        selectModal.appendChild(selectSection);
        selectOverlay.classList.add("show");
    }

    function closeSelectPicker() {
        if (!selectOverlay.classList.contains("show")) return;
        selectOverlay.classList.remove("show");
        selectScreen.appendChild(selectSection);
    }

    // ==================================================================
    // RESULTS SCREEN
    // ==================================================================
    const resultsScreen = document.createElement("div");
    resultsScreen.className = "slls-bpa-screen";
    root.appendChild(resultsScreen);

    // The category cards, filter bar and rule groups are built once and
    // re-parented, so the comparison report can show a model's violations
    // inline using exactly the same controls as the single-model view.
    const resultsContent = document.createElement("div");
    resultsScreen.appendChild(resultsContent);

    const catGrid = document.createElement("div");
    catGrid.className = "slls-bpa-catgrid";
    catGrid.style.marginTop = "0";
    resultsContent.appendChild(catGrid);

    const filterBar = document.createElement("div");
    filterBar.className = "slls-bpa-toolbar";
    filterBar.style.marginTop = "16px";
    resultsContent.appendChild(filterBar);

    const searchWrap = document.createElement("div");
    searchWrap.className = "slls-bpa-searchwrap";
    searchWrap.appendChild(iconSpan(ICON.search, "slls-bpa-searchicon"));
    const searchInput = document.createElement("input");
    searchInput.className = "slls-bpa-input";
    searchInput.type = "search";
    searchWrap.appendChild(searchInput);
    filterBar.appendChild(searchWrap);

    const severityFilterSelect = createMultiSelect(
        "All severities", "Severity", () => renderResults());
    filterBar.appendChild(severityFilterSelect.el);

    function renderToolbarText() {
        const filterText = tr("filter_placeholder", "Filter rules or objects\u2026");
        searchInput.placeholder = filterText;
        searchInput.setAttribute("aria-label", filterText.replace(/\u2026$/, ""));
        severityFilterSelect.setAllLabel(tr("all_severities", "All severities"));
        severityFilterSelect.el.querySelector("button").setAttribute("aria-label", tr("severity", "Severity"));
        severityFilterSelect.setOptions(SEVERITIES.map((sev) => ({
            value: sev,
            label: tr(sev, sev),
            icon: severityIcon(sev),
            iconClass: severityClass(sev),
            title: severityTitle(sev),
        })));
    }
    renderToolbarText();
    model.on("change:ui_strings", renderToolbarText);

    const expandBtn = makeButton("", "slls-bpa-btn-icon", ICON.expand);
    expandBtn.title = "Expand all rules";
    expandBtn.setAttribute("aria-label", "Expand all rules");
    filterBar.appendChild(expandBtn);

    const collapseBtn = makeButton("", "slls-bpa-btn-icon", ICON.collapse);
    collapseBtn.title = "Collapse all rules";
    collapseBtn.setAttribute("aria-label", "Collapse all rules");
    filterBar.appendChild(collapseBtn);

    const groupsWrap = document.createElement("div");
    groupsWrap.className = "slls-bpa-groups";
    resultsContent.appendChild(groupsWrap);

    // ==================================================================
    // BULK SCREEN
    // ==================================================================
    const bulkScreen = document.createElement("div");
    bulkScreen.className = "slls-bpa-screen";
    root.appendChild(bulkScreen);

    const bulkHeading = document.createElement("div");
    bulkHeading.className = "slls-bpa-hint";
    bulkHeading.style.margin = "0 2px 4px 2px";
    bulkHeading.textContent = "Select a model to review its violations.";
    bulkScreen.appendChild(bulkHeading);

    const bulkCatGrid = document.createElement("div");
    bulkCatGrid.className = "slls-bpa-catgrid";
    bulkCatGrid.style.marginTop = "0";
    bulkScreen.appendChild(bulkCatGrid);

    const bulkList = document.createElement("div");
    bulkList.className = "slls-bpa-bulk-list";
    bulkScreen.appendChild(bulkList);

    // Holds the shared search / severity controls while a model is expanded, so
    // they sit directly under the category panels rather than inside the detail.
    const bulkFilterSlot = document.createElement("div");
    bulkScreen.insertBefore(bulkFilterSlot, bulkList);

    const bulkDetail = document.createElement("div");
    bulkDetail.className = "slls-bpa-detail";
    bulkScreen.appendChild(bulkDetail);

    const bulkDetailHead = document.createElement("div");
    bulkDetailHead.className = "slls-bpa-detail-head";
    const bulkDetailClose = makeButton("", "slls-bpa-btn-icon", ICON.close);
    bulkDetailClose.title = "Close these violations";
    bulkDetailClose.setAttribute("aria-label", "Close these violations");
    bulkDetailHead.appendChild(bulkDetailClose);
    bulkDetail.appendChild(bulkDetailHead);

    // ------------------------------------------------------------------
    // Staged fixes pill (rendered into the slot under the header)
    // ------------------------------------------------------------------
    const saveBar = document.createElement("div");
    saveBar.className = "slls-bpa-savebar";
    const saveBarLabel = document.createElement("div");
    saveBarLabel.className = "slls-bpa-savebar-label";
    const pendingDot = document.createElement("span");
    pendingDot.className = "slls-bpa-pending-dot";
    saveBarLabel.appendChild(pendingDot);
    const saveBarText = document.createElement("span");
    saveBarLabel.appendChild(saveBarText);
    const saveBarReview = document.createElement("button");
    saveBarReview.type = "button";
    saveBarReview.className = "slls-bpa-savebar-review";
    saveBarReview.textContent = "Review";
    saveBarReview.title = "See the staged changes";
    saveBarLabel.appendChild(saveBarReview);
    saveBar.appendChild(saveBarLabel);
    const discardBtn = makeButton("Discard", "slls-bpa-btn-sm", ICON.undo);
    discardBtn.title = "Discard every staged fix";
    saveBar.appendChild(discardBtn);
    const saveBtn = makeButton("Save", "slls-bpa-btn-sm slls-bpa-btn-primary", ICON.save);
    saveBtn.title = "Apply every staged fix to the semantic model(s)";
    saveBar.appendChild(saveBtn);
    topSlot.appendChild(saveBar);

    // The staged changes are reviewed in their own modal.
    const stagedOverlay = document.createElement("div");
    stagedOverlay.className = "slls-bpa-overlay";
    root.appendChild(stagedOverlay);
    stagedOverlay.addEventListener("click", (ev) => {
        if (ev.target === stagedOverlay) closeStaged();
    });

    const stagedList = document.createElement("div");
    stagedList.className = "slls-bpa-staged";

    // Warns that the staged fixes are lost before changing the model/workspace.
    const discardOverlay = document.createElement("div");
    discardOverlay.className = "slls-bpa-overlay";
    root.appendChild(discardOverlay);
    discardOverlay.addEventListener("click", (ev) => {
        if (ev.target === discardOverlay) closeDiscardConfirm();
    });

    // The rule change history is reviewed in its own modal, opened from the rule
    // editor, so it is stacked above it.
    const historyOverlay = document.createElement("div");
    historyOverlay.className = "slls-bpa-overlay slls-bpa-overlay-top";
    root.appendChild(historyOverlay);
    historyOverlay.addEventListener("click", (ev) => {
        if (ev.target === historyOverlay) closeHistory();
    });

    // ------------------------------------------------------------------
    // Attribution
    // ------------------------------------------------------------------
    root.insertAdjacentHTML("beforeend", `__SLLS_ATTRIBUTION__`);

    // ==================================================================
    // Client-side view state
    // ==================================================================
    const MAX_BULK = model.get("max_bulk_models") || 10;
    const disabledRules = new Set(model.get("disabled_rules") || []);
    function renderMainRuleCount() {
        const rules = model.get("rules") || [];
        if (rules.length === 0) {
            mainRuleCount.textContent = "Rules loading\u2026";
            mainRuleCount.title = "The BPA rule catalog is loading";
            return;
        }
        const enabled = rules.filter((rule) => !disabledRules.has(rule.id)).length;
        mainRuleCount.textContent = `${plural(rules.length, "rule")} \u2022 ${enabled} enabled`;
        mainRuleCount.title = `${enabled} of ${rules.length} BPA rules are enabled`;
    }
    renderMainRuleCount();
    // Rule editor change history. Every entry snapshots the state *before* a
    // change so it can be undone, and is listed in the change-history popup.
    const ruleHistory = [];
    // Changes which were undone, so they can be redone. Making a new change
    // clears it.
    const ruleRedoStack = [];
    // Which ruleset the backend currently holds: "initial" (whatever was passed
    // to the function), "default" (the built-in rules) or an imported ruleset.
    let rulesetRef = { source: "initial", rules: null };
    // A ruleset change awaiting the backend's confirmation.
    let pendingRulesetChange = null;
    let rulesNeedExport = false;
    const expandedRules = new Set();
    // Rule ids whose Expression / FixExpression code is revealed in the rule editor.
    const expandedRuleExprs = new Set();
    let categoryFilter = null;
    let fixRule = null;
    const fixSelected = new Set();
    // Fixes staged but not yet written to the model(s), keyed by
    // `${workspaceId}\u0000${datasetId}\u0000${ruleName}\u0000${objectName}`.
    const stagedFixes = new Map();
    // Whether the staged changes modal spells out the before/after values.
    let showStagedDiff = true;
    // Violations currently displayed (single scan, or one model drilled into from bulk).
    let activeViolations = [];

    function resetFilters() {
        expandedRules.clear();
        severityFilterSelect.reset();
        categoryFilter = null;
        searchInput.value = "";
        fixRule = null;
        fixSelected.clear();
    }

    // ------------------------------------------------------------------
    // Staged fixes
    // ------------------------------------------------------------------
    // The model whose violations are currently on screen (single scan or the
    // model expanded in the comparison report).
    function currentTarget() {
        return {
            workspace_id: model.get("workspace_id") || "",
            dataset_id: model.get("dataset_id") || "",
            dataset_name: model.get("dataset_name") || "",
        };
    }
    function stagedKey(datasetId, ruleName, objectName) {
        return `${datasetId}\u0000${ruleName}\u0000${objectName}`;
    }
    function isStaged(ruleName, objectName) {
        return stagedFixes.has(
            stagedKey(model.get("dataset_id") || "", ruleName, objectName));
    }

    function renderStaged() {
        const count = stagedFixes.size;
        // Embedded, staged fixes are the host's pending changes, saved there.
        saveBar.classList.toggle("show", count > 0 && !EMBEDDED);
        if (count === 0) {
            closeStaged();
            return;
        }
        const models = new Set([...stagedFixes.values()].map((f) => f.dataset_id));
        saveBarText.textContent = models.size > 1
            ? `${plural(count, "fix")} staged across ${plural(models.size, "semantic model")}`
            : `${plural(count, "fix")} staged`;
        saveBtn.lastChild.textContent = `Save ${count}`;
        if (stagedOverlay.classList.contains("show")) renderStagedList();
    }

    function renderStagedList() {
        clear(stagedList);
        for (const [key, fix] of stagedFixes.entries()) {
            const row = document.createElement("div");
            row.className = "slls-bpa-staged-row";
            const main = document.createElement("div");
            main.className = "slls-bpa-staged-main";
            const rule = document.createElement("div");
            rule.className = "slls-bpa-staged-rule";
            rule.textContent = fix.rule_name;
            rule.title = fix.rule_name;
            main.appendChild(rule);
            const object = document.createElement("div");
            object.className = "slls-bpa-staged-obj";
            object.textContent = `${fix.object_name} \u2022 ${fix.dataset_name}`;
            object.title = `${fix.object_name} \u2022 ${fix.dataset_name}`;
            main.appendChild(object);
            if (showStagedDiff) {
                // Same before/after treatment as the "Apply fix" preview.
                const diff = document.createElement("span");
                diff.className = "slls-bpa-fix-diff";
                const before = document.createElement("span");
                before.className = "slls-bpa-fix-before";
                before.textContent = fix.before || "\u2014";
                const arrow = document.createElement("span");
                arrow.textContent = " \u2192 ";
                const after = document.createElement("span");
                after.className = "slls-bpa-fix-after";
                after.textContent = fix.after || "\u2014";
                diff.appendChild(before);
                diff.appendChild(arrow);
                diff.appendChild(after);
                main.appendChild(diff);
            }
            row.appendChild(main);

            const unstage = document.createElement("button");
            unstage.type = "button";
            unstage.innerHTML = ICON.close;
            unstage.title = "Unstage this fix";
            unstage.setAttribute("aria-label", `Unstage the fix for ${fix.object_name}`);
            unstage.addEventListener("click", () => {
                stagedFixes.delete(key);
                renderStaged();
                refreshViolations();
            });
            row.appendChild(unstage);
            stagedList.appendChild(row);
        }
    }

    function closeStaged() {
        stagedOverlay.classList.remove("show");
    }

    function closeDiscardConfirm() {
        discardOverlay.classList.remove("show");
    }

    // The staged fixes are tied to the model they were staged against, so
    // changing the semantic model / workspace throws them away. Ask first,
    // offering a look at what would be lost.
    function openDiscardConfirm() {
        if (stagedFixes.size === 0) {
            openSelectPicker();
            return;
        }
        clear(discardOverlay);
        const modal = document.createElement("div");
        modal.className = "slls-bpa-modal";

        const heading = document.createElement("h2");
        heading.textContent = "Discard staged changes?";
        modal.appendChild(heading);
        const sub = document.createElement("div");
        sub.className = "slls-bpa-modal-sub";
        const count = stagedFixes.size;
        sub.textContent = count === 1
            ? "1 staged fix has not been saved yet. Changing the semantic model / workspace discards it."
            : `${count} staged fixes have not been saved yet. Changing the semantic model / workspace discards them.`;
        modal.appendChild(sub);

        const footer = document.createElement("div");
        footer.className = "slls-bpa-modal-footer";
        const cancelBtn = makeButton("Cancel", "slls-bpa-btn-sm");
        cancelBtn.addEventListener("click", closeDiscardConfirm);
        footer.appendChild(cancelBtn);
        const reviewBtn = makeButton("Review", "slls-bpa-btn-sm");
        reviewBtn.title = "See the staged changes";
        reviewBtn.addEventListener("click", () => {
            closeDiscardConfirm();
            openStaged();
        });
        footer.appendChild(reviewBtn);
        const discardChangeBtn = makeButton(
            "Discard and change", "slls-bpa-btn-sm slls-bpa-btn-danger", ICON.undo);
        discardChangeBtn.addEventListener("click", () => {
            stagedFixes.clear();
            closeDiscardConfirm();
            // Hides the save bar (and closes the staged changes modal).
            renderStaged();
            refreshViolations();
            openSelectPicker();
        });
        footer.appendChild(discardChangeBtn);
        modal.appendChild(footer);

        discardOverlay.appendChild(modal);
        discardOverlay.classList.add("show");
    }

    function openStaged() {
        if (stagedFixes.size === 0) return;
        clear(stagedOverlay);
        const modal = document.createElement("div");
        modal.className = "slls-bpa-modal slls-bpa-staged-modal";

        const heading = document.createElement("h2");
        heading.textContent = "Staged changes";
        modal.appendChild(heading);
        const sub = document.createElement("div");
        sub.className = "slls-bpa-modal-sub";
        sub.textContent = "Nothing is written to the semantic model until you save.";
        modal.appendChild(sub);

        const bar = document.createElement("div");
        bar.className = "slls-bpa-toolbar";
        bar.style.marginBottom = "12px";
        const diffToggle = makeButton("Changes", "slls-bpa-btn-sm");
        function renderDiffToggle() {
            clear(diffToggle);
            diffToggle.appendChild(iconSpan(showStagedDiff ? ICON.eye : ICON.eyeOff));
            const text = document.createElement("span");
            text.textContent = "Changes";
            diffToggle.appendChild(text);
            diffToggle.title = showStagedDiff
                ? "Hide the before and after values"
                : "Show the before and after values";
            diffToggle.setAttribute("aria-pressed", String(showStagedDiff));
        }
        renderDiffToggle();
        diffToggle.addEventListener("click", () => {
            showStagedDiff = !showStagedDiff;
            renderDiffToggle();
            renderStagedList();
        });
        bar.appendChild(diffToggle);
        modal.appendChild(bar);

        renderStagedList();
        modal.appendChild(stagedList);

        const footer = document.createElement("div");
        footer.className = "slls-bpa-modal-footer";
        const closeBtn = makeButton("Close", "slls-bpa-btn-sm");
        closeBtn.addEventListener("click", closeStaged);
        footer.appendChild(closeBtn);
        const modalSave = makeButton(
            `Save ${stagedFixes.size}`, "slls-bpa-btn-sm slls-bpa-btn-primary", ICON.save);
        modalSave.addEventListener("click", () => { closeStaged(); saveStaged(); });
        footer.appendChild(modalSave);
        modal.appendChild(footer);

        stagedOverlay.appendChild(modal);
        stagedOverlay.classList.add("show");
    }

    // Re-renders whichever violation view is currently visible.
    function refreshViolations() {
        if (model.get("screen") === "bulk") renderBulk();
        else renderResults();
    }

    saveBarReview.addEventListener("click", openStaged);
    discardBtn.addEventListener("click", () => {
        stagedFixes.clear();
        closeStaged();
        renderStaged();
        refreshViolations();
    });
    function saveStaged() {
        if (stagedFixes.size === 0) return;
        const fixes = [...stagedFixes.values()].map((f) => ({
            workspace_id: f.workspace_id,
            dataset_id: f.dataset_id,
            rule_name: f.rule_name,
            object_name: f.object_name,
        }));
        stagedFixes.clear();
        renderStaged();
        runAction("apply_staged_fixes", {
            fixes,
            disabled_rules: [...disabledRules],
        });
    }
    saveBtn.addEventListener("click", saveStaged);

    function rerun() {
        resetFilters();
        const screen = model.get("screen");
        if (screen === "bulk") {
            startScan("run_bulk", {
                targets: [...bulkSelection.values()],
                disabled_rules: [...disabledRules],
            });
        } else {
            startScan("run_scan", {
                workspace_id: model.get("workspace_id"),
                workspace_name: model.get("workspace_name"),
                dataset_id: model.get("dataset_id"),
                dataset_name: model.get("dataset_name"),
                disabled_rules: [...disabledRules],
            }, model.get("dataset_name"));
        }
    }

    // ------------------------------------------------------------------
    // Rule info popover
    // ------------------------------------------------------------------
    let popover = null;
    let popoverTimer = null;
    function hidePopover() {
        if (popoverTimer) { window.clearTimeout(popoverTimer); popoverTimer = null; }
        if (popover && popover.parentNode) popover.parentNode.removeChild(popover);
        popover = null;
    }
    function showPopover(anchor, group) {
        hidePopover();
        popover = document.createElement("div");
        popover.className = "slls-bpa-popover";
        if (model.get("dark_mode") === true) popover.classList.add("dark");
        const name = document.createElement("b");
        name.textContent = group.ruleName;
        popover.appendChild(name);
        if (group.description) {
            const desc = document.createElement("div");
            desc.textContent = group.description;
            popover.appendChild(desc);
        }
        if (group.url) {
            const link = document.createElement("a");
            link.href = group.url;
            link.target = "_blank";
            link.rel = "noopener noreferrer";
            link.innerHTML = `${ICON.external}<span>Learn more</span>`;
            popover.appendChild(link);
        }
        popover.addEventListener("mouseenter", () => {
            if (popoverTimer) { window.clearTimeout(popoverTimer); popoverTimer = null; }
        });
        popover.addEventListener("mouseleave", scheduleHidePopover);
        document.body.appendChild(popover);

        const rect = anchor.getBoundingClientRect();
        const height = popover.offsetHeight;
        const width = popover.offsetWidth;
        let top = rect.bottom + 8;
        if (top + height > window.innerHeight - 8) top = Math.max(8, rect.top - height - 8);
        let left = Math.min(rect.left, window.innerWidth - width - 12);
        popover.style.top = `${top}px`;
        popover.style.left = `${Math.max(8, left)}px`;
        requestAnimationFrame(() => popover && popover.classList.add("show"));
    }
    function scheduleHidePopover() {
        if (popoverTimer) window.clearTimeout(popoverTimer);
        popoverTimer = window.setTimeout(hidePopover, 140);
    }

    // ------------------------------------------------------------------
    // Results rendering
    // ------------------------------------------------------------------
    // Categories are grouped and filtered by their English name, which stays the
    // same whatever language the (translated) category label is shown in.
    function categoryKeyOf(v) {
        return v.categoryKey || v.category;
    }

    function visibleViolations() {
        const term = searchInput.value.trim().toLowerCase();
        const severities = severityFilterSelect.selected;
        return activeViolations.filter((v) => {
            // A staged fix removes its violation optimistically; it comes back
            // if the fix is unstaged.
            if (isStaged(v.ruleName, v.objectName)) return false;
            if (categoryFilter && categoryKeyOf(v) !== categoryFilter) return false;
            if (severities.size > 0 && !severities.has(v.severity)) return false;
            if (term
                && !String(v.ruleName).toLowerCase().includes(term)
                && !String(v.objectName).toLowerCase().includes(term)) return false;
            return true;
        });
    }

    // Clickable per-category summary cards. Used both for a single model's
    // results and for the aggregate across a multi-model comparison report.
    function renderCategoryCards(container, violations, onSelect) {
        clear(container);
        const map = new Map();
        for (const v of violations) {
            const key = categoryKeyOf(v);
            const entry = map.get(key) || { total: 0, Error: 0, Warning: 0, Info: 0, label: v.category };
            entry.total += 1;
            if (entry[v.severity] !== undefined) entry[v.severity] += 1;
            map.set(key, entry);
        }
        const rows = [...map.entries()].sort(
            (a, b) => categoryRank(a[0]) - categoryRank(b[0]) || a[1].label.localeCompare(b[1].label));
        for (const [key, counts] of rows) {
            const category = counts.label;
            const btn = document.createElement("button");
            btn.type = "button";
            btn.className = "slls-bpa-cat" + (categoryFilter === key ? " active" : "");
            btn.title = `${category}: ${plural(counts.Error, "error")}, ${plural(counts.Warning, "warning")}, ${counts.Info} info`;
            btn.appendChild(iconSpan(CATEGORY_ICON[key] || ICON.info, "slls-bpa-cat-icon"));
            const body = document.createElement("div");
            body.className = "slls-bpa-cat-body";
            const name = document.createElement("div");
            name.className = "slls-bpa-cat-name";
            name.textContent = category;
            body.appendChild(name);
            const countsEl = document.createElement("div");
            countsEl.className = "slls-bpa-cat-counts";
            for (const sev of SEVERITIES) {
                if (!counts[sev]) continue;
                const span = document.createElement("span");
                span.appendChild(iconSpan(severityIcon(sev), severityClass(sev)));
                const n = document.createElement("span");
                n.textContent = String(counts[sev]);
                span.appendChild(n);
                countsEl.appendChild(span);
            }
            body.appendChild(countsEl);
            btn.appendChild(body);
            btn.addEventListener("click", () => {
                categoryFilter = categoryFilter === key ? null : key;
                onSelect();
            });
            container.appendChild(btn);
        }
    }

    // A category picked while a comparison-report model is expanded also
    // re-filters the per-model totals, so both views stay in step.
    function onCategoryChange() {
        if (bulkDetailKey) renderBulk();
        else renderResults();
    }

    function buildGroups(violations) {
        const byRule = new Map();
        for (const v of violations) {
            const key = v.ruleId || v.ruleName;
            let g = byRule.get(key);
            if (!g) {
                g = {
                    key,
                    ruleName: v.ruleName,
                    severity: v.severity,
                    category: v.category,
                    categoryKey: v.categoryKey || v.category,
                    ruleId: v.ruleId,
                    description: v.description,
                    url: v.url,
                    fixable: v.fixable,
                    violations: [],
                };
                byRule.set(key, g);
            }
            g.violations.push(v);
        }
        return [...byRule.values()].sort((a, b) =>
            (SEVERITY_ORDER[a.severity] ?? 9) - (SEVERITY_ORDER[b.severity] ?? 9)
            || categoryRank(a.categoryKey) - categoryRank(b.categoryKey)
            || a.ruleName.localeCompare(b.ruleName));
    }

    function renderFixPanel(group) {
        const panel = document.createElement("div");
        panel.className = "slls-bpa-fix";
        const preview = model.get("fix_preview") || {};
        const target = currentTarget();
        const loading = preview.ruleName !== group.ruleName
            || preview.datasetId !== target.dataset_id;
        // Items already staged are hidden so the panel only offers new changes.
        // Embedded, only changes the host can stage as an edit are offered.
        const items = loading
            ? []
            : (preview.items || []).filter(
                (i) => !isStaged(group.ruleName, i.objectName) && (!EMBEDDED || i.edit));

        if (loading) {
            const msg = document.createElement("div");
            msg.style.fontSize = "calc(12.5px * var(--ui-font-scale, 1))";
            msg.style.color = "var(--ui-text-tertiary)";
            msg.textContent = "Computing the fix\u2026";
            panel.appendChild(msg);
            return panel;
        }
        if (items.length === 0) {
            const msg = document.createElement("div");
            msg.style.fontSize = "calc(12.5px * var(--ui-font-scale, 1))";
            msg.style.color = "var(--ui-text-tertiary)";
            msg.textContent = "No further changes can be staged for this rule.";
            panel.appendChild(msg);
        } else {
            const list = document.createElement("div");
            list.className = "slls-bpa-fix-list";
            for (const item of items) {
                const label = document.createElement("label");
                label.className = "slls-bpa-fix-item";
                const box = document.createElement("input");
                box.type = "checkbox";
                box.checked = fixSelected.has(item.objectName);
                box.addEventListener("change", () => {
                    if (box.checked) fixSelected.add(item.objectName);
                    else fixSelected.delete(item.objectName);
                    stageFixBtn.disabled = fixSelected.size === 0;
                    stageFixBtn.lastChild.textContent = fixSelected.size > 0
                        ? `Stage fix (${fixSelected.size})` : "Stage fix";
                });
                label.appendChild(box);
                const body = document.createElement("div");
                body.className = "slls-bpa-fix-body";
                const name = document.createElement("span");
                name.className = "slls-bpa-fix-name";
                name.textContent = item.objectName;
                body.appendChild(name);
                const diff = document.createElement("span");
                diff.className = "slls-bpa-fix-diff";
                const before = document.createElement("span");
                before.className = "slls-bpa-fix-before";
                before.textContent = item.before || "\u2014";
                const arrow = document.createElement("span");
                arrow.textContent = " \u2192 ";
                const after = document.createElement("span");
                after.className = "slls-bpa-fix-after";
                after.textContent = item.after || "\u2014";
                diff.appendChild(before);
                diff.appendChild(arrow);
                diff.appendChild(after);
                body.appendChild(diff);
                label.appendChild(body);
                list.appendChild(label);
            }
            panel.appendChild(list);
        }

        const actions = document.createElement("div");
        actions.className = "slls-bpa-fix-actions";
        const cancelBtn = makeButton("Cancel", "slls-bpa-btn-sm");
        cancelBtn.addEventListener("click", () => {
            fixRule = null;
            fixSelected.clear();
            refreshViolations();
        });
        actions.appendChild(cancelBtn);
        const stageFixBtn = makeButton(
            fixSelected.size > 0 ? `Stage fix (${fixSelected.size})` : "Stage fix",
            "slls-bpa-btn-sm slls-bpa-btn-primary",
            ICON.wand,
        );
        stageFixBtn.title = EMBEDDED
            ? "Stage these changes as pending edits; they are written when you save"
            : "Stage these changes; nothing is written until you save";
        stageFixBtn.disabled = fixSelected.size === 0;
        stageFixBtn.addEventListener("click", () => {
            if (EMBEDDED) {
                const stage = model.get("stage_fixes");
                const chosen = items.filter((item) => fixSelected.has(item.objectName));
                if (typeof stage === "function") {
                    stage(chosen.map((item) => Object.assign(
                        { objectName: item.objectName, ruleName: group.ruleName }, item.edit)));
                }
            }
            for (const item of items) {
                if (!fixSelected.has(item.objectName)) continue;
                stagedFixes.set(
                    stagedKey(target.dataset_id, group.ruleName, item.objectName), {
                        workspace_id: target.workspace_id,
                        dataset_id: target.dataset_id,
                        dataset_name: target.dataset_name,
                        rule_name: group.ruleName,
                        rule_id: group.ruleId,
                        object_name: item.objectName,
                        before: item.before,
                        after: item.after,
                    });
            }
            fixRule = null;
            fixSelected.clear();
            renderStaged();
            refreshViolations();
        });
        actions.appendChild(stageFixBtn);
        panel.appendChild(actions);
        return panel;
    }

    function renderGroups(violations) {
        clear(groupsWrap);
        const groups = buildGroups(violations);
        if (groups.length === 0) {
            const empty = document.createElement("div");
            empty.className = "slls-bpa-empty";
            empty.appendChild(iconSpan(ICON.checkCircle, "slls-bpa-empty-icon"));
            const text = document.createElement("div");
            text.textContent = activeViolations.length > 0
                ? "No violations match the current filters."
                : "No best practice violations were found.";
            empty.appendChild(text);
            groupsWrap.appendChild(empty);
            return;
        }

        for (const group of groups) {
            const box = document.createElement("div");
            box.className = "slls-bpa-group";

            const head = document.createElement("div");
            head.className = "slls-bpa-group-head";

            const toggle = document.createElement("button");
            toggle.type = "button";
            toggle.className = "slls-bpa-group-toggle";
            const isOpen = expandedRules.has(group.key);
            toggle.setAttribute("aria-expanded", String(isOpen));
            toggle.appendChild(iconSpan(ICON.caret, `slls-bpa-caret${isOpen ? " open" : ""}`));
            toggle.appendChild(iconSpan(
                severityIcon(group.severity), severityClass(group.severity), severityTitle(group.severity)));
            toggle.appendChild(iconSpan(
                CATEGORY_ICON[group.categoryKey] || ICON.info, "slls-bpa-cat-icon", `Category: ${group.category}`));
            const name = document.createElement("span");
            name.className = "slls-bpa-group-name";
            name.textContent = group.ruleName;
            toggle.appendChild(name);
            toggle.addEventListener("click", () => {
                if (expandedRules.has(group.key)) expandedRules.delete(group.key);
                else expandedRules.add(group.key);
                renderResults();
            });
            head.appendChild(toggle);

            // "Apply fix" sits to the left of the violation count so the rule
            // name, its action and its count read left-to-right.
            if (group.fixable) {
                const fixBtn = makeButton(tr("apply_fix", "Apply fix"), "slls-bpa-btn-sm slls-bpa-btn-fix", ICON.wand);
                fixBtn.title = "Preview and stage the automatic fix for this rule";
                fixBtn.addEventListener("click", () => {
                    fixRule = group.ruleName;
                    fixSelected.clear();
                    model.set("fix_preview", {});
                    model.save_changes();
                    const target = currentTarget();
                    runAction("preview_fix", {
                        rule_name: group.ruleName,
                        workspace_id: target.workspace_id,
                        dataset_id: target.dataset_id,
                    });
                    refreshViolations();
                });
                head.appendChild(fixBtn);
            }

            const badge = document.createElement("span");
            badge.className = "slls-bpa-badge";
            badge.textContent = String(group.violations.length);
            badge.title = plural(group.violations.length, "violation");
            head.appendChild(badge);

            const infoBtn = document.createElement("button");
            infoBtn.type = "button";
            infoBtn.className = "slls-bpa-info-btn";
            infoBtn.innerHTML = ICON.info;
            infoBtn.setAttribute("aria-label", `About "${group.ruleName}"`);
            infoBtn.addEventListener("mouseenter", () => showPopover(infoBtn, group));
            infoBtn.addEventListener("mouseleave", scheduleHidePopover);
            infoBtn.addEventListener("focus", () => showPopover(infoBtn, group));
            infoBtn.addEventListener("blur", hidePopover);
            head.appendChild(infoBtn);

            box.appendChild(head);

            if (fixRule === group.ruleName) box.appendChild(renderFixPanel(group));

            if (isOpen) {
                const list = document.createElement("div");
                list.className = "slls-bpa-violations";
                for (const v of group.violations) {
                    const row = document.createElement("div");
                    row.className = "slls-bpa-violation";
                    const type = document.createElement("span");
                    type.className = "slls-bpa-otype";
                    type.textContent = v.objectType;
                    row.appendChild(type);
                    const objectName = document.createElement("span");
                    objectName.className = "slls-bpa-oname";
                    objectName.textContent = v.objectName;
                    objectName.title = v.objectName;
                    row.appendChild(objectName);
                    const reveal = EMBEDDED ? model.get("reveal") : null;
                    if (typeof reveal === "function" && v.target) {
                        row.classList.add("slls-bpa-violation-link");
                        row.setAttribute("role", "button");
                        row.tabIndex = 0;
                        row.title = "Show in the model tree";
                        objectName.removeAttribute("title");
                        const go = () => reveal(v.target, v);
                        row.addEventListener("click", go);
                        row.addEventListener("keydown", (ev) => {
                            if (ev.key === "Enter" || ev.key === " ") { ev.preventDefault(); go(); }
                        });
                    }
                    list.appendChild(row);
                }
                box.appendChild(list);
            }

            groupsWrap.appendChild(box);
        }
    }

    function renderResults() {
        const visible = visibleViolations();
        // In the comparison report the category panels live above the model list,
        // so the copy inside the inline detail is redundant.
        if (bulkDetailKey) {
            catGrid.style.display = "none";
        } else {
            catGrid.style.display = "";
            renderCategoryCards(catGrid, activeViolations, onCategoryChange);
        }
        renderGroups(visible);
    }

    searchInput.addEventListener("input", () => renderResults());
    expandBtn.addEventListener("click", () => {
        for (const g of buildGroups(visibleViolations())) expandedRules.add(g.key);
        renderResults();
    });
    collapseBtn.addEventListener("click", () => {
        expandedRules.clear();
        renderResults();
    });

    // ------------------------------------------------------------------
    // Bulk report rendering
    // ------------------------------------------------------------------
    // `${workspaceId}\u0000${datasetId}` of the model expanded inline, or null.
    let bulkDetailKey = null;

    function closeBulkDetail() {
        bulkDetailKey = null;
        bulkDetail.classList.remove("show");
        // Restore the shared filter controls to the single-model layout.
        bulkDetailHead.appendChild(bulkDetailClose);
        filterBar.appendChild(expandBtn);
        filterBar.appendChild(collapseBtn);
        resultsContent.insertBefore(filterBar, groupsWrap);
        resultsScreen.appendChild(resultsContent);
    }
    bulkDetailClose.addEventListener("click", () => {
        closeBulkDetail();
        renderBulk();
    });

    function renderBulk() {
        const results = model.get("bulk_results") || [];
        const detail = results.find(
            (r) => `${r.workspace_id}\u0000${r.dataset_id}` === bulkDetailKey) || null;

        // The category panels summarize the selected model when one is expanded,
        // and every analyzed model otherwise.
        const summarized = [];
        if (detail) {
            for (const v of (detail.violations || [])) summarized.push(v);
        } else {
            for (const r of results) for (const v of (r.violations || [])) summarized.push(v);
        }
        renderCategoryCards(bulkCatGrid, summarized, renderBulk);

        clear(bulkList);
        // Selecting a category narrows the per-model totals as well.
        const forModel = (result) => (result.violations || []).filter(
            (v) => !categoryFilter || categoryKeyOf(v) === categoryFilter);
        const maxTotal = Math.max(1, ...results.map((r) => forModel(r).length));
        for (const result of results) {
            const violations = forModel(result);
            const key = `${result.workspace_id}\u0000${result.dataset_id}`;
            const counts = { Error: 0, Warning: 0, Info: 0 };
            for (const v of violations) if (counts[v.severity] !== undefined) counts[v.severity] += 1;

            const row = document.createElement("button");
            row.type = "button";
            row.className = "slls-bpa-bulk-row" + (bulkDetailKey === key ? " active" : "");

            const main = document.createElement("div");
            main.className = "slls-bpa-bulk-main";
            const name = document.createElement("div");
            name.className = "slls-bpa-bulk-name";
            name.textContent = result.dataset_name;
            main.appendChild(name);
            const ws = document.createElement("div");
            ws.className = "slls-bpa-bulk-ws";
            ws.textContent = result.error ? result.error : result.workspace_name;
            main.appendChild(ws);
            row.appendChild(main);

            const countsEl = document.createElement("div");
            countsEl.className = "slls-bpa-bulk-counts";
            for (const sev of SEVERITIES) {
                const span = document.createElement("span");
                span.title = plural(counts[sev], sev.toLowerCase());
                span.appendChild(iconSpan(severityIcon(sev), severityClass(sev)));
                const n = document.createElement("span");
                n.textContent = String(counts[sev]);
                span.appendChild(n);
                countsEl.appendChild(span);
            }
            row.appendChild(countsEl);

            const bar = document.createElement("div");
            bar.className = "slls-bpa-bar";
            const scale = violations.length / maxTotal;
            for (const [sev, cls] of [["Error", "e"], ["Warning", "w"], ["Info", "i"]]) {
                if (!counts[sev]) continue;
                const fill = document.createElement("i");
                fill.className = cls;
                fill.style.width = `${(counts[sev] / Math.max(violations.length, 1)) * scale * 100}%`;
                bar.appendChild(fill);
            }
            row.appendChild(bar);

            const total = document.createElement("div");
            total.className = "slls-bpa-bulk-total";
            total.textContent = result.error ? "\u2014" : String(violations.length);
            row.appendChild(total);

            row.addEventListener("click", () => {
                if (bulkDetailKey === key) {
                    closeBulkDetail();
                } else {
                    bulkDetailKey = key;
                    // The category picked in the report carries into the detail.
                    const keepCategory = categoryFilter;
                    resetFilters();
                    categoryFilter = keepCategory;
                    // Make the inspected model the active one so "re-run" targets it.
                    model.set("workspace_id", result.workspace_id);
                    model.set("workspace_name", result.workspace_name);
                    model.set("dataset_id", result.dataset_id);
                    model.set("dataset_name", result.dataset_name);
                    model.save_changes();
                }
                renderBulk();
            });
            bulkList.appendChild(row);
        }

        if (!detail) {
            closeBulkDetail();
            return;
        }

        bulkDetail.classList.add("show");
        // Search, severity, expand / collapse and close all share one row,
        // directly under the category panels.
        bulkFilterSlot.appendChild(filterBar);
        filterBar.appendChild(expandBtn);
        filterBar.appendChild(collapseBtn);
        filterBar.appendChild(bulkDetailClose);
        bulkDetail.appendChild(resultsContent);
        activeViolations = detail.violations || [];
        renderResults();
    }

    // ------------------------------------------------------------------
    // Rules panel
    // ------------------------------------------------------------------
    const overlay = document.createElement("div");
    overlay.className = "slls-bpa-overlay";
    root.appendChild(overlay);
    overlay.addEventListener("click", (ev) => { if (ev.target === overlay) overlay.classList.remove("show"); });

    const ruleConfirmOverlay = document.createElement("div");
    ruleConfirmOverlay.className = "slls-bpa-overlay slls-bpa-overlay-top";
    root.appendChild(ruleConfirmOverlay);
    ruleConfirmOverlay.addEventListener("click", (ev) => {
        if (ev.target === ruleConfirmOverlay) closeRuleConfirm();
    });

    // Set while the rules panel is open, so the list can be re-rendered when the
    // catalog finishes loading or a ruleset is imported.
    let activeRuleListRender = null;
    // Set while the rules panel is open, so the problems reported by an imported
    // ruleset can be re-rendered when they arrive from the backend.
    let activeIssuesRender = null;
    // Set while the rules panel is open, so the undo / history buttons can follow
    // the history stack.
    let activeRuleCtrlsRender = null;
    function refreshRuleList() {
        renderMainRuleCount();
        if (activeRuleListRender && overlay.classList.contains("show")) {
            activeRuleListRender();
        }
        if (activeRuleCtrlsRender && overlay.classList.contains("show")) {
            activeRuleCtrlsRender();
        }
    }
    function markRulesChanged() {
        rulesNeedExport = true;
        renderMainRuleCount();
        const button = overlay.querySelector("[data-rules-export]");
        const cue = overlay.querySelector("[data-rules-download-cue]");
        if (button) {
            button.classList.add("slls-bpa-rule-download-needed");
            button.title = "Download your changed rules for future use";
            button.setAttribute("aria-label", button.title);
        }
        if (cue) cue.classList.add("show");
    }
    function markRulesExported() {
        rulesNeedExport = false;
        const button = overlay.querySelector("[data-rules-export]");
        const cue = overlay.querySelector("[data-rules-download-cue]");
        if (button) {
            button.classList.remove("slls-bpa-rule-download-needed");
            button.title = "Export the current ruleset as a .json file";
            button.setAttribute("aria-label", button.title);
        }
        if (cue) cue.classList.remove("show");
    }
    model.on("change:rules", () => {
        // A ruleset change is only recorded once the backend has adopted it.
        if (pendingRulesetChange) {
            rulesetRef = pendingRulesetChange.ruleset;
            if (pendingRulesetChange.history) {
                ruleHistory.push({
                    time: new Date(),
                    label: pendingRulesetChange.history.label,
                    state: pendingRulesetChange.history.state,
                });
                ruleRedoStack.length = 0;
            }
            pendingRulesetChange = null;
            renderHistoryList();
        }
        refreshRuleList();
    });
    model.on("change:import_issues", () => {
        // A rejected ruleset changed nothing, so it never enters the history.
        if ((model.get("import_issues") || {}).kind === "error") {
            pendingRulesetChange = null;
        }
        if (activeIssuesRender && overlay.classList.contains("show")) {
            activeIssuesRender();
        }
    });

    // ------------------------------------------------------------------
    // Rule change history
    // ------------------------------------------------------------------
    function ruleStateSnapshot() {
        return { disabled: [...disabledRules], ruleset: rulesetRef };
    }
    // Records a change which is applied entirely in the browser (a rule toggled
    // on or off); ruleset changes are recorded when the backend confirms them.
    function recordRuleChange(label) {
        ruleHistory.push({ time: new Date(), label, state: ruleStateSnapshot() });
        // A new change invalidates anything that was undone.
        ruleRedoStack.length = 0;
        renderHistoryList();
    }
    function applyRuleState(state) {
        disabledRules.clear();
        for (const id of state.disabled) disabledRules.add(id);
        renderMainRuleCount();
    }
    // Restores a snapshot, asking the backend to reinstate the ruleset when the
    // ruleset itself (not just the enabled/disabled state) changed.
    function applyRuleSnapshot(state, message) {
        applyRuleState(state);
        renderHistoryList();
        if (state.ruleset !== rulesetRef) {
            pendingRulesetChange = { ruleset: state.ruleset, history: null };
            runAction("set_ruleset", {
                source: state.ruleset.source,
                rules: state.ruleset.rules,
                disabled_rules: [...disabledRules],
                message,
            });
        } else {
            // A local toggle: nothing has to be written back, the editor just
            // returns to the other enabled/disabled state.
            model.set("status", { message, kind: "info" });
            model.save_changes();
            refreshRuleList();
        }
    }
    function undoRuleChange() {
        const entry = ruleHistory.pop();
        if (!entry) return;
        // The state being left behind is what a redo restores.
        ruleRedoStack.push({
            time: new Date(), label: entry.label, state: ruleStateSnapshot(),
        });
        markRulesChanged();
        applyRuleSnapshot(entry.state, `Undid: ${entry.label}`);
    }
    function redoRuleChange() {
        const entry = ruleRedoStack.pop();
        if (!entry) return;
        ruleHistory.push({
            time: new Date(), label: entry.label, state: ruleStateSnapshot(),
        });
        markRulesChanged();
        applyRuleSnapshot(entry.state, `Redid: ${entry.label}`);
    }
    function resetRulesToDefault() {
        const target = { source: "default", rules: null };
        pendingRulesetChange = {
            ruleset: target,
            history: { label: "Reverted to the default rules", state: ruleStateSnapshot() },
        };
        disabledRules.clear();
        markRulesChanged();
        runAction("set_ruleset", {
            source: "default",
            rules: null,
            disabled_rules: [],
            message: "Reverted to the default rules.",
        });
    }

    function closeRuleConfirm() { ruleConfirmOverlay.classList.remove("show"); }
    function openResetRulesConfirm() {
        clear(ruleConfirmOverlay);
        const modal = document.createElement("div");
        modal.className = "slls-bpa-modal slls-bpa-staged-modal";
        const heading = document.createElement("h2");
        heading.textContent = "Restore default rules?";
        modal.appendChild(heading);
        const sub = document.createElement("div");
        sub.className = "slls-bpa-modal-sub";
        sub.textContent = "This replaces the current ruleset and restores every built-in rule. You can undo this change from the rule editor.";
        modal.appendChild(sub);
        const footer = document.createElement("div");
        footer.className = "slls-bpa-modal-footer";
        const cancelBtn = makeButton("Cancel", "slls-bpa-btn-sm");
        cancelBtn.addEventListener("click", closeRuleConfirm);
        footer.appendChild(cancelBtn);
        const confirmBtn = makeButton("Restore defaults", "slls-bpa-btn-sm slls-bpa-btn-danger", ICON.reset);
        confirmBtn.addEventListener("click", () => {
            closeRuleConfirm();
            resetRulesToDefault();
        });
        footer.appendChild(confirmBtn);
        modal.appendChild(footer);
        ruleConfirmOverlay.appendChild(modal);
        ruleConfirmOverlay.classList.add("show");
    }

    function closeHistory() { historyOverlay.classList.remove("show"); }

    function renderHistoryList() {
        if (!historyOverlay.classList.contains("show")) return;
        const body = historyOverlay.querySelector("[data-history-list]");
        if (!body) return;
        clear(body);
        if (ruleHistory.length === 0) {
            const empty = document.createElement("div");
            empty.className = "slls-bpa-empty";
            empty.textContent = "No rule changes have been made yet.";
            body.appendChild(empty);
            return;
        }
        // Newest first.
        for (let i = ruleHistory.length - 1; i >= 0; i--) {
            const entry = ruleHistory[i];
            const row = document.createElement("div");
            row.className = "slls-bpa-history-row";
            const index = document.createElement("span");
            index.className = "slls-bpa-history-index";
            index.textContent = String(i + 1);
            row.appendChild(index);
            const main = document.createElement("div");
            main.className = "slls-bpa-history-main";
            const label = document.createElement("div");
            label.className = "slls-bpa-history-label";
            label.textContent = entry.label;
            main.appendChild(label);
            const time = document.createElement("div");
            time.className = "slls-bpa-history-time";
            time.textContent = entry.time.toLocaleTimeString();
            main.appendChild(time);
            row.appendChild(main);
            if (i === ruleHistory.length - 1) {
                const latest = document.createElement("span");
                latest.className = "slls-bpa-history-latest";
                latest.textContent = "Most recent";
                row.appendChild(latest);
            }
            body.appendChild(row);
        }
    }

    function openHistory() {
        clear(historyOverlay);
        const modal = document.createElement("div");
        modal.className = "slls-bpa-modal slls-bpa-staged-modal";

        const heading = document.createElement("h2");
        heading.textContent = "Rule change history";
        modal.appendChild(heading);
        const sub = document.createElement("div");
        sub.className = "slls-bpa-modal-sub";
        sub.textContent = "The changes made to the rules in this session, newest first. "
            + "Use Undo to step back through them.";
        modal.appendChild(sub);

        const body = document.createElement("div");
        body.className = "slls-bpa-staged";
        body.setAttribute("data-history-list", "");
        modal.appendChild(body);

        const footer = document.createElement("div");
        footer.className = "slls-bpa-modal-footer";
        const undoLast = makeButton("", "slls-bpa-btn-sm slls-bpa-btn-icon-sm", ICON.undo);
        const redoLast = makeButton("", "slls-bpa-btn-sm slls-bpa-btn-icon-sm", ICON.redo);
        function syncHistoryFooter() {
            undoLast.disabled = ruleHistory.length === 0;
            undoLast.title = ruleHistory.length === 0
                ? "No rule changes to undo"
                : `Undo: ${ruleHistory[ruleHistory.length - 1].label}`;
            undoLast.setAttribute("aria-label", undoLast.title);
            redoLast.disabled = ruleRedoStack.length === 0;
            redoLast.title = ruleRedoStack.length === 0
                ? "No undone rule changes to redo"
                : `Redo: ${ruleRedoStack[ruleRedoStack.length - 1].label}`;
            redoLast.setAttribute("aria-label", redoLast.title);
        }
        syncHistoryFooter();
        undoLast.addEventListener("click", () => {
            undoRuleChange();
            syncHistoryFooter();
        });
        redoLast.addEventListener("click", () => {
            redoRuleChange();
            syncHistoryFooter();
        });
        footer.appendChild(undoLast);
        footer.appendChild(redoLast);
        const closeBtn = makeButton("Close", "slls-bpa-btn-sm");
        closeBtn.addEventListener("click", closeHistory);
        footer.appendChild(closeBtn);
        modal.appendChild(footer);

        historyOverlay.appendChild(modal);
        historyOverlay.classList.add("show");
        renderHistoryList();
    }

    // Serializes the effective ruleset in the Best Practice Rules JSON format.
    const SEVERITY_CODE = { Error: 3, Warning: 2, Info: 1 };
    function rulesetEntries(rules = model.get("rules") || []) {
        return rules.map((r) => {
            // Translated rules carry their original text, which is what is exported.
            const text = r.source || r;
            const entry = {
                ID: String(r.id || "").toUpperCase(),
                Name: text.name,
                Category: text.category,
                Description: text.description || "",
                Severity: SEVERITY_CODE[r.severity] || 2,
                Scope: (r.scopes || []).join(", "),
                Expression: r.expression || "",
                Url: r.url || null,
                Enabled: !disabledRules.has(r.id),
            };
            if (r.fixExpression) entry.FixExpression = r.fixExpression;
            return entry;
        });
    }
    function exportRuleset() {
        const entries = rulesetEntries();
        const blob = new Blob([JSON.stringify(entries, null, 2)],
            { type: "application/json" });
        const url = URL.createObjectURL(blob);
        const anchor = document.createElement("a");
        anchor.href = url;
        anchor.download = "BPARules.json";
        anchor.rel = "noopener";
        anchor.style.display = "none";
        document.body.appendChild(anchor);
        anchor.click();
        // Revoking synchronously can cancel the download in embedded hosts.
        window.setTimeout(() => {
            anchor.remove();
            URL.revokeObjectURL(url);
        }, 1000);
    }

    function openRulesPanel() {
        clear(overlay);
        const modal = document.createElement("div");
        modal.className = "slls-bpa-modal slls-bpa-rule-editor-modal";

        const closeBtn = makeButton("", "slls-bpa-btn-sm slls-bpa-btn-icon-sm slls-bpa-rule-editor-close", ICON.close);
        closeBtn.title = "Close rule editor";
        closeBtn.setAttribute("aria-label", closeBtn.title);
        closeBtn.addEventListener("click", () => overlay.classList.remove("show"));
        modal.appendChild(closeBtn);

        const heading = document.createElement("h2");
        heading.appendChild(iconSpan(ICON.sliders));
        const headingText = document.createElement("span");
        headingText.textContent = "Rule Editor";
        heading.appendChild(headingText);
        modal.appendChild(heading);
        const sub = document.createElement("div");
        sub.className = "slls-bpa-modal-sub";
        sub.textContent = "Turn rules on or off. Disabled rules are skipped on the next run. "
            + "You can also import a ruleset from a .json file, or export the current one.";
        modal.appendChild(sub);

        const ruleStatus = document.createElement("div");
        ruleStatus.className = "slls-bpa-rule-status";
        ruleStatus.setAttribute("role", "status");
        ruleStatus.setAttribute("aria-live", "polite");
        modal.appendChild(ruleStatus);
        activeRuleStatus = ruleStatus;

        const bar = document.createElement("div");
        bar.className = "slls-bpa-toolbar";
        bar.style.marginBottom = "12px";
        const ruleSearchWrap = document.createElement("div");
        ruleSearchWrap.className = "slls-bpa-searchwrap";
        ruleSearchWrap.appendChild(iconSpan(ICON.search, "slls-bpa-searchicon"));
        const ruleSearch = document.createElement("input");
        ruleSearch.className = "slls-bpa-input";
        ruleSearch.type = "search";
        ruleSearch.placeholder = "Search rules\u2026";
        ruleSearch.setAttribute("aria-label", "Search rules");
        ruleSearchWrap.appendChild(ruleSearch);
        bar.appendChild(ruleSearchWrap);

        const enableAll = makeButton("Enable all", "slls-bpa-btn-sm");
        const disableAll = makeButton("Disable all", "slls-bpa-btn-sm");
        bar.appendChild(enableAll);
        bar.appendChild(disableAll);

        const resetBtn = makeButton("", "slls-bpa-btn-sm slls-bpa-btn-icon-sm", ICON.reset);
        resetBtn.title = "Restore the default rules (discards any imported ruleset)";
        resetBtn.setAttribute("aria-label", resetBtn.title);
        resetBtn.addEventListener("click", openResetRulesConfirm);
        bar.appendChild(resetBtn);

        const undoBtn = makeButton("", "slls-bpa-btn-sm slls-bpa-btn-icon-sm", ICON.undo);
        undoBtn.title = "Undo the last rule change";
        undoBtn.setAttribute("aria-label", undoBtn.title);
        undoBtn.addEventListener("click", () => undoRuleChange());
        bar.appendChild(undoBtn);

        const redoBtn = makeButton("", "slls-bpa-btn-sm slls-bpa-btn-icon-sm", ICON.redo);
        redoBtn.title = "Redo the last undone rule change";
        redoBtn.setAttribute("aria-label", redoBtn.title);
        redoBtn.addEventListener("click", () => redoRuleChange());
        bar.appendChild(redoBtn);

        const historyBtn = makeButton("", "slls-bpa-btn-sm slls-bpa-btn-icon-sm", ICON.history);
        historyBtn.title = "Show the rule change history";
        historyBtn.setAttribute("aria-label", historyBtn.title);
        historyBtn.addEventListener("click", () => openHistory());
        bar.appendChild(historyBtn);

        function renderRuleCtrls() {
            undoBtn.disabled = ruleHistory.length === 0;
            undoBtn.title = ruleHistory.length === 0
                ? "No rule changes to undo"
                : `Undo: ${ruleHistory[ruleHistory.length - 1].label}`;
            redoBtn.disabled = ruleRedoStack.length === 0;
            redoBtn.title = ruleRedoStack.length === 0
                ? "No undone rule changes to redo"
                : `Redo: ${ruleRedoStack[ruleRedoStack.length - 1].label}`;
            historyBtn.title = ruleHistory.length === 0
                ? "Show the rule change history (no changes yet)"
                : `Show the rule change history (${plural(ruleHistory.length, "change")})`;
        }

        // ---- Import / export the ruleset as .json ----
        const fileInput = document.createElement("input");
        fileInput.type = "file";
        fileInput.accept = "application/json,.json";
        fileInput.style.display = "none";
        fileInput.addEventListener("change", () => {
            const file = fileInput.files && fileInput.files[0];
            if (!file) return;
            file.text().then((text) => {
                let parsed;
                try {
                    parsed = JSON.parse(text);
                } catch (e) {
                    setIssues("error", "The file is not valid JSON.",
                        [String((e && e.message) || e)]);
                    model.set("status", {
                        message: "The file is not valid JSON.", kind: "error" });
                    model.save_changes();
                    return;
                }
                // The panel stays open: the list re-renders once the imported
                // ruleset arrives, and any problems are reported above it.
                setIssues("", "", []);
                pendingRulesetChange = {
                    ruleset: { source: "custom", rules: parsed },
                    history: {
                        label: `Imported the ruleset "${file.name}"`,
                        state: ruleStateSnapshot(),
                    },
                };
                runAction("import_rules", { rules: parsed });
            }).catch(() => {
                setIssues("error", "The file could not be read.", []);
                model.set("status", { message: "The file could not be read.", kind: "error" });
                model.save_changes();
            });
            fileInput.value = "";
        });
        bar.appendChild(fileInput);

        const importBtn = makeButton("", "slls-bpa-btn-sm slls-bpa-btn-icon-sm", ICON.upload);
        importBtn.title = "Import a ruleset from a .json file";
        importBtn.setAttribute("aria-label", importBtn.title);
        importBtn.addEventListener("click", () => fileInput.click());
        bar.appendChild(importBtn);

        const exportBtn = makeButton("", "slls-bpa-btn-sm slls-bpa-btn-icon-sm", ICON.download);
        exportBtn.setAttribute("data-rules-export", "");
        exportBtn.classList.toggle("slls-bpa-rule-download-needed", rulesNeedExport);
        exportBtn.title = rulesNeedExport
            ? "Download your changed rules for future use"
            : "Export the current ruleset as a .json file";
        exportBtn.setAttribute("aria-label", exportBtn.title);
        exportBtn.addEventListener("click", () => {
            exportRuleset();
            markRulesExported();
        });
        bar.appendChild(exportBtn);

        // Embedded, the rule language is chosen here rather than above the
        // violations.
        if (EMBEDDED) {
            langWrap.classList.add("slls-bpa-rule-editor-lang");
            bar.appendChild(langWrap);
        }

        modal.appendChild(bar);

        const downloadCue = document.createElement("div");
        downloadCue.className = `slls-bpa-rule-download-cue${rulesNeedExport ? " show" : ""}`;
        downloadCue.setAttribute("data-rules-download-cue", "");
        downloadCue.appendChild(iconSpan(ICON.download));
        const downloadCueText = document.createElement("span");
        downloadCueText.textContent = "Rules have changed. Use the highlighted Download rules button to save them for future use.";
        downloadCue.appendChild(downloadCueText);
        modal.appendChild(downloadCue);

        // Problems found in an imported ruleset, so they can be corrected in the file.
        const issuesBox = document.createElement("div");
        issuesBox.className = "slls-bpa-issues";
        modal.appendChild(issuesBox);

        function renderIssues() {
            clear(issuesBox);
            const issues = model.get("import_issues") || {};
            const items = issues.items || [];
            if (items.length === 0 && !issues.title) {
                issuesBox.className = "slls-bpa-issues";
                return;
            }
            const kind = issues.kind === "error" ? "error" : "warning";
            issuesBox.className = `slls-bpa-issues show ${kind}`;

            const head = document.createElement("div");
            head.className = "slls-bpa-issues-head";
            head.appendChild(iconSpan(kind === "error" ? ICON.error : ICON.alert));
            const title = document.createElement("span");
            title.className = "slls-bpa-issues-title";
            title.textContent = issues.title
                || "The ruleset reported some problems.";
            head.appendChild(title);
            const dismiss = document.createElement("button");
            dismiss.type = "button";
            dismiss.className = "slls-bpa-issues-dismiss";
            dismiss.innerHTML = ICON.close;
            dismiss.title = "Dismiss";
            dismiss.setAttribute("aria-label", "Dismiss the reported problems");
            dismiss.addEventListener("click", () => setIssues("", "", []));
            head.appendChild(dismiss);
            issuesBox.appendChild(head);

            if (items.length > 0) {
                const list = document.createElement("ul");
                list.className = "slls-bpa-issues-list";
                for (const item of items) {
                    const li = document.createElement("li");
                    li.textContent = item;
                    list.appendChild(li);
                }
                issuesBox.appendChild(list);
            }
        }

        function setIssues(kind, title, items) {
            model.set("import_issues",
                items.length === 0 && !title ? {} : { kind, title, items });
            model.save_changes();
            renderIssues();
        }

        const countLine = document.createElement("div");
        countLine.className = "slls-bpa-rule-count";
        modal.appendChild(countLine);

        const list = document.createElement("div");
        list.className = "slls-bpa-rulelist";
        modal.appendChild(list);

        // The number of rules currently passing the search filter.
        let shownCount = 0;

        function renderRuleCount() {
            const rules = model.get("rules") || [];
            if (rules.length === 0) {
                countLine.textContent = "";
                return;
            }
            const enabled = rules.filter((r) => !disabledRules.has(r.id)).length;
            const scope = shownCount === rules.length
                ? plural(rules.length, "rule")
                : `${shownCount} of ${plural(rules.length, "rule")} shown`;
            countLine.textContent = `${scope} \u2022 ${enabled} enabled`;
        }

        function renderRuleList() {
            clear(list);
            const term = ruleSearch.value.trim().toLowerCase();
            const rules = model.get("rules") || [];
            if (rules.length === 0) {
                // The catalog is fetched the first time the editor is opened.
                shownCount = 0;
                renderRuleCount();
                const empty = document.createElement("div");
                empty.className = "slls-bpa-empty";
                empty.textContent = "Loading rules\u2026";
                list.appendChild(empty);
                return;
            }
            const shown = rules.filter((r) =>
                !term
                || r.name.toLowerCase().includes(term)
                || r.category.toLowerCase().includes(term));
            shownCount = shown.length;
            renderRuleCount();
            if (shown.length === 0) {
                const empty = document.createElement("div");
                empty.className = "slls-bpa-empty";
                empty.textContent = "No rules match the search.";
                list.appendChild(empty);
                return;
            }
            for (const rule of shown) {
                const row = document.createElement("div");
                row.className = "slls-bpa-rule";

                const toggleLabel = document.createElement("label");
                toggleLabel.className = "slls-bpa-switch";
                toggleLabel.title = `Enable or disable "${rule.name}"`;
                const box = document.createElement("input");
                box.type = "checkbox";
                box.checked = !disabledRules.has(rule.id);
                box.setAttribute("aria-label", `Enable ${rule.name}`);
                box.addEventListener("change", () => {
                    recordRuleChange(
                        `${box.checked ? "Enabled" : "Disabled"} "${rule.name}"`);
                    if (box.checked) disabledRules.delete(rule.id);
                    else disabledRules.add(rule.id);
                    markRulesChanged();
                    renderRuleCount();
                    renderRuleCtrls();
                });
                toggleLabel.appendChild(box);
                toggleLabel.appendChild(document.createElement("i"));
                row.appendChild(toggleLabel);

                const body = document.createElement("div");
                body.className = "slls-bpa-rule-body";
                const name = document.createElement("div");
                name.className = "slls-bpa-rule-name";
                name.appendChild(iconSpan(
                    severityIcon(rule.severity), severityClass(rule.severity), severityTitle(rule.severity)));
                const nameText = document.createElement("span");
                nameText.textContent = rule.name;
                name.appendChild(nameText);
                if (rule.fixable) {
                    // Mirrors the "Apply fix" button shown on a violation group.
                    const badge = document.createElement("span");
                    badge.className = "slls-bpa-fix-badge";
                    badge.appendChild(iconSpan(ICON.wand));
                    const badgeText = document.createElement("span");
                    badgeText.textContent = tr("apply_fix", "Apply fix");
                    badge.appendChild(badgeText);
                    badge.title = "This rule can be fixed automatically";
                    name.appendChild(badge);
                }
                body.appendChild(name);
                const meta = document.createElement("div");
                meta.className = "slls-bpa-rule-meta";
                meta.textContent = `${rule.category} \u2022 ${tr(rule.severity, rule.severity)} \u2022 ${rule.scopes.join(", ")}`;
                body.appendChild(meta);
                if (rule.description) {
                    const desc = document.createElement("div");
                    desc.className = "slls-bpa-rule-desc";
                    desc.textContent = rule.description;
                    body.appendChild(desc);
                }
                if (rule.expression || rule.fixExpression) {
                    // The code behind a rule is long, so it stays collapsed until asked for.
                    const isOpen = expandedRuleExprs.has(rule.id);
                    const toggle = document.createElement("button");
                    toggle.type = "button";
                    toggle.className = "slls-bpa-rule-exprtoggle";
                    toggle.setAttribute("aria-expanded", String(isOpen));
                    const caret = iconSpan(ICON.caret, `slls-bpa-caret${isOpen ? " open" : ""}`);
                    toggle.appendChild(caret);
                    const toggleText = document.createElement("span");
                    toggleText.textContent = isOpen ? "Hide expression" : "Show expression";
                    toggle.appendChild(toggleText);
                    body.appendChild(toggle);

                    const exprWrap = document.createElement("div");
                    exprWrap.hidden = !isOpen;
                    if (rule.expression) {
                        exprWrap.appendChild(codeBlock(
                            rule.expression, "slls-bpa-rule-expr", "What this rule checks", ICON.code));
                    }
                    if (rule.fixExpression) {
                        exprWrap.appendChild(codeBlock(
                            rule.fixExpression,
                            "slls-bpa-rule-expr slls-bpa-rule-fixexpr",
                            "What the automatic fix does",
                            ICON.wand));
                    }
                    body.appendChild(exprWrap);

                    toggle.addEventListener("click", () => {
                        const open = !expandedRuleExprs.has(rule.id);
                        if (open) expandedRuleExprs.add(rule.id);
                        else expandedRuleExprs.delete(rule.id);
                        exprWrap.hidden = !open;
                        caret.classList.toggle("open", open);
                        toggle.setAttribute("aria-expanded", String(open));
                        toggleText.textContent = open ? "Hide expression" : "Show expression";
                    });
                }
                row.appendChild(body);
                const deleteBtn = makeButton("", "slls-bpa-btn-sm slls-bpa-btn-icon-sm slls-bpa-rule-delete", ICON.trash);
                deleteBtn.disabled = (model.get("rules") || []).length <= 1;
                deleteBtn.title = deleteBtn.disabled
                    ? "At least one rule must remain"
                    : `Delete "${rule.name}"`;
                deleteBtn.setAttribute("aria-label", deleteBtn.title);
                deleteBtn.addEventListener("click", () => {
                    const remaining = (model.get("rules") || []).filter((item) => item.id !== rule.id);
                    pendingRulesetChange = {
                        ruleset: { source: "custom", rules: rulesetEntries(remaining) },
                        history: { label: `Deleted "${rule.name}"`, state: ruleStateSnapshot() },
                    };
                    disabledRules.delete(rule.id);
                    markRulesChanged();
                    runAction("set_ruleset", {
                        source: "custom",
                        rules: pendingRulesetChange.ruleset.rules,
                        disabled_rules: [...disabledRules],
                        silent: true,
                    });
                });
                row.appendChild(deleteBtn);
                list.appendChild(row);
            }
        }

        ruleSearch.addEventListener("input", renderRuleList);
        enableAll.addEventListener("click", () => {
            if (disabledRules.size === 0) return;
            recordRuleChange("Enabled all rules");
            disabledRules.clear();
            markRulesChanged();
            renderRuleList();
        });
        disableAll.addEventListener("click", () => {
            const rules = model.get("rules") || [];
            if (rules.length > 0 && rules.every((r) => disabledRules.has(r.id))) return;
            recordRuleChange("Disabled all rules");
            for (const r of rules) disabledRules.add(r.id);
            markRulesChanged();
            renderRuleList();
        });

        const footer = document.createElement("div");
        footer.className = "slls-bpa-modal-footer";
        const applyBtn = makeButton("Save and re-run", "slls-bpa-btn-primary", ICON.play);
        applyBtn.addEventListener("click", () => {
            model.set("disabled_rules", [...disabledRules]);
            model.save_changes();
            overlay.classList.remove("show");
            if (model.get("screen") !== "select") rerun();
        });
        footer.appendChild(applyBtn);
        modal.appendChild(footer);

        overlay.appendChild(modal);
        overlay.classList.add("show");
        activeRuleListRender = renderRuleList;
        activeIssuesRender = renderIssues;
        activeRuleCtrlsRender = renderRuleCtrls;
        renderIssues();
        renderRuleCtrls();
        renderRuleList();
        // The catalog is loaded on demand, so ask for it the first time.
        if ((model.get("rules") || []).length === 0) runAction("load_rules", {});
    }

    // ------------------------------------------------------------------
    // Screen switching
    // ------------------------------------------------------------------
    function renderScreen() {
        const screen = model.get("screen") || "select";
        selectScreen.classList.toggle("show", screen === "select");
        resultsScreen.classList.toggle("show", screen === "results");
        bulkScreen.classList.toggle("show", screen === "bulk");
        changeModelBtn.style.display = screen === "select" ? "none" : "";
        rerunBtn.style.display = screen === "select" && !EMBEDDED ? "none" : "";

        if (screen === "select") {
            subtitle.textContent = "Scan semantic models against the best practice rules.";
            closeBulkDetail();
        } else if (screen === "bulk") {
            const n = (model.get("bulk_results") || []).length;
            subtitle.textContent = `${plural(n, "semantic model")} analyzed`;
            renderBulk();
        } else {
            closeBulkDetail();
            subtitle.innerHTML =
                `<b>${escapeHtml(model.get("dataset_name") || "")}</b>` +
                `<span class="slls-bpa-sep">\u2022</span>${escapeHtml(model.get("workspace_name") || "")}`;
            renderResults();
        }
    }

    function escapeHtml(s) {
        return String(s ?? "").replace(/[&<>"']/g, (c) => ({
            "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"
        }[c]));
    }

    // Expanded rules and the category filter are keyed by rule id / English
    // category, so they survive a language switch as-is. Staged fixes are keyed
    // by the displayed rule name and are relabelled with the new translation.
    function allViolations() {
        const all = [...(model.get("violations") || [])];
        for (const r of (model.get("bulk_results") || [])) all.push(...(r.violations || []));
        return all;
    }
    function relabelAfterLanguageChange() {
        const nameOf = new Map();
        for (const rule of (model.get("rules") || [])) nameOf.set(rule.id, rule.name);
        for (const v of allViolations()) nameOf.set(v.ruleId, v.ruleName);
        fixRule = null;
        fixSelected.clear();
        if (stagedFixes.size > 0) {
            const staged = [...stagedFixes.values()];
            stagedFixes.clear();
            for (const fix of staged) {
                if (fix.rule_id && nameOf.has(fix.rule_id)) fix.rule_name = nameOf.get(fix.rule_id);
                stagedFixes.set(stagedKey(fix.dataset_id, fix.rule_name, fix.object_name), fix);
            }
            renderStaged();
        }
        if (model.get("screen") !== "bulk") activeViolations = model.get("violations") || [];
        renderScreen();
    }
    model.on("change:language", () => {
        renderLanguage();
        relabelAfterLanguageChange();
    });

    model.on("change:violations", () => {
        if (model.get("screen") !== "bulk") {
            activeViolations = model.get("violations") || [];
            if (model.get("screen") === "results") renderResults();
        }
    });
    model.on("change:bulk_results", () => {
        if (model.get("screen") === "bulk") renderBulk();
    });
    model.on("change:fix_preview", () => {
        const preview = model.get("fix_preview") || {};
        if (preview.ruleName && preview.ruleName === fixRule) {
            fixSelected.clear();
            for (const item of (preview.items || [])) {
                if (!isStaged(preview.ruleName, item.objectName)) {
                    fixSelected.add(item.objectName);
                }
            }
        }
        refreshViolations();
    });
    model.on("change:screen", renderScreen);
    model.on("change:render_token", () => {
        // Embedded, a new analysis reflects the saved model, so violations hidden
        // because their fix was staged in the host are shown again.
        if (EMBEDDED && stagedFixes.size > 0) stagedFixes.clear();
        // A completed scan always refreshes the view, even when the resulting
        // violation list happens to be identical to the previous one.
        if (model.get("screen") === "bulk") {
            closeBulkDetail();
        } else {
            activeViolations = model.get("violations") || [];
        }
        renderScreen();
    });
    model.on("change:disabled_rules", () => {
        // An imported ruleset brings its own enabled/disabled state, and the scans
        // are driven from the local set, so it has to follow.
        disabledRules.clear();
        for (const id of (model.get("disabled_rules") || [])) disabledRules.add(id);
        refreshRuleList();
    });

    renderWorkspaces();
    renderDatasets();
    updateSelectState();
    renderBusy();
    renderProgress();
    renderStaged();
    activeViolations = model.get("violations") || [];
    renderScreen();

    // The workspace / semantic model lists are fetched after this first render
    // (through the run/observe channel) so that the widget appears immediately
    // instead of waiting for the tenant workspace list.
    // The rules are part of the initial state; they are requested along with
    // the lists only if they did not arrive. One action is sent, as two sent
    // back-to-back can be merged into one by the widget messaging.
    const needRules = (model.get("rules") || []).length === 0;
    if (!EMBEDDED && (model.get("workspaces") || []).length === 0) {
        runAction("load_lists", {
            workspace_id: model.get("workspace_id") || "",
            include_rules: needRules,
        });
    } else if (needRules) {
        runAction("load_rules", {});
    }
}
export default { render };
"""


_WIDGET_JS = (
    _WIDGET_JS.replace(
        "__SLLS_ATTRIBUTION__",
        _ui_render_attribution_html(
            extra_links=[
                (
                    "Best Practice Rules",
                    "https://github.com/microsoft/Analysis-Services/tree/master/BestPracticeRules",
                )
            ]
        ),
    )
    .replace("__SLLS_ICON_SHIELD_CHECK__", _UI_ICONS["shield_check"])
    .replace(
        "__SLLS_ICON_BEST_PRACTICE_ANALYZER__", _UI_ICONS["best_practice_analyzer"]
    )
    .replace("__SLLS_ICON_GLOBE__", _UI_ICONS["globe"])
    .replace("__SLLS_ICON_SUN__", _UI_ICONS["sun"])
    .replace("__SLLS_ICON_MOON__", _UI_ICONS["moon"])
    .replace("__SLLS_ICON_SWAP__", _UI_ICONS["swap"])
    .replace("__SLLS_ICON_REFRESH__", _UI_ICONS["refresh"])
    .replace("__SLLS_ICON_SEARCH__", _UI_ICONS["search"])
    .replace("__SLLS_ICON_WAND__", _UI_ICONS["wand"])
    .replace("__SLLS_ICON_EYE_OFF__", _UI_ICONS["eye_off"])
    .replace("__SLLS_ICON_EYE__", _UI_ICONS["eye"])
    .replace("__SLLS_ICON_SAVE__", _UI_ICONS["save"])
    .replace("__SLLS_ICON_UNDO__", _UI_ICONS["undo"])
    .replace("__SLLS_ICON_REDO__", _UI_ICONS["redo"])
    .replace("__SLLS_ICON_HISTORY__", _UI_ICONS["history"])
    .replace("__SLLS_ICON_RESET__", _UI_ICONS["reset"])
    .replace("__SLLS_ICON_UPLOAD__", _UI_ICONS["upload"])
    .replace("__SLLS_ICON_DOWNLOAD__", _UI_ICONS["download"])
    .replace("__SLLS_ICON_TRASH__", _UI_ICONS["trash"])
    .replace("__SLLS_ICON_INFO__", _UI_ICONS["info"])
    .replace("__SLLS_ICON_ALERT__", _UI_ICONS["alert"])
    .replace("__SLLS_ICON_ERROR_CIRCLE__", _UI_ICONS["error_circle"])
    .replace("__SLLS_ICON_CHECK_CIRCLE__", _UI_ICONS["check_circle"])
    .replace("__SLLS_ICON_EXTERNAL_LINK__", _UI_ICONS["external_link"])
    .replace("__SLLS_ICON_CLOSE__", _UI_ICONS["close"])
    .replace("__SLLS_ICON_CARET_RIGHT__", _UI_ICONS["caret_right"])
    .replace("__SLLS_ICON_CHECK__", _UI_ICONS["check"])
    .replace("__SLLS_ICON_PLAY__", _UI_ICONS["play"])
    .replace("__SLLS_ICON_SETTINGS__", _UI_ICONS["settings"])
    .replace("__SLLS_ICON_SLIDERS__", _UI_ICONS["sliders"])
    .replace("__SLLS_ICON_ACTIVITY__", _UI_ICONS["activity"])
    .replace("__SLLS_ICON_CODE__", _UI_ICONS["code"])
    .replace("__SLLS_ICON_PENCIL__", _UI_ICONS["pencil"])
    .replace("__SLLS_ICON_TEXT_TYPE__", _UI_ICONS["text_type"])
    .replace("__SLLS_ICON_EXPAND_ROWS__", _UI_ICONS["expand_rows"])
    .replace("__SLLS_ICON_COLLAPSE_ROWS__", _UI_ICONS["collapse_rows"])
    .replace("__SLLS_ICON_FULLSCREEN__", _UI_ICONS["fullscreen"])
    .replace("__SLLS_ICON_FULLSCREEN_EXIT__", _UI_ICONS["fullscreen_exit"])
)
_WIDGET_JS = _ui_tool_info_js("bpa") + _WIDGET_JS


def _language_options(current: Optional[str] = None) -> list[dict]:
    """
    The options of the language picker: English followed by the languages with
    bundled rule translations. A language passed to :func:`bpa` which is not one of
    them is listed too, so the picker reflects the text on screen.
    """

    from sempy_labs.semantic_model._bpa_engine import supported_languages

    languages = supported_languages()
    options = [{"value": "", "label": "English"}]
    options.extend(
        {"value": code, "label": f"{name} ({code})"}
        for code, name in sorted(languages.items(), key=lambda x: (x[1], x[0]))
    )
    if current and current not in languages:
        options.append({"value": current, "label": current})

    return options


def _bpa_traits(traitlets) -> dict:
    """
    The analyzer's synced traits, except ``dark_mode`` (which a host widget may
    share with the analyzer).
    """

    return {
        "screen": traitlets.Unicode("select").tag(sync=True),
        "workspaces": traitlets.List().tag(sync=True),
        "datasets": traitlets.List().tag(sync=True),
        "workspace_datasets": traitlets.Dict().tag(sync=True),
        "workspace_id": traitlets.Unicode("").tag(sync=True),
        "workspace_name": traitlets.Unicode("").tag(sync=True),
        "dataset_id": traitlets.Unicode("").tag(sync=True),
        "dataset_name": traitlets.Unicode("").tag(sync=True),
        "rules": traitlets.List().tag(sync=True),
        "disabled_rules": traitlets.List().tag(sync=True),
        "import_issues": traitlets.Dict().tag(sync=True),
        "violations": traitlets.List().tag(sync=True),
        "bulk_results": traitlets.List().tag(sync=True),
        "fix_preview": traitlets.Dict().tag(sync=True),
        "progress": traitlets.Dict().tag(sync=True),
        "render_token": traitlets.Int(0).tag(sync=True),
        "max_bulk_models": traitlets.Int(_MAX_BULK_MODELS).tag(sync=True),
        "status": traitlets.Dict().tag(sync=True),
        "pending_action": traitlets.Dict().tag(sync=True),
        "run": traitlets.Int(0).tag(sync=True),
        "busy": traitlets.Bool(False).tag(sync=True),
        "language": traitlets.Unicode("").tag(sync=True),
        "languages": traitlets.List().tag(sync=True),
        "ui_strings": traitlets.Dict().tag(sync=True),
    }


def _bpa_core(rules, check_dependencies: bool, extended: bool, language):
    """
    The analyzer's rules, translation and scanning, shared by the user interface
    and the dataframe / export path.
    """

    import pandas as pd
    import threading
    from types import SimpleNamespace

    from sempy_labs.semantic_model._bpa_engine import (
        RuleTranslator,
        normalize_rules,
        resolve_language,
        rules_payload,
        scan_model,
    )

    translator = RuleTranslator(resolve_language(language))

    # `sempy_labs.tom`, the rules module and the dependency graph all pull in the
    # Analysis Services client, which is slow to initialize. They are imported at
    # the point of use so that displaying the analyzer stays fast.
    def _connect(dataset_id, workspace_id, readonly):
        from sempy_labs.tom import connect_semantic_model

        return connect_semantic_model(
            dataset=dataset_id, workspace=workspace_id, readonly=readonly
        )

    _DEPENDENCY_COLUMNS = [
        "Table Name",
        "Object Name",
        "Object Type",
        "Expression",
        "Referenced Table",
        "Referenced Object",
        "Referenced Object Type",
        "Full Object Name",
        "Referenced Full Object Name",
        "Parent Node",
    ]

    # The active ruleset. A dataframe is used as-is; JSON entries are matched to the
    # built-in rules (which supply the logic) each time the defaults are rebuilt.
    # "initial" keeps whatever was supplied to the function so that an undo in the
    # rule editor can restore it.
    ruleset = {"custom": rules, "initial": rules}

    def _default_rules(workspace_id, dataset_id):
        """Builds the built-in rules, optionally including the calc-dependency graph."""

        from sempy_labs._model_bpa_rules import model_bpa_rules

        dependencies = pd.DataFrame(columns=_DEPENDENCY_COLUMNS)
        if check_dependencies and workspace_id and dataset_id:
            try:
                from sempy_labs._model_dependencies import get_model_calc_dependencies

                dependencies = get_model_calc_dependencies(
                    dataset=dataset_id, workspace=workspace_id
                )
            except Exception:
                # Dependency discovery is unavailable on shared capacities.
                pass

        return model_bpa_rules(dependencies=dependencies)

    def _build_rules(workspace_id, dataset_id):
        defaults = _default_rules(workspace_id, dataset_id)
        return normalize_rules(ruleset["custom"], defaults)

    # Building the catalog is cheap: the rule predicates only load the Analysis
    # Services client once they are evaluated.
    _catalog_cache = {}
    _catalog_lock = threading.Lock()

    def _catalog():
        if "value" not in _catalog_cache:
            with _catalog_lock:
                if "value" not in _catalog_cache:
                    _catalog_cache["value"] = _default_rules(None, None)
        return _catalog_cache["value"]

    # Per-model rules, cached so that scanning, previewing and applying a fix for
    # the same model do not rebuild the (expensive) calc-dependency graph.
    rules_cache = {}

    def _rules_for(workspace_id, dataset_id):
        key = (str(workspace_id or ""), str(dataset_id or ""))
        rules = rules_cache.get(key)
        if rules is None:
            rules = _build_rules(workspace_id, dataset_id)
            rules_cache[key] = rules
        return rules

    def _translation_defaults(rules=None):
        """
        The built-in rules whose bundled translations may be used. ``rules`` are the
        rules in effect; when they are the built-in rules they are used directly
        instead of building the catalog.
        """

        import sempy_labs._icons as icons

        if translator.language not in icons.language_map:
            return None
        if ruleset["custom"] is None and rules is not None:
            return rules
        return _catalog()

    def _rules_payload(rules):
        return translator.localize_payload(
            rules_payload(rules), _translation_defaults(rules)
        )

    def _scan(workspace_id, dataset_id, disabled_rules):
        rules = _rules_for(workspace_id, dataset_id)
        with _connect(dataset_id, workspace_id, True) as tom:
            # The connection is read-only, so the annotations are never saved.
            if extended:
                tom.set_vertipaq_annotations()
            violations = scan_model(tom, rules, disabled_rules)
        return translator.localize_violations(violations, _translation_defaults(rules))

    return SimpleNamespace(
        translator=translator,
        ruleset=ruleset,
        rules_cache=rules_cache,
        extended=extended,
        connect=_connect,
        catalog=_catalog,
        rules_for=_rules_for,
        translation_defaults=_translation_defaults,
        rules_payload=_rules_payload,
        scan=_scan,
    )


def _bpa_attach(
    widget,
    core,
    rules=None,
    workspace_id: str = "",
    workspace_name: str = "",
    dataset_id: str = "",
    dataset_name: str = "",
):
    """
    Runs the analyzer's kernel side against ``widget``: the analyzer's own widget,
    or a host widget's prefixed copies of its traits (see :func:`_bpa_traits`).
    Sets the initial state, which must happen before the widget is displayed.

    Returns
    -------
    tuple
        The ``run`` trait observer which handles the frontend's actions, and a
        function pointing the analyzer at another semantic model.
    """

    import collections
    import threading
    import time

    import pandas as pd

    from sempy_labs.semantic_model._bpa_engine import (
        ModelScan,
        apply_fixes,
        normalize_rules,
        parse_rules_json,
        preview_fixes,
        validate_rules_json,
    )
    from sempy_labs.semantic_model._bpa_ui_strings import ui_strings

    translator = core.translator
    ruleset = core.ruleset
    rules_cache = core.rules_cache
    extended = core.extended
    _connect = core.connect
    _catalog = core.catalog
    _rules_for = core.rules_for
    _translation_defaults = core.translation_defaults
    _rules_payload = core.rules_payload
    _scan = core.scan
    initial_ws_id = workspace_id
    initial_ws_name = workspace_name

    def _list_workspaces_payload():
        return _list_picker_workspaces(initial_ws_id, initial_ws_name)

    def _list_datasets_payload(workspace_id):
        return _list_picker_datasets(workspace_id)

    # Rule metadata for the rule editor and the rule count. It is cheap to build,
    # so it is part of the initial widget state: an update sent while the widget
    # is first rendering can be lost on some hosts.
    _initial_disabled = []
    if rules is None:
        try:
            _initial_rules = _rules_payload(normalize_rules(None, _catalog()))
        except Exception:
            # Loaded on demand instead (see the "load_rules" action).
            _initial_rules = []
    elif isinstance(rules, pd.DataFrame):
        _initial_rules = _rules_payload(rules)
    else:
        # A custom ruleset has to be matched against the built-in rules up front,
        # otherwise the rules it disables would not be known to the first scan.
        import sempy_labs._icons as icons

        _entries = rules if isinstance(rules, list) else (rules.get("rules") or [])
        _errors, _warnings = validate_rules_json(_entries, _catalog())
        _problems = _errors + _warnings
        if _problems:
            raise ValueError(
                f"{icons.red_dot} The 'rules' parameter is not a valid ruleset and "
                "was not used:\n- " + "\n- ".join(_problems)
            )
        _, _initial_disabled = parse_rules_json(_entries, _catalog())
        _initial_rules = _rules_payload(normalize_rules(ruleset["custom"], _catalog()))

    widget.workspace_id = workspace_id
    widget.workspace_name = workspace_name
    widget.dataset_id = dataset_id
    widget.dataset_name = dataset_name
    widget.rules = _initial_rules
    widget.disabled_rules = _initial_disabled
    widget.language = translator.language or ""
    widget.languages = _language_options(translator.language)
    widget.ui_strings = ui_strings(translator.language)

    def _handle_load_rules(payload):
        if widget.rules:
            # Resent, so a frontend which missed the rules receives them.
            widget.send_state("rules")
            return
        widget.rules = _rules_payload(normalize_rules(ruleset["custom"], _catalog()))

    def _handle_list_datasets(payload):
        widget.datasets = _list_datasets_payload(payload.get("workspace_id"))

    def _handle_load_lists(payload):
        """Initial (deferred) load of the workspace and semantic model lists."""

        if payload.get("include_rules"):
            try:
                _handle_load_rules(payload)
            except Exception:
                # Reported when the rule editor asks for them again.
                pass
        workspace_id = str(payload.get("workspace_id") or "")
        if workspace_id:
            # The current workspace and its models are published first, so a
            # model can be picked while the tenant workspace list is still
            # loading.
            widget.workspaces = [
                {"id": workspace_id, "name": str(initial_ws_name or "")}
            ]
            widget.datasets = _list_datasets_payload(workspace_id)
        widget.workspaces = _list_workspaces_payload()

    def _handle_load_workspace_datasets(payload):
        workspace_id = str(payload.get("workspace_id") or "")
        if not workspace_id:
            return
        # A new dict is assigned so the traitlet change event fires.
        loaded = dict(widget.workspace_datasets)
        loaded[workspace_id] = _list_datasets_payload(workspace_id)
        widget.workspace_datasets = loaded

    def _handle_reload_lists(payload):
        """Refetches the workspaces and the model lists currently on screen."""

        workspace_id = str(payload.get("workspace_id") or "")
        widget.workspaces = _list_workspaces_payload()
        widget.datasets = _list_datasets_payload(workspace_id) if workspace_id else []
        # Only the workspaces already expanded in the multi-model picker are
        # refetched; the rest are still loaded on demand.
        widget.workspace_datasets = {
            ws_id: _list_datasets_payload(ws_id) for ws_id in widget.workspace_datasets
        }
        widget.status = {
            "message": "Workspaces and semantic models reloaded.",
            "kind": "success",
        }

    # ------------------------------------------------------------------
    # Analyses
    # ------------------------------------------------------------------
    # An analysis is a job which the frontend advances one short step at a time
    # ("scan_step"), each step being a separate widget message. The notebook
    # handles one message at a time, so this is what lets it receive the user's
    # Cancel ("scan_cancel") while an analysis runs. The frontend names each job
    # so that a repeated or late message never touches another analysis.
    _job = {"value": None}
    _keep_alive = {"at": 0.0}

    def _keep_session_alive(force=False):
        now = time.monotonic()
        if not force and now - _keep_alive["at"] < _KEEP_ALIVE_SECONDS:
            return
        _keep_alive["at"] = now
        try:
            _reset_fabric_session_timeout()
        except Exception:
            pass

    def _publish_progress(job):
        job["seq"] += 1
        scan = job["scan"]
        widget.progress = {
            "job": job["id"],
            "seq": job["seq"],
            "bulk": job["bulk"],
            "phase": "scanning" if scan is not None else "connecting",
            "current": job["targets"][job["index"]]["dataset_name"],
            "model_index": job["index"],
            "model_total": len(job["targets"]),
            "rule_done": scan.done if scan is not None else 0,
            "rule_total": scan.total if scan is not None else 0,
        }

    def _close_connection(job):
        stack, job["stack"] = job["stack"], None
        job["scan"] = None
        if stack is not None:
            try:
                stack.close()
            except Exception:
                pass

    def _report_ended(job_id):
        ended = {"job": job_id, "ended": True}
        if widget.progress == ended:
            # Sent again: the frontend may have missed it.
            widget.send_state("progress")
        else:
            widget.progress = ended

    def _end_job(job_id):
        """Discards the analysis in progress and tells the frontend it is over."""

        job = _job["value"]
        _job["value"] = None
        if job is not None:
            _close_connection(job)
        if job_id:
            _report_ended(job_id)

    def _target_entry(target):
        return {
            "workspace_id": str(target.get("workspace_id") or ""),
            "workspace_name": str(target.get("workspace_name") or ""),
            "dataset_id": str(target.get("dataset_id") or ""),
            "dataset_name": str(target.get("dataset_name") or ""),
            "violations": [],
            "error": "",
        }

    def _start_job(payload, targets, bulk):
        previous = _job["value"]
        if previous is not None:
            _end_job(None)
        job_id = str(payload.get("job") or "")
        _job["value"] = {
            "id": job_id,
            "seq": 0,
            "bulk": bulk,
            "targets": [_target_entry(t) for t in targets],
            "disabled_rules": payload.get("disabled_rules"),
            "index": 0,
            "results": [],
            "rules": None,
            "scan": None,
            "stack": None,
        }
        _keep_session_alive(force=True)
        _publish_progress(_job["value"])

    def _connect_target(job):
        """Opens the current model and prepares its scan; the slowest step."""

        import contextlib

        entry = job["targets"][job["index"]]
        stack = contextlib.ExitStack()
        try:
            rules = _rules_for(entry["workspace_id"], entry["dataset_id"])
            tom = stack.enter_context(
                _connect(entry["dataset_id"], entry["workspace_id"], True)
            )
            # The connection is read-only, so the annotations are never saved.
            if extended:
                tom.set_vertipaq_annotations()
            job["rules"] = rules
            job["stack"] = stack
            job["scan"] = ModelScan(tom, rules, job["disabled_rules"])
        except Exception as e:
            stack.close()
            if not job["bulk"]:
                raise
            entry["error"] = f"Could not analyze this model: {e}"
            _finish_target(job)

    def _finish_target(job):
        entry = job["targets"][job["index"]]
        scan = job["scan"]
        if scan is not None:
            entry["violations"] = translator.localize_violations(
                scan.violations(), _translation_defaults(job["rules"])
            )
        _close_connection(job)
        job["results"].append(entry)
        job["index"] += 1

    def _complete_job(job, cancelled):
        # A cancelled scan keeps the violations it found before it was stopped.
        if cancelled and job["scan"] is not None and job["scan"].done > 0:
            _finish_target(job)
        _end_job(job["id"])
        results = job["results"]
        total = len(job["targets"])

        if not results:
            widget.status = {"message": "Analysis cancelled.", "kind": "info"}
            return

        if job["bulk"]:
            widget.bulk_results = results
            widget.screen = "bulk"
            widget.render_token += 1
            total_violations = sum(len(r["violations"]) for r in results)
            widget.status = {
                "message": (
                    ("Analysis cancelled after " if cancelled else "Analyzed ")
                    + f"{len(results)} of {total} semantic model(s); "
                    f"{total_violations} violation(s) found."
                ),
                "kind": "info",
            }
            return

        entry = results[0]
        widget.workspace_id = entry["workspace_id"]
        widget.workspace_name = entry["workspace_name"]
        widget.dataset_id = entry["dataset_id"]
        widget.dataset_name = entry["dataset_name"]
        widget.violations = entry["violations"]
        widget.fix_preview = {}
        widget.screen = "results"
        widget.render_token += 1
        if cancelled:
            widget.status = {
                "message": (
                    "Analysis cancelled; showing the violations found before it "
                    "was stopped."
                ),
                "kind": "info",
            }

    def _resume_job(payload):
        """
        Handles a repeated start message: the frontend resends it when no progress
        arrived in time, in case the reply was lost.
        """

        job = _job["value"]
        job_id = str(payload.get("job") or "")
        if job_id and job is not None and job["id"] == job_id:
            widget.send_state("progress")
            return True
        return False

    def _handle_run_scan(payload):
        if _resume_job(payload):
            return
        workspace_id = payload.get("workspace_id") or widget.workspace_id
        dataset_id = payload.get("dataset_id") or widget.dataset_id
        if not dataset_id:
            _end_job(str(payload.get("job") or ""))
            widget.status = {
                "message": "Select a semantic model to analyze.",
                "kind": "error",
            }
            return

        target = {
            "workspace_id": workspace_id,
            "workspace_name": payload.get("workspace_name") or widget.workspace_name,
            "dataset_id": dataset_id,
            "dataset_name": payload.get("dataset_name") or widget.dataset_name,
        }
        _start_job(payload, [target], bulk=False)

    def _handle_run_bulk(payload):
        if _resume_job(payload):
            return
        targets = payload.get("targets") or []
        if not targets:
            _end_job(str(payload.get("job") or ""))
            widget.status = {
                "message": "Add at least one semantic model to analyze.",
                "kind": "error",
            }
            return

        _start_job(payload, targets[:_MAX_BULK_MODELS], bulk=True)

    def _handle_scan_step(payload):
        job = _job["value"]
        job_id = str(payload.get("job") or "")
        if job is None or job["id"] != job_id:
            # The analysis is over (or the notebook restarted): say so, so that
            # the frontend stops waiting for it.
            if job_id:
                _report_ended(job_id)
            return
        if payload.get("seq") != job["seq"]:
            # A step which was already taken (the message was resent): the
            # progress is sent again, unchanged, in case its reply was lost.
            widget.send_state("progress")
            return

        _keep_session_alive()
        deadline = time.monotonic() + _SCAN_STEP_SECONDS
        targets = job["targets"]
        while job["index"] < len(targets):
            if job["scan"] is None:
                _connect_target(job)
                if job["scan"] is not None:
                    # Connecting is slow: report it before evaluating any rule.
                    break
            else:
                scan = job["scan"]
                # At least one rule per step, so every step makes progress.
                scan.evaluate_next_rule()
                while not scan.finished and time.monotonic() < deadline:
                    scan.evaluate_next_rule()
                if not scan.finished:
                    break
                _finish_target(job)
            if time.monotonic() >= deadline:
                break

        if job["index"] >= len(targets):
            _complete_job(job, cancelled=False)
        else:
            _publish_progress(job)

    def _handle_scan_cancel(payload):
        job = _job["value"]
        job_id = str(payload.get("job") or "")
        if job is None or job["id"] != job_id:
            if job_id:
                _report_ended(job_id)
            return
        _complete_job(job, cancelled=True)

    def _handle_preview_fix(payload):
        rule_name = payload.get("rule_name")
        if not rule_name:
            return
        workspace_id = str(payload.get("workspace_id") or widget.workspace_id)
        dataset_id = str(payload.get("dataset_id") or widget.dataset_id)
        items = []
        try:
            rules = _rules_for(workspace_id, dataset_id)
            with _connect(dataset_id, workspace_id, True) as tom:
                items = preview_fixes(
                    tom, rules, translator.source_rule_name(rule_name)
                )
        except Exception as e:
            widget.status = {
                "message": f"Could not compute the fix: {e}",
                "kind": "error",
            }
        # Always published, otherwise the panel would wait for a result forever.
        widget.fix_preview = {
            "ruleName": rule_name,
            "datasetId": dataset_id,
            "items": items,
        }

    def _handle_apply_staged_fixes(payload):
        """Applies every staged fix, grouped so each model is opened only once."""

        staged = payload.get("fixes") or []
        disabled_rules = payload.get("disabled_rules")
        if not staged:
            return

        grouped = {}
        for fix in staged:
            key = (
                str(fix.get("workspace_id") or ""),
                str(fix.get("dataset_id") or ""),
            )
            grouped.setdefault(key, {}).setdefault(
                str(fix.get("rule_name") or ""), []
            ).append(str(fix.get("object_name") or ""))

        applied = 0
        failures = []
        for (workspace_id, dataset_id), by_rule in grouped.items():
            try:
                rules = _rules_for(workspace_id, dataset_id)
                with _connect(dataset_id, workspace_id, False) as tom:
                    for rule_name, object_names in by_rule.items():
                        applied += apply_fixes(
                            tom,
                            rules,
                            translator.source_rule_name(rule_name),
                            object_names,
                        )
            except Exception as e:
                failures.append(str(e))
            finally:
                # The model changed, so its dependency graph must be rebuilt.
                rules_cache.pop((workspace_id, dataset_id), None)

        # Re-scan whatever is on screen so the violations reflect the saved model.
        if widget.screen == "bulk":
            results = [dict(r) for r in widget.bulk_results]
            for result in results:
                key = (result.get("workspace_id"), result.get("dataset_id"))
                if key not in grouped:
                    continue
                try:
                    result["violations"] = _scan(key[0], key[1], disabled_rules)
                    result["error"] = ""
                except Exception as e:
                    result["error"] = f"Could not analyze this model: {e}"
            widget.bulk_results = results
        elif widget.dataset_id:
            widget.violations = _scan(
                widget.workspace_id, widget.dataset_id, disabled_rules
            )

        widget.fix_preview = {}
        widget.render_token += 1
        if failures:
            widget.status = {
                "message": (
                    f"Applied {applied} fix(es); "
                    f"{len(failures)} model(s) failed: {'; '.join(failures)}"
                ),
                "kind": "error",
            }
        else:
            widget.status = {
                "message": (
                    f"Saved {applied} fix(es) across {len(grouped)} semantic model(s)."
                    if applied
                    else "No objects were changed."
                ),
                "kind": "success" if applied else "info",
            }

    def _handle_import_rules(payload):
        """Adopts a ruleset loaded from a .json file in the rule editor."""

        entries = payload.get("rules")
        if isinstance(entries, dict):
            entries = entries.get("rules") or []

        catalog = _catalog()
        errors, warnings = validate_rules_json(entries, catalog)
        problems = errors + warnings
        if problems:
            # An invalid ruleset is never adopted, even partially: the file has
            # to be corrected and imported again.
            count = len(problems)
            widget.import_issues = {
                "kind": "error",
                "title": (
                    f"The ruleset was not imported ({count} problem"
                    f"{'' if count == 1 else 's'} found)."
                ),
                "items": problems,
            }
            widget.status = {
                "message": (
                    "The ruleset was not imported. See the problems listed in the "
                    "rule editor."
                ),
                "kind": "error",
            }
            return

        parsed, disabled = parse_rules_json(entries, catalog)
        ruleset["custom"] = entries
        rules_cache.clear()
        widget.rules = _rules_payload(parsed)
        widget.disabled_rules = disabled
        widget.import_issues = {}
        widget.status = {
            "message": f"Loaded {len(parsed)} rule(s).",
            "kind": "success",
        }

    def _handle_set_ruleset(payload):
        """
        Replaces the active ruleset without validating it again.

        Used by the rule editor's undo and "Reset to defaults" actions, which
        restore a ruleset that was already accepted once (or the built-in rules).
        """

        source = str(payload.get("source") or "default")
        if source == "default":
            entries = None
        elif source == "initial":
            entries = ruleset["initial"]
        else:
            entries = payload.get("rules") or []

        ruleset["custom"] = entries
        rules_cache.clear()
        widget.rules = _rules_payload(normalize_rules(entries, _catalog()))
        widget.disabled_rules = [str(r) for r in (payload.get("disabled_rules") or [])]
        widget.import_issues = {}
        if not payload.get("silent"):
            widget.status = {
                "message": str(payload.get("message") or "The ruleset was restored."),
                "kind": "success",
            }

    def _handle_set_language(payload):
        """Translates the rules and violations on screen into another language."""

        previous = translator.language
        translator.language = str(payload.get("language") or "") or None
        try:
            defaults = _translation_defaults()
            rules = translator.localize_payload(list(widget.rules), defaults)
            violations = translator.localize_violations(
                list(widget.violations), defaults
            )
            bulk_results = [
                {
                    **r,
                    "violations": translator.localize_violations(
                        list(r.get("violations") or []), defaults
                    ),
                }
                for r in widget.bulk_results
            ]
        except Exception:
            translator.language = previous
            widget.language = previous or ""
            raise

        widget.rules = rules
        widget.violations = violations
        widget.bulk_results = bulk_results
        widget.fix_preview = {}
        widget.ui_strings = ui_strings(translator.language)
        # Published last: the frontend re-renders once everything is translated.
        widget.language = translator.language or ""

    handlers = {
        "set_language": _handle_set_language,
        "list_datasets": _handle_list_datasets,
        "load_lists": _handle_load_lists,
        "load_workspace_datasets": _handle_load_workspace_datasets,
        "reload_lists": _handle_reload_lists,
        "load_rules": _handle_load_rules,
        "import_rules": _handle_import_rules,
        "set_ruleset": _handle_set_ruleset,
        "run_scan": _handle_run_scan,
        "run_bulk": _handle_run_bulk,
        "preview_fix": _handle_preview_fix,
        "apply_staged_fixes": _handle_apply_staged_fixes,
        "scan_step": _handle_scan_step,
        "scan_cancel": _handle_scan_cancel,
    }

    # Lightweight lookups which fill a picker in the background: they must not
    # dim / block the user interface.
    _background_actions = {
        "load_lists",
        "list_datasets",
        "load_workspace_datasets",
        "load_rules",
    }
    _job_actions = {"run_scan", "run_bulk", "scan_step", "scan_cancel"}

    def _dispatch(payload):
        action = payload.get("action")
        background = action in _background_actions
        if not background:
            widget.busy = True
            if action not in ("scan_step", "scan_cancel"):
                widget.status = {}
        try:
            handlers[action](payload)
        except Exception as e:
            if action in _job_actions:
                job = _job["value"]
                _end_job(
                    job["id"] if job is not None else str(payload.get("job") or "")
                )
            widget.status = {"message": f"Error: {e}", "kind": "error"}
        finally:
            if not background:
                # Stays busy between the steps of an analysis.
                widget.busy = _job["value"] is not None

    # Actions are handled one after the other, in the order they arrive. Some
    # hosts deliver a widget message while another is still being handled (from
    # inside it, or on another thread); such a message is queued and handled
    # next, never dropped, so no action is left waiting for a reply.
    _queue = collections.deque()
    _queue_lock = threading.Lock()
    _draining = [False]

    def _on_run(_change):
        payload = dict(widget.pending_action or {})
        if payload.get("action") not in handlers:
            return
        with _queue_lock:
            _queue.append(payload)
            if _draining[0]:
                return
            _draining[0] = True
        try:
            while True:
                with _queue_lock:
                    if not _queue:
                        _draining[0] = False
                        return
                    payload = _queue.popleft()
                _dispatch(payload)
        except BaseException:
            with _queue_lock:
                _draining[0] = False
            raise

    def follow_model(workspace_id, workspace_name, dataset_id, dataset_name):
        """
        Points the analyzer at a semantic model. The results of another model are
        cleared; for the same one only its cached dependency graph is dropped, as
        the model may have been changed since.
        """

        workspace_id, dataset_id = str(workspace_id or ""), str(dataset_id or "")
        rules_cache.pop((workspace_id, dataset_id), None)
        widget.workspace_name = str(workspace_name or "")
        widget.dataset_name = str(dataset_name or "")
        if (workspace_id, dataset_id) == (widget.workspace_id, widget.dataset_id):
            return
        job = _job["value"]
        if job is not None:
            _end_job(job["id"])
        widget.workspace_id = workspace_id
        widget.dataset_id = dataset_id
        widget.violations = []
        widget.fix_preview = {}
        widget.status = {}
        widget.busy = False
        widget.screen = "select"
        widget.render_token += 1

    return _on_run, follow_model


@log
def bpa(
    dataset: Optional[str | UUID] = None,
    rules: Optional[pd.DataFrame | list[dict] | dict] = None,
    workspace: Optional[str | UUID] = None,
    check_dependencies: bool = True,
    return_dataframe: bool = False,
    export: bool = False,
    export_table: str = "modelbparesults",
    export_lakehouse: Optional[str | UUID] = None,
    export_workspace: Optional[str | UUID] = None,
    extended: bool = False,
    language: Optional[str] = None,
    dark_mode: bool = False,
):
    """
    Generates an interactive Best Practice Analyzer for semantic models.

    The analyzer scans one semantic model - or up to 10 semantic models across any
    number of workspaces - against the semantic model best practice rules, groups the
    violations by rule, and lets you preview and apply the automatic fix for the rules
    which support one. The rule editor can also import a custom ruleset from a .json
    file and export the current ruleset back to .json.

    The Best Practice Analyzer rules are based on the rules defined `here <https://github.com/microsoft/Analysis-Services/tree/master/BestPracticeRules>`_. The framework for the Best Practice Analyzer and rules are based on the foundation set by `Tabular Editor <https://github.com/TabularEditor/TabularEditor>`_.

    Parameters
    ----------
    dataset : str | uuid.UUID, default=None
        Name or ID of a semantic model to analyze immediately.
        Defaults to None which opens the analyzer on the model-selection screen.
    rules : pandas.DataFrame | List[dict] | dict, default=None
        The rules to evaluate. Accepts either a pandas dataframe in the shape produced
        by :func:`sempy_labs.model_bpa_rules`, or a list of dictionaries in the
        `Best Practice Rules <https://github.com/microsoft/Analysis-Services/blob/master/BestPracticeRules/BPARules.json>`_
        JSON format, for example::

            [
                {
                    "ID": "AVOID_FLOATING_POINT_DATA_TYPES",
                    "Name": "Do not use floating point data types",
                    "Category": "Performance",
                    "Description": "...",
                    "Severity": 2,
                    "Scope": "Column",
                    "Expression": "lambda obj, tom: obj.DataType == TOM.DataType.Double",
                    "FixExpression": "column.DataType = TOM.DataType.Decimal",
                    "Enabled": true
                }
            ]

        Because the rule logic is compiled in Python, each entry is matched to a
        built-in rule by its ``ID`` or ``Name`` (a leading ``[Category]`` prefix is
        ignored). The ruleset is validated first and is rejected as a whole if any
        entry does not match a built-in rule or has a malformed property; the
        problems found are reported so they can be corrected. ``Category``,
        ``Severity`` (1 = Info, 2 = Warning, 3 = Error, or the name), ``Description``,
        ``Url``, ``Scope`` and ``Enabled`` may be overridden. ``Expression`` holds the
        source of the rule's predicate and ``FixExpression`` the code its automatic
        fix runs; both are informational and are always taken from the current
        built-in definition.
        Defaults to None which uses the built-in rules.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    check_dependencies : bool, default=True
        If True, leverages the model dependencies from
        :func:`sempy_labs.get_model_calc_dependencies` to evaluate the rules. Set this
        parameter to False if running the rules against a semantic model in a shared
        capacity.
    return_dataframe : bool, default=False
        If True, no user interface is shown; the rule violations of the semantic model
        given by the 'dataset' parameter are returned as a pandas dataframe instead.
        The dataframe has the Category, Rule Name, Severity, Object Type, Object Name,
        Description and URL columns. Severity is given as text: 'Error', 'Warning' or
        'Info'. If 'export' is also True, the violations are exported as well.
    export : bool, default=False
        If True, no user interface is shown; the rule violations of the semantic model
        given by the 'dataset' parameter are saved to a delta table in a lakehouse
        instead. The exported rows also carry the Capacity Name, Capacity Id, Workspace
        Name, Workspace Id, Dataset Name, Dataset Id, Configured By, Timestamp and
        RunId columns.
    export_table : str, default="modelbparesults"
        The name of the delta table the results are appended to.
    export_lakehouse : str | uuid.UUID, default=None
        The Fabric lakehouse name or ID to export to.
        Defaults to None which resolves to the lakehouse attached to the notebook.
    export_workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID of the lakehouse to export to.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    extended : bool, default=False
        If True, collects the Vertipaq Analyzer statistics of each semantic model
        before it is scanned (see :meth:`sempy_labs.tom.TOMWrapper.set_vertipaq_annotations`),
        so the rules which rely on them (such as 'Large tables should be partitioned',
        which reads the tables' row counts) can be evaluated. The statistics are only
        used for the scan and are not saved to the semantic model. This makes each
        scan slower.
    language : str, default=None
        Specifying a language name or code (i.e. 'it-IT' for Italian) will
        auto-translate the Category, Rule Name and Description into the specified
        language.
        Defaults to None which resolves to English. The language can also be
        changed in the analyzer, which lists English and the languages with
        built-in translations.
    dark_mode : bool, default=False
        If True, renders the analyzer with a dark color theme. If False, renders with a
        light color theme.

    Returns
    -------
    pandas.DataFrame | None
        A pandas dataframe of the rule violations if 'return_dataframe' is True,
        otherwise None.
    """

    import sempy.fabric as fabric

    from sempy_labs._helper_functions import (
        resolve_workspace_name_and_id,
        resolve_dataset_name_and_id,
    )

    core = _bpa_core(rules, check_dependencies, extended, language)
    _scan = core.scan

    initial_ws_name, initial_ws_id = resolve_workspace_name_and_id(workspace)
    initial_ws_id = str(initial_ws_id)

    initial_ds_name = ""
    initial_ds_id = ""
    if dataset is not None:
        resolved_name, resolved_id = resolve_dataset_name_and_id(
            dataset, workspace=initial_ws_id
        )
        initial_ds_name = str(resolved_name)
        initial_ds_id = str(resolved_id)

    _VIOLATION_COLUMNS = [
        "Category",
        "Rule Name",
        "Severity",
        "Object Type",
        "Object Name",
        "Description",
        "URL",
    ]

    def _violations_dataframe(violations):
        import sempy_labs._icons as icons

        # Severity is text; a rules dataframe may carry the severity icons.
        return pd.DataFrame(
            [
                {
                    "Category": v["category"],
                    "Rule Name": v["ruleName"],
                    "Severity": icons.severity_mapping.get(
                        v["severity"], v["severity"]
                    ),
                    "Object Type": v["objectType"],
                    "Object Name": v["objectName"],
                    "Description": v["description"],
                    "URL": v["url"],
                }
                for v in violations
            ],
            columns=_VIOLATION_COLUMNS,
        )

    def _require_dataset(parameter):
        if not initial_ds_id:
            raise ValueError(
                f"The 'dataset' parameter is required when '{parameter}' is True."
            )

    def _export_violations(df):
        """Appends the violations to a delta table, stamped with the run's context."""

        import datetime

        import sempy_labs._icons as icons
        from sempy_labs._helper_functions import (
            _get_column_aggregate,
            resolve_workspace_capacity,
            save_as_delta_table,
        )
        from sempy_labs.lakehouse._get_lakehouse_tables import get_lakehouse_tables

        # A new run gets the next id, so successive exports stay comparable.
        tables = get_lakehouse_tables(
            lakehouse=export_lakehouse, workspace=export_workspace
        )
        if tables[tables["Table Name"] == export_table].empty:
            run_id = 1
        else:
            run_id = (
                _get_column_aggregate(
                    table_name=export_table,
                    lakehouse=export_lakehouse,
                    workspace=export_workspace,
                )
                + 1
            )

        datasets = fabric.list_datasets(workspace=initial_ws_id, mode="rest")
        matching = datasets[datasets["Dataset Id"] == initial_ds_id]
        configured_by = "" if matching.empty else matching["Configured By"].iloc[0]
        capacity_id, capacity_name = resolve_workspace_capacity(workspace=initial_ws_id)

        df = df.copy()
        df["Capacity Name"] = capacity_name
        df["Capacity Id"] = capacity_id
        df["Workspace Name"] = str(initial_ws_name or "")
        df["Workspace Id"] = initial_ws_id
        df["Dataset Name"] = initial_ds_name
        df["Dataset Id"] = initial_ds_id
        df["Configured By"] = configured_by
        df["Timestamp"] = datetime.datetime.now()
        df["RunId"] = run_id
        df["RunId"] = df["RunId"].astype("int")

        df = df[list(icons.bpa_schema.keys())]
        save_as_delta_table(
            dataframe=df,
            delta_table_name=export_table,
            write_mode="append",
            schema={k.replace(" ", "_"): v for k, v in icons.bpa_schema.items()},
            merge_schema=True,
            lakehouse=export_lakehouse,
            workspace=export_workspace,
        )

    if return_dataframe or export:
        _require_dataset("return_dataframe" if return_dataframe else "export")
        df = _violations_dataframe(_scan(initial_ws_id, initial_ds_id, None))
        if export:
            _export_violations(df)
        return df if return_dataframe else None

    try:
        import anywidget
        import traitlets
    except ImportError as e:
        raise ImportError(
            "The 'bpa' function requires the 'anywidget' package. "
            "Install it with: pip install anywidget"
        ) from e

    _BestPracticeAnalyzerWidget = type(
        "_BestPracticeAnalyzerWidget",
        (anywidget.AnyWidget,),
        {
            "_esm": _WIDGET_JS,
            "_css": _WIDGET_CSS,
            "dark_mode": traitlets.Bool(False).tag(sync=True),
            **_bpa_traits(traitlets),
        },
    )

    # The widget is the only output (the dataframe / export modes above print).
    with silence_output():
        # Nothing is fetched before the widget is displayed: the workspace /
        # semantic model lists are requested by the frontend right after the
        # first render, so the analyzer appears immediately.
        widget = _BestPracticeAnalyzerWidget(dark_mode=bool(dark_mode))
        on_run, _ = _bpa_attach(
            widget,
            core,
            rules,
            initial_ws_id,
            str(initial_ws_name or ""),
            initial_ds_id,
            initial_ds_name,
        )
        widget.observe(on_run, names=["run"])

        if initial_ds_id:
            try:
                widget.violations = _scan(initial_ws_id, initial_ds_id, [])
                widget.screen = "results"
            except Exception as e:
                widget.status = {"message": f"Error: {e}", "kind": "error"}

        display_widget(widget)
