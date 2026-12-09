# flake8: noqa: E501
import time
import warnings
from typing import Any, Optional
from uuid import UUID
from sempy._utils._log import log
from sempy_labs._ui_components import display_widget, silent_ui
from sempy_labs._ui_components import (
    DARK_THEME_VARS as _UI_DARK_VARS,
    ICONS as _UI_ICONS,
    LIGHT_THEME_VARS as _UI_LIGHT_VARS,
    SEARCH_SELECT_CSS as _UI_SEARCH_SELECT_CSS,
    SEARCH_SELECT_JS as _UI_SEARCH_SELECT_JS,
    list_picker_datasets as _list_picker_datasets,
    list_picker_workspaces as _list_picker_workspaces,
    render_attribution_html as _ui_render_attribution_html,
    run_widget_task as _run_widget_task,
    scoped_attribution_css as _ui_scoped_attribution_css,
    scoped_button_press_css as _ui_scoped_button_press_css,
    scoped_header_css as _ui_scoped_header_css,
    tool_info_js as _ui_tool_info_js,
)

_WIDGET_CSS = """
.slls-rm { __LIGHT_THEME__
    --rm-danger:#d92d20; --rm-danger-soft:rgba(217,45,32,.1);
    --rm-success:#16803c; --rm-success-soft:rgba(22,128,60,.12);
    width:100%; max-width:1180px; min-height:560px; margin:auto; overflow:hidden;
    border:1px solid var(--ui-border); border-radius:12px; background:var(--ui-bg);
    color:var(--ui-text); box-shadow:var(--ui-shadow-sm);
    font-family:-apple-system,BlinkMacSystemFont,"SF Pro Text","Helvetica Neue",Helvetica,Arial,sans-serif;
    -webkit-font-smoothing:antialiased;
}
.slls-rm.slls-rm-dark { __DARK_THEME__ --rm-danger:#ff6961; --rm-success:#5bd477; color-scheme:dark; }
@media (prefers-color-scheme:dark) { .slls-rm.slls-rm-auto { __DARK_THEME__ --rm-danger:#ff6961; --rm-success:#5bd477; color-scheme:dark; } }
.slls-rm * { box-sizing:border-box; }
.slls-rm:fullscreen,.slls-rm:-webkit-full-screen { width:100vw;height:100vh;max-width:none;border:0;border-radius:0;box-shadow:none; }
.slls-rm.slls-rm-fs { position:fixed;inset:0;z-index:2147483000;width:100vw;height:100vh;max-width:none;margin:0;border:0;border-radius:0;box-shadow:none; }
.slls-rm.slls-rm-fs .slls-rm-body,.slls-rm:fullscreen .slls-rm-body { height:calc(100vh - 69px);overflow:auto; }
.slls-rm button,.slls-rm input,.slls-rm select { font:inherit; }
.slls-rm-header { display:flex;align-items:center;gap:12px;padding:16px 20px;border-bottom:1px solid var(--ui-border); }
.slls-rm-mark { width:36px;height:36px;border-radius:8px;display:flex;align-items:center;justify-content:center;background:var(--ui-bg-secondary);color:var(--ui-accent); }
.slls-rm-mark svg { width:19px;height:19px; }
.slls-rm-heading { min-width:0;margin-right:auto; }
.slls-rm-title-row { display:flex;align-items:center;gap:8px; }
.slls-rm-title { margin:0;font-size:20px;line-height:1.2;font-weight:650;letter-spacing:0; }
.slls-rm-subtitle { margin-top:3px;font-size:12.5px;color:var(--ui-text-secondary);overflow:hidden;text-overflow:ellipsis;white-space:nowrap; }
.slls-rm-iconbtn { width:34px;height:34px;padding:0;border:1px solid var(--ui-border-strong);border-radius:8px;background:var(--ui-bg);color:var(--ui-text);display:inline-flex;align-items:center;justify-content:center;cursor:pointer; }
.slls-rm-iconbtn:hover { background:var(--ui-bg-secondary);color:var(--ui-text); }
.slls-rm-iconbtn:disabled { opacity:.42;cursor:not-allowed; }
.slls-rm-iconbtn svg { width:16px;height:16px; }
.slls-rm-history-cancel { width:28px;height:28px;color:var(--rm-danger); }
.slls-rm-history-cancel:hover { color:var(--rm-danger);background:var(--rm-danger-soft); }
.slls-rm-body { padding:20px; }
.slls-rm-grid { display:grid;grid-template-columns:minmax(0,1fr) 340px;gap:16px;align-items:start; }
.slls-rm-card,.slls-rm-panel { border:1px solid var(--ui-border);border-radius:8px;background:var(--ui-bg-tertiary); }
.slls-rm-card { padding:16px; }
.slls-rm-card-head { display:flex;align-items:center;gap:8px;min-height:34px;margin-bottom:12px; }
.slls-rm .slls-rm-card-head [data-reload-objects] { background:var(--ui-bg); }
.slls-rm .slls-rm-card-head [data-reload-objects]:hover:not(:disabled) { border-color:var(--ui-border-strong);background:var(--ui-bg-secondary); }
.slls-rm-card-title { margin:0;margin-right:auto;font-size:14px;font-weight:650; }
.slls-rm-input,.slls-rm-select { width:100%;min-height:36px;padding:7px 10px;border:1px solid var(--ui-border-strong);border-radius:8px;background:var(--ui-bg);color:var(--ui-text);outline:none; }
.slls-rm-input:focus,.slls-rm-select:focus { border-color:var(--ui-accent);box-shadow:0 0 0 3px var(--ui-accent-soft); }
.slls-rm-search { position:relative;margin-bottom:10px; }
.slls-rm-search span { position:absolute;left:9px;top:7px;color:var(--ui-text-tertiary);width:16px; }
.slls-rm-search .slls-rm-input { min-height:30px;height:30px;padding:4px 10px 4px 32px; }
.slls-rm-model { display:flex;align-items:center;gap:9px;min-height:38px;padding:8px 10px;border:1px solid var(--ui-border);border-radius:8px;margin-bottom:10px;background:var(--ui-bg);font-size:13.5px;font-weight:600; }
.slls-rm input[type=checkbox] { -webkit-appearance:none;appearance:none;position:relative;flex:0 0 auto;width:28px;height:16px;margin:0;border:0;border-radius:999px;background:var(--ui-border-strong);cursor:pointer;transition:background 120ms ease; }
.slls-rm input[type=checkbox]::before { content:"";position:absolute;top:2px;left:2px;width:12px;height:12px;border-radius:50%;background:#fff;box-shadow:var(--ui-shadow-sm);transition:transform 120ms ease; }
.slls-rm input[type=checkbox]:checked { background:var(--ui-accent); }
.slls-rm input[type=checkbox]:checked::before { transform:translateX(12px); }
.slls-rm input[type=checkbox]:indeterminate { background:var(--ui-accent-soft); }
.slls-rm input[type=checkbox]:indeterminate::before { transform:translateX(6px); }
.slls-rm input[type=checkbox]:disabled { opacity:.42;cursor:not-allowed; }
.slls-rm input[type=checkbox]:focus-visible { outline:0;box-shadow:0 0 0 3px var(--ui-accent-soft); }
.slls-rm-tree { height:350px;overflow:auto;border:1px solid var(--ui-border);border-radius:8px;background:var(--ui-bg); }
.slls-rm-tree.disabled { opacity:.48;pointer-events:none; }
.slls-rm-table { border-bottom:1px solid var(--ui-border); }
.slls-rm-table:last-child { border-bottom:0; }
.slls-rm-table-row,.slls-rm-partition { display:flex;align-items:center;gap:8px;min-height:38px;padding:6px 10px; }
.slls-rm-table-row:hover,.slls-rm-partition:hover { background:var(--ui-bg-secondary); }
.slls-rm-caret { width:22px;height:22px;padding:0;border:0;background:transparent;color:var(--ui-text-secondary);display:flex;align-items:center;justify-content:center;cursor:pointer;transition:transform 120ms ease; }
.slls-rm-caret.open { transform:rotate(90deg); }
.slls-rm-caret svg { width:9px;height:11px; }
.slls-rm-object-icon { color:var(--ui-text-secondary);display:inline-flex; }
.slls-rm-name { min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-size:13.5px; }
.slls-rm-count,.slls-rm-muted { color:var(--ui-text-secondary);font-size:11.5px; }
.slls-rm-count { margin-left:auto;white-space:nowrap; }
.slls-rm-partitions { display:none;padding-bottom:5px; }
.slls-rm-partitions.open { display:block; }
.slls-rm-partition { padding-left:48px;min-height:34px; }
.slls-rm-partition .slls-rm-muted:last-child { margin-left:auto;white-space:nowrap; }
.slls-rm-pill,.slls-rm-badge { padding:2px 7px;border-radius:999px;background:var(--ui-bg-secondary);color:var(--ui-text-secondary);font-size:10.5px;white-space:nowrap; }
.slls-rm-empty { padding:28px 16px;text-align:center;color:var(--ui-text-secondary);font-size:13px; }
.slls-rm-fields { display:flex;flex-direction:column;gap:12px; }
.slls-rm-field label { display:block;margin:0 0 5px;color:var(--ui-text-secondary);font-size:10.5px;font-weight:700;text-transform:uppercase;letter-spacing:.04em; }
.slls-rm-field p { margin:5px 0 0;color:var(--ui-text-secondary);font-size:11.5px;line-height:1.35; }
.slls-rm-options .slls-rm-input,.slls-rm-options .slls-rm-select { min-height:32px;height:32px;padding:4px 9px;font-size:12px; }
.slls-rm-two { display:grid;grid-template-columns:1fr 1fr;gap:10px; }
.slls-rm-option { display:flex;align-items:center;gap:8px;font-size:13px; }
.slls-rm-toggle-row { display:flex;align-items:center;justify-content:space-between;gap:12px;font-size:13px; }
.slls-rm-toggle-help { margin:-7px 0 0;color:var(--ui-text-secondary);font-size:11.5px;line-height:1.35; }
.slls-rm-picker-wrap { display:flex;align-items:flex-start;justify-content:stretch; }
.slls-rm-picker { width:100%;border:1px solid var(--ui-border);border-radius:14px;background:var(--ui-surface);padding:16px; }
.slls-rm-picker-top { display:flex;align-items:center;justify-content:space-between;gap:16px;margin-bottom:14px; }
.slls-rm-picker-head { min-width:0; }
.slls-rm-picker-title { font-size:14px;font-weight:600; }
.slls-rm-picker-sub { margin-top:3px;color:var(--ui-text-secondary);font-size:12.5px; }
.slls-rm-picker-grid { display:flex;align-items:flex-end;gap:10px;flex-wrap:wrap; }
.slls-rm-picker-grid .slls-rm-field { flex:1 1 240px;min-width:0; }
.slls-rm-picker-grid .slls-rm-field label { padding-left:4px;color:var(--ui-text-tertiary);font-size:11px;font-weight:600;letter-spacing:.04em;text-transform:uppercase; }
.slls-rm-picker-grid .slls-ss-btn { border-radius:999px;padding:7px 12px 7px 15px;background:var(--ui-surface);font-size:13.5px; }
.slls-rm-picker-grid .slls-ss-panel { z-index:90; }
.slls-rm-picker-actions { display:flex;align-items:center;justify-content:flex-end;gap:10px;margin-top:14px; }
.slls-rm-btn.primary.slls-rm-picker-connect { flex:none;width:auto;min-width:96px; }
.slls-rm-picker-note { margin-right:auto;min-width:0;color:var(--ui-text-secondary);font-size:12.5px;overflow-wrap:anywhere; }
.slls-rm-picker-note.error { color:var(--rm-danger); }
.slls-rm-updated { color:var(--ui-text-tertiary);font-size:11.5px;white-space:nowrap; }
.slls-rm-actions { display:flex;gap:8px;margin-top:14px; }
.slls-rm-btn { min-height:38px;border:1px solid var(--ui-border-strong);border-radius:8px;padding:8px 14px;background:var(--ui-bg);color:var(--ui-text);font-weight:600;cursor:pointer;display:inline-flex;align-items:center;justify-content:center;gap:7px; }
.slls-rm-btn:hover { background:var(--ui-bg-secondary); }
.slls-rm-btn:disabled { opacity:.42;cursor:not-allowed; }
.slls-rm-btn.primary { flex:1;color:#fff;background:var(--ui-accent);border-color:var(--ui-accent); }
.slls-rm-btn.danger { color:var(--rm-danger);border-color:var(--rm-danger); }
.slls-rm-btn svg { width:15px;height:15px; }
.slls-rm-spin svg { animation:slls-rm-spin 900ms linear infinite; }
@keyframes slls-rm-spin { to { transform:rotate(360deg); } }
.slls-rm-wide { grid-column:1/-1; }
.slls-rm-panel { overflow:hidden; }
.slls-rm-panel-head { display:flex;align-items:center;gap:9px;width:100%;padding:14px 16px;border:0;background:transparent;color:var(--ui-text);text-align:left;cursor:pointer;font-weight:650; }
.slls-rm-panel-toggle { min-width:0;flex:1;display:flex;align-items:center;gap:9px;padding:0;border:0;background:transparent;color:var(--ui-text);text-align:left;cursor:pointer;font-weight:650; }
.slls-rm-panel-head .slls-rm-caret { pointer-events:none; }
.slls-rm-panel-body { display:none;padding:0 16px 16px; }
.slls-rm-panel.open .slls-rm-panel-body { display:block; }
.slls-rm-panel.open>.slls-rm-panel-head .slls-rm-caret { transform:rotate(90deg); }
.slls-rm-status { display:flex;flex-direction:column;gap:14px;padding:16px;border:1px solid var(--ui-border);border-radius:8px;background:var(--ui-bg); }
.slls-rm-status-head { display:flex;align-items:center;gap:12px; }
.slls-rm-status-icon { color:var(--ui-accent);width:20px;flex:0 0 auto; }
.slls-rm-status.success .slls-rm-status-icon,.slls-rm-status.success strong { color:var(--rm-success); }
.slls-rm-status.error .slls-rm-status-icon,.slls-rm-status.error strong { color:var(--rm-danger); }
.slls-rm-status strong { display:block;font-size:15px;margin-bottom:3px; }
.slls-rm-status-meta,.slls-rm-status-message { color:var(--ui-text-secondary);font-size:12px;white-space:pre-wrap; }
.slls-rm-status-message { padding:10px 12px;border:1px solid var(--ui-border);border-radius:7px;background:var(--ui-bg-tertiary); }
.slls-rm-status.error .slls-rm-status-message { color:var(--rm-danger);border-color:var(--rm-danger);background:var(--rm-danger-soft); }
.slls-rm-status-facts { display:flex;flex-wrap:wrap;gap:10px; }
.slls-rm-status-fact { min-width:130px;padding:8px 10px;border:1px solid var(--ui-border);border-radius:7px;background:var(--ui-bg-tertiary); }
.slls-rm-status-fact span { display:block;color:var(--ui-text-secondary);font-size:10px;font-weight:700;text-transform:uppercase; }
.slls-rm-status-fact b { display:block;margin-top:3px;font-size:13px;font-weight:600; }
.slls-rm-gantt { padding:16px;border:1px solid var(--ui-border);border-radius:8px;background:var(--ui-bg); }
.slls-rm-gantt-head { display:flex;align-items:center;justify-content:space-between;gap:12px;margin-bottom:14px; }
.slls-rm-gantt-head strong { font-size:15px; }
.slls-rm-gantt-legend { display:flex;align-items:center;gap:12px;color:var(--ui-text-secondary);font-size:11px; }
.slls-rm-gantt-search { position:relative;margin-bottom:12px; }
.slls-rm-gantt-search span { position:absolute;left:10px;top:50%;transform:translateY(-50%);display:flex;color:var(--ui-text-tertiary);pointer-events:none; }
.slls-rm-gantt-search svg { width:14px;height:14px; }
.slls-rm-gantt-search .slls-rm-input { min-height:34px;padding-left:32px;font-size:12px; }
.slls-rm-gantt-key { display:inline-flex;align-items:center;gap:5px; }
.slls-rm-gantt-swatch { width:11px;height:11px;border-radius:3px; }
.slls-rm-gantt-rows { display:flex;flex-direction:column;gap:5px;max-height:50vh;overflow-y:auto;scrollbar-gutter:stable;padding-right:4px; }
.slls-rm-gantt-row { display:grid;grid-template-columns:minmax(120px,190px) minmax(0,1fr);align-items:center;gap:12px; }
.slls-rm-gantt-row.filtered { display:none; }
.slls-rm-gantt-label { overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-size:12px; }
.slls-rm-gantt-track { position:relative;height:20px;overflow:hidden;border-radius:4px;background:var(--ui-bg-secondary); }
.slls-rm-gantt-bar { position:absolute;top:2px;height:16px;min-width:2px;border-radius:3px; }
.slls-rm-gantt-axis { display:grid;grid-template-columns:minmax(120px,190px) minmax(0,1fr);gap:12px;margin-top:5px;color:var(--ui-text-secondary);font-size:10.5px; }
.slls-rm-gantt-ticks { display:flex;justify-content:space-between; }
.slls-rm-tablewrap { overflow:auto;max-height:300px;border:1px solid var(--ui-border);border-radius:8px; }
.slls-rm-data { width:100%;border-collapse:collapse;font-size:12px; }
.slls-rm-data th { position:sticky;top:0;background:var(--ui-bg-secondary);color:var(--ui-text-secondary);text-align:left;font-weight:650; }
.slls-rm-data th,.slls-rm-data td { padding:8px 10px;border-bottom:1px solid var(--ui-border);white-space:nowrap; }
.slls-rm-data tbody tr { cursor:pointer; }
.slls-rm .slls-rm-data th,.slls-rm .slls-rm-data td { border:0;border-bottom:1px solid var(--ui-border); }
.slls-rm .slls-rm-data code { white-space:nowrap;word-break:normal;overflow-wrap:normal; }
.slls-rm-data tbody tr:hover { background:var(--ui-bg-secondary); }
.slls-rm-badge.Completed { background:var(--rm-success-soft);color:var(--rm-success); }
.slls-rm-badge.Failed { background:var(--rm-danger-soft);color:var(--rm-danger); }
.slls-rm-days { display:flex;flex-wrap:wrap;gap:6px;margin-bottom:12px; }
.slls-rm-day { border:1px solid var(--ui-border-strong);border-radius:7px;padding:6px 9px;background:var(--ui-bg);color:var(--ui-text-secondary);cursor:pointer; }
.slls-rm-day.active { background:var(--ui-accent);border-color:var(--ui-accent);color:#fff; }
.slls-rm-schedule-grid { display:grid;grid-template-columns:1fr 1fr 1fr;gap:10px; }
.slls-rm-schedule-state { display:flex;align-items:center;justify-content:space-between;gap:12px;margin-bottom:14px;padding:10px 12px;border:1px solid var(--ui-border);border-radius:8px;background:var(--ui-bg-tertiary); }
.slls-rm-schedule-state strong { display:block;font-size:13px; }
.slls-rm-schedule-state>div span { display:block;margin-top:2px;color:var(--ui-text-secondary);font-size:11px; }
.slls-rm-switch { position:relative;width:44px;height:24px;flex:0 0 auto;padding:0;border:0;border-radius:999px;background:var(--ui-border-strong);cursor:pointer;transition:background 120ms ease; }
.slls-rm-switch[aria-checked=true] { background:var(--ui-accent); }
.slls-rm-switch:disabled { opacity:.42;cursor:not-allowed; }
.slls-rm-switch:focus-visible { outline:0;box-shadow:0 0 0 3px var(--ui-accent-soft); }
.slls-rm-switch-knob { position:absolute;top:2px;left:2px;width:20px;height:20px;border-radius:50%;background:#fff;box-shadow:var(--ui-shadow-sm);transition:transform 120ms ease; }
.slls-rm-switch[aria-checked=true] .slls-rm-switch-knob { transform:translateX(20px); }
.slls-rm-times { display:flex;flex-direction:column;gap:6px; }
.slls-rm-time-row { display:flex;align-items:center;gap:6px; }
.slls-rm-time-row .slls-rm-select { max-width:150px; }
.slls-rm-add-time { align-self:flex-start;min-height:34px;margin-top:2px; }
.slls-rm-schedule-actions { align-items:center;flex-wrap:wrap; }
.slls-rm-btn.primary.slls-rm-save-schedule { flex:none;width:auto; }
.slls-rm-schedule-help { color:var(--ui-text-secondary);font-size:11px; }
.slls-rm-overlay { display:none;position:fixed;inset:0;z-index:10000;padding:24px;background:rgba(0,0,0,.48);align-items:center;justify-content:center; }
.slls-rm-overlay.show { display:flex; }
.slls-rm-modal { width:min(1000px,100%);max-height:calc(100vh - 28px);overflow:auto;border:1px solid var(--ui-border);border-radius:8px;background:var(--ui-bg);color:var(--ui-text);box-shadow:var(--ui-shadow-lg); }
.slls-rm-modal-head { position:sticky;top:0;z-index:2;display:flex;align-items:flex-start;gap:12px;padding:18px 14px;border-bottom:1px solid var(--ui-border);background:var(--ui-bg); }
.slls-rm-modal-head h2 { margin:0;font-size:16px; }
.slls-rm-modal-head code { display:block;margin-top:5px;color:var(--ui-accent);font-size:10.5px; }
.slls-rm-modal-head .slls-rm-iconbtn { margin-left:auto; }
.slls-rm-modal-body { padding:16px 14px 18px; }
.slls-rm-summary { display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:20px 32px; }
.slls-rm-summary span,.slls-rm-detail-title { display:block;color:var(--ui-text-secondary);font-size:10.5px;font-weight:700;text-transform:uppercase; }
.slls-rm-summary b { display:block;margin-top:6px;font-size:13px;font-weight:500;overflow-wrap:anywhere; }
.slls-rm-detail-section { margin-top:24px; }
.slls-rm-detail-title { margin-bottom:7px; }
.slls-rm-detail-section .slls-rm-tablewrap { max-height:none; }
.slls-rm-detail-section .slls-rm-data tbody tr { cursor:default; }
.slls-rm-detail-section .slls-rm-data td { height:46px; }
.slls-rm-detail-error { color:var(--rm-danger);max-width:300px;overflow:hidden;text-overflow:ellipsis; }
.slls-rm-attribution { padding-top:15px; }
.slls-rm.slls-rm-embedded { max-width:none;min-height:0;margin:0;border:0;border-radius:0;box-shadow:none;background:transparent; }
.slls-rm-embedded .slls-rm-body { padding:12px; }
.slls-rm-embedded .slls-rm-grid { grid-template-columns:minmax(0,1fr); }
.slls-rm-embedded .slls-rm-wide { grid-column:auto; }
.slls-rm-embedded .slls-rm-tree { height:auto;max-height:300px; }
.slls-rm.slls-rm-toolbar { display:flex;align-items:center;justify-content:flex-end;gap:8px;flex:1 1 auto;width:auto;min-width:0;overflow:visible; }
.slls-rm-toolbar .slls-rm-iconbtn { width:32px;height:32px;flex:0 0 auto; }
.slls-rm-toolbar .slls-rm-updated { min-width:0;overflow:hidden;text-overflow:ellipsis; }
.slls-rm-embedded .slls-rm-model { min-height:30px;padding:5px 9px;font-size:12.5px; }
.slls-rm-embedded .slls-rm-table-row,.slls-rm-embedded .slls-rm-partition { min-height:26px;padding:2px 8px;gap:6px; }
.slls-rm-embedded .slls-rm-partition { min-height:24px;padding-left:38px; }
.slls-rm-embedded .slls-rm-partitions { padding-bottom:2px; }
.slls-rm-embedded .slls-rm-name { font-size:12px; }
.slls-rm-embedded .slls-rm-count,.slls-rm-embedded .slls-rm-muted { font-size:10.5px; }
.slls-rm-embedded .slls-rm-pill { padding:1px 6px;font-size:10px; }
.slls-rm-embedded .slls-rm-caret { width:18px;height:18px; }
.slls-rm-embedded .slls-rm-object-icon svg { width:13px;height:13px; }
.slls-rm-embedded .slls-rm-panel-head { padding:10px 12px; }
.slls-rm-embedded .slls-rm-panel-body { padding:0 10px 10px; }
.slls-rm-embedded .slls-rm-data { font-size:11.5px; }
.slls-rm-embedded .slls-rm-data th,.slls-rm-embedded .slls-rm-data td { padding:4px 8px;line-height:1.35; }
.slls-rm-embedded .slls-rm-data th { font-size:11px; }
.slls-rm-embedded .slls-rm-data .slls-rm-badge { padding:1px 6px;font-size:10px; }
.slls-rm-embedded .slls-rm-data code { display:inline-block;max-width:9ch;overflow:hidden;text-overflow:ellipsis;vertical-align:bottom;font-size:10.5px; }
.slls-rm-embedded .slls-rm-history-cancel { width:22px;height:22px; }
.slls-rm-embedded .slls-rm-history-cancel svg { width:12px;height:12px; }
.slls-rm-embedded .slls-rm-schedule-grid { grid-template-columns:minmax(0,1fr); }
.slls-rm-embedded .slls-rm-summary { grid-template-columns:repeat(2,minmax(0,1fr)); }
.slls-rm-embedded .slls-rm-attribution { display:none; }
.slls-rm .slls-rm-attribution .sl-attribution { margin:0;padding:0; }
@media (max-width:800px) { .slls-rm-grid { grid-template-columns:1fr; } .slls-rm-wide { grid-column:auto; } .slls-rm-tree { height:300px; } .slls-rm-schedule-grid { grid-template-columns:1fr; } .slls-rm-summary { grid-template-columns:repeat(2,minmax(0,1fr)); } }
@media (max-width:640px) { .slls-rm-picker-grid { align-items:stretch;flex-direction:column; } }
""".replace("__LIGHT_THEME__", _UI_LIGHT_VARS).replace("__DARK_THEME__", _UI_DARK_VARS)
_WIDGET_CSS += "\n" + _UI_SEARCH_SELECT_CSS
_WIDGET_CSS += _ui_scoped_header_css(".slls-rm")
_WIDGET_CSS += _ui_scoped_button_press_css(".slls-rm")
_WIDGET_CSS += _ui_scoped_attribution_css(".slls-rm")


_WIDGET_JS = r"""
function render({ model, el }) {
    const root = document.createElement("div"); root.className = "slls-rm"; el.appendChild(root);
    // Embedded in another tool (e.g. the semantic model editor's sidebar): the host shows the header.
    const embedded=!!model.get("embedded");if(embedded)root.classList.add("slls-rm-embedded");
    // An embedding host can take the object list's controls into its own header.
    const toolbar=embedded?model.get("toolbar")||null:null;if(toolbar)toolbar.classList.add("slls-rm","slls-rm-embedded","slls-rm-toolbar");
    const find=q=>root.querySelector(q)||(toolbar&&toolbar.querySelector(q));
    const I={refresh:`__I_REFRESH__`,sun:`__I_SUN__`,moon:`__I_MOON__`,search:`__I_SEARCH__`,caret:`__I_CARET__`,table:`__I_TABLE__`,calculatedTable:`__I_CALCULATED_TABLE__`,calculationGroup:`__I_CALCULATION_GROUP__`,fieldParameter:`__I_FIELD_PARAMETER__`,partition:`__I_PARTITION__`,history:`__I_HISTORY__`,calendar:`__I_CALENDAR__`,close:`__I_CLOSE__`,check:`__I_CHECK__`,save:`__I_SAVE__`,plus:`__I_PLUS__`,fullscreen:`__I_FULLSCREEN__`,fullscreenExit:`__I_FULLSCREEN_EXIT__`,swap:`__I_SWAP__`,expandRows:`__I_EXPAND_ROWS__`,collapseRows:`__I_COLLAPSE_ROWS__`};
    const hints={Full:"Reload and recalculate data for the selected objects.",Automatic:"Let the engine decide what needs processing.",Calculate:"Recalculate formulas, hierarchies and relationships only.",DataOnly:"Reload data without recalculating dependents.",ClearValues:"Flush data from the selected objects.",Defragment:"Defragment table data while keeping it available."};
    const weekdays=[["Monday","Mon"],["Tuesday","Tue"],["Wednesday","Wed"],["Thursday","Thu"],["Friday","Fri"],["Saturday","Sat"],["Sunday","Sun"]];
    const timeOptions=Array.from({length:48},(_,index)=>`${String(Math.floor(index/2)).padStart(2,"0")}:${index%2?"30":"00"}`);
    const s={full:true,tables:new Set(),parts:new Set(),expanded:new Set(),search:"",ganttSearch:"",history:false,schedule:false,type:"Full",commit:"Transactional",parallel:10,retry:0,policy:false,visualize:false,detail:false,draft:null,pickWs:"",pickDs:"",pickerOpen:false,pickerError:false,objectsLoading:false,objectsLoadedAt:null,connecting:false,pendingModel:null};
    const esc=v=>String(v??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"})[c]);
    const pkey=(t,p)=>`${t}\u0000${p}`;
    const dispatch=(action,payload={})=>{model.set("pending_action",{action,...payload});model.set("run",Number(model.get("run")||0)+1);model.save_changes();};
    let savedPosition=null,positionVersion=0;
    const scrollContainers=()=>{const nodes=[],seen=new Set(),body=root.querySelector(".slls-rm-body");if(body&&body.scrollHeight>body.clientHeight){nodes.push({node:body,key:"body"});seen.add(body);}let node=root;while(node){if(node instanceof Element&&node.scrollHeight>node.clientHeight&&!seen.has(node)){nodes.push({node,key:null});seen.add(node);}node=node.parentNode||(node.host||null);}const page=document.scrollingElement;if(page&&!seen.has(page))nodes.push({node:page,key:null});return nodes;};
    const keepPosition=()=>{positionVersion++;savedPosition=scrollContainers().map(({node,key})=>({node,key,left:node.scrollLeft,top:node.scrollTop}));};
    const restorePosition=()=>{if(!savedPosition)return;const positions=savedPosition,version=positionVersion;savedPosition=null;const restore=()=>{if(version!==positionVersion)return;positions.forEach(({node,key,left,top})=>{const target=key==="body"?root.querySelector(".slls-rm-body"):node;if(target)target.scrollTo(left,top);});};restore();requestAnimationFrame(()=>{restore();requestAnimationFrame(restore);});[50,150,300].forEach(delay=>setTimeout(restore,delay));};
    const preservePanelPosition=()=>{keepPosition();const positions=savedPosition;requestAnimationFrame(()=>{if(savedPosition===positions)restorePosition();});};
    root.addEventListener("mousedown",event=>{const panel=event.target.closest(".slls-rm-panel"),panelHead=event.target.closest(".slls-rm-panel-head"),action=event.target.closest("[data-reload-history],[data-reload-schedule],[data-cancel-history]");if(panel)preservePanelPosition();if(panelHead||action)event.preventDefault();},true);
    root.addEventListener("click",event=>{const panelHead=event.target.closest(".slls-rm-panel-head"),reload=event.target.closest("[data-reload-history],[data-reload-schedule]");if(!panelHead||reload)return;const toggle=panelHead.querySelector("[data-panel]");if(!toggle)return;event.preventDefault();event.stopPropagation();const open=toggle.dataset.panel==="history"?(s.history=!s.history):(s.schedule=!s.schedule);panelHead.closest(".slls-rm-panel").classList.toggle("open",open);if(toggle.dataset.panel==="history"&&open&&!model.get("history_loaded")){keepPosition();dispatch("load_history");}if(toggle.dataset.panel==="schedule"&&open&&!model.get("schedule_loaded")){keepPosition();dispatch("load_schedule");}},true);
    root.addEventListener("click",event=>{if(event.target.closest("[data-reload-history]")){event.preventDefault();event.stopPropagation();keepPosition();dispatch("load_history");}else if(event.target.closest("[data-reload-schedule]")){event.preventDefault();event.stopPropagation();s.draft=null;keepPosition();dispatch("load_schedule");}});
    root.addEventListener("click",event=>{const cancel=event.target.closest("[data-cancel-history]");if(!cancel)return;event.preventDefault();event.stopPropagation();keepPosition();cancel.disabled=true;dispatch("cancel_refresh",{request_id:cancel.dataset.cancelHistory});},true);
    ["mousedown","click","change"].forEach(type=>root.addEventListener(type,event=>{if(event.target.closest(".slls-rm-panel"))event.stopPropagation();}));
    const optionDescriptions={type:"Controls how the selected model objects are processed.",commit:"Determines whether refresh changes are committed together or in separate batches.",parallel:"Sets the maximum number of refresh operations that can run concurrently.",retry:"Sets how many times a failed refresh operation is retried.",policy:"Applies the model's incremental refresh policy when processing eligible tables."};
    const annotateOptionDescriptions=()=>Object.entries(optionDescriptions).forEach(([option,description])=>{const control=root.querySelector(`[data-option="${option}"]`),field=control&&control.closest(".slls-rm-field,.slls-rm-toggle-row");if(field)field.title=description;});
    new MutationObserver(()=>{annotateOptionDescriptions();applyGanttFilter();}).observe(root,{childList:true,subtree:true});
    const theme=()=>{const dark=model.get("dark_mode");[root,toolbar].filter(Boolean).forEach(node=>{node.classList.remove("slls-rm-dark","slls-rm-auto");if(dark===true)node.classList.add("slls-rm-dark");else if(dark==null)node.classList.add("slls-rm-auto");});};
    const objectTools=()=>`<button class="slls-rm-iconbtn" data-expand-all title="Expand or collapse all">${I.caret}</button>${objectsBusy()?`<span class="slls-rm-updated" role="status">Loading\u2026</span>`:s.objectsLoadedAt?`<span class="slls-rm-updated" title="Tables and partitions last loaded ${esc(s.objectsLoadedAt.toLocaleString())}">Updated ${esc(s.objectsLoadedAt.toLocaleTimeString())}</span>`:""}<button class="sl-reload-btn ${objectsBusy()?"sl-spinning":""}" data-reload-objects title="Reload tables and partitions" aria-label="Reload tables and partitions" ${objectsBusy()?"disabled":""}>${I.refresh}</button>`;
    const date=v=>{if(!v)return"Never refreshed";const d=new Date(v);return Number.isNaN(d.getTime())?"Never refreshed":d.toLocaleString();};
    // The sidebar has less room: history dates drop the year (the full date shows on hover).
    const when=v=>{const d=new Date(v);if(!embedded||!v||Number.isNaN(d.getTime()))return esc(date(v));return`<span title="${esc(date(v))}">${esc(d.toLocaleString([],{month:"numeric",day:"numeric",hour:"numeric",minute:"2-digit",second:"2-digit"}))}</span>`;};
    const duration=(a,b)=>{a=Date.parse(a);b=Date.parse(b);if(!a||!b||b<a)return"";const x=Math.round((b-a)/1000),h=Math.floor(x/3600),m=Math.floor(x%3600/60);return`${h?`${h}h `:""}${m?`${m}m `:""}${x%60}s`;};
    const objects=()=>s.full?[]:[...[...s.tables].map(table=>({table})),...[...s.parts].map(v=>{const[table,partition]=v.split("\u0000");return{table,partition};})];
    // The kernel handles actions synchronously, so loading state is mirrored locally to give instant feedback.
    const objectsBusy=()=>s.objectsLoading||!!model.get("objects_loading");
    const pickerBusy=()=>!!model.get("busy")||!!model.get("picker_loading");
    // `busy` stays set while the kernel reloads history/tables after a refresh, so a final status ends the running state.
    const refreshDone=()=>["Completed","Failed","Cancelled","Disabled"].includes((model.get("refresh_status")||{}).status);
    const refreshing=()=>!!model.get("busy")&&!refreshDone();
    const objectsReady=()=>!s.connecting&&!objectsBusy()&&(model.get("objects")||[]).length>0;
    const loadObjects=()=>{if(s.objectsLoading)return;s.objectsLoading=true;dispatch("load_objects");draw();};
    const resetView=()=>{s.pickerOpen=false;s.pickerError=false;s.pickDs="";s.tables.clear();s.parts.clear();s.expanded.clear();s.search="";s.ganttSearch="";s.history=false;s.schedule=false;s.draft=null;s.visualize=false;s.detail=false;};
    const pruneSelection=()=>{const all=model.get("objects")||[],names=new Set(all.map(t=>t.name)),keys=new Set(all.flatMap(t=>(t.partitions||[]).map(p=>pkey(t.name,p.name))));[...s.tables].forEach(n=>{if(!names.has(n))s.tables.delete(n);});[...s.parts].forEach(k=>{if(!keys.has(k))s.parts.delete(k);});[...s.expanded].forEach(n=>{if(!names.has(n))s.expanded.delete(n);});};
    let fsMode=false;
    function setFullscreen(on){fsMode=on;root.classList.toggle("slls-rm-fs",on);try{if(on){const request=root.requestFullscreen||root.webkitRequestFullscreen;if(request){const promise=request.call(root);if(promise&&promise.catch)promise.catch(()=>{});}}else{const exit=document.exitFullscreen||document.webkitExitFullscreen;if(exit&&(document.fullscreenElement||document.webkitFullscreenElement)){const promise=exit.call(document);if(promise&&promise.catch)promise.catch(()=>{});}}}catch(_error){}draw();}
    function onFullscreenChange(){if(!(document.fullscreenElement||document.webkitFullscreenElement)&&fsMode){fsMode=false;root.classList.remove("slls-rm-fs");draw();}}
    document.addEventListener("fullscreenchange",onFullscreenChange);document.addEventListener("webkitfullscreenchange",onFullscreenChange);document.addEventListener("keydown",event=>{if(event.key==="Escape"&&fsMode)setFullscreen(false);});
    function tree(){const all=s.connecting?[]:model.get("objects")||[],q=s.search.trim().toLowerCase();const rows=all.map(t=>{if(!q||t.name.toLowerCase().includes(q))return t;const partitions=(t.partitions||[]).filter(p=>p.name.toLowerCase().includes(q));return partitions.length?{...t,partitions}:null;}).filter(Boolean).sort((left,right)=>left.name.localeCompare(right.name,undefined,{sensitivity:"base"}));if(!rows.length)return`<div class="slls-rm-empty">${all.length?"No tables or partitions match your search.":objectsBusy()||!model.get("objects_version")?"Loading tables and partitions...":"No tables or partitions were found."}</div>`;return rows.map(t=>{const open=s.expanded.has(t.name)||!!q,checked=s.tables.has(t.name),partial=[...s.parts].some(v=>v.startsWith(`${t.name}\u0000`)),parts=t.partitions||[],tableIcon=t.kind==="calculation_group"?I.calculationGroup:t.kind==="calculated_table"?I.calculatedTable:t.kind==="field_parameter"?I.fieldParameter:I.table,tableKind={calculation_group:"Calculation Group",calculated_table:"Calculated Table",field_parameter:"Field Parameter"}[t.kind]||"Table";return`<div class="slls-rm-table"><div class="slls-rm-table-row"><button class="slls-rm-caret ${open?"open":""}" data-expand="${esc(t.name)}">${I.caret}</button><input type="checkbox" aria-label="Refresh ${esc(t.name)}" data-table="${esc(t.name)}" ${checked?"checked":""} ${partial?"data-partial=1":""}><span class="slls-rm-object-icon" title="${tableKind}" aria-label="${tableKind}">${tableIcon}</span><span class="slls-rm-name">${esc(t.name)}</span><span class="slls-rm-count">${parts.length} partition${parts.length===1?"":"s"}</span></div><div class="slls-rm-partitions ${open?"open":""}">${parts.map(p=>`<label class="slls-rm-partition"><input type="checkbox" role="switch" aria-label="Refresh ${esc(p.name)}" data-partition="${esc(p.name)}" data-owner="${esc(t.name)}" ${checked||s.parts.has(pkey(t.name,p.name))?"checked":""} ${checked?"disabled":""}><span class="slls-rm-object-icon">${I.partition}</span><span class="slls-rm-name">${esc(p.name)}</span>${p.mode?`<span class="slls-rm-pill">${esc(p.mode)}</span>`:""}<span class="slls-rm-muted">${esc(date(p.refreshedTime))}</span></label>`).join("")}</div></div>`;}).join("");}
    function status(){const x=s.connecting?{}:model.get("refresh_status")||{},busy=refreshing();if(!busy&&!x.message&&!x.status)return"";const value=x.status||(busy?"Unknown":""),kind=x.kind||(value==="Completed"?"success":value==="Failed"?"error":""),title=value==="Completed"?"Refresh completed":value==="Failed"?"Refresh failed":value==="Cancelled"?"Refresh cancelled":"Refresh in progress...",elapsed=duration(x.startTime,x.endTime),targets=x.objects||[],meta=x.startTime?`Started ${date(x.startTime)}${x.endTime?` · ended ${date(x.endTime)}`:""}`:"",facts=[["Refresh type",x.refreshType],["Duration",elapsed]].filter(([,v])=>v),rows=targets.map(o=>`<tr><td>${esc(o.table||"-")}</td><td>${esc(o.partition||"-")}</td><td>${esc(o.status||"-")}</td></tr>`).join("");return`<div class="slls-rm-status ${kind}"><div class="slls-rm-status-head"><span class="slls-rm-status-icon ${busy?"slls-rm-spin":""}">${value==="Completed"?I.check:value==="Failed"?I.close:I.refresh}</span><div><strong>${esc(title)}</strong>${meta?`<div class="slls-rm-status-meta">${esc(meta)}</div>`:""}</div></div>${facts.length?`<div class="slls-rm-status-facts">${facts.map(([label,v])=>`<div class="slls-rm-status-fact"><span>${label}</span><b>${esc(v)}</b></div>`).join("")}</div>`:""}${x.message?`<div class="slls-rm-status-message">${esc(x.message)}</div>`:""}${rows?`<div class="slls-rm-tablewrap"><table class="slls-rm-data"><thead><tr><th>Table</th><th>Partition</th><th>Status</th></tr></thead><tbody>${rows}</tbody></table></div>`:""}</div>`;}
    const formatMs=value=>value>=1000?`${(value/1000).toFixed(1)}s`:`${Math.round(value)}ms`;
    function gantt(){const events=s.connecting?[]:model.get("gantt_events")||[];if(!events.length)return"";const starts=events.map(event=>Date.parse(event.startTime)).filter(Number.isFinite),ends=events.map(event=>Date.parse(event.endTime)).filter(Number.isFinite),minimum=Math.min(...starts),maximum=Math.max(...ends),span=Math.max(maximum-minimum,1),groups=new Map();events.forEach(event=>{const rows=groups.get(event.objectName)||[];rows.push(event);groups.set(event.objectName,rows);});const rows=[...groups.entries()].sort(([,left],[,right])=>Date.parse(left[0].startTime)-Date.parse(right[0].startTime)).map(([name,items])=>{const filterText=items.flatMap(event=>[event.tableName,event.partitionName,event.objectName]).filter(Boolean).join(" ").toLowerCase();return`<div class="slls-rm-gantt-row" data-gantt-row data-filter="${esc(filterText)}"><span class="slls-rm-gantt-label" title="${esc(name)}">${esc(name)}</span><div class="slls-rm-gantt-track">${items.map(event=>{const start=Date.parse(event.startTime),end=Date.parse(event.endTime),left=Math.max(0,(start-minimum)/span*100),width=Math.max(.3,(end-start)/span*100),color=event.eventSubclass==="ExecuteSql"?"#0070c0":"#ffc000";return`<span class="slls-rm-gantt-bar" style="left:${left}%;width:${Math.min(width,100-left)}%;background:${color}" title="${esc(name)} · ${esc(event.eventSubclass==="ExecuteSql"?"Execute SQL":"Process")} · ${esc(formatMs(event.durationMs||0))} · CPU ${esc(formatMs(event.cpuTimeMs||0))}"></span>`;}).join("")}</div></div>`;}).join("");return`<div class="slls-rm-gantt"><div class="slls-rm-gantt-head"><strong>Refresh timeline</strong><div class="slls-rm-gantt-legend"><span class="slls-rm-gantt-key"><i class="slls-rm-gantt-swatch" style="background:#ffc000"></i>Process</span><span class="slls-rm-gantt-key"><i class="slls-rm-gantt-swatch" style="background:#0070c0"></i>Execute SQL</span><span>Total ${esc(formatMs(span))}</span></div></div><div class="slls-rm-gantt-search"><span>${I.search}</span><input class="slls-rm-input" data-gantt-search value="${esc(s.ganttSearch)}" placeholder="Search tables and partitions..." aria-label="Search refresh timeline by table or partition"></div><div class="slls-rm-gantt-rows">${rows}<div class="slls-rm-empty" data-gantt-empty hidden>No timeline rows match your search.</div></div><div class="slls-rm-gantt-axis"><span>Elapsed</span><div class="slls-rm-gantt-ticks"><span>0ms</span><span>${esc(formatMs(span/2))}</span><span>${esc(formatMs(span))}</span></div></div></div>`;}
    function applyGanttFilter(){const input=root.querySelector("[data-gantt-search]");if(!input)return;s.ganttSearch=input.value;const query=s.ganttSearch.trim().toLowerCase(),rows=[...root.querySelectorAll("[data-gantt-row]")];let visible=0;rows.forEach(row=>{const show=!query||row.dataset.filter.includes(query);row.classList.toggle("filtered",!show);if(show)visible++;});const empty=root.querySelector("[data-gantt-empty]");if(empty)empty.hidden=visible>0;}
    function history(){const rows=s.connecting?[]:model.get("history")||[],loading=!!model.get("history_loading");return`<div class="slls-rm-panel ${s.history?"open":""}"><div class="slls-rm-panel-head"><button class="slls-rm-panel-toggle" data-panel="history"><span class="slls-rm-caret">${I.caret}</span>${I.history}<span>Refresh history</span></button>${rows.length?`<span class="slls-rm-badge">${rows.length}</span>`:""}<button class="sl-reload-btn ${loading?"sl-spinning":""}" data-reload-history title="Reload refresh history" ${loading?"disabled":""}>${I.refresh}</button></div><div class="slls-rm-panel-body">${rows.length?`<div class="slls-rm-tablewrap"><table class="slls-rm-data"><thead><tr><th>Type</th><th>Start</th><th>End</th><th>Duration</th><th>Status</th><th>Refresh ID</th><th>Actions</th></tr></thead><tbody>${rows.map(r=>`<tr data-detail="${esc(r.requestId)}"><td>${esc(r.refreshType)}</td><td>${when(r.startTime)}</td><td>${r.endTime?when(r.endTime):"-"}</td><td>${esc(duration(r.startTime,r.endTime)||"-")}</td><td><span class="slls-rm-badge ${esc(r.status)}">${esc(r.status)}</span></td><td><code title="${esc(r.requestId)}">${esc(r.requestId)}</code></td><td>${r.status==="Unknown"?`<button class="slls-rm-iconbtn slls-rm-history-cancel" data-cancel-history="${esc(r.requestId)}" title="Cancel refresh" aria-label="Cancel refresh">${I.close}</button>`:""}</td></tr>`).join("")}</tbody></table></div>`:`<div class="slls-rm-empty">${model.get("history_loaded")?"No refresh history for this model yet.":"Open this panel to load refresh history."}</div>`}</div></div>`;}
    function schedule(){const current=s.connecting?{}:model.get("schedule")||{},loading=!!model.get("schedule_loading");if(!s.draft&&current.exists)s.draft=JSON.parse(JSON.stringify(current));const d=s.draft||{days:[],times:[],localTimeZoneId:"UTC",notifyOption:"NoNotification",enabled:false},timeRows=(d.times||[]).map((time,index)=>`<div class="slls-rm-time-row"><select class="slls-rm-select" data-time-index="${index}" aria-label="Refresh time ${index+1}">${timeOptions.filter(option=>option===time||!d.times.includes(option)).map(option=>`<option value="${option}" ${option===time?"selected":""}>${option}</option>`).join("")}</select><button class="slls-rm-iconbtn" data-remove-time="${index}" title="Remove time" aria-label="Remove time ${esc(time)}">${I.close}</button></div>`).join("");return`<div class="slls-rm-panel ${s.schedule?"open":""}"><div class="slls-rm-panel-head"><button class="slls-rm-panel-toggle" data-panel="schedule"><span class="slls-rm-caret">${I.caret}</span>${I.calendar}<span>Refresh schedule</span>${current.exists?`<span class="slls-rm-badge ${current.enabled?"Completed":""}">${current.enabled?"Enabled":"Disabled"}</span>`:""}</button>${s.schedule?`<button class="sl-reload-btn ${loading?"sl-spinning":""}" data-reload-schedule title="Reload refresh schedule" aria-label="Reload refresh schedule" ${loading?"disabled":""}>${I.refresh}</button>`:""}</div><div class="slls-rm-panel-body">${loading&&!model.get("schedule_loaded")?`<div class="slls-rm-empty">Loading refresh schedule...</div>`:model.get("schedule_loaded")&&!current.exists?`<div class="slls-rm-empty">${esc(current.message||"This model has no refresh schedule.")}</div>`:`<div class="slls-rm-schedule-state"><div><strong>Scheduled refresh</strong><span>${d.enabled?"Power BI refreshes this model on the schedule below.":"The schedule is saved but turned off."}</span></div><button class="slls-rm-switch" type="button" role="switch" aria-checked="${d.enabled}" aria-label="${d.enabled?"Disable":"Enable"} scheduled refresh" data-toggle-schedule title="${d.enabled?"Disable":"Enable"} scheduled refresh"><span class="slls-rm-switch-knob"></span></button></div><div class="slls-rm-days">${weekdays.map(([v,l])=>`<button class="slls-rm-day ${(d.days||[]).includes(v)?"active":""}" data-day="${v}">${l}</button>`).join("")}</div><div class="slls-rm-schedule-grid"><div class="slls-rm-field"><label>Times</label><div class="slls-rm-times">${timeRows||`<span class="slls-rm-muted">No times set.</span>`}<button class="slls-rm-btn slls-rm-add-time" data-add-time ${d.times.length>=timeOptions.length?"disabled":""}>${I.plus}Add time</button></div></div><div class="slls-rm-field"><label>Time zone</label><input class="slls-rm-input" data-schedule="timezone" value="${esc(d.localTimeZoneId||"UTC")}"></div><div class="slls-rm-field"><label>Notification</label><select class="slls-rm-select" data-schedule="notify"><option value="NoNotification" ${d.notifyOption==="NoNotification"?"selected":""}>No notification</option><option value="MailOnFailure" ${d.notifyOption==="MailOnFailure"?"selected":""}>Mail on failure</option></select></div></div><div class="slls-rm-actions slls-rm-schedule-actions"><button class="slls-rm-btn primary slls-rm-save-schedule" data-save-schedule ${!(d.days||[]).length?"disabled":""}>${I.save}Save schedule</button><span class="slls-rm-schedule-help">Saving also enables the schedule. Times must be on the hour or half hour.</span></div>`}</div></div>`;}
    function detailError(value){if(!value)return"—";try{const parsed=typeof value==="string"?JSON.parse(value):value;return parsed.errorDescription||parsed.errorCode||parsed.message||"—";}catch(_error){return String(value);}}
    function detail(){const d=model.get("detail")||{},attempts=d.refreshAttempts||[],targets=d.objects||[],fields=[["Current type",d.currentRefreshType||d.type||d.refreshType],["Commit mode",d.commitMode],["Initiated by",d.initiatedBy],["Attempts",d.numberOfAttempts??attempts.length],["Start",date(d.startTime)],["End",d.endTime?date(d.endTime):"-"],["Duration",duration(d.startTime,d.endTime)||"-"]];const attemptRows=attempts.map((a,index)=>`<tr><td>${esc(a.attemptId??index+1)}</td><td>${esc(a.type||"-")}</td><td>${esc(date(a.startTime))}</td><td>${esc(a.endTime?date(a.endTime):"-")}</td><td>${esc(duration(a.startTime,a.endTime)||"-")}</td><td class="slls-rm-detail-error" title="${esc(detailError(a.serviceExceptionJson))}">${esc(detailError(a.serviceExceptionJson))}</td></tr>`).join("");const objectRows=targets.map(o=>`<tr><td>${esc(o.table||"-")}</td><td>${esc(o.partition||"-")}</td><td>${esc(o.status||"-")}</td></tr>`).join("");return`<div class="slls-rm-overlay ${s.detail?"show":""}"><div class="slls-rm-modal"><div class="slls-rm-modal-head"><div><h2>Refresh details</h2><code>${esc(d.requestId||"Loading...")}</code></div><button class="slls-rm-iconbtn" data-close-detail title="Close refresh details" aria-label="Close refresh details">${I.close}</button></div><div class="slls-rm-modal-body">${d.requestId?`<div class="slls-rm-summary">${fields.map(([label,value])=>`<div><span>${label}</span><b>${esc(value??"-")}</b></div>`).join("")}</div><section class="slls-rm-detail-section"><div class="slls-rm-detail-title">Attempts</div>${attemptRows?`<div class="slls-rm-tablewrap"><table class="slls-rm-data"><thead><tr><th>#</th><th>Type</th><th>Start</th><th>End</th><th>Duration</th><th>Error</th></tr></thead><tbody>${attemptRows}</tbody></table></div>`:`<div class="slls-rm-empty">No attempt details are available.</div>`}</section><section class="slls-rm-detail-section"><div class="slls-rm-detail-title">Objects</div>${objectRows?`<div class="slls-rm-tablewrap"><table class="slls-rm-data"><thead><tr><th>Table</th><th>Partition</th><th>Status</th></tr></thead><tbody>${objectRows}</tbody></table></div>`:`<div class="slls-rm-empty">No object details are available.</div>`}</section>`:`<div class="slls-rm-empty">Loading refresh details...</div>`}</div></div></div>`;}
    function picker(){if(!s.pickWs)s.pickWs=model.get("workspace_id")||"";const connected=!!model.get("connected"),loading=pickerBusy(),error=s.pickerError?model.get("picker_error"):"",note=error?`<span class="slls-rm-picker-note error" role="alert">${esc(error)}</span>`:"";return`<div class="slls-rm-picker-wrap"><div class="slls-rm-picker"><div class="slls-rm-picker-top"><div class="slls-rm-picker-head"><div class="slls-rm-picker-title">Connect to a semantic model</div><div class="slls-rm-picker-sub">Select a workspace and semantic model to begin.</div></div><button class="sl-reload-btn${loading?" sl-spinning":""}" data-picker-reload type="button" title="Reload workspaces and semantic models" aria-label="Reload workspaces and semantic models" ${loading||s.connecting?"disabled":""}>${I.refresh}</button></div><div class="slls-rm-picker-grid"><div class="slls-rm-field"><label>Workspace</label><div data-picker-ws></div></div><div class="slls-rm-field"><label>Semantic model</label><div data-picker-ds></div></div></div><div class="slls-rm-picker-actions">${note}${connected?`<button class="slls-rm-btn" data-picker-close ${s.connecting?"disabled":""}>Cancel</button>`:""}<button class="slls-rm-btn primary slls-rm-picker-connect" data-picker-connect ${!s.pickDs||loading?"disabled":""}>Connect</button></div></div></div>`;}
    function header(){if(embedded)return"";const connected=!!model.get("connected")||s.connecting,picking=!connected||s.pickerOpen,names=s.connecting&&s.pendingModel?s.pendingModel:{dataset_name:model.get("dataset_name"),workspace_name:model.get("workspace_name")},subtitle=connected?`${esc(names.dataset_name)} &middot; ${esc(names.workspace_name)}`:"Choose a workspace and semantic model",fullscreenLabel=fsMode?"Exit full screen":"Full screen";return`<header class="slls-rm-header"><span class="slls-rm-mark">${I.refresh}</span><div class="slls-rm-heading"><div class="slls-rm-title-row"><h1 class="slls-rm-title">Refresh Manager</h1>${connected&&!picking?`<button class="sl-change-btn" data-change-model title="Change semantic model / workspace" aria-label="Change semantic model / workspace" ${refreshing()||s.connecting?"disabled":""}>${I.swap}</button>`:""}</div><div class="slls-rm-subtitle">${subtitle}</div></div>${sllsFontSizeButtonHtml()}<button class="sl-info-btn" data-info title="About this tool" aria-label="About this tool">${SLLS_INFO_ICON}</button><button class="sl-theme-btn" data-fullscreen title="${fullscreenLabel}" aria-label="${fullscreenLabel}">${fsMode?I.fullscreenExit:I.fullscreen}</button><button class="sl-theme-btn" data-theme title="Toggle theme">${model.get("dark_mode")?I.sun:I.moon}</button></header>`;}
    function bindHeader(){const themeBtn=root.querySelector("[data-theme]"),fullscreenBtn=root.querySelector("[data-fullscreen]");if(themeBtn)themeBtn.onclick=()=>{model.set("dark_mode",!model.get("dark_mode"));model.save_changes();draw();};if(fullscreenBtn)fullscreenBtn.onclick=()=>setFullscreen(!fsMode);const infoBtn=root.querySelector("[data-info]");if(infoBtn)infoBtn.onclick=()=>sllsShowToolInfo(root,SLLS_TOOL_INFO);if(!embedded)sllsApplyFontSize(root);const change=root.querySelector("[data-change-model]");if(change)change.onclick=()=>{s.pickerOpen=true;s.pickerError=false;s.pickWs=model.get("workspace_id")||"";s.pickDs="";if(!model.get("workspaces_loaded")||(model.get("datasets")||{})[s.pickWs]===undefined)dispatch("open_picker",{workspace_id:s.pickWs});draw();};const expandAll=find("[data-expand-all]");if(expandAll){const collapse=s.expanded.size>0;expandAll.innerHTML=collapse?I.collapseRows:I.expandRows;expandAll.title=collapse?"Collapse all":"Expand all";}}
    function bindPicker(){bindHeader();const workspaces=model.get("workspaces")||[],datasets=(model.get("datasets")||{})[s.pickWs],loading=pickerBusy(),locked=loading||s.connecting;const wsPicker=createSearchSelect({placeholder:"Select a workspace\u2026",searchPlaceholder:"Filter workspaces\u2026",ariaLabel:"Workspace",emptyLabel:loading?"Loading workspaces\u2026":"No workspaces",onChange:option=>{s.pickWs=option.value;s.pickDs="";s.pickerError=false;dispatch("list_datasets",{workspace_id:option.value});draw();}});wsPicker.setOptions(workspaces.map(w=>({value:w.id,label:w.name})),s.pickWs);wsPicker.setDisabled(locked);root.querySelector("[data-picker-ws]").appendChild(wsPicker.el);const dsPicker=createSearchSelect({placeholder:"Select a semantic model\u2026",searchPlaceholder:"Filter semantic models\u2026",ariaLabel:"Semantic model",emptyLabel:!s.pickWs?"Select a workspace first\u2026":datasets===undefined?"Loading semantic models\u2026":"No semantic models",onChange:option=>{s.pickDs=option.value;s.pickerError=false;draw();}});dsPicker.setOptions((datasets||[]).map(d=>({value:d.id,label:d.name})),s.pickDs);dsPicker.setDisabled(!s.pickWs||datasets===undefined||locked);root.querySelector("[data-picker-ds]").appendChild(dsPicker.el);root.querySelector("[data-picker-reload]").onclick=()=>dispatch("reload_picker",{workspace_id:s.pickWs});const close=root.querySelector("[data-picker-close]");if(close)close.onclick=()=>{s.pickerOpen=false;s.pickerError=false;draw();};root.querySelector("[data-picker-connect]").onclick=()=>{if(!s.pickDs||s.connecting)return;const target={workspace_id:s.pickWs,dataset_id:s.pickDs,workspace_name:(workspaces.find(w=>w.id===s.pickWs)||{}).name||"",dataset_name:((datasets||[]).find(d=>d.id===s.pickDs)||{}).name||""};resetView();s.connecting=true;s.pendingModel=target;s.objectsLoading=true;s.objectsLoadedAt=null;dispatch("connect",target);draw();};}
    function draw(){if(!savedPosition)keepPosition();theme();if(!(model.get("connected")||s.connecting)||s.pickerOpen){root.innerHTML=header()+`<main class="slls-rm-body">${picker()}<div class="slls-rm-attribution">__SLLS_ATTRIBUTION__</div></main>`;if(toolbar)toolbar.innerHTML="";bindPicker();restorePosition();return;}const busy=refreshing(),policyOff=s.commit==="PartialBatch";if(policyOff)s.policy=false;root.innerHTML=header()+`<main class="slls-rm-body"><div class="slls-rm-grid"><section class="slls-rm-card">${toolbar?"":`<div class="slls-rm-card-head"><h2 class="slls-rm-card-title">Objects to refresh</h2>${objectTools()}</div>`}<div class="slls-rm-search"><span>${I.search}</span><input class="slls-rm-input" data-search value="${esc(s.search)}" placeholder="Search tables and partitions..."></div><label class="slls-rm-model"><input type="checkbox" role="switch" data-full ${s.full?"checked":""}>Refresh the entire model</label><div class="slls-rm-tree ${s.full?"disabled":""}">${tree()}</div></section><section><div class="slls-rm-card slls-rm-options">${embedded?"":`<div class="slls-rm-card-head"><h2 class="slls-rm-card-title">Refresh options</h2></div>`}<div class="slls-rm-fields"><div class="slls-rm-field"><label>Refresh type</label><select class="slls-rm-select" data-option="type">${Object.keys(hints).map(v=>`<option value="${v}" ${s.type===v?"selected":""}>${v==="DataOnly"?"Data only":v==="ClearValues"?"Clear values":v}</option>`).join("")}</select><p>${hints[s.type]}</p></div><div class="slls-rm-field"><label>Commit mode</label><select class="slls-rm-select" data-option="commit"><option value="Transactional" ${s.commit==="Transactional"?"selected":""}>Transactional</option><option value="PartialBatch" ${s.commit==="PartialBatch"?"selected":""}>Partial batch</option></select></div><div class="slls-rm-two"><div class="slls-rm-field"><label>Max parallelism</label><input class="slls-rm-input" type="number" min="1" value="${s.parallel}" data-option="parallel"></div><div class="slls-rm-field"><label>Retry count</label><input class="slls-rm-input" type="number" min="0" value="${s.retry}" data-option="retry"></div></div><div class="slls-rm-toggle-row"><span>Apply refresh policy</span><button class="slls-rm-switch" type="button" role="switch" aria-checked="${s.policy}" aria-label="Toggle apply refresh policy" data-option="policy" ${policyOff||busy?"disabled":""}><span class="slls-rm-switch-knob"></span></button></div>${policyOff?`<p class="slls-rm-toggle-help">Partial batch does not support applying the refresh policy.</p>`:""}<div class="slls-rm-toggle-row" title="Run the refresh under an Analysis Services trace and chart each partition's Process and source-query durations."><span>Visualize refresh</span><button class="slls-rm-switch" type="button" role="switch" aria-checked="${s.visualize}" aria-label="Toggle visualize refresh" data-option="visualize" ${busy?"disabled":""}><span class="slls-rm-switch-knob"></span></button></div>${s.visualize?`<p class="slls-rm-toggle-help">Charts each partition's processing timeline. Cancelling is not available while visualizing.</p>`:""}</div></div><div class="slls-rm-actions"><button class="slls-rm-btn primary ${busy?"slls-rm-spin":""}" data-refresh ${!busy&&!objectsReady()?`title="Available once the tables and partitions have loaded."`:""} ${busy||!objectsReady()||(!s.full&&!objects().length)?"disabled":""}>${I.refresh}${busy?"Refreshing...":"Refresh"}</button>${busy&&!s.visualize?`<button class="slls-rm-btn danger" data-cancel>Cancel</button>`:""}</div></section><section class="slls-rm-wide" data-live-status>${status()}</section><section class="slls-rm-wide" data-live-gantt>${gantt()}</section><section class="slls-rm-wide">${history()}</section><section class="slls-rm-wide">${schedule()}</section></div><div class="slls-rm-attribution">__SLLS_ATTRIBUTION__</div></main>${detail()}`;if(toolbar)toolbar.innerHTML=objectTools();bind();restorePosition();}
    function bind(){const one=find;bindHeader();one("[data-search]").oninput=e=>{s.search=e.target.value;draw();const x=one("[data-search]");x.focus();x.setSelectionRange(x.value.length,x.value.length);};one("[data-full]").onchange=e=>{s.full=e.target.checked;draw();};one("[data-expand-all]").onclick=()=>{const all=model.get("objects")||[];s.expanded.size?s.expanded.clear():all.forEach(t=>s.expanded.add(t.name));draw();};one("[data-reload-objects]").onclick=loadObjects;root.querySelectorAll("[data-expand]").forEach(b=>b.onclick=()=>{s.expanded.has(b.dataset.expand)?s.expanded.delete(b.dataset.expand):s.expanded.add(b.dataset.expand);draw();});root.querySelectorAll("[data-table]").forEach(x=>{if(x.dataset.partial)x.indeterminate=true;x.onchange=()=>{const n=x.dataset.table;x.checked?s.tables.add(n):s.tables.delete(n);[...s.parts].filter(v=>v.startsWith(`${n}\u0000`)).forEach(v=>s.parts.delete(v));draw();};});root.querySelectorAll("[data-partition]").forEach(x=>x.onchange=()=>{const k=pkey(x.dataset.owner,x.dataset.partition);x.checked?s.parts.add(k):s.parts.delete(k);s.tables.delete(x.dataset.owner);draw();});one('[data-option="type"]').onchange=e=>{s.type=e.target.value;draw();};one('[data-option="commit"]').onchange=e=>{s.commit=e.target.value;draw();};one('[data-option="parallel"]').onchange=e=>s.parallel=Math.max(1,Number(e.target.value)||1);one('[data-option="retry"]').onchange=e=>s.retry=Math.max(0,Number(e.target.value)||0);const policy=one('[data-option="policy"]');if(policy)policy.onclick=()=>{s.policy=!s.policy;draw();};const visualize=one('[data-option="visualize"]');if(visualize)visualize.onclick=()=>{s.visualize=!s.visualize;draw();};const start=one("[data-refresh]");if(start)start.onclick=()=>objectsReady()&&dispatch("start_refresh",{refresh_type:s.type,commit_mode:s.commit,max_parallelism:s.parallel,retry_count:s.retry,apply_refresh_policy:s.policy,visualize:s.visualize,objects:objects()});const cancel=one("[data-cancel]");if(cancel)cancel.onclick=()=>dispatch("cancel_refresh");root.querySelectorAll("[data-panel]").forEach(b=>b.onclick=()=>{if(b.dataset.panel==="history"){s.history=!s.history;if(s.history&&!model.get("history_loaded"))dispatch("load_history");}else{s.schedule=!s.schedule;if(s.schedule&&!model.get("schedule_loaded"))dispatch("load_schedule");}draw();});root.querySelectorAll("[data-detail]").forEach(r=>r.onclick=()=>{s.detail=true;model.set("detail",{});dispatch("load_detail",{request_id:r.dataset.detail});draw();});const close=one("[data-close-detail]");if(close)close.onclick=()=>{s.detail=false;draw();};root.querySelectorAll("[data-day]").forEach(b=>b.onclick=()=>{keepPosition();const a=s.draft.days,v=b.dataset.day;a.includes(v)?s.draft.days=a.filter(d=>d!==v):a.push(v);draw();});root.querySelectorAll("[data-time-index]").forEach(select=>select.onchange=e=>{keepPosition();s.draft.times[Number(select.dataset.timeIndex)]=e.target.value;draw();});root.querySelectorAll("[data-remove-time]").forEach(button=>button.onclick=()=>{keepPosition();s.draft.times=s.draft.times.filter((_,index)=>index!==Number(button.dataset.removeTime));draw();});const addTime=one("[data-add-time]");if(addTime)addTime.onclick=()=>{keepPosition();s.draft.times.push(timeOptions.find(option=>!s.draft.times.includes(option))||"00:00");draw();};const zone=one('[data-schedule="timezone"]');if(zone)zone.onchange=e=>s.draft.localTimeZoneId=e.target.value.trim()||"UTC";const notify=one('[data-schedule="notify"]');if(notify)notify.onchange=e=>s.draft.notifyOption=e.target.value;const save=one("[data-save-schedule]");if(save)save.onclick=()=>{keepPosition();s.draft.times=[...new Set(s.draft.times)].sort();dispatch("save_schedule",{schedule:s.draft});};const toggle=one("[data-toggle-schedule]");if(toggle)toggle.onclick=()=>{keepPosition();dispatch("toggle_schedule",{enabled:!s.draft.enabled});};}
    const updateLive=(selector,render)=>{const node=root.querySelector(selector);if(node)node.innerHTML=render();else draw();};
    const updateGantt=()=>{const current=root.querySelector("[data-gantt-search]"),focused=document.activeElement===current,start=focused?current.selectionStart:null,end=focused?current.selectionEnd:null,scrollTop=root.querySelector(".slls-rm-gantt-rows")?.scrollTop||0;updateLive("[data-live-gantt]",gantt);applyGanttFilter();const rows=root.querySelector(".slls-rm-gantt-rows");if(rows)rows.scrollTop=scrollTop;if(focused){const input=root.querySelector("[data-gantt-search]");if(input){input.focus();input.setSelectionRange(start,end);}}};
    root.addEventListener("input",event=>{if(event.target.matches("[data-gantt-search]"))applyGanttFilter();});
    let lastRefreshDone=refreshDone();
    ["objects_loading","history","history_loaded","history_loading","schedule_loaded","schedule_loading","busy","detail","dark_mode","connected","workspaces","workspaces_loaded","datasets","picker_loading"].forEach(n=>model.on(`change:${n}`,draw));model.on("change:objects",()=>{pruneSelection();draw();});model.on("change:objects_version",()=>{s.objectsLoading=false;s.objectsLoadedAt=new Date();draw();});model.on("change:refresh_status",()=>{const done=refreshDone();if(done!==lastRefreshDone){lastRefreshDone=done;draw();}else updateLive("[data-live-status]",status);});model.on("change:gantt_events",updateGantt);model.on("change:schedule",()=>{s.draft=null;draw();});model.on("change:connect_failed",()=>{s.connecting=false;s.pendingModel=null;s.objectsLoading=false;s.pickerOpen=true;s.pickerError=true;draw();});model.on("change:connect_done",()=>{const wasConnecting=s.connecting;s.connecting=false;s.pendingModel=null;if(!wasConnecting)resetView();draw();});draw();if(model.get("connected"))loadObjects();
}
export default { render };
"""

_WIDGET_JS = (
    _WIDGET_JS.replace("__I_REFRESH__", _UI_ICONS["refresh"])
    .replace("__SLLS_ATTRIBUTION__", _ui_render_attribution_html())
    .replace("__I_SUN__", _UI_ICONS["sun"])
    .replace("__I_MOON__", _UI_ICONS["moon"])
    .replace("__I_SEARCH__", _UI_ICONS["search"])
    .replace("__I_CARET__", _UI_ICONS["caret_right"])
    .replace("__I_TABLE__", _UI_ICONS["table"])
    .replace("__I_CALCULATED_TABLE__", _UI_ICONS["calculated_table"])
    .replace("__I_CALCULATION_GROUP__", _UI_ICONS["calculation_group"])
    .replace("__I_FIELD_PARAMETER__", _UI_ICONS["field_parameter"])
    .replace("__I_PARTITION__", _UI_ICONS["partition"])
    .replace("__I_HISTORY__", _UI_ICONS["history"])
    .replace("__I_CALENDAR__", _UI_ICONS["date_table"])
    .replace("__I_CLOSE__", _UI_ICONS["close"])
    .replace("__I_CHECK__", _UI_ICONS["check"])
    .replace("__I_SAVE__", _UI_ICONS["save"])
    .replace("__I_PLUS__", _UI_ICONS["plus"])
    .replace("__I_FULLSCREEN__", _UI_ICONS["fullscreen"])
    .replace("__I_FULLSCREEN_EXIT__", _UI_ICONS["fullscreen_exit"])
    .replace("__I_SWAP__", _UI_ICONS["swap"])
    .replace("__I_EXPAND_ROWS__", _UI_ICONS["expand_rows"])
    .replace("__I_COLLAPSE_ROWS__", _UI_ICONS["collapse_rows"])
)
_WIDGET_JS = _UI_SEARCH_SELECT_JS + "\n" + _WIDGET_JS
_WIDGET_JS = _ui_tool_info_js("refresh_manager") + _WIDGET_JS


def _response_json(response: Any) -> dict[str, Any]:
    """Return JSON from a requests-like response or an existing mapping."""

    return response.json() if hasattr(response, "json") else dict(response or {})


def _refresh_detail_json(response: Any, request_id: str) -> dict[str, Any]:
    """Add the route refresh ID omitted by the execution-details response."""

    detail = _response_json(response)
    detail["requestId"] = request_id
    return detail


def _format_refreshed_time(value: Any) -> Optional[str]:
    if value is None:
        return None
    if hasattr(value, "isoformat"):
        return value.isoformat()
    if hasattr(value, "ToString"):
        text = value.ToString("o")
    else:
        text = str(value)
    return None if text.startswith("0001-") else text


def _get_refresh_trace_events(
    trace_logs: Any, partition_map: Any
) -> list[dict[str, Any]]:
    """Normalize refresh trace rows for the anywidget Gantt timeline."""

    if trace_logs is None or trace_logs.empty:
        return []
    filtered = trace_logs[
        trace_logs["Event Subclass"].isin(["ExecuteSql", "Process"])
    ].reset_index(drop=True)
    if filtered.empty:
        return []
    merged = filtered.merge(
        partition_map[["PartitionID", "Object Name", "TableName", "PartitionName"]],
        left_on="Object ID",
        right_on="PartitionID",
        how="inner",
    )

    def number(value: Any) -> int:
        try:
            return int(value)
        except (TypeError, ValueError):
            return 0

    return [
        {
            "objectName": str(row["Object Name"]),
            "tableName": str(row["TableName"]),
            "partitionName": str(row["PartitionName"]),
            "eventSubclass": str(row["Event Subclass"]),
            "startTime": _format_refreshed_time(row["Start Time"]) or "",
            "endTime": _format_refreshed_time(row["End Time"]) or "",
            "durationMs": number(row.get("Duration")),
            "cpuTimeMs": number(row.get("Cpu Time")),
        }
        for _, row in merged.iterrows()
    ]


def _read_refresh_trace_events(
    trace: Any, partition_map: Any, stop: bool = False
) -> list[dict[str, Any]]:
    """Read trace events without surfacing sempy's expected empty-log warning."""

    with warnings.catch_warnings():
        warnings.filterwarnings(
            "ignore",
            message="No trace logs have been recorded.*",
            category=UserWarning,
            module=r"sempy\.fabric\._trace\._trace",
        )
        trace_logs = trace.stop() if stop else trace.get_trace_logs()
    return _get_refresh_trace_events(trace_logs, partition_map)


# Microsoft.AnalysisServices.Tabular.ModeType / PartitionSourceType values as
# returned by the TMSCHEMA DMVs.
_PARTITION_MODES = {
    0: "Import",
    1: "DirectQuery",
    2: "Default",
    3: "Push",
    4: "Dual",
    5: "DirectLake",
}
_SOURCE_TYPE_CALCULATED = 2
_SOURCE_TYPE_CALCULATION_GROUP = 7
_EXTENDED_PROPERTY_COLUMN = 4


def _format_dmv_time(value: Any) -> Optional[str]:
    """Format a DMV timestamp; TMSCHEMA times are UTC but arrive timezone-naive."""

    import pandas as pd

    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    if hasattr(value, "isoformat"):
        if getattr(value, "year", 2) <= 1:
            return None
        text = value.isoformat()
        return text if getattr(value, "tzinfo", None) else f"{text}Z"
    text = str(value)
    return None if not text or text.startswith("0001-") else text


def _dmv_int(value: Any) -> Optional[int]:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _query_dmv(dataset_id: str, workspace_id: str, query: str) -> list[dict[str, Any]]:
    import sempy.fabric as fabric

    df = fabric.evaluate_dax(
        dataset=dataset_id, workspace=workspace_id, dax_string=query
    )
    df.columns = [str(column).strip("[]") for column in df.columns]
    return df.to_dict("records")


def _build_refresh_objects(
    tables: list[dict[str, Any]],
    partitions: list[dict[str, Any]],
    parameter_table_ids: Optional[set] = None,
) -> list[dict[str, Any]]:
    """Shape TMSCHEMA table/partition rows into the widget's object tree."""

    parameter_table_ids = parameter_table_ids or set()
    partitions_by_table: dict[Any, list[dict[str, Any]]] = {}
    for partition in partitions:
        partitions_by_table.setdefault(partition.get("TableID"), []).append(partition)

    objects = []
    for table in tables:
        table_id = table.get("TableID")
        rows = partitions_by_table.get(table_id, [])
        source_types = {_dmv_int(row.get("Type")) for row in rows}
        if _SOURCE_TYPE_CALCULATION_GROUP in source_types:
            kind = "calculation_group"
        elif _SOURCE_TYPE_CALCULATED in source_types:
            is_parameter = table_id in parameter_table_ids and any(
                "NAMEOF(" in str(row.get("QueryDefinition") or "").replace(" ", "")
                for row in rows
            )
            kind = "field_parameter" if is_parameter else "calculated_table"
        else:
            kind = "table"
        objects.append(
            {
                "name": str(table.get("TableName")),
                "kind": kind,
                "partitions": sorted(
                    (
                        {
                            "name": str(row.get("PartitionName")),
                            "mode": _PARTITION_MODES.get(_dmv_int(row.get("Mode")), ""),
                            "refreshedTime": _format_dmv_time(row.get("RefreshedTime")),
                        }
                        for row in rows
                    ),
                    key=lambda partition: partition["name"],
                ),
            }
        )
    return sorted(objects, key=lambda table: table["name"])


def _get_field_parameter_table_ids(dataset_id: str, workspace_id: str) -> set:
    """Tables owning a column with the ``ParameterMetadata`` extended property."""

    properties = _query_dmv(
        dataset_id,
        workspace_id,
        "SELECT [ObjectID], [ObjectType], [Name] FROM $SYSTEM.TMSCHEMA_EXTENDED_PROPERTIES",
    )
    column_ids = {
        row.get("ObjectID")
        for row in properties
        if _dmv_int(row.get("ObjectType")) == _EXTENDED_PROPERTY_COLUMN
        and str(row.get("Name")) == "ParameterMetadata"
    }
    if not column_ids:
        return set()
    columns = _query_dmv(
        dataset_id,
        workspace_id,
        "SELECT [ID] AS [ColumnID], [TableID] FROM $SYSTEM.TMSCHEMA_COLUMNS",
    )
    return {row.get("TableID") for row in columns if row.get("ColumnID") in column_ids}


def _get_refresh_objects_dmv(
    dataset_id: str, workspace_id: str
) -> list[dict[str, Any]]:
    """Read tables/partitions through lightweight DMV queries.

    Opening a TOM connection downloads the full model definition, which is
    slow for large models; the refresh tree only needs a handful of fields.
    """

    tables = _query_dmv(
        dataset_id,
        workspace_id,
        "SELECT [ID] AS [TableID], [Name] AS [TableName] FROM $SYSTEM.TMSCHEMA_TABLES",
    )
    partitions = _query_dmv(
        dataset_id,
        workspace_id,
        "SELECT [TableID], [Name] AS [PartitionName], [Mode], [Type], "
        "[RefreshedTime], [QueryDefinition] FROM $SYSTEM.TMSCHEMA_PARTITIONS",
    )
    parameter_table_ids: set = set()
    if any(_dmv_int(row.get("Type")) == _SOURCE_TYPE_CALCULATED for row in partitions):
        try:
            parameter_table_ids = _get_field_parameter_table_ids(
                dataset_id, workspace_id
            )
        except Exception:
            parameter_table_ids = set()
    return _build_refresh_objects(tables, partitions, parameter_table_ids)


def _get_refresh_objects(dataset_id: str, workspace_id: str) -> list[dict[str, Any]]:
    try:
        return _get_refresh_objects_dmv(dataset_id, workspace_id)
    except Exception:
        return _get_refresh_objects_tom(dataset_id, workspace_id)


def _get_refresh_objects_tom(
    dataset_id: str, workspace_id: str
) -> list[dict[str, Any]]:
    from sempy_labs.tom import connect_semantic_model

    tables = []
    with connect_semantic_model(
        dataset=dataset_id, workspace=workspace_id, readonly=True
    ) as tom:
        for table in tom.model.Tables:
            partitions = [
                {
                    "name": str(partition.Name),
                    "mode": str(getattr(partition, "Mode", "")).split(".")[-1],
                    "refreshedTime": _format_refreshed_time(
                        getattr(partition, "RefreshedTime", None)
                    ),
                }
                for partition in table.Partitions
            ]
            tables.append(
                {
                    "name": str(table.Name),
                    "kind": (
                        "calculation_group"
                        if table.CalculationGroup is not None
                        else (
                            "field_parameter"
                            if tom.is_field_parameter(table_name=str(table.Name))
                            else (
                                "calculated_table"
                                if any(
                                    str(getattr(partition, "SourceType", "")).split(
                                        "."
                                    )[-1]
                                    == "Calculated"
                                    for partition in table.Partitions
                                )
                                else "table"
                            )
                        )
                    ),
                    "partitions": sorted(
                        partitions, key=lambda partition: partition["name"]
                    ),
                }
            )
    return sorted(tables, key=lambda table: table["name"])


def _get_refresh_history(workspace_id: str, dataset_id: str) -> list[dict[str, Any]]:
    from sempy_labs._helper_functions import _base_api

    response = _base_api(
        request=f"/v1.0/myorg/groups/{workspace_id}/datasets/{dataset_id}/refreshes"
    )
    return [
        {
            "requestId": item.get("requestId", ""),
            "refreshType": item.get("refreshType", ""),
            "startTime": item.get("startTime", ""),
            "endTime": item.get("endTime", ""),
            "status": item.get("status", ""),
            "extendedStatus": item.get("extendedStatus", ""),
        }
        for item in _response_json(response).get("value", [])
    ]


def _get_refresh_schedule(workspace_id: str, dataset_id: str) -> dict[str, Any]:
    from sempy_labs._helper_functions import _base_api

    try:
        response = _base_api(
            request=f"/v1.0/myorg/groups/{workspace_id}/datasets/{dataset_id}/refreshSchedule",
            client="fabric_sp",
        )
        value = _response_json(response)
        return {
            "exists": True,
            "enabled": bool(value.get("enabled")),
            "days": value.get("days", []),
            "times": value.get("times", []),
            "localTimeZoneId": value.get("localTimeZoneId", "UTC"),
            "notifyOption": value.get("notifyOption", "NoNotification"),
        }
    except Exception as exc:
        return {"exists": False, "message": str(exc)}


def _refresh_manager_traits(traitlets) -> dict:
    """The synced traits of the refresh manager (shared by its embeddings)."""

    def sync(trait):
        return trait.tag(sync=True)

    return {
        "dataset_name": sync(traitlets.Unicode("")),
        "workspace_name": sync(traitlets.Unicode("")),
        "workspace_id": sync(traitlets.Unicode("")),
        "connected": sync(traitlets.Bool(False)),
        "workspaces": sync(traitlets.List(default_value=[])),
        "workspaces_loaded": sync(traitlets.Bool(False)),
        "datasets": sync(traitlets.Dict(default_value={})),
        "picker_loading": sync(traitlets.Bool(False)),
        "picker_error": sync(traitlets.Unicode("")),
        "dark_mode": sync(traitlets.Bool(False)),
        "objects": sync(traitlets.List(default_value=[])),
        "objects_loading": sync(traitlets.Bool(False)),
        # Bumped after every load attempt so the UI can clear its loading state
        # even when the reloaded metadata is identical (no `objects` change).
        "objects_version": sync(traitlets.Int(0)),
        "history": sync(traitlets.List(default_value=[])),
        "history_loaded": sync(traitlets.Bool(False)),
        "history_loading": sync(traitlets.Bool(False)),
        "schedule": sync(traitlets.Dict(default_value={})),
        "schedule_loaded": sync(traitlets.Bool(False)),
        "schedule_loading": sync(traitlets.Bool(False)),
        "detail": sync(traitlets.Dict(default_value={})),
        "refresh_status": sync(traitlets.Dict(default_value={})),
        "gantt_events": sync(traitlets.List(default_value=[])),
        "refresh_id": sync(traitlets.Unicode("")),
        "busy": sync(traitlets.Bool(False)),
        "pending_action": sync(traitlets.Dict(default_value={})),
        "run": sync(traitlets.Int(0)),
        "connect_done": sync(traitlets.Int(0)),
        "connect_failed": sync(traitlets.Int(0)),
    }


def _refresh_manager_controller(widget, ids: dict):
    """The refresh manager's kernel-side actions.

    ``widget`` is any object exposing the refresh manager traits as attributes
    (the refresh manager widget itself, or a view of another widget's traits);
    ``ids`` holds the connected ``workspace_id`` / ``workspace_name`` /
    ``dataset_id`` / ``dataset_name`` and is updated on connect. Returns
    ``handle(data)``, which runs one action, and ``connect(data, load=True)``.
    """

    import sempy.fabric as fabric
    from sempy_labs._helper_functions import _base_api

    def list_workspaces() -> list[dict[str, str]]:
        return _list_picker_workspaces(ids["workspace_id"], ids["workspace_name"])

    def list_datasets(target_workspace_id: str) -> list[dict[str, str]]:
        return _list_picker_datasets(target_workspace_id)

    def set_error(message: str) -> None:
        widget.refresh_status = {
            "status": "Failed",
            "kind": "error",
            "message": message,
        }

    def load_objects() -> None:
        widget.objects_loading = True
        try:
            widget.objects = _get_refresh_objects(
                ids["dataset_id"], ids["workspace_id"]
            )
        except Exception as exc:
            set_error(f"Unable to load tables and partitions: {exc}")
        finally:
            widget.objects_loading = False
            widget.objects_version = widget.objects_version + 1

    def load_picker_lists(target_workspace_id: str, include_workspaces: bool) -> None:
        widget.picker_loading = True
        try:
            if include_workspaces:
                widget.workspaces = list_workspaces()
                widget.workspaces_loaded = True
            if target_workspace_id:
                datasets = dict(widget.datasets)
                datasets[target_workspace_id] = list_datasets(target_workspace_id)
                widget.datasets = datasets
        finally:
            widget.picker_loading = False

    def connect(data: dict[str, Any], load: bool = True) -> None:
        target_workspace_id = str(data.get("workspace_id") or "")
        target_dataset_id = str(data.get("dataset_id") or "")
        widget.picker_error = ""
        if not target_workspace_id or not target_dataset_id:
            widget.picker_error = "Select a workspace and semantic model."
            widget.connect_failed = widget.connect_failed + 1
            return
        ids["workspace_id"] = target_workspace_id
        ids["dataset_id"] = target_dataset_id
        ids["workspace_name"] = str(data.get("workspace_name") or "")
        ids["dataset_name"] = str(data.get("dataset_name") or "")
        widget.workspace_id = ids["workspace_id"]
        widget.workspace_name = ids["workspace_name"]
        widget.dataset_name = ids["dataset_name"]
        widget.objects = []
        widget.history = []
        widget.history_loaded = False
        widget.schedule = {}
        widget.schedule_loaded = False
        widget.detail = {}
        widget.refresh_status = {}
        widget.gantt_events = []
        widget.refresh_id = ""
        widget.connected = True
        # Signal the switch before loading so the main page shows right away
        # and the tree fills in once the metadata arrives.
        widget.connect_done = widget.connect_done + 1
        if load:
            load_objects()

    def load_history() -> None:
        widget.history_loading = True
        try:
            widget.history = _get_refresh_history(
                ids["workspace_id"], ids["dataset_id"]
            )
        except Exception as exc:
            set_error(f"Unable to load refresh history: {exc}")
        finally:
            widget.history_loaded = True
            widget.history_loading = False

    def load_schedule() -> None:
        widget.schedule_loading = True
        try:
            widget.schedule = _get_refresh_schedule(
                ids["workspace_id"], ids["dataset_id"]
            )
        finally:
            widget.schedule_loaded = True
            widget.schedule_loading = False

    def submit_refresh(data: dict[str, Any]) -> tuple[str, str]:
        refresh_type = str(data.get("refresh_type", "Full"))
        request_id = fabric.refresh_dataset(
            dataset=ids["dataset_id"],
            workspace=ids["workspace_id"],
            refresh_type={
                "Full": "full",
                "Automatic": "automatic",
                "Calculate": "calculate",
                "DataOnly": "dataOnly",
                "ClearValues": "clearValues",
                "Defragment": "defragment",
            }.get(refresh_type, "full"),
            retry_count=max(0, int(data.get("retry_count", 0))),
            apply_refresh_policy=bool(data.get("apply_refresh_policy", False)),
            max_parallelism=max(1, int(data.get("max_parallelism", 10))),
            commit_mode=(
                "partialBatch"
                if data.get("commit_mode") == "PartialBatch"
                else "transactional"
            ),
            objects=data.get("objects") or None,
        )
        return str(request_id), refresh_type

    def update_refresh_status(details: dict[str, Any], refresh_type: str) -> str:
        status = details.get("status", "Unknown")
        messages = details.get("messages", [])
        message = "\n".join(
            filter(
                None,
                (
                    f"{item.get('type', '')}: {item.get('message', '')}".strip(": ")
                    for item in messages
                ),
            )
        )
        widget.refresh_status = {
            "status": status,
            "kind": "error" if status == "Failed" else "",
            "message": message or f"{refresh_type} refresh status: {status}",
            "refreshType": details.get("currentRefreshType")
            or details.get("type", refresh_type),
            "startTime": details.get("startTime", ""),
            "endTime": details.get("endTime", ""),
            "objects": details.get("objects", []),
        }
        return status

    def finish_refresh() -> None:
        """End the running state before the follow-up history/table reloads."""

        widget.busy = False
        widget.refresh_id = ""

    def poll_refresh(request_id: str, refresh_type: str) -> None:
        try:
            while True:
                response = _base_api(
                    request=(
                        f"/v1.0/myorg/groups/{ids['workspace_id']}/datasets/"
                        f"{ids['dataset_id']}/refreshes/{request_id}"
                    ),
                    status_codes=[200, 202],
                )
                details = _response_json(response)
                status = update_refresh_status(details, refresh_type)
                if status in {"Completed", "Failed", "Cancelled", "Disabled"}:
                    break
                time.sleep(3)
            finish_refresh()
            load_history()
            load_objects()
        except Exception as exc:
            set_error(str(exc))
        finally:
            finish_refresh()

    def run_visualized_refresh(data: dict[str, Any]) -> None:
        import sempy_labs._icons as icons
        from sempy_labs._helper_functions import _get_partition_map

        try:
            partition_map = _get_partition_map(ids["dataset_id"], ids["workspace_id"])
            with fabric.create_trace_connection(
                dataset=ids["dataset_id"], workspace=ids["workspace_id"]
            ) as trace_connection:
                with trace_connection.create_trace(icons.refresh_event_schema) as trace:
                    trace.start()
                    request_id, refresh_type = submit_refresh(data)
                    widget.refresh_id = request_id
                    status = "Unknown"
                    while True:
                        response = _base_api(
                            request=(
                                f"/v1.0/myorg/groups/{ids['workspace_id']}/datasets/"
                                f"{ids['dataset_id']}/refreshes/{request_id}"
                            ),
                            status_codes=[200, 202],
                        )
                        status = update_refresh_status(
                            _response_json(response), refresh_type
                        )
                        widget.gantt_events = _read_refresh_trace_events(
                            trace, partition_map
                        )
                        if status in {
                            "Completed",
                            "Failed",
                            "Cancelled",
                            "Disabled",
                        }:
                            break
                        time.sleep(3)
                    if status == "Completed":
                        time.sleep(5)
                        widget.gantt_events = _read_refresh_trace_events(
                            trace, partition_map, stop=True
                        )
            finish_refresh()
            load_history()
            load_objects()
        except Exception as exc:
            set_error(str(exc))
        finally:
            finish_refresh()

    def start_refresh(data: dict[str, Any]) -> None:
        if widget.busy:
            return
        # Status first: the UI treats busy + a final status as finished.
        widget.refresh_status = {
            "status": "Unknown",
            "message": "Submitting enhanced refresh request...",
        }
        widget.busy = True
        widget.gantt_events = []
        try:
            if bool(data.get("visualize")):
                _run_widget_task(run_visualized_refresh, (dict(data),))
            else:
                request_id, refresh_type = submit_refresh(data)
                widget.refresh_id = request_id
                _run_widget_task(poll_refresh, (request_id, refresh_type))
        except Exception as exc:
            widget.busy = False
            set_error(str(exc))

    def cancel_refresh(request_id: Optional[str] = None) -> None:
        from sempy_labs._refresh_semantic_model import cancel_dataset_refresh

        target_request_id = request_id or widget.refresh_id
        if not target_request_id:
            return
        try:
            cancel_dataset_refresh(
                dataset=ids["dataset_id"],
                request_id=target_request_id,
                workspace=ids["workspace_id"],
            )
        except Exception as exc:
            response = getattr(exc, "response", None)
            status_code = getattr(response, "status_code", None)
            error_text = str(exc)
            cancellation_conflict = (
                status_code == 409 or "409 Conflict" in error_text
            ) and "cannot be cancelled" in error_text
            if not cancellation_conflict:
                raise
            widget.refresh_status = {
                "status": "Completed",
                "kind": "success",
                "message": (
                    "This refresh has already completed and no longer needs "
                    "to be cancelled."
                ),
            }
            load_history()
            return
        load_history()
        refreshed_request = next(
            (
                item
                for item in widget.history
                if str(item.get("requestId") or "") == target_request_id
            ),
            {},
        )
        refreshed_status = str(refreshed_request.get("status") or "Unknown")
        if refreshed_status == "Completed":
            widget.refresh_status = {
                "status": "Completed",
                "kind": "success",
                "message": (
                    "This refresh completed before the cancellation could be "
                    "applied."
                ),
            }
        else:
            widget.refresh_status = {
                "status": refreshed_status,
                "message": "Cancellation requested...",
            }

    def save_schedule(data: dict[str, Any]) -> None:
        schedule = dict(data.get("schedule") or {})
        _base_api(
            request=f"/v1.0/myorg/groups/{ids['workspace_id']}/datasets/{ids['dataset_id']}/refreshSchedule",
            method="patch",
            payload={
                "value": {
                    "days": schedule.get("days", []),
                    "times": schedule.get("times", []),
                    "enabled": True,
                    "localTimeZoneId": schedule.get("localTimeZoneId", "UTC"),
                    "notifyOption": schedule.get("notifyOption", "NoNotification"),
                }
            },
            client="fabric_sp",
        )
        load_schedule()

    def handle(data: dict[str, Any]) -> None:
        action = data.get("action")
        try:
            if action == "load_objects":
                load_objects()
            elif action == "list_workspaces":
                load_picker_lists("", include_workspaces=True)
            elif action == "reload_picker":
                load_picker_lists(
                    str(data.get("workspace_id") or ""), include_workspaces=True
                )
            elif action == "open_picker":
                target_workspace_id = str(data.get("workspace_id") or "")
                load_picker_lists(
                    (
                        target_workspace_id
                        if target_workspace_id not in widget.datasets
                        else ""
                    ),
                    include_workspaces=not widget.workspaces_loaded,
                )
            elif action == "list_datasets":
                load_picker_lists(
                    str(data.get("workspace_id") or ""), include_workspaces=False
                )
            elif action == "connect":
                connect(data)
            elif action == "load_history":
                load_history()
            elif action == "load_schedule":
                load_schedule()
            elif action == "load_detail":
                request_id = str(data.get("request_id") or "")
                response = _base_api(
                    request=(
                        f"/v1.0/myorg/groups/{ids['workspace_id']}/datasets/{ids['dataset_id']}/"
                        f"refreshes/{request_id}"
                    )
                )
                widget.detail = _refresh_detail_json(response, request_id)
            elif action == "start_refresh":
                start_refresh(data)
            elif action == "cancel_refresh":
                cancel_refresh(str(data.get("request_id") or "") or None)
            elif action == "save_schedule":
                save_schedule(data)
            elif action == "toggle_schedule":
                _base_api(
                    request=f"/v1.0/myorg/groups/{ids['workspace_id']}/datasets/{ids['dataset_id']}/refreshSchedule",
                    method="patch",
                    payload={"value": {"enabled": bool(data.get("enabled"))}},
                    client="fabric_sp",
                )
                load_schedule()
        except Exception as exc:
            set_error(str(exc))

    return handle, connect


@log
@silent_ui
def refresh_manager(
    dataset: Optional[str | UUID] = None,
    workspace: Optional[str | UUID] = None,
    dark_mode: bool = False,
):
    """Display an interactive semantic model refresh manager.

    The manager can refresh an entire semantic model, selected tables, or
    selected partitions. It also displays live status, recent enhanced-refresh
    history, execution details, and the model's scheduled-refresh settings.

    Parameters
    ----------
    dataset : str | uuid.UUID, default=None
        Name or ID of the semantic model. Defaults to None which opens a
        workspace / semantic model picker.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached
        lakehouse or, if no lakehouse is attached, the notebook workspace.
    dark_mode : bool, default=False
        If True, render the interface using the dark theme.
    """
    try:
        import anywidget
        import traitlets
    except ImportError as exc:
        raise ImportError(
            "The 'refresh_manager' function requires the 'anywidget' package. "
            "Install it with: pip install anywidget"
        ) from exc

    from sempy_labs._helper_functions import (
        resolve_dataset_name_and_id,
        resolve_workspace_name_and_id,
    )

    workspace_name, workspace_id = resolve_workspace_name_and_id(workspace)
    workspace_id = str(workspace_id)
    connected = dataset is not None
    if connected:
        dataset_name, dataset_id = resolve_dataset_name_and_id(dataset, workspace_id)
        dataset_id = str(dataset_id)
    else:
        dataset_name, dataset_id = "", ""
    ids = {
        "workspace_id": workspace_id,
        "workspace_name": workspace_name,
        "dataset_id": dataset_id,
        "dataset_name": dataset_name,
    }

    def list_workspaces() -> list[dict[str, str]]:
        return _list_picker_workspaces(workspace_id, workspace_name)

    def list_datasets(target_workspace_id: str) -> list[dict[str, str]]:
        return _list_picker_datasets(target_workspace_id)

    # Seeded before the widget is constructed: a trait assigned straight after
    # display() races the comm handshake and never reaches the browser.
    initial_workspaces = (
        [{"id": workspace_id, "name": workspace_name}]
        if connected
        else list_workspaces()
    )
    initial_datasets = {} if connected else {workspace_id: list_datasets(workspace_id)}

    _RefreshManagerWidget = type(
        "_RefreshManagerWidget",
        (anywidget.AnyWidget,),
        {
            "_esm": _WIDGET_JS,
            "_css": _WIDGET_CSS,
            **_refresh_manager_traits(traitlets),
        },
    )

    widget = _RefreshManagerWidget(
        dataset_name=dataset_name,
        workspace_name=workspace_name,
        workspace_id=workspace_id,
        connected=connected,
        workspaces=initial_workspaces,
        workspaces_loaded=not connected,
        datasets=initial_datasets,
        dark_mode=bool(dark_mode),
    )

    handle, _ = _refresh_manager_controller(widget, ids)

    def on_run(_change: dict[str, Any]) -> None:
        handle(dict(widget.pending_action or {}))

    widget.observe(on_run, names=["run"])
    display_widget(widget)
