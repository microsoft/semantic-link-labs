# flake8: noqa: E501
"""Interactive Purview to Fabric migration tool (anywidget)."""

from sempy_labs.migration._purview_to_fabric import _timings as timings
from sempy_labs.migration._purview_to_fabric._timings import timed as _timed
import contextlib
import json
import re
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple
from uuid import UUID

from sempy._utils._log import log
from sempy_labs._authentication import token_provider as _service_principal_context
from sempy_labs._ui_components import (
    DARK_THEME_VARS as _UI_DARK_VARS,
    ICONS as _UI_ICONS,
    KIT_JS as _UI_KIT_JS,
    design_tokens_css as _ui_design_tokens_css,
    kit_css as _ui_kit_css,
    LIGHT_THEME_VARS as _UI_LIGHT_VARS,
    SEARCH_SELECT_CSS as _UI_SEARCH_SELECT_CSS,
    SEARCH_SELECT_JS as _UI_SEARCH_SELECT_JS,
    fullscreen_css as _ui_fullscreen_css,
    fullscreen_setup_js as _ui_fullscreen_setup_js,
    render_attribution_html as _ui_render_attribution_html,
    run_widget_task as _run_widget_task,
    scoped_attribution_css as _ui_scoped_attribution_css,
    scoped_button_press_css as _ui_scoped_button_press_css,
    scoped_header_css as _ui_scoped_header_css,
)
from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric import _destinations as destinations
from sempy_labs.migration._purview_to_fabric import _history_query as history_query
from sempy_labs.migration._purview_to_fabric import _glance as glance
from sempy_labs.migration._purview_to_fabric import _queues as queues
from sempy_labs.migration._purview_to_fabric._policy_ui import PolicyMixin
from sempy_labs.migration._purview_to_fabric._conn_ui import ConnectionsMixin
from sempy_labs.migration._purview_to_fabric._engine import MigrationBlockedError
from sempy_labs.migration._purview_to_fabric._dest_ui import DestinationsMixin
from sempy_labs.migration._purview_to_fabric._explore import ExploreMixin
from sempy_labs.migration._purview_to_fabric._auth import (
    device_code_token_provider,
    notebook_identity_known_to_fail,
    purview_sign_in_needed_provider,
)
from sempy_labs.migration._purview_to_fabric._coverage import outcome_for
from sempy_labs.migration._purview_to_fabric._delegation import (
    CONTINUITY_STATUSES,
    TENANT_SCOPE,
    VISIBILITY_NOTICE,
    assignee_key,
    assignment_matches,
    assignment_of,
    friendly_upn,
    op_scope,
    principal_label,
    readiness_markdown as render_readiness,
    wave_summaries,
)
from sempy_labs.migration._purview_to_fabric._outcomes import (
    OUTCOMES as _OUTCOMES,
    SUB_NOTES as _OUTCOME_NOTES,
)
from sempy_labs.migration._purview_to_fabric._planning import (
    open_decisions,
    ready_to_approve,
)
from sempy_labs.migration._purview_to_fabric._redaction import (
    plain_detail,
    safe_detail,
)
from sempy_labs.migration._purview_to_fabric._report import (
    export_diagnostics,
    render_markdown,
)

# Operations written per kernel call; between calls the UI can pause or cancel (FR-18).
EXECUTION_BATCH = 10
# Above this many operations, the Worklist is built when Decide opens rather than with
# every plan shown on Run.
DEFER_WORKLIST_OPS = 1000
# Outcomes counted for "This run" (summed over the run's batches).
RUN_OUTCOMES = ("applied", "pending", "blocked", "uncertain", "failed")
# Of those, the outcomes that need someone's attention. Checks of earlier work
# ("verified", "drifted", "unverifiable") are not this run's outcomes.
RUN_ATTENTION = ("pending", "uncertain", "failed")
# Long lists reach the browser one page at a time, each in its own synced value.
VIEWS = (
    "groups",
    "items",
    "matches",
    "ready",
    "outcomes",
    "tasks",
    "manual",
    "history",
    "assets",
    "undo",
    "suggestions",
    "activity",
)  # Minimum seconds between progress messages of one phase sent to the browser.
PROGRESS_INTERVAL = 0.5

# At a glance: what becomes what, and where (Decide, picker, objects, drawer).
_GLANCE_CSS = """
.slls-p2f .gl-dot { width:8px; height:8px; border-radius:50%; display:inline-block; flex:none; background:var(--ui-text-tertiary); }
.slls-p2f .gl-dot.t-high { background:var(--ui-c-ready-bar); } .slls-p2f .gl-dot.t-medium { background:var(--ui-c-needs-bar); }
.slls-p2f .gl-dot.t-low { background:var(--ui-c-blocked-bar); } .slls-p2f .gl-dot.t-guided { background:var(--ui-c-guided-bar); }
.slls-p2f .gl-pill { display:inline-flex; align-items:center; gap:4px; font-size:11.5px; font-weight:600; padding:2px 8px; border-radius:999px; white-space:nowrap; background:var(--ui-bg-secondary); color:var(--ui-text-secondary); }
.slls-p2f .gl-pill.t-high { color:var(--ui-c-ready-fg); background:var(--ui-c-ready-bg); } .slls-p2f .gl-pill.t-medium { color:var(--ui-c-needs-fg); background:var(--ui-c-needs-bg); }
.slls-p2f .gl-pill.t-low { color:var(--ui-c-blocked-fg); background:var(--ui-c-blocked-bg); } .slls-p2f .gl-pill.t-guided { color:var(--ui-c-guided-fg); background:var(--ui-c-guided-bg); }
.slls-p2f .gl-pill.o-go { color:var(--ui-c-execute-fg); background:var(--ui-c-execute-bg); } .slls-p2f .gl-pill.o-later { color:var(--ui-c-preserve-fg); background:var(--ui-c-preserve-bg); }
.slls-p2f .gl-pill.o-kept { color:var(--ui-text-secondary); background:var(--ui-bg-secondary); }
.slls-p2f .gl-hero .slls-p2f-hero-text { display:flex; flex-direction:column; gap:8px; }
.slls-p2f .gl-hero-top { display:flex; align-items:center; gap:12px; flex-wrap:wrap; }
.slls-p2f .gl-tiers { display:inline-flex; gap:6px; flex-wrap:wrap; }
.slls-p2f .gl-tier { display:inline-flex; align-items:center; gap:6px; font-size:12px; padding:3px 10px; border-radius:999px; border:1px solid var(--ui-border); background:var(--ui-bg); color:var(--ui-text); }
.slls-p2f .gl-hero-prog { display:flex; align-items:center; gap:12px; } .slls-p2f .gl-hero-prog .slls-p2f-track { flex:1; margin:0; }
.slls-p2f .gl-wl { grid-template-columns:300px minmax(0,1fr); }
.slls-p2f .gl-wl.with-side { grid-template-columns:300px minmax(0,1fr) 380px; }
.slls-p2f .gl-rail { padding:6px; }
.slls-p2f .gl-rhead { display:flex; align-items:center; gap:6px; font-weight:650; color:var(--ui-text-secondary); }
.slls-p2f .gl-rhead .note { text-transform:none; letter-spacing:0; font-weight:400; }
.slls-p2f .slls-p2f-wl-row.gl-rrow { display:grid; grid-template-columns:minmax(0,1fr) auto; gap:2px 8px; padding:7px 8px; border-radius:8px; border:1px solid transparent; align-items:center; }
.slls-p2f .gl-rrow .t { font-weight:600; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f .gl-rrow .n { font-size:12px; color:var(--ui-text-secondary); font-variant-numeric:tabular-nums; }
.slls-p2f .gl-rrow .m { grid-column:1 / -1; min-width:0; }
.slls-p2f .gl-rrow[aria-current="true"] { background:var(--ui-accent-soft); border-color:var(--ui-accent); }
.slls-p2f .gl-rrow.done .t { color:var(--ui-text-secondary); text-decoration:line-through; }
.slls-p2f .gl-biggest { display:flex; align-items:flex-start; gap:6px; width:100%; text-align:left; font:inherit; font-size:12px; color:var(--ui-text); background:var(--ui-bg-secondary); border:1px dashed var(--ui-border-strong); border-radius:8px; padding:7px 9px; margin:2px 0 6px; cursor:pointer; }
.slls-p2f .gl-biggest svg { width:14px; height:14px; color:var(--ui-accent); flex:none; margin-top:1px; }
.slls-p2f .gl-biggest:hover { background:var(--ui-bg-hover); }
.slls-p2f .gl-card { padding:18px 20px; }
.slls-p2f .gl-card h2 { margin:6px 0 14px; font-size:19px; letter-spacing:-.01em; }
.slls-p2f .gl-eyebrow { display:flex; align-items:center; gap:8px; }
.slls-p2f .gl-where { margin-top:10px; } .slls-p2f .gl-where .ui-crumb { margin-top:0; }
.slls-p2f .gl-where-k { font-size:11px; color:var(--ui-text); margin-bottom:4px; display:inline-block; }
.slls-p2f .gl-items { margin-top:12px; border:1px solid var(--ui-border); border-radius:10px; overflow:hidden; }
.slls-p2f .gl-irow { display:grid; grid-template-columns:minmax(0,1fr) 22px minmax(0,1.2fr) auto; align-items:center; gap:8px; width:100%; padding:7px 12px; border:0; border-top:1px solid var(--ui-border); background:var(--ui-bg); color:inherit; font:inherit; font-size:12.5px; text-align:left; cursor:pointer; }
.slls-p2f .gl-irow:first-child { border-top:0; } .slls-p2f .gl-irow:hover { background:var(--ui-bg-hover); }
.slls-p2f .gl-irow .x { display:flex; align-items:center; gap:6px; min-width:0; } .slls-p2f .gl-irow .x span { overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f .gl-irow svg, .slls-p2f .gl-objline svg { width:14px; height:14px; flex:none; color:var(--ui-text-secondary); }
.slls-p2f .gl-irow .arr { color:var(--ui-text-tertiary); display:grid; place-items:center; }
.slls-p2f .gl-irow .cur { display:flex; gap:4px; justify-content:flex-end; }
.slls-p2f .gl-cur { display:inline-grid; place-items:center; width:22px; height:20px; border-radius:5px; border:1px solid var(--ui-border); color:var(--ui-text-secondary); }
.slls-p2f .gl-cur svg { width:12px; height:12px; }
.slls-p2f .gl-cur.go, .slls-p2f .gl-chip.go { border-color:var(--ui-c-execute-bar); color:var(--ui-c-execute-fg); }
.slls-p2f .gl-cur.later, .slls-p2f .gl-chip.later { border-color:var(--ui-c-preserve-bar); color:var(--ui-c-preserve-fg); border-style:dashed; }
.slls-p2f .gl-more { padding:7px 12px; border-top:1px solid var(--ui-border); font-size:12.5px; color:var(--ui-text-secondary); background:var(--ui-bg-secondary); }
.slls-p2f .gl-concepts + .gl-more { border:0; background:none; padding:6px 0 0; }
.slls-p2f .gl-travel { display:flex; align-items:center; gap:8px; margin-top:12px; flex-wrap:wrap; }
.slls-p2f .gl-travel .grp { display:inline-flex; align-items:center; gap:4px; flex-wrap:wrap; padding-right:10px; border-right:1px solid var(--ui-border); }
.slls-p2f .gl-travel .grp:last-child { border-right:0; }
.slls-p2f .gl-travel .lbl { font-size:12px; color:var(--ui-text-secondary); display:inline-flex; align-items:center; gap:4px; margin-right:2px; }
.slls-p2f .gl-travel .lbl svg { width:13px; height:13px; }
.slls-p2f .gl-chip { display:inline-flex; align-items:center; gap:4px; font-size:11.5px; padding:2px 7px; border-radius:6px; border:1px solid var(--ui-border); background:var(--ui-bg); color:var(--ui-text-secondary); white-space:nowrap; max-width:260px; overflow:hidden; text-overflow:ellipsis; }
.slls-p2f .gl-chip svg { width:12px; height:12px; flex:none; }
.slls-p2f .gl-chips { display:flex; gap:4px; flex-wrap:wrap; }
.slls-p2f .gl-tag { font-size:11.5px; padding:1px 7px; border-radius:6px; background:var(--ui-bg-secondary); color:var(--ui-text-secondary); white-space:nowrap; }
.slls-p2f .gl-def { color:var(--ui-text); margin-bottom:4px; }
.slls-p2f details.gl-why { margin-top:14px; border-top:1px solid var(--ui-border); padding-top:10px; }
.slls-p2f details.gl-why summary { cursor:pointer; color:var(--ui-text-secondary); font-size:12.5px; }
.slls-p2f details.gl-why p { margin:8px 0 0; color:var(--ui-text-secondary); line-height:1.5; }
.slls-p2f .gl-note { display:flex; gap:8px; align-items:flex-start; margin-top:12px; padding:10px 12px; border-radius:8px; background:var(--ui-bg-secondary); color:var(--ui-text-secondary); font-size:12.5px; line-height:1.45; }
.slls-p2f .gl-tpl { display:grid; grid-template-columns:repeat(auto-fill, minmax(230px, 1fr)); gap:8px 14px; margin-top:12px; } .slls-p2f .gl-tpl-f { display:flex; flex-direction:column; gap:3px; font-size:12px; } .slls-p2f .gl-tpl-f .k { color:var(--ui-text-secondary); }
.slls-p2f .gl-tpl-def, .slls-p2f .gl-tpl-ed { font-size:10.5px; padding:0 6px; border-radius:999px; background:var(--ui-bg-secondary); color:var(--ui-text-tertiary); margin-left:4px; } .slls-p2f .gl-tpl-ed { color:var(--ui-accent); background:var(--ui-accent-soft); }
.slls-p2f .gl-tpl-tree { margin-top:12px; border:1px solid var(--ui-border); border-radius:8px; padding:8px 10px; } .slls-p2f .gl-tpl-dom { padding:6px 0; border-top:1px solid var(--ui-border); font-size:12.5px; } .slls-p2f .gl-tpl-dom:first-of-type { border-top:none; }
.slls-p2f .gl-tpl-ws { display:flex; flex-wrap:wrap; align-items:center; gap:4px; margin:4px 0 0 22px; font-size:12px; } .slls-p2f .gl-tpl-ws svg, .slls-p2f .gl-tpl-lh svg { width:13px; height:13px; } .slls-p2f .gl-tpl-ws.gov { color:var(--ui-text-secondary); } .slls-p2f .gl-tpl-lh { display:inline-flex; align-items:center; gap:3px; }
.slls-p2f .gl-tpl-left { margin-top:8px; font-size:12px; }
.slls-p2f .slls-p2f-spin { display:inline-block; width:12px; height:12px; margin-right:6px; vertical-align:-2px; border:2px solid currentColor; border-right-color:transparent; border-radius:50%; animation:p2f-spin .8s linear infinite; flex:none; }
@keyframes p2f-spin { to { transform:rotate(360deg); } }
@media (prefers-reduced-motion: reduce) { .slls-p2f .slls-p2f-spin { animation:none; border-right-color:currentColor; opacity:.6; } }
.slls-p2f button[data-working] { cursor:progress; }
.slls-p2f .p2f-sr, .slls-p2f .slls-p2f-sr-working { position:absolute; width:1px; height:1px; overflow:hidden; clip:rect(0 0 0 0); white-space:nowrap; }
.slls-p2f .slls-p2f-run-result { margin:10px 0 4px; font-size:13px; } .slls-p2f .slls-p2f-run-result.warn strong { color:var(--ui-warning, #b45309); }
.slls-p2f .gl-connect-cta { border-color:var(--ui-accent); margin-bottom:12px; }
.slls-p2f tr.gl-undone td { color:var(--ui-text-secondary); } .slls-p2f tr.gl-undone td strong { text-decoration:line-through; }
.slls-p2f .gl-tpl-card { margin-bottom:12px; padding:10px 14px; } .slls-p2f .gl-tpl-bar { display:flex; align-items:center; gap:12px; } .slls-p2f .gl-tpl-bar .k { display:inline-flex; align-items:center; gap:6px; white-space:nowrap; } .slls-p2f .gl-tpl-bar .k svg { width:15px; height:15px; } .slls-p2f .gl-tpl-bar .s { flex:1; font-size:12px; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f .gl-signals { display:flex; flex-wrap:wrap; gap:6px; align-items:center; margin-top:10px; font-size:12px; } .slls-p2f .gl-signals .k { color:var(--ui-text-secondary); margin-right:2px; }
.slls-p2f .gl-sig { display:inline-flex; align-items:center; gap:4px; padding:2px 8px; border-radius:999px; background:var(--ui-bg-secondary); color:var(--ui-text-secondary); } .slls-p2f .gl-sig svg { width:11px; height:11px; }
.slls-p2f .gl-note svg { width:15px; height:15px; color:var(--ui-accent); flex:none; margin-top:1px; } .slls-p2f .gl-note b { color:var(--ui-text); }
.slls-p2f .gl-concepts { margin-top:12px; display:grid; grid-template-columns:repeat(auto-fill, minmax(200px, 1fr)); gap:8px; }
.slls-p2f .gl-concept { border:1px solid var(--ui-border); border-radius:8px; padding:8px 10px; background:var(--ui-bg); min-width:0; }
.slls-p2f .gl-concept b { display:flex; align-items:center; gap:6px; min-width:0; } .slls-p2f .gl-concept b span { overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f .gl-concept b svg { width:14px; height:14px; color:var(--ui-text-secondary); flex:none; }
.slls-p2f .gl-concept .def { font-size:12px; color:var(--ui-text-secondary); margin-top:3px; line-height:1.4; display:-webkit-box; -webkit-line-clamp:2; -webkit-box-orient:vertical; overflow:hidden; }
.slls-p2f .gl-concept .cfg { display:flex; gap:4px; flex-wrap:wrap; margin-top:6px; } .slls-p2f .gl-concept .cfg span { font-size:11px; padding:0 6px; border-radius:5px; background:var(--ui-bg-secondary); color:var(--ui-text-secondary); }
.slls-p2f .gl-glossary { margin-top:12px; } .slls-p2f .gl-glossary .gl-concepts { margin-top:6px; }
.slls-p2f .gl-glossary-h { display:flex; align-items:center; gap:6px; } .slls-p2f .gl-glossary-h svg { width:15px; height:15px; color:var(--ui-text-secondary); }
.slls-p2f .gl-glossary .gl-more { border:0; background:none; padding:4px 0 0; }
.slls-p2f .gl-doneband { display:flex; align-items:center; gap:10px; margin-top:14px; padding:10px 12px; border-radius:8px; background:var(--ui-c-preserve-bg); color:var(--ui-c-preserve-fg); font-weight:600; }
.slls-p2f .gl-doneband svg { width:16px; height:16px; } .slls-p2f .gl-doneband .sp { flex:1; }
.slls-p2f .slls-p2f-btn.gl-ghost { border-color:transparent; background:transparent; color:var(--ui-text-secondary); }
.slls-p2f .slls-p2f-btn.gl-ghost:hover { background:var(--ui-bg-hover); }
.slls-p2f .slls-p2f-btn svg { width:15px; height:15px; }
.slls-p2f .gl-needs { margin-top:14px; font-weight:600; } .slls-p2f .gl-needs-k { color:var(--ui-text-secondary); font-weight:500; }
.slls-p2f .gl-placeline { display:flex; align-items:center; gap:8px; margin-top:8px; font-size:12.5px; color:var(--ui-text-secondary); }
.slls-p2f .gl-dom { margin-bottom:14px; }
.slls-p2f .gl-domh { display:flex; align-items:center; gap:10px; padding:8px 4px; } .slls-p2f .gl-domh b { font-size:15px; }
.slls-p2f .gl-wrow { display:grid; grid-template-columns:minmax(0,1.05fr) 26px minmax(0,1.5fr) 130px auto; align-items:center; gap:10px; padding:9px 12px; border:1px solid var(--ui-border); border-radius:10px; background:var(--ui-bg); margin-bottom:6px; }
.slls-p2f .gl-wrow.sel { border-color:var(--ui-accent); }
.slls-p2f .gl-wrow .x { display:flex; align-items:center; gap:8px; min-width:0; } .slls-p2f .gl-wrow .tx { min-width:0; }
.slls-p2f .gl-wrow .nm { font-weight:600; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f .gl-wrow .ui-crumb { margin-top:4px; } .slls-p2f .gl-wrow .acts { display:flex; gap:6px; align-items:center; justify-content:flex-end; flex-wrap:wrap; }
.slls-p2f .gl-arr { color:var(--ui-text-tertiary); display:inline-grid; place-items:center; } .slls-p2f .gl-arr svg { width:16px; height:16px; }
.slls-p2f .gl-caret-pad { width:24px; flex:none; }
.slls-p2f .gl-accts { margin:-2px 0 8px 36px; border-left:2px solid var(--ui-border); padding-left:10px; }
.slls-p2f .gl-acct { display:grid; grid-template-columns:minmax(0,1fr) minmax(0,1.4fr) auto; gap:10px; align-items:center; padding:6px 0; font-size:12.5px; }
.slls-p2f .gl-acct .x { display:flex; align-items:center; gap:6px; }
.slls-p2f .gl-scrim { position:fixed; inset:0; background:rgba(10,14,20,.45); z-index:60; display:grid; place-items:center; padding:16px; }
.slls-p2f .gl-pk { width:min(1080px, 100%); height:min(720px, calc(100vh - 32px)); background:var(--ui-bg); color:var(--ui-text); border-radius:14px; box-shadow:var(--ui-elev-3); display:flex; flex-direction:column; overflow:hidden; border:1px solid var(--ui-border); }
.slls-p2f .gl-pkh { padding:16px 20px 12px; border-bottom:1px solid var(--ui-border); }
.slls-p2f .gl-pkh-row { display:flex; align-items:center; gap:12px; } .slls-p2f .gl-pkh h2 { margin:0; font-size:18px; flex:1; }
.slls-p2f .gl-pkh .hl { color:var(--ui-accent); }
.slls-p2f .gl-x { width:32px; height:32px; border-radius:50%; border:1px solid var(--ui-border); background:var(--ui-bg); color:var(--ui-text); display:grid; place-items:center; cursor:pointer; }
.slls-p2f .gl-x svg { width:16px; height:16px; }
.slls-p2f .gl-now { margin-top:8px; display:flex; align-items:center; gap:8px; font-size:12.5px; color:var(--ui-text-secondary); flex-wrap:wrap; }
.slls-p2f .gl-pkb { flex:1; min-height:0; display:flex; flex-direction:column; padding:14px 20px 0; gap:12px; }
.slls-p2f .gl-rec { display:flex; align-items:center; gap:14px; padding:12px 14px; border-radius:10px; border:1.5px solid var(--ui-accent); background:var(--ui-accent-soft); }
.slls-p2f .gl-rec .tx { flex:1; min-width:0; } .slls-p2f .gl-rec-h { display:flex; align-items:center; gap:10px; flex-wrap:wrap; }
.slls-p2f .gl-rec .tx > .slls-p2f-muted { margin-top:4px; font-size:12px; }
.slls-p2f .gl-pktools { display:flex; align-items:center; gap:12px; } .slls-p2f .gl-pktools .slls-p2f-search { flex:1; }
.slls-p2f .gl-kbd { font-size:11px; color:var(--ui-text-secondary); white-space:nowrap; }
.slls-p2f .gl-kbd b { font-weight:500; border:1px solid var(--ui-border-strong); border-bottom-width:2px; border-radius:4px; padding:0 4px; margin:0 1px; }
.slls-p2f .gl-cols { flex:1; min-height:0; display:grid; grid-template-columns:1fr 1.2fr 1.3fr; border:1px solid var(--ui-border); border-radius:10px; overflow:hidden; }
.slls-p2f .gl-cols.two { grid-template-columns:1fr 1.4fr; } .slls-p2f .gl-cols.flat.three { grid-template-columns:1.2fr 1.3fr; } .slls-p2f .gl-cols.flat.two { grid-template-columns:1fr; }
.slls-p2f .gl-col { display:flex; flex-direction:column; min-height:0; min-width:0; border-left:1px solid var(--ui-border); }
.slls-p2f .gl-col:first-child { border-left:0; }
.slls-p2f .gl-colh { display:flex; align-items:center; gap:6px; padding:9px 12px; font-size:11px; text-transform:uppercase; letter-spacing:.05em; font-weight:650; color:var(--ui-text-secondary); border-bottom:1px solid var(--ui-border); background:var(--ui-bg-secondary); }
.slls-p2f .gl-colh svg { width:14px; height:14px; } .slls-p2f .gl-colh .n { margin-left:auto; }
.slls-p2f .gl-colb { overflow:auto; padding:6px; flex:1; }
.slls-p2f .gl-opt { width:100%; display:flex; align-items:center; gap:10px; padding:7px 9px; border-radius:8px; border:1px solid transparent; background:none; color:inherit; font:inherit; text-align:left; cursor:pointer; }
.slls-p2f .gl-opt:hover { background:var(--ui-bg-hover); }
.slls-p2f .gl-opt.on { background:var(--ui-accent-soft); border-color:var(--ui-accent); }
.slls-p2f .gl-opt.dis { opacity:.55; cursor:not-allowed; }
.slls-p2f .gl-opt .tx { flex:1; min-width:0; display:flex; flex-direction:column; }
.slls-p2f .gl-opt .nm { font-weight:600; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f .gl-opt .sb { font-size:11.5px; color:var(--ui-text-secondary); overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f .gl-ava { display:inline-grid; place-items:center; width:26px; height:26px; border-radius:50%; background:var(--ui-accent-soft); color:var(--ui-text); font-size:11px; font-weight:650; flex:none; }
.slls-p2f .gl-ava.sm { width:18px; height:18px; font-size:9.5px; margin-left:6px; vertical-align:middle; }
.slls-p2f .gl-askband { display:flex; gap:10px; align-items:flex-start; padding:10px 12px; margin:4px 0 12px; border-radius:8px; background:var(--ui-bg-secondary); border:1px solid var(--ui-border); }
.slls-p2f .gl-askband.done { background:var(--ui-bg-secondary); border-color:var(--ui-accent); }
.slls-p2f .gl-askband.mine .slls-p2f-muted { color:var(--ui-text); }
.slls-p2f .gl-askband.mine { background:var(--ui-accent-soft); border-color:var(--ui-accent); }
.slls-p2f .gl-askband .tx { flex:1; min-width:0; } .slls-p2f .gl-asknote { margin:6px 0 0; padding:4px 10px; border-left:3px solid var(--ui-border-strong); color:var(--ui-text); font-style:italic; }
.slls-p2f .gl-runblock { display:flex; gap:12px; align-items:center; padding:10px 12px; border:1px solid var(--ui-border); border-radius:8px; margin-top:8px; }
.slls-p2f .gl-runblock > .tx { flex:1; min-width:0; } .slls-p2f .gl-runblock .gl-askband { margin:0; flex:1; }
.slls-p2f .gl-askmodal { width:min(560px, 92vw); margin:12vh auto 0; background:var(--ui-bg-solid, var(--ui-bg)); border-radius:12px; box-shadow:var(--ui-shadow-lg); }
.slls-p2f .gl-askmodal .gl-askform { margin:0; }
.slls-p2f .gl-askform { margin-top:12px; padding:12px; border:1px solid var(--ui-border); border-radius:8px; background:var(--ui-bg); display:grid; gap:10px; }
.slls-p2f .gl-askform-h { display:flex; gap:8px; align-items:center; } .slls-p2f .gl-askform-h svg { width:16px; height:16px; }
.slls-p2f .gl-field { display:grid; gap:4px; font-size:12px; color:var(--ui-text-secondary); } .slls-p2f .gl-field textarea { resize:vertical; font:inherit; }
.slls-p2f .gl-askchoice { font-size:13px; }
.slls-p2f .gl-answered { margin-bottom:8px; } .slls-p2f .gl-ansrow { display:flex; gap:6px; align-items:center; padding:4px 10px; font-size:12px; } .slls-p2f .gl-ansrow .gl-ava.sm { margin-left:0; }
.slls-p2f .gl-homeask { display:flex; gap:10px; align-items:center; padding:6px 0; } .slls-p2f .gl-homeask > svg { width:16px; height:16px; } .slls-p2f .gl-homeask .gl-ava.sm { margin-left:0; }
.slls-p2f .gl-subnote { font-size:11px; color:var(--ui-text-secondary); padding:4px 10px; }
.slls-p2f .gl-opt.on .sb, .slls-p2f .gl-rrow[aria-current="true"] .n, .slls-p2f .gl-rrow[aria-current="true"] .ui-mini { color:var(--ui-text); }
.slls-p2f .gl-opt .chev { color:var(--ui-text-tertiary); display:grid; } .slls-p2f .gl-opt .chev svg { width:14px; height:14px; }
.slls-p2f .gl-badge { font-size:11px; padding:1px 6px; border-radius:999px; background:var(--ui-accent); color:var(--ui-on-accent); font-weight:600; white-space:nowrap; }
.slls-p2f .gl-acc { font-size:11px; padding:1px 6px; border-radius:999px; background:var(--ui-c-ready-bg); color:var(--ui-c-ready-fg); font-weight:600; white-space:nowrap; }
.slls-p2f .gl-acc.ro { background:var(--ui-bg-secondary); color:var(--ui-text-secondary); }
.slls-p2f .gl-newopt { width:100%; display:flex; align-items:center; gap:8px; padding:8px 10px; border-radius:8px; border:1px dashed var(--ui-border-strong); background:none; color:var(--ui-accent); font:inherit; font-weight:550; margin-top:6px; cursor:pointer; text-align:left; }
.slls-p2f .gl-newopt svg, .slls-p2f .gl-newform .h svg { width:14px; height:14px; }
.slls-p2f .gl-newform { border:1px dashed var(--ui-accent); border-radius:8px; padding:10px; margin-top:6px; background:var(--ui-accent-soft); display:flex; flex-direction:column; gap:6px; }
.slls-p2f .gl-newform .h { display:flex; align-items:center; gap:6px; font-weight:600; color:var(--ui-accent); }
.slls-p2f .gl-colpager { display:flex; align-items:center; gap:6px; justify-content:space-between; padding:6px 2px; font-size:12px; }
.slls-p2f .gl-pad { padding:10px; }
.slls-p2f .gl-pkf { display:flex; align-items:center; gap:12px; padding:12px 20px; border-top:1px solid var(--ui-border); background:var(--ui-bg-secondary); margin-top:14px; }
.slls-p2f .gl-pkf .k { font-weight:650; white-space:nowrap; } .slls-p2f .gl-pkf .sp { flex:1; }
.slls-p2f .gl-modebar { margin-bottom:12px; }
.slls-p2f .gl-seg { display:inline-flex; border:1px solid var(--ui-border); border-radius:8px; overflow:hidden; flex:none; }
.slls-p2f .gl-seg button { border:0; background:var(--ui-bg); padding:6px 12px; color:var(--ui-text-secondary); font:inherit; cursor:pointer; border-left:1px solid var(--ui-border); }
.slls-p2f .gl-seg button:first-child { border-left:0; }
.slls-p2f .gl-seg button.on { background:var(--ui-accent-soft); color:var(--ui-accent); font-weight:600; }
.slls-p2f .gl-objtools { flex-wrap:wrap; } .slls-p2f .gl-objtools .sp { flex:1; }
.slls-p2f .gl-cell { display:flex; align-items:center; gap:8px; min-width:0; } .slls-p2f .gl-cell .nm { font-weight:600; }
.slls-p2f .gl-cell .ui-crumb { margin-top:3px; }
.slls-p2f .gl-objwrap { display:grid; grid-template-columns:minmax(0,1fr); gap:16px; align-items:start; }
.slls-p2f .gl-objwrap.with-detail { grid-template-columns:minmax(0,1fr) 420px; }
.slls-p2f .gl-dh { display:flex; align-items:center; gap:10px; } .slls-p2f .gl-dh .tx { flex:1; min-width:0; }
.slls-p2f .gl-dh .nm { font-size:17px; font-weight:650; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f .slls-p2f-detail .ui-map { grid-template-columns:1fr; } .slls-p2f .slls-p2f-detail .ui-map-arrow { height:28px; transform:rotate(90deg); }
.slls-p2f .gl-kv { display:grid; grid-template-columns:auto minmax(0,1fr) auto; border:1px solid var(--ui-border); border-radius:10px; overflow:hidden; font-size:12.5px; }
.slls-p2f .gl-kv > div { padding:7px 10px; border-top:1px solid var(--ui-border); display:flex; align-items:center; gap:6px; min-width:0; }
.slls-p2f .gl-kv > div:nth-child(-n+3) { border-top:0; }
.slls-p2f .gl-kv .k { color:var(--ui-text-secondary); white-space:nowrap; } .slls-p2f .gl-kv .k svg { width:14px; height:14px; }
.slls-p2f .gl-kv .v { word-break:break-word; } .slls-p2f .gl-kv .o { justify-content:flex-end; }
.slls-p2f .gl-sech { margin:16px 0 6px; font-size:12px; text-transform:uppercase; letter-spacing:.05em; color:var(--ui-text-secondary); }
.slls-p2f .gl-opline { display:flex; align-items:center; gap:8px; padding:8px 10px; border:1px solid var(--ui-border); border-radius:8px; }
.slls-p2f .gl-capstrip { display:flex; flex-wrap:wrap; gap:6px; margin-bottom:8px; }
.slls-p2f .gl-cap { display:inline-flex; align-items:center; gap:6px; font-size:12px; padding:3px 8px; border:1px solid var(--ui-border); border-radius:8px; background:var(--ui-bg); }
.slls-p2f .gl-keptrow { display:flex; align-items:center; gap:10px; padding:8px 0; border-top:1px solid var(--ui-border); }
.slls-p2f .gl-keptrow .tx { flex:1; min-width:0; }
.slls-p2f .gl-objline { display:inline-flex; align-items:center; gap:6px; min-width:0; max-width:100%; }
.slls-p2f .gl-objline .nm { font-weight:600; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; max-width:260px; }
@media (max-width:1100px) { .slls-p2f .gl-wl, .slls-p2f .gl-wl.with-side { grid-template-columns:1fr; } .slls-p2f .gl-wrow { grid-template-columns:1fr; } .slls-p2f .gl-wrow .gl-arr { display:none; } .slls-p2f .gl-objwrap.with-detail { grid-template-columns:1fr; } }
"""

_V2_CSS = r"""
/* ---- v2 shell: header, journey rail, canvas (prototype .agent_cache/ux-v2) ---- */
.slls-p2f { max-width:1440px; min-height:640px; font-size:14px; line-height:1.45; container:p2f / inline-size; }
.slls-p2f .slls-p2f-header { padding:14px 24px; background:var(--ui-bg); gap:10px; }
.slls-p2f .slls-p2f-title { font-size:20px; letter-spacing:-.01em; }
.slls-p2f .slls-p2f-subtitle { font-size:13px; }
.slls-p2f .p2f-layout { --p2f-rail-w:208px; display:grid; grid-template-columns:var(--p2f-rail-w) minmax(0,1fr); min-height:600px;
  background:linear-gradient(to right, var(--ui-bg-tertiary) var(--p2f-rail-w), var(--ui-border) var(--p2f-rail-w) calc(var(--p2f-rail-w) + 1px), transparent calc(var(--p2f-rail-w) + 1px)); }
.slls-p2f .p2f-rail { position:sticky; top:0; align-self:start; display:flex; flex-direction:column; gap:2px; padding:16px 10px; z-index:5; }
.slls-p2f .p2f-step { display:flex; align-items:center; gap:10px; width:100%; min-height:40px; padding:8px 10px; border:0; border-radius:8px; background:none; color:var(--ui-text-secondary); font:inherit; font-size:14px; text-align:left; cursor:pointer; transition:background var(--ui-dur), color var(--ui-dur); }
.slls-p2f .p2f-step:hover:not(:disabled) { background:var(--ui-bg-hover); color:var(--ui-text); }
.slls-p2f .p2f-step.active { background:var(--ui-accent-soft); color:var(--ui-accent); font-weight:650; }
.slls-p2f .p2f-step:disabled { opacity:.45; cursor:not-allowed; }
.slls-p2f .p2f-step-ic { position:relative; width:20px; height:20px; display:grid; place-items:center; flex:none; }
.slls-p2f .p2f-step-ic svg { width:18px; height:18px; }
.slls-p2f .p2f-step-t { flex:1; min-width:0; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f .p2f-step-n { margin-left:auto; min-width:22px; padding:1px 7px; border-radius:10px; font-size:12px; font-weight:600; text-align:center; font-variant-numeric:tabular-nums; background:var(--ui-bg-secondary); color:var(--ui-text-secondary); }
.slls-p2f .p2f-step-n.attention { background:var(--ui-c-needs-bg); color:var(--ui-c-needs-fg); }
.slls-p2f .p2f-step-n.done { background:transparent; color:var(--ui-c-done-fg); }
.slls-p2f .p2f-step-dot { display:none; position:absolute; top:-3px; right:-4px; width:8px; height:8px; border-radius:50%; background:var(--ui-text-tertiary); box-shadow:0 0 0 2px var(--ui-bg-tertiary); }
.slls-p2f .p2f-step-dot.attention { background:var(--ui-c-needs-bar); }
.slls-p2f .p2f-step-dot.done { background:var(--ui-c-done-bar); }
.slls-p2f .p2f-rail-div { height:1px; background:var(--ui-border); margin:10px 8px; }
.slls-p2f .p2f-rail-foot { margin-top:16px; padding:12px 10px 0; border-top:1px solid var(--ui-border); font-size:12px; color:var(--ui-text-secondary); display:flex; gap:8px; align-items:center; min-width:0; }
.slls-p2f .p2f-rail-foot span:last-child { overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f .p2f-live { width:7px; height:7px; border-radius:50%; background:var(--ui-c-done-bar); flex:none; }
.slls-p2f .p2f-canvas { padding:24px 28px 28px; min-width:0; }
.slls-p2f .p2f-canvas > .ui-crumbbar { margin:-8px 0 12px; padding:0; font-size:13px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-canvas > .ui-crumbbar:empty { display:none; }
.slls-p2f .slls-p2f-attribution { padding:20px 0 0; }
/* Connect pane: Overview shows the summary; Connect shows the connection form. */
.slls-p2f [data-pane="connect"][data-view="overview"] [data-connect-box] { display:none; }
.slls-p2f [data-pane="connect"][data-view="connect"] [data-home], .slls-p2f [data-pane="connect"][data-view="connect"] [data-home-cta] { display:none; }
.slls-p2f [data-pane="connect"][data-view="connect"] .slls-p2f-connectbox > summary { display:none; }
/* Page headings: a functional title and at most one plain line. */
.slls-p2f .p2f-head { display:flex; gap:16px; align-items:flex-end; justify-content:space-between; margin:0 0 20px; flex-wrap:wrap; }
.slls-p2f .p2f-head h2 { margin:0; font-size:22px; line-height:1.25; letter-spacing:-.015em; font-weight:650; }
.slls-p2f .p2f-head p { margin:4px 0 0; color:var(--ui-text-secondary); font-size:14px; max-width:76ch; }
.slls-p2f .p2f-head .p2f-head-acts { display:flex; gap:8px; align-items:center; flex-wrap:wrap; }
/* Surfaces and type: calm, spacious, 12px minimum. */
.slls-p2f .slls-p2f-card { background:var(--ui-bg); border:1px solid var(--ui-border); border-radius:12px; padding:20px; box-shadow:none; margin-bottom:20px; }
.slls-p2f .slls-p2f-card-head { margin-bottom:14px; gap:10px; }
.slls-p2f .slls-p2f-card-title { font-size:16px; letter-spacing:-.01em; }
.slls-p2f .slls-p2f-card-head > svg { width:18px; height:18px; color:var(--ui-accent); }
.slls-p2f .slls-p2f-hint { font-size:13px; color:var(--ui-text-secondary); }
.slls-p2f .slls-p2f-muted { color:var(--ui-text-secondary); }
.slls-p2f .slls-p2f-pill { font-size:12px; }
.slls-p2f .slls-p2f-table { font-size:13px; }
.slls-p2f .slls-p2f-table th { font-size:12px; padding:9px 12px; }
.slls-p2f .slls-p2f-table td { padding:9px 12px; vertical-align:middle; }
.slls-p2f .slls-p2f-btn { font-weight:600; font-size:13px; }
.slls-p2f .slls-p2f-stat-sub, .slls-p2f .slls-p2f-badge { font-size:12px; }
.slls-p2f .slls-p2f-wl-stage, .slls-p2f .slls-p2f-railhead, .slls-p2f .slls-p2f-dsec h4 { font-size:12px; }
.slls-p2f .slls-p2f-banner { border-radius:10px; }
/* Outcome chips (one tone and icon per outcome, everywhere). */
.slls-p2f .p2f-ochip { gap:5px; }
.slls-p2f .p2f-ochip::before { display:none; }
.slls-p2f .p2f-ochip svg { width:13px; height:13px; }
/* Segmented views inside a step (Policy, Plan). */
.slls-p2f .p2f-seg { display:inline-flex; gap:2px; padding:3px; border:1px solid var(--ui-border); background:var(--ui-bg-secondary); border-radius:8px; margin:0 0 16px; flex-wrap:wrap; }
.slls-p2f .p2f-seg button { padding:5px 12px; border:0; border-radius:6px; background:transparent; color:var(--ui-text-secondary); font:inherit; font-size:13px; cursor:pointer; white-space:nowrap; }
.slls-p2f .p2f-seg button[aria-selected="true"] { color:var(--ui-text); background:var(--ui-bg); box-shadow:var(--ui-elev-1); font-weight:600; }
.slls-p2f .p2f-seg .n { margin-left:6px; font-size:12px; color:var(--ui-text-secondary); font-variant-numeric:tabular-nums; }
/* Narrow cells: an icon rail below 1100px, a top stepper below 700px (no scrollbar). */
@container p2f (max-width: 1099px) {
  .slls-p2f .p2f-layout { --p2f-rail-w:60px; }
  .slls-p2f .p2f-rail { padding:12px 8px; align-items:center; }
  .slls-p2f .p2f-step { width:44px; height:40px; justify-content:center; padding:0; gap:0; }
  .slls-p2f .p2f-step-t, .slls-p2f .p2f-step-n, .slls-p2f .p2f-rail-foot { display:none; }
  .slls-p2f .p2f-step-dot { display:block; }
  .slls-p2f .p2f-rail-div { width:28px; margin:8px auto; }
  .slls-p2f .p2f-canvas { padding:20px 22px 24px; }
}
@container p2f (max-width: 699px) {
  .slls-p2f .p2f-layout { display:block; background:none; }
  .slls-p2f .p2f-rail { flex-direction:row; flex-wrap:wrap; justify-content:center; gap:2px; padding:8px; border-bottom:1px solid var(--ui-border); background:var(--ui-bg-tertiary); }
  .slls-p2f .p2f-step { width:38px; height:36px; }
  .slls-p2f .p2f-rail-div { width:1px; height:22px; margin:7px 4px; }
  .slls-p2f .p2f-canvas { padding:16px; }
  .slls-p2f .slls-p2f-header { padding:12px 16px; flex-wrap:wrap; }
}
@media (prefers-reduced-motion: reduce) { .slls-p2f *, .slls-p2f *::before, .slls-p2f *::after { transition:none !important; animation:none !important; } }
/* Overview */
.slls-p2f .p2f-ov-grid { display:grid; grid-template-columns:minmax(0,1.25fr) minmax(0,1fr); gap:20px; align-items:start; margin-top:20px; }
.slls-p2f .ui-nba { margin:0; }
.slls-p2f .p2f-card-row { display:flex; align-items:baseline; justify-content:space-between; gap:12px; margin-bottom:12px; }
.slls-p2f .p2f-card-row h3, .slls-p2f .p2f-jhead h3 { margin:0; font-size:16px; font-weight:650; letter-spacing:-.01em; }
.slls-p2f .p2f-jhead { display:flex; align-items:center; gap:16px; padding-bottom:14px; border-bottom:1px solid var(--ui-border); }
.slls-p2f .p2f-jhead p { margin:4px 0 0; font-size:13px; }
.slls-p2f .p2f-jhead .ui-ring text { font-size:15px; font-weight:700; fill:var(--ui-text); }
.slls-p2f .p2f-jlist { list-style:none; margin:0; padding:0; }
.slls-p2f .p2f-jstep { display:grid; grid-template-columns:22px 88px minmax(0,1fr) auto 44px; align-items:center; gap:12px; min-height:48px; padding:6px 0; border-bottom:1px solid var(--ui-border); font-size:14px; }
.slls-p2f .p2f-jstep:last-child { border-bottom:0; }
.slls-p2f .p2f-jstep b { font-weight:600; }
.slls-p2f .p2f-jstep .slls-p2f-link { justify-self:end; font-weight:600; font-size:13px; }
.slls-p2f .p2f-jdetail { color:var(--ui-text-secondary); font-size:13px; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f .p2f-jicon { width:22px; height:22px; border-radius:50%; display:grid; place-items:center; border:1.5px solid var(--ui-border-strong); color:var(--ui-text-secondary); }
.slls-p2f .p2f-jicon svg { width:12px; height:12px; }
.slls-p2f .p2f-jstep[data-state=done] .p2f-jicon { background:var(--ui-c-done-bg); border-color:var(--ui-c-done-bar); color:var(--ui-c-done-fg); }
.slls-p2f .p2f-jstep[data-state=needs] .p2f-jicon { background:var(--ui-c-needs-bg); border-color:var(--ui-c-needs-bar); color:var(--ui-c-needs-fg); }
.slls-p2f .p2f-jstep[data-state=active] .p2f-jicon { background:var(--ui-accent-soft); border-color:var(--ui-accent); color:var(--ui-accent); }
.slls-p2f .p2f-outcomes .ui-stack { width:100%; border-radius:6px; overflow:hidden; display:block; }
.slls-p2f .p2f-olabels { display:grid; align-items:start; grid-template-columns:repeat(auto-fit, minmax(118px, 1fr)); gap:4px 8px; margin-top:12px; }
.slls-p2f .p2f-olabel { display:flex; flex-direction:column; align-items:flex-start; border:0; border-radius:8px; background:none; text-align:left; padding:8px; color:var(--ui-text); min-width:0; cursor:pointer; font:inherit; }
.slls-p2f .p2f-olabel:hover { background:var(--ui-bg-hover); }
.slls-p2f .p2f-olabel strong { display:block; font-size:22px; letter-spacing:-.02em; margin:8px 0 2px; font-weight:650; font-variant-numeric:tabular-nums; }
.slls-p2f .p2f-olabel small { display:block; font-size:12px; color:var(--ui-text-secondary); line-height:1.4; }
.slls-p2f .p2f-olabel small b { color:var(--ui-text); font-weight:600; }
.slls-p2f .p2f-kv, .slls-p2f .p2f-events { list-style:none; margin:0; padding:0; }
.slls-p2f .p2f-kv li, .slls-p2f .p2f-events li { display:flex; justify-content:space-between; gap:12px; padding:8px 0; border-bottom:1px solid var(--ui-border); font-size:13px; }
.slls-p2f .p2f-kv li:last-child, .slls-p2f .p2f-events li:last-child { border-bottom:0; }
.slls-p2f .p2f-kv + .p2f-events { margin-top:8px; border-top:1px solid var(--ui-border); }
.slls-p2f .p2f-quiet { display:flex; gap:8px; align-items:center; color:var(--ui-text-secondary); font-size:13px; }
.slls-p2f .p2f-quiet svg { width:16px; height:16px; color:var(--ui-c-done-fg); }
.slls-p2f .p2f-foot-row { display:flex; gap:10px; align-items:center; flex-wrap:wrap; font-size:13px; margin-top:8px; }
.slls-p2f .p2f-foot-row svg { width:15px; height:15px; flex:none; }
.slls-p2f .p2f-foot-row > span { flex:1 1 300px; min-width:0; }
.slls-p2f .p2f-foot-row[data-testid=home-assessment] > span { flex:0 1 auto; }
.slls-p2f .gl-homeask { padding:8px 0; }
@container p2f (max-width: 1099px) { .slls-p2f .p2f-ov-grid { grid-template-columns:1fr; } }
@container p2f (max-width: 699px) { .slls-p2f .p2f-jstep { grid-template-columns:22px minmax(0,1fr) 44px; } .slls-p2f .p2f-jstep .p2f-jdetail, .slls-p2f .p2f-jstep .ui-chip { display:none; } }
/* Discover */
.slls-p2f .p2f-tiles { display:grid; grid-template-columns:repeat(auto-fit, minmax(170px,1fr)); gap:12px; margin-bottom:20px; }
.slls-p2f .p2f-tile { background:var(--ui-bg); border:1px solid var(--ui-border); border-radius:12px; padding:14px 16px; display:flex; flex-direction:column; gap:2px; min-width:0; }
.slls-p2f .p2f-tile span { font-size:12px; color:var(--ui-text-secondary); font-weight:600; text-transform:uppercase; letter-spacing:.04em; }
.slls-p2f .p2f-tile b { font-size:24px; font-weight:650; letter-spacing:-.02em; font-variant-numeric:tabular-nums; }
.slls-p2f .p2f-tile small { font-size:12px; color:var(--ui-text-secondary); overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f .p2f-blockers { list-style:none; margin:0; padding:0; }
.slls-p2f .p2f-blockers li { display:flex; align-items:center; justify-content:space-between; gap:12px; padding:8px 0; border-bottom:1px solid var(--ui-border); }
.slls-p2f .p2f-blockers li:last-child { border-bottom:0; }
.slls-p2f .p2f-blockers li > span { display:flex; flex-direction:column; min-width:0; font-size:13px; }
.slls-p2f .p2f-blockers small { color:var(--ui-text-secondary); font-size:12px; }
.slls-p2f .p2f-ov-grid > div > .slls-p2f-card:last-child { margin-bottom:0; }
.slls-p2f .p2f-ov-grid > div > .slls-p2f-card + .slls-p2f-card { margin-top:20px; }
@container p2f (max-width: 1099px) { .slls-p2f .p2f-ov-grid { gap:20px; } }
.slls-p2f .p2f-ov-grid + .p2f-foot-row { margin-top:20px; }
/* Policy: concepts and landing */
.slls-p2f .pol-concept { display:grid; grid-template-columns:minmax(180px, 1fr) auto 190px; gap:12px 16px; align-items:center; padding:10px 16px; border-bottom:1px solid var(--ui-border); }
.slls-p2f .pol-concept:last-child { border-bottom:0; }
.slls-p2f .pol-concept > div:first-child { display:flex; flex-direction:column; min-width:0; }
.slls-p2f .pol-concept b { font-size:14px; font-weight:600; }
.slls-p2f .pol-concept small { font-size:12px; color:var(--ui-text-secondary); }
.slls-p2f .pol-access { display:grid; grid-template-columns:minmax(190px, 1fr) minmax(420px, 2fr); gap:16px; padding:16px; border-bottom:1px solid var(--ui-border); align-items:center; }
.slls-p2f .pol-access:last-child { border-bottom:0; }
.slls-p2f .pol-access-title { display:flex; flex-direction:column; gap:4px; font-size:14px; }
.slls-p2f .pol-access-title small { font-size:12px; color:var(--ui-text-secondary); }
.slls-p2f .pol-access-controls { display:grid; grid-template-columns:repeat(3,minmax(0,1fr)); gap:12px; }
.slls-p2f .pol-access-controls label { display:flex; flex-direction:column; gap:5px; font-size:12px; color:var(--ui-text-secondary); }
.slls-p2f .pol-access-controls select { width:100%; min-width:0; color:var(--ui-text); }
.slls-p2f .pol-access-info { display:flex; flex-wrap:wrap; gap:8px; margin:12px 0 16px; }
@container p2f (max-width: 899px) { .slls-p2f .pol-access { grid-template-columns:1fr; } }
@container p2f (max-width: 519px) { .slls-p2f .pol-access-controls { grid-template-columns:1fr; } }
.slls-p2f .pol-seg { margin:0; justify-self:end; }
.slls-p2f .pol-seg label { position:relative; cursor:pointer; }
.slls-p2f .pol-seg input { position:absolute; opacity:0; inset:0; margin:0; cursor:pointer; }
.slls-p2f .pol-seg label:has(input:focus-visible) { outline:2px solid var(--ui-focus); outline-offset:1px; }
.slls-p2f .pol-tagname { font-size:13px; color:var(--ui-text-secondary); white-space:nowrap; }
.slls-p2f .pol-budget { display:flex; flex-wrap:wrap; gap:6px 20px; margin-top:10px; font-size:13px; }
@container p2f (max-width: 899px) { .slls-p2f .pol-concept { grid-template-columns:1fr; } }
.slls-p2f .p2f-seg label { padding:5px 12px; border-radius:6px; color:var(--ui-text-secondary); font-size:13px; white-space:nowrap; }
.slls-p2f .p2f-seg label.on { color:var(--ui-text); background:var(--ui-bg); box-shadow:var(--ui-elev-1); font-weight:600; }
.slls-p2f .p2f-seg label:hover:not(.on) { color:var(--ui-text); }
/* Questions */
.slls-p2f .gl-hero { position:relative; }
.slls-p2f .p2f-hero-side { align-self:center; margin-left:auto; flex:none; }
.slls-p2f .p2f-hero-side svg { width:15px; height:15px; }
.slls-p2f .p2f-qwhy { margin:0 0 16px; font-size:13px; border:1px solid var(--ui-border); border-radius:12px; background:var(--ui-bg); padding:10px 16px; }
.slls-p2f div.p2f-qwhy { display:flex; align-items:center; gap:8px; }
.slls-p2f .p2f-qwhy svg { width:15px; height:15px; flex:none; color:var(--ui-text-secondary); }
.slls-p2f .p2f-qwhy > summary { display:flex; align-items:center; gap:8px; cursor:pointer; list-style:none; min-width:0; }
.slls-p2f .p2f-qwhy > summary::-webkit-details-marker { display:none; }
.slls-p2f .p2f-qwhy > summary > span:first-of-type { font-weight:600; white-space:nowrap; }
.slls-p2f .p2f-qwhy > summary > .slls-p2f-muted { overflow:hidden; text-overflow:ellipsis; white-space:nowrap; min-width:0; }
.slls-p2f .p2f-qwhy[open] > summary { margin-bottom:8px; }
.slls-p2f .p2f-qwhy[open] > summary > .slls-p2f-muted { display:none; }
.slls-p2f .p2f-qwhy .pol-reasons { margin:0 0 6px; }
.slls-p2f .p2f-qwhy .pol-reasons > .slls-p2f-muted { display:none; }
.slls-p2f .p2f-remember { display:flex; align-items:center; justify-content:space-between; gap:12px; flex-wrap:wrap; margin-top:16px; padding:12px 14px; border-radius:10px; background:var(--ui-accent-soft); font-size:13px; }
.slls-p2f .p2f-remember > span:first-child { display:flex; align-items:center; gap:8px; min-width:0; flex:1 1 280px; }
.slls-p2f .p2f-remember svg { width:16px; height:16px; color:var(--ui-accent); flex:none; }
.slls-p2f .p2f-remember-acts { display:flex; gap:10px; align-items:center; }
/* Plan: objects as one-line rows */
.slls-p2f .gl-objtools { display:flex; flex-wrap:wrap; gap:8px; align-items:center; margin-bottom:12px; }
.slls-p2f .gl-objtools .slls-p2f-search { flex:1 1 220px; min-width:180px; }
.slls-p2f .gl-objtools .slls-p2f-facet { width:auto; }
.slls-p2f .gl-objtools .sp { flex:1 0 100%; height:0; }
.slls-p2f .gl-objtools .sp + .slls-p2f-muted { margin-right:auto; font-size:13px; }
.slls-p2f .gl-ocur > * { min-width:0; max-width:100%; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; flex:0 1 auto; }
.slls-p2f .gl-omore { font-size:12px; font-weight:600; color:var(--ui-text-secondary); padding:1px 6px; border-radius:999px; background:var(--ui-surface-2); flex:none !important; overflow:visible !important; }
.slls-p2f .gl-olist { container-type:inline-size; container-name:olist; border:1px solid var(--ui-border); border-radius:12px; background:var(--ui-bg); overflow:hidden; }
.slls-p2f .gl-ohead, .slls-p2f .gl-orow { display:grid; grid-template-columns:minmax(0,1.15fr) 18px minmax(0,1.15fr) minmax(150px,.9fr) 128px 118px; gap:12px; align-items:center; padding:0 16px; }
.slls-p2f .gl-ohead { min-height:36px; font-size:12px; font-weight:600; color:var(--ui-text-secondary); background:var(--ui-bg-secondary); border-bottom:1px solid var(--ui-border); }
.slls-p2f .gl-orow { min-height:56px; border-bottom:1px solid var(--ui-border); transition:background var(--ui-dur); }
.slls-p2f .gl-orow:last-child { border-bottom:0; }
.slls-p2f .gl-orow:hover { background:var(--ui-surface); }
.slls-p2f .gl-orow.on { background:var(--ui-accent-soft); box-shadow:inset 3px 0 0 var(--ui-accent); }
.slls-p2f .gl-orow.on small { color:var(--ui-text); opacity:.78; }
.slls-p2f .gl-ogrp { display:flex; align-items:center; gap:6px; padding:8px 16px; font-size:13px; font-weight:650; background:var(--ui-bg-secondary); border-bottom:1px solid var(--ui-border); }
.slls-p2f .gl-ogrp svg { width:14px; height:14px; color:var(--ui-text-secondary); }
.slls-p2f .gl-ocell { display:flex; align-items:center; gap:10px; min-width:0; }
.slls-p2f .gl-otext { display:flex; flex-direction:column; min-width:0; line-height:1.35; }
.slls-p2f .gl-otext .nm { font-weight:600; font-size:14px; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; text-align:left; max-width:100%; }
.slls-p2f .gl-otext small { font-size:13px; color:var(--ui-text-secondary); overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f .gl-oarr { color:var(--ui-text-tertiary); display:flex; }
.slls-p2f .gl-oarr svg { width:14px; height:14px; }
.slls-p2f .gl-ocur { flex-wrap:nowrap; overflow:hidden; min-width:0; }
.slls-p2f .gl-ocur.gl-ochg { flex-direction:column; align-items:flex-start; gap:3px; overflow:visible; }
.slls-p2f .gl-ocur.gl-ochg > .gl-kind { white-space:normal; overflow:visible; text-overflow:clip; line-height:1.3; }
.slls-p2f .gl-by { display:flex; flex-wrap:wrap; gap:4px; max-width:100%; }
.slls-p2f .p2f-dchip { font:inherit; font-size:11px; line-height:1.4; padding:1px 8px; cursor:default; white-space:nowrap; max-width:100%; overflow:hidden; text-overflow:ellipsis; }
.slls-p2f button.p2f-dchip { cursor:pointer; border:1px solid var(--ui-border); }
.slls-p2f button.p2f-dchip:hover { border-color:var(--ui-accent); color:var(--ui-accent); }
.slls-p2f button.p2f-dchip:focus-visible { outline:2px solid var(--ui-accent); outline-offset:1px; }
.slls-p2f .p2f-insp-more { position:sticky; bottom:-16px; margin:8px -18px -16px; padding:22px 18px 8px; text-align:center; font-size:12px; font-weight:600; color:var(--ui-accent); background:linear-gradient(to bottom, transparent, var(--ui-bg) 60%); pointer-events:none; }
.slls-p2f .p2f-insp.at-end .p2f-insp-more { display:none; }
.slls-p2f .gl-olist > .p2f-insp .p2f-insp-more { display:none; }
.slls-p2f .gl-oout .p2f-ochip { white-space:nowrap; }
@container olist (max-width: 760px) { .slls-p2f .gl-ohead, .slls-p2f .gl-orow { grid-template-columns:minmax(0,1fr) 18px minmax(0,1fr) 118px; } .slls-p2f .gl-ocur, .slls-p2f .gl-oconf, .slls-p2f .gl-ohead > :nth-child(4), .slls-p2f .gl-ohead > :nth-child(6) { display:none; } }
@container olist (max-width: 480px) { .slls-p2f .gl-ohead, .slls-p2f .gl-orow { grid-template-columns:minmax(0,1fr) 18px minmax(0,1fr); } .slls-p2f .gl-oout, .slls-p2f .gl-ohead > :nth-child(5) { display:none; } }
.slls-p2f .p2f-figs { display:flex; flex-wrap:wrap; gap:8px; margin:4px 0 14px; }
.slls-p2f .p2f-fig { display:flex; align-items:baseline; gap:8px; padding:8px 14px; border-radius:10px; border:1px solid var(--ui-border); background:var(--tone-bg, var(--ui-bg-secondary)); min-width:0; }
.slls-p2f .p2f-fig b { font-size:20px; font-weight:650; font-variant-numeric:tabular-nums; color:var(--tone-fg, var(--ui-text)); line-height:1.1; }
.slls-p2f .p2f-fig span { font-size:13px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-fig[data-tone] { border-color:transparent; }
.slls-p2f .p2f-fig.zero b { color:var(--ui-text-tertiary); font-weight:500; }
.slls-p2f .p2f-bulkset { border:1px dashed var(--ui-border-strong); border-radius:10px; padding:10px 12px 2px; margin:8px 0 12px; }
.slls-p2f .p2f-bulkset.on { border-style:solid; border-color:var(--ui-accent); background:var(--ui-accent-soft); }
.slls-p2f .p2f-bulkset-h { font-size:12px; font-weight:600; letter-spacing:.02em; color:var(--ui-text-secondary); margin-bottom:4px; }
.slls-p2f .p2f-bulkset.on .p2f-bulkset-h { color:var(--ui-accent); }
.slls-p2f .p2f-fine { font-size:12px; color:var(--ui-text-tertiary); margin:10px 0 0; line-height:1.5; }
.slls-p2f .p2f-tl { list-style:none; margin:0; padding:0 0 0 4px; }
.slls-p2f .p2f-tl li { position:relative; display:flex; gap:14px; padding:0 0 14px 0; font-size:13.5px; }
.slls-p2f .p2f-tl li::before { content:""; position:absolute; left:4px; top:14px; bottom:0; width:2px; background:var(--ui-border); }
.slls-p2f .p2f-tl li:last-child::before { display:none; }
.slls-p2f .p2f-tl-dot { flex:none; width:10px; height:10px; margin-top:4px; border-radius:50%; background:var(--ui-accent); box-shadow:0 0 0 3px var(--ui-accent-soft); }
.slls-p2f .p2f-tl .slls-p2f-muted { font-size:12.5px; }
.slls-p2f .slls-p2f-empty { padding:10px 12px 6px; }
.slls-p2f .slls-p2f-empty .ui-empty { flex-direction:row; justify-content:center; gap:12px; padding:8px; }
.slls-p2f .slls-p2f-empty .ui-empty svg { width:36px; height:36px; flex:none; }
.slls-p2f .slls-p2f-empty .ui-empty-t { font-size:13.5px; font-weight:500; color:var(--ui-text-secondary); }
.slls-p2f .p2f-tl b::first-letter { text-transform:uppercase; }
/* Questions: list of questions plus one focused question (prototype v2). */
.slls-p2f .p2f-qwrap { display:grid; grid-template-columns:280px minmax(0,1fr); gap:20px; align-items:start; }
.slls-p2f .p2f-qwrap.with-side { grid-template-columns:260px minmax(0,1fr) 360px; }
.slls-p2f .p2f-qlist { border:0; background:none; padding:0; max-height:calc(100vh - 220px); min-height:0; overflow:auto; display:flex; flex-direction:column; gap:4px; }
.slls-p2f .p2f-qsec { display:flex; align-items:baseline; gap:8px; padding:12px 12px 6px; font-size:12px; font-weight:600; text-transform:uppercase; letter-spacing:.04em; color:var(--ui-text-secondary); }
.slls-p2f .p2f-qsec .note { text-transform:none; letter-spacing:0; font-weight:400; }
.slls-p2f [data-testid="wl-questions"] .p2f-qsec, .slls-p2f .p2f-qlist > div:first-child .p2f-qsec { padding-top:0; }
.slls-p2f .slls-p2f-wl-row.p2f-qrow { display:grid; grid-template-columns:10px minmax(0,1fr); grid-template-areas:"d t" "d n"; gap:2px 10px; align-items:start; padding:10px 12px; border-radius:10px; border:1px solid transparent; background:none; text-align:left; transition:background-color .15s ease, border-color .15s ease; }
.slls-p2f .p2f-qrow:hover { background:var(--ui-bg-hover); }
.slls-p2f .p2f-qrow[aria-current="true"] { background:var(--ui-c-needs-bg, var(--ui-accent-soft)); border-color:var(--ui-c-needs-border, var(--ui-accent)); }
.slls-p2f .p2f-qrow .p2f-qdot, .slls-p2f .p2f-qdot { grid-area:d; width:8px; height:8px; border-radius:50%; margin-top:6px; background:var(--ui-border-strong); display:inline-block; }
.slls-p2f .p2f-qdot.c-high { background:var(--ui-c-ready-bar); } .slls-p2f .p2f-qdot.c-medium { background:var(--ui-c-needs-bar); } .slls-p2f .p2f-qdot.c-low { background:var(--ui-c-blocked-bar); }
.slls-p2f .p2f-qrow .t { grid-area:t; font-weight:600; font-size:13.5px; line-height:1.35; color:var(--ui-text); display:-webkit-box; -webkit-line-clamp:2; -webkit-box-orient:vertical; overflow:hidden; white-space:normal; }
.slls-p2f .p2f-qrow .n { grid-area:n; font-size:12.5px; color:var(--ui-text-secondary); font-variant-numeric:tabular-nums; }
.slls-p2f .p2f-qrow.done .t { color:var(--ui-text-secondary); text-decoration:none; }
.slls-p2f .p2f-qmore { padding:8px 12px; font-size:12px; }
.slls-p2f .p2f-qcard { padding:24px 28px; }
.slls-p2f .p2f-qtop { display:flex; align-items:center; gap:8px; flex-wrap:wrap; margin:0 0 6px; font-size:13px; text-transform:none; letter-spacing:0; }
.slls-p2f .p2f-qcount { font-weight:600; color:var(--ui-text-secondary); }
.slls-p2f .p2f-qtitle { font-size:20px; line-height:1.3; font-weight:650; letter-spacing:-0.01em; margin:0 0 16px; }
.slls-p2f .p2f-qcard .ui-map { margin-bottom:16px; }
.slls-p2f .p2f-qrec { display:block; padding:12px 16px; border-radius:10px; background:var(--ui-accent-soft); border:0; margin:0 0 14px; }
.slls-p2f .p2f-qrec-k { display:flex; align-items:center; gap:8px; font-size:12px; font-weight:600; color:var(--ui-text-secondary); text-transform:uppercase; letter-spacing:.04em; }
.slls-p2f .p2f-qrec-k svg { width:14px; height:14px; color:var(--ui-accent); }
.slls-p2f .p2f-qrec-k .slls-p2f-pill { text-transform:none; letter-spacing:0; font-weight:500; }
.slls-p2f .p2f-qrec-v { margin-top:4px; font-size:14px; font-weight:600; color:var(--ui-text); }
.slls-p2f .p2f-qwhy2 { margin-top:6px; font-size:13px; }
.slls-p2f .p2f-qwhy2 > summary { cursor:pointer; color:var(--ui-accent); font-weight:600; width:max-content; display:inline-flex; align-items:center; }
.slls-p2f .p2f-qwhy2 p { margin:6px 0 0; color:var(--ui-text-secondary); line-height:1.5; }
.slls-p2f .p2f-qnote { margin:0 0 14px; }
.slls-p2f .p2f-qopts { display:flex; flex-direction:column; gap:8px; margin:0 0 10px; }
.slls-p2f .p2f-qopt { display:flex; align-items:center; gap:12px; width:100%; min-height:46px; padding:10px 14px; border:1px solid var(--ui-border-strong); border-radius:10px; background:var(--ui-bg); color:var(--ui-text); font:inherit; text-align:left; cursor:pointer; transition:border-color .15s ease, background-color .15s ease; }
.slls-p2f .p2f-qopt:hover { border-color:var(--ui-accent); }
.slls-p2f .p2f-qopt.on { border-color:var(--ui-accent); background:var(--ui-accent-soft); box-shadow:0 0 0 1px var(--ui-accent) inset; }
.slls-p2f .p2f-qopt kbd, .slls-p2f .p2f-qkeys kbd { display:inline-flex; align-items:center; justify-content:center; min-width:20px; height:20px; padding:0 5px; border:1px solid var(--ui-border-strong); border-bottom-width:2px; border-radius:5px; font:600 11.5px/1 ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; color:var(--ui-text-secondary); background:var(--ui-bg-secondary); }
.slls-p2f .p2f-qopt .tx { flex:1; min-width:0; display:flex; flex-direction:column; gap:2px; }
.slls-p2f .p2f-qopt .tx b { font-weight:600; font-size:14px; overflow-wrap:anywhere; }
.slls-p2f .p2f-qopt .tx .s { font-size:12.5px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-qopt:not(.act)::after { content:""; flex:none; width:16px; height:16px; border-radius:50%; border:1.5px solid var(--ui-border-strong); background:var(--ui-bg); }
.slls-p2f .p2f-qopt.on::after { border:5px solid var(--ui-accent); }
.slls-p2f .p2f-qopt.act { border-style:dashed; }
.slls-p2f .p2f-qopt.act svg { width:16px; height:16px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-qrecpill { flex:none; font-size:12px; font-weight:600; padding:2px 8px; border-radius:999px; background:var(--ui-c-ready-bg); color:var(--ui-c-ready-fg); }
.slls-p2f .p2f-qother { margin:4px 0 12px; font-size:13px; }
.slls-p2f .p2f-qother > summary { cursor:pointer; color:var(--ui-accent); font-weight:600; width:max-content; padding:4px 0; }
.slls-p2f .p2f-qother-b { display:flex; flex-direction:column; gap:10px; padding:10px 0 2px; }
.slls-p2f .p2f-qrem { display:flex; align-items:center; gap:8px; margin:6px 0 4px; font-size:13.5px; }
.slls-p2f .p2f-qrem .slls-p2f-muted { font-size:12.5px; }
.slls-p2f .p2f-qacts { display:flex; align-items:center; gap:8px; flex-wrap:wrap; margin-top:14px; padding-top:16px; border-top:1px solid var(--ui-border); }
.slls-p2f .p2f-qacts .sp { flex:1; }
.slls-p2f .p2f-qacts .slls-p2f-link { font-size:13px; margin-right:6px; }
.slls-p2f .p2f-qexcl { margin-top:10px; }
.slls-p2f .p2f-qcard .gl-items { margin-top:18px; }
.slls-p2f .p2f-qkeys { display:flex; flex-wrap:wrap; gap:6px 16px; margin-top:16px; font-size:12px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-qkeys span { display:inline-flex; align-items:center; gap:4px; }
.slls-p2f .p2f-qmode { margin:0 0 0 auto; align-self:center; }
.slls-p2f .gl-hero .p2f-qmode + .p2f-hero-side { margin-left:8px; }
@container p2f (max-width: 1000px) {
  .slls-p2f .p2f-qwrap, .slls-p2f .p2f-qwrap.with-side { grid-template-columns:minmax(0,1fr); }
  .slls-p2f .p2f-qlist { max-height:300px; border:1px solid var(--ui-border); border-radius:10px; padding:6px; }
  .slls-p2f .p2f-qcard { padding:18px 18px; }
  .slls-p2f .p2f-qkeys { display:none; }
}
@media (prefers-reduced-motion: reduce) { .slls-p2f .p2f-qopt, .slls-p2f .p2f-qrow { transition:none; } }
.slls-p2f .p2f-qlead { margin:-8px 0 14px; color:var(--ui-text-secondary); font-size:13.5px; line-height:1.5; }
.slls-p2f .p2f-ctools { display:flex; align-items:center; gap:12px; margin:0 0 6px; font-size:13px; }
.slls-p2f .p2f-ctable .slls-p2f-table-wrap, .slls-p2f .p2f-ctable table { max-height:none; }
.slls-p2f .p2f-ctable td { padding-top:6px; padding-bottom:6px; vertical-align:middle; }
.slls-p2f .p2f-ctable td:first-child, .slls-p2f .p2f-ctable th:first-child { width:28px; }
.slls-p2f .p2f-ctable select { width:100%; min-width:12em; }
.slls-p2f .p2f-cacct { font-weight:600; }
.slls-p2f .p2f-cpager { display:flex; align-items:center; gap:8px; margin:8px 0 16px; font-size:13px; }
.slls-p2f .p2f-cpager .sp { flex:1; }
.slls-p2f .p2f-cone { margin:0 0 8px 34px; }
.slls-p2f .p2f-cone select { min-width:18em; }
.slls-p2f .p2f-runline{display:flex;flex-wrap:wrap;align-items:center;gap:6px 10px;margin:0 0 14px;font-size:13px;color:var(--ui-text-secondary)}
.slls-p2f .p2f-runline b{color:var(--ui-text);font-variant-numeric:tabular-nums;font-weight:600}
.slls-p2f .p2f-runline .zero{opacity:.7}
.slls-p2f .p2f-runline .dot{color:var(--ui-text-tertiary)}
.slls-p2f .p2f-rungrid{display:grid;grid-template-columns:minmax(0,1.15fr) minmax(0,1fr);gap:16px;align-items:start;margin-bottom:16px}
@container p2f (max-width:1000px){.slls-p2f .p2f-rungrid{grid-template-columns:1fr}}
.slls-p2f .p2f-apcard,.slls-p2f .p2f-excard{padding:20px 22px;margin:0}
.slls-p2f .p2f-aphead{display:flex;align-items:center;justify-content:space-between;gap:12px;margin-bottom:6px}
.slls-p2f .p2f-aphead h3{margin:0;font-size:15px;font-weight:600}
.slls-p2f .p2f-apnum{display:flex;align-items:baseline;gap:10px;flex-wrap:wrap;margin:4px 0 12px}
.slls-p2f .p2f-apnum b{font-size:34px;font-weight:700;letter-spacing:-.02em;font-variant-numeric:tabular-nums;line-height:1.1}
.slls-p2f .p2f-apnum span{color:var(--ui-text-secondary);font-size:13px}
.slls-p2f .p2f-apb{display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:8px 24px;margin:0 0 10px}
.slls-p2f .p2f-apb h4,.slls-p2f .p2f-att h4{margin:6px 0 4px;font-size:12px;font-weight:600;color:var(--ui-text-secondary);text-transform:none}
.slls-p2f .p2f-apl{list-style:none;margin:0;padding:0}
.slls-p2f .p2f-apl li{display:flex;justify-content:space-between;gap:12px;padding:7px 0;border-bottom:1px solid var(--ui-border);font-size:13px}
.slls-p2f .p2f-apl li:last-child{border-bottom:0}
.slls-p2f .p2f-apl li b{font-variant-numeric:tabular-nums;font-weight:600}
.slls-p2f .p2f-apl li.more span{color:var(--ui-text-secondary)}
.slls-p2f .p2f-fine{font-size:12.5px;color:var(--ui-text-secondary);margin:8px 0;line-height:1.5}
.slls-p2f .p2f-apacts{display:flex;flex-wrap:wrap;gap:8px;margin:12px 0 4px}
.slls-p2f .p2f-excard .slls-p2f-progress{margin:12px 0 6px}
.slls-p2f .p2f-att{margin-top:14px;border-top:1px solid var(--ui-border);padding-top:8px}
.slls-p2f .p2f-att ul{list-style:none;margin:0;padding:0}
.slls-p2f .p2f-att li{display:flex;gap:10px;align-items:baseline;padding:5px 0;font-size:13px}
.slls-p2f .p2f-att li b{min-width:32px;text-align:right;font-variant-numeric:tabular-nums;color:var(--ui-warn-text,var(--ui-text))}
.slls-p2f .p2f-mlist{list-style:none;margin:6px 0 0;padding:0}
.slls-p2f .p2f-mlist li{display:flex;gap:12px;align-items:flex-start;padding:10px 0;border-bottom:1px solid var(--ui-border)}
.slls-p2f .p2f-mlist li:last-child{border-bottom:0}
.slls-p2f .p2f-mtick{flex:none;width:16px;height:16px;margin-top:2px;border:1.5px solid var(--ui-border-strong);border-radius:4px}
.slls-p2f .p2f-mlist .tx{display:flex;flex-direction:column;gap:2px;min-width:0}
.slls-p2f .p2f-mlist .tx b{font-size:13.5px;font-weight:600}
.slls-p2f .p2f-mlist .tx small{font-size:12.5px;color:var(--ui-text-secondary)}
.slls-p2f .p2f-plan{display:grid;grid-template-columns:minmax(0,1fr);gap:16px;align-items:start;position:relative}
.slls-p2f .p2f-plan.with-tree{grid-template-columns:220px minmax(0,1fr)}
.slls-p2f .p2f-plan.with-detail{grid-template-columns:minmax(0,1fr) 400px}
.slls-p2f .p2f-plan.with-tree.with-detail{grid-template-columns:200px minmax(0,1fr) 400px}
@container p2f (max-width:1240px){.slls-p2f .p2f-plan.with-tree.with-detail{grid-template-columns:200px minmax(0,1fr)}.slls-p2f .p2f-plan.with-detail{grid-template-columns:minmax(0,1fr)}.slls-p2f .p2f-plan.with-detail .p2f-insp{position:relative;top:auto;right:auto;width:auto;grid-column:-2 / -1;grid-row:1;max-height:min(78vh,720px);overflow:auto;overscroll-behavior:contain;box-shadow:var(--ui-shadow-md);border-color:var(--ui-accent)}.slls-p2f .p2f-plan.with-detail .gl-objmain{grid-row:2}.slls-p2f .p2f-plan.with-tree.with-detail .p2f-ptree{grid-row:1 / span 2}}
@container p2f (max-width:860px){.slls-p2f .p2f-plan.with-tree.with-detail .p2f-ptree{grid-row:1}.slls-p2f .p2f-plan.with-tree.with-detail .p2f-insp{grid-row:2}.slls-p2f .p2f-plan.with-tree.with-detail .gl-objmain{grid-row:3}.slls-p2f .p2f-plan.with-tree,.slls-p2f .p2f-plan.with-tree.with-detail{grid-template-columns:minmax(0,1fr)}.slls-p2f .p2f-ptree{position:static;max-height:none;display:flex;flex-wrap:wrap;gap:6px}.slls-p2f .p2f-ptree .p2f-tnode{width:auto}.slls-p2f .p2f-ptree-h{width:100%}}
.slls-p2f .p2f-ptree{position:sticky;top:var(--slls-p2f-sticky-h,0px);display:flex;flex-direction:column;gap:2px;max-height:78vh;overflow:auto;padding:4px 0}
.slls-p2f .p2f-ptree-h{font-size:12px;font-weight:600;color:var(--ui-text-secondary);padding:4px 10px 8px}
.slls-p2f .p2f-tnode{display:flex;align-items:center;gap:8px;width:100%;min-height:34px;padding:4px 10px;border:0;border-radius:8px;background:transparent;color:var(--ui-text);font:inherit;font-size:13px;text-align:left;cursor:pointer}
.slls-p2f .p2f-tnode:hover{background:var(--ui-bg-hover)}
.slls-p2f .p2f-tnode.on{background:var(--ui-accent-soft);color:var(--ui-text);font-weight:600}
.slls-p2f .p2f-tnode.w{padding-left:34px}
.slls-p2f .p2f-tnode.a{font-weight:600}
.slls-p2f .p2f-tnode .car{color:var(--ui-text)}
.slls-p2f .p2f-tnode .nm{flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.slls-p2f .p2f-tnode .n{font-size:12px;color:var(--ui-text-secondary);font-variant-numeric:tabular-nums}
.slls-p2f .p2f-pfilters{display:flex;flex-direction:column;gap:8px;margin:0 0 12px}
.slls-p2f .p2f-fgroup{display:flex;align-items:center;flex-wrap:wrap;gap:6px 8px}
.slls-p2f .p2f-fgroup .k{width:64px;flex:none;font-size:12px;font-weight:600;color:var(--ui-text-secondary)}
.slls-p2f .p2f-fchips{display:flex;flex-wrap:wrap;gap:6px}
.slls-p2f .p2f-fchip{display:inline-flex;align-items:center;gap:6px;height:30px;padding:0 12px;border:1px solid var(--ui-border);border-radius:999px;background:var(--ui-bg);color:var(--ui-text);font:inherit;font-size:12.5px;cursor:pointer}
.slls-p2f .p2f-fchip b{font-weight:600;font-variant-numeric:tabular-nums;color:var(--ui-text-secondary)}
.slls-p2f .p2f-fchip:hover{background:var(--ui-bg-hover)}
.slls-p2f .p2f-fchip.on{border-color:var(--ui-accent);background:var(--ui-accent-soft)}
.slls-p2f .p2f-fchip.on b{color:var(--ui-text)}
.slls-p2f .p2f-odot{width:8px;height:8px;border-radius:50%;background:var(--ui-text-tertiary)}
.slls-p2f .p2f-odot[data-tone="ready"]{background:var(--ui-accent)}
.slls-p2f .p2f-odot[data-tone="needs"]{background:var(--ui-warning,#b25e09)}
.slls-p2f .p2f-odot[data-tone="guided"]{background:#7a5af5}
.slls-p2f .p2f-odot[data-tone="deferred"]{background:var(--ui-text-secondary)}
.slls-p2f .p2f-odot[data-tone="excluded"]{background:var(--ui-border-strong)}
.slls-p2f .p2f-fsel{width:auto;height:30px;font-size:12.5px;padding:0 28px 0 10px}
.slls-p2f .p2f-seg.sm button{height:30px;font-size:12.5px;padding:0 12px}
.slls-p2f .p2f-oempty{padding:24px}
.slls-p2f .p2f-insp{padding:16px 18px;border-radius:12px;max-height:82vh}
.slls-p2f .p2f-insp-h{display:flex;align-items:flex-start;gap:12px;margin-bottom:10px}
.slls-p2f .p2f-insp-h .tx{flex:1;min-width:0}
.slls-p2f .p2f-insp-h .k{font-size:12px;color:var(--ui-text-secondary)}
.slls-p2f .p2f-insp-h .nm{margin:2px 0 0;font-size:17px;font-weight:600;overflow-wrap:anywhere}
.slls-p2f .p2f-iclose{width:32px;height:32px;padding:0;justify-content:center;border-radius:50%;font-size:18px;line-height:1}
.slls-p2f .p2f-insp-st{display:flex;align-items:center;flex-wrap:wrap;gap:6px;padding-bottom:12px;border-bottom:1px solid var(--ui-border)}
.slls-p2f .p2f-insp-st .sp{flex:1}
.slls-p2f .p2f-insp-st .slls-p2f-muted{font-size:12px}
.slls-p2f .p2f-isec{padding:12px 0;border-bottom:1px solid var(--ui-border);margin:0}
.slls-p2f .p2f-isec:last-child{border-bottom:0}
.slls-p2f .p2f-isec h4{margin:0 0 8px;font-size:13px;font-weight:600;color:var(--ui-text)}
.slls-p2f .p2f-ba{width:100%;border-collapse:collapse;font-size:12.5px;table-layout:fixed}
.slls-p2f .p2f-ba th{text-align:left;font-weight:600;color:var(--ui-text-secondary);font-size:12px;padding:4px 8px 6px 0;border-bottom:1px solid var(--ui-border)}
.slls-p2f .p2f-ba td{padding:6px 8px 6px 0;border-bottom:1px solid var(--ui-border);vertical-align:top;overflow-wrap:anywhere}
.slls-p2f .p2f-ba tr:last-child td{border-bottom:0}
.slls-p2f .p2f-ba td.was{color:var(--ui-text-secondary)}
.slls-p2f .p2f-iwhy{margin:0 0 8px;font-size:13px;line-height:1.5}
.slls-p2f .p2f-kv2{display:grid;grid-template-columns:auto 1fr;gap:4px 16px;margin:0 0 8px;font-size:12.5px}
.slls-p2f .p2f-kv2 dt{color:var(--ui-text-secondary)}
.slls-p2f .p2f-kv2 dd{margin:0;font-weight:600}
.slls-p2f .p2f-ineeds{list-style:none;margin:6px 0;padding:0;display:flex;flex-direction:column;gap:6px}
.slls-p2f .p2f-ineeds li{display:flex;gap:8px;align-items:flex-start;font-size:12.5px;line-height:1.45;color:var(--ui-text-secondary)}
.slls-p2f .p2f-ineeds li svg{flex:none;width:14px;height:14px;margin-top:2px;color:var(--ui-text-tertiary)}
.slls-p2f .p2f-iacts{display:flex;flex-wrap:wrap;align-items:center;gap:8px;margin-top:8px}
.slls-p2f .p2f-ipick{display:grid;grid-template-columns:110px minmax(0,1fr);align-items:center;gap:10px;margin:0 0 8px}
.slls-p2f .p2f-ipick .l{font-size:12.5px;color:var(--ui-text-secondary)}
.slls-p2f .p2f-itech,.slls-p2f .p2f-imore{margin-top:8px}
.slls-p2f .p2f-itech summary,.slls-p2f .p2f-imore summary{cursor:pointer;font-size:12.5px;color:var(--ui-text-secondary);padding:6px 0}
.slls-p2f .p2f-imore summary{font-weight:600;color:var(--ui-text);padding:12px 0 4px}
.slls-p2f .p2f-seg.sm button[aria-pressed="true"]{background:var(--ui-bg);color:var(--ui-text);font-weight:600;box-shadow:var(--ui-shadow-sm)}
.slls-p2f .p2f-fgroup .p2f-fsel{flex:0 0 auto;width:auto;min-width:0;max-width:230px}
.slls-p2f .p2f-isec h4{text-transform:none;letter-spacing:0}
.slls-p2f .pol-safety{list-style:none;margin:0;padding:0;border:1px solid var(--ui-border);border-radius:12px;background:var(--ui-bg)}
.slls-p2f .pol-safety li{display:flex;align-items:center;gap:10px;padding:11px 16px;border-bottom:1px solid var(--ui-border);font-size:13px}
.slls-p2f .pol-safety li:last-child{border-bottom:0}
.slls-p2f .pol-safety li svg{flex:none;width:15px;height:15px;color:var(--ui-success,var(--ui-accent))}
@container p2f (max-width: 1099px) {
.slls-p2f [data-testid="run-choose"] table th:nth-child(4), .slls-p2f [data-testid="run-choose"] table td:nth-child(4),
.slls-p2f [data-testid="run-choose"] table th:nth-child(5), .slls-p2f [data-testid="run-choose"] table td:nth-child(5),
.slls-p2f [data-testid="run-choose"] table th:nth-child(6), .slls-p2f [data-testid="run-choose"] table td:nth-child(6) { display:none; }
}
.slls-p2f .p2f-qrow[aria-current="true"] .n { color:var(--ui-text); }
.slls-p2f .p2f-qrec-k { color:var(--ui-text); }
.slls-p2f .p2f-qopt.on .tx .s { color:var(--ui-text); }
.slls-p2f .p2f-qlater { position:relative; }
.slls-p2f .p2f-qlater .p2f-qrow { padding-right:72px; }
.slls-p2f .p2f-qlater .p2f-qchange { position:absolute; right:12px; top:10px; font-size:12.5px; }
.slls-p2f .p2f-qswitch { display:none; }
@container p2f (max-width: 1099px) {
  .slls-p2f .p2f-qwrap, .slls-p2f .p2f-qwrap.with-side { grid-template-columns:minmax(0,1fr); gap:12px; }
  .slls-p2f .p2f-qswitch { display:flex; align-items:center; justify-content:space-between; gap:12px; width:100%; padding:10px 14px; border:1px solid var(--ui-border); border-radius:10px; background:var(--ui-bg); color:var(--ui-text); font:inherit; font-size:13.5px; cursor:pointer; text-align:left; }
  .slls-p2f .p2f-qswitch:hover { background:var(--ui-bg-hover); }
  .slls-p2f .p2f-qswitch:focus-visible { outline:2px solid var(--ui-accent); outline-offset:2px; }
  .slls-p2f .p2f-qcaret { width:8px; height:8px; flex:none; border-right:2px solid currentColor; border-bottom:2px solid currentColor; transform:rotate(45deg) translateY(-2px); transition:transform 120ms ease; }
  .slls-p2f .p2f-qwrap.qopen .p2f-qcaret { transform:rotate(-135deg) translateY(-2px); }
  .slls-p2f .p2f-qwrap .p2f-qlist { display:none; }
  .slls-p2f .p2f-qwrap.qopen .p2f-qlist { display:flex; max-height:320px; border:1px solid var(--ui-border); border-radius:10px; padding:6px; box-shadow:var(--ui-shadow-md); }
}
@media (prefers-reduced-motion: reduce) { .slls-p2f .p2f-qcaret { transition:none; } }
.slls-p2f .p2f-hbusy { display:inline-flex; align-items:center; gap:8px; max-width:360px; margin-right:4px; padding:5px 12px; border-radius:999px; background:var(--ui-bg-secondary); border:1px solid var(--ui-border); color:var(--ui-text-secondary); font-size:12.5px; white-space:nowrap; }
.slls-p2f .p2f-hbusy[hidden] { display:none; }
.slls-p2f .p2f-hbusy .t { overflow:hidden; text-overflow:ellipsis; min-width:0; }
.slls-p2f .p2f-hbusy .n { font-variant-numeric:tabular-nums; color:var(--ui-text-tertiary); }
.slls-p2f .p2f-hbusy .slls-p2f-spin { flex:none; }
@container p2f (max-width: 1099px) { .slls-p2f .p2f-hbusy { max-width:200px; } }
.slls-p2f .p2f-reqs { list-style:none; margin:0; padding:0; }
.slls-p2f .p2f-req { display:grid; grid-template-columns:auto minmax(0,1fr) auto auto; align-items:center; gap:12px; padding:12px 0; border-bottom:1px solid var(--ui-border); }
.slls-p2f .p2f-req:last-child { border-bottom:0; }
.slls-p2f .p2f-req-main { min-width:0; }
.slls-p2f .p2f-req-t { display:flex; align-items:baseline; gap:8px; min-width:0; }
.slls-p2f .p2f-req-t b { font-weight:600; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f .p2f-req-mode { flex:none; font-size:12px; font-weight:600; color:var(--ui-text-secondary); text-transform:uppercase; letter-spacing:.04em; }
.slls-p2f .p2f-req .slls-p2f-muted { font-size:13px; margin-top:2px; }
.slls-p2f .p2f-req-acts { display:flex; gap:8px; align-items:center; }
@container p2f (max-width: 760px) { .slls-p2f .p2f-req { grid-template-columns:auto minmax(0,1fr); } .slls-p2f .p2f-req-acts { grid-column:2; } }
.slls-p2f .p2f-organize { margin-top:16px; border:1px solid var(--ui-border); border-radius:12px; background:var(--ui-bg); }
.slls-p2f .p2f-organize > summary { cursor:pointer; padding:14px 18px; list-style:none; display:flex; align-items:center; gap:4px; }
.slls-p2f .p2f-organize > summary > span { flex:1; min-width:0; }
.slls-p2f .p2f-organize > summary::-webkit-details-marker { display:none; }
.slls-p2f .p2f-organize > summary > span { display:flex; align-items:center; gap:10px; }
.slls-p2f .p2f-organize > summary svg { width:16px; height:16px; color:var(--ui-accent); }
.slls-p2f .p2f-organize > summary::after { content:""; }
.slls-p2f .p2f-organize[open] > summary { border-bottom:1px solid var(--ui-border); }
.slls-p2f .p2f-organize [data-organize-body] { padding:4px 12px 12px; }
.slls-p2f .p2f-organize .slls-p2f-tablewrap { overflow-x:auto; }
.slls-p2f .p2f-organize .slls-p2f-table { min-width:980px; }
.slls-p2f .p2f-organize .slls-p2f-table th, .slls-p2f .p2f-organize .slls-p2f-table td:nth-child(3), .slls-p2f .p2f-organize .slls-p2f-table td:nth-child(5) { white-space:nowrap; word-break:normal; }
.slls-p2f .p2f-askact { margin-top:10px; border-top:1px solid var(--ui-border); padding-top:6px; }
/* Discover: estate tiles, data sources, readiness, technical details */
.slls-p2f .p2f-etiles { grid-template-columns:repeat(auto-fill, minmax(190px,1fr)); margin-bottom:8px; }
.slls-p2f .p2f-etile { gap:6px; }
.slls-p2f .p2f-etile .p2f-etile-h { display:flex; align-items:center; gap:8px; text-transform:none; letter-spacing:0; font-size:13px; }
.slls-p2f .p2f-etile .p2f-etile-h .ui-ico { flex:none; }
.slls-p2f .p2f-etile b { line-height:1.1; }
.slls-p2f .p2f-etiles + .ui-legend { margin:0 0 20px; }
.slls-p2f .p2f-cols { display:grid; grid-template-columns:minmax(0,3fr) minmax(0,2fr); gap:16px; align-items:start; }
.slls-p2f .p2f-cols > .slls-p2f-card { margin:0; }
@container p2f (max-width:960px) { .slls-p2f .p2f-cols { grid-template-columns:minmax(0,1fr); } }
.slls-p2f .p2f-srclist { list-style:none; margin:0; padding:0; }
.slls-p2f .p2f-srclist li { display:grid; grid-template-columns:minmax(150px,1.1fr) minmax(0,1.4fr) 56px auto; align-items:center; gap:12px; padding:9px 0; border-bottom:1px solid var(--ui-border); font-size:13px; }
.slls-p2f .p2f-srclist li:last-child { border-bottom:0; }
.slls-p2f .p2f-src-nm { display:flex; align-items:center; gap:8px; min-width:0; }
.slls-p2f .p2f-src-nm b { font-weight:600; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f .p2f-src-to { display:flex; align-items:center; gap:6px; min-width:0; color:var(--ui-text-secondary); }
.slls-p2f .p2f-src-to svg { width:14px; height:14px; flex:none; }
.slls-p2f .p2f-src-to span { overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f .p2f-srclist .num { text-align:right; font-variant-numeric:tabular-nums; font-weight:600; }
.slls-p2f .p2f-keptlist li { grid-template-columns:minmax(170px,1fr) minmax(0,2fr) auto 80px; }
.slls-p2f .p2f-keptlist li > .slls-p2f-muted { overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f .p2f-keptlist li > button { justify-self:end; }
.slls-p2f [data-testid="discover-objects-card"] .slls-p2f-btn { white-space:nowrap; }
.slls-p2f td.p2f-orgchange { min-width:220px; }
.slls-p2f .p2f-apkinds { margin:4px 0 8px; font-size:13px; }
.slls-p2f .p2f-approval-sources .p2f-settled { display:block; margin-top:2px; }
.slls-p2f .p2f-approval-sources .p2f-settled .slls-p2f-link { color:var(--ui-accent); font-size:inherit; }
.slls-p2f .p2f-apkinds > summary { cursor:pointer; color:var(--ui-text-secondary); padding:4px 0; }
.slls-p2f .p2f-apkinds .p2f-apl { margin:6px 0 0; }
.slls-p2f .p2f-subh { margin:14px 0 2px; font-size:12px; font-weight:600; letter-spacing:.04em; text-transform:uppercase; color:var(--ui-text-secondary); }
.slls-p2f .p2f-viewbar { display:flex; align-items:center; gap:10px; flex-wrap:wrap; }
.slls-p2f .p2f-viewbar > .k { font-size:12px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-viewbar .p2f-seg { margin:0; }
.slls-p2f .p2f-viewbar .sp { flex:1; }
.slls-p2f .p2f-viewline { display:flex; align-items:center; gap:8px; flex-wrap:wrap; margin:8px 0 0; font-size:12.5px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-viewline svg { width:14px; height:14px; flex:none; }
.slls-p2f .p2f-ccwrap { padding:5vh 16px 16px; align-items:flex-start; overflow:auto; }
.slls-p2f .p2f-cc { width:min(640px, 100%); max-height:90vh; display:flex; flex-direction:column; background:var(--ui-bg); color:var(--ui-text); border:1px solid var(--ui-border-strong); border-radius:14px; box-shadow:var(--ui-elev-3); overflow:hidden; }
.slls-p2f .p2f-cc-head { display:flex; align-items:flex-start; gap:12px; padding:20px 22px 14px; border-bottom:1px solid var(--ui-border); }
.slls-p2f .p2f-cc-head > div { flex:1; min-width:0; }
.slls-p2f .p2f-cc-head h3 { margin:0; font-size:18px; font-weight:650; }
.slls-p2f .p2f-cc-head p { margin:4px 0 0; font-size:13px; line-height:1.5; }
.slls-p2f .p2f-cc-x { min-width:32px; padding:0 8px; }
.slls-p2f .p2f-cc-body { padding:16px 22px; overflow:auto; display:flex; flex-direction:column; gap:18px; }
.slls-p2f .p2f-cc-sec h4 { display:flex; align-items:center; gap:8px; margin:0 0 10px; font-size:13px; font-weight:650; color:var(--ui-text); }
.slls-p2f .p2f-cc-grid { display:grid; grid-template-columns:repeat(auto-fill, minmax(220px, 1fr)); gap:12px 14px; }
.slls-p2f .p2f-cc-field { display:flex; flex-direction:column; gap:5px; min-width:0; font-size:12.5px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-cc-field .slls-p2f-input { width:100%; box-sizing:border-box; }
.slls-p2f .p2f-cc-ro { font-size:13.5px; color:var(--ui-text); padding:6px 0; }
.slls-p2f .p2f-cc-row { display:flex; align-items:center; gap:12px; flex-wrap:wrap; margin-top:12px; }
.slls-p2f .p2f-cc-row .p2f-seg { margin:0; }
.slls-p2f .p2f-cc-row .p2f-seg button[aria-checked="true"] { background:var(--ui-bg); color:var(--ui-text); font-weight:600; box-shadow:var(--ui-shadow-sm); }
.slls-p2f .p2f-cc-row .p2f-seg button:disabled { opacity:.5; cursor:not-allowed; }
.slls-p2f .p2f-cc-k { font-size:12.5px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-cc-row + .p2f-cc-field { margin-top:12px; }
.slls-p2f .p2f-cc-creds { display:grid; gap:8px; }
.slls-p2f .p2f-cc-credfields { margin:2px 0 6px 26px; padding:12px 0 4px 14px; border-left:2px solid var(--ui-accent); }
.slls-p2f .p2f-cc-credfields .p2f-fine { margin-top:8px; }
.slls-p2f .p2f-cc-cred { display:flex; align-items:flex-start; gap:12px; width:100%; padding:10px 14px; border:1px solid var(--ui-border-strong); border-radius:10px; background:var(--ui-bg); color:var(--ui-text); font:inherit; text-align:left; cursor:pointer; transition:border-color .15s ease, background-color .15s ease; }
.slls-p2f .p2f-cc-cred:hover { border-color:var(--ui-accent); }
.slls-p2f .p2f-cc-cred[aria-checked="true"] { border-color:var(--ui-accent); background:var(--ui-accent-soft); box-shadow:0 0 0 1px var(--ui-accent) inset; }
.slls-p2f .p2f-cc-dot { width:14px; height:14px; margin-top:2px; flex:none; border-radius:50%; border:1.5px solid var(--ui-border-strong); box-sizing:border-box; }
.slls-p2f .p2f-cc-cred[aria-checked="true"] .p2f-cc-dot { border:4.5px solid var(--ui-accent); }
.slls-p2f .p2f-cc-cred .tx { display:flex; flex-direction:column; gap:2px; min-width:0; }
.slls-p2f .p2f-cc-cred .tx b { font-size:13.5px; font-weight:600; display:flex; align-items:center; gap:8px; }
.slls-p2f .p2f-cc-cred .tx .s { font-size:12.5px; color:var(--ui-text-secondary); line-height:1.45; }
.slls-p2f .p2f-cc-note, .slls-p2f .p2f-cc-help { display:flex; gap:10px; align-items:flex-start; padding:12px 14px; border-radius:10px; background:var(--ui-bg-secondary); font-size:12.5px; line-height:1.5; color:var(--ui-text-secondary); }
.slls-p2f .p2f-cc-note svg, .slls-p2f .p2f-cc-help svg { width:16px; height:16px; flex:none; margin-top:1px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-cc-note p, .slls-p2f .p2f-cc-help p { margin:0; }
.slls-p2f .p2f-cc-help p + p { margin-top:6px; }
.slls-p2f .p2f-cc-links { display:flex; flex-wrap:wrap; gap:6px 16px; align-items:center; }
.slls-p2f .p2f-cc-unsupported { padding:14px 16px; border:1px solid var(--ui-c-manual-bar, var(--ui-border-strong)); border-radius:10px; background:var(--ui-bg); }
.slls-p2f .p2f-cc-unsupported b { font-size:14px; }
.slls-p2f .p2f-cc-unsupported p { margin:4px 0 0; font-size:13px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-cc-foot { display:flex; align-items:center; gap:8px; flex-wrap:wrap; padding:14px 22px; border-top:1px solid var(--ui-border); background:var(--ui-bg-secondary); }
.slls-p2f .p2f-cc-foot .sp { flex:1; }
.slls-p2f .p2f-cc-foot .slls-p2f-muted { font-size:12.5px; }
.slls-p2f .p2f-cc-offer { display:flex; align-items:center; gap:8px; flex-wrap:wrap; margin:10px 0 0; font-size:12.5px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-cc-offer svg { width:14px; height:14px; }
.slls-p2f .p2f-cpick { display:flex; align-items:center; gap:10px; }
.slls-p2f .p2f-cpick select { flex:1; min-width:0; }
.slls-p2f .p2f-connect-fabric .p2f-fine { padding-left:50px; }
.slls-p2f .p2f-connect-fabric { margin:14px 0; padding:18px 22px; border:1px solid var(--ui-border); border-radius:12px; background:var(--ui-bg); }
.slls-p2f .p2f-connect-fabric .p2f-health-title > svg { width:20px; height:20px; padding:8px; color:var(--ui-accent); background:var(--ui-accent-soft); }
.slls-p2f .p2f-connect-fabric .p2f-health-title h3 { font-size:15px; }
.slls-p2f .p2f-cc-acts { display:flex; gap:8px; flex-wrap:wrap; }
.slls-p2f .p2f-cc a:not(.slls-p2f-btn), .slls-p2f .p2f-connect-fabric a, .slls-p2f [data-testid="history-connections"] a { color:var(--ui-accent); text-decoration:none; }
.slls-p2f .p2f-cc a:not(.slls-p2f-btn):hover, .slls-p2f .p2f-connect-fabric a:hover, .slls-p2f [data-testid="history-connections"] a:hover { text-decoration:underline; }
.slls-p2f .p2f-cc a.slls-p2f-btn { text-decoration:none; display:inline-flex; align-items:center; }
.slls-p2f .p2f-cc-arm { display:flex; flex-direction:column; align-items:flex-start; gap:6px; }
.slls-p2f .p2f-views { margin-top:12px; }
.slls-p2f .p2f-views > .slls-p2f-card { margin:0; }
.slls-p2f .p2f-progsrc { list-style:none; margin:0; padding:0; }
.slls-p2f .p2f-progsrc li { display:grid; grid-template-columns:minmax(120px,1fr) minmax(0,1.6fr) 48px; align-items:center; gap:12px; padding:7px 0; border-bottom:1px solid var(--ui-border); font-size:13px; }
.slls-p2f .p2f-progsrc li:last-child { border-bottom:0; }
.slls-p2f .p2f-progsrc .slls-p2f-link { text-align:left; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f .p2f-progsrc b { text-align:right; font-variant-numeric:tabular-nums; }
.slls-p2f .p2f-where-full { margin-top:16px; }
.slls-p2f .p2f-ready { list-style:none; margin:0 0 8px; padding:0; display:flex; flex-direction:column; gap:12px; }
.slls-p2f .p2f-ready li { display:grid; grid-template-columns:minmax(0,1fr) 44px; grid-template-areas:"l p" "t t" "s s"; gap:4px 8px; font-size:13px; }
.slls-p2f .p2f-ready li > span { grid-area:l; font-weight:600; }
.slls-p2f .p2f-ready li > b { grid-area:p; text-align:right; font-variant-numeric:tabular-nums; }
.slls-p2f .p2f-ready li > .slls-p2f-track { grid-area:t; }
.slls-p2f .p2f-ready li > small { grid-area:s; color:var(--ui-text-secondary); font-size:12px; }
.slls-p2f .p2f-tech { margin-top:16px; padding:0; }
.slls-p2f .p2f-tech > summary { cursor:pointer; list-style:none; display:flex; align-items:center; gap:10px; padding:14px 18px; font-weight:600; }
.slls-p2f .p2f-tech > summary::-webkit-details-marker { display:none; }
.slls-p2f .p2f-tech > summary svg { width:16px; height:16px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-tech > summary .slls-p2f-muted { font-weight:400; font-size:12px; }
.slls-p2f .p2f-tech[open] > summary { border-bottom:1px solid var(--ui-border); }
.slls-p2f .p2f-tech > :not(summary) { margin-left:18px; margin-right:18px; }
.slls-p2f .p2f-tech > :last-child { margin-bottom:16px; }
.slls-p2f .p2f-tech h4 { margin:16px 18px 6px; font-size:13px; }
.slls-p2f .p2f-kv-cols { display:grid; grid-template-columns:repeat(auto-fill, minmax(220px,1fr)); column-gap:24px; list-style:none; padding:0; }
.slls-p2f .p2f-oneline { display:flex; align-items:baseline; flex-wrap:wrap; gap:6px; margin-top:14px; }
.slls-p2f .p2f-oneline > svg { width:14px; height:14px; align-self:center; }
.slls-p2f .p2f-more { display:inline; }
.slls-p2f .p2f-more > summary { display:inline-flex; align-items:center; min-height:24px; cursor:pointer; color:var(--ui-accent); list-style:none; }
.slls-p2f .p2f-more > summary::-webkit-details-marker { display:none; }
.slls-p2f .p2f-more[open] { display:block; width:100%; }
.slls-p2f .p2f-more > p { margin:6px 0 0; }
.slls-p2f .gl-homeask > .slls-p2f-btn { white-space:nowrap; flex:none; }
.slls-p2f .p2f-kindrow .p2f-seg + .p2f-seg { margin-left:6px; }
@container p2f (max-width:860px){.slls-p2f .p2f-plan .p2f-ptree{position:static;max-height:260px;overflow:auto;flex-wrap:nowrap}}
.slls-p2f .p2f-myans { display:flex; flex-direction:column; gap:2px; padding:8px 10px; border-radius:8px; font-size:13px; }
.slls-p2f .p2f-myans .acts { display:flex; gap:12px; font-size:12px; }
.slls-p2f .p2f-plan.insp-inline { grid-template-columns:minmax(0,1fr); }
.slls-p2f .p2f-plan.with-tree.insp-inline { grid-template-columns:200px minmax(0,1fr); }
.slls-p2f .p2f-plan.insp-inline .gl-objmain { grid-row:auto; }
.slls-p2f .p2f-plan.insp-inline .p2f-ptree { grid-row:auto; }
/* In the list flow the page scrolls, so the inspector never scrolls or clips on its own. */
.slls-p2f .p2f-plan.insp-inline .gl-olist > .p2f-insp, .slls-p2f .gl-olist > .p2f-insp { position:static; width:auto; margin:6px 8px 12px; max-height:none; overflow:visible; overscroll-behavior:contain; box-shadow:var(--ui-shadow-md); border:1px solid var(--ui-accent); background:var(--ui-bg); }
.slls-p2f .gl-olist > .p2f-insp:focus { outline:none; }
.slls-p2f .gl-olist > .p2f-insp:focus-visible { outline:2px solid var(--ui-accent); outline-offset:2px; }
@container p2f (max-width:860px){ .slls-p2f .p2f-plan.with-tree.insp-inline { grid-template-columns:minmax(0,1fr); } }
.slls-p2f .p2f-insp { scroll-margin-top:72px; }
.slls-p2f .p2f-qrecpill.guess { background:var(--ui-bg-secondary); color:var(--ui-text-secondary); border:1px dashed var(--ui-border-strong); }
"""

_WIDGET_CSS = """
.slls-p2f { __LIGHT_THEME__
    width:100%; max-width:1240px; min-height:560px; margin:auto; overflow:hidden; overflow:clip;
    border:1px solid var(--ui-border); border-radius:12px; background:var(--ui-bg);
    color:var(--ui-text); box-shadow:var(--ui-shadow-sm);
    font-family:-apple-system,BlinkMacSystemFont,"SF Pro Text","Helvetica Neue",Helvetica,Arial,sans-serif;
    font-size:13px; -webkit-font-smoothing:antialiased; -moz-osx-font-smoothing:grayscale;
}
.slls-p2f.slls-p2f-dark { __DARK_THEME__ color-scheme:dark; }
@media (prefers-color-scheme:dark) { .slls-p2f.slls-p2f-auto { __DARK_THEME__ color-scheme:dark; } }
.slls-p2f * { box-sizing:border-box; }
.slls-p2f button, .slls-p2f input, .slls-p2f select { font:inherit; }
.slls-p2f-header { display:flex; align-items:center; gap:12px; padding:16px 20px; border-bottom:1px solid var(--ui-border); }
.slls-p2f-mark { width:36px; height:36px; border-radius:8px; display:flex; align-items:center; justify-content:center; background:var(--ui-bg-secondary); color:var(--ui-accent); }
.slls-p2f-mark svg { width:19px; height:19px; }
.slls-p2f-heading { min-width:0; margin-right:auto; }
.slls-p2f-title { margin:0; font-size:20px; line-height:1.2; font-weight:650; }
.slls-p2f-subtitle { margin-top:3px; font-size:12.5px; color:var(--ui-text-secondary); overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f-body { padding:18px 20px; }
.slls-p2f-pane { display:none; }
.slls-p2f-pane.active { display:block; }
.slls-p2f-grid { display:grid; grid-template-columns:minmax(0,1fr) minmax(0,1fr); gap:16px; align-items:start; }
.slls-p2f-card { border:1px solid var(--ui-border); border-radius:8px; background:var(--ui-bg-tertiary); padding:16px; margin-bottom:16px; }
.slls-p2f-card-head { display:flex; align-items:center; gap:8px; margin-bottom:12px; }
.slls-p2f-card-title { margin:0; margin-right:auto; font-size:14px; font-weight:650; }
.slls-p2f-card-head svg { width:16px; height:16px; color:var(--ui-text-secondary); }
.slls-p2f-hint { color:var(--ui-text-secondary); font-size:12.5px; line-height:1.5; margin:0 0 12px; }
.slls-p2f-field { display:flex; flex-direction:column; gap:5px; margin-bottom:12px; }
.slls-p2f-field > span { font-size:12px; font-weight:600; color:var(--ui-text-secondary); }
.slls-p2f-input { width:100%; min-height:36px; padding:7px 10px; border:1px solid var(--ui-border-strong); border-radius:8px; background:var(--ui-bg); color:var(--ui-text); outline:none; }
.slls-p2f-input:focus { border-color:var(--ui-accent); box-shadow:0 0 0 3px var(--ui-accent-soft); }
.slls-p2f-row { display:flex; gap:8px; align-items:center; }
.slls-p2f-row > .slls-ss { flex:1; min-width:0; }
.slls-p2f-segment { display:inline-flex; align-self:flex-start; border:1px solid var(--ui-border-strong); border-radius:8px; overflow:hidden; }
.slls-p2f-segment button { border:0; padding:7px 12px; background:var(--ui-bg); color:var(--ui-text-secondary); cursor:pointer; }
.slls-p2f-segment button.active { background:var(--ui-accent-soft); color:var(--ui-accent); font-weight:600; }
.slls-p2f-btn { display:inline-flex; align-items:center; gap:7px; min-height:34px; padding:7px 14px; border:1px solid var(--ui-border-strong); border-radius:8px; background:var(--ui-bg); color:var(--ui-text); cursor:pointer; }
.slls-p2f-btn:hover:not(:disabled) { background:var(--ui-bg-hover); }
.slls-p2f-btn.primary { background:var(--ui-accent); border-color:var(--ui-accent); color:var(--ui-on-accent); font-weight:600; }
.slls-p2f-btn.primary:hover:not(:disabled) { background:var(--ui-accent-hover); }
.slls-p2f-btn:disabled { opacity:.5; cursor:not-allowed; }
.slls-p2f-btn svg { width:15px; height:15px; }
.slls-p2f-facts { display:grid; grid-template-columns:minmax(96px,max-content) minmax(0,1fr); gap:8px 16px; margin:0; align-items:baseline; }
.slls-p2f-facts .p2f-fr { display:contents; }
.slls-p2f-facts .p2f-fk { color:var(--ui-text-secondary); font-size:12px; white-space:nowrap; }
.slls-p2f-facts .p2f-fv { min-width:0; overflow-wrap:anywhere; font-size:13px; }
.slls-p2f .p2f-exps { margin-top:12px; display:flex; flex-wrap:wrap; gap:6px; align-items:center; }
.slls-p2f .p2f-connsum { display:flex; align-items:center; gap:10px; padding:12px 16px; margin-bottom:16px; border:1px solid var(--ui-border); border-radius:12px; background:var(--ui-bg-secondary); font-size:13px; }
.slls-p2f .p2f-connsum > svg { width:16px; height:16px; color:var(--ui-accent); flex:none; }
.slls-p2f .p2f-connsum .sp { flex:1; }
.slls-p2f .p2f-conn-collapsed .p2f-connform { display:none; }
.slls-p2f .p2f-conn-collapsed .slls-p2f-grid { grid-template-columns:minmax(0,1fr); }
.slls-p2f .p2f-auth { display:flex; flex-wrap:wrap; gap:3px; padding:4px; background:var(--ui-bg-secondary); border:1px solid var(--ui-border); border-radius:8px; }
.slls-p2f .p2f-auth button { flex:1 1 125px; padding:8px 10px; border:0; border-radius:6px; background:transparent; color:var(--ui-text-secondary); font:inherit; font-size:12px; cursor:pointer; }
.slls-p2f .p2f-auth button.active { background:var(--ui-bg); color:var(--ui-text); box-shadow:var(--ui-elev-1); font-weight:600; }
.slls-p2f [data-testid="purview-sign-in-choice"] .slls-p2f-row { flex-wrap:wrap; }
.slls-p2f [data-testid="purview-sign-in-choice"] .slls-p2f-btn { flex-shrink:0; white-space:nowrap; }
@container p2f (max-width:1000px) {
    .slls-p2f [data-connect-box] > .slls-p2f-grid { grid-template-columns:minmax(0,1fr); }
}
.slls-p2f .p2f-connect-health { padding:22px; border:1px solid var(--ui-border); border-radius:12px; background:var(--ui-bg); }
.slls-p2f .p2f-health-title { display:flex; align-items:center; gap:14px; flex-wrap:wrap; }
.slls-p2f .p2f-health-title > svg { width:28px; height:28px; padding:8px; box-sizing:content-box; border-radius:12px; color:var(--ui-c-done-fg); background:var(--ui-c-done-bg); }
.slls-p2f .p2f-health-title > div { flex:1; min-width:180px; }
.slls-p2f .p2f-health-title h3 { margin:0; font-size:18px; font-weight:650; }
.slls-p2f .p2f-health-title p { margin:4px 0 0; color:var(--ui-text-secondary); font-size:13px; }
.slls-p2f .p2f-health-facts { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:18px 24px; margin:22px 0 16px; padding-top:18px; border-top:1px solid var(--ui-border); }
.slls-p2f .p2f-health-facts span,.slls-p2f .p2f-health-facts b { display:block; overflow-wrap:anywhere; }
.slls-p2f .p2f-health-facts span { font-size:12px; color:var(--ui-text-secondary); margin-bottom:5px; }
.slls-p2f .p2f-health-facts b { font-size:14px; font-weight:600; }
.slls-p2f .p2f-checklist,.slls-p2f .p2f-approval-sources,.slls-p2f .p2f-closeout-checks,.slls-p2f .p2f-continuity-list,.slls-p2f .p2f-landing-list { list-style:none; margin:0; padding:0; }
.slls-p2f .p2f-checklist li { display:flex; align-items:flex-start; gap:12px; padding:14px 0; border-bottom:1px solid var(--ui-border); }
.slls-p2f .p2f-checklist li:last-child,.slls-p2f .p2f-landing-list li:last-child { border-bottom:0; }
.slls-p2f .p2f-checklist li > svg { flex:none; width:19px; height:19px; margin-top:1px; color:var(--ui-c-needs-fg); }
.slls-p2f .p2f-checklist li[data-tone=done] > svg { color:var(--ui-c-done-fg); }
.slls-p2f .p2f-checklist li[data-tone=needs] > svg { color:var(--ui-danger-text); }
.slls-p2f .p2f-checklist li > div { flex:1; min-width:0; }
.slls-p2f .p2f-checklist b { font-size:14px; font-weight:600; }
.slls-p2f .p2f-checklist p { margin:4px 0; color:var(--ui-text-secondary); font-size:13px; overflow-wrap:anywhere; }
.slls-p2f .p2f-checklist .p2f-more { margin:4px 0 0; font-size:12px; }
.slls-p2f .p2f-approval-sources li { display:flex; align-items:center; gap:12px; padding:10px 0; border-bottom:1px solid var(--ui-border); }
.slls-p2f .p2f-approval-sources li > div { flex:1; min-width:0; }
.slls-p2f .p2f-approval-sources .slls-p2f-link { text-align:left; color:var(--ui-text); font-size:14px; }
.slls-p2f .p2f-approval-sources small { display:block; color:var(--ui-text-secondary); font-size:12px; line-height:1.5; margin-top:4px; overflow-wrap:anywhere; }
.slls-p2f .p2f-run-stages { display:flex; list-style:none; padding:12px 0; margin:8px 0; gap:10px; }
.slls-p2f .p2f-run-stages li { display:flex; align-items:center; gap:7px; color:var(--ui-text-secondary); flex:1; font-size:13px; }
.slls-p2f .p2f-run-stages li > span { display:grid; place-items:center; width:24px; height:24px; border-radius:50%; background:var(--ui-bg-secondary); border:1px solid var(--ui-border); flex:none; font-size:12px; }
.slls-p2f .p2f-run-stages svg { width:13px; height:13px; }
.slls-p2f .p2f-run-stages [data-tone=done] > span { background:var(--ui-c-done-bg); color:var(--ui-c-done-fg); border-color:transparent; }
.slls-p2f .p2f-run-stages [data-tone=active] { color:var(--ui-accent); font-weight:600; }
.slls-p2f .p2f-run-stages [data-tone=active] > span { background:var(--ui-accent-soft); border-color:var(--ui-accent); }
.slls-p2f .p2f-thisrun { margin-top:18px; border-top:1px solid var(--ui-border); padding-top:14px; }
.slls-p2f .p2f-thisrun h4 { margin:0 0 10px; font-size:13px; font-weight:600; }
.slls-p2f .p2f-result-grid { display:grid; grid-template-columns:repeat(3,minmax(0,1fr)); gap:8px; }
.slls-p2f .p2f-result-grid > div { padding:12px; border-radius:8px; background:var(--ui-bg-secondary); }
.slls-p2f .p2f-result-grid b { display:block; font-size:24px; font-weight:650; font-variant-numeric:tabular-nums; }
.slls-p2f .p2f-result-grid span { display:block; font-size:12px; margin-top:3px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-result-grid [data-tone=done] b { color:var(--ui-c-done-fg); }
.slls-p2f .p2f-result-grid [data-tone=needs] b { color:var(--ui-c-blocked-fg); }
.slls-p2f .p2f-result-grid [data-tone=manual] b { color:var(--ui-c-needs-fg); }
.slls-p2f .p2f-result-actor { display:block; max-width:18ch; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }
.slls-p2f .p2f-att li > svg { width:16px; height:16px; flex:none; color:var(--ui-c-needs-fg); }
.slls-p2f .p2f-landing-list li { display:flex; align-items:flex-start; justify-content:space-between; gap:16px; padding:12px 0; border-bottom:1px solid var(--ui-border); }
.slls-p2f .p2f-landing-list b { font-size:14px; font-weight:600; }
.slls-p2f .p2f-landing-list p { font-size:13px; margin:4px 0; color:var(--ui-text-secondary); }
.slls-p2f .p2f-landing-list small { font-size:12px; color:var(--ui-text-tertiary); }
.slls-p2f .p2f-verify-grid { display:grid; grid-template-columns:minmax(0,.8fr) minmax(0,1.2fr); gap:16px; align-items:start; }
.slls-p2f .p2f-verify-grid > * { min-width:0; }
.slls-p2f .p2f-verify-intro { display:flex; gap:12px; align-items:center; margin-bottom:20px; padding:16px 18px; border:1px solid var(--ui-border); border-radius:12px; background:var(--ui-bg-secondary); }
.slls-p2f .p2f-verify-intro > svg { flex:none; width:23px; height:23px; color:var(--ui-accent); }
.slls-p2f .p2f-verify-intro > div { flex:1; }
.slls-p2f .p2f-verify-intro p { margin:4px 0 0; font-size:13px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-closeout-counts { display:grid; grid-template-columns:repeat(auto-fit,minmax(105px,1fr)); gap:10px; }
.slls-p2f .p2f-closeout-counts > div { padding:12px; background:var(--ui-bg-secondary); border-radius:8px; }
.slls-p2f .p2f-closeout-counts b { display:block; font-size:24px; font-weight:650; font-variant-numeric:tabular-nums; }
.slls-p2f .p2f-closeout-counts span { display:block; margin-top:5px; font-size:12px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-closeout-counts [data-tone=good] b { color:var(--ui-c-done-fg); }
.slls-p2f .p2f-closeout-counts [data-tone=warn] b { color:var(--ui-c-needs-fg); }
.slls-p2f .p2f-closeout-counts [data-tone=bad] b { color:var(--ui-danger-text); }
.slls-p2f .p2f-gate { display:flex; align-items:baseline; gap:8px; flex-wrap:wrap; font-size:13px; }
.slls-p2f .p2f-gate > span:last-child { flex:1 1 200px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-closeout-checks li { display:flex; align-items:center; gap:9px; padding:9px 0; border-bottom:1px solid var(--ui-border); font-size:13px; }
.slls-p2f .p2f-closeout-checks li > span:first-of-type { flex:1; }
.slls-p2f .p2f-closeout-checks svg { width:15px; height:15px; color:var(--ui-text-secondary); flex:none; }
.slls-p2f .p2f-stale { display:flex; gap:10px; border:1px solid var(--ui-c-needs-bar); border-radius:8px; padding:14px; margin-bottom:16px; background:var(--ui-c-needs-bg); color:var(--ui-c-needs-fg); }
.slls-p2f .p2f-stale > svg { width:20px; height:20px; flex:none; }
.slls-p2f .p2f-stale p { margin:4px 0 0; font-size:13px; }
.slls-p2f .p2f-export-group { display:flex; flex-wrap:wrap; align-items:center; gap:8px; padding-top:16px; margin-top:16px; border-top:1px solid var(--ui-border); }
.slls-p2f .p2f-export-group > span { font-size:12px; color:var(--ui-text-secondary); margin-right:4px; }
.slls-p2f .p2f-continuity-list { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:12px; }
.slls-p2f .p2f-continuity-list > li { padding:16px; border:1px solid var(--ui-border); border-radius:8px; min-width:0; }
.slls-p2f .p2f-continuity-list .p2f-card-row { align-items:flex-start; font-size:14px; }
.slls-p2f .p2f-continuity-list p { font-size:13px; overflow-wrap:anywhere; }
.slls-p2f .p2f-evidence-fields { display:grid; grid-template-columns:1fr; gap:10px; margin-top:12px; }
.slls-p2f .p2f-evidence-fields label { display:grid; gap:5px; font-size:12px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-evidence-fields button { justify-self:start; }
.slls-p2f .p2f-verify-source { margin:16px 0; }
.slls-p2f .p2f-history-event { flex:1; min-width:0; padding:14px 16px; border:1px solid var(--ui-border); border-radius:8px; background:var(--ui-bg); }
.slls-p2f .p2f-history-event p { margin:6px 0; color:var(--ui-text-secondary); font-size:13px; overflow-wrap:anywhere; }
.slls-p2f .p2f-history-event header { display:flex; align-items:baseline; gap:12px; justify-content:space-between; flex-wrap:wrap; }
.slls-p2f .p2f-history-event footer { display:flex; gap:12px; align-items:center; flex-wrap:wrap; font-size:12px; color:var(--ui-text-secondary); }
.slls-p2f [data-testid=history-timeline] { margin-top:8px; }
.slls-p2f [data-testid=history-timeline] > li { padding-bottom:12px; }
.slls-p2f [data-testid=history-timeline] .p2f-tl-dot { margin-top:20px; }
.slls-p2f .p2f-history-changes th:nth-child(2) { width:38%; }
.slls-p2f .p2f-history-changes td:nth-child(4) { min-width:125px; }
.slls-p2f .p2f-history-changes .p2f-more { margin:7px 0 0; font-size:12px; }
.slls-p2f .p2f-history-changes .p2f-more p { margin:6px 0; }
.slls-p2f [data-testid=connect-tech] { margin:12px 0 18px; font-size:12px; }
.slls-p2f .p2f-permissions { display:grid; grid-template-columns:minmax(0,1fr) auto; align-items:start; border:1px solid var(--ui-border); border-radius:12px; background:var(--ui-bg); margin:0 0 16px; }
.slls-p2f .p2f-permissions > button { margin:16px; }
.slls-p2f .p2f-permissions > details { min-width:0; }
.slls-p2f .p2f-permissions > details > summary { display:flex; align-items:center; gap:10px; padding:18px 20px; cursor:pointer; font-size:14px; }
.slls-p2f .p2f-permissions summary > svg { width:18px; height:18px; flex:none; color:var(--ui-accent); }
.slls-p2f .p2f-permissions summary small { display:block; font-size:12px; color:var(--ui-text-secondary); margin-top:4px; font-weight:400; }
.slls-p2f .p2f-permissions > details > summary::after { content:"Show"; margin-left:auto; color:var(--ui-accent); font-size:12px; }
.slls-p2f .p2f-permissions > details[open] > summary::after { content:"Hide"; }
.slls-p2f .p2f-permission-body { padding:0 20px 16px; }
.slls-p2f [data-run-manual] { width:17px; height:17px; margin:3px 0 0; flex:none; accent-color:var(--ui-accent); cursor:pointer; }
.slls-p2f [data-run-manual]:disabled { cursor:wait; }
.slls-p2f .p2f-mlist > li > svg { width:17px; height:17px; flex:none; margin-top:3px; color:var(--ui-c-guided-fg); }
.slls-p2f .p2f-manual-steps { margin-top:10px; }
.slls-p2f .p2f-manual-steps .slls-p2f-check { align-items:flex-start; margin:9px 0; font-size:13px; }
.slls-p2f [data-run-manual-step] { width:16px; height:16px; flex:none; margin-top:2px; accent-color:var(--ui-accent); cursor:pointer; }
.slls-p2f .p2f-verify-work td.c-who, .slls-p2f .p2f-verify-work td.c-wave { white-space:nowrap; overflow-wrap:normal; }
.slls-p2f .p2f-learn { margin:4px 0 0; }
.slls-p2f .p2f-learn > summary { font-size:12px; padding:2px 0; }
.slls-p2f .p2f-readylist .slls-p2f-table td { vertical-align:middle; white-space:nowrap; }
.slls-p2f .p2f-readylist td.ob { width:100%; max-width:0; }
.slls-p2f .p2f-readylist td.ck { width:28px; }
.slls-p2f .p2f-readylist .gl-objline { max-width:100%; overflow:hidden; }
.slls-p2f .p2f-readylist .gl-objline > span:last-child { overflow:hidden; text-overflow:ellipsis; white-space:nowrap; min-width:0; }
.slls-p2f .p2f-readylist .gl-objline .nm { max-width:45%; }
.slls-p2f .p2f-rrow-open { all:unset; display:block; max-width:100%; cursor:pointer; border-radius:6px; }
.slls-p2f .p2f-rrow-open:hover .nm { color:var(--ui-accent); text-decoration:underline; }
.slls-p2f .p2f-rrow-open:focus-visible { outline:2px solid var(--ui-accent); outline-offset:2px; }
.slls-p2f .p2f-rrow.on > td { background:var(--ui-accent-soft); }
.slls-p2f .p2f-readylist td.by .slls-p2f-pill { vertical-align:middle; }
.slls-p2f .p2f-readywrap { margin-top:8px; }
.slls-p2f .p2f-readywrap.with-detail .p2f-readylist :is(td.kd, td.by, th:nth-child(3), th:nth-child(4)) { display:none; }
.slls-p2f .p2f-hnotice { display:inline-flex; align-items:center; gap:5px; height:28px; padding:0 10px; border-radius:14px; border:1px solid var(--ui-accent); background:var(--ui-accent-soft); color:var(--ui-accent); font:inherit; font-size:12px; cursor:pointer; }
.slls-p2f .p2f-hnotice[hidden] { display:none; }
.slls-p2f .p2f-hnotice svg { width:14px; height:14px; }
.slls-p2f .p2f-hnotice:focus-visible { outline:2px solid var(--ui-accent); outline-offset:2px; }
.slls-p2f .p2f-audit-details { margin:20px 0; }
.slls-p2f .p2f-audit-details > summary { padding:14px 0; font-size:14px; font-weight:600; }
.slls-p2f .p2f-checklist .ui-chip { flex:none; }
@container p2f (max-width:1000px) {
    .slls-p2f .p2f-verify-grid { grid-template-columns:1fr; }
    .slls-p2f .p2f-verify-grid > .slls-p2f-card { margin-bottom:0; }
    .slls-p2f .p2f-verify-grid { margin-bottom:16px; }
    .slls-p2f .p2f-verify-work td.c-wave { display:none; }
    .slls-p2f .p2f-verify-work th:nth-child(3) { display:none; }
    .slls-p2f .p2f-readylist td.by, .slls-p2f .p2f-readylist th:nth-child(4) { display:none; }
}
@container p2f (max-width:650px) {
    .slls-p2f .p2f-health-facts,.slls-p2f .p2f-continuity-list { grid-template-columns:1fr; }
    .slls-p2f .p2f-checklist li { flex-wrap:wrap; }
    .slls-p2f .p2f-checklist li > .ui-chip { margin-left:31px; }
    .slls-p2f .p2f-verify-intro { flex-wrap:wrap; }
}
.slls-p2f-mono { font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace; font-size:12px; }
.slls-p2f-pill { display:inline-flex; align-items:center; gap:4px; padding:2px 8px; border-radius:999px; font-size:11.5px; font-weight:600; white-space:nowrap; border:1px solid var(--ui-border); background:var(--ui-bg-secondary); color:var(--ui-text-secondary); }
.slls-p2f-pill.good { background:var(--ui-accent-soft); border-color:transparent; color:var(--ui-accent); }
.slls-p2f-pill.bad { background:var(--ui-danger-bg); border-color:var(--ui-danger-border); color:var(--ui-danger-text); }
.slls-p2f-pill.warn { background:transparent; border-style:dashed; border-color:var(--ui-text-tertiary); color:var(--ui-text); }
.slls-p2f-pill.d-execute { background:var(--ui-accent-soft); border-color:transparent; color:var(--ui-accent); }
.slls-p2f-pill.d-guided { background:transparent; border:1px dashed var(--ui-accent); color:var(--ui-accent); }
.slls-p2f-pill.d-preserve { background:var(--ui-bg-secondary); color:var(--ui-text-secondary); }
.slls-p2f-pill.d-gap { background:var(--ui-danger-bg); border-color:var(--ui-danger-border); color:var(--ui-danger-text); }
.slls-p2f-pill.d-stretch { background:transparent; border:1px dotted var(--ui-text-tertiary); color:var(--ui-text-secondary); }
.slls-p2f-banner { display:flex; gap:10px; align-items:flex-start; padding:11px 14px; border-radius:8px; margin-bottom:14px; border:1px solid var(--ui-border); background:var(--ui-bg-secondary); line-height:1.5; }
.slls-p2f-banner svg { width:16px; height:16px; flex:0 0 auto; margin-top:2px; }
.slls-p2f-banner.error { background:var(--ui-danger-bg); border-color:var(--ui-danger-border); color:var(--ui-danger-text); }
.slls-p2f-banner.success { background:var(--ui-accent-soft); border-color:transparent; }
.slls-p2f-banner.warn { background:var(--ui-warning-bg); border-color:transparent; color:var(--ui-warning-text); }
.slls-p2f-cards { display:grid; grid-template-columns:repeat(5,minmax(0,1fr)); gap:10px; margin-bottom:16px; }
.slls-p2f-stat { border:1px solid var(--ui-border); border-radius:8px; padding:12px 14px; background:var(--ui-bg); }
.slls-p2f-stat-label { font-size:12px; color:var(--ui-text-secondary); display:flex; align-items:center; gap:6px; }
.slls-p2f-stat-value { font-size:24px; font-weight:650; margin-top:4px; font-variant-numeric:tabular-nums; }
.slls-p2f-stat-sub { font-size:11.5px; color:var(--ui-text-tertiary); margin-top:2px; }
.slls-p2f-tablewrap { overflow:auto; max-height:420px; border:1px solid var(--ui-border); border-radius:8px; background:var(--ui-bg); }
.slls-p2f-table { width:100%; border-collapse:collapse; font-size:12.5px; }
.slls-p2f-table th { position:sticky; top:0; z-index:1; text-align:left; padding:8px 10px; background:var(--ui-bg-secondary); color:var(--ui-text-secondary); font-weight:600; border-bottom:1px solid var(--ui-border); white-space:nowrap; }
.slls-p2f-table td { padding:7px 10px; border-bottom:1px solid var(--ui-border); vertical-align:top; overflow-wrap:anywhere; }
.slls-p2f-table td.num { text-align:right; font-variant-numeric:tabular-nums; white-space:nowrap; }
.slls-p2f-table tr:last-child td { border-bottom:0; }
.slls-p2f-muted { color:var(--ui-text-tertiary); }
.slls-p2f-toolbar { display:flex; gap:8px; align-items:center; margin-bottom:10px; flex-wrap:wrap; }
.slls-p2f-search { position:relative; flex:1; min-width:200px; }
.slls-p2f-search svg { position:absolute; left:10px; top:10px; width:15px; height:15px; color:var(--ui-text-tertiary); }
.slls-p2f-search input { padding-left:32px; }
.slls-p2f-progress { margin:12px 0; }
.slls-p2f-hero { display:flex; align-items:center; gap:16px; padding:12px 16px; margin-bottom:12px; border:1px solid var(--ui-border); border-radius:10px; background:var(--ui-bg-primary); }
.slls-p2f-hero-n { font-size:34px; font-weight:600; font-variant-numeric:tabular-nums; line-height:1; min-width:64px; text-align:right; }
.slls-p2f-hero-text { flex:1; min-width:0; }
.slls-p2f-hero-text .slls-p2f-track { margin-top:8px; }
.slls-p2f-wl { --ui-fg-primary:var(--ui-text); --ui-fg-secondary:var(--ui-text-secondary); --ui-accent-bg:var(--ui-accent-soft); }
.slls-p2f-wl { display:grid; grid-template-columns:270px minmax(0,1fr); gap:16px; align-items:start; }
.slls-p2f-wl.with-side { grid-template-columns:270px minmax(0,1fr) minmax(300px,380px); }
.slls-p2f-wl-rail { max-height:calc(100vh - 250px); min-height:320px; overflow:auto; border:1px solid var(--ui-border); border-radius:10px; padding:6px; background:var(--ui-bg-primary); }
.slls-p2f-wl-stage { font-size:11px; letter-spacing:.06em; text-transform:uppercase; color:var(--ui-fg-secondary); padding:10px 8px 4px; }
.slls-p2f-wl-row { display:flex; width:100%; justify-content:space-between; gap:8px; text-align:left; border:0; background:none; font:inherit; color:inherit; padding:6px 8px; border-radius:6px; cursor:pointer; }
.slls-p2f-wl-row span:first-child { overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f-wl-row .n { color:var(--ui-text); font-variant-numeric:tabular-nums; }
.slls-p2f-wl-row:hover { background:var(--ui-bg-secondary); }
.slls-p2f-wl-row[aria-current="true"] { background:var(--ui-accent-bg, rgba(0,120,212,.12)); font-weight:600; }
.slls-p2f-wl-card h2 { margin:2px 0 4px; font-size:20px; line-height:1.25; }
.slls-p2f-wl-eyebrow { font-size:12px; color:var(--ui-fg-secondary); }
.slls-p2f-rec { display:flex; gap:12px; align-items:flex-start; border:1px solid var(--ui-accent); border-radius:10px; padding:12px 14px; margin:12px 0; background:var(--ui-accent-bg, rgba(0,120,212,.08)); }
.slls-p2f-rec.none { border-color:var(--ui-border); background:var(--ui-bg-secondary); }
.slls-p2f-rec .slls-p2f-muted, .slls-p2f-rec .why { color:var(--ui-text); }
.slls-p2f-rec .slls-p2f-pill { background:var(--ui-bg); color:var(--ui-text); border:1px solid var(--ui-border); }
.slls-p2f-wl-row.active .n, .slls-p2f-wl-row[aria-current] .n { color:var(--ui-text); }
.slls-p2f-rec .why { color:var(--ui-text); margin-top:4px; }
.slls-p2f-conn { display:flex; width:100%; gap:8px; align-items:center; text-align:left; font:inherit; color:inherit; background:none; border:1px solid var(--ui-border); border-radius:6px; padding:6px 8px; margin-top:4px; cursor:pointer; }
.slls-p2f-conn:hover { background:var(--ui-bg-secondary); }
.slls-p2f-conn[aria-pressed="true"] { border-color:var(--ui-accent, #0078d4); background:var(--ui-accent-bg, rgba(0,120,212,.12)); }
.slls-p2f-conn .nm { flex:1; min-width:0; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f-wl-actions { display:flex; gap:8px; align-items:center; flex-wrap:wrap; margin-top:12px; }
.slls-p2f-wl-sub { margin-top:12px; padding:10px 12px; border:1px solid var(--ui-border); border-radius:8px; }
.slls-p2f-wl-sub .slls-p2f-wl-h { margin:0 0 6px; font-size:12px; text-transform:uppercase; letter-spacing:.05em; color:var(--ui-fg-secondary); }
.slls-p2f-path { display:flex; gap:6px; align-items:center; flex-wrap:wrap; }
.slls-p2f-sharebar { height:6px; border-radius:3px; background:var(--ui-bg-tertiary, var(--ui-border)); overflow:hidden; margin:2px 0 8px; }
.slls-p2f-sharebar .slls-p2f-fill { height:100%; background:var(--ui-accent); }
.slls-p2f-chips { display:flex; flex-wrap:wrap; gap:6px; margin-bottom:8px; }
.slls-p2f-chip.warn { border-color:var(--ui-warn, #b07a00); }
.slls-p2f-track { height:8px; border-radius:999px; background:var(--ui-bg-secondary); border:1px solid var(--ui-border); overflow:hidden; }
.slls-p2f-fill { height:100%; background:var(--ui-accent); transition:width .3s cubic-bezier(.4,0,.2,1); }
.slls-p2f-progress-label { margin-top:6px; font-size:12px; color:var(--ui-text-secondary); }
.slls-p2f-empty { padding:26px; text-align:center; color:var(--ui-text-tertiary); }
.slls-p2f-attribution { padding:0 20px 14px; }
.slls-p2f-note { margin-top:5px; font-size:12px; line-height:1.45; color:var(--ui-text-secondary); }
.slls-p2f-note.bad { color:var(--ui-danger-text); }
.slls-p2f-note.warn { color:var(--ui-text); font-style:italic; }
.slls-p2f-inline { margin-top:7px; }
.slls-p2f-check { display:flex; gap:6px; align-items:flex-start; margin:3px 0; font-size:12px; line-height:1.4; color:var(--ui-text-secondary); }
.slls-p2f-check input { margin-top:2px; }
details.slls-p2f-inline > summary { cursor:pointer; font-size:12px; color:var(--ui-accent); }
select.slls-p2f-inline, button.slls-p2f-inline { max-width:100%; }
.slls-p2f-table input[type=checkbox] { width:16px; height:16px; accent-color:var(--ui-accent); }
.slls-p2f .slls-p2f-attribution .sl-attribution { margin:0; padding:0; }
.slls-p2f-decide { display:grid; grid-template-columns:190px minmax(0,1fr); gap:16px; align-items:start; }
.slls-p2f-decide.with-detail { grid-template-columns:190px minmax(0,1fr) minmax(300px,400px); }
.slls-p2f-rail { display:flex; flex-direction:column; gap:2px; }
.slls-p2f-queue { display:flex; align-items:center; gap:8px; padding:8px 10px; border-radius:8px; border:0; background:transparent; color:var(--ui-text); cursor:pointer; text-align:left; }
.slls-p2f-queue:hover { background:var(--ui-bg-hover); }
.slls-p2f-queue.active { background:var(--ui-accent-soft); color:var(--ui-accent); font-weight:600; }
.slls-p2f-queue .n { margin-left:auto; font-size:12px; font-variant-numeric:tabular-nums; color:var(--ui-text-secondary); }
.slls-p2f-queue.active .n { color:var(--ui-accent); }
.slls-p2f-facet { width:auto !important; min-height:30px; padding:4px 8px; font-size:12px; max-width:220px; }
.slls-p2f-chip { display:inline-flex; align-items:center; gap:5px; padding:3px 10px; border-radius:999px; font-size:12px; border:1px solid var(--ui-border-strong); background:var(--ui-bg); color:var(--ui-text); cursor:pointer; }
.slls-p2f-chip.on { background:var(--ui-accent-soft); border-color:transparent; color:var(--ui-accent); font-weight:600; }
.slls-p2f-link { background:none; border:0; padding:0; color:var(--ui-accent); cursor:pointer; text-align:left; }
.slls-p2f-link:hover { text-decoration:underline; }
.slls-p2f-badge { display:inline-flex; align-items:center; gap:4px; padding:1px 8px; border-radius:999px; font-size:11.5px; font-weight:600; border:1px dashed var(--ui-accent); background:transparent; color:var(--ui-accent); cursor:pointer; }
.slls-p2f-badge svg { width:12px; height:12px; }
.slls-p2f-bulk { position:sticky; top:0; z-index:2; display:flex; gap:8px; align-items:center; flex-wrap:wrap; padding:8px 12px; margin-bottom:10px; border-radius:8px; background:var(--ui-accent-soft); }
.slls-p2f-group { border:1px solid var(--ui-border); border-radius:8px; background:var(--ui-bg); margin-bottom:10px; }
.slls-p2f-ghead { display:flex; gap:10px; align-items:flex-start; padding:10px 12px; }
.slls-p2f-gtitle { min-width:0; flex:1; }
.slls-p2f-gtitle .slls-p2f-muted { font-size:12px; margin-top:2px; }
.slls-p2f-gacts { display:flex; gap:6px; flex-wrap:wrap; justify-content:flex-end; }
.slls-p2f-gacts .slls-p2f-btn { min-height:28px; padding:4px 10px; font-size:12px; white-space:nowrap; }
.slls-p2f-caret { border:0; background:none; cursor:pointer; color:var(--ui-text); width:24px; height:24px; padding:0; display:inline-grid; place-items:center; border-radius:6px; flex:none; }
.slls-p2f-caret:hover { background:var(--ui-bg-secondary); }
.slls-p2f-sub { border-top:1px solid var(--ui-border); }
.slls-p2f-sub > .slls-p2f-ghead { padding-left:34px; }
.slls-p2f-items { padding:0 12px 10px 34px; }
.slls-p2f-groupform { padding:0 12px 10px 34px; display:flex; flex-direction:column; gap:6px; }
.slls-p2f-table tr.sel td { background:var(--ui-accent-soft); }
.slls-p2f-table .slls-p2f-btn { white-space:nowrap; }
.slls-p2f-connectbox > summary { cursor:pointer; color:var(--ui-text-secondary); margin:4px 0 12px; font-weight:600; }
.slls-p2f-crumbs { display:flex; gap:6px; align-items:center; flex-wrap:wrap; font-size:12.5px; margin-bottom:10px; color:var(--ui-text-secondary); }
.slls-p2f-railhead { margin:12px 10px 4px; font-size:11px; text-transform:uppercase; letter-spacing:.04em; color:var(--ui-text-tertiary); }
.slls-p2f-rules { display:flex; gap:8px; flex-wrap:wrap; align-items:center; margin-bottom:10px; }
.slls-p2f-rule { font-size:12px; padding:4px 8px; border:1px solid var(--ui-border); border-radius:8px; background:var(--ui-bg-secondary); }
.slls-p2f-detail { border:1px solid var(--ui-border); border-radius:8px; background:var(--ui-bg); padding:12px 14px; position:sticky; top:0; max-height:80vh; overflow:auto; }
.slls-p2f .gl-dh h3.nm { margin:0; } .slls-p2f .slls-p2f-dtitle { margin:0 auto 0 0; font-size:inherit; font-weight:600; }
.slls-p2f-dsec { border-top:1px solid var(--ui-border); margin-top:10px; padding-top:10px; }
.slls-p2f-dsec h4 { margin:0 0 6px; font-size:11px; text-transform:uppercase; letter-spacing:.04em; color:var(--ui-text-tertiary); }
.slls-p2f-diff { display:grid; grid-template-columns:1fr 1fr; gap:8px; }
.slls-p2f-diff > div { border:1px solid var(--ui-border); border-radius:8px; padding:8px; background:var(--ui-bg-secondary); overflow-wrap:anywhere; font-size:12.5px; }
@media (max-width:1100px) { .slls-p2f-decide.with-detail { grid-template-columns:170px minmax(0,1fr); } .slls-p2f-decide.with-detail .slls-p2f-detail { grid-column:1 / -1; position:static; max-height:none; } }
@media (max-width:860px) { .slls-p2f-decide, .slls-p2f-decide.with-detail { grid-template-columns:1fr; } .slls-p2f-rail { flex-direction:row; overflow-x:auto; } .slls-p2f-queue { white-space:nowrap; } .slls-p2f-diff { grid-template-columns:1fr; } }
@media (max-width:860px) { .slls-p2f-grid { grid-template-columns:1fr; } .slls-p2f-cards { grid-template-columns:repeat(2,minmax(0,1fr)); } }
""".replace("__LIGHT_THEME__", _UI_LIGHT_VARS).replace("__DARK_THEME__", _UI_DARK_VARS)
_WIDGET_CSS += "\n" + _UI_SEARCH_SELECT_CSS
_WIDGET_CSS += _ui_scoped_header_css(".slls-p2f")
_WIDGET_CSS += _ui_scoped_button_press_css(".slls-p2f")
_WIDGET_CSS += _ui_scoped_attribution_css(".slls-p2f")
_WIDGET_CSS += _ui_fullscreen_css(".slls-p2f", "slls-p2f-fs", bg_var="var(--ui-bg)")
# Visual layer: shared design tokens and components, then this tool's overrides.
_WIDGET_CSS += _ui_design_tokens_css(".slls-p2f", "slls-p2f-dark", "slls-p2f-auto")
_WIDGET_CSS += _ui_kit_css(".slls-p2f")
_WIDGET_CSS += _GLANCE_CSS
_WIDGET_CSS += """
.slls-p2f .pol-choose h3 { margin:0 0 4px; font-size:16px; font-weight:650; }
.slls-p2f .pol-choose p { margin:0 0 14px; font-size:13px; max-width:70ch; }
.slls-p2f .pol-profiles { display:grid; grid-template-columns:repeat(auto-fit, minmax(240px, 1fr)); gap:14px; margin:0 0 16px; }
.slls-p2f .pol-profile { border:1px solid var(--ui-border); border-radius:12px; padding:16px; display:flex; flex-direction:column; gap:10px; background:var(--ui-bg); transition:border-color var(--ui-dur), box-shadow var(--ui-dur); }
.slls-p2f .pol-profile:hover { box-shadow:var(--ui-elev-1); }
.slls-p2f .pol-profile.on { border-color:var(--ui-accent); box-shadow:0 0 0 1px var(--ui-accent) inset; }
.slls-p2f .pol-pname b { font-size:15px; font-weight:650; }
.slls-p2f .pol-pdesc { font-size:13px; color:var(--ui-text-secondary); line-height:1.45; flex:1; }
.slls-p2f .pol-pmix { display:flex; flex-wrap:wrap; gap:4px; }
.slls-p2f .pol-mix { font-size:12px; font-weight:600; padding:2px 8px; border-radius:999px; background:var(--tone-bg, var(--ui-surface-2)); color:var(--tone-fg, var(--ui-text-secondary)); }
.slls-p2f .pol-pfoot { display:flex; align-items:center; justify-content:space-between; gap:8px; font-size:12px; }
.slls-p2f .pol-pmore summary { font-size:12px; cursor:pointer; color:var(--ui-accent); }
.slls-p2f .pol-pmore > div { font-size:12px; margin-top:4px; }
.slls-p2f .pol-profile > .slls-p2f-btn { align-self:flex-start; }
.slls-p2f .pol-firstrow { display:flex; justify-content:space-between; align-items:center; gap:12px; flex-wrap:wrap; margin-bottom:16px; }
.slls-p2f .pol-tools { display:flex; gap:8px; flex-wrap:wrap; align-items:center; }
.slls-p2f .pol-current { display:flex; justify-content:space-between; align-items:center; gap:12px; flex-wrap:wrap; padding:12px 16px; margin-bottom:16px; border:1px solid var(--ui-border); border-radius:12px; background:var(--ui-bg-secondary); font-size:13px; }
.slls-p2f .pol-current b { font-size:14px; }
.slls-p2f .pol-current-acts { display:flex; gap:8px; flex-wrap:wrap; align-items:center; }
.slls-p2f .pol-reasons { margin:0 0 16px; font-size:13px; }
.slls-p2f .pol-reasons > .slls-p2f-muted { font-weight:600; color:var(--ui-text); margin-bottom:4px; }
.slls-p2f .pol-left-card .pol-reasons { margin:0; }
.slls-p2f .pol-reasons-list { list-style:none; margin:2px 0; padding:0; }
.slls-p2f .pol-reason { display:grid; grid-template-columns:minmax(0, 1fr) 8em 8em minmax(0, 20em); gap:12px; align-items:baseline; padding:6px 0; border-bottom:1px solid var(--ui-border); }
.slls-p2f .pol-reason:last-child { border-bottom:0; }
.slls-p2f .pol-reason .num { text-align:right; }
.slls-p2f .pol-rmore summary { cursor:pointer; font-size:13px; color:var(--ui-accent); margin-top:6px; }
.slls-p2f .pol-group { margin:0 0 20px; }
.slls-p2f .pol-group h4 { margin:0 0 8px; font-size:12px; font-weight:650; text-transform:uppercase; letter-spacing:.05em; color:var(--ui-text-secondary); }
.slls-p2f .pol-rules { border:1px solid var(--ui-border); border-radius:12px; background:var(--ui-bg); overflow:hidden; }
.slls-p2f .pol-rule { display:grid; grid-template-columns:36px minmax(0,1fr) auto 96px auto; gap:12px; align-items:center; min-height:52px; padding:8px 16px; border-bottom:1px solid var(--ui-border); }
.slls-p2f .pol-rule:last-child { border-bottom:0; }
.slls-p2f .pol-rule:hover { background:var(--ui-surface); }
.slls-p2f .pol-rule.off .pol-sentence, .slls-p2f .pol-rule.off .pol-reach { opacity:.5; }
.slls-p2f .pol-sentence { font-size:14px; line-height:1.9; min-width:0; }
.slls-p2f .pol-tags { display:inline-flex; gap:4px; vertical-align:middle; }
.slls-p2f .pol-chip { display:inline-block; padding:1px 6px; margin:0 1px; font:inherit; font-size:13.5px; font-weight:600; min-width:4ch; height:auto; line-height:1.5; color:var(--ui-accent); background:var(--ui-accent-soft); border:1px solid transparent; border-bottom:1.5px dashed var(--ui-accent); border-radius:6px; }
.slls-p2f .pol-chip:hover { border-color:var(--ui-accent); }
.slls-p2f .pol-chip:focus { outline:2px solid var(--ui-focus); outline-offset:1px; border-style:solid; }
.slls-p2f .pol-param { font-size:13px; color:var(--ui-text-secondary); margin-left:4px; }
.slls-p2f .pol-reach { font-size:13px; color:var(--ui-text-secondary); text-align:right; font-variant-numeric:tabular-nums; white-space:nowrap; }
.slls-p2f .pol-acts { display:flex; gap:6px; align-items:center; justify-content:flex-end; min-width:36px; }
.slls-p2f .pol-why { grid-column:2 / -1; font-size:13px; padding:4px 0 6px; display:flex; flex-direction:column; gap:4px; align-items:flex-start; }
.slls-p2f .pol-why p { margin:0; line-height:1.5; }
.slls-p2f .p2f-switch { appearance:none; -webkit-appearance:none; width:34px; height:20px; border-radius:999px; background:var(--ui-border-strong); position:relative; cursor:pointer; margin:0; transition:background var(--ui-dur); flex:none; }
.slls-p2f .p2f-switch::after { content:""; position:absolute; top:2px; left:2px; width:16px; height:16px; border-radius:50%; background:var(--ui-bg-solid, #fff); box-shadow:0 1px 2px rgba(0,0,0,.25); transition:transform var(--ui-dur) var(--ui-ease); }
.slls-p2f .p2f-switch:checked { background:var(--ui-accent); }
.slls-p2f .p2f-switch:checked::after { transform:translateX(14px); }
.slls-p2f .p2f-switch:focus-visible { outline:2px solid var(--ui-focus); outline-offset:2px; }
.slls-p2f .p2f-outsel { position:relative; display:inline-flex; }
.slls-p2f .p2f-outsel select { appearance:none; -webkit-appearance:none; font:inherit; font-size:12.5px; font-weight:600; padding:4px 26px 4px 10px; border-radius:999px; border:1px solid transparent; background:var(--tone-bg, var(--ui-surface-2)); color:var(--tone-fg, var(--ui-text)); cursor:pointer; max-width:190px; }
.slls-p2f .p2f-outsel::after { content:""; position:absolute; right:11px; top:50%; width:6px; height:6px; margin-top:-5px; border-right:1.5px solid var(--tone-fg, var(--ui-text)); border-bottom:1.5px solid var(--tone-fg, var(--ui-text)); transform:rotate(45deg); pointer-events:none; }
.slls-p2f .p2f-outsel select:hover { border-color:var(--tone-bar, var(--ui-border-strong)); }
.slls-p2f .p2f-outsel select:focus-visible { outline:2px solid var(--ui-focus); outline-offset:2px; }
.slls-p2f .p2f-outsel select option { background:var(--ui-bg-solid, #fff); color:var(--ui-text); }
.slls-p2f .pol-builder { display:flex; flex-wrap:wrap; gap:8px; align-items:center; margin:0 0 20px; padding:12px 16px; font-size:13px; border:1px dashed var(--ui-border-strong); border-radius:12px; }
.slls-p2f .pol-builder .slls-p2f-input { width:auto; min-height:30px; }
.slls-p2f .pol-builder b { font-weight:600; margin-right:4px; }
.slls-p2f .pol-strip { display:flex; flex-wrap:wrap; gap:6px 14px; align-items:center; font-size:13px; }
.slls-p2f .pol-lead { display:inline-flex; align-items:center; gap:8px; }
.slls-p2f .pol-ochips { display:inline-flex; flex-wrap:wrap; gap:4px 10px; align-items:center; }
.slls-p2f .pol-ochip { display:inline-flex; align-items:center; gap:5px; font:inherit; font-size:13px; background:none; border:0; padding:2px 4px; border-radius:6px; color:var(--ui-text); }
.slls-p2f button.pol-ochip { cursor:pointer; }
.slls-p2f button.pol-ochip:hover { background:var(--ui-bg-hover); }
.slls-p2f .pol-impact { position:sticky; top:var(--slls-p2f-sticky-h, 0px); z-index:4; display:flex; align-items:center; justify-content:space-between; gap:12px 20px; flex-wrap:wrap; margin:0 0 16px; padding:10px 16px; border:1px solid var(--ui-border); border-radius:12px; background:var(--ui-bg); box-shadow:var(--ui-elev-2); }
.slls-p2f .pol-impact-main { display:flex; flex-direction:column; gap:6px; min-width:0; flex:1 1 420px; }
.slls-p2f .pol-impact-bar { display:none; }
.slls-p2f .pol-impact.dirty { border-color:var(--ui-accent); }
.slls-p2f .pol-impact.dirty .pol-impact-bar { display:block; }
.slls-p2f .pol-impact-bar .ui-stack { width:100%; display:block; border-radius:4px; overflow:hidden; }
.slls-p2f .pol-impact-acts { display:flex; gap:8px; align-items:center; }
.slls-p2f .pol-impact:not(.dirty) .pol-impact-acts .slls-p2f-btn { display:none; }
.slls-p2f .pol-unsaved { font-size:12px; font-weight:600; color:var(--ui-c-needs-fg); background:var(--ui-c-needs-bg); padding:2px 8px; border-radius:999px; }
.slls-p2f .pol-delta { display:flex; flex-wrap:wrap; gap:4px 12px; align-items:center; font-size:13px; }
.slls-p2f .pol-delta i { font-style:normal; font-weight:700; }
.slls-p2f .pol-delta i[data-dir=good] { color:var(--ui-c-done-fg); }
.slls-p2f .pol-delta i[data-dir=bad] { color:var(--ui-c-needs-fg); }
.slls-p2f .pol-dchip { display:inline-flex; align-items:center; gap:4px; font-weight:600; }
.slls-p2f .pol-sim { display:inline-flex; gap:6px; align-items:center; font-size:13px; }
.slls-p2f .pol-norule { margin:6px 0; font-size:13px; }
.slls-p2f .pol-byrule { display:grid; grid-template-columns:minmax(220px, 1fr) 3fr; gap:12px; margin-top:12px; }
.slls-p2f .pol-byrule-list { display:flex; flex-direction:column; gap:4px; }
@container p2f (max-width: 899px) { .slls-p2f .pol-rule { grid-template-columns:36px minmax(0,1fr) auto; } .slls-p2f .pol-reach { display:none; } .slls-p2f .pol-acts { grid-column:3; } .slls-p2f .p2f-outsel { grid-column:2; justify-self:start; grid-row:2; } .slls-p2f .pol-reason { grid-template-columns:minmax(0,1fr) auto; } .slls-p2f .pol-reason > :nth-child(3) { display:none; } .slls-p2f .pol-byrule { grid-template-columns:1fr; } }
.slls-p2f .pol-digest { margin:6px 0 6px 18px; font-size:13px; }
"""
_WIDGET_CSS += """
.slls-p2f { overflow:clip; border-radius:var(--ui-r-lg); box-shadow:var(--ui-elev-1); font-size:var(--ui-fs-md); }
.slls-p2f.slls-p2f-fs { overflow:auto; }
.slls-p2f-header { background:linear-gradient(180deg,var(--ui-bg-secondary),var(--ui-bg)); }
.slls-p2f-mark { background:var(--ui-accent-soft); }
.slls-p2f-card, .slls-p2f-stat, .slls-p2f-group, .slls-p2f-detail { border-radius:var(--ui-r-md); }
.slls-p2f-card { background:var(--ui-bg-secondary); box-shadow:var(--ui-elev-1); }
.slls-p2f-btn { border-radius:var(--ui-r-sm); transition:transform var(--ui-dur) var(--ui-ease), box-shadow var(--ui-dur) var(--ui-ease), background var(--ui-dur); }
.slls-p2f-btn:hover:not(:disabled) { box-shadow:var(--ui-elev-1); }
.slls-p2f-btn:active:not(:disabled) { transform:translateY(1px); box-shadow:inset 0 1px 3px rgba(0,0,0,.2); }
.slls-p2f-group { transition:box-shadow var(--ui-dur) var(--ui-ease); }
.slls-p2f-group:hover { box-shadow:var(--ui-elev-1); }
.slls-p2f-gbar { margin:6px 0 0; max-width:360px; }
.slls-p2f-detail-empty { box-shadow:none; background:transparent; border-style:dashed; }
.slls-p2f-bulk, .slls-p2f-detail { top:var(--slls-p2f-sticky-h, 0px); }
@media (max-width:1100px) { .slls-p2f-detail-empty { display:none; } }
.slls-p2f button:focus-visible, .slls-p2f select:focus-visible, .slls-p2f summary:focus-visible, .slls-p2f [tabindex]:focus-visible { outline:2px solid var(--ui-focus); outline-offset:2px; }
.slls-p2f-group.kbd-on, .slls-p2f-sub.kbd-on { box-shadow:0 0 0 2px var(--ui-focus); }
@media (max-width:860px) { .slls-p2f-body { padding:12px; } .slls-p2f-header { padding:12px; } }
"""

_WIDGET_CSS += _V2_CSS
_WIDGET_CSS += """
.slls-p2f .pol-structure-layout { display:grid; grid-template-columns:minmax(0,1.5fr) minmax(260px,1fr); gap:24px; align-items:start; }
.slls-p2f .pol-structure-head { display:flex; flex-wrap:wrap; gap:8px 16px; align-items:baseline; justify-content:space-between; }
.slls-p2f .pol-structure-head h4 { margin:0; }
.slls-p2f .pol-structure-rules { overflow:visible; }
.slls-p2f .pol-structure-row { display:grid; grid-template-columns:minmax(0,1fr) auto; align-items:start; gap:8px 12px; padding:14px 16px; border-bottom:1px solid var(--ui-border); font-size:13.5px; line-height:1.9; }
.slls-p2f .pol-structure-row:last-child { border-bottom:0; }
.slls-p2f .pol-structure-meta { display:flex; align-items:center; gap:8px; grid-column:1 / -1; color:var(--ui-text-tertiary); font-size:11.5px; line-height:1.5; }
.slls-p2f .pol-structure-meta .pol-reach { display:inline; margin-left:auto; }
.slls-p2f .pol-edit { display:inline-block; position:relative; vertical-align:baseline; }
.slls-p2f .pol-edit > summary { display:inline; list-style:none; cursor:pointer; padding:2px 3px; border-radius:4px; color:var(--ui-accent); background:var(--ui-accent-soft); border-bottom:1px dashed var(--ui-accent); font-weight:600; overflow-wrap:anywhere; }
.slls-p2f .pol-edit > summary::-webkit-details-marker { display:none; }
.slls-p2f .pol-edit > summary:focus-visible { outline:2px solid var(--ui-accent); outline-offset:3px; }
.slls-p2f .pol-edit[open] > summary { border-bottom-style:solid; }
.slls-p2f .pol-edit-pop { position:absolute; z-index:6; top:calc(100% + 8px); left:0; width:260px; max-width:calc(100cqw - 96px); padding:12px; border:1px solid var(--ui-border-strong); border-radius:8px; background:var(--ui-bg-solid); box-shadow:var(--ui-shadow-md); display:flex; flex-direction:column; gap:8px; line-height:1.5; font-size:12px; }
.slls-p2f .pol-edit-pop .slls-p2f-input { width:100%; min-width:0; box-sizing:border-box; }
.slls-p2f .pol-structure-preview { min-width:0; }
.slls-p2f .pol-structure-preview .p2f-ptree { position:static; max-height:650px; width:auto; display:block; padding:12px; }
.slls-p2f .pol-structure-preview .p2f-tnode { width:100%; min-height:34px; cursor:default; }
.slls-p2f .pol-structure-preview .p2f-tnode .nm { white-space:normal; overflow-wrap:anywhere; }
.slls-p2f .pol-structure-preview .p2f-tnode .ui-chip { flex:none; font-size:10px; padding:1px 5px; }
.slls-p2f .pol-structure-preview .p2f-tree-note { padding:0 10px 8px 34px; color:var(--ui-text-tertiary); font-size:11.5px; overflow-wrap:anywhere; }
.slls-p2f .pol-structure-preview .p2f-tnode.i { padding-left:34px; }
.slls-p2f .pol-structure-note { font-size:12px; color:var(--ui-text-secondary); line-height:1.6; margin:10px 0; }
@container p2f (max-width:1099px) { .slls-p2f .pol-structure-layout { grid-template-columns:minmax(0,1fr); gap:8px; } .slls-p2f .pol-structure-preview .p2f-ptree { max-height:440px; } }
"""

# Catalog icons the at-a-glance views use (Purview sources, Fabric items, curation).
_GLANCE_ICONS = (
    "fabric_domain",
    "purview_domain",
    "workspace",
    "lakehouse",
    "shortcut",
    "mirrored_database",
    "connection",
    "storage_account",
    "sql_database",
    "snowflake",
    "s3_bucket",
    "sap",
    "glossary",
    "classification",
    "sensitivity_label",
    "tag",
    "description",
    "owner",
    "data_product",
    "critical_data_element",
    "later",
    "guided",
    "arrow_right",
    "folder",
    "table",
    "database",
    "check",
    "plus",
    "chevron_right",
    "sparkles",
    "close",
)

_WIDGET_CSS += r"""
/* One chevron for every collapse/expand (no browser disclosure markers anywhere). */
.slls-p2f summary { display:block; list-style:none; cursor:pointer; }
.slls-p2f summary::-webkit-details-marker { display:none; }
.slls-p2f summary::marker { content:""; }
.slls-p2f .p2f-chev, .slls-p2f details > summary::before { content:""; display:inline-block; flex:none; width:16px; height:16px; vertical-align:-3px; background-color:currentColor;
  -webkit-mask:url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 16 16'%3E%3Cpath d='M6 3.5 10.5 8 6 12.5' fill='none' stroke='black' stroke-width='1.9' stroke-linecap='round' stroke-linejoin='round'/%3E%3C/svg%3E") center / 16px 16px no-repeat;
  mask:url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 16 16'%3E%3Cpath d='M6 3.5 10.5 8 6 12.5' fill='none' stroke='black' stroke-width='1.9' stroke-linecap='round' stroke-linejoin='round'/%3E%3C/svg%3E") center / 16px 16px no-repeat;
  transition:transform .15s ease; }
.slls-p2f .p2f-chev.open, .slls-p2f details[open] > summary::before { transform:rotate(90deg); }
.slls-p2f details > summary::before { margin-right:6px; color:var(--ui-text); }
.slls-p2f details > summary { min-height:24px; }
.slls-p2f .pol-edit > summary::before, .slls-p2f .slls-p2f-connectbox > summary::before { display:none; }
.slls-p2f .pol-edit > summary { min-height:0; }
@media (prefers-reduced-motion: reduce) { .slls-p2f .p2f-chev, .slls-p2f details > summary::before { transition:none; } }
/* Tables: notebook hosts (Fabric, Jupyter) style bare table/th/td with full grid borders, right
   alignment and zebra rows. Reset them here so every table shows only the light row dividers. */
.slls-p2f table, .slls-p2f thead, .slls-p2f tbody, .slls-p2f tr, .slls-p2f th, .slls-p2f td { border-left:0 none !important; border-right:0 none !important; border-top:0 none !important; outline:0; }
.slls-p2f table { border:0 none !important; margin:0; max-width:none; }
.slls-p2f tbody tr, .slls-p2f tbody tr:nth-child(odd), .slls-p2f tbody tr:nth-child(even), .slls-p2f tbody tr:hover { background:transparent; }
.slls-p2f .slls-p2f-table th, .slls-p2f .slls-p2f-table td { text-align:left; border-bottom:1px solid var(--ui-border) !important; line-height:1.45; }
.slls-p2f table th, .slls-p2f table td { text-align:left; }
.slls-p2f table td.num, .slls-p2f .slls-p2f-table td.num { text-align:right; }
.slls-p2f .slls-p2f-table tr:last-child td { border-bottom:0 none !important; }
.slls-p2f .slls-p2f-table tbody tr:hover td { background:var(--ui-surface); }
/* Lists flow with the page (paged, with the pager above and below) instead of a short inner scroll box. */
.slls-p2f .slls-p2f-tablewrap { max-height:none; overflow-x:auto; overflow-y:visible; }
.slls-p2f .slls-p2f-table th { position:static; }
.slls-p2f .p2f-pagerfoot { margin-top:8px; }
.slls-p2f .p2f-pagerfoot .slls-p2f-toolbar { justify-content:flex-end; margin:0; }
/* Run: ready changes in Plan's one-line rows. */
.slls-p2f .gl-olist .gl-ohead.p2f-rrow, .slls-p2f .gl-olist .gl-orow.p2f-rrow { grid-template-columns:24px minmax(0,1.4fr) 18px minmax(0,1.4fr) minmax(130px,.8fr) minmax(120px,.7fr) 136px; }
.slls-p2f .p2f-rrow .p2f-rck { display:flex; align-items:center; justify-content:center; }
.slls-p2f .p2f-rrow .p2f-rck input { width:16px; height:16px; margin:0; accent-color:var(--ui-accent); }
.slls-p2f .p2f-rrow .gl-oout { display:flex; flex-direction:column; align-items:flex-start; gap:4px; padding:6px 0; }
.slls-p2f .p2f-rrow .gl-ocur, .slls-p2f .p2f-rrow .gl-by { display:flex; }
.slls-p2f .p2f-rrow .p2f-rdest { font-weight:500; }
.slls-p2f .p2f-reap { font-size:11px; padding:1px 8px; cursor:help; white-space:nowrap; }
.slls-p2f .p2f-reline { display:flex; flex-wrap:wrap; align-items:center; gap:8px; margin:4px 0 10px; padding:8px 12px; border-radius:8px; background:var(--ui-bg-secondary); font-size:13px; }
.slls-p2f .p2f-reline svg { width:16px; height:16px; color:var(--ui-text-secondary); flex:none; }
.slls-p2f .p2f-reline .slls-p2f-link { margin-left:auto; }
@container olist (max-width: 900px) { .slls-p2f .gl-olist .gl-ohead.p2f-rrow, .slls-p2f .gl-olist .gl-orow.p2f-rrow { grid-template-columns:24px minmax(0,1fr) 18px minmax(0,1fr) minmax(120px,.7fr) 136px; } .slls-p2f .gl-orow.p2f-rrow > .gl-by, .slls-p2f .gl-ohead.p2f-rrow > :nth-child(6) { display:none; } .slls-p2f .gl-orow.p2f-rrow > .gl-ocur, .slls-p2f .gl-ohead.p2f-rrow > :nth-child(5) { display:flex; } .slls-p2f .gl-ohead.p2f-rrow > :nth-child(4) { display:block; } }
@container olist (max-width: 640px) { .slls-p2f .gl-olist .gl-ohead.p2f-rrow, .slls-p2f .gl-olist .gl-orow.p2f-rrow { grid-template-columns:24px minmax(0,1fr) 18px minmax(0,1fr) 136px; } .slls-p2f .gl-orow.p2f-rrow > .gl-ocur, .slls-p2f .gl-ohead.p2f-rrow > :nth-child(5) { display:none; } .slls-p2f .gl-orow.p2f-rrow > .gl-oout { display:flex; } .slls-p2f .gl-ohead.p2f-rrow > :nth-child(7) { display:block; } }
.slls-p2f .p2f-readywrap.with-detail .gl-orow.p2f-rrow > .gl-by, .slls-p2f .p2f-readywrap.with-detail .gl-ohead.p2f-rrow > :nth-child(6) { display:none; }
.slls-p2f .gl-olist .gl-ohead.p2f-crow, .slls-p2f .gl-olist .gl-orow.p2f-crow { grid-template-columns:minmax(0,1.4fr) 18px minmax(0,1.2fr) minmax(120px,.5fr) minmax(120px,.5fr); }
.slls-p2f .gl-ohead.p2f-crow > :nth-child(4) { display:block; }
.slls-p2f .p2f-crow .gl-oout, .slls-p2f .p2f-crow .gl-by { display:flex; flex-wrap:wrap; gap:4px; align-items:center; }
.slls-p2f .p2f-crow .p2f-csee { font-size:13px; text-align:left; padding:0; }
.slls-p2f .p2f-clist + .p2f-pagerfoot, .slls-p2f .p2f-pfilters + .p2f-clist { margin-top:8px; }
@container olist (max-width: 640px) { .slls-p2f .gl-olist .gl-ohead.p2f-crow, .slls-p2f .gl-olist .gl-orow.p2f-crow { grid-template-columns:minmax(0,1fr) 18px minmax(0,1fr) auto; } .slls-p2f .gl-orow.p2f-crow > .gl-by, .slls-p2f .gl-ohead.p2f-crow > :nth-child(5) { display:none; } .slls-p2f .gl-orow.p2f-crow > .gl-oout { display:flex; } }
/* Plan > Explore (UX v3) */
.slls-p2f .p2f-xbar { margin:0 0 12px; }
.slls-p2f .p2f-seg.sm button:disabled { opacity:.55; cursor:not-allowed; }
.slls-p2f .gl-olist .gl-ohead.p2f-xrow, .slls-p2f .gl-olist .gl-orow.p2f-xrow { grid-template-columns:52px minmax(0,1.15fr) 18px minmax(0,1.15fr) minmax(150px,.9fr) 128px 118px; padding-left:8px; }
.slls-p2f .gl-olist .gl-ohead.p2f-crow.p2f-xrow, .slls-p2f .gl-olist .gl-orow.p2f-crow.p2f-xrow { grid-template-columns:52px minmax(0,1.4fr) 18px minmax(0,1.2fr) minmax(120px,.5fr) minmax(120px,.5fr); }
@container olist (max-width: 760px) { .slls-p2f .gl-olist .gl-ohead.p2f-xrow:not(.p2f-crow), .slls-p2f .gl-olist .gl-orow.p2f-xrow:not(.p2f-crow) { grid-template-columns:52px minmax(0,1fr) 18px minmax(0,1fr) 118px; } .slls-p2f .gl-orow.p2f-xrow > .gl-ocur, .slls-p2f .gl-orow.p2f-xrow > .gl-oconf, .slls-p2f .gl-ohead.p2f-xrow:not(.p2f-crow) > :nth-child(5), .slls-p2f .gl-ohead.p2f-xrow:not(.p2f-crow) > :nth-child(7) { display:none; } .slls-p2f .gl-orow.p2f-xrow > .gl-oout { display:flex; } .slls-p2f .gl-ohead.p2f-xrow:not(.p2f-crow) > :nth-child(4), .slls-p2f .gl-ohead.p2f-xrow:not(.p2f-crow) > :nth-child(6) { display:block; } }
@container olist (max-width: 640px) { .slls-p2f .gl-olist .gl-ohead.p2f-crow.p2f-xrow, .slls-p2f .gl-olist .gl-orow.p2f-crow.p2f-xrow { grid-template-columns:52px minmax(0,1fr) 18px minmax(0,1fr) auto; } .slls-p2f .gl-ohead.p2f-crow.p2f-xrow > :nth-child(5) { display:block; } .slls-p2f .gl-ohead.p2f-crow.p2f-xrow > :nth-child(6) { display:none; } }
@container olist (max-width: 480px) { .slls-p2f .gl-olist .gl-ohead.p2f-xrow, .slls-p2f .gl-olist .gl-orow.p2f-xrow { grid-template-columns:52px minmax(0,1fr) 18px minmax(0,1fr); } .slls-p2f .gl-orow.p2f-xrow > .gl-oout, .slls-p2f .gl-ohead.p2f-xrow > :nth-child(n+5) { display:none; } }
.slls-p2f .p2f-xlead { display:flex; align-items:center; gap:2px; }
.slls-p2f .p2f-xchk { display:inline-flex; align-items:center; justify-content:center; width:24px; height:24px; flex:none; cursor:pointer; }
.slls-p2f .p2f-xchk input { width:16px; height:16px; margin:0; accent-color:var(--ui-accent); cursor:pointer; }
.slls-p2f .p2f-xchk input:disabled { cursor:default; }
.slls-p2f .p2f-xtog { display:inline-flex; align-items:center; justify-content:center; width:24px; height:24px; flex:none; padding:0; border:0; border-radius:6px; background:transparent; color:var(--ui-text); cursor:pointer; }
.slls-p2f .p2f-xtog:hover { background:var(--ui-bg-hover); }
.slls-p2f .p2f-xtog:focus-visible { outline:2px solid var(--ui-accent); outline-offset:1px; }
.slls-p2f .p2f-xtog-pad { display:inline-block; width:24px; height:24px; flex:none; }
.slls-p2f .p2f-xcount { display:inline-block; margin-right:6px; padding:0 7px; border-radius:999px; background:var(--ui-bg-secondary); color:var(--ui-text-secondary); font-size:11px; font-weight:600; }
.slls-p2f .p2f-xsub { background:var(--ui-bg-secondary); border-bottom:1px solid var(--ui-border); padding:4px 0; }
.slls-p2f .p2f-xchg { display:grid; grid-template-columns:24px auto minmax(0,1.2fr) minmax(0,1fr) auto auto; gap:10px; align-items:center; min-height:40px; padding:4px 16px 4px 64px; font-size:13px; }
.slls-p2f .p2f-xchg .nm { min-width:0; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; text-align:left; }
.slls-p2f .p2f-xchg .p2f-xdest { min-width:0; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f .p2f-xchg.on { background:var(--ui-accent-soft); }
@container olist (max-width: 760px) { .slls-p2f .p2f-xchg { grid-template-columns:24px minmax(0,1fr) auto; padding-left:40px; } .slls-p2f .p2f-xchg .gl-kind, .slls-p2f .p2f-xchg .p2f-xdest, .slls-p2f .p2f-xchg .gl-by { display:none; } }
.slls-p2f .p2f-xselhead { display:flex; align-items:center; gap:10px; min-height:36px; padding:4px 8px 4px 16px; font-size:13px; }
.slls-p2f .p2f-xselhead .slls-p2f-link { margin-left:8px; }
.slls-p2f .p2f-xselbar { position:sticky; bottom:8px; z-index:5; margin-top:12px; padding:10px 14px; border:1px solid var(--ui-accent); border-radius:12px; background:var(--ui-bg-solid, var(--ui-bg)); box-shadow:var(--ui-shadow-lg); }
.slls-p2f .p2f-xselrow { display:flex; align-items:center; gap:8px; flex-wrap:wrap; }
.slls-p2f .p2f-xselrow .sp { flex:1; }
.slls-p2f .p2f-xassign { display:flex; align-items:center; gap:8px; margin-top:8px; flex-wrap:wrap; }
.slls-p2f .p2f-xassign .slls-p2f-input { flex:1; min-width:200px; max-width:360px; }
.slls-p2f .p2f-xconfirm { margin-bottom:8px; }
.slls-p2f .p2f-xtree [role="tree"] { display:flex; flex-direction:column; gap:2px; }
.slls-p2f .p2f-xnode { display:flex; align-items:center; gap:2px; border-radius:8px; }
.slls-p2f .p2f-xnode.d1 { padding-left:16px; }
.slls-p2f .p2f-xnode.d2 { padding-left:32px; }
.slls-p2f .p2f-xnodebtn { flex:1; min-width:0; display:flex; align-items:center; gap:8px; min-height:32px; padding:4px 8px; border:0; border-radius:8px; background:transparent; color:var(--ui-text); font:inherit; font-size:13px; text-align:left; cursor:pointer; }
.slls-p2f .p2f-xnodebtn:hover { background:var(--ui-bg-hover); }
.slls-p2f .p2f-xnodebtn:focus-visible { outline:2px solid var(--ui-accent); outline-offset:1px; }
.slls-p2f .p2f-xnode.on > .p2f-xnodebtn { background:var(--ui-accent-soft); font-weight:600; }
.slls-p2f .p2f-xnodebtn .nm { flex:1; min-width:0; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f .p2f-xnodebtn .n { font-size:12px; color:var(--ui-text-secondary); font-variant-numeric:tabular-nums; }
.slls-p2f .p2f-xnodebtn .ui-chip { font-size:10px; padding:1px 5px; }
@container p2f (max-width:860px) { .slls-p2f .p2f-xtree { max-height:280px; } .slls-p2f .p2f-xtree [role="tree"] { width:100%; } }
.slls-p2f .p2f-xcard { margin:0 0 12px; padding:14px 16px; border:1px solid var(--ui-border); border-radius:12px; background:var(--ui-bg); }
.slls-p2f .p2f-xcard-h { display:flex; align-items:flex-start; gap:12px; }
.slls-p2f .p2f-xcard-t { flex:1; min-width:0; }
.slls-p2f .p2f-xcard-t h3 { margin:0 0 2px; font-size:15px; overflow-wrap:anywhere; }
.slls-p2f .p2f-xcard-acts { display:flex; gap:8px; flex-wrap:wrap; justify-content:flex-end; }
.slls-p2f .p2f-xfacts { display:flex; gap:16px; flex-wrap:wrap; margin-top:10px; font-size:13px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-xfact b { color:var(--ui-text); font-variant-numeric:tabular-nums; }
.slls-p2f .p2f-xfact.warn b { color:var(--ui-warning-text); }
.slls-p2f .p2f-xmap { display:flex; align-items:center; gap:8px; flex-wrap:wrap; margin-top:10px; }
.slls-p2f .p2f-xsrcs { display:flex; flex-direction:column; gap:4px; margin-top:10px; }
.slls-p2f .p2f-xsrcs .k { font-size:12px; font-weight:600; color:var(--ui-text-secondary); }
.slls-p2f .p2f-xsrc { display:flex; align-items:center; gap:10px; min-height:28px; font-size:13px; }
.slls-p2f .p2f-xsrc .nm { min-width:0; max-width:50%; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
@container p2f (max-width:860px) { .slls-p2f .p2f-xcard-h { flex-wrap:wrap; } .slls-p2f .p2f-xcard-acts { justify-content:flex-start; width:100%; } }
.slls-p2f .p2f-xviews { display:grid; grid-template-columns:minmax(0,1.3fr) minmax(0,1fr); gap:20px; margin:0 0 12px; padding:14px 16px; border:1px solid var(--ui-border); border-radius:12px; background:var(--ui-bg); }
.slls-p2f .p2f-xviews .k { margin-bottom:6px; font-size:12px; font-weight:600; color:var(--ui-text-secondary); }
.slls-p2f .p2f-xpresets { display:grid; grid-template-columns:repeat(2, minmax(0,1fr)); gap:4px; }
.slls-p2f .p2f-xpreset { display:flex; align-items:center; justify-content:space-between; gap:8px; min-height:32px; padding:4px 10px; border:1px solid var(--ui-border); border-radius:8px; background:var(--ui-bg); color:var(--ui-text); font:inherit; font-size:13px; text-align:left; cursor:pointer; }
.slls-p2f .p2f-xpreset:hover { background:var(--ui-bg-hover); }
.slls-p2f .p2f-xpreset:focus-visible { outline:2px solid var(--ui-accent); outline-offset:1px; }
.slls-p2f .p2f-xpreset b { color:var(--ui-text-secondary); font-weight:600; font-variant-numeric:tabular-nums; }
.slls-p2f .p2f-xview { display:flex; align-items:center; justify-content:space-between; gap:8px; min-height:30px; }
@container p2f (max-width:860px) { .slls-p2f .p2f-xviews { grid-template-columns:1fr; } }
.slls-p2f .p2f-xdecide { display:flex; flex-direction:column; gap:12px; padding:18px 20px; }
.slls-p2f .p2f-xdecide-h h3 { margin:0 0 6px; }
.slls-p2f .p2f-xdecide-outs { display:flex; align-items:center; gap:6px; flex-wrap:wrap; }
.slls-p2f .p2f-xopts { display:flex; flex-direction:column; gap:6px; max-height:46vh; overflow:auto; }
.slls-p2f .p2f-xopt { display:flex; align-items:flex-start; gap:10px; padding:8px 12px; border:1px solid var(--ui-border); border-radius:10px; cursor:pointer; }
.slls-p2f .p2f-xopt.on { border-color:var(--ui-accent); background:var(--ui-accent-soft); }
.slls-p2f .p2f-xopt input { margin-top:3px; accent-color:var(--ui-accent); }
.slls-p2f .p2f-xopt b { display:block; font-weight:600; }
.slls-p2f .p2f-xopt small { color:var(--ui-text-secondary); }
.slls-p2f .p2f-xdecide-f { display:flex; justify-content:flex-end; gap:8px; }
.slls-p2f .p2f-xpresetline { margin:0 0 12px; }
/* Run (UX v3): a stepper that doubles as the tabs */
.slls-p2f .p2f-rstep { display:flex; align-items:stretch; gap:6px; margin:4px 0 16px; padding:6px; border:1px solid var(--ui-border); border-radius:12px; background:var(--ui-surface); container-type:inline-size; }
.slls-p2f .p2f-rstep [role="tab"] { flex:1 1 0; min-width:0; display:flex; align-items:center; gap:10px; padding:8px 12px; border:0; border-radius:8px; background:transparent; color:var(--ui-text); font:inherit; text-align:left; cursor:pointer; }
.slls-p2f .p2f-rstep [role="tab"]:hover { background:var(--ui-hover, var(--ui-surface-alt)); }
.slls-p2f .p2f-rstep [role="tab"][aria-selected="true"] { background:var(--ui-accent-soft); box-shadow:inset 0 0 0 1px var(--ui-accent); }
.slls-p2f .p2f-rstep [role="tab"]:focus-visible { outline:2px solid var(--ui-accent); outline-offset:2px; }
.slls-p2f .p2f-rstep .n { flex:none; display:inline-grid; place-items:center; width:26px; height:26px; border-radius:50%; border:1px solid var(--ui-border-strong, var(--ui-border)); font-size:12px; font-weight:600; color:var(--ui-text-secondary); }
.slls-p2f .p2f-rstep .n svg { width:14px; height:14px; }
.slls-p2f .p2f-rstep [aria-selected="true"] .n { background:var(--ui-accent); border-color:var(--ui-accent); color:var(--ui-on-accent, #fff); }
.slls-p2f .p2f-rstep .tx { min-width:0; display:flex; flex-direction:column; }
.slls-p2f .p2f-rstep .tx b { font-weight:600; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }
.slls-p2f .p2f-rstep .tx small { color:var(--ui-text-secondary); white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }
.slls-p2f .p2f-rstep-sep { flex:none; align-self:center; width:10px; height:1px; background:var(--ui-border); }
@container (max-width:640px) { .slls-p2f .p2f-rstep .n { display:none; } .slls-p2f .p2f-rstep [role="tab"] { padding:6px 8px; } .slls-p2f .p2f-rstep-sep { display:none; } }
.slls-p2f .p2f-srccards { display:grid; grid-template-columns:repeat(auto-fit, minmax(220px, 1fr)); gap:12px; margin:0 0 12px; }
.slls-p2f .p2f-srccard { display:flex; flex-direction:column; gap:6px; padding:14px 16px; border:1px solid var(--ui-border); border-radius:12px; background:var(--ui-surface); }
.slls-p2f .p2f-srccard.zero { opacity:.75; }
.slls-p2f .p2f-srccard header { display:flex; align-items:baseline; justify-content:space-between; gap:8px; }
.slls-p2f .p2f-srccard header .slls-p2f-link { font-weight:600; }
.slls-p2f .p2f-srcn { font-size:22px; font-weight:600; font-variant-numeric:tabular-nums; }
.slls-p2f .p2f-srccard p { margin:0; font-size:12px; }
.slls-p2f .p2f-srcrules { list-style:none; margin:0; padding:0; display:flex; flex-direction:column; gap:2px; font-size:12px; }
.slls-p2f .p2f-srcrules li { display:flex; justify-content:space-between; gap:8px; }
.slls-p2f .p2f-srcrules li span { min-width:0; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; color:var(--ui-text-secondary); }
.slls-p2f .p2f-srcact { margin-top:auto; padding-top:6px; }
.slls-p2f .p2f-writers { display:flex; align-items:center; gap:12px; margin:0 0 12px; padding:12px 16px; border:1px solid var(--ui-border); border-left:3px solid var(--ui-warning, #b7791f); border-radius:12px; background:var(--ui-surface); }
.slls-p2f .p2f-writers > svg { flex:none; width:20px; height:20px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-writers .tx { flex:1; min-width:0; display:flex; flex-direction:column; gap:2px; }
.slls-p2f .p2f-waves, .slls-p2f .p2f-prerun { list-style:none; margin:0; padding:0; display:flex; flex-direction:column; }
.slls-p2f .p2f-waves li { display:grid; grid-template-columns:26px minmax(0,auto) minmax(0,1fr) auto; align-items:center; gap:10px; padding:8px 0; border-top:1px solid var(--ui-border); }
.slls-p2f .p2f-waves li:first-child { border-top:0; }
.slls-p2f .p2f-waves .n { display:inline-grid; place-items:center; width:22px; height:22px; border-radius:50%; background:var(--ui-surface-alt, var(--ui-hover)); font-size:12px; font-weight:600; }
.slls-p2f .p2f-prerun li { display:grid; grid-template-columns:18px 96px minmax(0,1fr) auto; align-items:center; gap:10px; padding:8px 0; border-top:1px solid var(--ui-border); }
.slls-p2f .p2f-prerun li:first-child { border-top:0; }
.slls-p2f .p2f-prerun svg { width:16px; height:16px; }
.slls-p2f .p2f-prerun li[data-tone="done"] svg { color:var(--ui-success, #2f855a); }
.slls-p2f .p2f-prerun li[data-tone="needs"] svg { color:var(--ui-warning, #b7791f); }
.slls-p2f .p2f-prerun li[data-tone="manual"] svg { color:var(--ui-text-secondary); }
.slls-p2f .p2f-runnow { display:flex; align-items:center; gap:8px; margin:8px 0 0; font-size:13px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-runnow svg { width:14px; height:14px; }
.slls-p2f .p2f-mowner { display:inline-flex; align-items:center; gap:6px; margin-top:4px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-mempty { display:block !important; }
.slls-p2f .p2f-restable { overflow-x:auto; }
/* Verify (UX v3): verdict, five gates, tabs */
.slls-p2f .p2f-verdict { display:flex; align-items:center; gap:12px; flex-wrap:wrap; margin:4px 0 12px; padding:14px 16px; border:1px solid var(--ui-border); border-left:4px solid var(--ui-warning, #b7791f); border-radius:12px; background:var(--ui-surface); }
.slls-p2f .p2f-verdict[data-tone="done"] { border-left-color:var(--ui-success, #2f855a); }
.slls-p2f .p2f-verdict > svg { flex:none; width:22px; height:22px; color:var(--ui-warning, #b7791f); }
.slls-p2f .p2f-verdict[data-tone="done"] > svg { color:var(--ui-success, #2f855a); }
.slls-p2f .p2f-verdict > div { flex:1; min-width:200px; display:flex; flex-direction:column; gap:2px; }
.slls-p2f .p2f-verdict > div b { font-size:16px; font-weight:600; }
.slls-p2f .p2f-verdict > div span { color:var(--ui-text-secondary); }
.slls-p2f .p2f-verdict .p2f-learn { flex:1 1 100%; margin:0; }
.slls-p2f .p2f-gates { list-style:none; margin:0 0 16px; padding:0; display:grid; grid-template-columns:repeat(auto-fit, minmax(190px, 1fr)); gap:8px; }
.slls-p2f .p2f-gates li { display:grid; grid-template-columns:26px minmax(0,1fr); grid-template-rows:auto auto; column-gap:10px; row-gap:6px; align-content:start; padding:12px 14px; border:1px solid var(--ui-border); border-radius:12px; background:var(--ui-surface); }
.slls-p2f .p2f-gates li > .slls-p2f-link { grid-column:2; justify-self:start; font-size:13px; }
.slls-p2f .p2f-gates .n { display:inline-grid; place-items:center; width:26px; height:26px; border-radius:50%; border:1px solid var(--ui-border-strong, var(--ui-border)); font-size:12px; font-weight:600; color:var(--ui-text-secondary); }
.slls-p2f .p2f-gates li[data-ok="true"] .n { background:var(--ui-success-soft, rgba(47,133,90,.12)); border-color:transparent; color:var(--ui-success, #2f855a); }
.slls-p2f .p2f-gates .n svg { width:14px; height:14px; }
.slls-p2f .p2f-gates li > div { min-width:0; display:flex; flex-direction:column; gap:2px; }
.slls-p2f .p2f-gates b { font-weight:600; }
.slls-p2f .p2f-gates small { color:var(--ui-text-secondary); }
.slls-p2f .p2f-vtabs { margin:0 0 12px; }
.slls-p2f .p2f-covbar { display:flex; height:6px; margin-top:6px; border-radius:3px; overflow:hidden; background:var(--ui-border); max-width:260px; }
.slls-p2f .p2f-covseg[data-tone="good"], .slls-p2f .p2f-covlegend i[data-tone="good"] { background:var(--ui-success, #2f855a); }
.slls-p2f .p2f-covseg[data-tone="warn"], .slls-p2f .p2f-covlegend i[data-tone="warn"] { background:var(--ui-warning, #b7791f); }
.slls-p2f .p2f-covseg[data-tone="bad"], .slls-p2f .p2f-covlegend i[data-tone="bad"] { background:var(--ui-danger, #c53030); }
.slls-p2f .p2f-covseg[data-tone=""], .slls-p2f .p2f-covlegend i[data-tone=""] { background:var(--ui-text-secondary); }
.slls-p2f .p2f-covlegend { display:flex; flex-wrap:wrap; gap:6px 16px; margin:0 0 12px; font-size:13px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-covlegend span { display:inline-flex; align-items:center; gap:6px; }
.slls-p2f .p2f-covlegend i { display:inline-block; width:10px; height:10px; border-radius:2px; }
.slls-p2f .p2f-covlegend b { color:var(--ui-text); font-weight:600; }
.slls-p2f .p2f-covn { font-variant-numeric:tabular-nums; }
.slls-p2f .p2f-owners .slls-p2f-chip { display:inline-flex; align-items:center; gap:6px; }
.slls-p2f .p2f-sign { padding:12px 0; border-top:1px solid var(--ui-border); }
.slls-p2f .p2f-sign:first-child { border-top:0; }
.slls-p2f .p2f-sign-h { display:flex; align-items:flex-start; justify-content:space-between; gap:12px; }
.slls-p2f .p2f-sign p { margin:4px 0 0; }
.slls-p2f .p2f-reports { list-style:none; margin:0; padding:0; }
.slls-p2f .p2f-reports li { display:flex; align-items:center; gap:10px; padding:8px 0; border-top:1px solid var(--ui-border); }
.slls-p2f .p2f-reports li:first-child { border-top:0; }
.slls-p2f .p2f-reports li > svg { width:16px; height:16px; color:var(--ui-text-secondary); flex:none; }
.slls-p2f .p2f-reports li > span:not(.ui-chip) { flex:1; display:flex; flex-direction:column; }
.slls-p2f .p2f-reports small { color:var(--ui-text-secondary); }
/* History (UX v3): filters, day groups and one-line events */
.slls-p2f .p2f-hfilters { display:flex; flex-direction:column; gap:10px; margin:0 0 12px; }
.slls-p2f .p2f-hrow { display:flex; flex-wrap:wrap; align-items:center; gap:8px 12px; }
.slls-p2f .p2f-hrow .slls-p2f-search { flex:1 1 280px; min-width:0; margin:0; }
.slls-p2f .p2f-hf { display:inline-flex; align-items:center; gap:6px; font-size:13px; color:var(--ui-text-secondary); }
.slls-p2f .p2f-hf select, .slls-p2f .p2f-hf input { width:auto; min-width:0; max-width:220px; }
.slls-p2f .p2f-hwhen { margin:0; }
.slls-p2f .p2f-odot { display:inline-block; width:8px; height:8px; border-radius:50%; margin-right:6px; background:var(--ui-text-tertiary); }
.slls-p2f .p2f-odot[data-tone="done"] { background:var(--ui-success, #2f855a); }
.slls-p2f .p2f-odot[data-tone="blocked"] { background:var(--ui-c-blocked-bar, #c53030); }
.slls-p2f .p2f-odot[data-tone="needs"] { background:var(--ui-c-needs-bar, #b7791f); }
.slls-p2f .p2f-day + .p2f-day { margin-top:6px; }
.slls-p2f .p2f-dayh { position:sticky; top:0; z-index:1; margin:0; padding:8px 4px; font-size:12px; font-weight:600; letter-spacing:.02em; text-transform:uppercase; color:var(--ui-text-secondary); background:var(--ui-surface, var(--ui-bg)); border-bottom:1px solid var(--ui-border); }
.slls-p2f .p2f-acts { list-style:none; margin:0; padding:0; }
.slls-p2f .p2f-act { display:grid; grid-template-columns:28px minmax(0,1fr) minmax(110px,200px) minmax(80px,auto); align-items:center; column-gap:12px; padding:8px 4px; border-bottom:1px solid var(--ui-border); }
.slls-p2f .p2f-act:last-child { border-bottom:0; }
.slls-p2f .p2f-act.child { padding-left:36px; background:var(--ui-bg-secondary); }
.slls-p2f .p2f-act-ic { display:inline-grid; place-items:center; width:28px; height:28px; border-radius:8px; background:var(--ui-bg-secondary); color:var(--ui-text-secondary); }
.slls-p2f .p2f-act.child .p2f-act-ic { background:transparent; }
.slls-p2f .p2f-act-ic svg { width:15px; height:15px; }
.slls-p2f .p2f-act-ic[data-type="runs"], .slls-p2f .p2f-act-ic[data-type="applied"] { color:var(--ui-c-ready-fg, var(--ui-text-secondary)); }
.slls-p2f .p2f-act-ic[data-type="undo"] { color:var(--ui-c-needs-fg, var(--ui-text-secondary)); }
.slls-p2f .p2f-act-main { min-width:0; }
.slls-p2f .p2f-act-h { display:flex; align-items:center; gap:10px; min-width:0; flex-wrap:wrap; }
.slls-p2f .p2f-act-h b { font-weight:600; overflow-wrap:anywhere; display:-webkit-box; -webkit-line-clamp:2; -webkit-box-orient:vertical; overflow:hidden; }
.slls-p2f .p2f-act-main p { margin:2px 0 0; color:var(--ui-text-secondary); font-size:13px; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slls-p2f .p2f-act-run { display:inline-flex; align-items:center; gap:4px; min-height:24px; padding:0 8px 0 2px; border:1px solid var(--ui-border); border-radius:999px; background:var(--ui-surface, transparent); color:var(--ui-text); font:inherit; font-size:12.5px; cursor:pointer; }
.slls-p2f .p2f-act-run:hover { background:var(--ui-bg-secondary); }
.slls-p2f .p2f-act-run:focus-visible { outline:2px solid var(--ui-focus, var(--ui-accent)); outline-offset:2px; }
.slls-p2f .p2f-act-meta { display:flex; flex-direction:column; align-items:flex-end; font-size:12.5px; color:var(--ui-text-secondary); min-width:0; text-align:right; }
.slls-p2f .p2f-act-meta span { overflow:hidden; text-overflow:ellipsis; white-space:nowrap; max-width:220px; }
.slls-p2f .p2f-act-oc { display:flex; align-items:center; justify-content:flex-end; gap:8px; white-space:nowrap; }
.slls-p2f .p2f-act-more { display:flex; align-items:center; gap:12px; justify-content:center; padding:12px 0 0; }
.slls-p2f .p2f-act-end { text-align:center; margin:12px 0 0; }
@media (max-width: 900px) { .slls-p2f .p2f-act { grid-template-columns:28px minmax(0,1fr) auto; } .slls-p2f .p2f-act-meta { grid-column:2; grid-row:2; flex-direction:row; gap:8px; align-items:center; justify-content:flex-start; text-align:left; } .slls-p2f .p2f-act-oc { grid-column:3; grid-row:1 / span 2; } }
"""

_WIDGET_JS = r"""
function render({ model, el }) {
    // One id per widget, so several widgets on a page keep their own question list.
    const qlistId = `p2f-qlist-${Math.random().toString(36).slice(2, 8)}`;
    const I = {
        sun: `__I_SUN__`, moon: `__I_MOON__`, fullscreen: `__I_FULLSCREEN__`, fullscreenExit: `__I_FULLSCREEN_EXIT__`,
        swap: `__I_SWAP__`, refresh: `__I_REFRESH__`, search: `__I_SEARCH__`, link: `__I_LINK__`, shield: `__I_SHIELD__`,
        scan: `__I_SCAN__`, book: `__I_BOOK__`, database: `__I_DATABASE__`, workflow: `__I_WORKFLOW__`, play: `__I_PLAY__`,
        history: `__I_HISTORY__`, alert: `__I_ALERT__`, check: `__I_CHECK__`, info: `__I_INFO__`, download: `__I_DOWNLOAD__`,
        sync: `__I_SYNC__`, users: `__I_USERS__`, home: `__I_HOME__`, sliders: `__I_SLIDERS__`, listTree: `__I_LIST_TREE__`,
        tick: `__I_TICK__`, guided: `__I_GUIDED__`, later: `__I_LATER__`, minus: `__I_MINUS__`, verify: `__I_VERIFY__`,
    };
    // The five outcomes (sempy_labs.migration._purview_to_fabric._outcomes, the one mapping).
    const OUTCOMES = __P2F_OUTCOMES__;
    const OUTCOME_NOTES = __P2F_OUTCOME_NOTES__;
    const OUTCOME_ICON = { automatic: I.tick, needs: I.info, manual: I.guided, later: I.later, skipped: I.minus };
    const fiveOf = (counts) => OUTCOMES.map((o) => { const parts = {}; o.buckets.forEach((b) => { parts[b] = Number((counts || {})[b] || 0); }); return Object.assign({}, o, { parts, count: Object.values(parts).reduce((a, b) => a + b, 0) }); });
    const outcomeChip = (key, text) => { const o = OUTCOMES.find((x) => x.key === key) || {}; return `<span class="ui-chip p2f-ochip" data-tone="${esc(o.tone || key)}">${OUTCOME_ICON[key] || ""}${esc(text || o.label || key)}</span>`; };
    // Catalog icons (sempy_labs._ui_components.ICONS): what becomes what, and where.
    const G = __GLANCE_ICONS__;
    const gi = (k) => G[k] || G.database;
    // The one chevron for every collapse/expand: it points right, and down when open.
    const CHEV = (open, cls) => `<span class="p2f-chev${open ? " open" : ""}${cls ? ` ${cls}` : ""}" aria-hidden="true"></span>`;
    const ARROW = G.arrow_right;
    const CRUMB_ICON = { domain: "fabric_domain", workspace: "workspace", lakehouse: "lakehouse" };
    const crumbParts = (parts) => (parts || []).map((p) => ({ svg: gi(CRUMB_ICON[p.k] || p.k), name: p.n, planned: !!p.new }));
    const CUR_ICON = { desc: "description", label: "sensitivity_label", tag: "tag", term: "glossary", cls: "classification", product: "data_product", cde: "critical_data_element", owner: "owner" };
    const CUR_LABEL = { desc: "Description", label: "Sensitivity label", tag: "Tags", term: "Glossary terms", cls: "Classifications", product: "Data products", cde: "Critical data elements", owner: "Owners" };
    const CUR_SHORT = { desc: "Description", label: "Label", tag: "Tag", term: "Glossary", cls: "Classification", product: "Product", cde: "CDE", owner: "Owner" };
    const CUR_CODE = { glossary_terms: "term", classifications: "cls", data_products: "product", critical_data_elements: "cde" };
    const OUT_TEXT = { go: "Migrates with it", later: "Coming later", kept: "Kept" };
    const OUT_HINT = { go: "copied to the matched Fabric item", later: "kept, ready to migrate later", kept: "kept in the migration record; Fabric has no place for it on this item" };
    const TIER_TEXT = { high: "High confidence", medium: "Medium confidence", low: "Low confidence", guided: "Manual" };
    const FAB_ICON = { create_shortcut: "shortcut", reuse_shortcut: "shortcut", delete_shortcut: "shortcut", create_mirror: "mirrored_database", reuse_mirror: "mirrored_database", start_mirror: "mirrored_database", stop_mirror: "mirrored_database", delete_mirror: "mirrored_database", update_mirror_tables: "mirrored_database",
        create_domain: "fabric_domain", reuse_domain: "fabric_domain", delete_domain: "fabric_domain", set_domain_description: "fabric_domain", restore_domain_description: "fabric_domain", assign_workspace_domain: "workspace", restore_workspace_domain: "workspace",
        guided_landing: "guided", set_item_description: "description", restore_item_description: "description", set_item_label: "sensitivity_label", manual_label: "sensitivity_label", apply_item_tags: "tag", remove_item_tags: "tag", create_tag: "tag", reuse_tag: "tag", delete_tag: "tag" };
    const SRC_ICON = [[/snowflake/i, "snowflake"], [/amazon s3|google cloud storage|\bs3\b/i, "s3_bucket"], [/\bsap\b/i, "sap"], [/data lake|blob|azure files|onelake|storage/i, "storage_account"], [/sql|postgres|mysql|oracle|cosmos|bigquery|database/i, "sql_database"]];
    const srcIcon = (source) => (SRC_ICON.find(([re]) => re.test(String(source || ""))) || [0, "database"])[1];
    const tierPill = (t) => t ? `<span class="gl-pill t-${esc(t)}">${esc(TIER_TEXT[t] || t)}</span>` : "";
    const curIcon = (code, outcome) => `<span class="gl-cur ${esc(outcome)}" title="${esc(`${CUR_LABEL[code]}: ${OUT_HINT[outcome] || outcome}`)}" aria-label="${esc(`${CUR_LABEL[code]}: ${OUT_TEXT[outcome] || outcome}`)}" role="img">${gi(CUR_ICON[code])}</span>`;
    const curChip = (code, outcome, n, top) => `<span class="gl-chip ${esc(outcome)}" title="${esc(`${CUR_LABEL[code]}: ${OUT_HINT[outcome] || outcome}${(top || []).length ? ` (${top.join(", ")})` : ""}`)}">${gi(CUR_ICON[code])}${esc(CUR_LABEL[code])}${n ? ` \u00b7 ${esc(Number(n).toLocaleString())}` : ""}</span>`;
    const curValue = (code, outcome, n, first) => `<span class="gl-chip ${esc(outcome)}" title="${esc(`${CUR_LABEL[code]}: ${OUT_HINT[outcome] || outcome}`)}">${gi(CUR_ICON[code])}${esc(CUR_SHORT[code])}${code !== "desc" && first ? `: ${esc(first)}` : ""}${n > 1 && code !== "desc" ? ` +${esc(n - 1)}` : ""}</span>`;
    const mapSide = (o, after) => ({ svg: gi((o || {}).i), type: (o || {}).type, name: (o || {}).name, sub: (o || {}).sub, tone: (o || {}).tone || "", after: after || "" });
    const isGuid = (v) => /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(String(v || ""));
    // The last path segment of a URL-like name; a segment with an unclosed ")" (as in
    // "SAP S/4HANA)") is joined back to the one before it.
    const shortName = (label) => {
        const v = String(label || "");
        // A collection key ("collection|@sales|*") reads as the collection's name.
        const coll = /^collection\|@?([^|]+)(\|.*)?$/.exec(v);
        if (coll) return `${coll[1]} collection`;
        if (!/:\/\//.test(v)) return v;
        const parts = v.replace(/[?#].*$/, "").split("/").filter(Boolean);
        let out = parts.pop() || v;
        const bal = (x) => (x.match(/\(/g) || []).length - (x.match(/\)/g) || []).length;
        while (bal(out) < 0 && parts.length && !/:$/.test(parts[parts.length - 1])) out = parts.pop() + "/" + out;
        return out;
    };
    // The panes (one per engine view) and the journey steps that show them. A step shows
    // a pane, and for Decide one of its views (dtab); the current step is derived from
    // them, so every link that opens a pane or view lights the right step.
    const TABS = [["connect", "Overview"], ["inventory", "Discover"], ["decide", "Decide"], ["tasks", "Requests"], ["execute", "Run"], ["history", "History"], ["readiness", "Verify"]];
    const STEPS = [
        ["overview", "Overview", I.home, "connect"], ["connect", "Connect", I.link, "connect"], ["discover", "Discover", I.scan, "inventory"],
        ["policy", "Policy", I.sliders, "decide", "policy"], ["plan", "Plan", I.listTree, "decide", "worklist"],
        ["run", "Run", I.play, "execute"], ["verify", "Verify", I.verify, "readiness"], ["requests", "Requests", I.users, "tasks", null, true], ["history", "History", I.history, "history", null, true],
    ];
    const DTAB_STEP = { policy: "policy", byrule: "plan", rules: "plan", worklist: "plan", where: "plan", all: "plan" };
    const TAB_STEP = { inventory: "discover", execute: "run", readiness: "verify", tasks: "requests", history: "history" };
    function curStep() {
        if (s.tab === "connect") return s.connectView || (connected() ? "overview" : "connect");
        if (s.tab === "decide") return DTAB_STEP[dtab()] || "plan";
        return TAB_STEP[s.tab] || "overview";
    }
    const DISPOSITION_CLASS = { "Execute": "d-execute", "Guided": "d-guided", "Preserve/defer": "d-preserve", "Gap": "d-gap", "Stretch": "d-stretch" };
    // Coverage dispositions in the five outcome words.
    const DISPOSITION_WORD = { "Execute": "Automatic", "Guided": "Manual", "Preserve/defer": "Later", "Gap": "Not supported", "Stretch": "Later" };
    const dispWord = (d) => DISPOSITION_WORD[d] || d;
    const RESULT_CLASS = { authorized: "good", denied: "bad", unknown: "warn" };
    const EXTRACTION_CLASS = { extracted: "good", extracted_empty: "good", not_present: "", partial: "warn", denied: "warn", failed: "bad", not_extracted: "warn", skipped: "warn", in_progress: "warn" };
    // Every value that came from Purview, Fabric or the state is untrusted: it is only ever
    // inserted through esc(), never as markup, and never followed as a link (FR-36).
    const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
    const pill = (text, cls) => {
        // One consistent color per disposition and per status, everywhere (chips, bars, charts).
        const tone = K.tone(cls && cls.indexOf("d-") === 0 ? cls.slice(2) : String(text || "").replace(/ /g, "_"));
        return tone ? `<span class="ui-chip" data-tone="${tone}">${esc(text)}</span>` : `<span class="slls-p2f-pill ${cls || ""}">${esc(text)}</span>`;
    };
    const label = (value) => String(value || "").replace(/_/g, " ");
    // An accepted suggestion decides everything it covers (a destination: its whole group).
    const acceptText = (covers) => covers && covers.text ? `Accept for ${covers.text}` : "Accept";
    const s = { tab: model.get("tab") || "connect", objectQuery: "", sugSelect: {}, form: Object.assign({}, model.get("form") || {}) };
    try { s.noticeSeen = localStorage.getItem("slls-p2f-notice-seen") || undefined; } catch (e) { /* storage may be blocked */ }
    // A click is only a request: in Fabric each action runs as a notebook statement.
    // Until the notebook reports it busy, the widget says the request is waiting, and
    // after a while that the notebook has not picked it up (seen live: a stopped
    // session left a click with no visible effect).
    const EXECUTE_ACTIONS = ["execute", "execute_continue", "execute_wave"];
    const unfinished = () => (s.outbox || []).filter((a) => a.seq > Number((model.get("done") || {}).seq || 0));
    // A request the tool makes by itself, not the person: its result is not toasted.
    const bgDispatch = (action, payload = {}) => { s.bg = true; try { dispatch(action, payload); } finally { s.bg = false; } };
    const dispatch = (action, payload = {}) => {
        if (typeof askTag === "function") payload = askTag(action, payload);
        s.pending = { action, at: Date.now() };
        s.lastAction = action;
        if (EXECUTE_ACTIONS.includes(action) && s.tab === "execute" && typeof drawExecute === "function") drawExecute();
        // The button clicked for this request shows that it is working.
        if (s.clicked && Date.now() - s.clicked.at < 1000) { s.working = s.clicked.sel; s.workingLabel = s.clicked.label; s.workingAction = action; s.workingResult = false; }
        s.clicked = null;
        s.seq = Number(model.get("run") || 0) + 1;
        // Requests the person started report their result as a toast; background
        // refreshes (opening a page, loading pickers) stay silent.
        if (!s.bg) s.userReq = { seq: s.seq, doneAt: null };
        // While the notebook works, the browser merges unsent changes, so a later
        // request would replace an earlier one (seen in Fabric: a sign-in clicked while
        // the state opened was lost). Each request carries the ones not finished yet;
        // the notebook runs each request once, in order.
        const msg = { action, ...payload, seq: s.seq };
        s.outbox = unfinished().concat([msg]);
        model.set("pending_action", s.outbox.length > 1 ? Object.assign({}, msg, { _requests: s.outbox.slice(0, -1) }) : msg);
        model.set("run", Number(model.get("run") || 0) + 1);
        model.save_changes();
        if (typeof drawStatus === "function") drawStatus();
    };
    // Suggestions and comments other sessions (agents, colleagues) save are noticed with
    // a version check in the notebook: on a tab switch, when the page regains focus, and
    // every few minutes while someone is using the tool. It never re-plans, and it does
    // not keep an unattended Spark session awake.
    const POLL_MIN_MS = 15000, POLL_EVERY_MS = 120000, POLL_ACTIVE_MS = 900000;
    const pollReviews = () => {
        if (!s.kernelHeard || !root.isConnected) return;
        if (!connected() || model.get("busy") || s.pending || !plan().plan_id || unfinished().length) return;
        if (typeof document !== "undefined" && document.visibilityState === "hidden") return;
        if (Date.now() - (s.polledAt || 0) < POLL_MIN_MS) return;
        s.polledAt = Date.now();
        model.set("pending_action", { action: "poll_reviews" });
        model.set("run", Number(model.get("run") || 0) + 1);
        model.save_changes();
    };
    const PENDING_STALL_MS = 20000;
    const KERNEL_SILENT_MS = 180000;
    const clock = (ms) => { const t = Math.max(0, Math.floor(ms / 1000)); return `${Math.floor(t / 60)}:${String(t % 60).padStart(2, "0")}`; };

    const root = document.createElement("div");
    root.className = "slls-p2f";
    el.appendChild(root);
    const K = sllsKit(root, { storageKey: "sllsP2f" });
    const REVIEW_DONE = { defer: "Move to Later", exclude: "Skip", acknowledge: "Acknowledge" };
    // Reopen is the existing inverse of every review status, so Undo only sends that action.
    function toastReview(payload) {
        if (!payload || !REVIEW_DONE[payload.op] || !payload.selection) return;
        // "All N matching" no longer matches once hidden: Undo reopens what that change recorded.
        const selection = payload.selection.all || payload.selection.explore ? { undo_key: payload.undo_key } : payload.selection;
        K.toast(`${REVIEW_DONE[payload.op]} sent to the notebook.`, { undo: () => dispatch("bulk", bulkPayload("reopen", selection)), hold: () => !!model.get("busy") || !!s.pending });
    }
    const applyTheme = () => {
        root.classList.remove("slls-p2f-dark", "slls-p2f-auto");
        const dark = model.get("dark_mode");
        if (dark === true) root.classList.add("slls-p2f-dark");
        else if (dark == null) root.classList.add("slls-p2f-auto");
    };
    applyTheme();

    root.innerHTML = `
        <div class="slls-p2f-header">
            <div class="slls-p2f-mark">${I.sync}</div>
            <div class="slls-p2f-heading"><h2 class="slls-p2f-title">Purview to Fabric Migration</h2><div class="slls-p2f-subtitle" data-subtitle></div></div>
            <span class="p2f-hbusy" data-hdr-busy data-testid="header-busy" hidden aria-hidden="true"></span>
            <button type="button" class="p2f-hnotice" data-hdr-notice data-testid="header-notice" hidden></button>
            <button class="sl-reload-btn" data-reload title="Reload workspaces">${I.refresh}</button>
            <button class="sl-change-btn" data-change title="Change Purview account or migration state">${I.swap}</button>
            <button class="sl-theme-btn" data-palette title="Command palette (Ctrl+K)" aria-label="Command palette">\u2318</button>
            <button class="sl-theme-btn" data-density-toggle data-testid="density-toggle" title="Compact or comfortable rows" aria-label="Toggle row density" aria-pressed="false">\u2195</button>
            <button class="sl-theme-btn" data-help title="Shortcuts and tour (?)" aria-label="Shortcuts and tour">?</button>
            <button class="sl-theme-btn" data-fullscreen title="Full screen"></button>
            <button class="sl-theme-btn" data-theme title="Toggle light/dark mode"></button>
        </div>
        <div class="p2f-layout">
            <nav class="p2f-rail" data-rail aria-label="Migration steps" data-testid="journey-rail"></nav>
            <div class="slls-p2f-body p2f-canvas" data-canvas>
            ${K.svg.defs}
            <div class="ui-crumbbar" data-crumbbar aria-live="polite"></div>
            <div data-status data-testid="status" role="status" aria-live="polite"></div>
            <div data-device-code></div>
            ${TABS.map(([key]) => `<div class="slls-p2f-pane" data-pane="${key}"></div>`).join("")}
            <div class="slls-p2f-attribution">__SLLS_ATTRIBUTION__</div>
            </div>
        </div>`;
    const $ = (selector) => root.querySelector(selector);
    const pane = (key) => root.querySelector(`[data-pane="${key}"]`);

    const themeBtn = $("[data-theme]");
    const drawThemeButton = () => { themeBtn.innerHTML = model.get("dark_mode") ? I.sun : I.moon; };
    themeBtn.addEventListener("click", () => { model.set("dark_mode", !model.get("dark_mode")); model.save_changes(); });
    sllsSetupFullscreen(root, $("[data-fullscreen]"), "slls-p2f-fs", I.fullscreen, I.fullscreenExit);
    $("[data-change]").addEventListener("click", () => { s.tab = "connect"; s.connectView = "connect"; s.connFormOpen = true; draw(); });
    $("[data-reload]").addEventListener("click", () => dispatch("reload_workspaces"));

    // ---------------------------------------------------------------- Connect form (built once)
    const connectPane = pane("connect");
    connectPane.innerHTML = `
        <div data-home-cta></div>
        <div data-home></div>
        <details class="slls-p2f-connectbox" data-connect-box open><summary>Connection and permissions</summary>
        <div class="p2f-head" data-testid="connect-head"><div><h2>Connect</h2><p>The Purview account to migrate, and the lakehouse that keeps this migration's state.</p></div></div>
        <div class="slls-p2f-grid">
            <div class="p2f-connform">
                <div class="slls-p2f-card">
                    <div class="slls-p2f-card-head">${I.link}<h3 class="slls-p2f-card-title">Connect</h3></div>
                    <p class="slls-p2f-hint">Choose the Purview account to migrate and the lakehouse that stores this migration's state. Sharing that lakehouse shares the migration history, never tokens or approvals.</p>
                    <label class="slls-p2f-field"><span>Purview account</span><input class="slls-p2f-input" data-form="purview_account" placeholder="e.g. contoso-purview" autocomplete="off" spellcheck="false"></label>
                    <div class="slls-p2f-field"><span>Migration workspace</span><div class="slls-p2f-row" data-ws></div></div>
                    <div class="slls-p2f-field"><span>Migration-state lakehouse</span><div class="slls-p2f-row" data-lh></div></div>
                    <div class="slls-p2f-field"><span>Purview authentication</span>
                        <div class="slls-p2f-segment p2f-auth" data-auth role="group" aria-label="Purview sign-in method">
                            <button type="button" data-auth-mode="default">Notebook credential</button>
                            <button type="button" data-auth-mode="device_code">Microsoft sign-in</button>
                            <button type="button" data-auth-mode="key_vault">Service principal</button>
                        </div>
                    </div>
                    <div data-kv>
                        <label class="slls-p2f-field"><span>Key Vault URI</span><input class="slls-p2f-input" data-form="key_vault_uri" placeholder="https://my-vault.vault.azure.net/" autocomplete="off"></label>
                        <label class="slls-p2f-field"><span>Secret name: tenant ID</span><input class="slls-p2f-input" data-form="key_vault_tenant_id" autocomplete="off"></label>
                        <label class="slls-p2f-field"><span>Secret name: client ID</span><input class="slls-p2f-input" data-form="key_vault_client_id" autocomplete="off"></label>
                        <label class="slls-p2f-field"><span>Secret name: client secret</span><input class="slls-p2f-input" data-form="key_vault_client_secret" autocomplete="off"></label>
                        <p class="slls-p2f-hint">Only secret <em>names</em> are entered here; values are read from Key Vault at run time and never saved.</p>
                    </div>
                    <p class="slls-p2f-hint" data-device-hint>Fabric notebooks cannot get Purview tokens for the notebook identity, so the tool asks you to sign in to Purview with a code. Some organizations block this sign-in method (Conditional Access); use a service principal from Key Vault then.</p>
                    <button class="slls-p2f-btn primary" data-connect>${I.link}<span>Connect</span></button>
                </div>
            </div>
            <div data-connection></div>
        </div>
        <div data-preflight></div></details>`;
    connectPane.querySelectorAll("[data-form]").forEach((input) => {
        input.value = s.form[input.dataset.form] || "";
        input.addEventListener("input", () => { s.form[input.dataset.form] = input.value; });
    });
    const wsPicker = namedSelect({
        placeholder: "Select a workspace", searchPlaceholder: "Search workspaces", ariaLabel: "Migration workspace", emptyLabel: "No workspaces",
        onChange: (value) => {
            s.form.workspace_id = value; s.form.workspace_name = wsPicker.label; s.form.lakehouse_id = ""; s.form.lakehouse_name = "";
            drawPickers();
            if (!(model.get("lakehouses") || {})[value]) dispatch("load_lakehouses", { workspace_id: value });
        },
    });
    const lhPicker = namedSelect({
        placeholder: "Select a lakehouse", searchPlaceholder: "Search lakehouses", ariaLabel: "Migration-state lakehouse", emptyLabel: "No lakehouses in this workspace",
        onChange: (value) => { s.form.lakehouse_id = value; s.form.lakehouse_name = lhPicker.label; },
    });
    $("[data-ws]").appendChild(wsPicker.el);
    $("[data-lh]").appendChild(lhPicker.el);
    const drawPickers = () => {
        const toOptions = (items) => (items || []).map((x) => ({ value: x.id, label: x.name }));
        wsPicker.setOptions(toOptions(model.get("workspaces")), s.form.workspace_id || "");
        lhPicker.setOptions(toOptions((model.get("lakehouses") || {})[s.form.workspace_id]), s.form.lakehouse_id || "");
        const busy = !!model.get("busy");
        wsPicker.setDisabled(busy); lhPicker.setDisabled(busy);
    };
    const drawAuth = () => {
        const mode = s.form.auth_mode || "default";
        connectPane.querySelectorAll("[data-auth-mode]").forEach((b) => { b.classList.toggle("active", b.dataset.authMode === mode); b.setAttribute("aria-pressed", String(b.dataset.authMode === mode)); });
        $("[data-kv]").style.display = mode === "key_vault" ? "" : "none";
        $("[data-device-hint]").style.display = mode === "key_vault" ? "none" : "";
    };
    connectPane.querySelectorAll("[data-auth-mode]").forEach((b) => b.addEventListener("click", () => { s.form.auth_mode = b.dataset.authMode; drawAuth(); }));
    $("[data-connect]").addEventListener("click", () => dispatch("connect", { form: Object.assign({}, s.form) }));

    // ---------------------------------------------------------------- Sections
    // Divs, not <dl>: notebook hosts restyle dt/dd (seen in Fabric: labels and values drifted apart).
    const facts = (rows) => `<div class="slls-p2f-facts" role="list">${rows.map(([k, v, mono, html]) => `<div class="p2f-fr" role="listitem"><span class="p2f-fk">${esc(k)}</span><span class="p2f-fv ${mono ? "slls-p2f-mono" : ""}">${html ? v : v === undefined || v === null || v === "" ? '<span class="slls-p2f-muted">&ndash;</span>' : esc(v)}</span></div>`).join("")}</div>`;
    const card = (icon, title, body, extra = "") => `<div class="slls-p2f-card"><div class="slls-p2f-card-head">${icon}<h3 class="slls-p2f-card-title">${esc(title)}</h3>${extra}</div>${body}</div>`;
    const table = (headers, rows, empty) => rows.length
        ? `<div class="slls-p2f-tablewrap" tabindex="0"><table class="slls-p2f-table"><thead><tr>${headers.map((h) => h ? `<th>${esc(h)}</th>` : '<td aria-hidden="true"></td>').join("")}</tr></thead><tbody>${rows.join("")}</tbody></table></div>`
        : `<div class="slls-p2f-empty">${K.empty("inbox", empty)}</div>`;
    const banner = (kind, icon, html) => `<div class="slls-p2f-banner ${kind}">${icon}<div>${html}</div></div>`;
    const connected = () => { const c = model.get("connection") || {}; return !!c.migration_id && !c.blocked; };
    const coverage = () => model.get("coverage") || {};

    // Only Microsoft sign-in pages are linked; anything else is shown as text (FR-36).
    const SIGN_IN_URL = /^https:\/\/(www\.)?microsoft\.com\/devicelogin\/?$|^https:\/\/login\.microsoft(online)?\.com\/[A-Za-z0-9_\-\/.?=&]*$/;
    // The code is shown in the global area, never inside the Connection card: a
    // connect started with device code clears the connection first, and the card
    // only renders once a connection exists (seen in Fabric: no code was ever shown).
    function deviceCodeBanner() {
        const d = model.get("device_code") || {};
        if (d.state === "waiting") {
            const url = SIGN_IN_URL.test(d.verification_uri || "") ? `<a href="${esc(d.verification_uri)}" target="_blank" rel="noopener noreferrer">${esc(d.verification_uri)}</a>` : esc(d.verification_uri);
            return banner("", I.shield, `<strong>Sign in to Purview.</strong> Open ${url} and enter the code <span class="slls-p2f-mono"><strong>${esc(d.user_code)}</strong></span>. Sign in with the account you use in Fabric; the tool continues when you finish. The code expires at ${esc(d.expires_on)}.`);
        }
        if (d.state === "failed") return banner("error", I.alert, `<strong>Purview sign-in did not complete.</strong> ${esc(d.message)} If your organization blocks device code sign-in, use a service principal from Key Vault.`);
        return "";
    }
    function drawDeviceCode() { $("[data-device-code]").innerHTML = deviceCodeBanner(); }
    function deviceCodeCard() {
        const c = model.get("connection") || {};
        const d = model.get("device_code") || {};
        if ((c.purview_sign_in_needed || c.purview_auth_failure === "notebook_identity_unsupported") && !["waiting", "failed"].includes(d.state)) {
            // A choice, not an error: Fabric does not issue Purview tokens for the notebook identity.
            const mode = s.form.auth_mode || "default";
            const lead = c.blocked ? "Choose how to sign in to Purview." : "Your saved migration is open. Sign in to Purview to read it again.";
            return `<div data-testid="purview-sign-in-choice">${banner("info", I.info, `<strong>${lead}</strong> Fabric does not issue Purview tokens for the notebook identity. <div class="slls-p2f-row" style="margin-top:8px"><button class="slls-p2f-btn ${mode === "key_vault" ? "" : "primary"}" data-device-sign-in data-testid="purview-sign-in-device-code" ${busyAttr()}>${I.shield}<span>Sign in to Purview</span></button><button class="slls-p2f-btn ${mode === "key_vault" ? "primary" : ""}" data-choose-key-vault data-testid="purview-sign-in-key-vault" ${busyAttr()}>${I.link}<span>Use a service principal (Key Vault)</span></button></div>`)}</div>`;
        }
        return "";
    }
    function drawConnection() {
        const c = model.get("connection") || {};
        const box = $("[data-connection]");
        if (!c.purview_account) {
            connectPane.classList.remove("p2f-conn-collapsed");
            box.innerHTML = card(I.info, "How this works", `<p class="slls-p2f-hint">The tool reads Purview and never changes it. Each phase &mdash; Inventory, Definitions, Data and Associations &mdash; is planned, reviewed and approved before anything is written to Fabric, and every step is recorded so the migration can be resumed or handed to a colleague.</p>`);
            return;
        }
        if (c.opening) { box.innerHTML = ""; return; }
        const expText = (x) => x.state === "present" ? "available" : x.state === "absent" ? "not in this account" : x.reason === "ACCESS_DENIED" ? "no access" : "not checked yet";
        const exp = Object.values(c.experiences || {}).map((x) => `${pill(`${x.label}: ${expText(x)}`, x.state === "present" ? "good" : x.reason === "ACCESS_DENIED" ? "bad" : "")}${x.state !== "present" && x.state !== "absent" && x.reason !== "ACCESS_DENIED" ? ` <button class="slls-p2f-link" data-preflight-run data-testid="experience-check">Check</button>` : ""} `).join("");
        const choice = deviceCodeCard();
        const blocked = (c.blocked && !c.purview_sign_in_needed ? banner("error", I.alert, `<strong>Blocked.</strong> ${esc(c.message)}`) : "") +
            (c.source_access && c.source_access.available === false && !choice ? banner("", I.info, `<strong>Purview not readable.</strong> ${esc(c.source_access.detail)}`) : "") +
            (c.read_only ? banner("error", I.alert, `<strong>Read-only.</strong> ${esc(c.read_only)}`) : "");
        const d = model.get("device_code") || {};
        const healthy = connected() && !choice && !blocked && !["waiting", "failed"].includes(d.state);
        const collapsed = healthy && !s.connFormOpen;
        connectPane.classList.toggle("p2f-conn-collapsed", collapsed);
        const actor = (c.actor || {}).name || c.purview_identity || "";
        const summary = collapsed ? `<div class="p2f-connect-health" data-testid="connect-summary"><div class="p2f-health-title">${I.check}<div><h3>Connected and ready</h3><p>Purview is read only. Fabric changes still need your approval.</p></div><button class="slls-p2f-btn" data-conn-change data-testid="connect-change">Change connection\u2026</button></div><div class="p2f-health-facts">${[["Signed in as", actor], ["Purview account", c.purview_account], ["Migration workspace", c.workspace_name], ["State lakehouse", (String(c.state_store || "").match(/lakehouse '([^']+)'/) || [])[1] || s.form.lakehouse_name || "Saved migration state"]].map(([k,v]) => `<div><span>${esc(k)}</span><b>${esc(v || "Not recorded")}</b></div>`).join("")}</div>${exp ? `<div class="p2f-exps">${exp}</div>` : ""}</div>` : "";
        const tech = `<details class="p2f-more" data-testid="connect-tech"><summary>Technical details</summary>${facts([["Tenant hash", c.tenant_id, true], ["Migration ID", c.migration_id, true], ["Migration state", c.state_store]])}</details>`;
        const fconns = model.get("connections") || [];
        const made = ((model.get("history") || {}).connections || []).filter((x) => !x.deleted_at).length;
        const fabricConns = connected() ? `<div class="p2f-connect-fabric" data-testid="connect-fabric-connections"><div class="p2f-health-title">${I.link}<div><h3>Fabric connections</h3><p>${fconns.length ? `${esc(num(fconns.length))} listed for you` : "Listed when a change needs one"}${made ? ` · ${esc(num(made))} created here` : ""}. Shortcuts and mirrors read sources through them; source credentials from Purview are never reused.</p></div><div class="p2f-cc-acts"><button type="button" class="slls-p2f-btn" data-load-connections data-testid="connect-refresh-connections">${I.refresh}<span>Refresh</span></button><button type="button" class="slls-p2f-btn" data-cc-open data-cc-label="" data-testid="connect-create-connection">${I.link}<span>Create connection\u2026</span></button></div></div><p class="p2f-fine">Anything this tool can't create (on-premises gateways, other types) can be created in Fabric under Settings > Manage connections and gateways, then reused here. <a href="https://learn.microsoft.com/en-us/fabric/data-factory/data-source-management" target="_blank" rel="noopener">Learn how</a></p></div>` : "";
        box.innerHTML = collapsed ? summary + fabricConns + tech : card(I.shield, "Connection", choice + blocked + facts([
            ["Tenant", c.tenant_id ? "Verified (same as the migration)" : ""], ["Purview account", c.purview_account], ["Signed in as", c.purview_identity],
            ["Sign-in method", c.purview_auth], ["Workspace", c.workspace_name], ["Actor", (c.actor || {}).name],
        ]) + (exp ? `<div class="p2f-exps">${exp}</div>` : "") + fabricConns + tech, healthy && !collapsed ? `<button class="slls-p2f-btn" data-conn-change data-testid="connect-change">Done</button>` : "");
    }
    function drawPreflight() {
        const p = model.get("preflight") || {};
        const box = $("[data-preflight]");
        if (!p.checks) { box.innerHTML = ""; return; }
        const rows = p.checks.map((x) => {
            const tone = RESULT_CLASS[x.result] || "warn";
            const denied = ["bad", "error"].includes(tone), allowed = ["good", "ok", "success"].includes(tone);
            const text = allowed ? "Available" : denied ? "Needs access" : "Check when you run";
            const operation = String(x.operation || "").replace(/^Inventory Purview /, "Read Purview ");
            return `<li data-testid="permission-check" data-tone="${allowed ? "done" : denied ? "needs" : "manual"}">${allowed ? I.check : denied ? I.alert : I.info}<div><b>${esc(operation)}</b><p>${esc(x.detail || (allowed ? "You can do this with the current sign-in." : denied ? "Ask an administrator for access, then recheck." : "This can only be confirmed when an approved change runs."))}</p><details class="p2f-more"><summary>Permission details</summary>${esc(x.requires)}</details></div><span class="ui-chip" data-tone="${allowed ? "done" : denied ? "blocked" : "needs"}">${esc(text)}</span></li>`;
        }).join("");
        const ws = p.workspaces || {};
        const denied = p.checks.filter((x) => x.result === "denied").length;
        const expanded = !connected() || denied || !!s.permissionsOpen;
        box.innerHTML = `<div class="p2f-permissions"><details data-permission-details data-testid="permission-disclosure" ${expanded ? "open" : ""}><summary>${I.shield}<span><b>Permissions</b><small>${denied ? `${num(denied)} need access \u00b7 review before running` : "Available checks and what will be confirmed when you run"}</small></span></summary><div class="p2f-permission-body"><p class="slls-p2f-hint">These checks change nothing. Green is available, amber needs confirmation when you run, and red needs access first. ${esc(ws.statement)}</p><ul class="p2f-checklist" data-testid="permission-checklist">${rows}</ul></div></details><button class="slls-p2f-btn" data-preflight-run ${model.get("busy") ? "disabled" : ""}>${I.refresh}<span>Recheck</span></button></div>`;
        box.querySelector("[data-permission-details]").addEventListener("toggle", (event) => { s.permissionsOpen = event.target.open; });
    }

    function drawInventory() {
        const box = pane("inventory");
        if (!connected()) { box.innerHTML = `<div class="slls-p2f-empty">Connect to a Purview account first.</div>`; return; }
        const snap = model.get("snapshot") || {};
        const prog = model.get("progress") || {};
        const busy = !!model.get("busy");
        const statusText = ({ complete: "Complete", incomplete: "Incomplete", in_progress: busy ? "Running" : "Interrupted: Read again continues it" }[snap.status] || "Not run") + ((model.get("connection") || {}).source_access?.available === false && snap.snapshot_id ? " (saved)" : "");
        const statusClass = { complete: "good", incomplete: "warn", in_progress: busy ? "" : "bad" }[snap.status] || "";
        const unit = (n) => Number(n).toLocaleString();
        const counter = prog.done !== undefined && prog.done !== null ? `: ${unit(prog.done)}${prog.of ? ` of ${unit(prog.of)}` : ""} ${esc(prog.unit || "")}` : "";
        const where = prog.label ? ` ${esc(label(prog.label))}` : "";
        const stepText = prog.total ? ` \u00b7 scope ${esc(Math.min(prog.current + 1, prog.total))} of ${esc(prog.total)}` : "";
        const share = prog.of ? prog.done / prog.of : prog.total ? prog.current / prog.total : 0;
        const progress = busy && (prog.total || prog.phase) ? `<div class="slls-p2f-progress"><div class="slls-p2f-track"><div class="slls-p2f-fill" style="width:${Math.round(100 * Math.min(1, share))}%"></div></div><div class="slls-p2f-progress-label">${esc(prog.phase || "Reading")}${prog.phase && prog.phase !== "Reading" ? "" : where}${counter}${stepText} \u00b7 <span data-elapsed>${clock(Date.now() - (s.busySince || Date.now()))}</span></div></div>` : "";
        const conn = model.get("connection") || {};
        const cov = coverage();
        const vis = cov.visibility || {};
        // Scopes only denied by permissions are a limit, not a failure: amber, still "incomplete" (AC-03.2).
        const visKind = vis.complete ? "success" : vis.severity === "access" ? "warn" : "error";
        const visBanner = vis.statement && !vis.complete ? `<div data-testid="visibility-banner" data-severity="${esc(vis.severity || "error")}">${banner(visKind, visKind === "warn" ? I.info : I.alert, esc(vis.statement))}</div>` : "";
        // Purview cannot be read in this session: the snapshot shown is the saved one.
        const access = conn.source_access || {};
        const savedOnly = access.available === false && snap.snapshot_id ? `<div data-testid="saved-snapshot">${banner("info", I.info, `<b>Saved snapshot from ${esc(snap.completed_at || snap.started_at)}, not refreshed in this session.</b> ${esc(access.detail || "")}`)}</div>` : "";
        const partner = cov.partner_consideration ? banner("error", I.alert, esc(cov.partner_consideration)) : "";
        const head = pageHead("Discover", "What Purview holds, and what happens to it in Fabric. Purview is only read.", `${snap.status ? pill(statusText, statusClass) : ""}<button class="slls-p2f-btn ${snap.snapshot_id ? "" : "primary"}" data-inventory data-testid="discover-read" ${busy ? "disabled" : ""}>${snap.snapshot_id ? I.refresh : I.play}<span>${snap.snapshot_id ? "Read Purview again" : "Read Purview"}</span></button>${snap.snapshot_id ? `<button class="slls-p2f-btn primary" data-assessment="html" ${busyAttr()}>${I.download}<span>Assessment report</span></button>` : ""}`);
        const note = `<p class="slls-p2f-hint p2f-oneline">${I.sync} An interrupted read continues where it stopped. <details class="p2f-more"><summary>Learn more</summary><p>Reads the accessible Data Map and Unified Catalog metadata and saves progress while it runs, so an interrupted read is never mistaken for a complete one. ${conn.session_timeout_minutes ? `This notebook's Spark session stops after ${esc(conn.session_timeout_minutes)} idle minutes` : "A long read can outlast the notebook's Spark session idle timeout"}; change it from the session status at the bottom left of the notebook, or in Workspace settings \u2192 Data Engineering/Science \u2192 Spark settings \u2192 Jobs.</p><p>${esc(AGENT_NOTE)}</p></details></p>`;
        if (!snap.snapshot_id) { box.innerHTML = head + savedOnly + progress + card(I.scan, "Nothing read yet", note); return; }
        box.innerHTML = head + savedOnly + visBanner + partner + progress + estateTiles(cov) + `<div class="p2f-cols">${sourcesCard(cov)}${readinessCard(cov)}</div>` + objectsCard(cov) + (plan().plan_id ? exploreHtml() : "") + discoverTech(snap, statusText, cov) + note;
        const tech = box.querySelector("[data-tech]");
        if (tech) tech.addEventListener("toggle", () => { s.techOpen = tech.open; });
    }
    // What each disposition means for the estate tiles: it moves, it waits, or Fabric has no place.
    const DISP_FATE = { Execute: "moves", Stretch: "moves", Guided: "moves", "Preserve/defer": "later", Gap: "unsupported" };
    const otone = (key) => (OUTCOMES.find((o) => o.key === key) || {}).tone || key;
    const FATE_TONE = [["moves", otone("automatic"), "Moves"], ["later", otone("later"), "Later"], ["unsupported", otone("skipped"), "Not supported"]];
    function fateOf(dispositions) {
        const f = { moves: 0, later: 0, unsupported: 0 };
        Object.entries(dispositions || {}).forEach(([d, n]) => { f[DISP_FATE[d] || "later"] += Number(n) || 0; });
        return f;
    }
    function estateTiles(cov) {
        const caps = cov.by_capability || [];
        const capOf = (test) => caps.filter((c) => c.kind === "definition" && test(c.capability)).reduce((a, c) => { a.count += c.count; Object.entries(c.dispositions || {}).forEach(([d, n]) => { a.d[d] = (a.d[d] || 0) + n; }); return a; }, { count: 0, d: {} });
        const srcs = cov.by_source || [];
        const src = { count: srcs.length, d: {} };
        srcs.forEach((x) => { src.d[x.disposition] = (src.d[x.disposition] || 0) + 1; });
        const tiles = [
            ["Governance domains", capOf((c) => c === "Governance domains"), "fabric_domain"],
            ["Collections", capOf((c) => c === "Collections"), "folder"],
            ["Data source types", src, "database"],
            ["Assets", capOf((c) => c === "Technical assets"), "table"],
            ["Glossary terms", capOf((c) => /^Glossary terms/.test(c)), "glossary"],
            ["Classifications", capOf((c) => c === "Classification definitions"), "classification"],
            ["Data products", capOf((c) => c === "Data products"), "data_product"],
            ["Critical data elements", capOf((c) => c === "Critical data elements"), "critical_data_element"],
        ].filter(([name, x]) => x.count || name === "Assets");
        const html = tiles.map(([name, x, icon]) => {
            const f = fateOf(x.d);
            const parts = FATE_TONE.map(([k, tone, l]) => ({ n: f[k], tone, label: l }));
            const sub = FATE_TONE.filter(([k]) => f[k]).map(([k, , l]) => `${num(f[k])} ${l.toLowerCase()}`).join(" \u00b7 ");
            return `<div class="p2f-tile p2f-etile" data-testid="estate-tile"><span class="p2f-etile-h">${K.ico(gi(icon), "", "sm")}${esc(name)}</span><b>${esc(num(x.count))}</b>${x.count ? K.svg.stack(parts, { h: 6, label: `${name}: what happens in Fabric` }) : ""}<small title="${esc(sub)}">${esc(sub || "None in this estate")}</small></div>`;
        }).join("");
        return `<div class="p2f-tiles p2f-etiles" data-testid="discover-tiles">${html}</div>${K.legend(FATE_TONE.map(([, tone, l]) => [tone, l]))}`;
    }
    const FATE_CHIP = { moves: ["automatic", "Moves"], later: ["later", "Later"], unsupported: ["skipped", "Not supported"] };
    function sourcesCard(cov) {
        const rows = (cov.by_source || []).map((x) => {
            const fate = FATE_CHIP[DISP_FATE[x.disposition] || "later"];
            const how = x.disposition === "Guided" ? "Manual" : fate[1];
            return `<li><span class="p2f-src-nm">${K.ico(gi(srcIcon(x.source)), "", "sm")}<b title="${esc(x.behavior || "")}">${esc(x.source)}</b></span><span class="p2f-src-to" title="${esc(x.destination || "")}">${ARROW}<span>${esc(x.destination || "")}</span></span><span class="num">${esc(num(x.assets))}</span>${outcomeChip(x.disposition === "Guided" ? "manual" : fate[0], how)}</li>`;
        }).join("");
        return card(I.database, "Data sources", rows ? `<ul class="p2f-srclist" data-testid="discover-sources">${rows}</ul>` : `<p class="slls-p2f-hint">No technical assets were read.</p>`);
    }
    // Discover's way into each Purview object and governance concept, and what Fabric cannot hold yet.
    const COMING_KIND = [[/^Glossary terms/, "glossary_terms", "Glossary terms", "Fabric has no business glossary yet"], [/^Classification definitions$/, "classifications", "Classifications", "Fabric has no classifications yet"], [/^Data products$/, "data_products", "Data products", "Fabric has no data products yet"], [/^Critical data elements$/, "critical_data_elements", "Critical data elements", "Fabric has no critical data elements yet"]];
    function objectsCard(cov) {
        const caps = (cov.by_capability || []).filter((c) => c.kind === "definition");
        const coming = COMING_KIND.map(([re, kind, name, why]) => {
            const n = caps.filter((c) => re.test(c.capability)).reduce((a, c) => a + (c.count || 0), 0);
            return n ? `<li data-testid="discover-coming"><span class="p2f-src-nm">${K.ico(gi(kind === "glossary_terms" ? "glossary" : kind.replace(/s$/, "")), "", "sm")}<b>${esc(name)}</b></span><span class="slls-p2f-muted">${esc(num(n))} \u00b7 ${esc(why)}</span>${outcomeChip("later")}<button class="slls-p2f-link" data-discover-objects="concepts" data-ckind="${esc(kind)}">Show them</button></li>` : "";
        }).join("");
        const comingSet = /^(Glossary terms|Critical data elements|Classification definitions|Data products|Term assignments|Classification assignments|Data-product endorsement)/;
        const kept = (plan().deferred || []).filter((d) => !comingSet.test(d.capability || "") && !/assignments$/i.test(d.capability || "")).map((d) => {
            const owners = /owners/i.test(d.capability || "");
            return `<li data-testid="discover-kept"><span class="p2f-src-nm">${K.ico(gi(owners ? "owner" : "later"), "later", "sm")}<b>${esc(owners ? "Owners and stewards" : d.capability)}</b></span><span class="slls-p2f-muted">${owners ? "kept on each asset" : esc(num(d.count))} \u00b7 ${esc(d.reason || "")}</span>${K.chip("Kept", "")}<span></span></li>`;
        }).join("");
        const acts = `<button class="slls-p2f-btn" data-discover-objects="objects" data-testid="discover-objects">${I.scan}<span>Browse objects</span></button><button class="slls-p2f-btn" data-discover-objects="concepts" data-testid="discover-concepts">Browse concepts</button>`;
        const body = `<p class="slls-p2f-hint">Each Purview object with its curation and what it becomes in Fabric, or each governance concept with its configuration. Both open in Plan with search and filters.</p>` +
            (coming ? `<h4 class="p2f-subh">Coming later: Fabric cannot receive these yet</h4><ul class="p2f-srclist p2f-keptlist">${coming}</ul>` : "") +
            (kept ? `<h4 class="p2f-subh">Kept, no Fabric destination planned</h4><ul class="p2f-srclist p2f-keptlist">${kept}</ul>` : "") +
            (coming || kept ? `<p class="slls-p2f-hint">Nothing kept for later is written to Fabric or turned into tags, labels or permissions. Each item stays in the migration record with its Purview identity.</p>` : "");
        return `<div data-testid="discover-objects-card">${card(I.scan, "Objects and concepts", body, acts)}</div>`;
    }
    function readinessCard(cov) {
        const r = cov.readiness;
        if (!r || r.snapshot_id !== cov.snapshot_id) {
            const key = cov.snapshot_id || "";
            if (s.estateAsked !== key && plan().plan_id) { s.estateAsked = key; setTimeout(() => bgDispatch("estate", {}), 0); }
            return card(I.check, "Readiness", plan().plan_id ? K.skeleton(3) : `<p class="slls-p2f-hint">Shown once the plan is built.</p>`);
        }
        const bar = (lbl, n, of, hint, testid) => {
            const pct = of ? Math.round(100 * n / of) : 0;
            return `<li data-testid="${testid}"><span title="${esc(hint)}">${esc(lbl)}</span><div class="slls-p2f-track" role="progressbar" aria-label="${esc(lbl)}" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${pct}"><div class="slls-p2f-fill" style="width:${pct}%"></div></div><b>${esc(pct)}%</b><small>${esc(num(n))} of ${esc(num(of))}</small></li>`;
        };
        const body = `<ul class="p2f-ready" data-testid="discover-readiness">${bar("Curated", r.curated, r.assets, "Has a description, label, tags, glossary terms, classifications, a data product or owners", "ready-curated")}${bar("Has owners", r.owners, r.assets, "Owners, stewards or contacts in Purview", "ready-owners")}${bar("Has a sensitivity label", r.labels, r.assets, "A sensitivity label on the asset", "ready-labels")}${r.dated ? bar(`Not changed for ${r.stale_days} days`, r.stale, r.dated, "Among the assets whose last change Purview records", "ready-stale") : `<li data-testid="ready-stale"><span>Not changed for ${esc(r.stale_days)} days</span><small>Purview records no change dates for these assets.</small></li>`}</ul><p class="slls-p2f-hint">Of ${esc(num(r.assets))} Data Map assets${assetCount(r.assets) !== r.assets ? ` (the Assets count also includes ${esc(num(assetCount(r.assets) - r.assets))} Unified Catalog data asset${assetCount(r.assets) - r.assets === 1 ? "" : "s"})` : ""}. Policy decides what uncurated and stale assets do.</p>`;
        return card(I.check, "Readiness", body);
    }
    function discoverTech(snap, statusText, cov) {
        const counts = Object.entries(snap.counts || {}).sort((a, b) => b[1] - a[1]).map(([k, v]) => `<li><span>${esc(label(k))}</span><b>${esc(num(v))}</b></li>`).join("");
        const ch = snap.changes_since_previous;
        const changes = ch ? `<p class="slls-p2f-hint">Since the previous snapshot: ${esc(ch.new)} new, ${esc(ch.changed)} changed, ${esc(ch.not_seen)} not seen, ${esc(ch.unchanged)} unchanged.</p>` : "";
        const vis = cov.visibility || {};
        const ext = (model.get("extractions") || []).map((e) => `<tr><td>${esc(label(e.entity))}</td><td>${esc(label(e.experience))}</td><td>${pill(label(e.status), EXTRACTION_CLASS[e.status])}</td><td class="num">${esc(e.row_count)}</td><td>${esc(e.detail)}</td></tr>`);
        const deniedHint = (vis.access_hint || []).length && (model.get("extractions") || []).some((e) => e.status === "denied") ? `<p class="slls-p2f-hint" data-testid="scopes-access-hint">${I.info} Denied scopes are outside this identity's permissions. ${esc(vis.access_hint.join(" "))}</p>` : "";
        const caps = `<div class="gl-capstrip" data-testid="capability-strip">${(cov.by_capability || []).map((c) => { const top = Object.entries(c.dispositions || {}).sort((a, b) => b[1] - a[1])[0] || ["", 0]; return `<span class="gl-cap" title="${esc(`${c.capability}: ${Object.entries(c.dispositions || {}).map(([d, n]) => `${dispWord(d)} ${n}`).join(", ")}. ${c.destination || ""}`)}"><b>${esc(num(c.count))}</b> ${esc(c.capability)} ${pill(dispWord(top[0]), DISPOSITION_CLASS[top[0]])}</span>`; }).join("")}</div>`;
        const open = s.techOpen ? "open" : "";
        return `<details class="slls-p2f-card p2f-tech" data-testid="discover-tech" data-tech ${open}><summary>${I.info}<span>Technical details</span><span class="slls-p2f-muted">snapshot, scopes read, raw counts</span></summary>
            ${facts([["Snapshot", snap.snapshot_id, true], ["Status", statusText], ["Started", snap.started_at], ["Completed", snap.completed_at], ["Secrets redacted", snap.redactions]])}${changes}
            <h4>Objects read, by type</h4><ul class="p2f-kv p2f-kv-cols">${counts}</ul>
            <h4>Scopes read</h4>${deniedHint}${table(["Scope", "Experience", "Outcome", "Rows", "Detail"], ext, "No scopes yet.")}
            <h4>By metadata capability</h4>${caps}${cov.percentage_note ? `<p class="slls-p2f-hint">${esc(cov.percentage_note)}</p>` : ""}
            <div class="p2f-foot-row"><button class="slls-p2f-btn" data-report>${I.download}<span>Coverage report</span></button><button class="slls-p2f-btn" data-diagnostics>${I.download}<span>Diagnostics</span></button></div></details>`;
    }
    // ---------------------------------------------------------------- Plan, matches, execution
    const OP_STATUS_CLASS = { ready: "good", applied: "good", noop: "", needs_decision: "warn", blocked: "bad", deferred: "", excluded: "", manual: "warn", guided: "warn" };
    const OUTCOME_CLASS = { applied: "good", pending: "warn", uncertain: "warn", blocked: "bad", failed: "bad", deferred: "", reversed: "" };
    const MATCH_CLASS = { matched: "good", candidate: "warn", ambiguous: "warn", unresolved: "bad", unverified: "bad", unmatched: "", no_match: "" };
    const KIND_LABEL = {
        create_domain: "Create domain", reuse_domain: "Reuse domain", set_domain_description: "Update domain description",
        assign_workspace_domain: "Assign workspace to domain", set_item_description: "Set item description",
        create_tag: "Create tag", reuse_tag: "Reuse tag", apply_item_tags: "Apply item tags", set_item_label: "Assign sensitivity label",
        delete_domain: "Delete created domain", restore_domain_description: "Restore domain description",
        restore_workspace_domain: "Restore workspace domain", restore_item_description: "Restore item description",
        remove_item_tags: "Remove added tags", delete_tag: "Delete created tag", keep: "Keep reused resource",
        manual_label: "Review label manually", undo: "Undo",
        create_mirror: "Create mirrored database", reuse_mirror: "Reuse mirrored database", update_mirror_tables: "Change mirrored tables",
        start_mirror: "Start replication", stop_mirror: "Stop replication", delete_mirror: "Delete created mirror",
        create_shortcut: "Create shortcut", reuse_shortcut: "Reuse shortcut", delete_shortcut: "Remove created shortcut",
        guided_landing: "Manual landing", manual_mirror_tables: "Review mirrored tables manually",
        create_lakehouse: "Create lakehouse", reuse_lakehouse: "Reuse lakehouse", create_workspace: "Create workspace", reuse_workspace: "Reuse workspace",
        assign_domain_role: "Domain role", set_domain_certifiers: "Domain certifiers", set_domain_contributors: "Domain contributors",
        set_domain_default_label: "Domain default label", assign_workspace_role: "Workspace access",
    };
    const READINESS_CLASS = { ready: "good", initializing: "warn", provisioning: "warn", not_started: "warn", pending_discovery: "warn", stopped: "", failed: "bad", missing: "bad", unknown: "warn" };
    function landingControls(op, skipPick) {
        const id = esc(op.op_id);
        let html = "";
        if (op.outcome !== "applied" && op.status !== "applied") {
            (op.inputs || []).forEach((input) => {
                if (skipPick && PICK_ASPECTS.includes(input.aspect)) return;
                const aspect = esc(input.aspect);
                if (input.kind === "multi") {
                    html += `<div class="slls-p2f-inline"><div class="slls-p2f-muted">${esc(input.label)}</div>${(input.options || []).map((o) => `<label class="slls-p2f-check"><input type="checkbox" data-multi="${id}" data-aspect="${aspect}" value="${esc(o.value)}" ${(input.value || []).includes(o.value) ? "checked" : ""} ${busyAttr()}><span>${esc(o.label)}</span></label>`).join("")}</div>`;
                } else {
                    html += `<div class="slls-p2f-row slls-p2f-inline"><input class="slls-p2f-input" placeholder="${esc(input.label)}" title="${esc(input.label)}" aria-label="${esc(input.label)}" data-input="${id}" data-aspect="${aspect}" value="${esc(input.value)}" ${input.aspect === "connection" ? 'list="slls-p2f-connections"' : ""}><button class="slls-p2f-btn" data-input-save="${id}" data-aspect="${aspect}" ${busyAttr()}>Save</button></div>`;
                }
            });
        }
        if ((op.checklist || []).length) {
            html += `<div class="slls-p2f-inline"><div class="slls-p2f-muted">Manual setup, done outside this tool and recorded here</div>${op.checklist.map((c) => `<label class="slls-p2f-check"><input type="checkbox" data-prereq="${id}" data-key="${esc(c.key)}" ${c.done ? "checked" : ""} ${busyAttr()}><span>${esc(c.label)}${c.done ? ` <span class="slls-p2f-muted">(${esc(c.by)})</span>` : ""}</span></label>`).join("")}</div>`;
        }
        if ((op.disclosures || []).length) {
            html += `<details class="slls-p2f-inline" ${op.phase === "data" ? "open" : ""}><summary>What this replicates, references and costs</summary>${op.disclosures.map((d) => `<div class="slls-p2f-note">${esc(d)}</div>`).join("")}</details>`;
        }
        return html;
    };
    const fmt = (v) => v === null || v === undefined || v === "" ? "\u2013" : Array.isArray(v) ? (v.length ? v.map(fmt).join(", ") : "none")
        : typeof v === "object" ? Object.entries(v).filter(([k]) => k !== "known").map(([k, x]) => `${label(k)}: ${fmt(x)}`).join("; ") : String(v);
    const plan = () => model.get("plan") || {};
    const stats = () => plan().stats || {};
    // One asset count for every page: Discover's Assets tile (coverage), else the snapshot's.
    const assetCount = (fallback) => { const c = (coverage().by_capability || []).filter((x) => x.kind === "definition" && x.capability === "Technical assets"); return c.length ? c.reduce((n, x) => n + x.count, 0) : (fallback || 0); };
    // Long lists arrive one page at a time; filters and searches run in the notebook.
    const view = (name) => model.get(`view_${name}`) || {};
    const viewRows = (name) => view(name).rows || [];
    const num = (n) => Number(n || 0).toLocaleString();
    function pager(name, searchable, placeholder = "Search") {
        const v = view(name), rows = v.rows || [];
        const total = v.total || 0, offset = v.offset || 0, limit = v.limit || 50;
        const q = (v.params || {}).query || "";
        const search = searchable ? `<div class="slls-p2f-search">${I.search}<input class="slls-p2f-input" data-view-search="${esc(name)}" placeholder="${esc(placeholder)} (press Enter)" aria-label="${esc(placeholder)}" value="${esc(q)}"></div>` : "";
        const shown = total ? `${num(offset + 1)}\u2013${num(offset + rows.length)} of ${num(total)}` : "none";
        const nav = total > rows.length ? `<button class="slls-p2f-btn" data-page="${esc(name)}" data-offset="${Math.max(0, offset - limit)}" ${offset ? "" : "disabled"}>Previous</button><button class="slls-p2f-btn" data-page="${esc(name)}" data-offset="${offset + rows.length}" ${offset + rows.length < total ? "" : "disabled"}>Next</button>` : "";
        return `<div class="slls-p2f-toolbar">${search}<span class="slls-p2f-muted">${shown}</span>${nav}</div>`;
    }
    // The same paging again under a long list, so nobody scrolls back up to turn the page.
    const pagerFoot = (name) => { const v = view(name); return (v.total || 0) > (v.rows || []).length && (v.rows || []).length >= 10 ? `<div class="p2f-pagerfoot">${pager(name, false)}</div>` : ""; };
    const busyAttr = () => (model.get("busy") ? "data-busy-lock disabled" : "data-busy-lock");
    function requestSavedPlan() {
        if (!connected() || !(model.get("snapshot") || {}).snapshot_id || plan().plan_id || s.savedAsked) return;
        s.savedAsked = true;
        s.savedScheduled = true;
        setTimeout(() => { s.savedScheduled = false; if (!plan().plan_id) bgDispatch("plan", { saved: true }); }, 0);
    }
    function needPlan(box, title, detail) {
        if (!connected()) { box.innerHTML = `<div class="slls-p2f-empty">Connect to a Purview account first.</div>`; return true; }
        if (!(model.get("snapshot") || {}).snapshot_id) { box.innerHTML = `<div class="slls-p2f-empty">Run an inventory first.</div>`; return true; }
        requestSavedPlan();
        if (!plan().plan_id && (model.get("busy") || s.pending || s.savedScheduled || unfinished().some((a) => a.action === "plan"))) {
            box.innerHTML = pageHead(title, detail) + `<div data-testid="plan-loading" aria-busy="true">${card(I.book, title === "Open decisions" ? "Preparing your open decisions\u2026" : title === "Run" ? "Checking changes ready to approve\u2026" : title === "Policy" ? "Counting changes for each rule\u2026" : "Finding where each change lands\u2026", K.skeleton(4))}</div>`;
            return true;
        }
        if (!plan().plan_id) {
            box.innerHTML = pageHead(title, detail) + card(I.book, "Prepare the changes", `<p class="slls-p2f-hint">Planning matches assets to Fabric items and reads the destination's current state. It never changes anything.</p><button class="slls-p2f-btn primary" data-plan ${busyAttr()}>${I.play}<span>Build plan</span></button>`);
            return true;
        }
        return false;
    }
    const APPROVAL_PILL = { approved: ["approved", "good"], earlier: ["approved in an earlier session: approve again", "warn"], stale: ["changed since approval", "bad"] };
    const approvalPill = (op) => op.approval ? pill(...(APPROVAL_PILL[op.approval] || [op.approval, ""])) : "";
    const needsAttest = (op) => !op.attestation && (op.blockers || []).some((b) => b.includes("record the review"));
    function opControls(op) {
        const id = esc(op.op_id);
        let html = "";
        if (op.choices && op.choices.length && op.choice_aspect) {
            html += `<select class="slls-p2f-input slls-p2f-inline" data-choice="${id}" data-aspect="${esc(op.choice_aspect)}" aria-label="${esc(label(op.choice_aspect))}" ${busyAttr()}><option value="">Choose\u2026</option>${op.choices.map((c) => `<option value="${esc(c.value)}" ${c.value === op.choice ? "selected" : ""}>${esc(c.label)}</option>`).join("")}</select>`;
        }
        if (op.editable && op.outcome !== "applied") {
            html += s.editing === op.op_id
                ? `<div class="slls-p2f-row slls-p2f-inline"><input class="slls-p2f-input" data-edit-input="${id}" value="${esc(op.edit_value !== undefined && op.edit_value !== null ? op.edit_value : typeof op.after === "object" && op.after ? op.after.name : op.after)}"><button class="slls-p2f-btn" data-edit-save="${id}" ${busyAttr()}>Save</button></div>`
                : `<button class="slls-p2f-btn slls-p2f-inline" data-edit="${id}">Edit value</button>`;
        }
        if (needsAttest(op)) {
            html += `<button class="slls-p2f-btn slls-p2f-inline" data-attest="${id}" ${busyAttr()}>${s.confirmAttest === op.op_id ? "Confirm: I verified these effects" : "Record authorized review"}</button>`;
        }
        return html;
    }
    function opRow(op) {
        const id = esc(op.op_id);
        const locked = op.outcome === "applied" || op.status === "applied" || op.status === "noop";
        const notes = [
            ...(op.blockers || []).map((b) => `<div class="slls-p2f-note bad">${esc(b)}</div>`),
            ...(op.warnings || []).map((w) => `<div class="slls-p2f-note">${esc(w)}</div>`),
            ...(op.irreversible || []).map((w) => `<div class="slls-p2f-note warn">${esc(w)}</div>`),
            op.note ? `<div class="slls-p2f-note">${esc(op.note)}</div>` : "",
        ].join("");
        const approval = approvalPill(op);
        const outcome = op.outcome ? `<div class="slls-p2f-inline">${pill(label(op.outcome), OUTCOME_CLASS[op.outcome])} <span class="slls-p2f-muted">${esc(op.outcome_detail)}</span></div>` : "";
        return `<tr><td><input type="checkbox" data-include="${id}" ${op.included ? "checked" : ""} ${locked ? "disabled" : busyAttr()} title="Include in the plan" aria-label="Include ${esc(op.title)}"></td>
            <td><strong>${esc(KIND_LABEL[op.kind] || label(op.kind))}</strong><div class="slls-p2f-muted">${esc(op.title)}</div></td>
            <td>${esc(op.source_label)}</td><td>${esc(op.destination_label)}</td>
            <td><span class="slls-p2f-muted">${esc(fmt(op.before))}</span> \u2192 ${esc(fmt(op.after))}</td>
            <td>${esc(op.requires || "No write")}</td><td>${pill(dispWord(op.disposition), DISPOSITION_CLASS[op.disposition])}</td>
            <td>${pill(label(op.status), OP_STATUS_CLASS[op.status])} ${op.drifted ? pill("Changed in Fabric", "warn") : ""} ${approval}${notes}${opControls(op)}${landingControls(op)}${outcome}${commentsBlock(op)}</td></tr>`;
    }
    const planButtons = () => `<span class="slls-p2f-muted">Plan revision ${esc(plan().revision)}</span><button class="slls-p2f-btn" data-plan ${busyAttr()}>${I.refresh}<span>Refresh plan</span></button>`;

    // ---------------------------------------------------------------- Home: where the migration stands, what changed
    let wasConnected = null;
    function groupBar(g) {
        const src = g.dispositions && Object.keys(g.dispositions).length ? g.dispositions : g.statuses || {};
        const parts = Object.entries(src).map(([k, n]) => ({ n, tone: k, label: label(k) })).filter((p) => p.n > 0);
        return parts.length ? `<div class="slls-p2f-gbar">${K.svg.stack(parts, { h: 6, label: "Mix of changes in this group" })}</div>` : "";
    }
    // Purview is not readable (first sign-in, or again after a kernel restart): the way to
    // connect leads Home instead of waiting inside the collapsed connection section.
    function needsPurview() {
        const c = model.get("connection") || {};
        return !!c.purview_account && (!!c.purview_sign_in_needed || (c.source_access || {}).available === false);
    }
    function homeConnectCta() {
        const d = model.get("device_code") || {};
        if (!needsPurview() || d.state === "waiting") return "";
        const c = model.get("connection") || {};
        // The remembered way to sign in is used (a Key Vault service principal's secret
        // names are filled in from the migration state); otherwise the device code.
        const remembered = s.form.auth_mode === "key_vault" && !!s.form.key_vault_uri;
        const lead = c.blocked ? "Connect to Purview to start." : "Connect to Purview to read it again.";
        const why = (c.blocked ? "Choose how to sign in to Purview; Fabric does not issue Purview tokens for the notebook identity." : "Your saved migration is open. Sign-ins are kept in memory only, so after the notebook restarts you sign in to Purview again.") + (c.opening ? " The migration state is opening first; the buttons are available when it is open." : "");
        return `<div class="slls-p2f-card gl-connect-cta" data-testid="home-connect-cta" role="region" aria-label="Connect to Purview"><div class="slls-p2f-card-head">${I.shield}<h3 class="slls-p2f-card-title">${esc(lead)}</h3></div><p class="slls-p2f-hint">${esc(why)}</p><div class="slls-p2f-row"><button class="slls-p2f-btn primary" data-home-sign-in data-testid="home-sign-in" ${s.homeSignIn ? 'aria-busy="true"' : ""}>${s.homeSignIn ? '<span class="slls-p2f-spin" aria-hidden="true"></span>' : I.shield}<span>${remembered ? "Sign in with your service principal (Key Vault)" : "Sign in to Purview"}</span></button><button class="slls-p2f-btn" data-choose-key-vault data-testid="home-key-vault">${I.link}<span>Use a service principal (Key Vault)</span></button><button class="slls-p2f-link" data-open-connect data-testid="home-connection-settings">Connection settings</button></div></div>`;
    }
    function drawHome() {
        const box = $("[data-home]");
        const ok = connected();
        const ctaBox = $("[data-home-cta]");
        if (ctaBox) ctaBox.innerHTML = homeConnectCta();
        const signIn = needsPurview();
        if (ok !== wasConnected || signIn !== s.wasSignIn) { $("[data-connect-box]").open = !ok || signIn; wasConnected = ok; s.wasSignIn = signIn; }
        const h = model.get("home") || {};
        const snapId = (model.get("snapshot") || {}).snapshot_id;
        if (h.evaluating || (h.plan_id && pol().plan_id !== h.plan_id)) {
            box.innerHTML = `<div data-testid="home-counting" role="status">${card(I.history, "Counting changes against your policy\u2026", K.skeleton(4))}</div>`;
            return;
        }
        if (ok && snapId && !h.queues && !h.partial && !plan().plan_id) {
            // A saved plan's summary loads with Home, without planning or opening Decide.
            const key = `${(model.get("connection") || {}).migration_id}|${snapId}`;
            if (s.homeAsked !== key) { s.homeAsked = key; setTimeout(() => bgDispatch("home_summary"), 0); }
            box.innerHTML = `<div data-testid="home-loading">${card(I.history, "Reading your migration summary\u2026", K.skeleton(4))}</div>`;
            return;
        }
        // Open asks addressed to me; what others answered and what I wait on is activity.
        const askLinesOf = (ak) => askOpenLines(ak) + askActivityLines(ak);
        const askOpenLines = (ak) => (ak.run_for_me ? `<div class="gl-homeask" data-testid="home-run-asked">${I.play}<span><b>${esc(num(ak.run_for_me))} change${ak.run_for_me === 1 ? " was" : "s were"} handed to you to run</b> (asked by ${esc((ak.run_from || []).join(", ") || "a colleague")}).</span><button class="slls-p2f-btn primary" data-home-go="execute">Open Run</button></div>` : "") + (ak.for_me ? `<div class="gl-homeask" data-testid="home-asked">${I.users}<span><b>${esc(num(ak.for_me))} decision${ak.for_me === 1 ? " was" : "s were"} assigned to you</b> by ${esc((ak.from || []).join(", ") || "a colleague")}.</span><button class="slls-p2f-btn primary" data-home-go="decide" data-ask-open>Open them</button></div>` : "");
        const askActivityLines = (ak) => (ak.answered || []).map((a) => `<div class="gl-homeask" data-testid="home-answered">${ava(a.answer.by, "sm")}<span>${esc(answerText(a))} <span class="slls-p2f-muted">\u00b7 ${esc(ago(a.answer.at))}</span></span></div>`).join("")
            + (ak.waiting || []).map((a) => `<div class="gl-homeask">${ava(a.to, "sm")}<span>Waiting on ${esc(a.to)}: \u201c${esc(a.label || "a decision")}\u201d <span class="slls-p2f-muted">\u00b7 asked ${esc(ago(a.at))}</span></span></div>`).join("");
        if (ok && h.partial) {
            if (s.kernelHeard && h.plan_state === "stale") requestSavedPlan();
            // No current saved plan: requests still show; the plan is built on request.
            const what = h.problem || (h.plan_state === "stale" ? "Decisions or outcomes changed since the plan was saved, so its summary is built with the plan." : "No plan has been built for this inventory yet.");
            const opening = s.lastAction === "plan" && (model.get("busy") || s.pending);
            if (opening) {
                const pg = model.get("progress") || {};
                const n = h.changes ? ` (${num(h.changes)} changes)` : "";
                box.innerHTML = `<div data-testid="home-plan-opening">${card(I.history, `${h.plan_state === "stale" ? "Opening the saved plan" : "Building the plan"}${n}\u2026`, `<p class="slls-p2f-hint">${esc(pg.phase ? `${pg.phase}${pg.of ? ` \u00b7 ${num(pg.done || 0)} of ${num(pg.of)}` : ""}` : "Decisions changed since it was saved, so its outcomes are worked out again. Nothing is written to Fabric.")}</p>` + K.skeleton(4))}</div>`;
                return;
            }
            box.innerHTML = card(I.history, "Since your last visit", askLinesOf(h.asks || {}) + `<p class="slls-p2f-hint" data-testid="home-plan-pending">${esc(what)}</p>`, `<button class="slls-p2f-btn primary" data-plan ${busyAttr()}>${I.refresh}<span>${h.plan_state === "review" ? "Refresh plan" : h.plan_state === "stale" ? "Load the plan" : "Build the plan"}</span></button>`);
            homeTour(h);
            return;
        }
        if (!ok || !h.queues) { box.innerHTML = ""; return; }
        box.innerHTML = automaticPlanNotice(h) + overviewHtml(h, askOpenLines(h.asks || {}), askActivityLines(h.asks || {}));
        homeTour(h);
        // Go through the same ordered request queue as clicks; never start work in
        // a restored output whose kernel has not spoken to this widget.
        if (s.kernelHeard && h.saved) requestSavedPlan();
    }
    function automaticPlanNotice(h) {
        const u = h.plan_update;
        if (!u) return "";
        const rows = (u.items || []).map(x => `<li><b>${esc(x.title)}</b>: ${esc(x.change || "Updated")} \u00b7 ${esc(label(x.before))} \u2192 ${esc(label(x.after))}</li>`).join("");
        return `<div class="slls-p2f-card" data-testid="automatic-plan-update" role="status"><h3>Plan updated to your current policy and inputs</h3><p>${esc(num(u.changed))} changes updated \u00b7 revision ${esc(u.from_revision)} \u2192 ${esc(u.revision)}. Nothing was written to Fabric.</p><details class="p2f-more"><summary>See what changed</summary><p>${esc(num(u.before))} \u2192 ${esc(num(u.after))} planned changes. Saved inputs or policy decisions no longer matched. Approvals were not changed.</p><ul>${rows}</ul>${u.changed > (u.items || []).length ? `<p>Showing the first ${esc(num((u.items || []).length))} changes. Review the current plan for all changes.</p>` : ""}<button class="slls-p2f-link" data-step="plan">Review plan</button></details></div>`;
    }
    // The five outcomes of every change: from the policy's buckets when the plan is
    // loaded, else from the saved plan's queues (questions are then not counted apart).
    function outcomeData(h) {
        const pc = (pol().counts && Object.keys(pol().counts).length) ? pol().counts : null;
        if (pc) { const five = fiveShown(pc); return { five, questions: wlData().problem ? (wlData().left || null) : decLeft(pc), changes: (five.find((o) => o.key === "needs") || {}).count || 0, exact: true }; }
        const q = h.queues || {};
        return { five: fiveOf({ approve: q.ready, done: q.done != null ? q.done : h.applied, left: q.needs, blocked: q.blocked, hidden: q.hidden }), questions: wlData().left || null, changes: q.needs || 0, exact: false };
    }
    function outcomeCard(h) {
        const od = outcomeData(h);
        const mc = manualCount();
        const total = od.five.reduce((a, o) => a + o.count, 0);
        const parts = od.five.map((o) => ({ n: o.count, tone: o.tone, label: o.label }));
        const sub = (o) => {
            if (o.key === "needs") return od.questions != null ? `decision${od.questions === 1 ? "" : "s"} to make \u00b7 ${esc(num(o.count))} change${o.count === 1 ? "" : "s"}` : `${esc(num(o.count))} changes`;
            if (o.key === "manual" && mc.tasks && o.count) return `task${mc.tasks === 1 ? "" : "s"} \u00b7 ${esc(num(o.count))} change${o.count === 1 ? "" : "s"}`;
            // Automatic leads with Run's own number, so the two never disagree.
            const st = stats();
            const runReady = o.key === "automatic" && st.to_approve != null ? [`${num(st.to_approve)} ready to approve`] : [];
            const notes = runReady.concat(Object.entries(o.parts).filter(([b, n]) => n && OUTCOME_NOTES[b] && n !== o.count && !(runReady.length && (b === "approve" || b === "review"))).map(([b, n]) => `${num(n)} ${OUTCOME_NOTES[b]}`));
            return esc(notes.slice(0, 2).join(" \u00b7 ") || `${num(o.count)} change${o.count === 1 ? "" : "s"}`);
        };
        const go = { automatic: "run", needs: "questions", manual: "run", later: "plan", skipped: "plan" };
        const lead = (o) => o.key === "needs" && od.questions != null ? od.questions : o.key === "manual" && mc.tasks && o.count ? mc.tasks : o.count;
        const labels = od.five.map((o) => `<button type="button" class="p2f-olabel" data-step="${go[o.key]}" data-testid="outcome-${o.key}" title="${esc(OUTCOMES.find((x) => x.key === o.key).text)}">${outcomeChip(o.key)}<strong>${esc(num(lead(o)))}</strong><small>${sub(o)}</small></button>`).join("");
        return `<div class="slls-p2f-card p2f-outcomes" data-testid="overview-outcomes"><div class="p2f-card-row"><h3>Outcomes</h3><span class="slls-p2f-muted">${esc(num(total))} changes</span></div>${K.svg.stack(parts, { h: 12, label: "Changes by outcome" })}<div class="p2f-olabels">${labels}</div></div>`;
    }
    // Where the migration stands, one line per step with its status and a link.
    function journeyCard(h) {
        const c = model.get("connection") || {};
        const q = h.queues || {};
        const st = stats();
        const p = pol();
        const od = outcomeData(h);
        const total = h.operations || 0;
        const needs = (od.five.find((o) => o.key === "needs") || {}).count || 0;
        const decided = total ? Math.min(needs ? 0.99 : 1, Math.max(0, total - needs) / total) : 0;
        const questions = od.questions;
        const applied = st.applied != null ? st.applied : (h.applied || 0);
        const approved = st.approved != null ? st.approved : (h.approved || 0);
        const ready = st.to_approve != null ? st.to_approve : h.to_approve != null ? h.to_approve : (q.ready || 0);
        const rows = [
            ["connect", "Connect", "done", `${c.purview_account || "Purview"} \u2192 ${c.workspace_name || "Fabric"}`, "Connected"],
            ["discover", "Discover", h.snapshot_status === "partial" ? "needs" : "done", `${num(assetCount(h.assets))} assets \u00b7 ${num(total)} changes`, h.snapshot_status === "partial" ? "Partial" : "Read"],
            ["policy", "Policy", p.problem ? "needs" : p.adopted ? (s.polDirty ? "needs" : "done") : "active", p.problem ? "Your saved policy needs attention" : p.adopted ? `${p.label || "My rules"}${p.edits ? ` \u00b7 ${num(p.edits)} edit${p.edits === 1 ? "" : "s"}` : ""}` : "No policy yet: every decision is yours", p.problem ? "Review" : p.adopted ? (s.polDirty ? "Unsaved" : "Set") : "Choose"],
            ["questions", "Open decisions", questions || needs ? "needs" : "done", questions ? `${num(questions)} decision${questions === 1 ? "" : "s"} to make (${num(needs)} changes)` : needs ? `${num(needs)} changes need you` : "Nothing needs you", questions || needs ? "Needs you" : "Answered"],
            ["run", "Run", applied && !approved && !ready ? "done" : approved || ready ? "active" : "todo", `${num(ready)} ready to approve \u00b7 ${num(approved)} approved \u00b7 ${num(applied)} applied`, applied && !approved && !ready ? "Done" : approved ? "Approved" : ready ? "Ready" : "Not yet"],
            ["verify", "Verify", (model.get("closeout") || {}).accepted ? "done" : applied ? "active" : "todo", applied ? "Check readiness and close out" : "After the first run", (model.get("closeout") || {}).accepted ? "Closed" : "Not yet"],
        ];
        const TONE = { done: "done", needs: "needs", active: "ready", todo: "" };
        const ICON = { done: I.tick, needs: I.info, active: I.play, todo: "" };
        const list = rows.map(([step, name, state, detail, chip]) => `<li class="p2f-jstep" data-state="${state}"><span class="p2f-jicon" aria-hidden="true">${ICON[state]}</span><b>${esc(name)}</b><span class="p2f-jdetail" title="${esc(detail)}">${esc(detail)}</span>${K.chip(chip, TONE[state])}<button type="button" class="slls-p2f-link" data-step="${step}" aria-label="Open ${esc(name)}">Open</button></li>`).join("");
        return `<div class="slls-p2f-card p2f-journey" data-testid="overview-journey"><div class="p2f-jhead">${K.svg.ring(decided, { size: 64, thickness: 6, label: "Changes decided", tone: "done" })}<div><h3>${esc(Math.round(decided * 100))}% decided</h3><p class="slls-p2f-muted">${esc(num(total - needs))} of ${esc(num(total))} changes have an outcome${questions ? `; ${esc(num(questions))} decision${questions === 1 ? "" : "s"} to make` : ""}.</p></div></div><ol class="p2f-jlist">${list}</ol></div>`;
    }
    function overviewNext(h) {
        const od = outcomeData(h);
        const st = stats();
        const q = h.queues || {};
        const ready = st.to_approve != null ? st.to_approve : h.to_approve != null ? h.to_approve : (q.ready || 0);
        if (h.suggestions) return [`<b>${esc(num(h.suggestions))}</b> suggestion${h.suggestions === 1 ? "" : "s"} from agents or colleagues wait for your review`, "Review", 'data-home-go="decide" data-home-queue="suggestions"'];
        if (!pol().adopted && pol().profiles) return ["Choose a policy, so rules make the recurring decisions", "Open Policy", 'data-step="policy"'];
        if (od.questions) return [`<b>${esc(num(od.questions))}</b> decision${od.questions === 1 ? "" : "s"} to make${od.changes ? ` (${esc(num(od.changes))} changes)` : ""}`, "Open decisions", 'data-step="questions"'];
        if (ready) return [`<b>${esc(num(ready))}</b> change${ready === 1 ? " is" : "s are"} ready to approve`, "Open Run", 'data-step="run"'];
        if (st.approved) return [`<b>${esc(num(st.approved))}</b> approved change${st.approved === 1 ? "" : "s"} wait to run`, "Open Run", 'data-step="run"'];
        if (st.applied) return ["Check that Fabric is ready and close out the migration", "Open Verify", 'data-step="verify"'];
        return null;
    }
    function blockersCard(h) {
        const qs = qOpen(qRows()).slice(0, 5);
        // Changes held back by something other than a question: prerequisites, manual setup.
        const waiting = (h.blockers || []).filter((b) => b.queue !== "needs" || !qs.length).slice(0, 5);
        const waitRows = waiting.map((b) => `<li><span><b>${esc(b.text)}</b><small>${esc(kindText(b.kind))} \u00b7 ${esc(num(b.count))} change${b.count === 1 ? "" : "s"}</small></span><button class="slls-p2f-btn" data-home-go="decide" data-home-queue="${esc(b.queue)}" data-home-kind="${esc(b.kind)}" data-home-reason="${esc(b.reason || "")}" data-home-label="${esc(b.text)}">Review</button></li>`).join("");
        const waitCard = waitRows ? card(I.alert, qs.length ? "Waiting on other work" : "Needs attention", `<ul class="p2f-blockers" data-testid="${qs.length ? "home-waiting" : "home-blockers"}">${waitRows}</ul>`) : "";
        if (qs.length) {
            const rows = qs.map((r) => `<li><span><b>${esc(qTitle(r))}</b><small>${esc(num(qChanges(r)))} change${qChanges(r) === 1 ? "" : "s"}</small></span><button class="slls-p2f-btn" data-wl-go="${esc(r.id)}">Answer</button></li>`).join("");
            const more = qOpen(qRows()).length > qs.length ? `<button class="slls-p2f-link" data-step="questions">All ${esc(num(qOpen(qRows()).length))} open decisions</button>` : "";
            return card(I.alert, "Top open decisions", `<ul class="p2f-blockers" data-testid="home-blockers">${rows}</ul>${more}`) + waitCard;
        }
        return waitCard;
    }
    // Each Purview source's changes by status; a source opens its drill-down in Discover.
    function progressCard(h) {
        const rows = (h.progress || []).slice(0, 8);
        if (!rows.length) return "";
        const parts = (p) => [["applied", "done", "Done"], ["ready", "ready", "Ready"], ["needs", "needs", "Needs you"], ["blocked", "blocked", "Blocked"], ["hidden", "deferred", "Later or skipped"]].map(([k, tone, l]) => ({ n: p[k] || 0, tone, label: l }));
        const list = rows.map((p) => `<li data-testid="home-progress-row"><button class="slls-p2f-link" data-explore-path="${esc(p.source)}" title="Open ${esc(p.source)} in Discover">${esc(p.source)}</button>${K.svg.stack(parts(p), { h: 8, label: `${p.source}: changes by status` })}<b>${esc(num(p.total))}</b></li>`).join("");
        const more = (h.progress || []).length > rows.length ? `<button class="slls-p2f-link" data-explore-path="">All ${esc(num(h.progress.length))} sources in Discover</button>` : "";
        return `<div data-testid="home-progress">${card(I.workflow, "Progress by Purview source", `<ul class="p2f-progsrc">${list}</ul>${K.legend(parts({}).map((x) => [x.tone, x.label]))}${more}`)}</div>`;
    }
    function overviewHtml(h, askLines, askActivity) {
        const si = h.since || {};
        const a = si.assets || {};
        const nx = overviewNext(h);
        const recent = [["New in Purview", a.new], ["Changed in Purview", a.changed], ["No longer in Purview", a.removed], ["Suggestions from agents and people", si.proposals], ["Decisions by others", si.decisions_by_others], ["Skipped items that changed", si.resurfaced]].filter(([, v]) => v);
        const events = (model.get("events") || []).slice(0, 5).map((e) => `<li><span>${esc(label(e.kind))}${e.actor ? ` <span class="slls-p2f-muted">by ${esc(e.actor)}</span>` : ""}</span><span class="slls-p2f-muted">${esc(ago(e.at))}</span></li>`).join("");
        const activity = (si.first ? `<p class="slls-p2f-hint">${si.tracked ? "Mark the migration as seen; from then on this lists what others, agents and new inventories changed." : "Your identity has no object ID, so visits are not tracked."}</p>` : recent.length ? `<ul class="p2f-kv">${recent.map(([k, v]) => `<li><span>${esc(k)}</span><b>${esc(num(v))}</b></li>`).join("")}</ul>` : `<p class="slls-p2f-hint">Nothing changed since ${esc(si.at || "your last visit")}.</p>`) + (events ? `<ul class="p2f-events">${events}</ul>` : "") + (askActivity ? `<div class="p2f-askact" data-testid="home-ask-activity">${askActivity}</div>` : "");
        const requests = askLines || `<div class="p2f-quiet">${I.check}<span>Nothing is waiting for you.</span></div>`;
        const savedNote = h.saved && !plan().plan_id ? `<div class="slls-p2f-hint" data-testid="home-saved">${I.info} From the saved plan (revision ${esc(h.saved.revision)}); it is checked against Fabric when you open Plan.</div>` : "";
        const assess = `<div class="p2f-foot-row" data-testid="home-assessment"><span class="slls-p2f-muted">Read-only assessment (writes nothing to Fabric):</span><button class="slls-p2f-btn" data-assessment="html" ${busyAttr()}>${I.download}<span>Assessment report</span></button><button class="slls-p2f-link" data-assessment="json">JSON</button><button class="slls-p2f-link" data-assessment="csv">CSV</button></div>`;
        const agents = `<div class="p2f-foot-row slls-p2f-muted">${I.sync}<span>${esc(AGENT_NOTE)}</span></div>`;
        return `<div data-testid="overview">${pageHead("Overview", "Where the migration stands, and what to do next.")}${savedNote}${nx ? K.nba(nx[0], nx[1], nx[2]) : ""}` +
            `<div class="p2f-ov-grid"><div>${journeyCard(h)}${blockersCard(h)}${progressCard(h)}</div><div>${outcomeCard(h)}` +
            card(I.users, "Requests for you", requests) +
            card(I.history, "Recent activity", activity, si.tracked && !si.first ? `<button class="slls-p2f-btn" data-mark-seen ${busyAttr()}>Mark all as seen</button>` : si.tracked ? `<button class="slls-p2f-btn" data-mark-seen ${busyAttr()}>Mark as seen</button>` : "") +
            `</div></div>${assess}${agents}</div>`;
    }
    // The first-visit tour, except for someone arriving to answer a request: they see
    // what was asked of them instead (the tour stays under ? and Help).
    function homeTour(h) {
        if (s.toured) return;
        s.toured = true;
    }
    // ---------------------------------------------------------------- Explore: drill down by source and account
    function exploreHtml() {
        const e = model.get("explore") || {};
        const path = e.path || [];
        const crumbs = `<div class="slls-p2f-crumbs"><button class="slls-p2f-link" data-explore-path="">All Purview sources</button>${path.map((p) => ` \u203A <span>${esc(p)}</span>`).join("")}</div>`;
        const cell = (row, queue) => row.queues[queue] ? `<button class="slls-p2f-link" aria-label="${esc(`${(QUEUES.find((x) => x[0] === queue) || [0, label(queue)])[1]}: ${num(row.queues[queue])} in ${row.name}`)}" data-drill-queue="${queue}" data-drill-source="${esc(path[0] || row.name)}" data-drill-sub="${esc(row.sub || "")}" data-drill-label="${esc(!path.length ? row.name : String(row.name).startsWith(path[0]) ? row.name : `${path[0]} \u00b7 ${row.name}`)}">${esc(num(row.queues[queue]))}</button>` : '<span class="slls-p2f-muted">\u2013</span>';
        const rows = (e.rows || []).map((r) => `<tr><td>${path.length ? esc(r.name) : `<button class="slls-p2f-link" data-explore-path="${esc(r.name)}">${esc(r.name)}</button>`}</td><td class="num">${esc(num(r.count))}</td>${["needs", "ready", "blocked", "done", "hidden"].map((q) => `<td class="num">${cell(r, q)}</td>`).join("")}<td>${Object.entries(r.dispositions || {}).filter(([d]) => d).map(([d, n]) => `${pill(`${dispWord(d)} ${num(n)}`, DISPOSITION_CLASS[d])} `).join("")}</td></tr>`);
        return card(I.scan, "Drill down", `<p class="slls-p2f-hint">Changes by Purview source, then by account, server or workspace. Each count opens those changes in Plan.</p>` + crumbs +
            (e.total > (e.rows || []).length ? `<p class="slls-p2f-hint">The ${esc((e.rows || []).length)} largest of ${esc(num(e.total))} are shown; use Plan's filters for the rest.</p>` : "") + (e.rows ? table([path.length ? "Account or workspace" : "Purview source", "Changes", "Needs you", "Ready", "Blocked", "Done", "Skipped", "In Fabric"], rows, "Nothing here.") : K.skeleton(5)),
            `<button class="slls-p2f-btn" data-explore-path="" ${plan().plan_id ? "" : "disabled"}>${I.refresh}<span>Refresh</span></button>`);
    }
    // ---------------------------------------------------------------- Decide: work queues, groups, bulk changes, details
    const QUEUES = [["needs", "Needs you"], ["suggestions", "Agent suggestions"], ["matching", "Asset matching"], ["ready", "Ready to approve"], ["blocked", "Blocked / attention"], ["drifted", "Changed in Fabric"], ["done", "Done"], ["hidden", "Later & skipped"]];
    const FACET_LABEL = { kind: "Type", source: "Source", disposition: "Disposition", status: "Status", workspace: "Workspace", assignee: "Assignee", wave: "Wave", priority: "Priority", decided_by: "Decided by" };
    const REVIEW_LABEL = { deferred: "Later", excluded: "Skipped", acknowledged: "Acknowledged" };
    const decideView = () => model.get("decide") || {};
    const kindText = (k) => KIND_LABEL[k] || label(k || "");
    const allSel = (scope) => ({ all: Object.assign({ group: "", sub: "" }, scope) });
    let undoSeq = 0;
    function bulkPayload(op, selection, extra = {}) { return Object.assign({ op, selection, undo_key: `u${Date.now().toString(36)}${++undoSeq}` }, extra); }
    function askConfirm(text, payload) { s.confirm = { text, payload }; drawDecide(); }
    function decideRail(qs, q) {
        const whereT = (destView().totals || {});
        const whereBtn = whereT.groups ? `<button class="slls-p2f-queue ${s.where ? "active" : ""}" data-where-open data-testid="queue-where">Where it goes<span class="n">${esc(num(whereT.unassigned + whereT.incomplete))}</span></button>` : "";
        return `<div class="slls-p2f-rail" role="group" aria-label="Work queues">${QUEUES.map(([k, t]) => `<button class="slls-p2f-queue ${q === k && !s.where ? "active" : ""}" data-queue="${k}"${k === "hidden" ? ' title="Deferred, excluded, or nothing to change. The policy strip counts deferred and hidden apart."' : ""}>${esc(t)}<span class="n">${esc(num(qs[k]))}</span></button>`).join("")}${whereBtn}</div>`;
    }
    function rulesHtml(dv) {
        const preview = dv.rule_preview;
        const pv = preview ? banner("", I.workflow, `${preview.suggested ? `Suggested by ${esc(preview.suggested.author || "someone")}${((preview.suggested.provenance || {}).agent) ? ` via ${esc(preview.suggested.provenance.agent)}` : ""}. ` : ""}<strong>Rule '${esc(preview.rule.name)}'</strong> would record <strong>${esc(num(preview.count))}</strong> decision(s): ${esc(fmt(preview.rule.action))}, for changes matching ${esc(fmt(preview.rule.criteria))}. ${esc(num(preview.exceptions))} keep their own decision, ${esc(num(preview.already))} already have it${preview.skipped_total ? `, ${esc(num(preview.skipped_total))} do not accept it (${esc((preview.skipped[0] || {}).reason)})` : ""}. <button class="slls-p2f-btn primary" data-rule-save data-count="${esc(preview.count)}" data-digest="${esc(preview.digest)}" ${busyAttr()}>${preview.suggested ? "Accept the suggested rule and record" : "Save the rule and record"} ${esc(num(preview.count))}</button> <button class="slls-p2f-btn" data-rule-cancel>Cancel</button>`) : "";
        const list = (dv.rules || []).map((r) => `<span class="slls-p2f-rule" data-testid="rule-chip" title="${esc(fmt(r.criteria))} → ${esc(fmt(r.action))}"><button class="slls-p2f-link" data-rule-show="${esc(r.name)}" title="Show the changes this rule covers, in every queue"><strong>${esc(r.name)}</strong></button> · covers ${esc(num(r.covers))}${r.exceptions ? ` · ${esc(num(r.exceptions))} decided by you` : ""}${r.pending ? ` · <button class="slls-p2f-link" data-rule-apply="${esc(r.id)}" data-count="${esc(r.pending)}" data-digest="${esc(r.pending_digest || "")}">apply to ${esc(num(r.pending))} new</button>` : ""} <button class="slls-p2f-caret" data-rule-remove="${esc(r.id)}" aria-label="Remove the rule ${esc(r.name)}" title="Remove the rule (its decisions stay)">×</button></span>`).join("");
        return pv + (list ? `<div class="slls-p2f-rules"><span class="slls-p2f-muted">Rules:</span>${list}</div>` : "");
    }
    function facetBar(dv) {
        const p = dv.params || {};
        const sel = (f) => {
            const values = (dv.facets || {})[f] || [];
            if (values.length < 2 && !p[f]) return "";
            const text = (v, l) => f === "kind" ? kindText(v) : f === "status" ? label(v) : l;
            return `<select class="slls-p2f-input slls-p2f-facet" data-facet="${f}" aria-label="${esc(FACET_LABEL[f])}"><option value="">${esc(FACET_LABEL[f])}: all</option>${values.map(([v, l, n]) => `<option value="${esc(v)}" ${String(p[f] || "") === String(v) ? "selected" : ""}>${esc(FACET_LABEL[f])}: ${esc(text(v, l))} (${esc(num(n))})</option>`).join("")}</select>`;
        };
        return `<div class="slls-p2f-toolbar"><div class="slls-p2f-search">${I.search}<input class="slls-p2f-input" data-decide-search placeholder="Search changes, sources, qualified names (press Enter)" aria-label="Search" value="${esc(p.query || "")}"></div>
            <label class="slls-p2f-check" style="margin:0"><input type="checkbox" data-show-hidden ${p.show_hidden ? "checked" : ""}><span>Show hidden (${esc(num(dv.hidden))})</span></label>
            <select class="slls-p2f-input slls-p2f-facet" data-sort aria-label="Sort">${[["impact", "Sort: impact (critical, priority, dependent work)"], ["count", "Sort: size"], ["name", "Sort: type"]].map(([v, l]) => option(v, l, p.sort || "impact")).join("")}</select>
            <button class="slls-p2f-btn" data-export ${dv.rows_total ? busyAttr() : "disabled"} title="Every change in this view, as CSV (opens in Excel)">${I.download}<span>Export CSV</span></button></div>
            <div class="slls-p2f-toolbar">${Object.keys(FACET_LABEL).map(sel).join("")}${scopeChips(p)}
            <button class="slls-p2f-chip ${p.suggested ? "on" : ""}" data-chip="suggested">Agent-suggested</button><button class="slls-p2f-chip ${p.resurfaced ? "on" : ""}" data-chip="resurfaced">Changed since skipped</button><button class="slls-p2f-chip ${p.policy_hidden ? "on" : ""}" data-chip="policy_hidden" data-testid="chip-policy-hidden">Skipped by policy</button>${dv.changed ? `<button class="slls-p2f-chip ${p.changed ? "on" : ""}" data-chip="changed">Changed since the last inventory (${esc(num(dv.changed))})</button>` : ""}
            <span class="slls-p2f-muted">${esc(num(dv.rows_total))} change${dv.rows_total === 1 ? "" : "s"}</span>${dv.rows_total ? `<button class="slls-p2f-link" data-all-matching>Select all ${esc(num(dv.rows_total))} matching</button>` : ""}</div>`;
    }
    function saveView() {
        const name = String(((root.querySelector("[data-view-name]") || {}).value || s.viewName || "")).trim();
        if (!name) { model.set("status", { message: "Name the view first.", kind: "error" }); drawStatus(); return; }
        s.viewName = "";
        const input = root.querySelector("[data-view-name]");
        if (input) input.value = "";
        const params = planMode() === "ops" ? null : { ...(objView().params || {}), plan_view: true };
        dispatch("view_save", { name, params });
    }
    function scopeChips(p) {
        // A requested scope shows at once; the notebook's answer replaces it.
        p = Object.assign({}, p, s.pendingScope || {});
        const chip = (key, text) => `<button class="slls-p2f-chip on" data-clear-scope="${key}" data-testid="scope-chip" ${s.pendingScope ? "data-pending" : ""} title="Remove this filter" aria-label="Remove the filter ${esc(text)}">${esc(text)} \u00d7</button>`;
        return (p.sub || p.sub_label ? chip("sub", p.sub_label || "This account or workspace") : "") + (p.reason ? chip("reason", `Blocker: ${p.reason_label || p.reason}`) : "") + (p.rule ? chip("rule", `Covered by rule: ${p.rule}`) : "") + (p.out ? chip("out", `${p.out === "hidden" ? "Skipped" : "Later"}: ${p.out_label || "all"}`) : "");
    }
    function selectionCount() {
        if (s.allSel) return s.allSel.all.count;
        return Object.keys(s.pick || {}).filter((k) => s.pick[k]).length;
    }
    function currentSelection() { return s.allSel || { op_ids: Object.keys(s.pick || {}).filter((k) => s.pick[k]) }; }
    function bulkBar() {
        const n = selectionCount();
        if (!n) return "";
        const what = s.allSel ? `All ${num(n)} matching${s.allSel.label ? ` ${esc(s.allSel.label)}` : ""}` : `${num(n)} selected`;
        return `<div class="slls-p2f-bulk"><strong>${what}</strong>
            <input class="slls-p2f-input" style="width:11em" data-bulk-until list="slls-p2f-until" placeholder="Until: date or wave" aria-label="Later: until a date or wave" value="${esc(s.bulkUntil || "")}"><button class="slls-p2f-btn" data-bulk="defer" ${busyAttr()}>Move to Later</button>
            <input class="slls-p2f-input" style="width:13em" data-bulk-reason placeholder="Reason (needed to exclude)" aria-label="Reason" value="${esc(s.bulkReason || "")}"><button class="slls-p2f-btn" data-bulk="exclude" ${busyAttr()}>Skip</button>
            <button class="slls-p2f-btn" data-bulk="acknowledge" ${busyAttr()}>Acknowledge</button><button class="slls-p2f-btn" data-bulk="reopen" ${busyAttr()}>Reopen</button>
            <input class="slls-p2f-input" style="width:8em" data-bulk-wave placeholder="Wave" aria-label="Wave" value="${esc(s.bulkWave || "")}"><button class="slls-p2f-btn" data-bulk="wave" ${busyAttr()}>Set wave</button>
            <select class="slls-p2f-input" style="width:auto" data-bulk-level aria-label="Priority">${option("", "Priority\u2026", s.bulkLevel || "")}${["critical", "high", "medium", "low"].map((l) => option(l, l, s.bulkLevel || "")).join("")}</select><button class="slls-p2f-btn" data-bulk="priority" ${busyAttr()}>Set priority</button>
            <button class="slls-p2f-link" data-clear-selection>Clear</button></div>`;
    }
    // Every group can also be organized, and a rule can do the same for later matches.
    const ORGANIZE = [
        { intent: "wave", aspect: "wave", label: "Wave", list: "slls-p2f-until" },
        { intent: "priority", aspect: "priority", label: "Priority", options: ["critical", "high", "medium", "low"].map((l) => [l, l]) },
        { intent: "review", aspect: "review", label: "Review status", options: [["deferred", "Later (out of the plan until reopened)"], ["acknowledged", "Acknowledged (Gap or Preserve reviewed)"]] },
    ];
    function decisionForm(list, scope, count) {
        const key = JSON.stringify(scope);
        list = (list || []).concat(ORGANIZE);
        const d = list.find((x) => x.aspect === s.groupAspect) || list[0];
        const pick = list.length > 1 ? `<select class="slls-p2f-input" style="width:auto" data-group-aspect aria-label="What to decide">${list.map((x) => option(x.aspect, x.label, d.aspect)).join("")}</select>` : "";
        const field = d.options
            ? `<select class="slls-p2f-input" data-group-value aria-label="Decision"><option value="">Choose\u2026</option>${d.options.map(([v, t]) => `<option value="${esc(v)}">${esc(t)}</option>`).join("")}</select>`
            : `<input class="slls-p2f-input" data-group-value placeholder="${esc(d.label)}" aria-label="${esc(d.label)}" ${d.aspect === "connection" ? 'list="slls-p2f-connections"' : d.list ? `list="${d.list}"` : ""}>${d.aspect === "connection" ? ` <button class="slls-p2f-link" data-load-connections>List my connections</button>` : ""}`;
        return `<div class="slls-p2f-groupform" data-group-form="${esc(key)}"><div class="slls-p2f-row">${pick}</div><div class="slls-p2f-muted">${esc(d.label)} for all ${esc(num(count))} change${count === 1 ? "" : "s"}. Each is checked again in the notebook; one that does not accept the value is skipped and reported.</div><div class="slls-p2f-row">${field}<button class="slls-p2f-btn primary" data-group-save="${esc(key)}" data-intent="${esc(d.intent)}" data-aspect="${esc(d.aspect)}" data-count="${esc(count)}" ${busyAttr()}>Record for ${esc(num(count))}</button><button class="slls-p2f-btn" data-group-cancel>Cancel</button></div>
            <div class="slls-p2f-row"><input class="slls-p2f-input" data-rule-name placeholder="Rule name, e.g. 'ADLS account p2fsadlsgen200 uses connection X'" aria-label="Rule name"><button class="slls-p2f-btn" data-rule-preview="${esc(key)}" data-intent="${esc(d.intent)}" data-aspect="${esc(d.aspect)}" ${busyAttr()}>Save as a rule…</button></div>
            <div class="slls-p2f-muted">A rule also covers changes that match later (they are listed as pending until you apply it again); a change with its own decision keeps it.</div></div>`;
    }
    function itemRows() {
        const v = view("items");
        const rows = (v.rows || []).map((o) => {
            const flags = [decisionBadge(o), o.rule ? `<span class="slls-p2f-pill" data-testid="rule-badge">rule: ${esc((o.rules || [o.rule]).join(", "))}</span>` : "", o.changed ? pill(o.changed === "new" ? "new in Purview" : "changed in Purview", "warn") : "", o.review && o.review.status ? pill(REVIEW_LABEL[o.review.status] || o.review.status) : "", o.review && o.review.rule && o.review.status !== "acknowledged" ? `<span class="slls-p2f-muted" data-testid="hidden-rule">by the rule ${esc(o.review.rule)}</span> <button class="slls-p2f-link" data-pol-exc="${esc(o.op_id)}" data-aspect="review" data-testid="unhide" ${busyAttr()}>Show it again (your decision)</button>` : "", o.resurfaced ? pill("changed since hidden", "warn") : "", o.suggested ? `<span class="slls-p2f-badge" title="Open agent suggestions">${I.sync}${esc(o.suggested)}</span>` : "", o.drifted ? pill("changed in Fabric", "warn") : "", approvalPill(o)].join(" ");
            return `<tr class="${s.detailOp === o.op_id ? "sel" : ""}"><td><input type="checkbox" data-item-pick="${esc(o.op_id)}" ${(s.pick || {})[o.op_id] ? "checked" : ""} ${busyAttr()} aria-label="Select ${esc(o.title)}"></td>
                <td><button class="slls-p2f-link" data-detail="${esc(o.op_id)}">${esc(o.title)}</button><div class="slls-p2f-muted slls-p2f-mono">${esc(o.source_qn || o.destination_label)}</div></td>
                <td>${pill(label(o.status), OP_STATUS_CLASS[o.status])} ${flags}</td><td>${o.wave ? esc(o.wave) : ""}${o.priority ? ` ${pill(o.priority, PRIORITY_CLASS[o.priority] || "")}` : ""}</td></tr>`;
        });
        return pager("items", false) + table(["", "Operation", "Status", "Wave / priority"], rows, "No changes.");
    }
    function groupsHtml() {
        const vg = view("groups");
        s.gopen = s.gopen || {};
        const html = (vg.rows || []).map((g) => {
            const open = !!s.gopen[g.key];
            const flags = [g.suggested ? `<button class="slls-p2f-badge" data-chip="suggested" title="Changes with open agent suggestions">${I.sync}${esc(num(g.suggested))} suggested</button>` : "", g.critical ? pill(`${num(g.critical)} critical`, "bad") : "", g.hidden ? pill(`${num(g.hidden)} skipped`) : "", g.ruled ? `<span class="slls-p2f-pill" data-testid="rule-covered">${esc(num(g.ruled))} covered by a rule</span>` : "", g.resurfaced ? pill(`${num(g.resurfaced)} changed since skipped`, "warn") : ""].join(" ");
            const scope = { group: g.key, count: g.count, digest: g.digest };
            const form = s.groupForm === JSON.stringify(scope) ? decisionForm(g.decisions, scope, g.count) : "";
            const subs = open ? g.subs.map((u) => {
                const uscope = { group: g.key, sub: u.key, count: u.count, digest: u.digest };
                const expanded = s.expanded === `${g.key}|${u.key}`;
                const uform = s.groupForm === JSON.stringify(uscope) ? decisionForm(u.decisions, uscope, u.count) : "";
                return `<div class="slls-p2f-sub"><div class="slls-p2f-ghead"><button class="slls-p2f-caret" data-sub-expand="${esc(g.key)}|${esc(u.key)}" aria-label="Show changes" aria-expanded="${!!expanded}">${CHEV(expanded)}</button><div class="slls-p2f-gtitle"><div>${esc(u.label)} \u00d7 ${esc(num(u.count))}</div><div class="slls-p2f-muted">${u.suggested ? `${esc(num(u.suggested))} suggested ` : ""}${u.hidden ? `\u00b7 ${esc(num(u.hidden))} hidden` : ""}</div></div>
                    <div class="slls-p2f-gacts"><button class="slls-p2f-btn" data-group-decide="${esc(JSON.stringify(uscope))}" ${busyAttr()}>Decide for ${esc(num(u.count))}\u2026</button><button class="slls-p2f-btn" data-select-scope="${esc(JSON.stringify(uscope))}" data-label="${esc(u.label)}">Select ${esc(num(u.count))}</button></div></div>${uform}${expanded ? `<div class="slls-p2f-items">${itemRows()}</div>` : ""}</div>`;
            }).join("") + (g.subs_total > g.subs.length ? `<div class="slls-p2f-items slls-p2f-muted">The ${esc(g.subs.length)} largest of ${esc(num(g.subs_total))} sources and workspaces are shown; narrow the list with the filters.</div>` : "") : "";
            return `<div class="slls-p2f-group"><div class="slls-p2f-ghead"><button class="slls-p2f-caret" data-group-toggle="${esc(g.key)}" aria-label="Expand" aria-expanded="${!!open}">${CHEV(open)}</button><div class="slls-p2f-gtitle"><div><strong>${esc(kindText(g.kind))} \u00d7 ${esc(num(g.count))}</strong> ${flags}</div><div class="slls-p2f-muted">${esc(g.reason || Object.entries(g.statuses || {}).map(([k, n]) => `${label(k)} ${num(n)}`).join(", "))}${g.subs_total > 1 ? ` \u00b7 ${esc(num(g.subs_total))} sources or workspaces` : ""}</div>${groupBar(g)}</div>
                <div class="slls-p2f-gacts"><button class="slls-p2f-btn ${(g.decisions || []).length ? "primary" : ""}" data-group-decide="${esc(JSON.stringify(scope))}" ${busyAttr()}>Decide for all ${esc(num(g.count))}\u2026</button><button class="slls-p2f-btn" data-select-scope="${esc(JSON.stringify(scope))}" data-label="${esc(kindText(g.kind))}">Select ${esc(num(g.count))}</button></div></div>${form}${subs}</div>`;
        }).join("");
        return (vg.total > (vg.rows || []).length ? pager("groups", false) : "") + (html || `<div class="slls-p2f-empty">Nothing in this queue matches.</div>`);
    }
    function matchingHtml() {
        const p = plan();
        const v = view("matches");
        const rows = (v.rows || []).map((m) => {
            const options = (m.candidates || []).map((c) => `<option value="${esc(JSON.stringify({ workspace_id: c.workspace_id, item_id: c.item_id }))}">${esc(`${c.name} (${c.type}) in ${c.workspace_id}`)}</option>`).join("");
            const chooser = ["candidate", "ambiguous", "unresolved", "unmatched", "no_match"].includes(m.status) && (options || m.status !== "unmatched")
                ? `<select class="slls-p2f-input slls-p2f-inline" data-match="${esc(m.source_key)}" ${busyAttr()}><option value="">Choose\u2026</option>${options}<option value="none">Do not match</option></select>` : "";
            const item = m.item ? `${esc(m.item.type)} '${esc(m.item.displayName)}'${m.item_level ? "" : ` <span class="slls-p2f-muted">(inside the item: not item-equivalent)</span>`}` : "";
            return `<tr><td>${esc(m.name)}<div class="slls-p2f-muted slls-p2f-mono">${esc(m.qualified_name)}</div></td><td>${esc(m.source)}</td><td>${pill(label(m.status), MATCH_CLASS[m.status])}<div class="slls-p2f-muted">${esc(m.detail || m.basis)}</div>${chooser}</td><td>${item}</td></tr>`;
        });
        const all = !!(v.params || {}).all;
        return card(I.database, "Asset matching", `<p class="slls-p2f-hint">Assets are matched only through a stable Fabric identity or your explicit choice. Same-name items are candidates, never selected automatically; a destination that disappeared is unresolved, never rematched by name.</p>` +
            `<label class="slls-p2f-check"><input type="checkbox" data-match-all ${all ? "checked" : ""}><span>Show every match (${esc(num(p.matches_total))}), not only those that need a choice</span></label>` +
            pager("matches", true, "Search assets") + table(["Asset", "Source", "Match", "Fabric item"], rows, all ? "No assets match the search." : "No asset needs a matching choice.") + pagerFoot("matches"), planButtons());
    }
    function detailHtml() {
        const d = model.get("detail") || {};
        const op = d.operation;
        if (!op) return "";
        const rv = op.review || {};
        const objs = (d.source_objects || []).map((o) => `<div class="slls-p2f-note"><strong>${esc(o.name)}</strong> <span class="slls-p2f-muted">${esc(label(o.object_type))}${o.source_type ? ` \u00b7 ${esc(o.source_type)}` : ""}</span><div class="slls-p2f-mono slls-p2f-muted">${esc(o.qualified_name)}</div>${o.description ? `<div>${esc(o.description)}</div>` : ""}</div>`).join("");
        const deps = (d.depends_on || []).map((x) => `<div class="slls-p2f-note">${esc(x.title)} ${pill(label(x.status), OP_STATUS_CLASS[x.status])}</div>`).join("");
        const hist = (d.decisions || []).slice().reverse().map((h) => `<div class="slls-p2f-note"><strong>${esc(label(h.aspect))}</strong>: ${esc(fmt(h.value && h.value.status ? h.value.status : h.value))} <span class="slls-p2f-muted">${esc(h.actor)}${h.via && h.via.agent ? ` via ${esc(h.via.agent)}` : ""}${h.suggested ? ` (suggested by ${esc((h.suggested.provenance || {}).agent || h.suggested.author)})` : ""} \u00b7 ${esc(h.at)}</span>${h.reason ? `<div>${esc(h.reason)}</div>` : ""}</div>`).join("");
        const sugg = (d.open_suggestions || []).map((x) => `<div class="slls-p2f-note warn">Suggested ${esc(INTENT_LABEL[x.intent] || x.intent)}: ${esc(fmt(x.value))} <button class="slls-p2f-btn" data-sug-accept="${esc(x.proposal_id)}|${esc(x.change_id)}" ${busyAttr()}>${esc(acceptText(x.covers))}</button><button class="slls-p2f-btn" data-sug-reject="${esc(x.proposal_id)}|${esc(x.change_id)}" ${busyAttr()}>Reject</button></div>`).join("");
        const one = { op_ids: [op.op_id] };
        const review = rv.status
            ? `<div class="slls-p2f-row">${pill(REVIEW_LABEL[rv.status] || rv.status)} <span class="slls-p2f-muted">${esc(rv.reason || "")}${rv.until ? ` until ${esc(rv.until)}` : ""} \u00b7 ${esc(rv.by)}</span><button class="slls-p2f-btn" data-one="${esc(JSON.stringify(bulkPayload("reopen", one)))}" ${busyAttr()}>Reopen</button></div>${op.resurfaced ? `<div class="slls-p2f-note warn">The source changed since it was skipped, so it is shown again.</div>` : ""}`
            : `<div class="slls-p2f-row" style="flex-wrap:wrap"><input class="slls-p2f-input" style="width:10em" data-detail-until list="slls-p2f-until" placeholder="Until: date or wave" aria-label="Later: until a date or wave"><button class="slls-p2f-btn" data-detail-defer="${esc(op.op_id)}" ${busyAttr()}>Move to Later</button><input class="slls-p2f-input" style="width:12em" data-detail-reason placeholder="Reason to exclude" aria-label="Reason to exclude"><button class="slls-p2f-btn" data-detail-exclude="${esc(op.op_id)}" ${busyAttr()}>Skip</button>${op.status !== "ready" ? `<button class="slls-p2f-btn" data-one="${esc(JSON.stringify(bulkPayload("acknowledge", one)))}" ${busyAttr()}>Acknowledge</button>` : ""}</div>`;
        const sec = (title, html, extra = "") => html ? `<div class="slls-p2f-dsec p2f-isec" ${extra}><h4>${esc(title)}</h4>${html}</div>` : "";
        const ob = d.object;
        const oc = STATUS_OUTCOME[op.status] || "automatic";
        const head = `<div class="p2f-insp-h">${ob ? K.ico(gi(ob.i)) : K.ico(gi(FAB_ICON[op.kind]), "fab")}<div class="tx"><div class="k">${ob ? `${esc(ob.type)}${ob.coll ? ` \u00b7 ${esc(ob.coll)} collection` : ""}` : esc(kindText(op.kind))}</div><h3 class="nm">${esc(ob ? ob.name : op.title)}</h3></div><button class="slls-p2f-btn p2f-iclose" data-detail-close aria-label="Close the details" title="Close">\u00d7</button></div>`;
        const flags = [approvalPill(op), decisionBadge(op), op.changed ? pill(op.changed === "new" ? "new in Purview" : "changed in Purview", "warn") : "", op.drifted ? pill("changed in Fabric", "warn") : ""].filter(Boolean).join(" ");
        const status = `<div class="p2f-insp-st">${outcomeChip(oc, STATUS_TEXT[op.status] || label(op.status))}${flags}<span class="sp"></span><span class="slls-p2f-muted">${esc(kindText(op.kind))}</span></div>`;
        const becomes = ob
            ? sec("Becomes", K.mapping({ svg: gi(ob.i), type: ob.type, name: ob.name, sub: ob.qn }, mapSide(ob.becomes, (ob.becomes.where || []).length ? K.crumb(crumbParts(ob.becomes.where)) : ""), ARROW))
            : sec("Becomes", K.mapping({ svg: gi(srcIcon(op.source)), type: `In ${op.source || "Purview"}`, name: op.source_label || "" }, { svg: gi(FAB_ICON[op.kind]), type: "In Fabric", name: op.destination_label || "", tone: "fab" }, ARROW));
        const curation = ob ? `<div class="gl-kv" data-testid="detail-curation">${(ob.curation || []).map(([c, l, vals, n, o]) => `<div class="k">${gi(CUR_ICON[c])}<span>${esc(l)}</span></div><div class="v">${vals.length ? `${esc(vals.join(", "))}${n > vals.length ? ` <span class="slls-p2f-muted">+${esc(num(n - vals.length))}</span>` : ""}` : '<span class="slls-p2f-muted">\u2014</span>'}</div><div class="o">${o ? `<span class="gl-pill o-${esc(o)}" title="${esc(OUT_HINT[o] || "")}">${esc(OUT_TEXT[o] || o)}</span>` : ""}</div>`).join("")}</div>` : "";
        return `<aside class="slls-p2f-detail p2f-insp" aria-label="${ob ? `Details of ${esc(ob.name)}` : "Change details"}">${head}${status}${becomes}
            ${ob ? `<div class="gl-opline">${K.ico(gi(FAB_ICON[op.kind]), "fab", "sm")}<span>${esc(op.title)}</span></div>` : ""}
            ${sec("Before \u2192 after", beforeAfterHtml(op) + `<p class="p2f-fine" data-testid="detail-requires"><b>Requires:</b> ${esc(op.requires || "No write")}</p>`)}
            ${sec("Why", inspWhyHtml(op))}
            ${sec("Where it lands", inspPickersHtml(op))}
            ${sec("Change", `${(op.inputs || []).some((i) => i.aspect === "connection") ? `<button class="slls-p2f-link" data-load-connections data-testid="detail-load-connections">List my connections</button><br>` : ""}<button class="slls-p2f-btn" data-insp-change="${esc(op.op_id)}">Change</button> <button class="slls-p2f-btn" data-pol-reset-op="${esc(op.op_id)}" ${busyAttr()}>Reset to rule</button> <button class="slls-p2f-btn" data-pol-op-rule="${esc(op.op_id)}" data-label="${esc(op.source_label || op.title)}">Make this a rule</button>${s.inspChange === op.op_id ? `<p class="slls-p2f-muted">Changing a value records your decision for this item only.</p>${opControls(op)}${landingControls(op, true)}` : ""}`)}
            ${sec("Agent suggestions", sugg)}
            ${sec("Its curation", curation)}
            ${sec("Later or skip", review)}
            ${sec("Waits for", deps)}
            <details class="p2f-imore"><summary>Organize, history and comments</summary>
            ${sec("Organize", `<div class="slls-p2f-row"><input class="slls-p2f-input" data-detail-wave placeholder="Wave" aria-label="Wave" value="${esc(op.wave || "")}"><button class="slls-p2f-btn" data-detail-set="wave" ${busyAttr()}>Set wave</button></div><div class="slls-p2f-row" style="margin-top:6px"><select class="slls-p2f-input" data-detail-level aria-label="Priority">${option("", "No priority", op.priority || "")}${["critical", "high", "medium", "low"].map((l) => option(l, l, op.priority || "")).join("")}</select><button class="slls-p2f-btn" data-detail-set="priority" ${busyAttr()}>Set priority</button></div><div class="slls-p2f-row" style="margin-top:6px"><input class="slls-p2f-input" data-detail-assignee list="slls-p2f-people" placeholder="Assignee: name or email" aria-label="Assignee" value="${esc(op.assigned_actor || "")}"><button class="slls-p2f-btn" data-detail-assign="${esc(op.op_id)}" ${busyAttr()}>Assign</button></div>`)}
            ${sec("Source objects", objs)}${sec("History", hist || '<div class="slls-p2f-muted">No decisions yet.</div>')}
            <div class="slls-p2f-dsec p2f-isec"><h4>Comments</h4>${commentsBlock(Object.assign({}, op, { comments: d.comments, comments_total: (d.comments || []).length }))}</div></details><div class="p2f-insp-more" data-testid="insp-more" aria-hidden="true"><span>More below \u2193</span></div></aside>`;
    }
    // Before and after, one field per row.
    function beforeAfterHtml(op) {
        const obj = (v) => v && typeof v === "object" && !Array.isArray(v);
        const b = op.before, a = op.after;
        const keys = obj(b) || obj(a) ? [...new Set([...Object.keys(obj(b) ? b : {}), ...Object.keys(obj(a) ? a : {})])].filter((k) => k !== "known") : [""];
        const val = (v, k) => esc(fmt(k ? (obj(v) ? v[k] : undefined) : v));
        return `<table class="p2f-ba"><thead><tr><th>Field</th><th>Now</th><th>After</th></tr></thead><tbody>${keys.map((k) => `<tr><td>${esc(k ? label(k) : "Value")}</td><td class="was">${val(b, k)}</td><td>${val(a, k)}</td></tr>`).join("")}</tbody></table>`;
    }
    // Why it is planned this way: the rule or recommendation in plain words, the facts it
    // matched, and what it still needs. Blockers are reasons, not alarms.
    function inspWhyHtml(op) {
        const n = op.policy;
        const source = decisionSource(op);
        const winner = source === "you" ? `You decided${op.decision_actor ? ` · ${op.decision_actor}` : ""}: ${fmt(op.decision_value == null ? op.after : op.decision_value)}` : source === "nobody" ? "Nobody yet · this change is still an open decision" : "";
        let html = `<ol class="p2f-why-stack" data-testid="decision-why-stack">${winner ? `<li data-winner="true"><b>${esc(winner)}</b></li>` : ""}`;
        const manualWins = source === "your_rules" && op.rule;
        if (manualWins) html += `<li data-winner="true">Your rule: <button class="slls-p2f-link" data-manual-rule-policy="${esc(op.rule)}">${esc(op.rule)}</button></li>`;
        if (n) {
            const facts = (n.matched || []).map(([f, v]) => `<dt>${esc(label(f))}</dt><dd>${v === true ? "Yes" : v === false ? "No" : v == null ? "Unknown" : esc(KIND_LABEL[v] || (/^[a-z]+(_[a-z]+)+$/.test(String(v)) ? label(v) : String(v)))}</dd>`).join("");
            const ids = [...new Set([n.rule, ...(n.rules || [])].filter(Boolean))];
            const rules = ids.map((id) => (pol().rules || []).find((r) => r.id === id) || { id, title: id === n.rule ? n.title : id, layer: id === n.rule ? n.layer : "" });
            rules.sort((a, b) => a.id === n.rule ? -1 : b.id === n.rule ? 1 : (a.layer === "mine" ? -1 : 1));
            html += rules.map((r) => `<li data-testid="detail-policy" ${!winner && !manualWins && r.id === n.rule ? 'data-winner="true"' : ""}>${op.overrides_rule === r.id ? "Overrides rule: " : r.layer === "mine" ? "Your rule: " : "Profile rule: "}<button class="slls-p2f-link" data-rule-policy="${esc(r.id)}">${esc(r.title || r.id)}</button>${r.id === n.rule ? ` · ${esc(POL_OUT_TEXT[n.outcome] || n.outcome)}` : ""}</li>`).join("");
            html += facts ? `<li><details><summary>Matched facts</summary><dl class="p2f-kv2" data-testid="detail-policy-matched" aria-label="Because">${facts}</dl></details></li>` : "";
        } else if (op.rule && !manualWins) {
            html += `<li ${winner ? "" : 'data-winner="true"'}>Your rule: <button class="slls-p2f-link" data-manual-rule-policy="${esc(op.rule)}">${esc(op.rule)}</button></li>`;
        }
        html += (op.rule_opinions || []).filter(r => !(n && [n.rule, ...(n.rules || [])].includes(r.rule))).map(r => `<li>${op.overrides_rule === r.rule ? "Overrides rule: " : r.layer === "mine" ? "Your rule: " : "Profile rule: "}<button class="slls-p2f-link" data-rule-policy="${esc(r.rule)}">${esc(r.title || r.rule)}</button>${r.value != null ? ` · ${esc(fmt(r.value))}` : ""}${r.different ? "" : " · same as your decision"}</li>`).join("");
        const rec = op.recommendation || {};
        if (rec.value != null || op.rec_reason || op.reason) html += `<li ${source === "recommendation" ? 'data-winner="true"' : ""}>Recommendation: ${esc(rec.label || (rec.value != null ? fmt(rec.value) : op.rec_reason || op.reason))}${rec.confidence || (n || {}).rec_confidence ? ` (${esc(rec.confidence || n.rec_confidence)})` : ""}${rec.reason ? ` · ${esc(rec.reason)}` : ""}</li>`;
        html += "</ol>";
        if (n) html += (n.notes || []).map((x) => `<p class="p2f-fine">${esc(x)}</p>`).join("");
        const needs = [...(op.blockers || []), ...(op.warnings || [])];
        if (needs.length) html += `<ul class="p2f-ineeds">${needs.map((x) => `<li>${I.info || ""}<span>${esc(x)}</span></li>`).join("")}</ul>`;
        if ((op.irreversible || []).length) html += `<ul class="p2f-ineeds warn">${op.irreversible.map((x) => `<li>${I.alert || ""}<span>${esc(x)}</span></li>`).join("")}</ul>`;
        if (op.requires) html += `<p class="p2f-fine">Needs: ${esc(op.requires)}</p>`;
        html += `<div class="p2f-iacts"><button class="slls-p2f-btn" data-ask-op="${esc(op.op_id)}" data-testid="detail-ask">${I.users}<span>${op.status === "needs_decision" ? "Ask someone\u2026" : "Ask someone to review\u2026"}</span></button>${op.run_blocked && ["run", "decide", "waits"].includes(op.run_blocked.need) && ["blocked", "needs_decision"].includes(op.status) ? ` <button class="slls-p2f-btn" data-ask-run-op="${esc(op.op_id)}" data-testid="detail-ask-run">${I.play}<span>Ask someone to run\u2026</span></button>` : ""}</div>`;
        return html;
    }
    // Workspace, lakehouse and connection are chosen by name (SLL search-select, mounted
    // after the panel is drawn); the IDs stay in a technical-details disclosure.
    const PICK_ASPECTS = ["workspace", "lakehouse", "connection"];
    function inspPickersHtml(op) {
        if (op.outcome === "applied" || op.status === "applied") return "";
        const inputs = (op.inputs || []).filter((i) => PICK_ASPECTS.includes(i.aspect));
        if (!inputs.length) return "";
        const id = esc(op.op_id);
        const text = { workspace: "Workspace", lakehouse: "Lakehouse", connection: "Fabric connection" };
        const conn = inputs.find((i) => i.aspect === "connection");
        const rows = inputs.map((i) => `<div class="p2f-ipick"><span class="l">${esc(text[i.aspect])}</span><div class="p2f-ipick-mount" data-insp-pick="${esc(i.aspect)}" data-op="${id}" data-value="${esc(i.value || "")}"></div></div>`).join("") +
            (conn ? ccOffer(`data-cc-open data-cc-label="${esc(op.source_label || op.title || "")}" data-cc-scope="${esc(JSON.stringify({ op_id: op.op_id }))}"`, !(model.get("connections") || []).length) : "");
        const raw = inputs.map((i) => `<div class="slls-p2f-row slls-p2f-inline"><input class="slls-p2f-input slls-p2f-mono" placeholder="${esc(i.label)}" title="${esc(i.label)}" aria-label="${esc(i.label)}" data-input="${id}" data-aspect="${esc(i.aspect)}" value="${esc(i.value)}"><button class="slls-p2f-btn" data-input-save="${id}" data-aspect="${esc(i.aspect)}" ${busyAttr()}>Save</button></div>`).join("");
        return `${rows}<details class="p2f-itech"><summary>Technical details</summary><p class="p2f-fine">The IDs behind the names above. Paste an ID only if the item is not listed.</p>${raw}</details>`;
    }
    // The shared picker names its button with aria-label, which hides the chosen value
    // from assistive tech (WCAG 2.5.3). Name it from its content instead: a hidden
    // field name followed by the visible value.
    function namedSelect(cfg) {
        const picker = createSearchSelect(cfg);
        const btn = picker.el.querySelector(".slls-ss-btn");
        if (btn && cfg.ariaLabel) {
            btn.removeAttribute("aria-label");
            const sr = document.createElement("span");
            sr.className = "p2f-sr";
            sr.textContent = `${cfg.ariaLabel}: `;
            btn.insertBefore(sr, btn.firstChild);
        }
        return picker;
    }
    function mountInspPickers(scope) {
        (scope || root).querySelectorAll("[data-insp-pick]").forEach((m) => {
            if (m.firstChild) return;
            const aspect = m.dataset.inspPick, opId = m.dataset.op, cur = m.dataset.value || "";
            const d = model.get("detail") || {};
            const op = d.operation || {};
            const wsInput = (op.inputs || []).find((i) => i.aspect === "workspace");
            const wsId = (wsInput && wsInput.value) || "";
            const label0 = { workspace: "workspace", lakehouse: "lakehouse", connection: "connection" }[aspect];
            const picker = namedSelect({
                placeholder: `Choose a ${label0}`, searchPlaceholder: `Search ${label0}s`, ariaLabel: `${label0[0].toUpperCase()}${label0.slice(1)} for this change`,
                emptyLabel: aspect === "lakehouse" && !wsId ? "Choose the workspace first" : `No ${label0}s listed for you`,
                onChange: (value) => { if (value && value !== cur) dispatch("decide", { subject: opId, aspect, value }); },
            });
            let items = [];
            if (aspect === "workspace") {
                items = (model.get("workspaces") || []).map((x) => ({ value: x.id, label: x.name }));
                if (!items.length && !s.wsAsked) { s.wsAsked = true; setTimeout(() => bgDispatch("reload_workspaces", {}), 0); }
            } else if (aspect === "lakehouse") {
                items = ((model.get("lakehouses") || {})[wsId] || []).map((x) => ({ value: x.id, label: x.name }));
                if (wsId && !(model.get("lakehouses") || {})[wsId] && !(s.lhAsked || {})[wsId]) { s.lhAsked = Object.assign({}, s.lhAsked, { [wsId]: true }); setTimeout(() => bgDispatch("load_lakehouses", { workspace_id: wsId }), 0); }
            } else {
                items = (model.get("connections") || []).map((c) => ({ value: c.id, label: `${c.name || c.id}${c.type ? ` (${c.type})` : ""}` }));
                if (!items.length && !s.connLoaded) { s.connLoaded = "loading"; setTimeout(() => bgDispatch("load_connections", { auto: true }), 0); }
            }
            if (cur && !items.some((x) => x.value === cur)) items.unshift({ value: cur, label: `${cur.slice(0, 8)}\u2026 (not listed)` });
            picker.setOptions(items, cur);
            picker.setDisabled(!!model.get("busy"));
            m.appendChild(picker.el);
        });
    }
    // ---------------------------------------------------------------- Create a Fabric connection (FR-82)
    // The form comes from the notebook pre-filled from Purview (conn_create); secrets
    // are read from the masked inputs only when Create is clicked, sent in a one-shot
    // message (never model state, which Fabric saves into the notebook) and cleared.
    const ccForm = () => model.get("conn_create") || {};
    const ccHelp = (f) => `<div class="p2f-cc-help" data-testid="cc-help">${I.info}<div><p>${esc((f && f.help) || "For anything this form does not support (on-premises gateways, other source types or sign-in methods), create the connection in Fabric: Settings > Manage connections and gateways. Then choose Refresh connections and pick it here.")}</p><p class="p2f-cc-links"><a href="${esc((f && f.docs) || "https://learn.microsoft.com/en-us/fabric/data-factory/data-source-management")}" target="_blank" rel="noopener">Manage connections (docs)</a><a href="${esc((f && f.gateway_docs) || "https://learn.microsoft.com/en-us/power-bi/connect-data/service-gateway-data-sources")}" target="_blank" rel="noopener">Gateway connections (docs)</a><button type="button" class="slls-p2f-link" data-load-connections>Refresh connections</button></p></div></div>`;
    // The short line next to every connection picker, also when none is listed.
    const ccOffer = (attrs, none) => `<div class="p2f-cc-offer" data-testid="cc-offer">${none ? `<span>No connection fits?</span>` : `<span>Not listed?</span>`}<button type="button" class="slls-p2f-btn" ${attrs} data-testid="cc-open">${I.link}<span>Create connection\u2026</span></button><span class="slls-p2f-muted">or create it in Fabric, then <button type="button" class="slls-p2f-link" data-load-connections>refresh</button>.</span></div>`;
    function openConnCreate(args) {
        s.cc = { cred: null, network: "cloud", secretKind: null, kvMode: "pick" };
        s.ccOpen = true;
        s.ccFor = args || {};
        s.ccWait = true;
        dispatch("conn_create_open", args || {});
        drawConnCreate();
    }
    function ccClose() {
        s.ccOpen = false;
        const w = root.querySelector(".p2f-ccwrap");
        if (w) w.remove();
        if (ccForm().open) bgDispatch("conn_create_open", { close: true });
        if (s.ccReturn && s.ccReturn.isConnected) s.ccReturn.focus();
    }
    function ccFieldHtml(f, prefix) {
        const id = `p2f-cc-${prefix}-${f.name}`;
        return `<label class="p2f-cc-field" for="${id}"><span>${esc(f.label)}</span>${f.secret
            ? `<input id="${id}" class="slls-p2f-input" type="password" autocomplete="new-password" spellcheck="false" data-cc-secret="${esc(f.name)}" aria-describedby="p2f-cc-secret-note">`
            : `<input id="${id}" class="slls-p2f-input" data-cc-field="${esc(f.name)}" value="${esc((s.cc.fields || {})[f.name] || "")}">`}</label>`;
    }
    function connCreateHtml() {
        const f = ccForm();
        const head = `<header class="p2f-cc-head"><div><h3 id="p2f-cc-title">Create a Fabric connection</h3><p class="slls-p2f-muted">${f.for_label || s.ccFor.label ? `For ${esc(f.for_label || s.ccFor.label)}. ` : ""}Created only when you choose Create. Source credentials from Purview are never reused.</p></div><button type="button" class="slls-p2f-btn gl-ghost p2f-cc-x" data-cc-close aria-label="Close">\u2715</button></header>`;
        if (s.ccWait || (!f.open && !f.problem)) return head + `<div class="p2f-cc-body" aria-busy="true">${K.skeleton(4)}</div>`;
        const kinds = f.kinds || [];
        const kindPick = `<label class="p2f-cc-field"><span>${f.source ? "Or create a supported type" : "Source type"}</span><select class="slls-p2f-input" data-cc-kind data-testid="cc-kind"><option value="">Choose a type\u2026</option>${kinds.map((k) => `<option value="${esc(k.key)}" ${f.kind === k.key ? "selected" : ""}>${esc(k.label)}</option>`).join("")}</select></label>`;
        const problem = f.problem ? `<div class="slls-p2f-banner error" role="alert" data-testid="cc-problem">${I.alert}<div>${esc(f.problem)}</div></div>` : "";
        if (!f.supported) {
            const unsupported = f.source ? `<div class="p2f-cc-unsupported" data-testid="cc-unsupported"><b>${esc(f.source)} connections can't be created here yet.</b><p>This form creates cloud and virtual network gateway connections for ${esc(kinds.map((k) => k.label).join(", "))}.</p></div>` : "";
            return head + `<div class="p2f-cc-body">${problem}${unsupported}${ccHelp(f)}${kindPick}</div><footer class="p2f-cc-foot"><a class="slls-p2f-btn" href="${esc(f.manage || "https://app.fabric.microsoft.com/groups/me/gateways")}" target="_blank" rel="noopener">Open Manage connections and gateways</a><span class="sp"></span><button type="button" class="slls-p2f-btn" data-cc-close>Close</button></footer>`;
        }
        const creds = f.credentials || [];
        const cur = creds.find((c) => c.key === s.cc.cred) || creds[0] || {};
        s.cc.cred = cur.key;
        const params = (f.params || []).map((p) => `<label class="p2f-cc-field" for="p2f-cc-p-${esc(p.name)}"><span>${esc(p.label)}</span><input id="p2f-cc-p-${esc(p.name)}" class="slls-p2f-input" data-cc-param="${esc(p.name)}" value="${esc((s.cc.params || {})[p.name] != null ? s.cc.params[p.name] : p.value)}"></label>`).join("");
        const gws = f.gateways || [];
        const net = `<div class="p2f-cc-row"><span class="p2f-cc-k">Network</span><div class="p2f-seg sm" role="radiogroup" aria-label="Network"><button type="button" role="radio" aria-checked="${s.cc.network !== "vnet"}" data-cc-net="cloud">Cloud</button><button type="button" role="radio" aria-checked="${s.cc.network === "vnet"}" data-cc-net="vnet" ${gws.length ? "" : "disabled"} title="${gws.length ? "" : "No virtual network gateways are available to you"}">Virtual network gateway</button></div></div>` +
            (s.cc.network === "vnet" ? `<label class="p2f-cc-field"><span>Gateway</span><select class="slls-p2f-input" data-cc-gateway><option value="">Choose a gateway\u2026</option>${gws.map((g) => `<option value="${esc(g.id)}" ${s.cc.gateway === g.id ? "selected" : ""}>${esc(g.name || g.id)}</option>`).join("")}</select></label>` : "") +
            (f.on_premises_gateways ? `<p class="p2f-fine">On-premises gateway connections are created in Fabric (Manage connections and gateways); then pick them here.</p>` : "");
        let fields = "";
        if (cur.key === "KeyVault") {
            const kindsKv = cur.secret_kinds || [];
            const sk = kindsKv.find((k) => k.key === s.cc.secretKind) || kindsKv[0] || { fields: [] };
            s.cc.secretKind = sk.key;
            const kvs = f.key_vaults || [];
            const ref = kvs.length && s.cc.kvMode !== "id"
                ? `<label class="p2f-cc-field"><span>Key Vault reference</span><select class="slls-p2f-input" data-cc-kv data-testid="cc-kv">${kvs.map((k) => `<option value="${esc(k.id)}" ${(s.cc.kv || kvs[0].id) === k.id ? "selected" : ""}>${esc(k.name || k.id)}</option>`).join("")}</select></label>`
                : `<label class="p2f-cc-field"><span>Key Vault reference ID</span><input class="slls-p2f-input slls-p2f-mono" data-cc-kv-id data-testid="cc-kv-id" placeholder="00000000-0000-0000-0000-000000000000" value="${esc(s.cc.kvId || "")}"></label>`;
            fields = `<div class="p2f-cc-grid">${kindsKv.length > 1 ? `<label class="p2f-cc-field"><span>The secret is a</span><select class="slls-p2f-input" data-cc-secret-kind>${kindsKv.map((k) => `<option value="${esc(k.key)}" ${k.key === sk.key ? "selected" : ""}>${esc(k.label)}</option>`).join("")}</select></label>` : ""}${(sk.fields || []).map((x) => ccFieldHtml(x, "kv")).join("")}${ref}<label class="p2f-cc-field"><span>Secret name</span><input class="slls-p2f-input" data-cc-kv-secret data-testid="cc-kv-secret" value="${esc(s.cc.kvSecret || "")}"></label></div><p class="p2f-fine">The secret never enters this notebook: Fabric reads it from your key vault. ${kvs.length ? `<button type="button" class="slls-p2f-link" data-cc-kv-mode="${s.cc.kvMode === "id" ? "pick" : "id"}">${s.cc.kvMode === "id" ? "Choose from your references" : "Enter a reference ID"}</button> \u00b7 ` : "No Key Vault reference is listed for you. "}<a href="${esc(f.key_vault_docs)}" target="_blank" rel="noopener">Set up a Key Vault reference</a></p>`;
        } else if ((cur.fields || []).length) {
            const hasSecret = cur.fields.some((x) => x.secret);
            fields = `<div class="p2f-cc-grid">${cur.fields.map((x) => ccFieldHtml(x, "c")).join("")}</div>${hasSecret ? `<p class="p2f-fine" id="p2f-cc-secret-note">${I.shield} Used once to create the connection, then dropped. It is not saved in the notebook, the migration state or History.</p>` : ""}`;
        }
        const credList = `<div class="p2f-cc-creds" role="radiogroup" aria-label="How Fabric signs in" data-testid="cc-creds">${creds.map((c, i) => `<button type="button" role="radio" class="p2f-cc-cred" aria-checked="${c.key === cur.key}" data-cc-cred="${esc(c.key)}" data-testid="cc-cred-${esc(c.key)}"><span class="p2f-cc-dot" aria-hidden="true"></span><span class="tx"><b>${esc(c.label)}${i === 0 ? ` <span class="p2f-qrecpill">Safest</span>` : ""}</b><span class="s">${esc(c.hint)}</span></span></button>${c.key === cur.key && fields ? `<div class="p2f-cc-credfields" data-testid="cc-credfields">${fields}</div>` : ""}`).join("")}</div>`;
        const body = `<div class="p2f-cc-body">${problem}
            <section class="p2f-cc-sec"><h4>Source <span class="ui-chip" data-tone="done">From Purview</span></h4><div class="p2f-cc-grid"><div class="p2f-cc-field"><span>Type</span><b class="p2f-cc-ro">${esc(f.label)}</b></div>${params}</div></section>
            <section class="p2f-cc-sec"><h4>Connection</h4><div class="p2f-cc-grid"><label class="p2f-cc-field" for="p2f-cc-name"><span>Name</span><input id="p2f-cc-name" class="slls-p2f-input" data-cc-name data-testid="cc-name" value="${esc(s.cc.name != null ? s.cc.name : f.name || "")}"></label></div>${net}</section>
            <section class="p2f-cc-sec"><h4>How Fabric signs in</h4>${credList}</section>
            <div class="p2f-cc-note">${I.users}<p>${esc(f.share_note || "")} <a href="${esc(f.manage)}" target="_blank" rel="noopener">Manage users</a></p></div>
            ${ccHelp(f)}</div>`;
        return head + body + `<footer class="p2f-cc-foot"><span class="slls-p2f-muted">Fabric tests the connection before creating it.</span><span class="sp"></span><button type="button" class="slls-p2f-btn" data-cc-close>Cancel</button><button type="button" class="slls-p2f-btn primary" data-cc-create data-testid="cc-create" ${busyAttr()}>${I.check}<span>Create and test</span></button></footer>`;
    }
    function drawConnCreate() {
        const f = ccForm();
        if (f.created && s.ccOpen && s.ccSeen !== f.created.id) {
            s.ccSeen = f.created.id; s.ccOpen = false;
            const w0 = root.querySelector(".p2f-ccwrap"); if (w0) w0.remove();
            const c = f.created;
            K.toast(`Created ${c.name}${c.chosen ? ` and chose it for ${num(c.chosen)} change${c.chosen === 1 ? "" : "s"}` : ""}. Others who run the plan need access to it.`, { undo: () => dispatch("conn_delete", { id: c.id }), ms: 15000 });
            return;
        }
        if (!s.ccOpen) { const w1 = root.querySelector(".p2f-ccwrap"); if (w1) w1.remove(); return; }
        let w = root.querySelector(".p2f-ccwrap");
        if (w) ccKeep();
        const focusSel = w && document.activeElement && w.contains(document.activeElement) ? (document.activeElement.dataset && Object.keys(document.activeElement.dataset)[0]) : null;
        if (!w) {
            s.ccReturn = document.activeElement;
            w = document.createElement("div");
            w.className = "ui-modal p2f-ccwrap";
            w.innerHTML = `<div class="p2f-cc" role="dialog" aria-modal="true" aria-labelledby="p2f-cc-title" data-testid="conn-create"></div>`;
            root.appendChild(w);
            w.addEventListener("mousedown", (e) => { if (e.target === w) ccClose(); });
            w.addEventListener("keydown", (e) => {
                if (e.key === "Escape") { e.stopPropagation(); ccClose(); return; }
                if (e.key === "Tab") {
                    const els = [...w.querySelectorAll("button,input,select,a[href]")].filter((x) => !x.disabled);
                    if (els.length) { const i = els.indexOf(document.activeElement), n = e.shiftKey ? (i <= 0 ? els.length - 1 : i - 1) : (i === els.length - 1 ? 0 : i + 1); e.preventDefault(); els[n].focus(); }
                }
                e.stopPropagation();
            });
        }
        const dlg = w.querySelector(".p2f-cc");
        dlg.innerHTML = connCreateHtml();
        dlg.setAttribute("aria-busy", String(!!s.ccWait || (!f.open && !f.problem)));
        const again = focusSel ? dlg.querySelector(`[data-${focusSel.replace(/[A-Z]/g, (m) => "-" + m.toLowerCase())}]`) : null;
        (again || dlg.querySelector("[data-cc-name], [data-cc-kind], [data-cc-close]")).focus({ preventScroll: true });
    }
    // Plain values typed so far, kept across redraws; secrets are never read here.
    function ccKeep() {
        const dlg = root.querySelector(".p2f-cc");
        if (!dlg) return;
        s.cc.params = s.cc.params || {}; s.cc.fields = s.cc.fields || {};
        dlg.querySelectorAll("[data-cc-param]").forEach((x) => { s.cc.params[x.dataset.ccParam] = x.value; });
        dlg.querySelectorAll("[data-cc-field]").forEach((x) => { s.cc.fields[x.dataset.ccField] = x.value; });
        const n = dlg.querySelector("[data-cc-name]"); if (n) s.cc.name = n.value;
        const kv = dlg.querySelector("[data-cc-kv]"); if (kv) s.cc.kv = kv.value;
        const kvId = dlg.querySelector("[data-cc-kv-id]"); if (kvId) s.cc.kvId = kvId.value;
        const kvs = dlg.querySelector("[data-cc-kv-secret]"); if (kvs) s.cc.kvSecret = kvs.value;
        const gw = dlg.querySelector("[data-cc-gateway]"); if (gw) s.cc.gateway = gw.value;
    }
    function ccSubmit() {
        const f = ccForm(), dlg = root.querySelector(".p2f-cc");
        if (!dlg) return;
        ccKeep();
        const fields = {};
        dlg.querySelectorAll("[data-cc-field]").forEach((x) => { if (x.value.trim()) fields[x.dataset.ccField] = x.value.trim(); });
        const spec = { kind: f.kind, name: (s.cc.name != null ? s.cc.name : f.name || "").trim(), params: Object.assign({}, ...(f.params || []).map((p) => ({ [p.name]: (s.cc.params || {})[p.name] != null ? s.cc.params[p.name] : p.value }))), credential: s.cc.cred, fields, network: s.cc.network === "vnet" ? "vnet" : "cloud" };
        if (spec.network === "vnet") spec.gateway_id = s.cc.gateway || "";
        if (s.cc.cred === "KeyVault") { spec.secret_kind = s.cc.secretKind; spec.key_vault = { connection_id: (f.key_vaults || []).length && s.cc.kvMode !== "id" ? (s.cc.kv || f.key_vaults[0].id) : (s.cc.kvId || "").trim(), secret_name: (s.cc.kvSecret || "").trim() }; }
        const values = {};
        dlg.querySelectorAll("[data-cc-secret]").forEach((x) => { if (x.value) values[x.dataset.ccSecret] = x.value; x.value = ""; });
        let token = null;
        if (Object.keys(values).length) {
            token = `cc-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
            model.send({ type: "p2f_secret", token, values });
        }
        dispatch("conn_create", { spec, token, scope: f.scope || {}, label: f.for_label || "" });
    }
    root.addEventListener("click", (event) => {
        const t = (sel) => event.target.closest(sel);
        const o = t("[data-cc-open]");
        if (o) { s.ccReturn = o; openConnCreate({ source: o.dataset.ccSource || "", account: o.dataset.ccAccount || "", label: o.dataset.ccLabel || "", scope: o.dataset.ccScope ? JSON.parse(o.dataset.ccScope) : {} }); return; }
        const undoC = t("[data-conn-undo]");
        if (undoC) {
            // Two steps: the first click asks, the second deletes.
            if (s.connUndoArm === undoC.dataset.connUndo) { s.connUndoArm = null; dispatch("conn_delete", { id: undoC.dataset.connUndo }); }
            else { s.connUndoArm = undoC.dataset.connUndo; drawHistory(); const again = [...root.querySelectorAll("[data-conn-undo]")].find((x) => x.dataset.connUndo === s.connUndoArm); if (again) again.focus(); }
            return;
        }
        if (!t(".p2f-cc")) return;
        if (t("[data-cc-close]")) { ccClose(); return; }
        if (t("[data-cc-create]")) { ccSubmit(); return; }
        const cred = t("[data-cc-cred]");
        if (cred) { ccKeep(); s.cc.cred = cred.dataset.ccCred; drawConnCreate(); return; }
        const netB = t("[data-cc-net]");
        if (netB && !netB.disabled) { ccKeep(); s.cc.network = netB.dataset.ccNet; drawConnCreate(); return; }
        const kvMode = t("[data-cc-kv-mode]");
        if (kvMode) { ccKeep(); s.cc.kvMode = kvMode.dataset.ccKvMode; drawConnCreate(); return; }
    });
    root.addEventListener("change", (event) => {
        const el = event.target;
        if (el.matches("[data-cc-kind]") && el.value) { const f = ccForm(); s.ccWait = true; drawConnCreate(); dispatch("conn_create_open", { kind: el.value, account: f.account || "", scope: f.scope || {}, label: f.for_label || "" }); return; }
        if (el.matches("[data-cc-secret-kind]")) { ccKeep(); s.cc.secretKind = el.value; drawConnCreate(); return; }
        if (el.matches("[data-cc-gateway], [data-cc-kv]")) ccKeep();
    });
    model.on("change:conn_create", () => { s.ccWait = false; drawConnCreate(); });
    // A request that failed before sending a form still ends the wait (its error is in the status).
    model.on("change:done", () => { if (s.ccWait && s.ccOpen) { s.ccWait = false; drawConnCreate(); } });
    // ---------------------------------------------------------------- Where it goes (destination map)
    const destView = () => model.get("dest_view") || {};
    const destPick = () => model.get("dest_pick") || {};
    const CONF_CLASS = { high: "good", medium: "warn", low: "" };
    const confPill = (c) => c ? pill(`${c[0].toUpperCase()}${c.slice(1)} confidence`, CONF_CLASS[c] || "") : "";
    const entryText = (e) => e ? `${e.domain ? `${esc(e.domain)} \u203a ` : ""}<strong>${esc(e.workspace)}</strong>${e.workspace_new ? " (new, planned)" : ""}${e.lakehouse ? ` \u203a ${esc(e.lakehouse)}${e.lakehouse_new ? " (new, planned)" : ""}` : ""}` : "";
    const recPath = (rec) => `${rec.domain ? `${esc(rec.domain.name)} \u203a ` : ""}<strong>${esc((rec.workspace || {}).name || "")}</strong>${rec.workspace && rec.workspace.new ? " (new, planned)" : ""}${rec.lakehouse ? ` \u203a ${esc(rec.lakehouse.name)}${rec.lakehouse.new ? " (new, planned)" : ""}` : ""}`;
    function recToValue(rec) {
        if (rec.value) return rec.value;
        const part = (x) => x ? { id: x.id, name: x.name } : null;
        return { workspace: part(rec.workspace), lakehouse: part(rec.lakehouse), domain: part(rec.domain) };
    }
    // A step's heading: a functional title and at most one plain line.
    const pageHead = (title, text, acts) => `<div class="p2f-head"><div><h2>${esc(title)}</h2>${text ? `<p>${text}</p>` : ""}</div>${acts ? `<div class="p2f-head-acts">${acts}</div>` : ""}</div>`;
    const STEP_HEAD = {
        policy: ["Policy", "Rules make the recurring decisions. Nothing is written until you approve it in Run."],
        questions: ["Open decisions", ""],
        plan: ["Plan", "Every change, by Purview item and where it lands in Fabric."],
    };
    function decideHead(dv) {
        const step = DTAB_STEP[dtab()] || "plan";
        const [title, text0] = STEP_HEAD[step];
        const text = step === "plan" && dtab() === "worklist" ? `<span data-testid="open-decisions-oneliner">Changes nobody has decided yet; one answer can settle many.</span> <button class="slls-p2f-link" data-dtab-go="all" data-testid="open-decisions-explore">Explore every change \u2192</button>` : text0;
        const nudge = step === "plan" ? (pol().repeated_choices || []).filter((n) => !(s.dismissedNudges || {})[n.op_id]).map((n) => `<div class="slls-p2f-note" data-testid="plan-repeat-nudge">You made the same choice for ${esc(num(n.count))} items. <button class="slls-p2f-link" data-pol-op-rule="${esc(n.op_id)}" data-label="${esc(kindText(n.kind))}">Make it a rule?</button> <button class="slls-p2f-link" data-plan-nudge-dismiss="${esc(n.op_id)}">Dismiss</button></div>`).join("") : "";
        return pageHead(title, text) + subtabsHtml(dv) + (dtab() === "worklist" ? heroHtml(dv) : "") + nudge;
    }
    function heroHtml(dv) {
        const w = wlData();
        const left = w.left || 0;
        // Distinct changes: questions can share them, so their counts do not add up.
        const changes = Math.max(w.changes || 0, polCounts().left || 0, w.pending_changes || 0);
        // Progress in the same unit as everywhere else: changes with an outcome.
        const pcAll = pol().counts && Object.keys(pol().counts).length ? fiveShown(pol().counts) : null;
        const items = pcAll ? pcAll.reduce((a, o) => a + o.count, 0) : Math.max(w.items || 0, (model.get("home") || {}).operations || 0);
        const resolved = changes ? Math.max(0, items - changes) : pcAll ? items : (w.items_resolved || 0);
        const pct = Math.min(changes || left || w.problem ? 99 : 100, items ? Math.round(100 * resolved / items) : (left || w.problem ? 0 : 100));
        const later = qRows().filter((r) => qLater(r) && !r.done).length, mc = manualCount();
        const extra = [[later, `${num(later)} can wait (Later)`], [mc.tasks, `${manualText(mc)}, listed in Run`]].filter(([n]) => n).map(([, t]) => ` \u00b7 ${t}`).join("");
        const sub = left || changes ? `${num(changes)} change${changes === 1 ? "" : "s"} need you${extra}` : w.problem ? "Open decisions are unavailable; completion has not been checked." : `Nothing needs you${extra}`;
        const mode = dtab() === "worklist" && left ? `<div class="p2f-seg p2f-qmode" role="tablist" aria-label="Show open decisions as"><button role="tab" aria-selected="${s.qMode !== "list"}" data-q-mode="focus" data-testid="q-mode-focus">Focus</button><button role="tab" aria-selected="${s.qMode === "list"}" data-q-mode="list" data-testid="q-mode-list">List</button></div>` : "";
        return `<div class="slls-p2f-hero gl-hero" data-testid="decide-hero"><div class="slls-p2f-hero-n" data-testid="decisions-left">${w.problem && !left ? "\u2014" : esc(num(left))}</div>
            <div class="slls-p2f-hero-text"><div class="gl-hero-top"><strong>${left === 1 ? "Open decision" : "Open decisions"}</strong><span class="slls-p2f-muted">${esc(sub)}</span></div>
            <div class="gl-hero-prog"><div class="slls-p2f-track" role="progressbar" aria-label="Changes decided" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${pct}"><div class="slls-p2f-fill" style="width:${pct}%"></div></div><span class="slls-p2f-muted">${esc(pct)}% decided \u00b7 ${esc(num(resolved))} of ${esc(num(items))} ${pcAll ? "changes" : "items"}</span></div></div>${mode}${dtab() === "worklist" && s.qMode !== "list" ? `<button class="slls-p2f-btn p2f-hero-side" data-side-toggle aria-expanded="${!!s.side}" title="Show the details panel next to the decision">${I.listTree}<span>Details</span></button>` : ""}</div>`;
    }
    function previewHtml(v) {
        const p = v.preview;
        if (!p) return "";
        if (!p.groups) return banner("", I.info, `No High-confidence recommendation is waiting. <button class="slls-p2f-btn" data-accept-cancel>Close</button>`);
        const rows = (p.rows || []).map((r) => `<tr><td>${esc(r.label)}</td><td class="num">${esc(num(r.items))}</td><td><strong>${esc(r.workspace)}</strong>${r.lakehouse ? ` \u203a ${esc(r.lakehouse)}` : ""}<div class="slls-p2f-muted">${esc(r.reason)}</div></td></tr>`);
        const warn = p.confirm ? `<p><strong>This changes ${esc(num(p.items))} items.</strong> More than 500 items need an explicit confirmation. <label class="slls-p2f-check"><input type="checkbox" data-accept-confirm ${s.acceptConfirm ? "checked" : ""}><span>I have reviewed the list and want to apply it</span></label></p>` : "";
        return card(I.check, `Accept ${num(p.groups)} High-confidence recommendations?`, `<p class="slls-p2f-hint">Only High recommendations are included. Each can be changed or cleared afterwards, and the change can be undone.</p>${table(["Source", "Items", "Lands in"], rows, "")}${p.groups > rows.length ? `<p class="slls-p2f-muted">The first ${esc(rows.length)} of ${esc(num(p.groups))} are listed.</p>` : ""}${warn}`,
            `<button class="slls-p2f-btn primary" data-accept-apply ${p.confirm && !s.acceptConfirm ? "disabled" : busyAttr()}>Apply ${esc(num(p.groups))}</button> <button class="slls-p2f-btn" data-accept-cancel>Cancel</button>`);
    }
    function keptRows() {
        return ((decideView().worklist || {}).rows || []).filter((r) => r.type === "defer");
    }
    function whereHtml() {
        const v = destView();
        const t = v.totals || {};
        if (!t.groups) return card(I.database, "Where it goes", `<p class="slls-p2f-hint">Nothing here needs a destination yet. Shortcuts and mirrored databases appear once the plan has them.</p>`);
        const params = v.params || {};
        const chip = ([k, n, cls]) => `<span class="slls-p2f-chip ${cls || ""}"><strong>${esc(num(n))}</strong> ${esc(k)}</span>`;
        const done = t.groups ? Math.round(100 * (t.assigned || 0) / t.groups) : 0;
        const cards = `<div class="slls-p2f-sharebar" role="img" aria-label="${esc(num(t.assigned || 0))} of ${esc(num(t.groups))} sources set"><div class="slls-p2f-fill" style="width:${done}%"></div></div><div class="slls-p2f-chips">${[["sources", t.groups], ["set", t.assigned], ["need a destination", t.unassigned, t.unassigned ? "warn" : ""], ["need a lakehouse", t.incomplete, t.incomplete ? "warn" : ""], ["new workspaces planned", t.new_workspaces], ["new lakehouses planned", t.new_lakehouses]].map(chip).join("")}</div>`;
        const rowHtml = (g) => {
            const rec = g.recommendation;
            const parts = crumbParts(g.where);
            const suggested = !g.entry && parts.length;
            const where = parts.length ? `${suggested ? '<span class="gl-where-k">Suggested</span>' : ""}${K.crumb(parts)}` : K.crumb([], "Not chosen yet");
            const fam = g.family === "shortcut" ? ["shortcut", g.items === 1 ? "shortcut" : "shortcuts"] : ["mirrored_database", g.items === 1 ? "mirrored database" : "mirrored databases"];
            const conf = g.entry ? (g.status === "incomplete" ? `<span class="gl-pill t-medium">Needs a lakehouse</span>` : `<span class="gl-pill o-go">Set</span>`) : rec ? tierPill(rec.confidence) : `<span class="slls-p2f-muted">No suggestion</span>`;
            const canUse = !g.entry && rec && rec.workspace && rec.confidence && rec.confidence !== "low" && (g.family !== "shortcut" || rec.lakehouse);
            const acts = `${canUse ? `<button class="slls-p2f-btn" data-dest-use="${esc(g.gid)}" ${busyAttr()}>Use suggestion</button>` : ""}<button class="slls-p2f-btn ${g.entry || canUse ? "" : "primary"}" data-dest-choose="${esc(g.gid)}" data-label="${esc(g.label)}" data-family="${esc(g.family)}">${g.entry ? "Change\u2026" : "Choose\u2026"}</button>${g.entry ? `<button class="slls-p2f-link" data-dest-clear="${esc(g.gid)}" ${busyAttr()}>Clear</button><button class="slls-p2f-link" data-ask-dest="${esc(g.gid)}" data-label="${esc(g.label)}" data-n="${esc(g.items || 0)}" data-value-label="${esc(parts.map((p) => p.name).join(" \u203a "))}" data-testid="dest-ask" style="margin-left:10px">Ask\u2026</button>` : ""}`;
            const isOpen = !!(s.whereOpen || {})[g.gid];
            const accts = isOpen ? `<div class="gl-accts">${(g.accounts || []).map((a) => `<div class="gl-acct" data-testid="dest-account"><span class="x">${K.ico(gi(srcIcon(g.label)), "", "sm")}<span><b>${esc(a.name)}</b> <span class="slls-p2f-muted">${esc(num(a.items))} item(s)</span></span></span><span>${a.entry ? `${K.crumb(crumbParts([{ k: "domain", n: a.entry.domain }, { k: "workspace", n: a.entry.workspace, new: a.entry.workspace_new }, { k: "lakehouse", n: a.entry.lakehouse, new: a.entry.lakehouse_new }].filter((x) => x.n)))} ${pill("your decision", "warn")}` : `<span class="slls-p2f-muted">Same as ${esc(g.label)}</span>`}</span><span class="acts"><button class="slls-p2f-btn" data-dest-choose="${esc(a.gid)}" data-label="${esc(`${a.name} (${g.label})`)}" data-family="${esc(g.family)}">${a.entry ? "Change" : "Change\u2026"}</button>${a.entry ? ` <button class="slls-p2f-link" data-dest-clear="${esc(a.gid)}" ${busyAttr()}>Clear</button>` : ""}</span></div>`).join("")}${(g.accounts_total || 0) > (g.accounts || []).length ? `<div class="slls-p2f-muted gl-acct">The ${esc(num((g.accounts || []).length))} largest of ${esc(num(g.accounts_total))} accounts are listed.</div>` : ""}</div>` : "";
            const caret = (g.accounts_total || 0) > 0 ? `<button class="slls-p2f-caret" data-where-expand="${esc(g.gid)}" aria-expanded="${isOpen}" aria-label="Show the accounts in ${esc(g.label)}">${CHEV(isOpen)}</button>` : `<span class="gl-caret-pad"></span>`;
            return `<div class="gl-wrow ${s.pickGid === g.gid ? "sel" : ""}" data-testid="dest-row"><div class="x">${caret}${K.ico(gi("folder"), "", "sm")}<div class="tx"><div class="nm" title="${esc(g.label)}">${esc(g.label)}</div><div class="slls-p2f-muted">Purview collection \u00b7 ${esc(num(g.items))} item(s)${g.accounts_total > 1 ? ` \u00b7 ${esc(num(g.accounts_total))} accounts` : ""}${g.open ? ` \u00b7 ${esc(num(g.open))} open` : ""}</div></div></div>
                <span class="gl-arr" role="img" aria-label="becomes">${ARROW}</span><div class="x">${K.ico(gi(fam[0]), "fab", "sm")}<div class="tx"><div class="nm">${esc(g.becomes || `${num(g.items)} ${fam[1]}`)}</div>${where}</div></div><div class="gl-conf">${conf}</div><div class="acts">${acts}</div></div>${accts}`;
        };
        const order = [];
        const byDom = {};
        (v.rows || []).forEach((g) => { const d = g.domain || ""; if (!byDom[d]) { byDom[d] = []; order.push(d); } byDom[d].push(g); });
        order.sort((a, b) => (a ? 0 : 1) - (b ? 0 : 1));
        const groups = order.map((d) => `<div class="gl-dom" data-testid="dest-domain"><div class="gl-domh">${K.ico(gi(d ? "fabric_domain" : "workspace"), d ? "fab" : "", "sm")}<b>${esc(d || "No Fabric domain yet")}</b><span class="slls-p2f-muted">${d ? "domain \u00b7 " : ""}${esc(num(byDom[d].length))} source(s)</span></div>${byDom[d].map(rowHtml).join("")}</div>`).join("");
        const kept = keptRows();
        const keptHtml = kept.length ? `<div class="gl-dom" data-testid="dest-kept"><div class="gl-domh">${K.ico(gi("later"), "later", "sm")}<b>Kept for later</b><span class="slls-p2f-muted">not written to Fabric yet</span></div>${kept.map((r) => `<div class="gl-wrow"><div class="x"><span class="gl-caret-pad"></span>${K.ico(gi(r.from.i), "", "sm")}<div class="tx"><div class="nm">${esc(r.label)}</div><div class="slls-p2f-muted">Governance concept \u00b7 ${esc(r.from.sub)}</div></div></div><span class="gl-arr">${ARROW}</span><div class="x">${K.ico(gi("later"), "later", "sm")}<div class="tx"><div class="nm">${r.done ? "Later \u2014 coming to Fabric later" : "Kept for later"}</div><div class="slls-p2f-muted">${esc(r.missing)}</div></div></div><div class="gl-conf">${r.done ? `<span class="gl-pill o-later">Later</span>` : tierPill("high")}</div><div class="acts"><button class="slls-p2f-btn" data-wl-go="${esc(r.id)}">${r.done ? "Open" : "Decide"}</button></div></div>`).join("")}</div>` : "";
        const first = (v.offset || 0) + 1, last = Math.min(v.rows_total, (v.offset || 0) + (v.page || 25));
        const pager2 = `<div class="slls-p2f-toolbar"><div class="slls-p2f-search">${I.search}<input class="slls-p2f-input" data-dest-search placeholder="Find a Purview source (press Enter)" aria-label="Search sources" value="${esc(params.query || "")}"></div>
            <select class="slls-p2f-input slls-p2f-facet" data-dest-status aria-label="Show">${[["", "All sources"], ["unassigned", "Need a destination"], ["incomplete", "Need a lakehouse"], ["assigned", "Set"]].map(([a, b]) => option(a, b, params.status || "")).join("")}</select>
            <button class="slls-p2f-btn primary" data-accept-preview ${t.unassigned ? busyAttr() : "disabled"} title="Review the High-confidence recommendations before applying them">Review High recommendations</button>
            <span class="slls-p2f-muted">${esc(num(first))}\u2013${esc(num(last))} of ${esc(num(v.rows_total))}</span>
            <button class="slls-p2f-btn" data-dest-page="${(v.offset || 0) - (v.page || 25)}" ${(v.offset || 0) ? "" : "disabled"}>Previous</button><button class="slls-p2f-btn" data-dest-page="${(v.offset || 0) + (v.page || 25)}" ${last < v.rows_total ? "" : "disabled"}>Next</button></div>`;
        const replan = v.replan_seconds ? `<p class="slls-p2f-muted">The last change re-planned in ${esc(v.replan_seconds)} s.</p>` : "";
        return card(I.database, "Where everything goes", `<p class="slls-p2f-hint">Each Purview source, what it becomes in Fabric, and where it lands (domain \u203a workspace \u203a lakehouse). Every item inherits its source's place unless a rule or its own decision says otherwise. A new workspace or lakehouse is only planned here; it is created when you approve it.</p>${v.note ? banner("", I.info, esc(v.note)) : ""}<div data-testid="dest-summary">${cards}</div>${previewHtml(v)}${pager2}${groups || '<div class="slls-p2f-empty">No source matches.</div>'}${(v.offset || 0) ? "" : keptHtml}${replan}`) + pickerHtml();
    }
    function pickerHtml() {
        if (!s.pickGid) return "";
        const p = destPick();
        const pk = s.pickState = s.pickState || { query: "", domain: null };
        const mine = p.gid === s.pickGid;
        // The picker starts at the current destination, else at the recommendation.
        if (mine && p.selected && pk.seeded !== s.pickGid) {
            pk.seeded = s.pickGid;
            if (pk.workspace == null) {
                pk.domain = p.selected.domain || null;
                pk.workspace = p.selected.workspace.id; pk.workspaceName = p.selected.workspace.name || "";
                pk.item = p.selected.item || null;
            }
        }
        const label0 = s.pickLabel || "";
        const shortcut = s.pickFamily === "shortcut";
        const doms = p.domains || [];
        const domName = (id) => ((doms.find((d) => d.id === id) || {}).name || "");
        const rec = mine ? p.rec : null;
        const recBadge = '<span class="gl-badge">Recommended</span>';
        const opt = (attrs, icon, name, sub, right, on, dis) => `<button class="gl-opt ${on ? "on" : ""} ${dis ? "dis" : ""}" ${attrs} ${dis ? 'aria-disabled="true"' : ""} role="option" aria-selected="${!!on}" tabindex="${on ? 0 : -1}">${K.ico(icon, on ? "fab" : "", "sm")}<span class="tx"><span class="nm">${esc(name)}</span>${sub ? `<span class="sb">${esc(sub)}</span>` : ""}</span>${right || ""}</button>`;
        const chev = `<span class="chev">${G.chevron_right}</span>`;
        const allCount = p.workspaces_total_all || (doms.reduce((n, d) => n + d.count, 0) + (p.unassigned || 0));
        const domainCol = p.grouped ? `<div class="gl-col" data-testid="picker-col-domain"><div class="gl-colh">${gi("fabric_domain")}<span>Domain</span><span class="n">${esc(num(doms.length))}</span></div><div class="gl-colb" role="listbox" aria-label="Domains">${opt('data-pick-domain="__all"', gi("workspace"), "All workspaces", `${num(allCount)} workspaces`, chev, pk.domain === null)}${doms.map((d) => opt(`data-pick-domain="${esc(d.id)}"`, gi("fabric_domain"), d.name, `${num(d.count)} workspace${d.count === 1 ? "" : "s"}`, `${rec && rec.domain && rec.domain.id === d.id ? recBadge : ""}${chev}`, pk.domain === d.id)).join("")}${p.unassigned ? opt('data-pick-domain="__none"', gi("workspace"), "No domain", `${num(p.unassigned)} workspaces`, chev, pk.domain === "") : ""}</div></div>` : "";
        const wsRows = (p.workspaces || []).map((w) => opt(`data-pick-ws="${esc(w.id)}" data-name="${esc(w.name)}" data-domain="${esc(w.domainId || "")}"`, gi("workspace"), w.name, w.writable ? (w.role ? `Your role: ${w.role}` : "") : "View only \u00b7 someone with write will need to run it", `${(rec && rec.workspace && rec.workspace.id === w.id) || w.recommended === "high" ? recBadge : ""}<span class="gl-acc ${w.writable ? "" : "ro"}" data-testid="picker-ws-access">${w.writable ? "Can write" : "View only"}</span>${shortcut ? chev : ""}`, pk.workspace === w.id, false)).join("");
        const wsPager = (p.workspaces_total || 0) > (p.page || 40) ? `<div class="gl-colpager"><button class="slls-p2f-btn" data-pick-page="${(p.offset || 0) - (p.page || 40)}" ${(p.offset || 0) ? "" : "disabled"}>Previous</button><span class="slls-p2f-muted">${esc(num((p.offset || 0) + 1))}\u2013${esc(num(Math.min(p.workspaces_total, (p.offset || 0) + (p.page || 40))))} of ${esc(num(p.workspaces_total))}</span><button class="slls-p2f-btn" data-pick-page="${(p.offset || 0) + (p.page || 40)}" ${(p.offset || 0) + (p.page || 40) < (p.workspaces_total || 0) ? "" : "disabled"}>Next</button></div>` : "";
        const caps = p.capacities || [];
        const cf = s.createForm;
        const inDomain = pk.domain ? domName(pk.domain) : "";
        const newWs = cf ? `<div class="gl-newform" data-testid="picker-new-workspace"><div class="h">${G.plus}<span>New workspace${inDomain ? ` in ${esc(inDomain)}` : ""} (planned)</span></div>
            <input class="slls-p2f-input" data-create="name" placeholder="Workspace name" aria-label="New workspace name" value="${esc(cf.name || "")}">
            <select class="slls-p2f-input" data-create="capacity" aria-label="Capacity">${option("", caps.length ? "Capacity\u2026" : "No assignable capacity", cf.capacity || "")}${caps.map((c) => option(c.id, `${c.displayName || c.id}${c.sku ? ` (${c.sku})` : ""}`, cf.capacity || "")).join("")}</select>
            ${doms.length && !inDomain ? `<select class="slls-p2f-input" data-create="domain" aria-label="Domain">${option("", "No domain", cf.domain || "")}${doms.map((d) => option(d.id, d.name, cf.domain || "")).join("")}</select>` : ""}
            ${shortcut ? `<input class="slls-p2f-input" data-create="lakehouse" placeholder="New lakehouse name" aria-label="New lakehouse name" value="${esc(cf.lakehouse || "")}">` : ""}
            <div class="slls-p2f-muted">Created only after you approve the plan. Needs permission to create workspaces and assign the capacity${doms.length ? ", and a domain admin or contributor role for the domain" : ""}.</div><button class="slls-p2f-link" data-create-cancel>Cancel</button></div>`
            : `<button class="gl-newopt" data-create-open>${G.plus}<span>New workspace${inDomain ? ` in ${esc(inDomain)}` : ""} (planned)</span></button>`;
        const wsCol = `<div class="gl-col" data-testid="picker-col-workspace"><div class="gl-colh">${gi("workspace")}<span>Workspace${inDomain ? ` in ${esc(inDomain)}` : pk.domain === "" ? "s without a domain" : ""}</span><span class="n">${esc(num(p.workspaces_total || 0))}</span></div><div class="gl-colb">${wsRows ? `<div role="listbox" aria-label="Workspaces">${wsRows}</div>` : '<div class="slls-p2f-muted gl-pad">No workspace matches.</div>'}${wsPager}${newWs}</div></div>`;
        const items = p.items && p.items.workspace_id === pk.workspace ? p.items : null;
        const lhRows = items ? (items.rows || []).map((i) => opt(`data-pick-item="${esc(i.id)}" data-name="${esc(i.name)}"`, gi("lakehouse"), i.name, i.description || i.type || "Lakehouse", rec && rec.lakehouse && rec.lakehouse.id === i.id ? recBadge : "", pk.item && pk.item.id === i.id)).join("") : "";
        const newLh = pk.newLakehouse ? `<div class="gl-newform on" data-testid="picker-new-lakehouse"><div class="h">${G.plus}<span>New lakehouse in ${esc(pk.workspaceName || "this workspace")} (planned)</span></div><input class="slls-p2f-input" data-pick-newlh aria-label="New lakehouse name" value="${esc(pk.newLakehouse)}"><div class="slls-p2f-muted">Created only after you approve the plan.</div></div>`
            : pk.workspace ? `<button class="gl-newopt" data-pick-newlh-use>${G.plus}<span>New lakehouse in ${esc(pk.workspaceName || "this workspace")} (planned)</span></button>` : "";
        const itemCol = shortcut ? `<div class="gl-col" data-testid="picker-col-item"><div class="gl-colh">${gi("lakehouse")}<span>Lakehouse${pk.workspace ? ` in ${esc(pk.workspaceName || "")}` : ""}</span><span class="n">${items ? esc(num(items.total)) : ""}</span></div><div class="gl-colb">${!pk.workspace ? '<div class="slls-p2f-muted gl-pad">Choose a workspace to see its lakehouses.</div>' : !items ? K.skeleton(3) : (lhRows ? `<div role="listbox" aria-label="Lakehouses">${lhRows}</div>` : items.source === "unavailable" ? '<div class="slls-p2f-muted gl-pad" data-testid="picker-items-error">This workspace\u2019s lakehouses couldn\u2019t be read. Try again, or plan a new one.</div>' : '<div class="slls-p2f-muted gl-pad">No lakehouse yet: plan a new one.</div>') + (items.fallback ? '<div class="gl-subnote" data-testid="picker-fallback" title="The OneLake catalog search call failed">Search unavailable; listed this workspace\u2019s items instead.</div>' : "")}${newLh}</div></div>` : "";
        // What "Land here" records, as a breadcrumb.
        const ws = (p.workspaces || []).find((w) => w.id === pk.workspace);
        const selDomain = cf ? (inDomain || domName(cf.domain)) : ws && ws.domainId ? domName(ws.domainId) : (pk.domain ? domName(pk.domain) : "");
        const sel = cf ? [{ k: "domain", n: selDomain }, { k: "workspace", n: cf.name || "new workspace", new: true }, shortcut ? { k: "lakehouse", n: cf.lakehouse || "new lakehouse", new: true } : null]
            : [{ k: "domain", n: selDomain }, { k: "workspace", n: pk.workspace ? pk.workspaceName : "" }, shortcut ? (pk.newLakehouse ? { k: "lakehouse", n: pk.newLakehouse, new: true } : pk.item ? { k: "lakehouse", n: pk.item.name } : null) : null];
        const selParts = crumbParts(sel.filter((x) => x && x.n));
        const ready = cf ? !!(cf.name || "").trim() : !!pk.workspace && (!shortcut || !!pk.item || !!(pk.newLakehouse || "").trim());
        const recComplete = rec && rec.workspace && (!shortcut || rec.lakehouse);
        const recCard = rec && (rec.workspace || rec.domain) ? `<div class="gl-rec" data-testid="picker-recommended">${K.ico(G.sparkles, "fab")}<div class="tx"><div class="gl-rec-h"><b>Recommended</b>${K.crumb(crumbParts(p.where_rec))}${tierPill(rec.confidence)}</div><div class="slls-p2f-muted">${esc([...new Set([(rec.domain || {}).reason ? `Domain: ${rec.domain.reason}` : "", (rec.workspace || {}).reason ? `workspace: ${rec.workspace.reason}` : "", (rec.lakehouse || {}).reason ? `lakehouse: ${rec.lakehouse.reason}` : ""].filter(Boolean))].join("; "))}</div></div>${recComplete ? `<button class="slls-p2f-btn primary" data-pick-userec ${busyAttr()}>Use recommended</button>` : ""}</div>` : "";
        const footer = `<div class="gl-pkf" data-testid="picker-footer"><span class="k">Lands in</span>${K.crumb(selParts, shortcut ? "Choose a workspace and a lakehouse" : "Choose a workspace")}${!cf && ws && !ws.writable ? '<span class="gl-subnote" data-testid="picker-view-only">View only: someone with write will need to run it</span>' : ""}<span class="sp"></span><button class="slls-p2f-btn" data-pick-close>Cancel</button>${cf ? `<button class="slls-p2f-btn primary" data-create-save ${busyAttr()}>Plan this workspace</button>` : `<button class="slls-p2f-btn primary" data-pick-confirm ${ready ? busyAttr() : "disabled"}>${G.check}<span>Land here</span></button>`}</div>`;
        const tools = `<div class="gl-pktools"><div class="slls-p2f-search">${I.search}<input class="slls-p2f-input" data-pick-search placeholder="Search workspaces (press Enter)" aria-label="Search workspaces" value="${esc(pk.query || "")}"></div><span class="gl-kbd" aria-hidden="true"><b>\u2191</b><b>\u2193</b> move \u00b7 <b>\u2192</b> open \u00b7 <b>Enter</b> choose \u00b7 <b>Esc</b> close</span></div>`;
        const now = mine ? crumbParts(p.where_now) : [];
        const what = mine && p.items_count ? ` \u00b7 ${num(p.items_count)} item${p.items_count === 1 ? "" : "s"}` : "";
        if (s.pickFocusCol != null || s.pickFocusInit) setTimeout(pickFocus, 0);
        return `<div class="gl-scrim" data-pick-scrim><div class="gl-pk" data-testid="dest-picker" role="dialog" aria-modal="true" aria-label="Choose where ${esc(label0)} lands">
            <div class="gl-pkh"><div class="gl-pkh-row"><h2>Choose where <span class="hl">${esc(label0)}</span> lands</h2><button class="gl-x" data-pick-close aria-label="Close">${G.close}</button></div><div class="gl-now"><span>Now:</span>${K.crumb(now, "Not chosen yet")}<span class="slls-p2f-muted">${esc(what)}</span></div></div>
            <div class="gl-pkb">${p.note ? banner("", I.info, esc(p.note)) : ""}${recCard}${tools}<div class="gl-cols ${shortcut ? "three" : "two"} ${p.grouped ? "" : "flat"}">${domainCol}${wsCol}${itemCol}</div></div>${footer}</div></div>`;
    }
    function pickRequest(extra = {}) {
        const pk = s.pickState = s.pickState || { query: "", domain: null };
        Object.assign(pk, extra.state || {});
        const payload = { query: pk.query || "", hint: s.pickLabel || "", offset: extra.offset || 0, gid: s.pickGid, start: !!extra.start };
        if (pk.domain !== null && pk.domain !== undefined) payload.domain_id = pk.domain;
        if (pk.workspace) { payload.workspace_id = pk.workspace; payload.types = ["Lakehouse"]; }
        dispatch("dest_pick", payload);
    }
    // Every destination answer is undoable (toast) and listed under "You answered"
    // with Change and Undo until the page is reloaded.
    function destAnswered(gid, labelText, family, text) {
        s.myAnswers = [{ gid, label: labelText || "", family: family || "", text, at: Date.now() }].concat((s.myAnswers || []).filter((x) => x.gid !== gid)).slice(0, 6);
        s.answerToastAt = Date.now();
        s.answerToasts = s.answerToasts || {};
        Object.values(s.answerToasts).forEach((el) => { if (el && el.isConnected && el.kill) el.kill(); });
        s.answerToasts[gid] = K.toast(text, { undo: () => undoAnswer(gid), ms: 30000, hold: () => !!model.get("busy") || !!s.pending });
    }
    function undoAnswer(gid) {
        const shown = (s.answerToasts || {})[gid];
        if (shown && shown.isConnected) shown.remove();
        dispatch("dest_set", { gid, value: null });
        s.myAnswers = (s.myAnswers || []).filter((x) => x.gid !== gid);
    }
    // ---------------------------------------------------------------- Policy (FR-92, FR-94)
    const pol = () => model.get("policy") || {};
    const POL_OUT = ["settle", "decide", "ask", "defer", "hide"];
    const POL_OUT_TEXT = { settle: "Automatic", decide: "Suggest", ask: "Ask me", defer: "Later", hide: "Skip" };
    const POL_OUT_TIP = { settle: "Automatic: the rule decides; you still approve the run", decide: "Suggest: the rule recommends; you confirm it", ask: "Ask me: it stays an open decision for you", defer: "Later: kept out of this migration for now", hide: "Skip: left out of the migration" };
    const POL_RULE_VERB = { settle: "automatic", decide: "suggest", ask: "ask me", defer: "later", hide: "skip" };
    function polDraft() {
        if (!s.polDraft) {
            const v = pol().value || {};
            s.polDraft = JSON.parse(JSON.stringify({ profile: v.profile || null, edits: v.edits || {}, user_rules: v.user_rules || [], mappings: v.mappings || {} }));
            if (v.imported) s.polDraft.imported = v.imported;
        }
        return s.polDraft;
    }
    function polSimulate() {
        s.polDirty = true; s.polSimSeq = (s.polSimSeq || 0) + 1; s.polSimulating = true;
        clearTimeout(s.polSimT);
        const seq = s.polSimSeq;
        s.polSimT = setTimeout(() => bgDispatch("policy_simulate", { draft: polDraft(), sim_seq: seq }), 300);
        drawDecide();
    }
    function polDiscard() { clearTimeout(s.polSimT); s.polDraft = null; s.polDirty = false; s.polSimulating = false; }
    function polStats(id) {
        const p = pol();
        const sim = s.polDirty && p.sim && !p.sim.error ? (p.sim.rules || []).find((r) => r.id === id) : null;
        return sim || (p.rules || []).find((r) => r.id === id) || {};
    }
    function polRules() {
        const d = polDraft();
        const profile = (pol().rules || []).filter((r) => r.layer === "profile").map((r) => {
            const e = d.edits[r.id] || {};
            return Object.assign({}, r, { enabled: e.enabled != null ? e.enabled : r.enabled, outcome: e.outcome || r.outcome, params: Object.assign({}, r.params || {}, e.params || {}), edited: !!Object.keys(e).length });
        });
        const mine = (d.user_rules || []).map((r) => Object.assign({ enabled: true, params: {}, priority: 0 }, r, { layer: "mine" }));
        return mine.concat(profile);
    }
    function polCounts() {
        const p = pol();
        return (s.polDirty && p.sim && p.sim.counts) || p.counts || {};
    }
    // "Decisions left", from one source: the Worklist's open cards when it is current,
    // else the policy's count (a draft being simulated shows its own estimate).
    function decLeft(c) {
        const w = decideView().worklist;
        const current = w && w.rows && !decideView().stale && !(s.polDirty && c === polCounts() && pol().sim);
        if (current) return w.left || 0;
        return c.decisions != null ? c.decisions : (c.left || 0);
    }
    // The five outcomes as every page shows them. With a current Worklist, Needs you
    // counts the distinct changes its questions cover (the Questions page's number);
    // undecided changes no question covers (under a Later or Manual card) wait as Later.
    // Manual work in one unit everywhere: tasks (one per source to set up by hand) and
    // the changes they hold.
    function manualCount() {
        const pc = pol().adopted ? (pol().counts || {}) : {};
        if (pc.guided) return { tasks: pc.guided_sources || (pc.guided_groups || []).length || 1, changes: pc.guided };
        const rows = qRows().filter(qManual);
        return { tasks: rows.length, changes: rows.reduce((n, r) => n + qChanges(r), 0) };
    }
    const manualText = (m) => `${num(m.tasks)} manual task${m.tasks === 1 ? "" : "s"}${m.changes ? ` (${num(m.changes)} change${m.changes === 1 ? "" : "s"})` : ""}`;
    function fiveShown(c) {
        const five = fiveOf(c);
        const w = decideView().worklist;
        const sim = s.polDirty && c === polCounts() && pol().sim;
        if (!w || w.changes == null || !w.rows || decideView().stale) return five;
        const needs = five.find((o) => o.key === "needs"), later = five.find((o) => o.key === "later");
        // A simulated draft is shifted by the saved policy's offset, so an edit that moves
        // nothing shows the same numbers as the saved bar.
        const savedNeeds = sim ? (fiveOf(pol().counts || {}).find((o) => o.key === "needs") || { count: 0 }).count : needs.count;
        const extra = Math.min(savedNeeds - w.changes, needs.count);
        if (sim && extra > 0) { needs.count -= extra; later.count += extra; later.parts = Object.assign({}, later.parts, { uncovered: extra }); return five; }
        if (extra <= 0) return five;
        needs.count = w.changes;
        needs.parts = { left: w.changes };
        later.count += extra;
        later.parts = Object.assign({}, later.parts, { uncovered: extra });
        return five;
    }
    function polLeftLead(c) {
        const dec = decLeft(c);
        const ch = fiveShown(c).find((o) => o.key === "needs").count;
        return `<span class="pol-lead" data-testid="policy-decisions-left">${outcomeChip("needs")}<span><b>${esc(num(dec))}</b> open decision${dec === 1 ? "" : "s"}${ch ? ` <span class="slls-p2f-muted">(${esc(num(ch))} change${ch === 1 ? "" : "s"})</span>` : ""}</span></span>`;
    }
    // What the deferred or hidden count holds, by rule or reason (opened from the strip).
    function polOutReasons(c) {
        const open = s.polOpen;
        if (!open || !(c[`${open}_reasons`] || []).length) return "";
        const list = c[`${open}_reasons`].map((r) => `<li class="pol-reason" data-testid="policy-out-reason"><span class="pol-rtext">${esc(r.text)}${r.rule ? ` <span class="slls-p2f-muted">(rule)</span>` : ""}</span><span class="num">${esc(num(r.ops))} change${r.ops === 1 ? "" : "s"}</span><span></span><span>${r.rule ? `<button class="slls-p2f-link" data-pol-byrule="${esc(r.rule)}">By rule</button>` : ""} <button class="slls-p2f-link" data-pol-out-list="${esc(open)}" data-rule="${esc(r.rule || "")}" data-text="${esc(r.rule ? "" : r.text)}" data-label="${esc(r.text)}" data-testid="policy-${esc(open)}-list">List them</button></span></li>`).join("");
        return `<div class="pol-reasons" data-testid="policy-out-${open}"><div class="slls-p2f-muted">${open === "deferred" ? "Later, because:" : "Skipped, because:"}</div><ul class="pol-reasons-list">${list}</ul></div>`;
    }
    function polReasons() {
        const rs = (polCounts().reasons || []).slice(0, 12);
        if (!rs.length) return "";
        const row = (r) => `<li class="pol-reason" data-testid="policy-reason" data-code="${esc(r.code)}"><span class="pol-rtext">${esc(r.text)}</span><span class="num">${esc(num(r.decisions))} decision${r.decisions === 1 ? "" : "s"}</span><span class="num slls-p2f-muted">${esc(num(r.ops))} change${r.ops === 1 ? "" : "s"}</span><span>${(r.suggestions || (r.suggest ? [r.suggest] : [])).map((sg, i) => `<button class="slls-p2f-link" data-pol-suggest="${esc(r.code)}" data-pol-suggest-i="${i}" data-testid="policy-suggest">${esc(sg.label)}</button>`).join('<span class="slls-p2f-muted"> \u00b7 </span>')}</span></li>`;
        const more = rs.length > 3 ? `<details class="pol-rmore"${s.polReasonsOpen ? " open" : ""} data-pol-reasons-more><summary>${esc(num(rs.length - 3))} more reason${rs.length - 3 === 1 ? "" : "s"}</summary><ul class="pol-reasons-list">${rs.slice(3).map(row).join("")}</ul></details>` : "";
        return `<div class="pol-reasons" data-testid="policy-reasons"><div class="slls-p2f-muted">Why decisions are still open</div><ul class="pol-reasons-list">${rs.slice(0, 3).map(row).join("")}</ul>${more}</div>`;
    }
    function polApplySuggest(code, i) {
        const r = (polCounts().reasons || []).find((x) => x.code === code);
        const sg = r && ((r.suggestions || [])[i || 0] || r.suggest);
        if (!sg) return;
        const d = polDraft();
        if (sg.rule && !(d.user_rules || []).some((x) => x.id === sg.rule.id)) d.user_rules = (d.user_rules || []).concat([Object.assign({ enabled: true }, sg.rule)]);
        Object.entries(sg.edit || {}).forEach(([id, e]) => { d.edits[id] = Object.assign({}, d.edits[id], e); });
        s.dtab = "policy"; s.polTab = "rules";
        polSimulate();
    }
    // What a draft changes, in the units shown: decisions left before and after, then
    // the operations whose outcome or task moves and the decisions the rules record.
    function polDraftDiff(p) {
        const before = decLeft(p.counts || {});
        const after = p.sim.counts && p.sim.counts.decisions != null ? p.sim.counts.decisions : before;
        const d = p.sim.diff;
        const left = before === after ? `decisions left stay ${num(after)}` : `decisions left ${num(before)} \u2192 ${num(after)}`;
        const was = p.counts || {};
        const now = p.sim.counts || {};
        const names = [["settled", "settled"], ["approve", "to approve"], ["review", "to review"], ["guided", "guided tasks"], ["waiting", "waiting"], ["deferred", "deferred"], ["hidden", "hidden"], ["left", "changes to decide"]];
        const moved = names.map(([k, t]) => [t, (now[k] || 0) - (was[k] || 0)]).filter(([, n]) => n).map(([t, n]) => `${t} ${n > 0 ? "+" : "\u2212"}${num(Math.abs(n))}`);
        return ` \u00b7 draft (not saved): ${left}${moved.length ? `; ${moved.join(", ")}` : ""}${d.decisions ? `; ${num(d.decisions)} rule decision${d.decisions === 1 ? "" : "s"} change` : ""}${p.sim.new_workspaces ? `; would plan ${num(p.sim.new_workspaces)} new workspace(s)` : ""}`;
    }
    function polStrip() {
        const c = polCounts();
        const p = pol();
        if (!Object.keys(c).length && !plan().plan_id) return `<div class="pol-strip" data-testid="policy-strip" role="status">Counting changes for each rule\u2026</div>`;
        const err = s.polDirty && p.sim && p.sim.error ? `<div class="slls-p2f-note bad">${p.sim.error.map(esc).join("<br>")}</div>` : "";
        const open = { later: "deferred", skipped: "hidden" };
        const items = fiveShown(c).filter((o) => o.key !== "needs").map((o) => {
            const notes = Object.entries(o.parts).filter(([b, n]) => n && OUTCOME_NOTES[b]).map(([b, n]) => `${num(n)} ${OUTCOME_NOTES[b]}`).join(", ");
            const inner = `${outcomeChip(o.key)}<b>${esc(num(o.count))}</b>`;
            const k = open[o.key];
            if (k && o.count) return `<button class="pol-ochip" data-pol-open="${k}" aria-expanded="${s.polOpen === k}" data-testid="policy-open-${k}" title="${esc(notes || o.label)}: list why">${inner}</button>`;
            return `<span class="pol-ochip" title="${esc(notes || o.label)}">${inner}</span>`;
        }).join("");
        return `<div class="pol-strip" data-testid="policy-strip" role="status" aria-live="polite">${polLeftLead(c)}<span class="pol-ochips">${items}</span></div>${err}`;
    }
    function polTitle(r) {
        const params = r.params || {};
        return String(r.title || "").split(/(\{[a-z_]+\})/).map((part) => {
            const m = /^\{([a-z_]+)\}$/.exec(part);
            if (!m || !(m[1] in params)) return esc(part);
            const v = params[m[1]];
            const text = Array.isArray(v) ? v.join(", ") : String(v);
            return `<input class="slls-p2f-input pol-chip" data-pol-param="${esc(r.id)}" data-key="${esc(m[1])}" data-list="${Array.isArray(v) ? 1 : ""}" value="${esc(text)}" aria-label="${esc(m[1])}" style="width:${Math.max(4, Math.min(Array.isArray(v) ? 44 : 24, text.length + 2))}ch">`;
        }).join("");
    }
    const POL_TONE = { settle: "ready", decide: "approved", ask: "needs", defer: "deferred", hide: "excluded" };
    const POL_STAGE = [["mine", "Your rules"], ["structure", "Structure"], ["landing", "Landing data"], ["content", "Metadata"], ["triage", "Scope"]];
    function polRuleRow(r) {
        const st = polStats(r.id);
        const params = Object.keys(r.params || {}).filter((k) => !String(r.title || "").includes(`{${k}}`));
        const extra = params.map((k) => { const v = r.params[k]; const text = Array.isArray(v) ? v.join(", ") : String(v); return `<label class="pol-param">${esc(label(k))} <input class="slls-p2f-input pol-chip" data-pol-param="${esc(r.id)}" data-key="${esc(k)}" data-list="${Array.isArray(v) ? 1 : ""}" value="${esc(text)}" aria-label="${esc(k)}" style="width:${Math.max(4, Math.min(Array.isArray(v) ? 44 : 24, text.length + 2))}ch"></label>`; }).join(" ");
        const refs = (r.refs || []).map((x) => /^https:\/\//.test(x) ? `<a href="${esc(x)}" target="_blank" rel="noopener noreferrer">${esc(x.replace(/^https:\/\/(www\.)?/, "").slice(0, 60))}</a>` : `<span>${esc(x)}</span>`).join(" \u00b7 ");
        const reach = st.decision_reach != null ? st.decision_reach : st.groups ? st.groups : (st.wins != null ? st.wins : st.applies) || 0;
        const overrides = st.decision_overrides != null ? st.decision_overrides : st.exceptions || 0;
        const counting = !!pol().reach_pending || !plan().plan_id;
        const reachText = counting ? "counting\u2026" : `${num(reach)} change${reach === 1 ? "" : "s"}`;
        const reachTitle = counting ? "Counting changes for this rule." : `Decided by it: ${reachText}. Matched ${num(st.matches || 0)}${st.also ? `; ${num(st.also)} more matched but a higher rule decided` : ""}${st.exceptions ? `; ${num(st.exceptions)} of your decisions override this rule` : ""}.`;
        const open = !!(s.polWhy || {})[r.id];
        const why = open ? `<div class="pol-why" data-testid="policy-rule-why">${r.rationale ? `<p>${esc(r.rationale)}</p>` : ""}${refs ? `<div class="slls-p2f-muted">${refs}</div>` : ""}<div class="slls-p2f-muted">${esc(reachTitle)}${st.conflicts ? ` <span class="bad">${esc(num(st.conflicts))} conflict(s).</span>` : ""}</div>${st.wins || st.exceptions ? `<button class="slls-p2f-link" data-pol-byrule="${esc(r.id)}">See what it decided</button>` : ""}</div>` : "";
        const tags = (r.layer === "mine" ? '<span class="slls-p2f-pill">mine</span>' : r.edited ? '<span class="slls-p2f-pill warn">edited</span>' : "") + (r.safety ? '<span class="slls-p2f-pill bad" title="A safety rule: an ask, defer or hide that no settle overrides">safety</span>' : "") + (st.conflicts ? `<span class="slls-p2f-pill bad">${esc(num(st.conflicts))} conflict${st.conflicts === 1 ? "" : "s"}</span>` : "");
        return `<div class="pol-rule ${r.enabled ? "" : "off"} ${s.polHighlight === r.id ? "pol-highlight" : ""}" ${s.polHighlight === r.id ? 'style="outline:2px solid var(--ui-accent);outline-offset:3px"' : ""} data-testid="policy-rule" data-rule="${esc(r.id)}">
            <input type="checkbox" class="p2f-switch" data-pol-enabled="${esc(r.id)}" ${r.enabled ? "checked" : ""} role="switch" aria-label="Rule on: ${esc(r.title)}" title="${r.enabled ? "On" : "Off"}">
            <div class="pol-sentence"><span>${polTitle(r)}</span>${extra ? ` ${extra}` : ""}${tags ? ` <span class="pol-tags">${tags}</span>` : ""}</div>
            <span class="p2f-outsel" data-tone="${POL_TONE[r.outcome] || ""}"><select data-pol-outcome="${esc(r.id)}" aria-label="Outcome of: ${esc(r.title)}" title="${esc(POL_OUT_TIP[r.outcome] || "")}">${POL_OUT.map((o) => `<option value="${o}" title="${esc(POL_OUT_TIP[o])}" ${o === r.outcome ? "selected" : ""}>${esc(POL_OUT_TEXT[o])}</option>`).join("")}</select></span>
            <span class="pol-reach" title="${esc(reachTitle)}" data-testid="policy-rule-reach"><button class="slls-p2f-link" data-pol-byrule="${esc(r.id)}" ${counting ? "disabled" : ""}>${esc(reachText)}</button>${overrides ? `<br><button class="slls-p2f-link" data-rule-overrides="${esc(r.id)}">${esc(num(overrides))} of your decisions override this rule</button>` : ""}</span>
            <span class="pol-acts"><button class="slls-p2f-link" data-pol-why="${esc(r.id)}" aria-expanded="${open}">Why</button>${r.layer === "mine" ? `<button class="slls-p2f-caret" data-pol-del="${esc(r.id)}" aria-label="Remove the rule ${esc(r.title)}" title="Remove">\u00d7</button>` : ""}</span>${why}</div>`;
    }
    function polBuilder() {
        const p = pol();
        const b = s.polNew || {};
        const types = ['<option value="">anything</option>'].concat((p.types || []).map((x) => `<option value="${esc(x)}" ${b.type === x ? "selected" : ""}>${esc(label(x))}</option>`)).join("");
        const facts = ['<option value="">(no other condition)</option>'].concat((p.facts || []).map(([k, ty, d]) => `<option value="${esc(k)}" ${b.fact === k ? "selected" : ""}>${esc(d)}</option>`)).join("");
        return `<div class="pol-builder" data-testid="policy-builder"><b>Add a rule:</b><span>When</span><select class="slls-p2f-input" data-pol-new="type" aria-label="What it is">${types}</select><span>and</span><select class="slls-p2f-input" data-pol-new="fact" aria-label="Fact">${facts}</select><input class="slls-p2f-input" data-pol-new="value" placeholder="value (true, 30, tmp*)" aria-label="Value" value="${esc(b.value || "")}"><span>\u2192</span><select class="slls-p2f-input" data-pol-new="outcome" aria-label="Outcome">${POL_OUT.map((o) => `<option value="${o}" ${(b.outcome || "ask") === o ? "selected" : ""}>${esc(POL_OUT_TEXT[o])}</option>`).join("")}</select><label class="slls-p2f-check" style="margin:0"><input type="checkbox" data-pol-new="accept" ${b.accept ? "checked" : ""}><span>and accept the recommendation</span></label><button class="slls-p2f-btn" data-pol-add>Add rule</button></div>`;
    }
    function polAddRule() {
        const b = s.polNew || {};
        const p = pol();
        const outcome = b.outcome || "ask";
        const when = {};
        if (b.type) when.type = b.type;
        let desc = "";
        if (b.fact) {
            const fact = (p.facts || []).find((f) => f[0] === b.fact) || [b.fact, "text", b.fact];
            const raw = String(b.value || "").trim();
            let v = raw;
            if (fact[1] === "bool") v = !/^(false|no|0)$/i.test(raw);
            else if (fact[1] === "number") v = { min: Number(raw) || 0 };
            else if (raw.includes("*")) v = { glob: raw };
            when[b.fact] = v;
            desc = ` where ${fact[2].toLowerCase()}${fact[1] === "bool" ? (v ? "" : " is false") : fact[1] === "number" ? ` is at least ${raw}` : ` is ${raw}`}`;
        }
        const then = b.accept && ["settle", "decide"].includes(outcome) ? { accept: "recommendation" } : {};
        const d = polDraft();
        const n = (d.user_rules || []).length + 1;
        const id = `my-rule-${n}-${Date.now() % 100000}`;
        d.user_rules = (d.user_rules || []).concat([{ id, title: `${POL_OUT_TEXT[outcome]}: ${b.type ? label(b.type) : "anything"}${desc}`, outcome, when, then, priority: 0, enabled: true }]);
        s.polNew = {};
        polSimulate();
    }
    const CONCEPT_TEXT = { defer: "Wait for Fabric", tag: "Map to tags", ignore: "Skip", label: "Sensitivity label", description: "Description" };
    const CONCEPT_HINT = { glossary_term: "Fabric has no business glossary yet", cde: "No critical data elements in Fabric yet", classification: "Fabric has no classifications yet", data_product: "Fabric has no data products yet", owners: "Names become visible to anyone who can see the item.", native_tag: "Purview tags", global_label: "Microsoft Purview sensitivity labels", description: "Descriptions on items" };
    const CONCEPT_NAME = { glossary_term: "Glossary terms", cde: "Critical data elements", classification: "Classifications", data_product: "Data products", owners: "Owners and experts", native_tag: "Purview tags", global_label: "Sensitivity labels", description: "Descriptions" };
    const familyName = (f) => label(f).replace(/\b\w/g, (c) => c.toUpperCase()).replace(/\bSql\b/g, "SQL").replace(/\bAdls\b/g, "ADLS").replace(/\bDb\b/g, "DB");
    const LANDING_TEXT = { default: "As supported", defer: "Later", guided: "Manual task" };
    function polSeg(attr, key, name, options, cur, texts) {
        return `<div class="p2f-seg pol-seg" role="radiogroup" aria-label="${esc(name)}">${options.map((x) => `<label class="${x === cur ? "on" : ""}"><input type="radio" name="${esc(attr)}-${esc(key)}" ${attr}="${esc(key)}" value="${esc(x)}" ${x === cur ? "checked" : ""}><span>${esc(texts[x] || label(x))}</span></label>`).join("")}</div>`;
    }
    function polConcepts() {
        const p = pol(), d = polDraft();
        const m = p.mappings || {};
        const dm = d.mappings || {};
        return Object.keys(p.concept_targets || {}).map((c) => {
            const cur = ((dm.concepts || {})[c] || (m.concepts || {})[c] || {}).to || "";
            const tn = (dm.tag_names || {})[c] != null ? dm.tag_names[c] : (m.tag_names || {})[c];
            const tagField = typeof tn === "string" && cur === "tag" ? `<label class="pol-tagname">Tag name <input class="slls-p2f-input pol-chip" data-pol-tagname="${esc(c)}" value="${esc(tn)}" aria-label="Tag name for ${esc(label(c))}" style="width:${Math.max(8, Math.min(28, tn.length + 2))}ch"></label>` : "<span></span>";
            const texts = c === "owners" ? { ...CONCEPT_TEXT, defer: "Keep for later (Wait for Fabric)", description: "Add to the description" } : CONCEPT_TEXT;
            return `<div class="pol-concept"><div><b>${esc(CONCEPT_NAME[c] || label(c))}</b><small>${esc(CONCEPT_HINT[c] || "")}</small></div>${polSeg("data-pol-concept", c, `${label(c)} becomes`, p.concept_targets[c] || [], cur, texts)}${tagField}</div>`;
        }).join("");
    }
    function polPeople() {
        const p = pol(), d = polDraft();
        const current = Object.assign({}, p.access_defaults || {}, (p.mappings || {}).access_roles || {}, (d.mappings || {}).access_roles || {});
        const roleText = { skip: "Skip", Admins: "Domain admin", Contributors: "Domain contributor" };
        const picker = (key, field, title, opts, value, texts) => `<label>${esc(title)} <select class="slls-p2f-input" data-pol-access="${esc(key)}" data-field="${esc(field)}" aria-label="${esc(title)} for ${esc((p.access_roles || {})[key] || key)}">${opts.map((x) => `<option value="${esc(x)}" ${x === value ? "selected" : ""}>${esc((texts || {})[x] || x)}</option>`).join("")}</select></label>`;
        const rows = Object.entries(p.access_roles || {}).map(([key, title]) => {
            const spec = current[key] || { domain: "skip", workspace: "skip", mode: "skip" };
            const controls = picker(key, "domain", "Domain", p.domain_access_roles || ["skip", "Admins", "Contributors"], spec.domain, roleText)
                + picker(key, "workspace", "Mapped workspaces", p.workspace_access_roles || ["skip", "Admin", "Member", "Contributor", "Viewer"], spec.workspace, { skip: "Skip" })
                + picker(key, "mode", "Decision", ["suggest", "ask", "skip"], spec.mode, { suggest: "Suggest", ask: "Ask me", skip: "Skip" });
            const parts = title.split(" · ");
            return `<div class="pol-access" data-testid="policy-access-row"><div class="pol-access-title"><b>${esc(parts.slice(1).join(" · ") || title)}</b><small>${esc(parts[0])}</small>${spec.workspace !== "skip" && spec.mode !== "skip" ? '<small>Workspace roles give access to the data, not just its metadata.</small>' : ""}</div><div class="pol-access-controls">${controls}</div></div>`;
        }).join("");
        const reads = (p.access_inventory || []).map((r) => {
            const read = ["extracted", "extracted_empty"].includes(r.status);
            return `<span class="slls-p2f-pill ${read ? "" : "warn"}" title="${esc(r.detail || "")}">${r.entity === "metadata_policies" ? "Data Map roles" : "Unified Catalog roles"} · ${read ? (r.status === "extracted_empty" ? "Read, none found" : "Read") : "Not fully read"}</span>`;
        }).join("");
        return `<section class="pol-group" data-testid="policy-people-access"><h3>People and access</h3><p class="slls-p2f-hint">Who should govern the Fabric domains and workspaces? Map each readable Purview role to domain permissions, workspace permissions, both, or Skip. Domain roles organize governance; they do not grant access to data.</p><div class="pol-access-info"><span class="slls-p2f-pill">Human approval required</span><span class="slls-p2f-pill">Existing access kept</span>${reads}</div><p class="slls-p2f-note warn">Workspace roles give access to the data, not just its metadata.</p><div class="pol-rules">${rows}</div><p class="slls-p2f-hint"><b>Suggest</b> offers the exact principals for approval and can be remembered as a rule. <b>Ask me</b> requires an explicit answer for each grant. <b>Skip</b> grants nothing. Access is never Automatic.</p><p class="slls-p2f-hint">Existing Entra groups such as gov-sales-admins and gov-sales-stewards are preferred. Open decisions and the Plan inspector show the exact principals, roles and readable membership. Undo removes only grants recorded by this tool. Asset Owner/Expert contacts never become access grants.</p><p class="slls-p2f-muted">Only direct, unconditional role assignments read from Purview policies are mapped. Inherited, conditional, tenant-wide or unreadable memberships stay preserved; refresh the inventory after changing Purview roles.</p></section>`;
    }
    // What the tool always does, whatever the rules say.
    const POL_SAFETY = [
        "Nothing is written to Fabric until you approve it in Run.",
        "An approval is voided when its source, destination or plan entry changes.",
        "The tool never creates Fabric connections or reuses source credentials.",
        "A denied write is never retried as someone else.",
    ];
    function polMappings() {
        const p = pol(), d = polDraft();
        const m = p.mappings || {};
        const dm = d.mappings || {};
        const conc = polConcepts();
        const fams = (p.families || []).map((f) => {
            const cur = (dm.landing || {})[f] || (m.landing || {})[f] || "default";
            return `<div class="pol-concept"><div><b>${esc(familyName(f))}</b></div>${polSeg("data-pol-landing", f, `${label(f)} lands`, p.landing_targets || [], cur, LANDING_TEXT)}<span></span></div>`;
        }).join("");
        const tb = p.tag_budget || {};
        const budget = `<div class="pol-budget" data-testid="policy-tag-budget"><span><b>${esc(num(tb.creates))}</b> new tag${tb.creates === 1 ? "" : "s"} planned <span class="slls-p2f-muted">(tenant limit ${esc(num(tb.tenant_limit || 10000))})</span></span><span><b>${esc(num(tb.over_items))}</b> item${tb.over_items === 1 ? "" : "s"} over ${esc(num(tb.per_item || 10))} tags <span class="slls-p2f-muted">(the rest wait, ranked)</span></span><span><b>${esc(num(tb.too_long))}</b> name${tb.too_long === 1 ? "" : "s"} over ${esc(num(tb.name_limit || 40))} characters <span class="slls-p2f-muted">(blocked, never cut short)</span></span>${(tb.longest || []).length ? `<span class="slls-p2f-muted">Longest: ${tb.longest.map(([n, l]) => `${esc(n)} (${esc(l)})`).join(", ")}</span>` : ""}</div>`;
        return `<div data-testid="policy-mappings"><section class="pol-group"><h4>Purview concepts</h4><p class="slls-p2f-hint">Concepts without a Fabric home wait in the migration record, become ordinary tags, or are skipped. Owners and experts can be added as names to an empty description. Tags have names of up to 40 characters and up to 10 per item.</p><div class="pol-rules">${conc}</div>${budget}</section>` +
            `<section class="pol-group"><h4>Sources land as</h4><p class="slls-p2f-hint">Narrows what each source supports: a source can wait or become a guided task, never mirrored where Fabric has no mirror for it.</p><div class="pol-rules">${fams || '<div class="pol-concept slls-p2f-muted">No sources to land yet.</div>'}</div></section></div>`;
    }
    function templateRow() {
        return wlData().template || (wlData().rows || []).find((r) => r.type === "template") ||
            (pol().structure ? { template: pol().structure, pending: true, preview: {} } : null);
    }
    function polStructure() {
        const tr = templateRow();
        return tr ? `<div data-testid="policy-structure">${wlTemplateCard(tr)}</div>` : card(I.workflow, "Structure", `<p class="slls-p2f-hint">The destination preview appears once your saved plan has loaded.</p>`);
    }
    function polProfiles() {
        const p = pol();
        const cur = (p.profile || {}).id;
        const pre = cur || s.polPick || "microsoft-default";
        return `<div class="pol-profiles" role="list" aria-label="Profiles">${(p.profiles || []).map((x) => {
            const o = x.outcomes || {};
            const on = x.id === pre;
            const mix = POL_OUT.filter((k) => o[k]).map((k) => `<span class="pol-mix" data-tone="${POL_TONE[k]}">${esc(num(o[k]))} ${esc(POL_RULE_VERB[k])}</span>`).join("");
            return `<div class="pol-profile ${on ? "on" : ""}" data-testid="policy-profile" role="listitem" aria-current="${on ? "true" : "false"}" aria-label="${esc(x.name)} ${esc(x.version)}"><div class="pol-pname"><b>${esc(x.name)}</b>${x.id === cur ? ' <span class="slls-p2f-pill ok">in use</span>' : ""}</div><div class="pol-pdesc" data-testid="policy-profile-summary">${esc(x.summary || x.description || "")}</div><div class="pol-pmix" data-testid="policy-profile-rules" title="How many of its rules have each outcome.">${mix ? `<span class="slls-p2f-muted">Rules:</span> ${mix}` : ""}</div><div class="pol-pfoot"><span class="slls-p2f-muted">${esc(x.version)} \u00b7 ${esc(x.publisher || "")}</span>${x.description && x.description !== x.summary ? `<details class="slls-p2f-inline pol-pmore"><summary>Details</summary><div class="slls-p2f-muted">${esc(x.description)}</div></details>` : ""}</div>${x.id === cur ? "" : `<button class="slls-p2f-btn ${on ? "primary" : ""}" data-pol-adopt="${esc(x.id)}" data-testid="policy-adopt" ${busyAttr()}>${x.id === "microsoft-default" && !cur ? "Use Microsoft default" : `Use ${esc(x.name)}`}</button>`}</div>`;
        }).join("")}</div>`;
    }
    // The sticky impact bar: one line until there are unsaved edits, then the change
    // in questions and outcomes, with Save and Discard.
    function polImpact() {
        const p = pol();
        const c = polCounts();
        const dirty = s.polDirty;
        const five = fiveShown(c);
        const stack = K.svg.stack(five.map((o) => ({ n: o.count, tone: o.tone, label: o.label })), { h: 8, label: "Changes by outcome" });
        let delta = "";
        if (dirty && p.sim && p.sim.counts) {
            const was = fiveShown(p.counts || {});
            const before = decLeft(p.counts || {});
            const after = p.sim.counts.decisions != null ? p.sim.counts.decisions : before;
            const qd = after - before;
            delta = `<span class="pol-delta" data-testid="policy-delta"><b>Open decisions ${esc(num(before))} \u2192 ${esc(num(after))}</b>${qd ? ` <i data-dir="${qd < 0 ? "good" : "bad"}">${qd > 0 ? "+" : "\u2212"}${esc(num(Math.abs(qd)))}</i>` : ""}${five.map((o, k) => { const d = o.count - was[k].count; return d ? `<span class="pol-dchip">${outcomeChip(o.key)} ${d > 0 ? "+" : "\u2212"}${esc(num(Math.abs(d)))}</span>` : ""; }).join("")}${p.sim.diff && p.sim.diff.decisions ? `<span class="slls-p2f-muted">${esc(num(p.sim.diff.decisions))} rule decision${p.sim.diff.decisions === 1 ? "" : "s"} change</span>` : ""}${p.sim.new_workspaces ? `<span class="slls-p2f-muted">would plan ${esc(num(p.sim.new_workspaces))} new workspace(s)</span>` : ""}${!qd && five.every((o, k) => o.count === was[k].count) ? `<span class="slls-p2f-muted">${p.sim.diff && p.sim.diff.decisions ? "Outcome totals stay the same" : "No change in outcomes"}</span>` : ""}</span>`;
        }
        const invalid = dirty && p.sim && p.sim.error && p.sim.seq === s.polSimSeq;
        const acts = `<div class="pol-impact-acts" data-testid="policy-actions">${dirty ? '<span class="pol-unsaved">Unsaved draft</span>' : ""}<button class="slls-p2f-btn" data-pol-discard ${dirty ? "" : "disabled"}>Discard</button><button class="slls-p2f-btn primary" data-pol-save data-testid="policy-save" ${dirty && !invalid && !s.polSimulating ? busyAttr() : "disabled"}>Save</button></div>`;
        const structure = dirty && (s.polDraft || {})._structure ? '<span class="slls-p2f-muted">Destination preview reflects your structure draft. Outcome estimates use the current plan; Save recomputes it.</span>' : "";
        const preview = dirty && p.sim && p.sim.seq === s.polSimSeq && !s.polSimulating && !p.sim.error ? `<button class="slls-p2f-link" data-plan-draft data-testid="policy-preview-changes">See the ${esc(num(p.sim.changes_total || 0))} changes this edit affects</button>` : "";
        return `<div class="pol-impact ${dirty ? "dirty" : ""}" data-testid="policy-impact"><div class="pol-impact-main">${polStrip()}<div class="pol-impact-bar">${stack}</div>${s.polSimulating ? '<span class="slls-p2f-muted pol-sim"><span class="slls-p2f-spin" aria-hidden="true"></span> Simulating\u2026</span>' : delta}${preview}${structure}</div>${acts}</div>`;
    }
    function policyHtml() {
        const p = pol();
        if (!p.profiles) { if (!s.polAsked) { s.polAsked = true; setTimeout(() => bgDispatch("policy_view"), 0); } return `<div data-testid="policy-view"><p class="slls-p2f-hint">Reading your saved policy\u2026</p>${K.skeleton(4)}</div>`; }
        const upd = p.update_diff ? banner("", I.info, `${p.update_diff.same_version ? `The updated rules of ${esc(p.update_diff.version)}` : `Version ${esc(p.update_diff.version)}`} would change ${esc(num(p.update_diff.diff.decisions))} decision(s) and ${esc(num(p.update_diff.diff.outcomes))} outcome(s) (${Object.entries(p.update_diff.diff.moves || {}).slice(0, 4).map(([k, v]) => `${esc(k)}: ${esc(num(v))}`).join(", ")}). Your edits and rules stay. <button class="slls-p2f-btn" data-pol-update-adopt ${busyAttr()}>Adopt the update</button>`) : "";
        const checks = (p.checks || []).map((c) => banner("warn", I.alert, `${esc(c.text)}${c.ref ? ` <a href="${esc(c.ref)}" target="_blank" rel="noopener noreferrer">Learn more</a>` : ""}`)).join("");
        const problem = (p.problem ? banner("bad", I.alert, esc(p.problem)) : "") + (p.retired ? `<div data-testid="policy-retired">${banner("", I.info, esc(p.retired))}</div>` : "");
        const tools = `<div class="pol-tools" data-testid="policy-tools"><button class="slls-p2f-btn" data-pol-export ${p.adopted ? busyAttr() : "disabled"}>${I.download}<span>Export</span></button><label class="slls-p2f-btn" data-testid="policy-import">Import\u2026<input type="file" accept=".yaml,.yml,.json" data-pol-import hidden></label>${p.adopted && p.profile ? `<button class="slls-p2f-btn" data-pol-reset ${busyAttr()}>Reset to profile</button>` : ""}${p.adopted ? `<button class="slls-p2f-btn gl-ghost" data-pol-clear ${busyAttr()}>Stop using rules</button>` : ""}</div>`;
        if (!p.adopted && !s.polDirty && (s.polTab || "rules") === "rules") {
            const first = p.first ? `<button class="slls-p2f-btn" data-pol-skip>Not now</button>` : "";
            return `<div data-testid="policy-view"><div class="pol-choose"><h3>Choose where to start</h3><p class="slls-p2f-muted">A profile is a set of rules that make the recurring decisions. You can edit every rule after choosing one. Nothing is approved or written until you approve it in Run.</p></div>${polProfiles()}<div class="pol-firstrow">${first}${tools}</div>${upd}${checks}${problem}${polImpact()}</div>`;
        }
        const pt = s.polTab || "rules";
        const prof = p.profile || {};
        const updateNotice = p.update ? `<div class="slls-p2f-note" data-testid="policy-update-notice">${esc(prof.name || p.label || "Your profile")} has been updated \u00b7 <button class="slls-p2f-link" data-pol-update-preview data-testid="policy-update">Review what changed</button> \u00b7 <button class="slls-p2f-link" data-pol-update-adopt ${busyAttr()}>Update</button></div>` : "";
        const head = `<div class="pol-current" data-testid="policy-current"><div><b>${esc(p.label || "My rules")}</b>${prof.version && !String(p.label || "").endsWith(prof.version) ? ` <span class="slls-p2f-muted">${esc(prof.version)}</span>` : ""}<span class="slls-p2f-muted"> · ${esc(num(p.edits))} edits · ${esc(num(p.mine))} of your rules · </span><button class="slls-p2f-link" data-plan-source="you" data-testid="policy-your-decisions">${esc(num(p.your_decisions || 0))} decisions made by you</button>${p.imported ? `<span class="slls-p2f-muted"> · imported from ${esc(p.imported.name)}</span>` : ""}</div><div class="pol-current-acts"><button class="slls-p2f-btn" data-pol-profiles aria-expanded="${!!s.polProfilesOpen}">${s.polProfilesOpen ? "Hide profiles" : "Change profile"}</button>${tools}</div></div>${updateNotice}${s.polProfilesOpen ? polProfiles() : ""}`;
        let body = "";
        if (pt === "mappings") body = polMappings();
        else if (pt === "structure") body = polStructure();
        else if (pt === "people") body = polPeople();
        else {
            const rules = polRules();
            body = polOutReasons(polCounts()) + (polReasons() ? `<div class="slls-p2f-card pol-left-card">${polReasons()}</div>` : "") + POL_STAGE.map(([stage, title]) => {
                const mine = rules.filter((r) => (r.layer === "mine" ? "mine" : (r.stage || "triage")) === stage);
                if (!mine.length) return "";
                return `<section class="pol-group" data-testid="policy-group-${stage}"><h4>${esc(title)} <span class="slls-p2f-muted">${esc(num(mine.length))}</span></h4><div class="pol-rules">${mine.map(polRuleRow).join("")}</div></section>`;
            }).join("") + polBuilder();
            body += `<section class="pol-group" data-testid="policy-group-safety"><h4>Safety <span class="slls-p2f-pill">Always on</span></h4><ul class="pol-safety">${POL_SAFETY.map((x) => `<li>${I.check}<span>${esc(x)}</span></li>`).join("")}</ul></section>`;
            const conflicts = (p.conflicts || []).slice(0, 10).map((c) => `<div class="slls-p2f-note warn">${esc(c.aspect)} of ${esc(c.subject)}: '${esc(c.kept)}' applies, '${esc(c.rule)}' conflicts with it</div>`).join("");
            if (conflicts) body += `<section class="pol-group" data-testid="policy-conflicts"><h4>${esc(num(p.conflict_count))} conflict(s)</h4>${conflicts}</section>`;
            const manual = (p.manual || []).map((m) => `<div class="pol-rule ${s.polManualHighlight === m.name ? "pol-highlight" : ""}" data-manual-rule="${esc(m.name)}"><span></span><div class="pol-sentence">${esc(m.name)} <span class="slls-p2f-muted">manual rule</span></div><span></span><span></span><span class="pol-acts"><button class="slls-p2f-btn" data-pol-auto="${esc(m.id)}">Make automatic</button></span></div>`).join("");
            if (manual) body += `<section class="pol-group"><h4>Manual rules</h4><div class="pol-rules">${manual}</div></section>`;
        }
        // The impact summary and Save lead the rules: a notebook cell grows to its
        // content, so nothing pins to the bottom of the screen there. At the top it is
        // seen first, and at full screen it stays pinned under the header.
        return `<div data-testid="policy-view">${head}${polImpact()}${upd}${checks}${problem}${body}</div>`;
    }
    function byRuleHtml() {
        const p = pol();
        if (!p.adopted) return card(I.workflow, "By rule", `<p class="slls-p2f-hint">No policy yet. <button class="slls-p2f-link" data-dtab-go="policy">Choose a policy</button></p>`);
        const rules = (p.rules || []).filter((r) => r.wins || r.exceptions);
        const br = p.byrule || {};
        const list = rules.map((r) => `<button class="slls-p2f-queue ${br.rule === r.id ? "active" : ""}" data-pol-byrule="${esc(r.id)}">${esc(r.title)}<span class="n">${esc(num(r.wins))}</span></button>`).join("");
        const rows = (br.rows || []).map((o) => {
            const n = o.policy || {};
            const why = n.title ? `${esc(POL_OUT_TEXT[n.outcome] || n.outcome)}: ${esc(n.title)}${polMatched(n) ? `<div class="slls-p2f-muted">because ${polMatched(n)}</div>` : ""}${n.waiting ? ` <span class="slls-p2f-muted">(not settled: ${esc(n.waiting)})</span>` : ""}` : (o.review || {}).reason ? esc(o.review.reason) : "";
            const act = n.exception ? `<button class="slls-p2f-btn" data-pol-reset-op="${esc(o.op_id)}" ${busyAttr()}>Reset to policy</button>` : `<button class="slls-p2f-btn" data-pol-exc="${esc(o.op_id)}" data-testid="byrule-exception" ${busyAttr()}>Make exception</button>`;
            return `<tr><td>${esc(o.title)}<div class="slls-p2f-muted">${esc(kindText(o.kind))}</div></td><td>${esc(label(o.status))}</td><td>${why}</td><td>${act}</td></tr>`;
        });
        const pagerHtml = br.total > 50 ? `<div class="slls-p2f-row"><button class="slls-p2f-btn" data-pol-byrule-page="${Math.max(0, (br.offset || 0) - 50)}" ${br.offset ? "" : "disabled"}>Previous</button><span class="slls-p2f-muted">${esc(num((br.offset || 0) + 1))}\u2013${esc(num(Math.min(br.total, (br.offset || 0) + 50)))} of ${esc(num(br.total))}</span><button class="slls-p2f-btn" data-pol-byrule-page="${(br.offset || 0) + 50}" ${(br.offset || 0) + 50 < br.total ? "" : "disabled"}>Next</button></div>` : "";
        const exc = ((p.exceptions || {}).rows || []).filter((x) => br.rule && x.rule === br.rule);
        const excHtml = exc.length ? `<div class="slls-p2f-note" data-testid="byrule-exceptions"><b>${esc(num(exc.length))} exception(s) to this rule</b>${exc.slice(0, 20).map((x) => `<div class="slls-p2f-row"><span>${esc(x.label)}</span><span class="slls-p2f-muted">${esc(label(x.aspect || "policy"))}</span><button class="slls-p2f-btn" data-pol-reset-op="${esc(x.op_id || x.subject)}" ${x.aspect ? `data-aspect="${esc(x.aspect)}"` : ""} data-testid="byrule-reset" ${busyAttr()}>Reset to policy</button></div>`).join("")}</div>` : "";
        const alsoHtml = br.rule && br.also ? `<div class="slls-p2f-muted" data-testid="byrule-also">It also matched ${esc(num(br.also))} change(s) that a higher-ranked rule decided.</div>` : "";
        return card(I.workflow, "By rule", `<p class="slls-p2f-hint">What each rule decided (the changes it won), with why. Make exception records your own decision instead; each exception then shows a Reset to policy button that hands it back.</p>${polStrip()}${alsoHtml}${excHtml}<div class="pol-byrule"><div class="pol-byrule-list">${list || '<div class="slls-p2f-muted">No rule applies yet.</div>'}</div><div class="pol-byrule-ops" data-testid="policy-byrule">${br.rule ? pagerHtml + table(["Operation", "Status", "Why", ""], rows, "No changes.") : '<div class="slls-p2f-muted">Choose a rule to see its operations.</div>'}</div></div>`);
    }
    // The person's exceptions to the policy, each handed back with Reset to policy.
    function polExceptionsCard() {
        const ex = pol().exceptions || {};
        if (!pol().adopted) return "";
        const rows = (ex.rows || []).map((x) => `<tr data-testid="exception-row"><td>${esc(x.label)}<div class="slls-p2f-muted">${esc(kindText(x.kind))}</div></td><td>${esc(x.title || x.rule || "")}</td><td>${esc(x.aspect ? label(x.aspect) : "the rule's outcome")}</td><td><button class="slls-p2f-btn" data-pol-reset-op="${esc(x.op_id || x.subject)}" ${x.aspect ? `data-aspect="${esc(x.aspect)}"` : ""} data-testid="exception-reset" ${busyAttr()}>Reset to policy</button></td></tr>`);
        return `<div data-testid="policy-exceptions">${card(I.workflow, `Exceptions to the policy (${num(ex.count || 0)})`, `<p class="slls-p2f-hint">Where your own decision replaces a rule's. Reset to policy hands it back to the rule.</p>` + table(["Operation", "Rule", "What you decided yourself", ""], rows, "No exceptions: every rule decides what it matches."))}</div>`;
    }
    // Under the Questions hero: why questions are left, folded, with the policy's suggestions.
    function questionsWhy() {
        const p = pol();
        if (!p.profiles) return "";
        if (p.problem) return banner("bad", I.alert, `Your saved policy needs attention: ${esc(p.problem)} <button class="slls-p2f-link" data-dtab-go="policy">Review Policy</button>`);
        if (!p.adopted) return `<div class="p2f-qwhy" data-testid="policy-left-bar">${I.info}<span>No policy yet, so every decision is yours.</span><button class="slls-p2f-link" data-dtab-go="policy">Choose a policy</button></div>`;
        const rs = (polCounts().reasons || []);
        if (!rs.length) return "";
        return `<details class="p2f-qwhy" data-testid="policy-left-bar"${s.qWhyOpen ? " open" : ""} data-qwhy><summary>${I.info}<span>Why ${esc(num(decLeft(p.counts || {})))} decision${decLeft(p.counts || {}) === 1 ? " is" : "s are"} still open</span><span class="slls-p2f-muted">${esc(rs.slice(0, 2).map((r) => r.text).join("; "))}${rs.length > 2 ? "; \u2026" : ""}</span></summary>${polReasons()}<button class="slls-p2f-link" data-dtab-go="byrule">Review by rule</button></details>`;
    }
    function polApproveHtml(running) {
        const p = pol();
        if (!p.adopted) return "";
        const n = (p.counts || {}).settled || 0;
        return `<button class="slls-p2f-btn" data-pol-approve-open data-testid="approve-policy" ${n && !running ? busyAttr() : "disabled"}>${I.check}<span>Approve settled by policy (${esc(num(n))})</span></button>`;
    }
    function polApproveDialog() {
        const a = pol().approve;
        if (!s.polApproveOpen || !a) return "";
        const rules = (a.by_rule || []).map((r) => `<li>${esc(r.title)}: ${esc(num(r.count))} (${Object.entries(r.kinds || {}).map(([k, v]) => `${esc(num(v))} ${esc(label(k))}`).join(", ")})${Object.keys(r.destinations || {}).length ? ` <span class="slls-p2f-muted">\u2192 ${Object.keys(r.destinations).map(esc).join(", ")}</span>` : ""}</li>`).join("");
        const confirm = a.confirm ? `<div class="slls-p2f-row"><label>Type <b>${esc(a.count)}</b> to approve this many: <input class="slls-p2f-input" data-pol-approve-confirm aria-label="Type the number of changes to confirm" style="width:8em"></label></div>` : "";
        return `<div class="slls-p2f-card" data-testid="policy-approve-dialog" role="dialog" aria-label="Approve settled by policy"><h3>Approve ${esc(num(a.count))} change(s) settled by policy</h3><p class="slls-p2f-hint">${esc(num(a.settled))} settled by rules${a.dependencies ? ` and ${esc(num(a.dependencies))} ready change(s) they depend on (added)` : ""}. <span data-testid="policy-low-on-own">${a.low_on_own ? `<b>${esc(num(a.low_on_own))}</b> would be Low on their own (the recommender alone); the rule you adopted decided them.` : "None would be Low on its own."}</span> Approval is yours, under your identity; nothing runs until you execute.</p><ul class="pol-digest">${rules}</ul><details class="p2f-tech" data-testid="policy-approve-check"><summary>Approval check: ${esc(num(a.count))} change${a.count === 1 ? "" : "s"}</summary><div class="slls-p2f-muted">Approving checks that exactly these changes are still the ones settled by policy. Fingerprint <span class="slls-p2f-mono">${esc(String(a.digest || "").slice(0, 16))}</span></div></details>${confirm}<div class="slls-p2f-toolbar"><button class="slls-p2f-btn primary" data-pol-approve data-digest="${esc(a.digest)}" data-count="${esc(a.count)}" data-testid="policy-approve" ${busyAttr()}>Approve ${esc(num(a.count))}</button><button class="slls-p2f-btn" data-pol-approve-cancel>Cancel</button></div></div>`;
    }
    function polMatched(n) {
        return (n.matched || []).map(([f, v]) => `${esc(label(f).toLowerCase())} ${v === true ? "is true" : v === false ? "is false" : v == null ? "is unknown" : `is ${esc(String(v))}`}`).join(", ");
    }
    function policyClick(event) {
        if (connsClick(event)) return true;
        const t = (sel) => event.target.closest(sel);
        let b;
        if ((b = t("[data-plan-nudge-dismiss]"))) { s.dismissedNudges = { ...(s.dismissedNudges || {}), [b.dataset.planNudgeDismiss]: true }; drawDecide(); return true; }
        if ((b = t("[data-rule-policy]"))) { s.planDraft = false; openRule(b.dataset.rulePolicy); return true; }
        if ((b = t("[data-manual-rule-policy]"))) {
            s.polTab = "rules"; s.polHighlight = null; s.polManualHighlight = b.dataset.manualRulePolicy;
            s.dtab = "policy"; openTab("decide");
            const row = [...root.querySelectorAll("[data-manual-rule]")].find(r => r.dataset.manualRule === s.polManualHighlight);
            if (row && row.scrollIntoView) row.scrollIntoView({ block: "center" });
            return true;
        }
        if ((b = t("[data-rule-overrides]"))) { openRulePlan(b.dataset.ruleOverrides, "you"); return true; }
        if ((b = t("[data-plan-source]"))) { s.planDraft = false; openPlanChanges({ by: b.dataset.planSource, rule: "", overrides: "", outcome: "", kind: "", source: "", dest: "", query: "" }); return true; }
        if (t("[data-plan-questions]")) { openPlanQuestions(); return true; }
        if (t("[data-plan-draft]")) { s.planDraft = true; s.dtab = "all"; s.allMode = "changes"; openTab("decide"); return true; }
        if (t("[data-plan-return-policy]")) { s.dtab = "policy"; openTab("decide"); return true; }
        if (t("[data-plan-clear-rule]")) { s.planRule = null; openPlanChanges({ rule: "", overrides: "" }); return true; }
        if ((b = t("[data-plan-draft-page]"))) { bgDispatch("policy_preview", { offset: Number(b.dataset.planDraftPage), sim_seq: s.polSimSeq }); return true; }
        if ((b = t("[data-insp-change]"))) { s.inspChange = b.dataset.inspChange; drawDecide(); return true; }
        if ((b = t("[data-pol-op-rule]"))) { s.dtab = "policy"; s.polTab = "rules"; s.polHighlight = null; dispatch("policy_rule_from", { op_id: b.dataset.polOpRule, label: b.dataset.label }); drawDecide(); return true; }
        if ((b = t("[data-pol-adopt]"))) { s.polPick = b.dataset.polAdopt; polDiscard(); dispatch("policy_adopt", { profile: b.dataset.polAdopt }); return true; }
        if (t("[data-pol-skip]")) { s.policySkip = true; s.dtab = "worklist"; drawDecide(); return true; }
        if ((b = t("[data-pol-tab]"))) { s.polTab = b.dataset.polTab; s.dtab = "policy"; drawDecide(); return true; }
        if ((b = t("[data-pol-why]"))) { s.polWhy = s.polWhy || {}; s.polWhy[b.dataset.polWhy] = !s.polWhy[b.dataset.polWhy]; drawDecide(); return true; }
        if (t("[data-pol-profiles]")) { s.polProfilesOpen = !s.polProfilesOpen; drawDecide(); return true; }
        if (t("[data-pol-save]")) { const draft = polDraft(); polDiscard(); dispatch("policy_save", { draft }); return true; }
        if (t("[data-pol-discard]")) { const structure = s.polDraft && s.polDraft._structure; polDiscard(); if (structure) dispatch("template_preview", { clear: true }); drawDecide(); drawRail(); return true; }
        if (t("[data-pol-export]")) { dispatch("policy_export", {}); return true; }
        if (t("[data-pol-reset]")) { polDiscard(); dispatch("policy_reset", {}); return true; }
        if (t("[data-pol-clear]")) { polDiscard(); dispatch("policy_clear", {}); return true; }
        if (t("[data-pol-update-preview]")) { dispatch("policy_update_preview", {}); return true; }
        if (t("[data-pol-update-adopt]")) { polDiscard(); dispatch("policy_update_adopt", {}); return true; }
        if (t("[data-pol-add]")) { polAddRule(); return true; }
        if ((b = t("[data-pol-del]"))) { const d = polDraft(); d.user_rules = (d.user_rules || []).filter((r) => r.id !== b.dataset.polDel); polSimulate(); return true; }
        if ((b = t("[data-pol-byrule]"))) { openRulePlan(b.dataset.polByrule); return true; }
        if ((b = t("[data-pol-byrule-page]"))) { dispatch("policy_byrule", { rule: (pol().byrule || {}).rule, offset: Number(b.dataset.polByrulePage) || 0 }); return true; }
        if ((b = t("[data-pol-exc]"))) { dispatch("policy_exception", b.dataset.aspect ? { op_id: b.dataset.polExc, aspect: b.dataset.aspect, value: null } : { op_id: b.dataset.polExc }); return true; }
        if ((b = t("[data-pol-reset-op]"))) { dispatch("policy_reset_op", { op_id: b.dataset.polResetOp, aspect: b.dataset.aspect || null }); return true; }
        if ((b = t("[data-pol-remember]"))) {
            const answer = JSON.parse(b.dataset.polAnswer || "null");
            const current = wlCurrent().row;
            if (answer && current) {
                s.polRememberAction = answer.kind === "destination"
                    ? { action: "dest_set", payload: { gid: answer.gid, value: answer.value } }
                    : { action: "bulk", payload: bulkPayload("set", allSel({ wl: true, group: current.group, sub: current.sub, count: current.ops, digest: current.digest }), { intent: answer.intent, aspect: answer.aspect, value: answer.value }) };
            }
            if (s.polDirty) {
                // Unsaved policy edits are never saved behind the person's back: the rule
                // joins the draft in Policy instead.
                s.dtab = "policy"; s.polTab = "rules";
                dispatch("policy_rule_from", { id: b.dataset.polRemember, label: b.dataset.label, answer });
                K.toast("The rule joins your unsaved policy edits; save them in Policy.");
                drawDecide();
                return true;
            }
            s.polRemember = b.dataset.polRemember;
            dispatch("policy_rule_from", { id: b.dataset.polRemember, label: b.dataset.label, answer });
            return true;
        }
        if ((b = t("[data-pol-rule-from]"))) { s.dtab = "policy"; s.polTab = "rules"; dispatch("policy_rule_from", { id: b.dataset.polRuleFrom, label: b.dataset.label }); drawDecide(); return true; }
        if ((b = t("[data-pol-open]"))) { s.polOpen = s.polOpen === b.dataset.polOpen ? null : b.dataset.polOpen; drawDecide(); return true; }
        const outList = t("[data-pol-out-list]");
        if (outList) {
            // Exactly the operations of the reason clicked: its bucket and its rule (or the
            // plan's own reason), as the strip counts them.
            s.dtab = "all"; s.allMode = "ops"; s.where = false; s.pick = {}; s.allSel = null;
            dispatch("view", { view: "groups", policy_hidden: false, out: outList.dataset.polOutList, out_rule: outList.dataset.rule || "", out_text: outList.dataset.text || "", out_label: outList.dataset.label || "" });
            drawDecide();
            return true;
        }
        if ((b = t("[data-pol-suggest]"))) { polApplySuggest(b.dataset.polSuggest, Number(b.dataset.polSuggestI || 0)); return true; }
        if ((b = t("[data-qwhy] > summary"))) { s.qWhyOpen = !b.parentElement.open; return false; }
        if ((b = t("[data-pol-reasons-more] > summary"))) { s.polReasonsOpen = !b.parentElement.open; return false; }
        if ((b = t("[data-pol-auto]"))) { dispatch("policy_make_automatic", { id: b.dataset.polAuto }); return true; }
        if (t("[data-pol-approve-open]")) { s.polApproveOpen = true; dispatch("policy_approve_preview", {}); drawExecute(); return true; }
        if (t("[data-pol-approve-cancel]")) { s.polApproveOpen = false; drawExecute(); return true; }
        if ((b = t("[data-pol-approve]"))) {
            const a = pol().approve || {};
            const typed = (root.querySelector("[data-pol-approve-confirm]") || {}).value;
            if (a.confirm && String(typed || "").trim() !== String(a.count)) { model.set("status", { message: `Type ${a.count} to confirm approving this many changes.`, kind: "error" }); drawStatus(); return true; }
            s.polApproveOpen = false;
            dispatch("policy_approve", { digest: b.dataset.digest, confirm: !!a.confirm });
            return true;
        }
        return false;
    }
    function policyChange(event) {
        if (connsChange(event)) return true;
        const el = event.target;
        const d = () => polDraft();
        if (el.matches("[data-pol-enabled]")) { const id = el.dataset.polEnabled; const mine = (d().user_rules || []).find((r) => r.id === id); if (mine) mine.enabled = el.checked; else d().edits[id] = Object.assign({}, d().edits[id], { enabled: el.checked }); polSimulate(); return true; }
        if (el.matches("[data-pol-outcome]")) { const id = el.dataset.polOutcome; const mine = (d().user_rules || []).find((r) => r.id === id); if (mine) mine.outcome = el.value; else d().edits[id] = Object.assign({}, d().edits[id], { outcome: el.value }); polSimulate(); return true; }
        if (el.matches("[data-pol-param]")) {
            const id = el.dataset.polParam, key = el.dataset.key;
            let v = el.value.trim();
            v = el.dataset.list ? v.split(",").map((x) => x.trim()).filter(Boolean) : (v !== "" && !isNaN(Number(v)) ? Number(v) : v);
            const mine = (d().user_rules || []).find((r) => r.id === id);
            if (mine) mine.params = Object.assign({}, mine.params, { [key]: v });
            else d().edits[id] = Object.assign({}, d().edits[id], { params: Object.assign({}, (d().edits[id] || {}).params, { [key]: v }) });
            polSimulate(); return true;
        }
        if (el.matches("[data-pol-new]")) { s.polNew = s.polNew || {}; s.polNew[el.dataset.polNew] = el.type === "checkbox" ? el.checked : el.value; return true; }
        if (el.matches("[data-pol-access]")) {
            const key = el.dataset.polAccess, field = el.dataset.field, m = d().mappings;
            const base = Object.assign({}, (pol().access_defaults || {})[key], ((pol().mappings || {}).access_roles || {})[key], (m.access_roles || {})[key]);
            m.access_roles = Object.assign({}, m.access_roles, { [key]: Object.assign(base, { [field]: el.value }) });
            polSimulate(); return true;
        }
        if (el.matches("[data-pol-concept]")) { const m = d().mappings; m.concepts = Object.assign({}, m.concepts, { [el.dataset.polConcept]: { to: el.value } }); polSimulate(); return true; }
        if (el.matches("[data-pol-tagname]")) { const m = d().mappings; m.tag_names = Object.assign({}, m.tag_names, { [el.dataset.polTagname]: el.value }); polSimulate(); return true; }
        if (el.matches("[data-pol-landing]")) { const m = d().mappings; m.landing = Object.assign({}, m.landing, { [el.dataset.polLanding]: el.value }); polSimulate(); return true; }
        if (el.matches("[data-pol-import]")) {
            const f = el.files && el.files[0];
            if (!f) return true;
            const reader = new FileReader();
            reader.onload = () => dispatch("policy_import", { text: String(reader.result || "") });
            reader.readAsText(f);
            return true;
        }
        return false;
    }
    // ---------------------------------------------------------------- Worklist: one decision at a time
    const DTABS = [["policy", "Rules"], ["worklist", "Open decisions"], ["all", "Explore"]];
    // A first visit with no profile adopted opens on Policy (AC-94.1).
    const dtab = () => s.dtab || (pol().first && !s.policySkip ? "policy" : "worklist");
    const wlData = () => {
        const w = decideView().worklist || { rows: [], stages: [], left: 0 };
        const pc = pol().counts || {};
        const needs = pc.left != null ? pc.left : ((model.get("home") || {}).queues || {}).needs || 0;
        if (!w.left && needs) return { ...w, pending_changes: needs, problem: w.problem || "Changes still need you. Their open decisions are not available yet; review them in Changes." };
        return w;
    };
    function wlCurrent() {
        const rows = qRows();
        if (!rows.length) return { rows, at: -1, row: null };
        let at = rows.findIndex((r) => r.id === s.wlId);
        if (at < 0) {
            at = Math.max(0, Math.min(rows.length - 1, s.wlIdx || 0));
            // A decision already settled (a deferral) is skipped when nothing is chosen.
            const open = rows.findIndex((r, i) => i >= at && !r.done);
            if (rows[at].done && open >= 0) at = open;
        }
        s.wlId = rows[at].id; s.wlIdx = at;
        return { rows, at, row: rows[at] };
    }
    function wlMove(delta) {
        const { rows, at } = wlCurrent();
        if (!rows.length) return;
        const next = Math.max(0, Math.min(rows.length - 1, at + delta));
        s.wlId = rows[next].id; s.wlIdx = next; s.wlExcl = false;
        drawDecide();
        const b = root.querySelector('[data-wl-pick][aria-current="true"]');
        if (b) { b.focus(); if (b.scrollIntoView) b.scrollIntoView({ block: "nearest" }); }
    }
    function subtabsHtml(dv) {
        const t = destView().totals || {};
        const counts = { worklist: (wlData().left || 0), where: (t.unassigned || 0) + (t.incomplete || 0), rules: (pol().exceptions || {}).count || 0, byrule: (pol().rules || []).filter((r) => r.wins).length };
        const step = DTAB_STEP[dtab()] || "plan";
        const mine = DTABS.filter(([k]) => DTAB_STEP[k] === step);
        const side = dtab() === "worklist" ? `<span class="spacer"></span><button class="slls-p2f-btn" data-side-toggle aria-expanded="${!!s.side}"><span>Details</span>${CHEV(!!s.side)}</button>` : "";
        if (mine.length < 2 && step !== "policy") return "";
        const btn = (k, text, extra, on) => `<button role="tab" ${extra} aria-selected="${on}" ${on ? "" : 'tabindex="-1"'}>${esc(text)}${counts[k] ? `<span class="n">${esc(num(counts[k]))}</span>` : ""}</button>`;
        // Policy's own sections (rules, concepts and landing, structure) sit in the same control.
        const polSections = step === "policy" && (pol().profiles || pol().problem || s.polDirty);
        const tabs = mine.map(([k, text]) => k === "policy" && polSections
            ? [["rules", "Rules"], ["structure", "Structure"], ["people", "People and access"], ["mappings", "Concepts"]].map(([pk, pt]) => btn(pk === "rules" ? "policy" : "", pt, `data-pol-tab="${pk}" data-testid="policy-section-${pk}"`, dtab() === "policy" && (s.polTab || "rules") === pk)).join("")
            : btn(k, text, `data-dtab="${k}" data-testid="plan-view-${k}"`, dtab() === k)).join("");
        return `<div class="p2f-seg" role="tablist" aria-label="${esc(step === "plan" ? "Plan views" : "Policy views")}" data-testid="decide-tabs">${tabs}</div>`;
    }
    const SHORT_TYPE = [[/azure data lake storage gen2/i, "ADLS Gen2"], [/azure blob storage/i, "Blob"], [/azure sql database/i, "Azure SQL"], [/azure files?/i, "Files"], [/azure cosmos db/i, "Cosmos DB"], [/amazon s3/i, "S3"]];
    function railLabel(label) {
        const i = (label || "").lastIndexOf(" \u00b7 ");
        if (i < 0) return esc(label);
        let type = label.slice(0, i);
        const acct = label.slice(i + 3);
        SHORT_TYPE.forEach(([re, t]) => { type = type.replace(re, t); });
        return `${esc(acct)} <span class="slls-p2f-muted">\u00b7 ${esc(type)}</span>`;
    }
    // ---------------------------------------------------------------- Asking someone else (FR-44)
    const ago = (iso) => {
        const t0 = Date.parse(iso || "");
        if (!t0) return "";
        const m = Math.max(0, Math.round((Date.now() - t0) / 60000));
        return m < 1 ? "just now" : m < 60 ? `${m} min ago` : m < 1440 ? `${Math.round(m / 60)} h ago` : new Date(t0).toLocaleDateString();
    };
    // A short local time: "Today 14:32", "Yesterday 09:10", "12 Dec 14:32".
    const when = (iso) => {
        const d = new Date(Date.parse(iso || ""));
        if (isNaN(d)) return iso ? String(iso) : "";
        const hm = d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
        const day = (x) => new Date(x.getFullYear(), x.getMonth(), x.getDate()).getTime();
        const diff = Math.round((day(new Date()) - day(d)) / 86400000);
        if (diff === 0) return `Today ${hm}`;
        if (diff === 1) return `Yesterday ${hm}`;
        return `${d.toLocaleDateString([], Object.assign({ day: "numeric", month: "short" }, d.getFullYear() === new Date().getFullYear() ? {} : { year: "numeric" }))} ${hm}`;
    };
    const timeTag = (iso) => iso ? `<time datetime="${esc(iso)}" title="${esc(iso)}">${esc(when(iso))}</time>` : "";
    const initials = (name) => (String(name || "").split(" (")[0].replace(/^([^\s@]+)@\S+$/, "$1").replace(/[@._-]/g, " ").split(/\s+/).filter(Boolean).slice(0, 2).map((w) => w[0]).join("") || "?").toUpperCase();
    const ava = (name, cls) => `<span class="gl-ava ${cls || ""}" aria-hidden="true">${esc(initials(name))}</span>`;
    const ASK_DONE = { confirmed: "confirmed", decided: "decided", withdrawn: "withdrew", ran: "ran", done: "marked done" };
    const ranCount = (a) => Object.entries(a.answer.outcomes || {}).reduce((n, [k, v]) => n + (k === "still open" ? 0 : v), 0);
    const answerText = (a) => a.answer.action === "ran" ? `${a.answer.by} ran ${num(ranCount(a))} change${ranCount(a) === 1 ? "" : "s"}${((a.label || "").match(/ in .+$/) || [""])[0]}: ${a.answer.value_label || "done"}`
        : `${a.answer.by} ${ASK_DONE[a.answer.action] || a.answer.action} \u201c${a.label || "a decision"}\u201d${a.answer.value_label ? ` \u2192 ${a.answer.value_label}` : ""}`;
    function destLabel(v) {
        const part = (x) => x ? (x.name || (x.new || {}).name || "") : "";
        return [part((v || {}).workspace), part((v || {}).lakehouse)].filter(Boolean).join(" \u203a ");
    }
    function setValueText(r, d, v) {
        if (d && d.aspect === "connection") { const c = (model.get("connections") || []).find((x) => x.id === v); return c ? (c.name || c.id) : v; }
        const o = d && (d.options || []).find(([x]) => String(x) === String(v));
        if (o) return o[1];
        const rec = wlConnRec(r, d);
        return rec && rec.value === v ? rec.text : String(v);
    }
    // What this person would apply on the card now: the choice a review is about.
    function wlChoiceNow(r) {
        if (r.type === "dest") {
            const rec = r.rec;
            if (!(rec && rec.workspace && (r.family !== "shortcut" || rec.lakehouse))) return null;
            const v = recToValue(rec);
            return { value: { kind: "dest", gid: r.gid, value: v }, label: destLabel(v) || r.label };
        }
        if (r.type === "defer") return { value: r.done ? { kind: "current" } : { kind: "defer", concept: r.kind }, label: `Keep ${String(r.label).toLowerCase()} for later` };
        const choices = wlChoices(r.decisions || []);
        const cur = choices.find((x) => x.key === s.wlAspect) || choices[0];
        const d = cur && !cur.dest ? cur.d : null;
        if (!d) return null;
        const rec = wlConnRec(r, d);
        const field = root.querySelector("[data-testid='wl-card'] [data-group-value]");
        const typed = field ? String(field.value || "").trim() : "";
        const v = typed || (d.aspect === "connection" ? ((s.connPick || {})[r.id] || (rec && rec.confidence !== "low" ? rec.value : null)) : (rec ? rec.value : null));
        return v ? { value: { kind: "set", intent: d.intent, aspect: d.aspect, value: v }, label: setValueText(r, d, v) } : null;
    }
    // A decision recorded on a card someone was asked about answers the request.
    function askTag(action, p) {
        if (p.ask_id || !["dest_set", "bulk", "concept_defer"].includes(action) || s.tab !== "decide" || dtab() !== "worklist") return p;
        const cur = wlCurrent().row;
        if (!cur || !cur.request) return p;
        const all = (p.selection || {}).all || {};
        let text = null;
        if (action === "dest_set" && (cur.type === "dest" || cur.type === "review") && p.gid === cur.gid && p.value) text = destLabel(p.value);
        else if (action === "bulk" && all.wl && all.group === cur.group && all.sub === cur.sub && ["set", "exclude", "acknowledge"].includes(p.op)) {
            const d = (cur.decisions || []).find((x) => x.aspect === p.aspect);
            text = p.op === "set" ? setValueText(cur, d, p.value) : p.op === "exclude" ? "Skipped" : "Acknowledged";
        } else if (action === "concept_defer" && cur.type === "defer" && p.kind === cur.kind && p.value) text = "Kept for later";
        else return p;
        return Object.assign({ ask_id: cur.request.id, ask_label: text }, p);
    }
    function askBandHtml(r) {
        const a = r.request;
        if (!a && r.answered) return `<div class="gl-askband done" data-testid="wl-answered-band">${ava(r.answered.answer.by)}<div class="tx"><b>${esc(answerText(r.answered))}</b> <span class="slls-p2f-muted">\u00b7 ${esc(ago(r.answered.answer.at))}. Refresh the plan to see it here.</span></div><button class="slls-p2f-btn" data-plan ${busyAttr()}>${I.refresh}<span>Refresh plan</span></button></div>`;
        if (!a) return "";
        const note = a.note ? `<blockquote class="gl-asknote">${esc(a.note)}</blockquote>` : "";
        if (a.mine) {
            const confirm = a.mode === "review" && a.value ? `<button class="slls-p2f-btn primary" data-wl-ask-confirm ${busyAttr()}>${G.check}<span>Confirm</span></button>` : "";
            return `<div class="gl-askband mine" data-testid="wl-asked">${ava(a.by)}<div class="tx"><div><b>${esc(a.by)} asked you to ${a.mode === "review" ? "review their choice" : "decide this"}</b> <span class="slls-p2f-muted">\u00b7 ${esc(ago(a.at))}</span></div>${a.mode === "review" && a.value_label ? `<div>Their choice: <b>${esc(a.value_label)}</b></div>` : ""}${note}</div>${confirm}</div>`;
        }
        const what = a.mode === "review" ? `to review ${a.value_label ? `\u201c${esc(a.value_label)}\u201d` : "a choice"}` : "to decide";
        return `<div class="gl-askband" data-testid="wl-waiting">${ava(a.to)}<div class="tx"><div><b>Waiting on ${esc(a.to)}</b> <span class="slls-p2f-muted">\u00b7 asked ${esc(ago(a.at))}${a.by_me ? "" : ` by ${esc(a.by)}`} ${what}</span></div>${note}</div>${a.by_me ? `<button class="slls-p2f-link" data-ask-withdraw="${esc(a.id)}" ${busyAttr()}>Withdraw</button>` : ""}</div>`;
    }
    const askBtn = (r) => r.type === "review" ? "" : `<button class="slls-p2f-btn gl-ghost" data-wl-ask aria-expanded="${s.askFor === r.id}" data-testid="wl-ask">${I.users}<span>Ask someone\u2026</span></button>`;
    // One form for every way of asking: a Worklist card, a destination already chosen
    // (Where it goes) or one operation (its details). Decided work can only be reviewed.
    function askFormBody(target) {
        const a = s.ask || {};
        const people = (model.get("tasks") || {}).people || [];
        const choice = target.choice;
        const mode = !target.decide || (a.mode === "review" && choice) ? "review" : "decide";
        const writes = (p) => target.writers == null ? "" : target.writers.includes(p.value) ? ` \u00b7 can write on ${target.ws}` : ` \u00b7 no write on ${target.ws}`;
        const pnote = (p) => (p.type === "Group" ? "group" : p.type && p.type !== "User" ? String(p.type).toLowerCase() : !p.can_update_state ? `${p.role || "no role"}: can read, cannot save` : p.role || "") + writes(p);
        const n = target.n || 0;
        const modes = target.run ? `<div class="slls-p2f-muted" data-testid="ask-run-mode">They ${target.left ? `decide what is still open (${esc(target.left)}), then ` : ""}approve and run ${esc(num(n))} change(s) under their own identity${target.ws ? `, in ${esc(target.ws)}` : ""}.${target.writers && target.writers.length ? ` Can write there: ${esc(target.writers.slice(0, 4).join(", "))}.` : ""}</div>` : target.decide ? `<div class="gl-seg" role="radiogroup" aria-label="What to ask"><button role="radio" aria-checked="${mode === "decide"}" class="${mode === "decide" ? "on" : ""}" data-ask-mode="decide">Decide it</button><button role="radio" aria-checked="${mode === "review"}" class="${mode === "review" ? "on" : ""}" data-ask-mode="review" ${choice ? "" : 'disabled title="Choose an answer on the card first"'}>Review my choice</button></div>`
            : `<div class="slls-p2f-muted">Already decided, so they are asked to review it.</div>`;
        return `<div class="gl-askform" data-testid="wl-ask-form" role="group" aria-label="Ask someone about this decision">
            <div class="gl-askform-h">${I.users}<b>${esc(target.title || "Ask someone about this decision")}</b></div>
            <label class="gl-field"><span>Who</span><input class="slls-p2f-input" data-ask-field="person" list="slls-p2f-ask-people" placeholder="A name or email from the migration workspace" aria-label="Who to ask" autocomplete="off" value="${esc(a.person || "")}"></label><datalist id="slls-p2f-ask-people">${people.map((p) => `<option value="${esc(p.value)}" label="${esc(pnote(p))}">`).join("")}</datalist>
            ${modes}
            ${mode === "review" && choice && !target.run ? `<div class="gl-askchoice" data-testid="wl-ask-choice">${target.decide ? "Your choice" : "Decided"}: <b>${esc(choice.label)}</b></div>` : ""}
            <label class="gl-field"><span>Note (optional)</span><textarea class="slls-p2f-input" data-ask-field="note" rows="2" placeholder="For example: please confirm the Supply Chain lakehouse with your team" aria-label="Note">${esc(a.note || "")}</textarea></label>
            <div class="slls-p2f-muted">${n ? `Its ${esc(num(n))} change(s) are assigned to them. ` : ""}Their answer is recorded under their name. Asking grants no access and is no approval.${(model.get("tasks") || {}).people_problem ? ` ${esc(model.get("tasks").people_problem)}` : ""}</div>
            <div class="slls-p2f-wl-actions"><button class="slls-p2f-btn primary" data-ask-send ${busyAttr()}>Send</button><button class="slls-p2f-btn" data-ask-cancel>Cancel</button></div></div>`;
    }
    const cardAskTarget = (r) => ({ row: r.id, n: r.type === "defer" ? 0 : (r.ops || r.count || 0), choice: wlChoiceNow(r), decide: !r.done, label: wlHeading(r) });
    function askFormHtml(r) {
        return s.askFor === r.id && !s.askTarget ? askFormBody(cardAskTarget(r)) : "";
    }
    function askModalHtml() {
        const tg = s.askTarget;
        if (!tg) return "";
        return `<div class="gl-scrim" data-ask-scrim><div class="gl-askmodal" role="dialog" aria-modal="true" aria-label="${esc(tg.title)}">${askFormBody(tg)}</div></div>`;
    }
    // Questions are open decisions only. What can wait (a concept Fabric cannot receive
    // yet, uncurated work) is Later, and guided work is Manual: both are listed apart.
    const qLater = (r) => r.type === "defer" || r.type === "curate";
    const qManual = (r) => !!r.guided && !qLater(r);
    const isQ = (r) => !qLater(r) && !qManual(r) && r.type !== "template";
    function qRows() {
        const rows = (wlData().rows || []).filter((r) => r.type !== "template");
        const impact = (a, b) => (b.ops || b.count || 0) - (a.ops || a.count || 0);
        const mine = rows.filter((r) => isQ(r) && r.mine);
        const open = rows.filter((r) => isQ(r) && !r.mine).sort(impact);
        return mine.concat(open, rows.filter(qLater), rows.filter(qManual));
    }
    const qOpen = (rows) => rows.filter((r) => isQ(r) && !r.done);
    const accountOf = (r) => { const l = String(r.label || ""); const i = l.lastIndexOf(" \u00b7 "); return i < 0 ? (r.title || l) : l.slice(i + 3); };
    const typeOf = (r) => { const l = String(r.label || ""); const i = l.lastIndexOf(" \u00b7 "); let t = i < 0 ? "" : l.slice(0, i); SHORT_TYPE.forEach(([re, x]) => { t = t.replace(re, x); }); return t; };
    const domainOf = (r) => String(r.label || r.title || "").replace(/^Domain /, "");
    // A plain question for every card, never the engine's reason.
    function qTitle(r) {
        const name = r.title || r.label || "";
        if (r.type === "dest") return `Where should ${r.label} land in Fabric?`;
        if (r.type === "conns") { const n = r.accounts_total || (r.accounts || []).length; return `Which connection should Fabric use for ${num(n)} source account${n === 1 ? "" : "s"}?`; }
        if (r.type === "defer") return `Keep ${String(r.label).toLowerCase()} for later?`;
        if (r.type === "curate") return `Leave ${num(r.count)} uncurated asset${r.count === 1 ? "" : "s"} in ${r.label} for later?`;
        if (r.type === "review") return r.request && r.request.mine ? `Review ${r.request.by}'s choice: ${String(name).replace(/^Where it lands: /, "")}` : `Review: ${name}`;
        if (r.guided) return `Set up ${name} manually`;
        const aspects = (r.decisions || []).map((d) => d.aspect);
        if (aspects.includes("connection")) return `Which connection should Fabric use for ${accountOf(r)}?`;
        if (r.kind === "assign_workspace_role") return `Who should get access to ${r.destination_label || domainOf(r)}?`;
        if (r.kind === "assign_domain_role") return r.access_mapping ? `Who should get access to the ${domainOf(r)} domain?` : `Who should administer the ${domainOf(r)} domain?`;
        if (r.kind === "set_domain_certifiers") return `Who should certify content in the ${domainOf(r)} domain?`;
        if (r.kind === "set_domain_contributors") return `Who can add content to the ${domainOf(r)} domain?`;
        if (aspects.includes("reuse")) return `Use the existing Fabric domain \u201c${domainOf(r)}\u201d?`;
        if (aspects.includes("scope")) return `Which tables of ${name} should Fabric mirror?`;
        if (aspects.includes("representation")) return `How should ${name} appear in Fabric?`;
        if (aspects.some((a) => WL_DEST_ASPECTS.includes(a))) return `Where should ${name} land in Fabric?`;
        return `What should happen to ${name}?`;
    }
    const qChanges = (r) => r.ops || r.count || 0;
    function wlRail(rows, at) {
        const w = wlData();
        const item = (r) => {
            const i = rows.indexOf(r);
            const conf = r.conf || r.tier || "";
            if (qLater(r)) return laterItem(r, i);
            const n = r.done ? "Answered" : `${num(qChanges(r))} change${qChanges(r) === 1 ? "" : "s"}`;
            const dot = isQ(r) && ["high", "medium", "low"].includes(conf) ? `<span class="p2f-qdot c-${esc(conf)}" aria-hidden="true"></span><span class="p2f-sr">${esc(TIER_TEXT[conf])}.</span>` : `<span class="p2f-qdot" aria-hidden="true"></span>`;
            return `<button class="slls-p2f-wl-row p2f-qrow ${r.done ? "done" : ""}" data-wl-pick="${esc(r.id)}" data-wl-type="${esc(r.type)}" data-i="${i}" aria-current="${i === at}" ${i === at ? "" : 'tabindex="-1"'} title="${esc(r.label)}"${r.title && r.type === "group" && !String(r.label).endsWith(r.title) ? ` data-object="${esc(r.title)}"` : ""}>${dot}<span class="t">${esc(qTitle(r))}${r.request && !r.request.mine ? `<span class="gl-ava sm" title="Waiting on ${esc(r.request.to)}" data-testid="wl-waiting-chip">${esc(r.request.initials)}</span>` : ""}</span><span class="n">${esc(n)}</span></button>`;
        };
        const laterItem = (r, i) => {
            const st = r.done ? "kept for later" : "can wait for later";
            const ck = LATER_CONCEPT[String(r.id).replace(/^defer\./, "")];
            const text = r.type === "defer" ? `${CONCEPT_NAME[ck] || r.label}: ${st}` : `${num(r.count)} uncurated asset${r.count === 1 ? "" : "s"} in ${r.label}: ${st}`;
            const hint = r.type === "defer" ? (CONCEPT_HINT[ck] || "") : "Nobody curates them in Purview";
            const change = r.type === "defer" && pol().adopted ? `<button type="button" class="slls-p2f-link p2f-qchange" data-q-later-change="${esc(ck || "")}" data-testid="wl-later-change">Change</button>` : "";
            return `<div class="p2f-qlater"><button class="slls-p2f-wl-row p2f-qrow ${r.done ? "done" : ""}" data-wl-pick="${esc(r.id)}" data-wl-type="${esc(r.type)}" data-i="${i}" aria-current="${i === at}" ${i === at ? "" : 'tabindex="-1"'} title="${esc(hint)}"><span class="p2f-qdot" aria-hidden="true"></span><span class="t">${esc(text)}</span><span class="n">${esc(hint)}</span></button>${change}</div>`;
        };
        const sec = (title, note, testid, list) => list.length ? `<div role="group" aria-label="${esc(title)}" data-testid="${testid}"><div class="p2f-qsec"><span>${esc(title)}</span>${note ? `<span class="note">${esc(note)}</span>` : ""}</div>${list.map(item).join("")}</div>` : "";
        const mine = rows.filter((r) => isQ(r) && r.mine), qs = rows.filter((r) => isQ(r) && !r.mine);
        const more = (w.rows_total || 0) > (w.rows || []).length ? `<div class="slls-p2f-muted p2f-qmore">The first ${esc(num((w.rows || []).length))} of ${esc(num(w.rows_total))} are listed; the rest are in Plan.</div>` : "";
        const mineAns = (s.myAnswers || []).length ? `<div data-testid="wl-you-answered"><div class="p2f-qsec"><span>You answered</span><span class="note">this session</span></div>${s.myAnswers.map((a) => `<div class="p2f-myans"><span class="t">${esc(a.text)}</span><span class="acts"><button type="button" class="slls-p2f-link" data-dest-choose="${esc(a.gid)}" data-label="${esc(a.label)}" data-family="${esc(a.family)}" data-testid="wl-change-answer">Change answer</button><button type="button" class="slls-p2f-link" data-my-undo="${esc(a.gid)}" data-testid="wl-undo-answer">Undo</button></span></div>`).join("")}</div>` : "";
        return `<nav class="slls-p2f-wl-rail p2f-qlist" id="p2f-qlist-${qlistId}" aria-label="Open decisions" data-testid="wl-rail">${mineAns}${sec("Asked of you", "", "wl-assigned-tier", mine)}${sec("Open decisions", "largest first", "wl-questions", qs)}${sec("Later", "not decisions", "wl-later-sec", rows.filter(qLater))}${sec("Manual", "done by hand", "wl-manual-sec", rows.filter(qManual))}${more}</nav>`;
    }
    const LATER_CONCEPT = { glossary_terms: "glossary_term", classifications: "classification", data_products: "data_product", critical_data_elements: "cde" };
    const CONN_TYPES = [[/data lake storage gen2/i, ["azuredatalakestorage"]], [/blob storage/i, ["azureblobs"]], [/azure sql|sql server/i, ["sql"]], [/postgres/i, ["postgresql"]], [/mysql/i, ["mysql"]], [/cosmos/i, ["cosmosdb"]], [/oracle/i, ["oracle"]], [/snowflake/i, ["snowflake"]], [/bigquery/i, ["googlebigquery"]], [/amazon s3/i, ["amazons3"]], [/dataverse/i, ["commondataservice", "dataverse"]], [/databricks/i, ["azuredatabricksworkspace"]]];
    // What the endpoint host is, per source type, so the reason names the right thing.
    const ENDPOINT_NOUN = [[/data lake storage|blob storage/i, "storage account", 0], [/azure sql|sql server|synapse/i, "SQL server", 1], [/postgres/i, "PostgreSQL server", 1], [/mysql/i, "MySQL server", 1],
        [/cosmos/i, "Cosmos DB account", 1], [/oracle/i, "Oracle server", 1], [/snowflake/i, "Snowflake account", 1], [/bigquery/i, "BigQuery project", 1], [/amazon s3/i, "S3 bucket", 0], [/dataverse/i, "Dataverse environment", 1], [/databricks/i, "Databricks workspace", 0]];
    const endpointPhrase = (typeLabel, count) => {
        const [, noun, db] = ENDPOINT_NOUN.find(([re]) => re.test(typeLabel)) || [null, "server", 0];
        const one = (count || 0) <= 1;
        return `the ${noun} of ${one ? "this" : "these"} ${db ? (one ? "database" : "databases") : (one ? "item" : "items")}`;
    };
    const wlConnMatch = (r) => {
        const conns = model.get("connections") || [];
        const i = String(r.label || "").lastIndexOf(" \u00b7 ");
        const typeLabel = i < 0 ? String(r.label || "") : r.label.slice(0, i);
        const acct = (i < 0 ? "" : r.label.slice(i + 3)).trim().toLowerCase();
        const types = (CONN_TYPES.find(([re]) => re.test(typeLabel)) || [])[1];
        let short = typeLabel;
        SHORT_TYPE.forEach(([re, t]) => { short = short.replace(re, t); });
        const hostRe = acct.length >= 4 ? new RegExp(`(^|[/\\s"@])${acct.replace(/[^a-z0-9]/g, "\\$&")}(\\.|[:;,/]|$)`) : null;
        const squash = (x) => String(x || "").toLowerCase().replace(/[^a-z0-9]/g, "");
        const rows = [];
        conns.forEach((c) => {
            const ctype = String(c.type || "").toLowerCase();
            const typeOk = !types || types.includes(ctype);
            const endpoint = !!hostRe && hostRe.test(String(c.path || "").toLowerCase());
            const named = acct.length >= 4 && squash(c.name).includes(squash(acct));
            if (!typeOk && !endpoint) return;
            const level = endpoint ? "high" : named ? "medium" : types ? "low" : "other";
            const chip = endpoint ? (named ? "endpoint + name" : "endpoint") : named ? "name" : types ? "type" : "";
            rows.push({ c, level, chip });
        });
        const rank = { high: 0, medium: 1, low: 2, other: 3 };
        rows.sort((a, b) => rank[a.level] - rank[b.level] || String(a.c.name || "").localeCompare(String(b.c.name || "")));
        const best = rows[0];
        let rec = null;
        if (best && best.level === "high") rec = { value: best.c.id, text: best.c.name || best.c.id, confidence: "high", reason: `Its endpoint is ${acct}, ${endpointPhrase(typeLabel, r.count)}.` };
        else if (best && best.level === "medium") rec = { value: best.c.id, text: best.c.name || best.c.id, confidence: "medium", reason: `Its name contains "${acct}", ${endpointPhrase(typeLabel, r.count)}.` };
        else if (best && best.level === "low" && rows.length === 1) rec = { value: best.c.id, text: best.c.name || best.c.id, confidence: "low", reason: `The only ${short} connection you can use; nothing ties it to ${acct}.` };
        return { rows, rec, short, total: conns.length };
    };
    // The notebook recommends some answers itself (an existing domain with the same name).
    const wlConnRec = (r, d) => (d && d.aspect === "connection" ? wlConnMatch(r).rec : d && r.rec_choice && r.rec_choice.aspect === d.aspect ? r.rec_choice : null);
    function wlConnList(r, m, pick) {
        if (!(model.get("connections") || []).length) {
            return `<div class="slls-p2f-wl-sub"><div class="slls-p2f-wl-h">Connections you can use</div><div class="slls-p2f-muted" data-testid="wl-conn-status">${s.connLoaded === "done" ? "No connections were listed for you." : "Loading your connections\u2026"}</div></div>`;
        }
        const shown = s.connSearch != null ? (model.get("connections") || []).filter((c) => `${c.name} ${c.path} ${c.type}`.toLowerCase().includes(String(s.connSearch).toLowerCase())).map((c) => ({ c, level: "other", chip: c.type || "" })) : m.rows;
        const cap = s.connAll === r.id ? 40 : 3;
        const items = shown.slice(0, cap).map(({ c, level, chip }) => `<button class="slls-p2f-conn" data-conn-pick="${esc(c.id)}" aria-pressed="${pick === c.id}" title="${esc(c.path || "")}"><span class="nm">${esc(c.name || c.id)}</span>${chip ? `<span class="slls-p2f-pill ${level === "high" ? "ok" : level === "medium" ? "info" : ""}">${esc(chip)}</span>` : ""}</button>`).join("");
        const more = shown.length > cap ? `<button class="slls-p2f-link" data-conn-all="${esc(r.id)}">Show ${esc(num(shown.length - cap))} more</button> ` : "";
        const search = s.connSearch != null ? `<input class="slls-p2f-input" data-conn-search placeholder="Search all connections" aria-label="Search all connections" value="${esc(s.connSearch)}" style="margin-top:6px">` : "";
        return `<div class="slls-p2f-wl-sub" data-testid="wl-conn-list"><div class="slls-p2f-wl-h">${s.connSearch != null ? "All your connections" : `Connections you can use (${esc(m.short)})`}</div>${search}${items || `<div class="slls-p2f-muted">No compatible connections. Search all connections or enter an ID.</div>`}<div style="margin-top:6px">${more}<button class="slls-p2f-link" data-conn-search-toggle>${s.connSearch != null ? "Back to compatible connections" : `Search all ${esc(num(m.total))} connections`}</button></div></div>`;
    }
    function whereBlock(r) {
        const parts = crumbParts(r.where);
        if (r.type === "defer" || r.type === "curate" || r.type === "template" || r.where_is === "none") return "";
        if (!parts.length) return `<div class="gl-where">${K.crumb([], r.type === "group" && r.lands ? `${r.lands.label}: place not chosen yet` : "Place not chosen yet")}</div>`;
        const head = r.where_is === "recommended" ? (r.rec && r.rec.confidence === "low" ? "Best guess" : "Recommended place") : "Lands in";
        return `<div class="gl-where"><div class="gl-where-k">${esc(head)}</div>${K.crumb(parts)}</div>`;
    }
    const wlMapping = (r) => K.mapping(mapSide(r.from), mapSide(r.to, whereBlock(r)), ARROW);
    function travelHtml(travel) {
        if (!(travel || []).length) return "";
        const grp = (outcome, icon) => {
            const list = travel.filter((x) => x[1] === outcome);
            return list.length ? `<span class="grp"><span class="lbl">${icon}${esc(OUT_TEXT[outcome])}:</span>${list.map(([c, o, n, top]) => curChip(c, o, n, top)).join("")}</span>` : "";
        };
        return `<div class="gl-travel" data-testid="wl-travel">${grp("go", G.check)}${grp("later", gi("later"))}${grp("kept", "")}</div>`;
    }
    function itemsHtml(r) {
        let data = r;
        if (!r.items) {
            const c = model.get("wl_card") || {};
            if (c.id === r.id && !c.missing) data = Object.assign({}, r, c);
            else if (!c.missing || c.id !== r.id) {
                if (s.wlCardAsked !== r.id) { s.wlCardAsked = r.id; setTimeout(() => bgDispatch("wl_card", { id: r.id }), 0); }
                return `<div class="gl-items">${K.skeleton(3)}</div>`;
            } else return "";
        }
        const items = data.items || [];
        if (!items.length) return "";
        const rows = items.map((it) => `<button class="gl-irow" data-detail="${esc(it.o)}" title="Open ${esc(it.n)}"><span class="x">${gi(it.i)}<span>${esc(it.n)}</span></span><span class="arr">${ARROW}</span><span class="x">${gi(it.j)}<span>${esc(it.d)}</span></span><span class="cur">${(it.c || []).map(([c, o]) => curIcon(c, o)).join("")}</span></button>`).join("");
        const total = data.items_total || items.length;
        const scope = r.type === "dest" ? { coll: r.label } : { queue: "needs", sub: r.sub, sub_label: r.label };
        const more = total > items.length && r.type === "curate" ? `<div class="gl-more">and ${esc(num(total - items.length))} more</div>` : total > items.length ? `<div class="gl-more">and ${esc(num(total - items.length))} more \u00b7 <button class="slls-p2f-link" ${r.type === "dest" ? `data-obj-coll="${esc(r.label)}"` : `data-wl-items="${esc(JSON.stringify(scope))}"`}>see them all in All items</button></div>` : "";
        return `<div class="gl-items" data-testid="wl-items">${rows}${more}</div>${travelHtml(data.travel)}`;
    }
    const whyHtml = (r, text) => text ? `<details class="gl-why" data-testid="wl-why"><summary>Why this is ${esc((TIER_TEXT[r.conf || r.tier] || "").replace(" confidence", "") || "the suggestion")}${r.conf && r.conf !== "guided" ? " confidence" : ""}</summary><p>${esc(text)}</p></details>` : "";
    function wlHeading(r) {
        if (r.type === "dest") return `Where it lands: ${r.title || r.label}`;
        if (r.type === "defer" || r.type === "curate" || r.type === "template" || r.type === "conns") return r.title;
        if (r.type === "review") return `Review: ${r.title}`;
        if (r.guided) return `Manual: ${r.title || r.label}`;
        if ((r.decisions || []).some((d) => d.aspect === "connection")) return `Connection for ${r.title || r.label}`;
        if (/domain/.test(r.kind || "")) return `${r.title || r.label} domain`;
        return `${kindText(r.kind)}: ${r.title || r.label}`;
    }
    function wlDestCard(r) {
        const rec = r.rec;
        const has = rec && rec.workspace;
        const big = r.count > 500;
        const complete = has && (r.family !== "shortcut" || rec.lakehouse);
        const apply = complete && rec.confidence !== "low";
        const reason = rec ? ((rec.workspace || rec.domain || {}).reason || "") : "";
        const hint = !has ? "Nothing in Fabric resembles this source yet: choose a place or plan a new one." : !complete ? "It still needs a lakehouse: choose one or plan a new one." : apply ? "" : "A Low suggestion is only a hint; nothing is applied from it.";
        const confirm = apply && big ? `<label class="slls-p2f-check"><input type="checkbox" data-wl-confirm ${s.wlConfirm === r.id ? "checked" : ""}><span>I understand this sets ${esc(num(r.count))} items at once</span></label>` : "";
        const btn = apply ? `<button class="slls-p2f-btn primary" data-wl-dest-use="${esc(r.gid)}" ${big && s.wlConfirm !== r.id ? "disabled" : busyAttr()}>${G.check}<span>Apply to ${esc(num(r.count))} items</span></button>` : "";
        const note = !apply ? `<div class="gl-note">${gi("sparkles")}<span>${esc(hint)}</span></div>` : "";
        return wlMapping(r) + itemsHtml(r) + note + confirm
            + `<div class="slls-p2f-wl-actions">${btn}<button class="slls-p2f-btn ${apply ? "" : "primary"}" data-dest-choose="${esc(r.gid)}" data-label="${esc(r.label)}" data-family="${esc(r.family)}" data-wl-keep>${has || r.entry ? "Change\u2026" : "Choose\u2026"}</button><button class="slls-p2f-btn gl-ghost" data-wl-later>Decide later</button>${askBtn(r)}</div>`
            + whyHtml(r, [reason, apply ? "" : hint, r.grouping].filter(Boolean).join(". "));
    }
    // A request about something already decided or applied.
    function wlReviewCard(r) {
        const a = r.request || {};
        const change = r.gid ? `<button class="slls-p2f-btn" data-dest-choose="${esc(r.gid)}" data-label="${esc(String(r.title).replace(/^Where it lands: /, ""))}" data-family="shortcut" data-wl-keep>Change it\u2026</button>`
            : r.op_id ? `<button class="slls-p2f-btn" data-detail="${esc(r.op_id)}">Open its details</button>` : "";
        return `<div class="gl-note" data-testid="wl-review">${G.check}<span>Already decided${a.value_label ? `: <b>${esc(a.value_label)}</b>` : ""}. ${a.mine ? "Confirm it, or change it; either answers the request." : "Nothing is decided again unless it is changed."}</span></div>
            <div class="slls-p2f-wl-actions">${change}<button class="slls-p2f-btn gl-ghost" data-wl-skip>Later</button></div>`;
    }
    // The target architecture (FR-86): editable rules with defaults, and the tree they produce.
    const TPL_RULE = { domain: "Fabric domain", subdomain: "subdomain", tag: "tag", folder: "folder", promote: "promoted domain", defer: "kept", left_out: "left out", none: "" };
    function wlTemplateCard(r) {
        const t = r.template || {};
        const draft = (s.polDraft || {})._structure || {};
        const fields = Object.fromEntries((t.fields || []).map((f) => [f.key, Object.assign({}, f, { value: f.key in draft ? draft[f.key] : f.value })]));
        const choiceText = { domain: "Fabric domains", subdomain: "Fabric subdomains", tag: "tags", folder: "folders", defer: "items kept for later" };
        const edit = (key) => {
            const f = fields[key];
            if (!f) return "";
            const v = f.value;
            const text = f.kind === "choice" ? choiceText[v] : f.kind === "bool" ? (v ? "a Fabric domain" : "the level-based destination") : Array.isArray(v) ? v.join(", ") || "none" : v;
            const attrs = `data-tpl="${esc(key)}" data-kind="${esc(f.kind)}" aria-label="${esc(f.label)}"`;
            const input = f.kind === "choice" ? `<select class="slls-p2f-input" ${attrs}>${f.choices.map((c) => option(c, choiceText[c], v)).join("")}</select>` :
                f.kind === "bool" ? `<select class="slls-p2f-input" ${attrs}>${option("true", "Promote to a Fabric domain", String(v))}${option("false", "Keep its level-based destination", String(v))}</select>` :
                `<input class="slls-p2f-input" ${attrs} value="${esc(Array.isArray(v) ? v.join(", ") : v)}">`;
            const hint = f.kind === "pattern" ? `Keep ${key === "lakehouse" ? "{source}" : key === "stage_workspace" ? "{domain} and {stage}" : "{domain}"} in the name; it is filled in for each destination.` : f.kind === "list" ? "Separate words with commas. Leave empty to match none." : "Changes are previewed. Save when you are ready.";
            return `<details class="pol-edit"><summary aria-label="Edit ${esc(f.label)}">${esc(text)}</summary><div class="pol-edit-pop"><label>${esc(f.label)}${input}</label><span class="slls-p2f-muted">${esc(hint)}</span><button class="slls-p2f-link" data-tpl-close>Done</button></div></details>`;
        };
        const p = r.preview || {};
        const a = p.applies || {};
        const reach = (key) => {
            if (r.pending) return "Counting\u2026";
            const n = (a.fields || {})[key];
            return n == null ? "No matching items" : `${num(n)} ${["level1", "level2", "level3", "promote_certified", "left_out_statuses"].includes(key) ? "domains" : "sources"}`;
        };
        const row = (key, sentence, outcome = "Suggest") => {
            const f = fields[key];
            if (!f) return "";
            const changed = JSON.stringify(f.value) !== JSON.stringify(f.default);
            const chip = outcomeChip(({ Suggest: "approved", Skip: "skipped", Later: "later" })[outcome], outcome);
            return `<div class="pol-structure-row" data-testid="structure-rule" data-structure-rule="${esc(key)}"><div class="pol-sentence">${sentence}</div>${chip}<div class="pol-structure-meta"><span class="${changed ? "gl-tpl-ed" : "gl-tpl-def"}">${changed ? "Edited" : "Profile default"}</span><span class="pol-reach">${esc(reach(key))}</span></div></div>`;
        };
        const hierarchy = row("level1", `Level 1 governance domains become ${edit("level1")}.`) +
            row("level2", `Level 2 governance domains become ${edit("level2")}.`) +
            row("level3", `Level 3 and deeper become ${edit("level3")}.`) +
            row("promote_certified", `A deeper sub-area with its own certifiers becomes ${edit("promote_certified")}.`) +
            row("left_out_statuses", `Leave out domains whose name or status matches ${edit("left_out_statuses")}.`, "Skip");
        const landing = row("stage_tokens", `Collections with the words ${edit("stage_tokens")} land in stage workspaces.`) +
            row("functional_workspace", `Data lands in ${edit("functional_workspace")}.`) +
            row("stage_workspace", `Stage data lands in ${edit("stage_workspace")}.`) +
            row("governance_workspace", `Governance content has its intended home in ${edit("governance_workspace")}.`, "Later") +
            row("lakehouse", `Shortcut sources use lakehouses named ${edit("lakehouse")}.`);
        const tree = (p.domains || []).map((d) => ({
            n: d.name, count: (d.workspaces || []).reduce((n, w) => n + (w.sources_total || 0), 0),
            marker: ["tag", "folder"].includes(d.rule) ? TPL_RULE[d.rule] : d.rule === "none" ? "" : d.planned ? "New" : "Existing",
            note: ["tag", "folder"].includes(d.rule) ? "A deeper governance area, not an additional Fabric domain." : "",
            ws: (d.governance ? [{ n: d.governance, count: 0, marker: "Later", note: "Intended home of governance content; nothing written.", items: [] }] : []).concat((d.workspaces || []).map((w) => ({
                n: w.name, count: w.sources_total || 0, marker: w.name === "(not chosen)" ? "Choose" : w.planned ? "New" : "Existing",
                note: (w.rules || []).length ? `Existing workspace kept; the rule gives ${w.rules.join(", ")}.` : "",
                items: (w.lakehouses || []).map((l) => ({ n: l.name, count: null, marker: l.planned ? "New" : "Existing", note: l.rule ? `Existing lakehouse kept; the rule gives ${l.rule}.` : "" })),
            }))),
        }));
        const pager = (p.domains_total || 0) > (p.page || 25) ? `<div class="gl-colpager"><button class="slls-p2f-btn" data-tpl-page="${(p.offset || 0) - (p.page || 25)}" ${(p.offset || 0) ? "" : "disabled"}>Previous</button><span class="slls-p2f-muted">${esc(num((p.offset || 0) + 1))}\u2013${esc(num(Math.min(p.domains_total, (p.offset || 0) + (p.page || 25))))} of ${esc(num(p.domains_total))} domains</span><button class="slls-p2f-btn" data-tpl-page="${(p.offset || 0) + (p.page || 25)}" ${(p.offset || 0) + (p.page || 25) < p.domains_total ? "" : "disabled"}>Next</button></div>` : "";
        const left = (p.left_out || []).length ? `<div class="gl-tpl-left" data-testid="tpl-left-out"><b>Left out (${esc(num(p.left_out_total))}):</b> ${(p.left_out || []).map((x) => `${esc(x.name)} <span class="slls-p2f-muted">(${esc(x.reason)})</span>`).join(" \u00b7 ")}</div>` : "";
        const heading = `<div class="pol-structure-head"><h4>How your estate takes shape</h4><button class="slls-p2f-link" data-tpl-reset data-testid="tpl-reset">Reset to profile defaults</button></div><p class="slls-p2f-hint">Read each rule as a sentence. Select an underlined value to change it. Nothing changes in Fabric until you approve a run.</p>`;
        const applies = `<p class="pol-structure-note" data-testid="tpl-applies">In this estate: ${esc(num(a.sources || 0))} source groups. Existing destinations and your own decisions are kept. Governance content waits for Fabric support; its workspace is not created.</p>`;
        const summary = `${r.draft ? '<span class="ui-chip" data-tone="approved" data-testid="tpl-draft">Unsaved preview</span> ' : ""}${esc(num(p.domains_total || 0))} areas \u00b7 ${esc(num(p.planned_creates || 0))} planned creates`;
        const destination = r.pending ? `<h4>Where it lands</h4><p class="pol-structure-note">Counting destinations from your saved plan\u2026 Your structure settings are ready to edit.</p>${K.skeleton(3)}` : `${planTreeHtml({ tree, params: {}, structure: true, summary }) || '<h4>Where it lands</h4><div class="slls-p2f-empty">No destinations yet.</div>'}${pager}${left}${applies}`;
        return heading + `<div class="pol-structure-layout"><div data-testid="tpl-form"><section class="pol-group"><h4>Domains &amp; subdomains</h4><div class="pol-rules pol-structure-rules">${hierarchy}</div></section><section class="pol-group"><h4>Workspaces &amp; lakehouses</h4><div class="pol-rules pol-structure-rules">${landing}</div></section></div><aside class="pol-structure-preview" data-testid="tpl-preview">${destination}</aside></div>`;
    }
    function templateValue() {
        const tr = templateRow() || {};
        const value = Object.fromEntries(((tr.template || {}).fields || []).map((f) => [f.key, f.value]));
        Object.assign(value, (s.polDraft || {})._structure || {});
        root.querySelectorAll("[data-tpl]").forEach((el) => {
            const key = el.dataset.tpl;
            if (el.dataset.kind === "bool") value[key] = el.value === "true";
            else if (el.dataset.kind === "list") value[key] = el.value.split(",").map((x) => x.trim()).filter(Boolean);
            else value[key] = el.value;
        });
        return value;
    }
    // Reset edits only this part of the shared policy draft.
    function templateReset() {
        const tr = templateRow() || {};
        polDraft()._structure = Object.fromEntries(((tr.template || {}).fields || []).map((f) => [f.key, f.default]));
        polSimulate();
    }
    // Scope by curation (FR-89): what nobody owns, curates or uses is deferred.
    function wlCurateCard(r) {
        const big = r.ops > 500;
        const signals = `<div class="gl-signals" data-testid="wl-curate-signals"><span class="k">Checked on each asset, none found:</span>${(r.signals || []).map(([k, text]) => `<span class="gl-sig">${G.close || ""}${esc(text)}</span>`).join("")}</div>`;
        const note = `<div class="gl-note" data-testid="wl-curate-note">${gi("sparkles")}<span><b>Recommended: keep ${esc(num(r.count))} uncurated asset${r.count === 1 ? "" : "s"}</b> so the effort goes to curated work first. Nothing is excluded: they stay under Hidden, come back when their source changes, and Undo brings them back.${r.unverified ? ` ${esc(num(r.unverified))} more could not be fully checked, so they are not included.` : ""}</span></div>`;
        const confirm = big && !r.done ? `<label class="slls-p2f-check"><input type="checkbox" data-wl-confirm ${s.wlConfirm === r.id ? "checked" : ""}><span>I understand this moves ${esc(num(r.ops))} changes to Later at once</span></label>` : "";
        const action = r.done
            ? `<div class="gl-doneband" data-testid="wl-curate-done">${gi("later")}<span>Moved to Later \u2014 ${esc(num(r.deferred))} change${r.deferred === 1 ? "" : "s"} not migrated now.</span><span class="sp"></span><button class="slls-p2f-link" data-wl-curate-undo="${esc(r.gid)}" data-testid="wl-curate-undo" ${busyAttr()}>Undo</button></div><div class="slls-p2f-wl-actions"><button class="slls-p2f-btn primary" data-wl-next>Next decision</button></div>`
            : `<div class="slls-p2f-wl-actions"><button class="slls-p2f-btn primary" data-wl-curate="${esc(r.gid)}" data-digest="${esc(r.digest)}" data-testid="wl-curate" ${big && s.wlConfirm !== r.id ? "disabled" : busyAttr()}>${gi("later")}<span>Defer ${esc(num(r.count))} asset${r.count === 1 ? "" : "s"}</span></button><button class="slls-p2f-btn gl-ghost" data-wl-skip>Decide later</button>${askBtn(r)}</div>`;
        return wlMapping(r) + signals + itemsHtml(r) + note + confirm + action + whyHtml(r, r.why);
    }
    function wlDeferCard(r) {
        const tile = (c) => `<div class="gl-concept"><b>${gi(r.from.i)}<span>${esc(c.name)}</span></b>${c.definition ? `<div class="def">${esc(c.definition)}</div>` : ""}<div class="cfg">${[c.status ? `Status: ${c.status}` : "", ...(c.owners || []), ...(c.extra || [])].filter(Boolean).map((x) => `<span>${esc(x)}</span>`).join("")}</div></div>`;
        // A glossary is a governance concept with its own terms: one section per glossary.
        const tiles = r.sections ? r.sections.map((sec) => `<div class="gl-glossary" data-testid="wl-glossary"><div class="gl-glossary-h">${gi("glossary")}<b>${esc(sec.name)}</b><span class="slls-p2f-muted">\u00b7 ${esc(num(sec.count))} term${sec.count === 1 ? "" : "s"}</span></div><div class="gl-concepts">${sec.concepts.map(tile).join("")}</div>${sec.count > sec.concepts.length ? `<div class="gl-more">and ${esc(num(sec.count - sec.concepts.length))} more in ${esc(sec.name)}</div>` : ""}</div>`).join("") + (r.sections_total > r.sections.length ? `<div class="gl-more">and ${esc(num(r.sections_total - r.sections.length))} more glossaries \u00b7 <button class="slls-p2f-link" data-obj-concepts="${esc(r.kind)}">see them all</button></div>` : "")
            : (r.concepts || []).map(tile).join("");
        const shown = r.sections ? r.concepts_total : (r.concepts || []).length;
        const more = r.concepts_total > shown ? `<div class="gl-more">and ${esc(num(r.concepts_total - shown))} more \u00b7 <button class="slls-p2f-link" data-obj-concepts="${esc(r.kind)}">see them all with their configuration</button></div>` : "";
        const lower = r.label.toLowerCase();
        const code = CUR_CODE[r.kind];
        const onAssets = r.assets ? `<button class="slls-p2f-btn" data-obj-curation="${esc(code)}">See them on assets</button>` : "";
        const note = `<div class="gl-note" data-testid="wl-defer-note">${gi("sparkles")}<span><b>Recommended: keep for later \u2014 ${esc(r.missing.replace(/^Fabric/, "Fabric"))}.</b> They are kept with their Purview IDs and configuration, ready to migrate later. Each asset shows its ${esc(lower)} in its details.${r.home ? ` <span data-testid="wl-defer-home">${esc(r.home)}</span>` : ""}</span></div>`;
        const action = r.done
            ? `<div class="gl-doneband" data-testid="wl-deferred-band">${gi("later")}<span>Later \u2014 kept for when Fabric can receive them. Nothing is written to Fabric.</span><span class="sp"></span><button class="slls-p2f-link" data-wl-defer-undo="${esc(r.kind)}" ${busyAttr()}>Undo</button></div><div class="slls-p2f-wl-actions"><button class="slls-p2f-btn primary" data-wl-next>Next decision</button>${onAssets}${askBtn(r)}</div>`
            : `<div class="slls-p2f-wl-actions"><button class="slls-p2f-btn primary" data-wl-defer="${esc(r.kind)}" data-testid="wl-defer" ${busyAttr()}>${gi("later")}<span>Keep ${esc(num(r.concepts_total))} ${esc(lower)}</span></button>${onAssets}<button class="slls-p2f-btn gl-ghost" data-wl-skip>Decide later</button>${askBtn(r)}</div>`;
        return wlMapping(r) + note + (r.sections ? `<div data-testid="wl-concepts">${tiles}</div>` : `<div class="gl-concepts" data-testid="wl-concepts">${tiles}</div>`) + more + action + whyHtml(r, r.why);
    }
    // Where operations land is chosen with the destination picker, never as typed IDs.
    const WL_DEST_ASPECTS = ["workspace", "lakehouse"];
    const wlPlain = (x) => String(x.label || x.aspect).replace(/^Fabric /, "").replace(/ ID$/, "").replace(/^./, (c) => c.toLowerCase());
    function wlChoices(ds) {
        const out = [];
        ds.forEach((x) => {
            if (WL_DEST_ASPECTS.includes(x.aspect)) {
                if (!out.some((o) => o.key === "__dest")) out.push({ key: "__dest", plain: "where it lands", d: x, dest: true });
            } else out.push({ key: x.aspect, plain: x.aspect === "value" && ds.some((y) => y.aspect === "reuse") ? "rename it (creates a new domain)" : wlPlain(x), d: x, dest: false });
        });
        return out;
    }
    function wlDestChoice(r) {
        const l = r.lands;
        if (!l) return `<div class="slls-p2f-wl-sub" data-testid="wl-dest-default"><div class="slls-p2f-wl-h">Where it lands</div><div class="slls-p2f-muted">Choose the destination from the items' details in All items.</div></div>`;
        const where = l.entry ? `Uses the ${esc(l.label)} destination: ${entryText(l.entry)}` : `The ${esc(l.label)} destination is not chosen yet.`;
        return `<div class="slls-p2f-wl-sub" data-testid="wl-dest-default"><div class="slls-p2f-wl-h">Where it lands</div><div class="slls-p2f-path">${where}</div><div class="slls-p2f-wl-actions" style="margin-top:8px"><button class="slls-p2f-btn primary" data-dest-choose="${esc(l.gid)}" data-label="${esc(l.label)}" data-family="${esc(l.family)}" data-wl-keep>${l.entry ? "Change\u2026" : "Browse\u2026"}</button><button class="slls-p2f-link" data-dtab-go="where">See all destinations</button></div></div>`;
    }
    function wlGroupCard(r) {
        const choices = wlChoices(r.decisions || []);
        const cur = choices.find((x) => x.key === s.wlAspect) || choices[0];
        const d = cur && !cur.dest ? cur.d : null;
        const isDest = !!cur && cur.dest;
        const rec = wlConnRec(r, d);
        const scope = { group: r.group, sub: r.sub, count: r.ops, digest: r.digest };
        const key = JSON.stringify({ group: r.group, sub: r.sub, count: r.ops, digest: r.digest });
        const others = choices.filter((x) => x !== cur);
        const also = others.length ? `<div class="slls-p2f-muted" data-testid="wl-also" style="margin-top:8px">${cur && cur.key === "reuse" ? "Or instead" : "Also needed for this source"}: ${others.map((x) => `<button class="slls-p2f-link" data-wl-aspect-go="${esc(x.key)}">${esc(x.plain)}</button>`).join(" \u00b7 ")}</div>` : "";
        const isConn = !!d && d.aspect === "connection";
        const cm = isConn ? wlConnMatch(r) : null;
        if (isConn && !(model.get("connections") || []).length && !s.connLoaded) {
            s.connLoaded = "loading";
            setTimeout(() => { bgDispatch("load_connections", { auto: true }); setTimeout(() => { s.connLoaded = "done"; if (!(model.get("connections") || []).length && dtab() === "worklist") drawDecide(); }, 2500); }, 0);
        }
        const pick = isConn ? ((s.connPick || {})[r.id] || (rec && rec.confidence !== "low" ? rec.value : null)) : null;
        let field = "";
        if (d) {
            field = d.options
                ? `<select class="slls-p2f-input" data-group-value aria-label="${esc(d.label)}"><option value="">Choose\u2026</option>${d.options.map(([v, t]) => `<option value="${esc(v)}">${esc(t)}</option>`).join("")}</select>`
                : `<input class="slls-p2f-input" data-group-value placeholder="${esc(d.label)}" aria-label="${esc(d.label)}" style="min-width:18em">`;
            if (isConn) field = `<details class="slls-p2f-inline"><summary>Enter a connection ID</summary><div style="margin-top:6px">${field}</div></details>`;
        }
        const recBox = rec ? `<div class="slls-p2f-rec" data-testid="wl-rec"><div style="flex:1"><div class="slls-p2f-muted">${isConn ? "Recommended connection" : "Recommended"}</div><div class="slls-p2f-path">${K.ico(gi("connection"), "fab", "sm")}<strong>${esc(rec.text)}</strong> ${confPill(rec.confidence)}</div><div class="why">${esc(rec.reason)}</div></div>${isConn ? `<button class="slls-p2f-btn ${pick === rec.value ? "" : "primary"}" data-conn-pick="${esc(rec.value)}" ${pick === rec.value ? "disabled" : ""}>${pick === rec.value ? "Selected" : "Use this"}</button>` : ""}</div>` : "";
        const big = r.ops > 500;
        const noun = r.kind === "create_shortcut" ? "shortcuts" : r.kind === "create_mirror" ? "mirrored databases" : "items";
        const confirm = big ? `<label class="slls-p2f-check"><input type="checkbox" data-wl-confirm ${s.wlConfirm === r.id ? "checked" : ""}><span>Applies to ${esc(num(r.count))} ${noun}</span></label>` : "";
        const applyRec = rec && d && !isConn ? `<button class="slls-p2f-btn primary" data-wl-apply data-intent="${esc(d.intent)}" data-aspect="${esc(d.aspect)}" data-rec="${esc(rec.value)}" data-scope="${esc(key)}" ${big && s.wlConfirm !== r.id ? "disabled" : busyAttr()}>Apply to ${esc(num(r.count))}</button>` : "";
        const apply = d ? `<button class="slls-p2f-btn ${rec && !isConn ? "" : "primary"}" data-wl-apply data-intent="${esc(d.intent)}" data-aspect="${esc(d.aspect)}" ${pick ? `data-rec="${esc(pick)}"` : ""} data-scope="${esc(key)}" ${big && s.wlConfirm !== r.id ? "disabled" : busyAttr()}>${rec && !isConn ? "Apply my choice" : `${G.check}<span>Apply to ${esc(num(r.count))} items</span>`}</button>` : "";
        const excl = s.wlExcl ? `<div class="slls-p2f-wl-actions"><input class="slls-p2f-input" data-wl-excl-reason placeholder="Why is this excluded?" aria-label="Reason to exclude" style="min-width:16em"><button class="slls-p2f-btn" data-wl-exclude="${esc(key)}" ${busyAttr()}>Skip ${esc(num(r.count))}</button></div>` : "";
        const ask = isDest ? "Where it lands" : isConn ? "Which connection reads it" : d && d.aspect === "reuse" ? "Reuse the Fabric domain, or keep it preserved" : d ? d.label : "";
        const ccHere = isConn ? ccOffer(`data-cc-open data-cc-label="${esc(r.label || "")}" data-cc-scope="${esc(JSON.stringify({ items: [scope] }))}"`, !(model.get("connections") || []).length) : "";
        const choose = (isDest ? wlDestChoice(r) : isConn ? wlConnList(r, cm, pick) + ccHere + (field ? `<div class="slls-p2f-wl-sub">${field}</div>` : "") : d ? `<div class="slls-p2f-wl-sub"><div class="slls-p2f-wl-h">${rec ? "Or choose yourself" : esc(d.label)}</div><div class="slls-p2f-row">${field}</div></div>` : "") + also;
        const place = r.lands && !isDest ? `<div class="gl-placeline">${K.ico(gi("lakehouse"), "", "sm")}<span>Lands where ${esc(r.lands.label)} lands.</span><button class="slls-p2f-link" data-dest-choose="${esc(r.lands.gid)}" data-label="${esc(r.lands.label)}" data-family="${esc(r.lands.family)}" data-wl-keep>Change\u2026</button></div>` : "";
        const body = cur ? `${ask ? `<div class="gl-needs"><span class="gl-needs-k">Needed:</span> ${esc(ask)}</div>` : ""}${recBox}${choose}`
            : r.guided ? `<div class="gl-note">${gi("guided")}<span>Manual tasks: set these up yourself, following the steps in each item, then mark them done here.</span></div>`
            : `<div class="gl-note">${gi("sparkles")}<span>Nothing can be decided here. Review the items.</span></div>`;
        return `<div data-group-form="${esc(key)}">${wlMapping(r)}${place}${cur ? "" : itemsHtml(r)}${body}
            <div class="slls-p2f-wl-actions">${applyRec}${apply}${confirm}${r.guided ? `<button class="slls-p2f-btn primary" data-wl-ack ${big && s.wlConfirm !== r.id ? "disabled" : busyAttr()}>Acknowledge ${esc(num(r.count))}</button>` : ""}<button class="slls-p2f-btn gl-ghost" data-wl-later>Decide later</button>${askBtn(r)}<button class="slls-p2f-btn gl-ghost" data-wl-excl-open aria-expanded="${!!s.wlExcl}">Skip\u2026</button></div>${excl}
            ${cur ? itemsHtml(r) : ""}${whyHtml(r, r.reason)}
            <details class="slls-p2f-inline"><summary>Make this a rule\u2026</summary><div class="slls-p2f-row" style="margin-top:6px"><input class="slls-p2f-input" data-rule-name placeholder="Rule name" aria-label="Rule name">${d ? `<button class="slls-p2f-btn" data-rule-preview="${esc(JSON.stringify(scope))}" data-intent="${esc(d.intent)}" data-aspect="${esc(d.aspect)}" ${busyAttr()}>Preview the rule</button>` : ""}</div><div class="slls-p2f-muted">A rule also covers matching changes that appear later; one with its own decision keeps it.</div></details></div>`;
    }
    // Every source account with no matching connection, as one question (FR-94): the
    // accounts with a connection picker each, then one answer for all of them.
    const CONNS_PAGE = 6;
    function wlConnsCard(r) {
        s.connsSel = s.connsSel || {};
        s.connsPick = s.connsPick || {};
        const conns = model.get("connections") || [];
        if (!conns.length && !s.connLoaded) {
            s.connLoaded = "loading";
            setTimeout(() => { bgDispatch("load_connections", { auto: true }); setTimeout(() => { s.connLoaded = "done"; if (!(model.get("connections") || []).length && dtab() === "worklist") drawDecide(); }, 2500); }, 0);
        }
        // Accounts with a suggested connection first, so every preselected answer is on
        // the first page (seen in Fabric: "1 of 84 chosen" with nothing visible).
        const suggested = (a) => { const m = wlConnMatch({ label: a.label, count: a.count }).rec; return !!(m && m.confidence !== "low"); };
        const accounts = (r.accounts || []).map((a, i) => [a, i, suggested(a)]).sort((x, y) => (y[2] - x[2]) || (x[1] - y[1])).map((x) => x[0]);
        const picked = accounts.filter((a) => s.connsSel[a.id]);
        const pickOf = connsPickOf;
        const opts = (a, cur) => {
            const m = wlConnMatch({ label: a.label, count: a.count });
            const list = (m.rows.length ? m.rows.map((x) => x.c) : conns).slice(0, 60);
            return `<option value="">Choose a connection\u2026</option>` + list.map((c) => `<option value="${esc(c.id)}" ${cur === c.id ? "selected" : ""}>${esc(c.name || c.id)}</option>`).join("");
        };
        const off = Math.max(0, Math.min(s.connsPage || 0, Math.max(0, accounts.length - 1)));
        const page = accounts.slice(off, off + CONNS_PAGE);
        const rows = page.map((a) => `<tr data-testid="conns-row"><td><input type="checkbox" data-conns-sel="${esc(a.id)}" ${s.connsSel[a.id] ? "checked" : ""} aria-label="Select ${esc(a.account || a.label)}"></td><td><span class="p2f-cacct">${esc(a.account || a.label)}</span><span class="slls-p2f-muted"> \u00b7 ${esc(typeOf(a) || a.source)}</span></td><td class="num">${esc(num(a.ops || a.count))}</td><td><div class="p2f-cpick"><select class="slls-p2f-input" data-conns-pick="${esc(a.id)}" aria-label="Connection for ${esc(a.account || a.label)}">${opts(a, pickOf(a))}</select><button type="button" class="slls-p2f-link" data-cc-open data-cc-source="${esc(a.source || "")}" data-cc-account="${esc(a.account || "")}" data-cc-label="${esc(a.account || a.label)}" data-cc-scope="${esc(JSON.stringify({ items: [{ group: a.group, sub: a.sub, count: a.ops, digest: a.digest }] }))}" data-testid="conns-create" aria-label="Create a connection for ${esc(a.account || a.label)}">Create\u2026</button></div></td></tr>`);
        const allOn = accounts.length && picked.length === accounts.length;
        const scope = picked.length ? picked : accounts;
        const chosen = scope.filter((a) => pickOf(a)).length;
        const bySuggestion = scope.filter((a) => pickOf(a) && (s.connsPick || {})[a.id] == null).length;
        const pager = accounts.length > CONNS_PAGE ? `<div class="p2f-cpager"><span class="slls-p2f-muted">Accounts ${esc(num(off + 1))}\u2013${esc(num(off + page.length))} of ${esc(num(r.accounts_total || accounts.length))}${picked.length ? ` \u00b7 ${esc(num(picked.length))} selected` : ""}</span><span class="sp"></span><button class="slls-p2f-btn" data-conns-page="${off - CONNS_PAGE}" ${off ? "" : "disabled"}>Previous</button><button class="slls-p2f-btn" data-conns-page="${off + CONNS_PAGE}" ${off + CONNS_PAGE < accounts.length ? "" : "disabled"}>Next</button></div>` : "";
        const status = !conns.length ? `<div class="slls-p2f-muted" data-testid="wl-conn-status">${s.connLoaded === "done" && !s.pending && !model.get("busy") ? "No Fabric connections were listed for you." : "Loading your Fabric connections\u2026"}</div>` : "";
        const sug = ((pol().counts || {}).reasons || []).find((x) => x.code === "connection") || {};
        const tasks = (sug.suggestions || []).find((x) => x.rule && x.rule.then && x.rule.then.task === "connection");
        const who = picked.length ? `the ${num(picked.length)} selected` : `all ${num(accounts.length)}`;
        const answers = [
            { label: `Use the connection chosen for each account`, sub: `${num(chosen)} of ${num(scope.length)} have one chosen${bySuggestion ? ` (${num(bySuggestion)} suggested, at the top of the table)` : ""}${chosen ? "" : ": choose in the table above"}`, attrs: `data-conns-apply`, testid: "conns-apply", ok: chosen > 0 },
            { label: `Use one connection for ${who}`, sub: s.connsOne ? `\u2192 ${(conns.find((c) => c.id === s.connsOne) || {}).name || s.connsOne}` : "Pick it below", attrs: `data-conns-one-apply`, testid: "conns-one", ok: !!s.connsOne },
            { label: `Keep ${who} for later`, sub: "Their changes move to Later; nothing is created", attrs: `data-conns-defer`, testid: "conns-defer", ok: true },
        ];
        if (tasks) answers.push({ act: true, label: "Draft a rule: manual tasks for all\u2026", sub: "Someone creates the connections manually; opens a draft rule in Policy", attrs: `data-pol-suggest="connection" data-pol-suggest-i="${esc((sug.suggestions || []).indexOf(tasks))}" data-testid="conns-tasks"` });
        s.qSel = s.qSel || {};
        const def = s.qSel[r.id] != null && answers[s.qSel[r.id]] && !answers[s.qSel[r.id]].act ? s.qSel[r.id] : chosen ? 0 : -1;
        const optHtml = `<div class="p2f-qopts" role="group" aria-label="Answers" data-testid="q-options">${answers.map((o, i) => o.act
            ? `<button class="p2f-qopt act" ${o.attrs} data-q-key="${i + 1}"><kbd>${i + 1}</kbd><span class="tx"><b>${esc(o.label)}</b><span class="s">${esc(o.sub)}</span></span></button>`
            : `<button class="p2f-qopt ${def === i ? "on" : ""}" aria-pressed="${def === i}" data-q-opt="${i}" data-q-key="${i + 1}" data-testid="${o.testid}"><kbd>${i + 1}</kbd><span class="tx"><b>${esc(o.label)}</b><span class="s">${esc(o.sub)}</span></span>${i === 0 && chosen ? '<span class="p2f-qrecpill">Recommended</span>' : ""}</button>`).join("")}</div>`;
        const one = def === 1 ? `<div class="slls-p2f-row p2f-cone"><select class="slls-p2f-input" data-conns-one aria-label="One connection for ${esc(who)}"><option value="">Choose one connection\u2026</option>${conns.slice(0, 200).map((c) => `<option value="${esc(c.id)}" ${s.connsOne === c.id ? "selected" : ""}>${esc(c.name || c.id)}</option>`).join("")}</select></div>` : "";
        const sel = def >= 0 ? answers[def] : null;
        const confirm = `<div class="p2f-qacts"><button class="slls-p2f-btn primary" data-q-confirm ${sel && sel.ok ? `${sel.attrs} ${busyAttr()}` : "disabled"}>${G.check}<span>Confirm answer</span></button><span class="sp"></span>${askBtn(r)}<button class="slls-p2f-btn" data-wl-skip title="Go to the next decision; nothing changes">Decide later</button></div>`;
        const lead = `<p class="p2f-qlead">No Fabric connection you can use names these accounts in its endpoint. One answer settles all of them. Pick one, or create one here: source credentials are never reused, and nothing is created until you choose Create.</p>`;
        const head = `<div class="p2f-ctools" data-testid="conns-tools"><label class="slls-p2f-check" style="margin:0"><input type="checkbox" data-conns-all ${allOn ? "checked" : ""}><span>Select all ${esc(num(accounts.length))}</span></label></div>`;
        return lead + status + head + `<div class="p2f-ctable">${table(["", "Account", "Changes", "Fabric connection"], rows, "")}</div>` + pager + ccOffer(`data-cc-open data-cc-label="${esc(`${num(accounts.length)} accounts`)}"`, !conns.length) + qRecBox(chosen ? { text: `Use the connection chosen for each account (${num(chosen)})`, confidence: r.conf, reason: r.why || "The best match is preselected where a connection's endpoint or name matches the account." } : null, chosen ? "" : "No connection matches these accounts. Choose one per account, use one for all, or keep them for later.") + optHtml + one + confirm;
    }
    function connsPickOf(a) {
        s.connsPick = s.connsPick || {};
        if (s.connsPick[a.id] != null) return s.connsPick[a.id];
        const rec = wlConnMatch({ label: a.label, count: a.count }).rec;
        return rec && rec.confidence !== "low" ? rec.value : "";
    }
    function connsClick(event) {
        const t = (sel) => event.target.closest(sel);
        const row = wlCurrent().row || {};
        if (row.type !== "conns") return false;
        const accounts = row.accounts || [];
        const sel = accounts.filter((a) => (s.connsSel || {})[a.id]);
        const scope = sel.length ? sel : accounts;
        const item = (a, value) => ({ group: a.group, sub: a.sub, count: a.ops, digest: a.digest, value });
        if (t("[data-conns-one-apply]")) {
            if (!s.connsOne) return true;
            scope.forEach((a) => { s.connsPick[a.id] = s.connsOne; });
            dispatch("wl_conns", { items: scope.map((a) => item(a, s.connsOne)) });
            return true;
        }
        const pg = t("[data-conns-page]");
        if (pg) { s.connsPage = Math.max(0, Number(pg.dataset.connsPage) || 0); drawDecide(); return true; }
        if (t("[data-conns-apply]")) {
            const items = scope.map((a) => item(a, connsPickOf(a))).filter((x) => x.value);
            if (items.length) dispatch("wl_conns", { items });
            return true;
        }
        if (t("[data-conns-defer]")) { dispatch("wl_conns", { op: "defer", items: scope.map((a) => item(a)) }); return true; }
        return false;
    }
    function connsChange(event) {
        const el = event.target;
        if (el.matches("[data-conns-sel]")) { s.connsSel = s.connsSel || {}; s.connsSel[el.dataset.connsSel] = el.checked; drawDecide(); return true; }
        if (el.matches("[data-conns-all]")) { s.connsSel = {}; if (el.checked) ((wlCurrent().row || {}).accounts || []).forEach((a) => { s.connsSel[a.id] = true; }); drawDecide(); return true; }
        if (el.matches("[data-conns-pick]")) { s.connsPick = s.connsPick || {}; s.connsPick[el.dataset.connsPick] = el.value; drawDecide(); return true; }
        if (el.matches("[data-conns-one]")) { s.connsOne = el.value; drawDecide(); return true; }
        return false;
    }
    function connsItems(sel, withValue) {
        const accounts = (wlCurrent().row || {}).accounts || [];
        return accounts.filter((a) => !sel.length || sel.includes(a.id)).map((a) => ({ group: a.group, sub: a.sub, count: a.ops, digest: a.digest, value: withValue ? withValue(a) : undefined })).filter((x) => !withValue || x.value);
    }
    // ---------------------------------------------------------------- Questions: focus mode
    const optText = (t) => String(t || "").replace(/\s*\([0-9a-f]{8}-[0-9a-f-]{27,}\)\s*$/i, "").replace(/^Keep preserved \(defer\)$/, "Keep it for later").replace(/^Reuse existing domain '(.+)'$/, "Use the existing Fabric domain \u201c$1\u201d");
    // The recommendation, with its confidence and a Why disclosure.
    function qRecBox(rec, why) {
        if (!rec) return why ? `<div class="gl-note p2f-qnote">${gi("sparkles")}<span>${esc(why)}</span></div>` : "";
        return `<div class="slls-p2f-rec p2f-qrec" data-testid="wl-rec"><div class="p2f-qrec-k">${gi("sparkles")}<span>${esc(rec.head || "Recommended")}</span>${confPill(rec.confidence)}</div><div class="p2f-qrec-v">${esc(optText(rec.text))}</div>${rec.reason ? `<details class="p2f-qwhy2"><summary>Why</summary><p>${esc(rec.reason)}</p></details>` : ""}</div>`;
    }
    // Numbered answers: an answer is selected, then confirmed; an action option
    // (browse, other) acts at once.
    function qOptsHtml(r, opts, sel) {
        if (!opts.length) return "";
        return `<div class="p2f-qopts" role="group" aria-label="Answers" data-testid="q-options">${opts.map((o, i) => o.act
            ? `<button class="p2f-qopt act" ${o.attrs} data-q-key="${i + 1}"><kbd>${i + 1}</kbd><span class="tx"><b>${esc(o.label)}</b>${o.sub ? `<span class="s">${esc(o.sub)}</span>` : ""}</span>${I.chevronRight || ""}</button>`
            : `<button class="p2f-qopt ${sel === i ? "on" : ""}" aria-pressed="${sel === i}" data-q-opt="${i}" data-q-key="${i + 1}"><kbd>${i + 1}</kbd><span class="tx"><b>${esc(o.label)}</b>${o.sub ? `<span class="s">${esc(o.sub)}</span>` : ""}</span>${o.rec ? '<span class="p2f-qrecpill">Recommended</span>' : o.guess ? '<span class="p2f-qrecpill guess">Best guess</span>' : ""}</button>`).join("")}</div>`;
    }
    function qSelected(r, opts, fallback) {
        s.qSel = s.qSel || {};
        const v = s.qSel[r.id];
        if (v != null && opts[v] && !opts[v].act) return v;
        return fallback;
    }
    // The answer row: Confirm carries the chosen answer's own action hooks.
    function qActs(r, sel, opts, kind) {
        const o = sel != null && sel >= 0 ? opts[sel] : null;
        const big = qChanges(r) > 500;
        const canRemember = pol().adopted && o && o.decision && (kind !== "dest" || o.rec) && !r.done && kind !== "conns";
        const remember = canRemember ? `<label class="slls-p2f-check p2f-qrem" data-testid="q-remember"><input type="checkbox" data-q-remember ${s.qRemember === r.id ? "checked" : ""}><span>Remember this as a rule</span><span class="slls-p2f-muted">\u00b7 settles similar decisions too</span></label>` : "";
        const confirmBig = big ? `<label class="slls-p2f-check"><input type="checkbox" data-wl-confirm ${s.wlConfirm === r.id ? "checked" : ""}><span>I understand this answers ${esc(num(qChanges(r)))} changes at once</span></label>` : "";
        const attrs = canRemember && s.qRemember === r.id ? `data-pol-remember="${esc(r.id)}" data-label="${esc(r.label || r.title || "")}" data-pol-answer="${esc(JSON.stringify(o.decision))}"` : o ? o.attrs : "disabled";
        const blocked = big && s.wlConfirm !== r.id;
        const confirm = `<button class="slls-p2f-btn primary" data-q-confirm ${blocked ? "disabled" : attrs} ${blocked || !o ? "" : busyAttr()}>${G.check}<span>Confirm answer</span></button>`;
        const later = kind === "group" ? `<button class="slls-p2f-link" data-wl-later title="Moves these changes to Later: not migrated now">Move to Later</button>` : "";
        const skip = kind === "group" ? `<button class="slls-p2f-link" data-wl-excl-open aria-expanded="${!!s.wlExcl}" title="Skipped: these changes are not migrated">Skip these\u2026</button>` : "";
        const excl = s.wlExcl && kind === "group" ? `<div class="slls-p2f-wl-actions p2f-qexcl"><input class="slls-p2f-input" data-wl-excl-reason placeholder="Why are these skipped?" aria-label="Reason to skip" style="min-width:16em"><button class="slls-p2f-btn" data-wl-exclude="${esc(JSON.stringify({ group: r.group, sub: r.sub, count: r.ops, digest: r.digest }))}" ${busyAttr()}>Skip ${esc(num(r.count))}</button></div>` : "";
        return `${remember}${confirmBig}<div class="p2f-qacts">${confirm}<span class="sp"></span>${later}${skip}${askBtn(r)}<button class="slls-p2f-btn" data-wl-skip title="Go to the next decision; nothing changes">Decide later</button></div>${excl}`;
    }
    function qDestBody(r) {
        const rec = r.rec;
        const has = rec && rec.workspace;
        const complete = has && (r.family !== "shortcut" || rec.lakehouse);
        const low = !!rec && rec.confidence === "low";
        const apply = complete && !low;
        // Why this place: the reasons of its own parts, never another candidate's.
        const reason = rec ? [...new Set([(rec.domain || {}).reason ? `Domain: ${rec.domain.reason}` : "", (rec.workspace || {}).reason ? `Workspace: ${rec.workspace.reason}` : "", (rec.lakehouse || {}).reason ? `Lakehouse: ${rec.lakehouse.reason}` : ""].filter(Boolean))].join("; ") : "";
        // The same place, in the same words, as the mapping card's "Recommended place".
        const guess = has ? (crumbParts(r.where).map((x) => (x && (x.n || x.name || x.label)) || (typeof x === "string" ? x : "")).filter(Boolean).join(" \u203a ") || [rec.domain && rec.domain.name, rec.workspace.name, rec.lakehouse && rec.lakehouse.name].filter(Boolean).join(" \u203a ")) : "";
        const conf = low ? "Low" : rec && rec.confidence === "medium" ? "Medium" : "High";
        const opts = [];
        if (complete) opts.push({ label: low ? `Use the best guess: ${guess} (${conf})` : guess, sub: reason, attrs: `data-wl-dest-use="${esc(r.gid)}"`, rec: !low, guess: low, decision: { kind: "destination", gid: r.gid, value: recToValue(rec) } });
        else if (has) opts.push({ act: true, label: `${low ? "Use the best guess" : "Use"}: ${guess} (${conf})`, sub: `${reason}${reason ? ". " : ""}Choose its lakehouse next`, attrs: `data-dest-choose="${esc(r.gid)}" data-label="${esc(r.label)}" data-family="${esc(r.family)}" data-pick-ws="${esc(rec.workspace.id)}" data-pick-ws-name="${esc(rec.workspace.name)}" data-pick-dom="${esc((rec.domain || {}).id || "")}" data-wl-keep` });
        // The next best workspaces, one click each (a shortcut still picks its lakehouse there).
        ((rec && rec.alternatives) || []).slice(0, 2).forEach((a) => {
            const where = `${a.domain && a.domain.name ? `${a.domain.name} \u203a ` : ""}${a.name}`;
            if (r.family === "shortcut") opts.push({ act: true, label: where, sub: `${a.reason}. Choose its lakehouse next`, attrs: `data-dest-choose="${esc(r.gid)}" data-label="${esc(r.label)}" data-family="${esc(r.family)}" data-pick-ws="${esc(a.id)}" data-pick-ws-name="${esc(a.name)}" data-pick-dom="${esc((a.domain || {}).id || "")}" data-wl-keep` });
            else opts.push({ label: where, sub: a.reason, attrs: `data-wl-dest-alt="${esc(r.gid)}" data-label="${esc(r.label)}" data-alt="${esc(JSON.stringify({ workspace: { id: a.id, name: a.name }, lakehouse: null, domain: a.domain || null }))}"`, decision: { kind: "destination", gid: r.gid, value: { workspace: { id: a.id, name: a.name }, lakehouse: null, domain: a.domain || null } } });
        });
        opts.push({ act: true, label: has || r.entry ? "Somewhere else\u2026" : "Choose a place\u2026", sub: "Browse workspaces and lakehouses, or plan a new one", attrs: `data-dest-choose="${esc(r.gid)}" data-label="${esc(r.label)}" data-family="${esc(r.family)}" data-wl-keep` });
        const hint = !has ? "Nothing in Fabric resembles this source yet: choose a place or plan a new one." : !complete ? "It still needs a lakehouse: choose one or plan a new one." : low ? "A Low best guess is never chosen for you: pick it, or another place, to answer." : "";
        const sel = qSelected(r, opts, apply ? 0 : -1);
        return wlMapping(r) + qRecBox(has ? { text: guess, confidence: rec.confidence, reason: [reason, r.grouping].filter(Boolean).join(" "), head: low ? "Best guess" : "Recommended" } : null, hint) + qOptsHtml(r, opts, sel) + qActs(r, sel, opts, "dest") + itemsHtml(r);
    }
    function qGroupBody(r) {
        const choices = wlChoices(r.decisions || []);
        const cur = choices.find((x) => x.key === s.wlAspect) || choices[0];
        if (!cur || cur.dest) return null;
        const d = cur.d;
        const isConn = d.aspect === "connection";
        if (isConn && !(model.get("connections") || []).length && !s.connLoaded) {
            s.connLoaded = "loading";
            setTimeout(() => { bgDispatch("load_connections", { auto: true }); setTimeout(() => { s.connLoaded = "done"; if (!(model.get("connections") || []).length && dtab() === "worklist") drawDecide(); }, 2500); }, 0);
        }
        const rec = wlConnRec(r, d);
        const key = JSON.stringify({ group: r.group, sub: r.sub, count: r.ops, digest: r.digest });
        const base = `data-wl-apply data-intent="${esc(d.intent)}" data-aspect="${esc(d.aspect)}" data-scope="${esc(key)}"`;
        let opts = [];
        let fallback = -1;
        const cm = isConn ? wlConnMatch(r) : null;
        if (isConn) {
            const all = model.get("connections") || [];
            const list = cm.rows.slice(0, 3).map((x) => x.c);
            const byId = (id) => all.find((c) => c.id === id) || { id, name: id };
            if (rec && !list.some((c) => c.id === rec.value)) list.unshift(byId(rec.value));
            const picked = (s.connPick || {})[r.id];
            if (picked && !list.some((c) => c.id === picked)) list.push(byId(picked));
            const why = (c) => { const m = cm.rows.find((x) => x.c.id === c.id); return m ? (m.level === "high" ? "Its endpoint names this account" : m.level === "medium" ? "Its name contains the account" : c.type || "") : c.type || ""; };
            opts = list.slice(0, 4).map((c) => ({ label: c.name || c.id, sub: why(c), attrs: `${base} data-rec="${esc(c.id)}"`, rec: !!rec && rec.value === c.id, decision: { kind: "group", intent: d.intent, aspect: d.aspect, value: c.id } }));
            const pi = picked ? opts.findIndex((o) => o.attrs.includes(`data-rec="${esc(picked)}"`)) : -1;
            fallback = pi >= 0 ? pi : rec && rec.confidence !== "low" ? opts.findIndex((o) => o.rec) : -1;
        } else if (d.options) {
            opts = d.options.map(([v, t]) => ({ label: optText(t), attrs: `${base} data-rec="${esc(v)}"`, rec: !!rec && String(rec.value) === String(v), decision: { kind: "group", intent: d.intent, aspect: d.aspect, value: v } }));
            opts.sort((a, b) => (b.rec ? 1 : 0) - (a.rec ? 1 : 0));
            fallback = rec ? 0 : -1;
        } else if (rec) {
            opts = [{ label: optText(rec.text), attrs: `${base} data-rec="${esc(rec.value)}"`, rec: true, decision: { kind: "group", intent: d.intent, aspect: d.aspect, value: rec.value } }];
            fallback = 0;
        }
        const field = d.options
            ? `<select class="slls-p2f-input" data-group-value aria-label="${esc(d.label)}"><option value="">Choose\u2026</option>${d.options.map(([v, t]) => `<option value="${esc(v)}">${esc(optText(t))}</option>`).join("")}</select>`
            : `<input class="slls-p2f-input" data-group-value placeholder="${esc(isConn ? "A Fabric connection ID" : d.label)}" aria-label="${esc(d.label)}" style="min-width:18em">`;
        const others = choices.filter((x) => x !== cur);
        const also = others.length ? `<div class="slls-p2f-muted" data-testid="wl-also">${cur.key === "reuse" ? "Or instead" : "Also needed for this source"}: ${others.map((x) => `<button class="slls-p2f-link" data-wl-aspect-go="${esc(x.key)}">${esc(x.plain)}</button>`).join(" \u00b7 ")}</div>` : "";
        const otherOpen = s.qOther === r.id;
        const other = `<details class="p2f-qother" data-q-other ${otherOpen ? "open" : ""}><summary>Other answer\u2026</summary><div class="p2f-qother-b">${isConn ? wlConnList(r, cm, (s.connPick || {})[r.id]) : ""}${d.options && opts.length === d.options.length ? "" : `<div class="slls-p2f-row">${field}<button class="slls-p2f-btn" ${base}>Use this answer</button></div>`}${also}</div></details>`;
        const sel = qSelected(r, opts, fallback);
        const place = r.lands ? `<div class="gl-placeline">${K.ico(gi("lakehouse"), "", "sm")}<span>Lands where ${esc(r.lands.label)} lands.</span><button class="slls-p2f-link" data-dest-choose="${esc(r.lands.gid)}" data-label="${esc(r.lands.label)}" data-family="${esc(r.lands.family)}" data-wl-keep>Change\u2026</button></div>` : "";
        const ccHere = isConn ? ccOffer(`data-cc-open data-cc-label="${esc(r.label || "")}" data-cc-scope="${esc(JSON.stringify({ items: [{ group: r.group, sub: r.sub, count: r.ops, digest: r.digest }] }))}"`, !(model.get("connections") || []).length) : "";
        return `<div data-group-form="${esc(key)}">${wlMapping(r)}${place}${qRecBox(rec, rec ? "" : "No recommendation: choose an answer.")}${qOptsHtml(r, opts, sel)}${ccHere}${other}${qActs(r, sel, opts, "group")}${itemsHtml(r)}</div>`;
    }
    function qKeysHtml(n) {
        return `<div class="p2f-qkeys" aria-hidden="true">${n ? `<span><kbd>1</kbd>${n > 1 ? `\u2013<kbd>${n}</kbd>` : ""} choose</span><span><kbd>Enter</kbd> confirm</span>` : ""}<span><kbd>J</kbd> <kbd>K</kbd> next, previous</span><span><kbd>S</kbd> decide later</span><span><kbd>A</kbd> ask someone</span></div>`;
    }
    function qListModeHtml(rows) {
        const qs = rows.filter((r) => isQ(r));
        const recOf = (r) => r.type === "dest" ? (r.rec && r.rec.workspace ? destLabel(recToValue(r.rec)) : "") : r.rec_choice ? optText(r.rec_choice.text) : "";
        const body = qs.map((r) => `<tr><td><span class="p2f-qdot c-${esc(r.conf || r.tier || "")}" aria-hidden="true"></span> ${esc(qTitle(r))}</td><td class="num">${esc(num(qChanges(r)))}</td><td>${esc(recOf(r)) || '<span class="slls-p2f-muted">\u2014</span>'}</td><td><button class="slls-p2f-btn" data-wl-pick="${esc(r.id)}" data-i="${rows.indexOf(r)}" data-q-mode="focus">Answer</button></td></tr>`);
        return `<div class="slls-p2f-card" data-testid="q-list">${table(["Decision", "Changes", "Recommended", ""], body, "")}</div>`;
    }
    function worklistHtml(dv) {
        const { rows, at, row } = wlCurrent();
        const w = wlData();
        if (w.problem) {
            return `<div class="slls-p2f-card" data-testid="questions-degraded" role="alert"><h3>Open decisions need attention</h3><p>${esc(w.problem)}</p><button class="slls-p2f-btn" data-dtab-go="all">Review changes</button><button class="slls-p2f-btn" data-plan ${busyAttr()}>Try again</button></div>`;
        }
        if (!row) {
            return `<div class="slls-p2f-card" data-testid="wl-empty">${K.empty("check", "All changes are decided", `${num(stats().ready || 0)} ready`)}<button class="slls-p2f-btn primary" data-step="run">${esc(num(stats().ready || 0))} ready → Run</button> <button class="slls-p2f-link" data-dtab-go="all" data-testid="wl-explore">Explore the full plan \u2192</button></div>`;
        }
        if (s.qMode === "list") return `<div class="p2f-plan ${detailHtml() ? "with-detail" : ""}"><div>${qListModeHtml(rows)}</div>${detailHtml()}</div>`;
        const qs = qOpen(rows);
        const qi = qs.indexOf(row);
        const kind = qLater(row) ? "later" : qManual(row) ? "manual" : "q";
        const confirm = s.confirm ? banner("", I.alert, `${esc(s.confirm.text)} <button class="slls-p2f-btn primary" data-confirm ${busyAttr()}>Confirm</button> <button class="slls-p2f-btn" data-confirm-cancel>Cancel</button>`) : "";
        const where = kind === "later" ? `${outcomeChip("later")}<span>Not a decision now: it can wait</span>` : kind === "manual" ? `${outcomeChip("manual")}<span>Not a decision: a manual task, listed in Run</span>` : `<span class="p2f-qcount">${row.done ? "Answered" : `Decision ${esc(num(qi + 1))} of ${esc(num(qs.length))}`}</span>`;
        const top = `<div class="slls-p2f-wl-eyebrow p2f-qtop">${where}<span class="slls-p2f-muted">\u00b7 Affects ${esc(num(qChanges(row)))} change${qChanges(row) === 1 ? "" : "s"}${s.wlSkip && s.wlSkip[row.id] ? " \u00b7 postponed" : ""}</span>${row.done ? '<span class="gl-pill o-later">Later</span>' : ""}</div>`;
        const custom = row.type === "dest" ? qDestBody(row) : row.type === "group" && !row.guided ? qGroupBody(row) : null;
        const body = custom != null ? custom : row.type === "conns" ? wlConnsCard(row) : row.type === "dest" ? wlDestCard(row) : row.type === "defer" ? wlDeferCard(row) : row.type === "curate" ? wlCurateCard(row) : row.type === "review" ? wlReviewCard(row) : wlGroupCard(row);
        const nOpts = (body.match(/data-q-key=/g) || []).length;
        const side = detailHtml() || (s.side ? `<aside class="slls-p2f-detail slls-p2f-detail-empty" aria-label="Change details">${K.empty("inbox", "Details", "Open an item to see its details, its curation, comments and agent suggestions here.")}</aside>` : "");
        // Below 1100 px the list folds into this switcher, so the question comes first.
        const switcher = `<button type="button" class="p2f-qswitch" data-q-switch data-testid="q-switch" aria-expanded="${!!s.qListOpen}" aria-controls="p2f-qlist-${qlistId}"><span><b>${kind === "q" && !row.done ? `Decision ${esc(num(qi + 1))} of ${esc(num(qs.length))}` : esc(num(qs.length)) + " open decisions"}</b><span class="slls-p2f-muted"> \u00b7 ${s.qListOpen ? "hide the list" : "all open decisions"}</span></span><span class="p2f-qcaret" aria-hidden="true"></span></button>`;
        return `<div class="slls-p2f-wl gl-wl p2f-qwrap ${side ? "with-side" : ""} ${s.qListOpen ? "qopen" : ""}">${switcher}${wlRail(rows, at)}<div class="slls-p2f-card slls-p2f-wl-card gl-card p2f-qcard" data-testid="wl-card">${confirm}${top}<h2 class="p2f-qtitle">${esc(qTitle(row))}</h2>${askBandHtml(row)}${body}${askFormHtml(row)}${qKeysHtml(nOpts)}</div>${side}</div>${pickerHtml()}`;
    }
    // ---------------------------------------------------------------- Objects and concepts (All items, Explore)
    const objView = () => model.get("objects") || {};
    // Plan lists changes by default (as a list or grouped for bulk decisions); Purview
    // objects and governance concepts are the other kinds.
    const planMode = () => s.allMode || "changes";
    const decisionSource = (op) => op.decision_source || "nobody";
    const DECISION_SOURCE_TEXT = { you: "You", your_rules: "Your rules", profile_rules: "Profile rules", recommendation: "Recommendation", nobody: "Nobody yet" };
    function decisionBadge(op) {
        const source = decisionSource(op), n = op.policy || {};
        const text = source === "you" && op.decision_actor ? `You · ${op.decision_actor}` : DECISION_SOURCE_TEXT[source];
        const manual = source === "your_rules" && op.rule;
        const rule = !manual && ["your_rules", "profile_rules"].includes(source) && n.rule;
        const main = manual ? `<button class="slls-p2f-link" data-manual-rule-policy="${esc(op.rule)}">${esc(text)}: ${esc(op.rule)}</button>` : rule ? `<button class="slls-p2f-link" data-rule-policy="${esc(n.rule)}" title="Open this rule in Policy">${esc(text)}: ${esc(n.title || n.rule)}</button>` : `<span>${esc(text)}</span>`;
        const over = op.overrides_rule;
        return `<span class="slls-p2f-pill" data-testid="decision-source" data-source="${esc(source)}">${main}</span>${over ? ` <button class="slls-p2f-link slls-p2f-pill warn" data-rule-policy="${esc(over)}" data-testid="overrides-rule">overrides rule: ${esc(op.overrides_rule_title || over)}</button>` : ""}${(op.rule_exceptions || []).map((r) => ` <span class="slls-p2f-pill warn">overrides rule: ${esc(r)}</span>`).join("")}`;
    }
    const DECISION_SHORT = { you: "You", your_rules: "Rule", profile_rules: "Rule", recommendation: "Recommendation", nobody: "Nobody yet" };
    function decisionChip(op) {
        const source = decisionSource(op), n = op.policy || {};
        const ruleId = source === "your_rules" && op.rule ? "" : ["your_rules", "profile_rules"].includes(source) ? n.rule : "";
        const ruleName = source === "your_rules" && op.rule ? op.rule : ruleId ? (n.title || n.rule) : "";
        const who = source === "you" && op.decision_actor ? `You \u00b7 ${op.decision_actor}` : DECISION_SOURCE_TEXT[source];
        const tip = ruleName ? `${who}: ${ruleName}` : who;
        const text = esc(DECISION_SHORT[source] || "Nobody yet");
        const main = ruleId ? `<button type="button" class="slls-p2f-pill p2f-dchip" data-testid="decision-source" data-source="${esc(source)}" data-rule-policy="${esc(ruleId)}" title="${esc(tip)} (open in Policy)">${text}</button>`
            : `<span class="slls-p2f-pill p2f-dchip" data-testid="decision-source" data-source="${esc(source)}" title="${esc(tip)}">${text}</span>`;
        const over = op.overrides_rule ? `<button type="button" class="slls-p2f-pill warn p2f-dchip" data-rule-policy="${esc(op.overrides_rule)}" data-testid="overrides-rule" title="Overrides rule: ${esc(op.overrides_rule_title || op.overrides_rule)}">overrides rule</button>` : "";
        return main + over;
    }
    function openPlanQuestions() {
        s.dtab = "worklist"; s.pickGid = null; s.where = false;
        openTab("decide");
    }
    function openPlanChanges(params = {}) {
        s.dtab = "all"; s.allMode = "changes"; s.where = false;
        xLegacy({ mode: "changes", offset: 0, ...params }, true);
        openTab("decide");
    }
    function openRule(id) {
        s.polHighlight = id; s.polWhy = { ...(s.polWhy || {}), [id]: true };
        s.polTab = "rules"; s.dtab = "policy"; openTab("decide");
        const row = [...root.querySelectorAll("[data-rule]")].find((r) => r.dataset.rule === id);
        if (row && row.scrollIntoView) row.scrollIntoView({ block: "center" });
    }
    function openRulePlan(id, mode = "rule") {
        s.planRule = id; s.planDraft = false;
        openPlanChanges({ rule: mode === "rule" ? id : "", overrides: mode === "you" ? id : "", by: mode === "you" ? "you" : "", outcome: "", kind: "", source: "", dest: "", query: "" });
    }
    function planContextHtml() {
        if (s.planDraft && s.polDirty) {
            const sim = pol().sim || {};
            return `<div class="slls-p2f-note warn" data-testid="plan-draft-banner"><b>Draft preview · ${esc(num(sim.changes_total || 0))} changes</b> · Nothing is saved. Values and outcomes from the policy simulation; Save recomputes the plan. <button class="slls-p2f-link" data-plan-return-policy>← Back to the edit</button></div>`;
        }
        const p = objView().params || {}, id = p.rule || p.overrides;
        if (!id) return "";
        const rule = (pol().rules || []).find((r) => r.id === id);
        return `<div class="slls-p2f-note" data-testid="plan-rule-banner">${p.overrides ? "Your decisions overriding" : "Decided by"}: <b>${esc((rule || {}).title || id)}</b> · ${esc(num(objView().rows_total || 0))} changes · <button class="slls-p2f-link" data-rule-policy="${esc(id)}">← back to the rule</button> <button class="slls-p2f-link" data-plan-clear-rule>Clear filter</button></div>`;
    }
    function draftPreviewHtml() {
        const sim = pol().sim || {};
        const rows = sim.changes || [], offset = sim.changes_offset || 0, page = sim.changes_page || 50;
        const readable = (v) => String(v ?? "").replace(/\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b/gi, "a saved selection").replace(/\b(?:sha256:)?[0-9a-f]{64}\b/gi, "a recorded value");
        const summary = (values) => {
            const v = values || {};
            const details = Object.entries(v).filter(([k]) => k !== "outcome").map(([k, value]) => {
                if (k === "review") return value && (value.reason || label(value.status || ""));
                if (k === "connection") {
                    const c = (model.get("connections") || []).find((c) => c.id === value);
                    return `Connection: ${value ? (c && c.name) || "Selected connection" : "No rule choice"}`;
                }
                if (k === "destination_map") return `Destination: ${value ? destLabel(value) || "Selected destination" : "No rule choice"}`;
                return `${label(k)}: ${value == null ? "No rule choice" : fmt(value)}`;
            }).filter(Boolean);
            const outcome = { settle: "automatic", decide: "needs", ask: "needs", defer: "later", hide: "skipped" }[v.outcome];
            return (outcome ? outcomeChip(outcome, POL_OUT_TEXT[v.outcome]) : pill("Recommendation")) + details.map((d) => `<p class="slls-p2f-muted">${esc(readable(d))}</p>`).join("");
        };
        return planContextHtml() + `<div class="slls-p2f-toolbar"><span>${esc(num(sim.changes_total || 0))} changed items · before → after</span><span class="sp"></span><button class="slls-p2f-btn" data-plan-draft-page="${offset - page}" ${offset ? "" : "disabled"}>Previous</button><button class="slls-p2f-btn" data-plan-draft-page="${offset + page}" ${offset + rows.length < (sim.changes_total || 0) ? "" : "disabled"}>Next</button></div>` + table(["Change", "Before", "After"], rows.map((r) => `<tr data-testid="draft-change"><td><strong title="${esc(r.title)}">${esc(readable(shortName(r.title || kindText(r.kind))))}</strong><div class="slls-p2f-muted">${esc(kindText(r.kind))}</div><details><summary style="white-space:nowrap">Technical details</summary><pre>${esc(JSON.stringify({ before: r.before, after: r.after }, null, 2))}</pre></details></td><td>${summary(r.before)}</td><td>${summary(r.after)}</td></tr>`), "No item outcomes or values change.");
    }
    function allModes() {
        // What Plan lists is always one visible choice; saved views open in place.
        const pm = planMode(), om = (objView().params || {}).mode;
        const cur = pm === "ops" ? "ops" : pm === "changes" ? "changes" : om === "concepts" ? "concepts" : "objects";
        const nv = (decideView().views || []).length;
        const seg = [["changes", "Changes", "Every planned change"], ["objects", "Purview objects", "Each Purview object, what it becomes and what happens to its curation"], ["concepts", "Governance concepts", "Glossaries, terms, classifications, data products and domains, with their configuration"], ["ops", "Edit decisions in bulk", "Change the decision for many changes at once, including ones your rules already decided"]].map(([k, t, tip]) => `<button type="button" data-all-mode="${k}" aria-pressed="${cur === k}" data-testid="plan-mode-${k}" title="${esc(tip)}">${esc(t)}</button>`).join("");
        const bulkLine = cur === "ops" ? `<p class="p2f-viewline" data-testid="bulk-oneliner">${I.info}<span>Change the decision for many changes at once, including ones your rules already decided.</span><button class="slls-p2f-link" data-dtab="worklist">Only undecided changes? Open decisions</button></p>` : "";
        return `<div class="p2f-viewbar"><span class="k">Show</span><div class="p2f-seg sm" role="group" aria-label="Show in Plan">${seg}</div><span class="sp"></span><button class="slls-p2f-btn" data-views-toggle aria-expanded="${!!s.viewsOpen}" data-testid="plan-views-toggle">${I.workflow}<span>Saved views${nv ? ` (${esc(num(nv))})` : ""}</span></button></div>${bulkLine}${s.viewsOpen ? `<div data-testid="plan-saved-views" class="p2f-views">${viewsCard(decideView())}</div>` : ""}`;
    }
    function destinationPlanHtml() {
        const v = objView(), p = v.params || {}, nodes = v.tree || [];
        const total = v.rows_total || 0, offset = v.offset || 0, page = v.page || 25;
        const branch = p.dest
            ? `<section data-testid="plan-destination-contents"><h3>${esc(p.dest)}</h3><div class="slls-p2f-toolbar"><span>${esc(num(total))} changes in this destination and the current Plan filters</span><span class="sp"></span><button class="slls-p2f-btn" data-obj-page="${offset - page}" ${offset ? "" : "disabled"}>Previous</button><button class="slls-p2f-btn" data-obj-page="${offset + page}" ${offset + page < total ? "" : "disabled"}>Next</button></div>${objListHtml(v)}</section>`
            : card(I.listTree, "Browse the destination tree", `<p>Expand a domain, workspace or lakehouse to see the changes that land there. Select a change to open the same before/after inspector.</p>${facts([["Groups", num(nodes.length)], ["Workspaces", num(nodes.reduce((n, d) => n + (d.ws || []).length, 0))], ["Changes in current filters", num(total)]])}`);
        return `<div data-testid="plan-destination-view"><p class="slls-p2f-hint">The Fabric hierarchy, not another change list. Your Plan filters stay in effect. <button class="slls-p2f-link" data-dtab="all">Review or change filters in Changes</button></p>${branch}</div>`;
    }
    // Where the Purview objects land: All, then each domain and its workspaces.
    function planTreeHtml(v) {
        const structure = !!v.structure;
        const p = v.params || {};
        const dest = p.dest || "";
        const nodes = v.tree || [];
        if (!nodes.length) return "";
        const within = (path) => dest === path || dest.startsWith(path + " \u203a ");
        const caret = (path) => CHEV(within(path), "car");
        const node = (path, name, n, needs, cls, extra, detail = {}) => {
            const tag = structure ? "div" : "button";
            const marker = structure && detail.marker ? detail.marker === "Later" ? outcomeChip("later") : `<span class="ui-chip" data-tone="${detail.marker === "New" ? "approved" : "neutral"}">${esc(detail.marker)}</span>` : "";
            return `<${tag} class="p2f-tnode ${cls} ${!structure && dest === path ? "on" : ""}" ${structure ? "" : `data-obj-dest="${esc(path)}" aria-pressed="${dest === path}" ${extra || ""}`}>${cls === "d" ? `${structure ? "" : caret(path)}${K.ico(gi("fabric_domain"), "fab", "sm")}` : cls === "w" ? `${!structure && extra ? caret(path) : ""}${K.ico(gi("workspace"), "", "sm")}` : cls === "i" ? K.ico(gi("lakehouse"), "fab", "sm") : ""}<span class="nm" title="${esc(name)}">${esc(name)}</span>${marker}${needs ? `<span class="p2f-qdot c-medium" title="${esc(num(needs))} need you" aria-label="${esc(num(needs))} need you"></span>` : ""}${n != null ? `<span class="n" ${structure ? 'title="Source groups"' : ""}>${esc(num(n))}</span>` : ""}</${tag}>${structure && detail.note ? `<div class="p2f-tree-note" data-testid="tpl-kept">${esc(detail.note)}</div>` : ""}`;
        };
        const all = nodes.reduce((a, d) => a + d.count, 0);
        const html = nodes.map((d) => {
            const open = structure || within(d.n);
            return node(d.n, d.n, d.count, d.needs, "d", `aria-expanded="${open}"`, d) + (open ? d.ws.map((w) => {
                const wp = `${d.n} \u203a ${w.n}`;
                const items = w.items || [];
                return node(wp, w.n, w.count, w.needs, "w", items.length ? `aria-expanded="${within(wp)}"` : "", w) + (structure || within(wp) ? items.map((it) => node(`${wp} \u203a ${it.n}`, it.n, it.count, it.needs, "i", "", it)).join("") : "");
            }).join("") : "");
        }).join("");
        const changes = p.mode === "changes";
        return `<nav class="p2f-ptree" aria-label="Where it lands" data-testid="${structure ? "structure-tree" : "plan-tree"}"><div class="p2f-ptree-h">Where it lands</div>${structure && v.summary ? `<p class="pol-structure-note">${v.summary}</p>` : ""}${node("", structure ? "Source groups" : changes ? "All changes" : "All objects", all, 0, "a")}${html}</nav>`;
    }
    function planFiltersHtml(v) {
        const p = v.params || {};
        const f = v.facets || {};
        const fo = f.outcome || {};
        const qn = wlData().left || 0;
        const chip = (k, text, n, title) => `<button class="p2f-fchip ${(p.outcome || "") === k ? "on" : ""}" aria-pressed="${(p.outcome || "") === k}" data-obj-outcome="${esc(k)}" ${title ? `title="${esc(title)}"` : ""}>${k ? `<span class="p2f-odot" data-tone="${esc((OUTCOMES.find((o) => o.key === k) || {}).tone || k)}" aria-hidden="true"></span>` : ""}<span>${esc(text)}</span>${n != null ? `<b>${esc(n)}</b>` : ""}</button>`;
        const total = Object.values(fo).reduce((a, n) => a + n, 0);
        const unit = p.mode === "changes" ? "changes" : "Purview objects";
        const outs = chip("", "All", num(total)) + OUTCOMES.filter((o) => fo[o.key] || p.outcome === o.key).map((o) => o.key === "needs" ? chip("needs", "Needs you", `${num(qn)} decision${qn === 1 ? "" : "s"} to make`, `${num(fo.needs || 0)} ${unit} wait on these decisions`) : chip(o.key, o.label, num(fo[o.key] || 0))).join("");
        const sel = (attr, aria, opts, cur) => `<select class="slls-p2f-input p2f-fsel" ${attr} aria-label="${esc(aria)}">${opts.map(([a, b]) => option(a, b, cur || "")).join("")}</select>`;
        const BY = { rules: "Rule…", you: "You", recommendation: "Recommendation", nobody: "Nobody yet" };
        const by = sel("data-obj-by", "Decided by", [["", "Decided by: anyone"], ...Object.keys(BY).map((k) => [k, `${BY[k]} (${num((f.by || {})[k] || 0)})`])], p.by);
        const src = sel("data-obj-source", "Source", [["", "Source: any"], ...Object.keys(f.source || {}).sort().map((k) => [k, `${k} (${num(f.source[k])})`])], p.source);
        const kind = p.mode === "changes" ? sel("data-obj-kind", "Kind", [["", "Kind: any"], ...Object.keys(f.kind || {}).sort().map((k) => [k, `${kindText(k)} (${num(f.kind[k])})`])], p.kind) : "";
        const group = p.mode === "changes" ? sel("data-obj-group", "Group by", [["destination", "Group by: destination"], ["source", "Group by: source"], ["rule", "Group by: rule"]], p.group || "destination") : "";
        const cur = sel("data-obj-curation", "Curation", [["", "Curation: any"], ["desc", "Has a description"], ["label", "Has a sensitivity label"], ["tag", "Has tags"], ["term", "Has glossary terms"], ["cls", "Has classifications"], ["product", "In a data product"], ["cde", "Has critical data elements"], ["owner", "Has owners"]], p.curation);
        const clear = p.coll ? `<button class="slls-p2f-chip on" data-obj-clear="coll" title="Remove this filter">Collection: ${esc(p.coll)} \u00d7</button>` : "";
        // Purview objects with no Fabric place (mostly columns) are behind their own filter.
        const moved = p.mode === "objects" ? `<div class="p2f-fgroup" role="group" aria-label="Moved"><div class="p2f-fchips">${[["landing", "Moved"], ["unmoved", `Not moved (${num(v.unmoved || 0)})`], ["", "Every object"]].map(([k, text]) => `<button class="p2f-fchip ${(p.status || "") === k ? "on" : ""}" aria-pressed="${(p.status || "") === k}" data-obj-moved="${k}" data-testid="plan-moved-${k || "all"}" title="${k === "unmoved" ? "Purview objects nothing is planned for in Fabric, such as columns" : ""}">${esc(text)}</button>`).join("")}</div></div>` : "";
        return `<div class="p2f-pfilters">${moved}<div class="p2f-fgroup" role="group" aria-label="Outcome"><span class="k">Outcome</span><div class="p2f-fchips">${outs}</div></div><div class="p2f-fgroup"><span class="k">Filter</span>${by}${kind}${src}${group}${p.mode === "changes" ? "" : cur}${clear}</div></div>`;
    }
    const STATUS_TEXT = { needs_decision: "Needs you", ready: "Ready", blocked: "Blocked", guided: "Manual", applied: "Done", noop: "Nothing to do", excluded: "Skipped", deferred: "Later" };
    function objLine(o) {
        const src = shortName(o.source_label) || o.title;
        return `<span class="gl-objline">${K.ico(gi(srcIcon(o.source)), "", "sm")}<span class="nm" title="${esc(o.source_label || "")}">${esc(src)}</span><span class="gl-arr">${ARROW}</span>${K.ico(gi(FAB_ICON[o.kind]), "fab", "sm")}<span title="${esc(o.title || "")}">${esc(o.destination_label || "")}</span></span>`;
    }
    // Plan's list: changes (default), Purview objects or governance concepts, a page at a time.
    function objectsHtml() {
        const v = objView();
        const p = v.params;
        const want = planMode() === "objects" ? null : "changes";
        if (!p || (want === "changes" && p.mode !== "changes") || (!want && p.mode === "changes")) {
            const key = `plan:${want}`;
            if (s.objAsked !== key) { s.objAsked = key; setTimeout(() => bgDispatch("objects", want ? { mode: "changes" } : { mode: "objects", status: "landing" }), 0); }
            return `<div class="gl-modebar">${allModes()}</div>` + K.skeleton(6);
        }
        s.objAsked = null;
        const concepts = p.mode === "concepts";
        const total = v.rows_total || 0, first = total ? (v.offset || 0) + 1 : 0, last = Math.min(total, (v.offset || 0) + (v.page || 25));
        const pager = `<button class="slls-p2f-btn" data-obj-page="${(v.offset || 0) - (v.page || 25)}" ${(v.offset || 0) ? "" : "disabled"}>Previous</button><button class="slls-p2f-btn" data-obj-page="${(v.offset || 0) + (v.page || 25)}" ${last < total ? "" : "disabled"}>Next</button>`;
        if (!concepts) {
            const ch = p.mode === "changes";
            const head = `<div class="slls-p2f-toolbar gl-objtools"><div class="slls-p2f-search">${I.search}<input class="slls-p2f-input" data-obj-search placeholder="${ch ? "Find a change by its source or destination" : "Find a Purview object"} (press Enter)" aria-label="Search" value="${esc(p.query || "")}"></div><span class="sp"></span><span class="slls-p2f-muted" data-testid="plan-range">${esc(num(first))}\u2013${esc(num(last))} of ${esc(num(total))} ${ch ? "changes" : "objects"}</span>${pager}<button class="slls-p2f-btn" data-export="objects" ${total ? busyAttr() : "disabled"} title="Every Purview object with what it becomes, where it lands and what happens to its curation, as CSV">${I.download}<span>Export CSV</span></button></div>`;
            const foot = total > (v.page || 25) && (v.rows || []).length >= 10 ? `<div class="p2f-pagerfoot"><div class="slls-p2f-toolbar"><span class="slls-p2f-muted">${esc(num(first))}\u2013${esc(num(last))} of ${esc(num(total))} ${ch ? "changes" : "objects"}</span>${pager}</div></div>` : "";
            return `<div class="gl-modebar">${allModes()}</div>` + head + planFiltersHtml(v) + objListHtml(v) + foot;
        }
        // The same one-line rows as Changes: the concept, what it becomes in Fabric, its outcome
        // and who decided. A concept with a planned change opens the shared inspector.
        const ck = (v.facets || {}).ckind || {};
        const CKINDS = [["governance_domain", "Governance domains"], ["glossary_terms", "Glossary terms"], ["classifications", "Classifications"], ["data_products", "Data products"], ["critical_data_elements", "Critical data elements"]];
        const kindChip = (k, text, n) => `<button type="button" class="p2f-fchip ${(p.ckind || "") === k ? "on" : ""}" aria-pressed="${(p.ckind || "") === k}" data-obj-ckind="${esc(k)}">${esc(text)}${n != null ? `<b>${esc(num(n))}</b>` : ""}</button>`;
        const filters = `<div class="p2f-pfilters"><div class="p2f-fgroup" role="group" aria-label="Concept type"><span class="k">Type</span><div class="p2f-fchips">${kindChip("", "All", Object.values(ck).reduce((a, n) => a + n, 0))}${CKINDS.filter(([k]) => ck[k] || p.ckind === k).map(([k, text]) => kindChip(k, text, ck[k] || 0)).join("")}</div></div></div>`;
        const tools = `<div class="gl-modebar">${allModes()}</div><div class="slls-p2f-toolbar gl-objtools"><div class="slls-p2f-search">${I.search}<input class="slls-p2f-input" data-obj-search placeholder="Find a governance concept (press Enter)" aria-label="Search" value="${esc(p.query || "")}"></div><span class="sp"></span><span class="slls-p2f-muted" data-testid="plan-range">${esc(num(first))}\u2013${esc(num(last))} of ${esc(num(total))} concepts</span>${pager}</div>`;
        const rows = (v.rows || []).map((c) => conceptRowHtml(c));
        const list = `<div class="gl-olist p2f-clist" role="list" aria-label="Governance concepts"><div class="gl-ohead p2f-crow" aria-hidden="true"><span>Governance concept</span><span></span><span>In Fabric</span><span>Outcome</span><span>Decided by</span></div>${rows.join("") || `<div class="p2f-oempty">${K.empty("search", "No governance concept matches", "Clear the type filter or search for another name.")}</div>`}</div>`;
        const foot = total > (v.page || 25) && rows.length >= 10 ? `<div class="p2f-pagerfoot"><div class="slls-p2f-toolbar"><span class="slls-p2f-muted">${esc(num(first))}\u2013${esc(num(last))} of ${esc(num(total))}</span>${pager}</div></div>` : "";
        return tools + filters + list + foot;
    }
    const CONCEPT_HOW = { reuse: "Reuses an existing domain", exists: "A domain with this name exists", new: "New domain" };
    function conceptRowHtml(c, lead = "") {
        const f = c.fabric || {};
        const cfg = [c.status ? `Status: ${c.status}` : "", ...(c.owners || []), ...(c.extra || [])].filter(Boolean);
        const sub = [c.type, c.definition || "", ...cfg].filter(Boolean).join(" \u00b7 ");
        const name = f.op ? `<button class="slls-p2f-link nm" data-detail="${esc(f.op)}" title="Open the details">${esc(c.name)}</button>` : `<span class="nm" title="${esc(c.name)}">${esc(c.name)}</span>`;
        const fsub = f.kind ? `<button class="slls-p2f-link p2f-csee" data-obj-curation="${esc(CUR_CODE[f.kind])}">See them on assets</button>` : `<small>${esc(f.how ? CONCEPT_HOW[f.how] || f.how : f.status ? STATUS_TEXT[f.status] || label(f.status) : "Fabric has no place for this yet")}</small>`;
        const on = s.detailOp && f.op && f.op === s.detailOp ? " on" : "";
        const by = f.decision_source ? decisionChip(f) : '<span class="slls-p2f-muted">\u2014</span>';
        return `<div class="gl-orow p2f-crow${lead ? " p2f-xrow" : ""}${on}" role="listitem" data-testid="concept-row">${lead}<div class="gl-ocell">${K.ico(gi(c.i), "", "sm")}<div class="gl-otext">${name}<small title="${esc(sub)}">${esc(sub)}</small></div></div><span class="gl-oarr" role="img" aria-label="becomes">${ARROW}</span><div class="gl-ocell">${K.ico(gi(f.i), f.tone || "", "sm")}<div class="gl-otext"><span class="nm" title="${esc(f.name || "")}">${esc(f.name || "No place yet")}</span>${fsub}</div></div><div class="gl-oout">${outcomeChip(f.outcome || "later")}</div><div class="gl-by">${by}</div></div>`;
    }
    function objListHtml(v) {
        const ch = (v.params || {}).mode === "changes";
        let coll = null;
        const rows = [];
        (v.rows || []).forEach((o) => {
            if (o.coll !== coll) { coll = o.coll; rows.push(ch ? `<div class="gl-ogrp" role="presentation">${gi("workspace")}<span>${esc(coll)}</span></div>` : `<div class="gl-ogrp" role="presentation">${gi("folder")}<span>${esc(coll || "No collection")}</span>${coll ? ' <span class="slls-p2f-muted">collection</span>' : ""}</div>`); }
            rows.push(objRow(o, ch));
        });
        return `<div class="gl-olist" role="list" aria-label="${ch ? "Changes" : "Purview objects"}"><div class="gl-ohead" aria-hidden="true"><span>${ch ? "From Purview" : "Purview object"}</span><span></span><span>In Fabric</span><span>${ch ? "Change" : "Its curation"}</span><span>Outcome</span><span>Confidence</span></div>${rows.join("") || `<div class="p2f-oempty">${K.empty("search", ch ? "No change matches" : "No object matches", "Clear a filter or search for another name.")}</div>`}</div>`;
    }
    const STATUS_OUTCOME = { needs_decision: "needs", blocked: "needs", ready: "automatic", applied: "automatic", noop: "automatic", guided: "manual", manual: "manual", deferred: "later", excluded: "skipped" };
    // One Purview object on one line: what it is, what it becomes and where, its curation,
    // its outcome and confidence. The name opens the inspector.
    function objRow(o, ch, lead = "", extra = "") {
        const b = o.becomes || {};
        const isId = /^[0-9a-f]{8}-[0-9a-f]{4}-/i.test(String(o.name || ""));
        const shown = isId ? (b.name || "Purview item") : shortName(o.name);
        const name = b.op ? `<button class="slls-p2f-link nm" data-detail="${esc(b.op)}" title="Open the details${isId ? ` (ID ${esc(o.name)})` : ""}">${esc(shown)}</button>` : `<span class="nm" title="${isId ? esc(o.name) : ""}">${esc(shown)}</span>`;
        const curs = o.cur || [];
        const cur = ch ? `<span class="gl-tag gl-kind" title="${esc(o.type || "")}">${esc(KIND_LABEL[o.kind] || label(o.kind || ""))}</span><span class="gl-by">${decisionChip(o)}</span>` : curs.slice(0, 2).map(([c, out, n, first]) => curValue(c, out, n, first)).join("") + (curs.length > 2 ? `<span class="gl-omore" title="${esc(curs.slice(2).map(([c]) => CUR_LABEL[c] || label(c)).join(", "))}">+${curs.length - 2}</span>` : "");
        const sub = ch ? (o.source || "") : [o.source, o.kind].filter(Boolean).join(" \u00b7 ") || o.type || "";
        const where = (b.where || []).length ? b.where.map((w) => `${w.n}${w.new ? " (planned)" : ""}`).join(" \u203a ") : (b.type || "");
        const oc = b.outcome || STATUS_OUTCOME[b.status];
        const out = b.status ? `<span title="${esc(STATUS_TEXT[b.status] || label(b.status))}">${outcomeChip(oc || "automatic")}</span>` : '<span class="slls-p2f-muted">\u2014</span>';
        const on = s.detailOp && b.op === s.detailOp ? " on" : "";
        return `<div class="gl-orow${lead ? " p2f-xrow" : ""}${on}" role="listitem" data-testid="object-row">${lead}<div class="gl-ocell">${K.ico(gi(o.i), "", "sm")}<div class="gl-otext">${name}<small title="${esc(o.type || "")}">${extra}${esc(sub)}</small></div></div><span class="gl-oarr" role="img" aria-label="becomes">${ARROW}</span><div class="gl-ocell">${K.ico(gi(b.i), b.tone || "", "sm")}<div class="gl-otext"><span class="nm" title="${esc(b.type || "")}">${esc(b.name || "")}</span><small title="${esc(where)}">${esc(where)}</small></div></div><div class="gl-chips gl-ocur${ch ? " gl-ochg" : ""}">${cur || '<span class="slls-p2f-muted">\u2014</span>'}</div><div class="gl-oout">${out}</div><div class="gl-oconf">${tierPill(o.tier)}</div></div>`;
    }
    function openObjects(params, stay) {
        if (s.tab === "decide" && !stay) { s.dtab = "all"; s.where = false; s.pickGid = null; s.allMode = "changes"; }
        xLegacy(params);
        if (s.tab === "decide") drawDecide(); else draw();
    }
    function viewsCard(dv) {
        const views = (dv.views || []).map((v) => `<div class="slls-p2f-row"><button class="slls-p2f-queue" style="flex:1" data-view-open="${esc(v.id)}" title="Saved by ${esc(v.by)}">${esc(v.name)}</button><button class="slls-p2f-caret" data-view-delete="${esc(v.id)}" aria-label="Delete the view ${esc(v.name)}" title="Delete">\u00d7</button></div>`).join("");
        return card(I.workflow, "Saved views", `<p class="slls-p2f-hint">A saved view remembers the current Plan filters and grouping. Opening one takes you there.</p>${views || '<div class="slls-p2f-muted">None yet.</div>'}<div class="slls-p2f-row" style="padding:4px 0"><input class="slls-p2f-input" data-view-name placeholder="Name this view" aria-label="View name" value="${esc(s.viewName || "")}"><button class="slls-p2f-btn" data-view-save ${busyAttr()}>Save the current filters</button></div>`);
    }
    // ---------------------------------------------------------------- Plan > Explore (UX v3)
    // One list of the plan through a lens: by source, by destination or by concept. Rows
    // are Purview items (expandable to their changes) or changes; the lens tree filters
    // them and the node's card carries its mapping and actions.
    const X_LENSES = [["source", "By source", "Purview collection \u203a source account"], ["destination", "By destination", "Fabric domain \u203a workspace \u203a item"], ["concept", "By concept", "Governance domains, terms, classifications, tags, labels, owners and access"]];
    const X_ITEM_CONCEPTS = ["governance_domain", "glossary_terms", "classifications", "data_products", "critical_data_elements", "kept"];
    const xLens = () => s.xLens || "source";
    // Some nodes only have changes (governance changes have no Purview item of their own).
    function xRowsOf(lens, node) {
        if (lens === "source" && (node === "@gov" || node === "@other")) return "changes";
        if (lens === "concept" && node === "kept") return "items";
        if (lens === "concept" && node && !X_ITEM_CONCEPTS.includes(node)) return "changes";
        return s.xRows || "items";
    }
    function xParams(extra = {}) {
        const lens = xLens(), node = s.xNode || "";
        const rows = xRowsOf(lens, node);
        const mode = lens === "concept" ? (rows === "changes" ? "changes" : "concepts") : rows === "changes" ? "changes" : "objects";
        return Object.assign({ lens, mode, src: lens === "source" ? node : "", dest: lens === "destination" ? node : "", ckind: lens === "concept" ? node : "", concept_only: lens === "concept" && mode === "changes" ? "1" : "", stype: lens === "source" ? s.xStype || "" : "", status: mode === "objects" ? "landing" : "", offset: 0 }, extra);
    }
    function xRequest(extra) {
        xClearPick();
        s.objAsked = "explore";
        dispatch("objects", xParams(extra));
    }
    // Older entry points (Discover, rule banners, Overview links) open Explore on the
    // matching lens and rows, keeping their filters.
    function xLegacy(params, bg) {
        if (params.mode === "concepts") { s.xLens = "concept"; s.xNode = params.ckind || ""; s.xRows = "items"; }
        else if (params.mode === "objects") { s.xRows = "items"; if (xLens() === "concept") { s.xLens = "source"; s.xNode = ""; } }
        else if (params.mode === "changes") { s.xRows = "changes"; if (xLens() === "concept") { s.xLens = "source"; s.xNode = ""; } }
        if (params.dest) { s.xLens = "destination"; s.xNode = params.dest; }
        else if ("dest" in params && xLens() === "destination") s.xNode = "";
        const base = xParams();
        xClearPick(); s.objAsked = "explore";
        (bg ? bgDispatch : dispatch)("objects", Object.assign({}, params, { lens: base.lens, mode: base.mode, src: base.src, dest: base.dest, ckind: base.ckind, concept_only: base.concept_only }, params.status != null ? {} : { status: base.status }));
    }
    function xClearPick() { s.xPick = {}; s.xAll = false; s.xDecide = false; s.xAssign = false; }
    function xPickedOps() {
        const out = new Set();
        Object.values(s.xPick || {}).forEach((ops) => (ops || []).forEach((o) => out.add(o)));
        return [...out];
    }
    const xMatch = () => (objView().match || {});
    const xCounting = () => !!s.xAll && xMatch().seq !== s.xSeq;
    function xSelCount() { return s.xAll ? (xCounting() ? 0 : xMatch().count || 0) : xPickedOps().length; }
    function xSelection() {
        if (s.xAll) { const m = xMatch(); return { explore: { params: m.params || {}, count: m.count || 0, digest: m.digest || "" } }; }
        return { op_ids: xPickedOps() };
    }
    function xTreeHtml(v) {
        const t = v.xtree || { nodes: [] }, lens = xLens(), cur = s.xNode || "";
        const has = (n) => n.id === cur || (n.kids || []).some(has);
        const line = (n, depth) => {
            const kids = n.kids || [];
            const want = (s.xTreeOpen || {})[n.id];
            const open = kids.length && (want !== undefined ? want : has(n));
            const tog = kids.length ? `<button type="button" class="p2f-xtog" data-x-tree-toggle="${esc(n.id)}" aria-expanded="${!!open}" aria-label="${open ? "Collapse" : "Expand"} ${esc(n.n)}">${CHEV(!!open)}</button>` : '<span class="p2f-xtog-pad" aria-hidden="true"></span>';
            const count = lens === "concept" && !n.count && n.items ? `${num(n.items)} item${n.items === 1 ? "" : "s"}` : num(n.count);
            const row = `<div class="p2f-xnode d${depth}${cur === n.id ? " on" : ""}" role="treeitem" aria-level="${depth + 1}" aria-selected="${cur === n.id}"${kids.length ? ` aria-expanded="${!!open}"` : ""}>${tog}<button type="button" class="p2f-xnodebtn" data-x-node="${esc(n.id)}" data-testid="x-node" title="${esc(n.n)}">${K.ico(gi(n.i), lens === "destination" && depth === 0 ? "fab" : "", "sm")}<span class="nm">${esc(n.n)}</span>${n.new ? '<span class="ui-chip" data-tone="approved">New</span>' : ""}${n.needs ? `<span class="p2f-qdot c-medium" title="${esc(num(n.needs))} need you" aria-label="${esc(num(n.needs))} need you"></span>` : ""}<span class="n">${esc(count)}</span></button></div>`;
            return row + (open ? `<div role="group">${kids.map((k) => line(k, depth + 1)).join("")}</div>` : "");
        };
        const head = X_LENSES.find(([k]) => k === lens);
        const all = `<div class="p2f-xnode d0 a${cur ? "" : " on"}" role="treeitem" aria-level="1" aria-selected="${!cur}"><span class="p2f-xtog-pad" aria-hidden="true"></span><button type="button" class="p2f-xnodebtn" data-x-node="" data-testid="x-node-all">${K.ico(I.listTree, "", "sm")}<span class="nm">Everything</span>${t.needs ? `<span class="p2f-qdot c-medium" title="${esc(num(t.needs))} need you"></span>` : ""}<span class="n">${esc(num(lens === "concept" ? (t.nodes || []).reduce((a, n) => a + (n.count || 0), 0) : t.total || 0))}</span></button></div>`;
        return `<nav class="p2f-ptree p2f-xtree" aria-label="${esc(head[1])}" data-testid="x-tree"><div class="p2f-ptree-h">${esc(head[2])}</div><div role="tree" aria-label="${esc(head[1])}">${all}${(t.nodes || []).map((n) => line(n, 0)).join("")}</div></nav>`;
    }
    function xFacts(list) { return `<div class="p2f-xfacts">${list.filter(([, n, show]) => show !== false).map(([k, n, tone]) => `<span class="p2f-xfact${tone ? ` ${tone}` : ""}"><b>${esc(num(n))}</b> ${esc(k)}</span>`).join("")}</div>`; }
    function xCardHtml(v) {
        const c = v.card || {};
        const head = (icon, tone, title, sub, acts) => `<section class="p2f-xcard" data-testid="x-card" data-type="${esc(c.type || "")}"><div class="p2f-xcard-h">${K.ico(icon ? gi(icon) : I.listTree, tone || "", "")}<div class="p2f-xcard-t"><h3>${esc(title)}</h3>${sub ? `<div class="slls-p2f-muted">${sub}</div>` : ""}</div><div class="p2f-xcard-acts">${acts || ""}</div></div>`;
        const needs = c.needs ? [["need you", c.needs, "warn"]] : [];
        if (c.type === "root") {
            const lens = c.lens || xLens();
            const where = lens !== "concept" && c.sources ? `<button class="slls-p2f-btn" data-x-where aria-expanded="${!!s.xWhere}" data-testid="x-review-dest">${I.database}<span>${s.xWhere ? "Hide destinations" : "Review all destinations"}</span></button>` : "";
            const dests = lens !== "concept" && c.sources ? xFacts([["sources set", c.set || 0], ["need a destination", c.unassigned || 0, c.unassigned ? "warn" : ""], ["need a lakehouse", c.incomplete || 0, c.incomplete ? "warn" : ""], ["new workspaces planned", c.new_workspaces || 0, (c.new_workspaces || 0) > 0 ? "" : false], ["new lakehouses planned", c.new_lakehouses || 0, (c.new_lakehouses || 0) > 0 ? "" : false]]) : "";
            const text = { source: "Every change, under the Purview source it comes from.", destination: "Every change, under the place it lands in Fabric.", concept: "Governance concepts and the changes that carry them to Fabric." }[lens];
            return head(null, "", lens === "concept" ? "All governance concepts" : "Everything in the plan", esc(text), where) + xFacts([["changes", c.changes || 0], ...needs]) + dests + "</section>";
        }
        if (c.type === "source") {
            const parts = crumbParts(c.where || []);
            const where = parts.length ? `${c.suggested ? '<span class="gl-where-k">Suggested</span>' : ""}${K.crumb(parts)}` : K.crumb([], "Not chosen yet");
            const fam = c.family === "shortcut" ? "shortcut" : "mirrored_database";
            const acts = `<button class="slls-p2f-btn ${c.set ? "" : "primary"}" data-dest-choose="${esc(c.gid)}" data-label="${esc(c.label)}" data-family="${esc(c.family)}" data-testid="x-change-dest">${c.set ? "Change destination\u2026" : "Choose destination\u2026"}</button>${c.set && (c.own || !c.inherits) ? `<button class="slls-p2f-btn" data-dest-clear="${esc(c.gid)}" ${busyAttr()}>Clear</button>` : ""}<button class="slls-p2f-btn" data-ask-dest="${esc(c.gid)}" data-label="${esc(c.label)}" data-n="${esc(c.items || 0)}" data-value-label="${esc(parts.map((p) => p.name).join(" \u203a "))}" data-testid="x-ask-dest">Ask\u2026</button>`;
            const sub = `${c.accounts ? `Purview collection \u00b7 ${esc(num(c.accounts))} account${c.accounts === 1 ? "" : "s"}` : c.inherits ? "Source account \u00b7 lands with its collection" : "Source account \u00b7 its own destination"}`;
            return head("folder", "", c.name || c.label, sub, acts) + `<div class="p2f-xmap">${K.ico(gi(fam), "fab", "sm")}<span class="slls-p2f-muted">${esc(num(c.items || 0))} ${fam === "shortcut" ? "shortcut" : "mirrored database"}${c.items === 1 ? "" : "s"} land in</span>${where}</div>` + xFacts([["items", c.items || 0], ["open", c.open || 0, c.open ? "warn" : ""]]) + "</section>";
        }
        if (c.type === "destination") {
            const srcs = (c.sources || []).map((x) => `<div class="p2f-xsrc" data-testid="x-dest-source"><span class="nm" title="${esc(x.label)}">${esc(x.label || "Other sources")}</span><span class="slls-p2f-muted">${esc(num(x.n))} change${x.n === 1 ? "" : "s"}</span>${x.gid && x.gid[0] !== "@" && x.family ? `<button class="slls-p2f-link" data-dest-choose="${esc(x.gid)}" data-label="${esc(x.label)}" data-family="${esc(x.family)}">Change destination\u2026</button>` : ""}</div>`).join("");
            const more = (c.sources_total || 0) > (c.sources || []).length ? `<div class="slls-p2f-muted">and ${esc(num(c.sources_total - c.sources.length))} more</div>` : "";
            const icon = c.nowhere ? "later" : c.manual ? "guided" : ["fabric_domain", "workspace", "lakehouse"][Math.min(c.level || 0, 2)];
            const lvl = ["Fabric domain", "Workspace", "Item"][Math.min(c.level || 0, 2)];
            const parent = c.path.split(" \u203a ").slice(0, -1).join(" \u203a ");
            const sub = c.nowhere ? "No Fabric destination chosen or possible yet" : c.manual ? "Set up by hand; listed in Run \u203a Manual tasks" : esc(parent ? `${lvl} in ${parent}` : lvl);
            const acts = typeof handoffDestBtn === "function" ? handoffDestBtn(c) : "";
            return head(icon, c.nowhere ? "later" : c.manual ? "" : "fab", c.name, sub + (c.new ? ' \u00b7 <span class="ui-chip" data-tone="approved">New</span>' : ""), acts) + xFacts([["changes", c.changes || 0], ...needs, [c.sources_total === 1 ? "source" : "sources", c.sources_total || 0]]) + (srcs ? `<div class="p2f-xsrcs"><div class="k">Comes from</div>${srcs}${more}</div>` : "") + "</section>";
        }
        if (c.type === "concept") {
            const kept = c.node === "kept" || c.kept;
            const acts = `<button class="slls-p2f-btn" data-x-concepts-policy data-testid="x-concept-policy">Open in Policy \u203a Concepts</button>`;
            const sub = c.node === "kept" ? "Fabric has no place for these yet; they are kept for later." : kept ? "Kept for later unless a rule says otherwise" : "Carried to Fabric by the changes below";
            return head(c.node === "kept" ? "later" : c.icon || "sparkles", c.node === "kept" ? "later" : "", c.label, esc(sub), acts) + xFacts([["changes", c.changes || 0, c.node === "kept" ? false : ""], ...needs, ["items", c.items || 0, c.items ? "" : false]]) + "</section>";
        }
        return head("database", "", c.label || "Changes", esc(c.text || ""), "") + xFacts([["changes", c.changes || 0], ...needs]) + "</section>";
    }
    function xBarHtml() {
        const lens = xLens(), rows = xRowsOf(lens, s.xNode || ""), forced = rows !== (s.xRows || "items");
        const lensSeg = X_LENSES.map(([k, t, tip]) => `<button type="button" data-x-lens="${k}" aria-pressed="${lens === k}" data-testid="x-lens-${k}" title="${esc(tip)}">${esc(t)}</button>`).join("");
        const rowSeg = [["items", "Items", "Each Purview item, expandable to its changes"], ["changes", "Changes", "Every change on its own line"]].map(([k, t, tip]) => `<button type="button" data-x-rows="${k}" aria-pressed="${rows === k}" data-testid="x-rows-${k}" title="${esc(forced ? "These have no Purview item of their own: listed as changes" : tip)}" ${forced ? "disabled" : ""}>${esc(t)}</button>`).join("");
        const nv = (decideView().views || []).length;
        return `<div class="p2f-viewbar p2f-xbar"><div class="p2f-seg sm" role="group" aria-label="Lens">${lensSeg}</div><span class="k">Rows</span><div class="p2f-seg sm" role="group" aria-label="Rows">${rowSeg}</div><span class="sp"></span><button class="slls-p2f-btn" data-views-toggle aria-expanded="${!!s.viewsOpen}" data-testid="plan-views-toggle">${I.workflow}<span>Saved views${nv ? ` (${esc(num(nv))})` : ""}</span>${CHEV(!!s.viewsOpen)}</button></div>${s.viewsOpen ? xViewsHtml() : ""}`;
    }
    // Saved views: presets (what the bulk queues were) and the views people saved.
    const X_PRESETS = [["needs", "Needs a decision"], ["ready", "Ready to approve"], ["blocked", "Blocked or needs attention"], ["suggestions", "Suggested by an agent"], ["matching", "Asset matching"], ["drifted", "Changed in Fabric"], ["done", "Done"], ["hidden", "Later and skipped"]];
    function xViewsHtml() {
        const dv = decideView(), qs = dv.queues || {};
        const presets = X_PRESETS.map(([k, t]) => `<button type="button" class="p2f-xpreset" data-x-preset="${k}" data-testid="x-preset-${k}"><span>${esc(t)}</span>${qs[k] != null ? `<b>${esc(num(qs[k]))}</b>` : ""}</button>`).join("");
        const mine = (dv.views || []).map((v) => `<div class="p2f-xview"><button class="slls-p2f-link" data-view-open="${esc(v.id)}" title="Saved by ${esc(v.by)}">${esc(v.name)}</button><button class="slls-p2f-caret" data-view-delete="${esc(v.id)}" aria-label="Delete the view ${esc(v.name)}" title="Delete">\u00d7</button></div>`).join("");
        return `<div class="p2f-xviews" data-testid="plan-saved-views"><div class="p2f-xviews-col"><div class="k">Presets</div><div class="p2f-xpresets">${presets}</div></div><div class="p2f-xviews-col"><div class="k">Saved by your team</div>${mine || '<div class="slls-p2f-muted">None yet.</div>'}<div class="slls-p2f-row"><input class="slls-p2f-input" data-view-name placeholder="Name this view" aria-label="View name" value="${esc(s.viewName || "")}"><button class="slls-p2f-btn" data-view-save ${busyAttr()}>Save the current view</button></div></div></div>`;
    }
    function xChangeLine(c, inParent) {
        const picked = s.xAll || inParent || !!(s.xPick || {})[`c:${c.op}`];
        return `<div class="p2f-xchg${s.detailOp === c.op ? " on" : ""}" role="listitem" data-testid="x-item-change"><label class="p2f-xchk"><input type="checkbox" data-x-pick="c:${esc(c.op)}" data-ops="${esc(c.op)}" ${picked ? "checked" : ""} ${s.xAll || inParent ? "disabled" : ""} aria-label="Select ${esc(c.title || kindText(c.kind))}"></label><span class="gl-tag gl-kind">${esc(kindText(c.kind))}</span><button class="slls-p2f-link nm" data-detail="${esc(c.op)}" title="${esc(c.title || "")}">${esc(c.title || kindText(c.kind))}</button><span class="slls-p2f-muted p2f-xdest" title="${esc(c.dest || "")}">${c.dest ? `${ARROW} ${esc(c.dest)}` : ""}</span>${outcomeChip(c.outcome || "automatic")}<span class="gl-by">${decisionChip(c)}${c.handed ? ` <span class="ui-chip" data-tone="info" title="Handed off to run">Handed to ${esc(c.handed)}</span>` : ""}</span></div>`;
    }
    function xLead(key, ops, expandable, open, title) {
        const picked = s.xAll || !!(s.xPick || {})[key];
        const chk = `<label class="p2f-xchk"><input type="checkbox" data-x-pick="${esc(key)}" data-ops="${esc((ops || []).join(" "))}" ${picked ? "checked" : ""} ${s.xAll || !(ops || []).length ? "disabled" : ""} aria-label="Select ${esc(title)}"></label>`;
        const tog = expandable ? `<button type="button" class="p2f-xtog" data-x-expand="${esc(key)}" aria-expanded="${open}" aria-label="${open ? "Hide" : "Show"} the changes of ${esc(title)}">${CHEV(open)}</button>` : '<span class="p2f-xtog-pad" aria-hidden="true"></span>';
        return `<div class="p2f-xlead">${chk}${tog}</div>`;
    }
    function xListHtml(v) {
        const p = v.params || {};
        const mode = p.mode;
        const rows = v.rows || [];
        let html = "";
        if (mode === "concepts") {
            html = rows.map((c) => {
                const f = c.fabric || {};
                const key = `k:${c.kind}:${c.name}`;
                return conceptRowHtml(c, xLead(key, f.op ? [f.op] : [], false, false, c.name));
            }).join("");
            return `<div class="gl-olist p2f-clist p2f-xlist" role="list" aria-label="Governance concepts"><div class="gl-ohead p2f-crow p2f-xrow" aria-hidden="true"><span></span><span>Governance concept</span><span></span><span>In Fabric</span><span>Outcome</span><span>Decided by</span></div>${html || `<div class="p2f-oempty">${K.empty("search", "No governance concept matches", "Choose another node or clear a filter.")}</div>`}</div>`;
        }
        const ch = mode === "changes";
        html = rows.map((o) => {
            const b = o.becomes || {};
            const key = ch ? `c:${b.op}` : `o:${o.item || b.op || o.name}`;
            const ops = ch ? (b.op ? [b.op] : []) : (o.ops || (b.op ? [b.op] : []));
            const many = !ch && (o.changes_n || 0) > 1;
            const open = many && !!(s.xOpen || {})[key];
            const inParent = !!(s.xPick || {})[key];
            const sub = open ? `<div class="p2f-xsub" role="list" aria-label="Changes of ${esc(o.name || "")}">${(o.changes || []).map((c) => xChangeLine(c, inParent)).join("")}${(o.changes_n || 0) > (o.changes || []).length ? `<div class="slls-p2f-muted p2f-xchg">and ${esc(num(o.changes_n - o.changes.length))} more</div>` : ""}</div>` : "";
            const count = many ? `<span class="p2f-xcount" title="${esc(num(o.changes_n))} changes">${esc(num(o.changes_n))} changes</span>` : "";
            return objRow(o, ch, xLead(key, ops, many, open, o.name || b.name || "item"), count) + sub;
        }).join("");
        return `<div class="gl-olist p2f-xlist" role="list" aria-label="${ch ? "Changes" : "Purview items"}"><div class="gl-ohead p2f-xrow" aria-hidden="true"><span></span><span>${ch ? "From Purview" : "Purview item"}</span><span></span><span>In Fabric</span><span>${ch ? "Change" : "Its curation"}</span><span>Outcome</span><span>Confidence</span></div>${html || `<div class="p2f-oempty">${K.empty("search", ch ? "No change matches" : "No item matches", "Choose another node or clear a filter.")}</div>`}</div>`;
    }
    function xSelHeadHtml(v) {
        const rows = v.rows || [];
        const total = v.rows_total || 0;
        const pageKeys = xPageKeys(v);
        const allOnPage = pageKeys.length && pageKeys.every(([k]) => (s.xPick || {})[k]);
        const n = xSelCount();
        const unit = (v.params || {}).mode === "changes" ? "changes" : "items";
        const m = xMatch();
        const matchN = m.count != null && m.seq === s.xSeq ? m.count : null;
        const all = s.xAll ? `<span><b>All ${esc(num(n))} matching changes</b> are selected.</span> <button class="slls-p2f-link" data-x-clear>Clear selection</button>` : allOnPage && total > rows.length ? `<span>${esc(num(rows.length))} ${unit} on this page selected.</span> <button class="slls-p2f-link" data-x-all data-testid="x-select-all">Select all ${matchN != null ? esc(num(matchN)) + " " : ""}matching changes</button>` : n ? `<span>${esc(num(n))} change${n === 1 ? "" : "s"} selected.</span> ${total ? `<button class="slls-p2f-link" data-x-all data-testid="x-select-all">Select all ${matchN != null ? esc(num(matchN)) + " " : ""}matching changes</button>` : ""} <button class="slls-p2f-link" data-x-clear>Clear</button>` : "";
        return `<div class="p2f-xselhead"><label class="p2f-xchk"><input type="checkbox" data-x-pick-page ${allOnPage || s.xAll ? "checked" : ""} ${s.xAll || !pageKeys.length ? "disabled" : ""} aria-label="Select this page" data-testid="x-pick-page"></label><span class="slls-p2f-muted">${all || "Select items or changes to decide, defer, assign or hand them off together."}</span></div>`;
    }
    function xPageKeys(v) {
        const mode = (v.params || {}).mode;
        return (v.rows || []).map((o) => {
            if (mode === "concepts") { const f = o.fabric || {}; return [`k:${o.kind}:${o.name}`, f.op ? [f.op] : []]; }
            const b = o.becomes || {};
            return mode === "changes" ? [`c:${b.op}`, b.op ? [b.op] : []] : [`o:${o.item || b.op || o.name}`, o.ops || (b.op ? [b.op] : [])];
        }).filter(([, ops]) => ops.length);
    }
    function xSelBarHtml() {
        const n = xSelCount();
        if (xCounting()) return `<div class="p2f-xselbar" role="region" aria-label="Selection" data-testid="x-selbar"><div class="p2f-xselrow"><strong>Counting the matching changes\u2026</strong><span class="sp"></span><button class="slls-p2f-link" data-x-clear>Clear</button></div></div>`;
        if (!n) return "";
        const confirm = s.confirm ? `<div class="p2f-xconfirm" role="alert">${esc(s.confirm.text)} <button class="slls-p2f-btn primary" data-confirm ${busyAttr()}>Confirm</button> <button class="slls-p2f-btn" data-confirm-cancel>Cancel</button></div>` : "";
        const assign = s.xAssign ? `<div class="p2f-xassign"><input class="slls-p2f-input" data-x-assign-who list="slls-p2f-xpeople" placeholder="Person or group" aria-label="Assign to" autocomplete="off" value="${esc(s.xAssignWho || "")}"><datalist id="slls-p2f-xpeople">${(((model.get("tasks") || {}).people) || []).map((p) => `<option value="${esc(p.value)}">`).join("")}</datalist><button class="slls-p2f-btn primary" data-x-assign-save ${busyAttr()}>Assign ${esc(num(n))}</button><button class="slls-p2f-link" data-x-assign>Cancel</button></div>` : "";
        const skip = s.xSkip ? `<div class="p2f-xassign"><input class="slls-p2f-input" data-x-skip-reason placeholder="Why skip them? (needed)" aria-label="Reason to skip" value="${esc(s.bulkReason || "")}"><button class="slls-p2f-btn primary" data-x-skip-save ${busyAttr()}>Skip ${esc(num(n))}</button><button class="slls-p2f-link" data-x-skip>Cancel</button></div>` : "";
        const hand = typeof handoffSelBtn === "function" ? handoffSelBtn() : "";
        return `<div class="p2f-xselbar" role="region" aria-label="Selection" data-testid="x-selbar">${confirm}<div class="p2f-xselrow"><strong data-testid="x-sel-count">${s.xAll ? `All ${esc(num(n))} matching` : esc(num(n))} change${n === 1 ? "" : "s"} selected</strong><span class="sp"></span><button class="slls-p2f-btn primary" data-x-decide ${busyAttr()} data-testid="x-decide">Decide\u2026</button><button class="slls-p2f-btn" data-x-bulk="defer" ${busyAttr()}>Later</button><button class="slls-p2f-btn" data-x-skip aria-expanded="${!!s.xSkip}">Skip\u2026</button><button class="slls-p2f-btn" data-x-assign aria-expanded="${!!s.xAssign}" data-testid="x-assign">Assign\u2026</button><button class="slls-p2f-btn" data-x-ask data-testid="x-ask">Ask someone\u2026</button><button class="slls-p2f-btn" data-x-rule data-testid="x-rule" ${busyAttr()}>Make a rule from this filter</button>${hand}<button class="slls-p2f-link" data-x-clear>Clear</button></div>${assign}${skip}</div>`;
    }
    function xDecideHtml() {
        if (!s.xDecide) return "";
        const d = objView().decide || {};
        const n = xSelCount();
        const ready = d.seq === s.xOptSeq && !d.error;
        const opts = [];
        if (ready && d.recommended) opts.push(["recommend", `Use the recommendation`, `${num(d.recommended)} of ${num(d.count)} have one`]);
        (ready ? d.decisions || [] : []).forEach((x, i) => { if (x.options && x.options.length) x.options.slice(0, 6).forEach(([v, l], j) => opts.push([`set:${i}:${j}`, `${x.label || label(x.aspect)}: ${l || v}`, `For all ${num(d.count)} that ask this`])); });
        opts.push(["defer", "Keep for later", "Out of the plan until reopened"], ["exclude", "Skip", "Needs a reason"], ["reopen", "Bring back", "Reopen Later or Skipped changes"]);
        const sel = s.xDecideOpt || opts[0][0];
        const radios = opts.map(([k, t, sub]) => `<label class="p2f-xopt${sel === k ? " on" : ""}"><input type="radio" name="x-decide" value="${esc(k)}" data-x-decide-opt ${sel === k ? "checked" : ""}><span><b>${esc(t)}</b><small>${esc(sub)}</small></span></label>`).join("");
        const outs = ready ? Object.entries(d.outcomes || {}).map(([k, m]) => `${outcomeChip(k)} <span class="slls-p2f-muted">${esc(num(m))}</span>`).join(" ") : K.skeleton(1);
        const reason = sel === "exclude" ? `<input class="slls-p2f-input" data-x-skip-reason placeholder="Why skip them?" aria-label="Reason to skip" value="${esc(s.bulkReason || "")}">` : "";
        const remember = sel !== "reopen" ? `<label class="slls-p2f-check"><input type="checkbox" data-x-remember ${s.xRemember ? "checked" : ""}><span>Remember this as a rule for matching changes</span></label>` : "";
        return `<div class="gl-scrim" data-x-decide-scrim><div class="gl-askmodal p2f-xdecide" role="dialog" aria-modal="true" aria-label="Decide ${esc(num(n))} changes" data-testid="x-decide-modal"><div class="p2f-xdecide-h"><h3>Decide ${esc(num(n))} change${n === 1 ? "" : "s"}</h3><div class="p2f-xdecide-outs">${outs}</div></div><div class="p2f-xopts" role="radiogroup" aria-label="Decision">${radios}</div>${reason}${remember}<div class="p2f-xdecide-f"><button class="slls-p2f-btn" data-x-decide-cancel>Cancel</button><button class="slls-p2f-btn primary" data-x-decide-apply ${ready ? busyAttr() : "disabled"} data-testid="x-decide-apply">Apply to ${esc(num(n))}</button></div></div></div>`;
    }
    function planExploreHtml() {
        const v = objView(), p = v.params || {};
        if (!p.lens || !v.xtree) {
            if (s.objAsked !== "explore") { s.objAsked = "explore"; setTimeout(() => bgDispatch("objects", xParams()), 0); }
            return `<div class="gl-modebar">${xBarHtml()}</div>` + K.skeleton(6);
        }
        // A saved view (or another entry point) sets the lens, node and rows.
        s.xLens = p.lens;
        s.xNode = (p.lens === "source" ? p.src : p.lens === "destination" ? p.dest : p.ckind) || "";
        s.xStype = p.stype || "";
        const stypeLine = s.xStype ? `<p class="p2f-xpresetline" data-testid="x-stype">${I.info} Only ${esc(label(s.xStype))} items, from Verify \u203a Coverage \u00b7 <button class="slls-p2f-link" data-x-stype-clear>Show every source type</button></p>` : "";
        const forced = (p.lens === "source" && ["@gov", "@other"].includes(s.xNode)) || (p.lens === "concept" && !!s.xNode && (s.xNode === "kept" || !X_ITEM_CONCEPTS.includes(s.xNode)));
        if (!forced) s.xRows = p.mode === "changes" ? "changes" : "items";
        const total = v.rows_total || 0, page = v.page || 25, offset = v.offset || 0, first = total ? offset + 1 : 0, last = Math.min(total, offset + page);
        const unit = p.mode === "changes" ? "changes" : p.mode === "concepts" ? "concepts" : "items";
        const pager = `<button class="slls-p2f-btn" data-obj-page="${offset - page}" ${offset ? "" : "disabled"}>Previous</button><button class="slls-p2f-btn" data-obj-page="${offset + page}" ${last < total ? "" : "disabled"}>Next</button>`;
        const range = `<span class="slls-p2f-muted" data-testid="plan-range">${esc(num(first))}\u2013${esc(num(last))} of ${esc(num(total))} ${unit}${p.mode === "objects" && v.changes_total != null ? ` \u00b7 ${esc(num(v.changes_total))} changes` : ""}</span>`;
        const tools = `<div class="slls-p2f-toolbar gl-objtools"><div class="slls-p2f-search">${I.search}<input class="slls-p2f-input" data-obj-search placeholder="Find by name (press Enter)" aria-label="Search" value="${esc(p.query || "")}"></div><span class="sp"></span>${range}${pager}<button class="slls-p2f-btn" data-export="objects" ${total ? busyAttr() : "disabled"} title="This list as CSV">${I.download}<span>Export CSV</span></button></div>`;
        const filters = p.mode === "concepts" ? "" : planFiltersHtml(v);
        const foot = total > page ? `<div class="p2f-pagerfoot"><div class="slls-p2f-toolbar">${range}${pager}</div></div>` : "";
        const det = detailHtml();
        const where = s.xWhere ? `<div class="p2f-where-full" data-testid="plan-where-sources">${whereHtml()}</div>` : "";
        return `<div class="gl-modebar">${xBarHtml()}</div><div class="gl-objwrap p2f-plan p2f-explore with-tree ${det ? "with-detail" : ""}" data-testid="plan-explore">${xTreeHtml(v)}<div class="gl-objmain">${stypeLine}${planContextHtml()}${xCardHtml(v)}${where}${tools}${filters}${xSelHeadHtml(v)}${xListHtml(v)}${foot}${xSelBarHtml()}</div>${det}</div>${xDecideHtml()}${pickerHtml()}`;
    }
    function wlAdvance() { s.wlConfirm = null; s.wlExcl = false; }
    function drawDecide() {
        drawDecideMain();
        mountInspPickers(pane("decide"));
        // Below 1240px the inspector opens right under the row that was clicked (a sheet
        // above the list could be far out of view), and takes focus once per change.
        const insp = pane("decide").querySelector(".p2f-plan .p2f-insp");
        if (insp && pane("decide").clientWidth > 1240) {
            insp.tabIndex = -1;
            const gone = !document.activeElement || document.activeElement === document.body || !root.contains(document.activeElement);
            if (s.inspShown !== s.detailOp) { s.inspShown = s.detailOp; insp.focus({ preventScroll: true }); } else if (gone) insp.focus({ preventScroll: true });
        } else if (insp && pane("decide").clientWidth && pane("decide").clientWidth <= 1240) {
            const row = pane("decide").querySelector(".p2f-plan .gl-orow.on");
            if (row) { row.after(insp); insp.closest(".p2f-plan").classList.add("insp-inline"); }
            insp.tabIndex = -1;
            const lost = !document.activeElement || document.activeElement === document.body || !root.contains(document.activeElement);
            if (s.inspShown !== s.detailOp) {
                s.inspShown = s.detailOp;
                if (insp.scrollIntoView) insp.scrollIntoView({ block: "start" });
                insp.focus({ preventScroll: true });
            } else if (lost) insp.focus({ preventScroll: true });
        }
        if (s.askTarget && s.tab !== "execute") pane("decide").insertAdjacentHTML("beforeend", askModalHtml());
    }
    function drawDecideMain() {
        const box = pane("decide");
        const dv = decideView();
        // Rules and their saved impact are already published with Overview. Only
        // per-rule reach needs the full plan; do not gate the document on it.
        if (dtab() === "policy" && connected()) { s.dtab = "policy"; box.innerHTML = decideHead(dv) + policyHtml(); return; }
        const question = dtab() === "worklist";
        const inPolicy = ["byrule", "rules"].includes(dtab());
        if (needPlan(box, question ? "Open decisions" : inPolicy ? "Policy" : "Plan", question ? "Make the decisions that rules cannot settle." : inPolicy ? "See what each rule decides, and your exceptions." : "Where your changes land in Fabric.")) return;
        if (dtab() === "where") { s.dtab = "all"; s.xLens = "destination"; s.xNode = ""; s.xWhere = true; s.allMode = "changes"; s.objAsked = null; }
        s.where = false;
        const conns0 = `<datalist id="slls-p2f-connections">${(model.get("connections") || []).map((c) => `<option value="${esc(c.id)}" label="${esc(`${c.name || ""} (${c.type || ""})`)}">`).join("")}</datalist><datalist id="slls-p2f-until">${(((dv.facets || {}).wave || []).filter(([v]) => v && v !== "__none")).map(([v]) => `<option value="${esc(v)}">`).join("")}</datalist>`;
        // Once shown, Policy stays the view until the person leaves it (adopting ends the first visit).
        if (dtab() === "byrule") { s.dtab = "all"; s.allMode = "changes"; bgDispatch("objects", { mode: "changes", group: "rule" }); }
        if (dtab() === "worklist") { box.innerHTML = conns0 + decideHead(dv) + questionsWhy() + worklistHtml(dv); return; }
        if (dtab() === "rules") { s.dtab = "all"; s.allMode = "changes"; }
        if (planMode() !== "ops") {
            if (s.planDraft && s.polDirty) { box.innerHTML = conns0 + decideHead(dv) + `<div class="gl-objwrap p2f-plan"><div class="gl-objmain">${draftPreviewHtml()}</div></div>`; return; }
            box.innerHTML = conns0 + decideHead(dv) + planExploreHtml();
            return;
        }
        const dp = Object.assign({}, dv.params || {}, s.pendingScope || {});
        const q = dp.rule && !dp.queue ? "" : dp.queue || "needs";
        let main;
        // A suggested rule being accepted is previewed above the suggestions (AC-73.7).
        if (s.where) { main = whereHtml(); }
        else if (q === "suggestions") main = (dv.rule_preview ? rulesHtml({ rule_preview: dv.rule_preview }) : "") + suggestionsHtml();
        else if (q === "matching") main = matchingHtml();
        else {
            const confirm = s.confirm ? banner("", I.alert, `${esc(s.confirm.text)} <button class="slls-p2f-btn primary" data-confirm ${busyAttr()}>Confirm</button> <button class="slls-p2f-btn" data-confirm-cancel>Cancel</button>`) : "";
            main = confirm + rulesHtml(dv) + bulkBar() + facetBar(dv) + groupsHtml();
        }
        const detail = detailHtml();
        const waves = ((dv.facets || {}).wave || []).filter(([v]) => v && v !== "__none");
        const conns = `<datalist id="slls-p2f-until">${waves.map(([v]) => `<option value="${esc(v)}">`).join("")}</datalist><datalist id="slls-p2f-connections">${(model.get("connections") || []).map((c) => `<option value="${esc(c.id)}" label="${esc(`${c.name || ""} (${c.type || ""})`)}">`).join("")}</datalist>`;
        const preset = (X_PRESETS.find(([k]) => k === q) || [q, (QUEUES.find(([k]) => k === q) || [q, q])[1]])[1];
        const back = `<div class="p2f-viewline p2f-xpresetline" data-testid="x-preset-line">${I.workflow}<span>Saved view: <b>${esc(preset)}</b> \u00b7 change the decision for many changes at once, including ones your rules already decided.</span><button class="slls-p2f-link" data-x-back data-testid="x-back">\u2190 Back to Explore</button></div>`;
        box.innerHTML = conns + decideHead(dv) + `<div class="gl-modebar">${xBarHtml()}</div>` + back + `<div class="slls-p2f-decide ${detail ? "with-detail" : ""}">${decideRail(dv.queues || {}, q)}<div class="slls-p2f-decide-main">${main}</div>${detail}</div>`;
    }
    function drawExecute() {
        const box = pane("execute");
        if (needPlan(box, "Run", "Approve the exact changes you reviewed, then run them.")) return;
        const st = stats();
        const ready = st.ready || 0, approved = st.approved || 0, stale = st.stale || 0, earlier = st.earlier || 0, done = st.applied || 0;
        const ex = model.get("execution") || {};
        // Running from the click until the notebook has published the run's results.
        const running = (!!ex.running && !s.paused) || ((!!model.get("busy") || !!s.pending) && EXECUTE_ACTIONS.includes(s.lastAction));
        s.readySel = s.readySel || {};
        // One line per change, as in Plan: what moves where, the change, who decided, the outcome.
        // Before \u2192 after and what it requires open in the shared inspector.
        // Plan's one-line rows: what moves where, the change, who decided, the outcome. Before
        // -> after and what it requires open in the shared inspector.
        const REAPPROVE = { earlier: ["Re-approve", "needs", "Approved in an earlier session. A saved approval authorizes nothing by itself: approve it again here."], approved: ["Approved", "done", "Approved in this session; it runs with the next run."], stale: ["Changed", "blocked", "Changed since it was approved: review it, then approve it again."] };
        const reChip = (o) => { const r = REAPPROVE[o.approval]; return r ? `<span class="ui-chip p2f-reap" data-tone="${r[1]}" title="${esc(r[2])}" data-testid="approval-chip">${esc(r[0])}</span>` : ""; };
        const readyRows = viewRows("ready").map((o) => `<div class="gl-orow p2f-rrow${s.detailFrom === "execute" && s.detailOp === o.op_id ? " on" : ""}" role="listitem" data-testid="ready-row"><span class="p2f-rck"><input type="checkbox" data-ready-pick="${esc(o.op_id)}" data-fp="${esc(o.fingerprint)}" data-testid="ready-pick" aria-label="Select ${esc(o.title || o.op_id)}" ${s.readySel[o.op_id] ? "checked" : ""}></span><div class="gl-ocell">${K.ico(gi(srcIcon(o.source)), "", "sm")}<div class="gl-otext"><button type="button" class="slls-p2f-link nm" data-detail="${esc(o.op_id)}" title="${esc(o.source_label || "")}: open before \u2192 after and what it needs">${esc(shortName(o.source_label) || o.title)}</button></div></div><span class="gl-oarr" role="img" aria-label="becomes">${ARROW}</span><div class="gl-ocell">${K.ico(gi(FAB_ICON[o.kind]), "fab", "sm")}<div class="gl-otext"><span class="nm p2f-rdest" title="${esc(o.title || "")}">${esc(o.destination_label || "")}</span></div></div><div class="gl-chips gl-ocur gl-ochg"><span class="gl-tag gl-kind">${esc(kindText(o.kind))}</span></div><div class="gl-by">${decisionChip(o)}</div><div class="gl-oout">${outcomeChip(STATUS_OUTCOME[o.status] || "automatic")}${reChip(o)}</div></div>`);
        const earlierHere = viewRows("ready").filter((o) => o.approval === "earlier").length;
        const progress = approved + done ? `<div class="slls-p2f-progress"><div class="slls-p2f-track"><div class="slls-p2f-fill" style="width:${Math.round(100 * done / (approved + done))}%"></div></div><div class="slls-p2f-progress-label" data-testid="run-total">In total: ${esc(num(done))} applied${approved ? `, ${esc(num(approved))} approved and ${running ? "running\u2026" : "waiting"}` : ""}${running && !approved ? " \u2013 running\u2026" : ""}</div></div>` : "";
        // This run's own outcomes, apart from earlier runs (summed over its batches).
        const rt = ex.run || null;
        const runLine = rt ? (() => {
            const attention = ["pending", "uncertain", "failed"].reduce((n, k) => n + (rt[k] || 0), 0);
            return `<div class="p2f-thisrun" data-testid="run-result" role="status" aria-live="polite"><h4>${running ? "This run so far" : "This run"}</h4><div class="p2f-result-grid">${[[rt.applied || 0, ex.run_kind === "undo" ? "reversed" : "applied", "done"], [rt.blocked || 0, "blocked", "needs"], [attention, "need attention", "manual"]].map(([n,l,t]) => `<div data-tone="${t}" data-run-outcome="${t}"><b>${esc(num(n))}</b> <span>${esc(l)}</span></div>`).join("")}</div></div>`;
        })() : "";
        const toApprove = st.to_approve != null ? st.to_approve : ready;
        const sel = Object.keys(s.readySel).length;
        const qLeft = qOpen(qRows()).length;
        const qLeftChanges = Math.max(wlData().changes || 0, polCounts().left || 0) || qOpen(qRows()).reduce((n, r) => n + (qChanges(r) || 0), 0);
        const sources = st.approval_sources || {};
        // The changes only your rules made ready (each would otherwise be a question): a preview
        // with each rule's changes, how many would be Low confidence on their own, and a typed count for large batches.
        const settledN = pol().adopted ? ((pol().counts || {}).settled || 0) : 0;
        const settledLine = (key) => key === "rules" && settledN ? `<small class="p2f-settled">${esc(num(settledN))} would have been an open decision without your rules \u00b7 <button class="slls-p2f-link" data-pol-approve-open data-testid="approve-policy" ${running ? "disabled" : busyAttr()}>Review and approve them</button></small>` : "";
        const breakdown = `<ul class="p2f-approval-sources" data-testid="run-sources">${[["rules", "By rules"], ["you", "By your decisions"], ["recommendation", "By recommendation"]].map(([key,title]) => {
            const group = sources[key] || {}, count = group.count || 0;
            const ruleNames = (group.rules || []).slice(0, 3).map((r) => `${r.title}: ${num(r.count)}`).join(" \u00b7 ");
            return `<li><div><button class="slls-p2f-link" data-plan-source="${key}">${esc(title)}: <b>${esc(num(count))}</b></button>${ruleNames ? `<small>${esc(ruleNames)}</small>` : ""}${settledLine(key)}</div><button class="slls-p2f-btn" data-approve-source="${key}" ${count && !running ? busyAttr() : "disabled"}>Approve<span class="p2f-sr"> ${esc(title.toLowerCase())}</span></button></li>`;
        }).join("")}</ul>`;
        const kindList = (st.to_approve_kinds || []).map(([k, n]) => `<li><span>${esc(((x) => x.charAt(0).toUpperCase() + x.slice(1))(String(KIND_LABEL[k] || label(k))))}</span><b>${esc(num(n))}</b></li>`).join("");
        const byKind = kindList ? `<details class="p2f-apkinds" data-testid="run-by-kind-box"><summary>By change type</summary><ul class="p2f-apl" data-testid="run-by-kind">${kindList}</ul></details>` : "";
        const attention = [[stale, "changed since approval. Review the current change, then approve it again.", "stale"], [st.drifted || 0, "changed in Fabric. Reassess before deciding what to keep; your edits are not overwritten.", "drifted"], [st.attention || 0, "need a result check. Read the result below, fix the reported access or setup, then reassess.", "attention"]].filter(([n]) => n);
        const attHtml = attention.length ? `<div class="p2f-att" data-testid="run-attention"><h4>Needs attention</h4><ul>${attention.map(([n, text, k]) => `<li data-att="${k}">${I.alert}<b>${esc(num(n))}</b><span>${esc(text)}</span></li>`).join("")}</ul></div>` : "";
        const state = running ? ["Running", "info"] : approved ? ["Approved, not started", "warn"] : done ? ["Done", "ok"] : ["Not started", ""];
        const figs = [["ready", toApprove], ["approved", approved], ["applied", done], ["need attention", stale + (st.drifted || 0) + (st.attention || 0)]];
        const line = `<div class="p2f-runline" data-testid="run-figures">${figs.map(([k, v]) => `<span class="p2f-rfig${v ? "" : " zero"}"><b>${esc(num(v))}</b> ${esc(k)}</span>`).join('<span class="dot" aria-hidden="true">\u00b7</span>')}</div>`;
        const runDetail = s.detailFrom === "execute" ? detailHtml() : "";
        const chooseCard = ready ? `<div data-testid="run-choose">` + card(I.check, "Choose changes to approve", `<p class="slls-p2f-hint">Tick changes (or search, then <button class="slls-p2f-link" data-ready-page data-testid="ready-pick-page">select this page</button>) and approve them: what they depend on is added.</p>` +
                (earlier ? `<p class="p2f-reline" data-testid="reapprove-line">${I.info}<span>${esc(num(earlier))} ${earlier === 1 ? "was" : "were"} approved in an earlier session and need${earlier === 1 ? "s" : ""} approving again.</span>${earlierHere ? `<button class="slls-p2f-link" data-ready-earlier data-testid="ready-pick-earlier">Select the ${esc(num(earlierHere))} on this page</button>` : ""}</p>` : "") +
                pager("ready", true, "Search ready changes") + `<div class="gl-objwrap p2f-plan p2f-readywrap ${runDetail ? "with-detail" : ""}"><div class="gl-objmain p2f-readylist"><div class="gl-olist p2f-rlist" role="list" aria-label="Changes ready to approve"><div class="gl-ohead p2f-rrow" aria-hidden="true"><span></span><span>From Purview</span><span></span><span>In Fabric</span><span>Change</span><span>Decided by</span><span>Outcome</span></div>${readyRows.join("") || `<div class="p2f-oempty">${K.empty("search", "No ready change matches", "Clear the search to see them all.")}</div>`}</div>${pagerFoot("ready")}</div>${runDetail}</div>`, sel ? `<button class="slls-p2f-btn primary" data-approve-selected data-testid="approve-selected" ${!running ? busyAttr() : "disabled"}>${I.check}<span>Approve ${esc(num(sel))} selected</span></button>` : `<button class="slls-p2f-btn" data-approve-selected data-testid="approve-selected" disabled title="Tick changes to approve them">Approve selected</button>`) + "</div>"
            : `<button class="slls-p2f-btn" data-approve-selected data-testid="approve-selected" hidden disabled>Approve selected</button>`;
        // Run follows the admin's order of work: approve, run, manual tasks, results (UX v3).
        const hf = (model.get("tasks") || {}).handoff || {};
        const blockedGroups = hf.blocked || [];
        const blockedN = blockedGroups.reduce((n, g) => n + (g.count || 0), 0);
        const manualPage = view("manual"), outPage = view("outcomes");
        const tasksTodo = manualPage.todo != null ? manualPage.todo : manualPage.total || 0;
        const tasksAll = (manualPage.todo || 0) + (manualPage.done || 0) || manualPage.total || 0;
        const attentionN = stale + (st.drifted || 0) + (st.attention || 0);
        const notReady = outPage.not_ready || 0;
        const RUN_TABS = ["approve", "run", "tasks", "results"];
        if (!RUN_TABS.includes(s.runTab)) s.runTab = !toApprove && (approved || running) ? "run" : "approve";
        const steps = [
            ["approve", "Approve", toApprove ? `${num(toApprove)} ready` : approved || done ? "All approved" : "Nothing ready"],
            ["run", "Run", running ? "Running\u2026" : approved ? `${num(approved)} approved` : done ? `${num(done)} applied` : "Nothing approved"],
            ["tasks", "Manual tasks", tasksTodo ? `${num(tasksTodo)} to do` : tasksAll ? "All done" : "None"],
            ["results", "Results", attentionN + notReady ? `${num(attentionN + notReady)} need attention` : st.outcomes ? `${num(st.outcomes)} run` : "Nothing run yet"],
        ];
        const stepper = `<div class="p2f-rstep" role="tablist" aria-label="Run steps" data-testid="run-stepper">${steps.map(([k, title, count], i) => `<button type="button" role="tab" id="p2f-rtab-${k}" aria-selected="${s.runTab === k}" aria-controls="p2f-rpanel" tabindex="${s.runTab === k ? 0 : -1}" data-run-tab="${k}" data-testid="run-tab-${k}"><span class="n" aria-hidden="true">${(k === "approve" && !toApprove && (approved || done)) || (k === "tasks" && tasksAll && !tasksTodo) ? I.check : i + 1}</span><span class="tx"><b>${esc(title)}</b><small>${esc(count)}</small></span></button>`).join('<span class="p2f-rstep-sep" aria-hidden="true"></span>')}</div>`;

        // 1. Approve: one card per decision source, the work that needs someone with write,
        // approve all, by change type, and individual changes.
        const SRC_HINT = { rules: "Your policy's rules decided these.", you: "You decided these yourself.", recommendation: "You accepted the recommendation." };
        const sourceCards = `<div class="p2f-srccards" data-testid="run-sources">${[["rules", "By rules"], ["you", "By your decisions"], ["recommendation", "By recommendation"]].map(([key, title]) => {
            const group = sources[key] || {}, count = group.count || 0;
            const ruleList = (group.rules || []).slice(0, 3).map((r) => `<li><span>${esc(r.title)}</span><b>${esc(num(r.count))}</b></li>`).join("");
            return `<section class="p2f-srccard${count ? "" : " zero"}" data-testid="run-source-${key}"><header><button class="slls-p2f-link" data-plan-source="${key}" title="Open these changes in Plan">${esc(title)}</button><b class="p2f-srcn">${esc(num(count))}</b></header><p class="slls-p2f-muted">${esc(SRC_HINT[key])}</p>${ruleList ? `<ul class="p2f-srcrules">${ruleList}</ul>` : ""}${settledLine(key)}<div class="p2f-srcact"><button class="slls-p2f-btn" data-approve-source="${key}" ${count && !running ? busyAttr() : "disabled"}>${I.check}<span>Approve ${esc(num(count))}</span><span class="p2f-sr"> ${esc(title.toLowerCase())}</span></button></div></section>`;
        }).join("")}</div>`;
        const writersCard = blockedN ? `<div class="p2f-writers" data-testid="run-need-writer">${I.users}<div class="tx"><b>${esc(num(blockedN))} change${blockedN === 1 ? "" : "s"} in ${esc(num(blockedGroups.length))} workspace${blockedGroups.length === 1 ? "" : "s"} need someone with write</b><span class="slls-p2f-muted">They are not in what you approve. Hand them to someone who can write there; they approve and run them under their own identity.</span></div>${typeof handoffWritersBtn === "function" ? handoffWritersBtn() : `<button class="slls-p2f-btn" data-run-writers>Who can write there</button>`}</div>` : "";
        const approveBar = `<div class="slls-p2f-card p2f-apcard" data-testid="run-approve"><div class="p2f-apnum"><b>${esc(num(toApprove))}</b><span>change${toApprove === 1 ? " is" : "s are"} ready to approve${approved ? ` \u00b7 ${esc(num(approved))} approved` : ""}</span></div>
            <div class="p2f-apacts"><button class="slls-p2f-btn primary" data-approve data-testid="approve-ready" ${toApprove && !running ? busyAttr() : "disabled"}>${I.check}<span>Approve all ${esc(num(toApprove))}</span></button><button class="slls-p2f-btn" data-run-choose ${ready ? "" : "disabled"}>Choose individual changes</button>${approved ? `<button class="slls-p2f-btn" data-run-tab="run" data-testid="run-next">Next: run ${esc(num(approved))} approved \u2192</button>` : ""}</div>
            ${qLeft ? `<p class="p2f-fine"><button class="slls-p2f-link" data-plan-questions data-testid="run-open-questions">${esc(num(qLeft))} decision${qLeft === 1 ? "" : "s"} still open</button> (their ${esc(num(qLeftChanges))} change${qLeftChanges === 1 ? "" : "s"} aren't included) \u2192 Plan</p>` : ""}${byKind}
            <p class="p2f-fine">Approval is yours and exact. A later change to a source, destination or plan entry voids it; nothing is written until you run it.</p>${polApproveDialog()}</div>`;
        const approvePanel = sourceCards + writersCard + approveBar + handoffHtml() + chooseCard;

        // 2. Run: waves in dependency order, a pre-run check, then run with live progress.
        const waves = st.waves || [];
        const firstOpen = waves.findIndex((w) => w.approved);
        const waveRows = waves.map((w, i) => {
            const state = w.approved ? (running && i === firstOpen ? ["Running", "automatic"] : ["Waiting", "later"]) : w.attention ? ["Needs attention", "needs"] : ["Done", "done"];
            return `<li data-testid="run-wave" data-wave="${esc(w.key)}"><span class="n">${i + 1}</span><b>${esc(w.title)}</b><span class="slls-p2f-muted">${[w.approved ? `${num(w.approved)} approved` : "", w.applied ? `${num(w.applied)} applied` : "", w.attention ? `${num(w.attention)} need attention` : ""].filter(Boolean).map(esc).join(" \u00b7 ")}</span><span class="ui-chip" data-tone="${state[1]}">${esc(state[0])}</span></li>`;
        }).join("");
        const wavesCard = card(I.workflow, "Waves", `<p class="slls-p2f-hint">Approved changes run in dependency order: structure, then landing, then metadata, then access.</p>${waveRows ? `<ol class="p2f-waves">${waveRows}</ol>` : K.empty("play", "Nothing approved yet", "Approve changes first; they appear here by wave.")}`);
        const pf = model.get("preflight") || {};
        const deniedN = (pf.checks || []).filter((x) => x.result === "denied").length;
        const needConn = st.needs_connection || 0;
        const checks = [
            ["Permissions", deniedN || blockedN ? "needs" : pf.checks ? "done" : "manual",
                deniedN ? `${num(deniedN)} permission check${deniedN === 1 ? "" : "s"} need access` : blockedN ? `${num(blockedN)} change${blockedN === 1 ? "" : "s"} need someone with write` : pf.checks ? "You can write where your approved changes land" : "Not checked yet",
                deniedN ? `<button class="slls-p2f-link" data-home-go="connect">Review permissions</button>` : blockedN ? `<button class="slls-p2f-link" data-run-tab="approve">Hand them off</button>` : ""],
            ["Connections", needConn ? "needs" : "done", needConn ? `${num(needConn)} change${needConn === 1 ? "" : "s"} still wait for a Fabric connection` : "Every approved change has its connection",
                needConn ? `<button class="slls-p2f-link" data-plan-questions>Choose connections in Plan</button>` : ""],
            ["Capacity", "manual", "Checked by Fabric when each item is created", ""],
        ];
        const prerun = card(I.shield, "Before you run", `<ul class="p2f-prerun" data-testid="run-prerun">${checks.map(([title, tone, text, fix]) => `<li data-tone="${tone}" data-testid="run-check">${tone === "done" ? I.check : tone === "needs" ? I.alert : I.info}<b>${esc(title)}</b><span>${esc(text)}</span>${fix}</li>`).join("")}</ul>`);
        const pg = model.get("progress") || {};
        if (running && !s.runStart) s.runStart = Date.now();
        if (!running) s.runStart = 0;
        const eta = running && pg.of && pg.done ? Math.max(0, Math.round((Date.now() - s.runStart) / pg.done * (pg.of - pg.done) / 1000)) : null;
        const nowLine = running && (pg.phase || pg.of) ? `<p class="p2f-runnow" data-testid="run-now">${I.sync}<span>${esc(pg.phase || "Running")}${pg.of ? ` \u00b7 ${esc(num(pg.done || 0))} of ${esc(num(pg.of))}` : ""}${eta != null ? ` \u00b7 about ${esc(eta < 90 ? `${eta}s` : `${Math.round(eta / 60)} min`)} left` : ""}</span></p>` : "";
        const execCard = `<div class="slls-p2f-card p2f-excard" data-testid="run-execute"><div class="p2f-aphead"><h3>Run approved changes</h3>${pill(state[0], state[1])}</div><p class="p2f-fine">Changes run in dependency order under your identity. A denied write is never retried as someone else.</p>${progress || `<div class="slls-p2f-progress"><div class="slls-p2f-track"><div class="slls-p2f-fill" style="width:0%"></div></div><div class="slls-p2f-progress-label">Nothing approved yet</div></div>`}${nowLine}${runLine}${rt && !running ? `<p class="p2f-fine"><button class="slls-p2f-link" data-run-tab="results" data-testid="run-see-results">See every result \u2192</button></p>` : ""}
            <div class="p2f-apacts"><button class="slls-p2f-btn primary" data-execute ${approved && !running ? busyAttr() : "disabled"}>${I.play}<span>Run ${approved ? `${esc(num(approved))} approved` : "approved"}</span></button><button class="slls-p2f-btn" data-pause ${running ? "" : "disabled"}>Pause</button><button class="slls-p2f-btn" data-cancel ${approved || running ? "" : "disabled"}>Cancel</button></div>${attHtml}</div>`;
        const organize = `<details class="p2f-organize" data-testid="run-organize" data-organize ${s.orgOpen ? "open" : ""}><summary><span>${I.users}<b>Organize</b><span class="slls-p2f-muted">waves, assignees and priorities</span></span></summary><div data-organize-body></div></details>`;
        const runPanel = `<div class="p2f-rungrid">${execCard}<div>${prerun}${wavesCard}</div></div>` + organize;

        // 3. Manual tasks, with To do / Done / Mine filters.
        const tasksPanel = guidedTasksCard() || K.empty("check", "No manual tasks", "Nothing in this plan needs setup by hand.");

        // 4. Results: one row per change that ran, its landing, and what to do next.
        const LANDING = { ready: ["Ready", "done"], not_ready: ["Not ready", "needs"], unchecked: ["Not checked", "later"] };
        const resRows = viewRows("outcomes").map((o) => {
            const l = LANDING[o.landing];
            const act = ["failed", "blocked", "uncertain", "pending"].includes(o.outcome) ? `<button class="slls-p2f-link" data-detail="${esc(o.op_id)}">Fix in Plan</button>` : o.outcome === "applied" ? `<button class="slls-p2f-link" data-home-go="history" title="Undo is in History">Undo</button>` : "";
            return `<tr data-testid="result-row"><td>${objLine(o)}<div class="slls-p2f-muted">${esc(KIND_LABEL[o.kind] || o.kind)}</div></td><td>${pill(label(o.outcome), OUTCOME_CLASS[o.outcome])}</td><td>${l ? `<span class="ui-chip" data-tone="${l[1]}" data-testid="result-landing">${esc(l[0])}</span>` : '<span class="slls-p2f-muted">\u2013</span>'}</td><td>${esc(o.outcome_detail)}</td><td><span class="p2f-result-actor" title="${esc(o.outcome_actor)}">${esc(o.outcome_actor)}</span></td><td>${timeTag(o.outcome_at)}</td><td>${act}</td></tr>`;
        });
        const resFilter = (outPage.params || {}).landing || "";
        const resChips = `<div class="p2f-fchips" role="group" aria-label="Show results">${[["", "All results"], ["not_ready", `Created but not ready (${num(notReady)})`]].map(([v, t]) => `<button class="slls-p2f-chip ${resFilter === v ? "on" : ""}" aria-pressed="${resFilter === v}" data-run-results="${v}" data-testid="results-filter-${v || "all"}">${esc(t)}</button>`).join("")}</div>`;
        const resultsPanel = runLine + card(I.history, "Results", resChips + (st.outcomes ? pager("outcomes", true, "Search results") : "") + `<div class="p2f-restable">${table(["Change", "Outcome", "Landing", "Detail", "Actor", "When", "Next"], resRows, resFilter ? "Every created item is ready, or readiness has not been checked." : "Nothing has run yet.")}</div>` + pagerFoot("outcomes"), `<button class="slls-p2f-btn" data-readiness ${busyAttr()}>${I.refresh}<span>Check readiness</span></button>`) + landingReadinessCard(false) + (s.runTab === "results" ? runDetail : "");

        const panels = { approve: approvePanel, run: runPanel, tasks: tasksPanel, results: resultsPanel };
        box.innerHTML = pageHead("Run", "Approve what's ready, run it, finish manual setup, check results.", planButtons()) + line + (s.askTarget && s.tab === "execute" ? askModalHtml() : "") +
            stepper + `<div id="p2f-rpanel" role="tabpanel" aria-labelledby="p2f-rtab-${s.runTab}" data-testid="run-panel-${s.runTab}">${panels[s.runTab]}</div>`;
        const orgEl = box.querySelector("[data-organize]");
        if (orgEl) orgEl.addEventListener("toggle", () => { s.orgOpen = orgEl.open; if (orgEl.open) { if ((view("tasks").params || {}).open) bgDispatch("view", { view: "tasks", open: "" }); drawTasks(); } });
        if (s.orgOpen) drawTasks();
    }
    // Guided work the policy makes tasks: done by hand, then acknowledged (no decision).
    function guidedTasksCard() {
        const page = view("manual");
        const every = (page.todo || 0) + (page.done || 0) || page.total || 0;
        if (!every) return "";
        const show = (page.params || {}).show || "";
        const chips = `<div class="p2f-fchips" role="group" aria-label="Show manual tasks">${[["", `All (${num(every)})`], ["todo", `To do (${num(page.todo || 0)})`], ["done", `Done (${num(page.done || 0)})`], ["mine", `Mine (${num(page.mine || 0)})`]].map(([v, t]) => `<button class="slls-p2f-chip ${show === v ? "on" : ""}" aria-pressed="${show === v}" data-run-manual-show="${v}" data-testid="manual-filter-${v || "all"}">${esc(t)}</button>`).join("")}</div>`;
        const pending = s.runManualConfirm;
        const confirm = pending ? banner("", I.alert, `${esc(pending.text)} <button class="slls-p2f-btn primary" data-run-manual-confirm ${busyAttr()}>Confirm</button> <button class="slls-p2f-btn" data-run-manual-cancel>Cancel</button>`) : "";
        const items = viewRows("manual").map((o) => {
            const done = (o.review || {}).status === "acknowledged";
            const manualOnly = o.kind === "guided_landing";
            const steps = (o.checklist || []).map((x) => `<label class="slls-p2f-check"><input type="checkbox" data-run-manual-step="${esc(o.op_id)}" data-key="${esc(x.key)}" data-testid="run-manual-step" ${x.done ? "checked" : ""} ${busyAttr()}><span>${esc(x.label)}${x.done ? ` <small>Recorded by ${esc(x.by || "you")}</small>` : ""}</span></label>`).join("");
            const owner = o.assigned_actor ? `<small class="p2f-mowner">${ava(o.assigned_actor, "sm")}${esc(o.assigned_actor)}</small>` : "";
            return `<li data-testid="manual-task">${manualOnly ? `<input type="checkbox" data-run-manual="${esc(o.op_id)}" data-testid="run-manual-check" aria-label="Mark ${esc(o.title)} ${done ? "not done" : "done"}" ${done ? "checked" : ""} ${busyAttr()}>` : I.guided}<span class="tx"><b>${esc(o.title)}</b><small>${esc(o.note || (manualOnly ? o.requires : "Complete these prerequisites outside this tool. The migration change still needs its own approval and run."))}</small>${done ? `<small>Recorded by ${esc(o.review.by || "you")} \u00b7 ${esc(ago(o.review.at))}</small>` : ""}${steps ? `<div class="p2f-manual-steps">${steps}</div>` : ""}${owner}</span>${manualOnly ? done ? pill("Acknowledged", "") : `<span class="ui-chip" data-tone="guided">To do</span>` : ""}</li>`;
        }).join("");
        return `<div data-testid="run-guided">${card(I.guided, "Manual tasks", `<p class="slls-p2f-hint">Do the setup outside this tool, then check it off here. Confirming records your acknowledgement only; it creates no Fabric resources and runs no migration changes.</p>${confirm}${chips}${pager("manual", true, "Search manual tasks")}<ul class="p2f-mlist">${items || `<li class="p2f-mempty">${K.empty("check", show === "mine" ? "Nothing assigned to you" : show === "done" ? "Nothing done yet" : "Nothing left to do", "Change the filter to see the other tasks.")}</li>`}</ul>${pagerFoot("manual")}`, `<button class="slls-p2f-btn" data-home-go="decide" data-home-queue="needs" data-home-kind="guided_landing" data-testid="run-guided-open">Open in Plan</button>`)}</div>`;
    }
    // Work handed to someone who can run it (FR-30, FR-44): what was asked of this person,
    // and what this person cannot run, by workspace, with who can.
    const OPEN_TEXT = { connection: "connection", guided: "manual setup", workspace_id: "workspace", lakehouse_id: "lakehouse", representation: "files or tables" };
    function openText(open) {
        return Object.keys(open || {}).map((k) => OPEN_TEXT[k] || label(k).toLowerCase()).join(", ");
    }
    function handoffHtml() {
        const hf = (model.get("tasks") || {}).handoff || {};
        const mine = (hf.for_me || []).map((a) => {
            const todo = a.ready - a.approved;
            const approveBtn = a.ready ? `<button class="slls-p2f-btn primary" data-ask-approve="${esc(a.id)}" data-digest="${esc(a.digest)}" ${todo > 0 ? busyAttr() : "disabled"}>${I.check}<span>${todo > 0 ? `Approve these ${esc(num(a.ready))}` : `${esc(num(a.approved))} approved`}</span></button>` : "";
            const note = a.note ? `<blockquote class="gl-asknote">${esc(a.note)}</blockquote>` : "";
            const notReady = a.total - a.ready - a.applied - (a.decide || 0);
            const decideBtn = a.decide ? `<button class="slls-p2f-btn" data-home-go="decide" data-ask-open data-testid="run-asked-decide">${I.users}<span>Answer ${esc(num(a.decide))}</span></button>` : "";
            return `<div class="gl-askband mine" data-testid="run-asked">${ava(a.by)}<div class="tx"><div><b>${esc(a.by)} asked you to ${a.decide ? "decide what is left, then approve and run" : "approve and run"} ${a.label ? esc(a.label) : `${esc(num(a.total))} operation${a.total === 1 ? "" : "s"}`}</b> <span class="slls-p2f-muted">\u00b7 ${esc(ago(a.at))}</span></div>${note}<div class="slls-p2f-muted">${esc(num(a.ready))} ready for you${a.approved ? `, ${esc(num(a.approved))} approved` : ""}${a.applied ? `, ${esc(num(a.applied))} applied` : ""}${a.decide ? `, ${esc(num(a.decide))} still need${a.decide === 1 ? "s" : ""} your decision (${esc((a.open || []).map((k) => OPEN_TEXT[k] || label(k).toLowerCase()).join(", "))}; under Asked of you in Open decisions)` : ""}${a.held ? `. Also held back: ${esc(a.held)}` : ""}${notReady > 0 ? `, ${esc(num(notReady))} not ready for you yet (see their details)` : ""}. Your approval is your own; Execute approved runs them.</div></div>${decideBtn}${approveBtn}</div>`;
        }).join("");
        const groups = (hf.blocked || []).map((g) => {
            const kinds = Object.entries(g.kinds || {}).map(([k, n]) => `${num(n)} ${(KIND_LABEL[k] || label(k)).toLowerCase()}`).join(", ");
            const writers = g.writers == null ? "" : g.writers.length ? `Can write there: ${g.writers.slice(0, 4).join(", ")}${g.writers.length > 4 ? ` and ${num(g.writers.length - 4)} more` : ""}.` : "Nobody listed on it can write there.";
            const ask = g.request ? `<div class="gl-askband" data-testid="run-waiting">${ava(g.request.to)}<div class="tx"><b>Waiting on ${esc(g.request.to)} to run</b> <span class="slls-p2f-muted">\u00b7 asked ${esc(ago(g.request.at))}${g.request.ran ? ` \u00b7 ${esc(g.request.to)} ran ${esc(num(g.request.ran))} of ${esc(num(g.request.asked))} so far` : ""}</span>${g.request.note ? `<blockquote class="gl-asknote">${esc(g.request.note)}</blockquote>` : ""}</div>${g.request.by_me ? `<button class="slls-p2f-link" data-ask-withdraw="${esc(g.request.id)}" ${busyAttr()}>Withdraw</button>` : ""}</div>`
                : `<button class="slls-p2f-btn primary" data-ask-run="${esc(g.workspace_id)}" data-ws="${esc(g.workspace)}" data-n="${esc(g.count)}" data-testid="run-ask">${I.users}<span>Ask someone\u2026</span></button>`;
            const left = [g.ready ? `${num(g.ready)} ready to run` : "", g.decide ? `${num(g.decide)} still need${g.decide === 1 ? "s" : ""} a decision (${openText(g.open)})` : "", g.waits ? `${num(g.waits)} wait${g.waits === 1 ? "s" : ""} for ${g.decide ? "those" : "other work"}` : ""].filter(Boolean);
            return `<div class="gl-runblock" data-testid="run-blocked"><div class="tx"><b>${esc(num(g.count))} change${g.count === 1 ? "" : "s"} in ${isGuid(g.workspace) ? `<span title="Workspace ID ${esc(g.workspace)}">a workspace you can\u2019t open</span>` : esc(g.workspace)} need${g.count === 1 ? "s" : ""} someone with write</b>${left.length ? `<div data-testid="run-left">${left.map(esc).join(" \u00b7 ")}</div>` : ""}<div class="slls-p2f-muted">You have ${esc(g.role)} there. ${esc(kinds)}. ${esc(writers)}</div></div>${ask}</div>`;
        }).join("");
        return (mine ? `<div data-testid="run-for-me">${card(I.users, "Asked of you", mine)}</div>` : "")
            + (groups ? card(I.alert, "Needs someone who can write there", `<p class="slls-p2f-hint">Your identity cannot write to these workspaces, so their work is not in what you approve. Ask someone who can: they decide anything still open, then approve and run it under their own identity.</p>${groups}`) : "");
    }
    function landingReadinessCard(withButton = true) {
        const landing = model.get("landing") || {};
        const readyRows = (landing.rows || []).map((r) => `<li><div><b>${esc(r.title)}</b><p>${esc(r.detail || "Waiting for Fabric to report readiness.")}</p>${(r.failed_tables || []).length ? `<p class="slls-p2f-note bad">Check failed tables: ${esc(r.failed_tables.join(", "))}</p>` : ""}${r.error ? `<p class="slls-p2f-note bad">${esc(r.error)}</p>` : ""}<small>Checked ${esc(r.checked_at ? ago(r.checked_at) : "not yet")}</small></div>${pill(label(r.state), READINESS_CLASS[r.state])}</li>`).join("");
        return card(I.sync, "Landing readiness", `<p class="slls-p2f-hint">Created does not mean ready. Mirrors must replicate; Tables shortcuts must be discovered by Fabric.</p><ul class="p2f-landing-list">${readyRows || '<li class="slls-p2f-muted">Nothing has landed yet, or readiness has not been checked.</li>'}</ul>`,
            withButton ? `<button class="slls-p2f-btn" data-readiness ${busyAttr()}>${I.refresh}<span>Check readiness</span></button>` : "");
    }
    // ---------------------------------------------------------------- Suggestions from people and AI agents
    const AGENT_NOTE = "An AI agent (Fabric Copilot in this notebook, or a coding agent using Python) can read the inventory and plan and suggest or make changes for your review. Approving and executing stay with you.";
    const INTENT_LABEL = { include: "Include", choice: "Choice", value: "Value", description: "Description", input: "Input", match: "Match", wave: "Wave", priority: "Priority", assign: "Assignment", note: "Note" };
    const pendingReviews = () => { const sg = model.get("suggestions") || {}; return (sg.open_total || 0) + (sg.review_total || 0); };
    const who = (x) => `${esc(x.author || "someone")}${x.agent ? ` <span class="slls-p2f-muted">via ${esc(x.agent)}${x.model ? ` (${esc(x.model)})` : ""}</span>` : x.via === "python" ? ' <span class="slls-p2f-muted">via Python</span>' : ""}`;
    function commentsBlock(op) {
        const list = (op.comments || []).map((c) => `<div class="slls-p2f-note">${who(c)} <span class="slls-p2f-muted">${esc(c.created_at)}</span><div>${esc(c.text)}</div></div>`).join("");
        const n = op.comments_total || 0;
        const more = n > (op.comments || []).length ? `<div class="slls-p2f-muted">The latest ${esc((op.comments || []).length)} of ${esc(n)}.</div>` : "";
        return `<details class="slls-p2f-inline" ${s.openComments === op.op_id ? "open" : ""} data-comments="${esc(op.op_id)}"><summary>Comments (${esc(n)})${op.open_suggestions ? ` \u00b7 ${esc(op.open_suggestions)} open suggestion(s)` : ""}</summary>${more}${list}<div class="slls-p2f-row slls-p2f-inline"><input class="slls-p2f-input" data-comment-input="${esc(op.op_id)}" placeholder="Add a comment" aria-label="Comment"><button class="slls-p2f-btn" data-comment-save="${esc(op.op_id)}" ${busyAttr()}>Add</button></div></details>`;
    }
    function suggestionsHtml() {
        const sg = model.get("suggestions") || {};
        s.sugSelect = s.sugSelect || {};
        const sv = view("suggestions"), sp = sv.params || {};
        const reviews = (sg.review_requests || []).map((r) => banner("", I.info, `<strong>Review requested</strong> by ${who(r)}: ${esc(r.text)} <span class="slls-p2f-muted">${esc(r.created_at)}</span> <button class="slls-p2f-btn" data-review-seen="${esc(r.comment_id)}" ${busyAttr()}>Mark as seen</button>`)).join("");
        const props = (sg.proposals || []).map((p) => `<tr><td><strong>${esc(p.title || "Suggested changes")}</strong><div class="slls-p2f-muted">${esc(p.rationale)}</div>${p.evidence ? `<div class="slls-p2f-muted">Evidence: ${esc(p.evidence)}</div>` : ""}</td><td>${who(p)}</td><td class="num">${esc(num(p.open))}</td><td>${esc(p.created_at)}</td>
            <td><div class="slls-p2f-row"><button class="slls-p2f-btn" data-proposal-accept="${esc(p.proposal_id)}" data-digest="${esc(p.open_digest)}" ${busyAttr()}>${I.check}<span>${p.covers ? `Accept for ${esc(p.covers)}` : `Accept ${esc(num(p.open))}`}</span></button><button class="slls-p2f-btn" data-proposal-reject="${esc(p.proposal_id)}" data-digest="${esc(p.open_digest)}" ${busyAttr()}>Reject ${esc(num(p.open))}</button><button class="slls-p2f-btn" data-proposal-filter="${esc(p.proposal_id)}">Show</button></div></td></tr>`);
        const rows = (sv.rows || []).map((c) => {
            const key = `${c.proposal_id}|${c.change_id}`;
            const notes = [
                c.problem ? `<div class="slls-p2f-note bad">No longer applies: ${esc(c.problem)}</div>` : "",
                c.conflict ? `<div class="slls-p2f-note warn">Another open suggestion changes the same thing; accept only one.</div>` : "",
                c.unchanged ? `<div class="slls-p2f-note">The plan already has this value.</div>` : "",
                c.changed_since && !c.problem && !c.unchanged ? `<div class="slls-p2f-note warn">The plan changed since this was suggested.</div>` : "",
            ].join("");
            return `<tr><td><input type="checkbox" data-sug-select="${esc(key)}" ${s.sugSelect[key] ? "checked" : ""} ${busyAttr()} aria-label="Select suggestion"></td>
                <td><strong>${esc(KIND_LABEL[c.kind] || label(c.kind || "source object"))}</strong><div class="slls-p2f-muted">${esc(c.title)}</div></td>
                <td>${esc(INTENT_LABEL[c.intent] || c.intent)}${c.aspect && c.aspect !== c.intent ? ` <span class="slls-p2f-muted">(${esc(label(c.aspect))})</span>` : ""}</td>
                <td><span class="slls-p2f-muted">${esc(fmt(c.current))}</span> \u2192 <strong>${esc(fmt(c.proposed))}</strong>${notes}</td>
                <td>${esc(c.rationale)}</td><td>${who(c)}</td>
                <td><div class="slls-p2f-row"><button class="slls-p2f-btn" data-sug-accept="${esc(key)}" ${c.problem ? "disabled" : busyAttr()}>${esc(acceptText(c.covers))}</button><button class="slls-p2f-btn" data-sug-reject="${esc(key)}" ${busyAttr()}>Reject</button></div></td></tr>`;
        });
        const selected = Object.keys(s.sugSelect).filter((k) => s.sugSelect[k]);
        const dis = selected.length ? busyAttr() : "disabled";
        const filterNote = sp.proposal_id ? `<span class="slls-p2f-muted">One proposal shown.</span><button class="slls-p2f-btn" data-proposal-filter="">Show all</button>` : "";
        const bulk = `<div class="slls-p2f-toolbar"><button class="slls-p2f-btn" data-sug-accept-selected ${dis}>${I.check}<span>Accept ${esc(selected.length)} selected</span></button><button class="slls-p2f-btn" data-sug-reject-selected ${dis}><span>Reject ${esc(selected.length)} selected</span></button><input class="slls-p2f-input" style="width:16em" data-sug-reason placeholder="Reason for rejecting (optional)" aria-label="Reason for rejecting" value="${esc(s.sugReason || "")}">${filterNote}</div>`;
        return card(I.sync, "Suggestions", `<p class="slls-p2f-hint">${esc(AGENT_NOTE)} Suggested changes wait here until you accept or reject them. An accepted change becomes your decision, recorded with who suggested it; like any change, it voids affected approvals.</p>` + reviews +
                ((sg.proposals || []).length ? table(["Proposal", "From", "Open", "When", ""], props, "") + (sg.proposals_total > (sg.proposals || []).length ? `<p class="slls-p2f-hint">The latest ${esc(num(sg.proposals.length))} of ${esc(num(sg.proposals_total))} proposals are listed; every change is in the list below.</p>` : "") : ""),
                planButtons()) +
            card(I.workflow, "Suggested changes", (sg.open_total ? bulk + pager("suggestions", true, "Search suggestions") : "") +
                table(["", "Operation", "Change", "Now \u2192 suggested", "Why", "From", ""], rows, sg.open_total ? "No suggestions match the search." : "No suggestions are waiting for review.") + pagerFoot("suggestions"));
    }
    // ---------------------------------------------------------------- Tasks, waves and priorities (FR-44, FR-52, FR-53)
    const PRIORITY_CLASS = { critical: "bad", high: "warn", medium: "", low: "" };
    const WAVE_CLASS = { complete: "good", "in progress": "warn", blocked: "bad", "not started": "" };
    const option = (value, text, current) => `<option value="${esc(value)}" ${value === current ? "selected" : ""}>${esc(text)}</option>`;
    // Requests: what others asked of me, and what I asked of others (FR-44).
    const ASK_MODE = { decide: "Decision", review: "Review", run: "Run" };
    function askRow(a, inbox) {
        const who = inbox ? a.by : a.to;
        const what = a.mode === "run" ? `Run ${num(a.ops || 0)} change${a.ops === 1 ? "" : "s"}${a.label ? `: ${a.label}` : ""}` : a.label || "A decision";
        const ans = a.answer;
        const state = a.open ? (inbox ? "" : K.chip("Waiting", "warn")) : K.chip(`${label(ASK_DONE[ans && ans.action] || "answered")}${ans && ans.value_label ? `: ${ans.value_label}` : ""}`, ans && ans.action === "withdrawn" ? "" : "good");
        const open = a.mode === "run" ? `<button class="slls-p2f-btn primary" data-home-go="execute" data-run-tab="approve" data-testid="req-open">Open Run</button>` : a.row ? `<button class="slls-p2f-btn primary" data-wl-go="${esc(a.row)}" data-testid="req-open">${inbox ? "Answer" : "Open"}</button>` : "";
        const acts = inbox ? `${open}<button class="slls-p2f-btn" data-ask-done="${esc(a.id)}" data-testid="req-done" ${busyAttr()}>Mark done</button>` : a.open ? `${open}<button class="slls-p2f-link" data-ask-withdraw="${esc(a.id)}" data-testid="req-withdraw" ${busyAttr()}>Withdraw</button>` : open;
        return `<li class="p2f-req" data-testid="${inbox ? "req-in" : "req-out"}">${ava(who, "sm")}<div class="p2f-req-main"><div class="p2f-req-t"><span class="p2f-req-mode">${esc(ASK_MODE[a.mode] || "Decision")}</span><b>${esc(what)}</b></div><div class="slls-p2f-muted">${inbox ? `From ${esc(a.by)}` : `To ${esc(a.to || "someone")}`} \u00b7 ${esc(ago(a.at))}${a.note ? ` \u00b7 \u201c${esc(a.note)}\u201d` : ""}</div>${!inbox && !a.open && ans && ans.action !== "withdrawn" ? `<div class="slls-p2f-muted" data-testid="req-answer">${esc(answerText(a))} \u00b7 ${esc(ago(ans.at))}</div>` : ""}</div>${state}<div class="p2f-req-acts">${acts}</div></li>`;
    }
    function drawRequests() {
        const box = pane("tasks");
        if (!connected()) { box.innerHTML = `<div class="slls-p2f-empty">Connect to a Purview account first.</div>`; return; }
        const ak = (model.get("home") || {}).asks || {};
        const reading = !(model.get("home") || {}).asks || ak.loading;
        const inbox = ak.inbox || [], outbox = ak.outbox || [];
        const empty = (text) => `<div class="p2f-quiet">${I.check}<span>${esc(text)}</span></div>`;
        const list = (items, inb) => items.length ? `<ul class="p2f-reqs">${items.map((a) => askRow(a, inb)).join("")}</ul>` : "";
        const inCard = card(I.users, `Asked of you${inbox.length ? ` \u00b7 ${num(inbox.length)}` : ""}`, list(inbox, true) || (reading ? K.skeleton(2) : empty("Nothing is waiting for you.")));
        const outCard = card(I.users, `You asked${outbox.length ? ` \u00b7 ${num(outbox.filter((a) => a.open).length)} waiting` : ""}`, list(outbox, false) || (reading ? K.skeleton(2) : `<p class="slls-p2f-hint">Use <b>Ask someone\u2026</b> on an open decision to hand it to a colleague. Their answer is recorded under their name.</p>`));
        const loading = reading ? `<p class="slls-p2f-hint">${I.info} Reading requests\u2026</p>` : "";
        box.innerHTML = `<div data-testid="requests">${pageHead("Requests", "Decisions and runs people asked of you, and what you asked of them.")}${loading}${inCard}${outCard}<p class="p2f-fine">Assigning changes, waves and priorities are in <button class="slls-p2f-link" data-run-organize>Run \u203a Organize</button>.</p></div>`;
    }
    // Run > Organize: assignment, waves and priorities of changes (FR-44, FR-52, FR-53).
    function drawTasks() {
        // Run > Organize and Verify > Outstanding work share this list: draw it on the page shown.
        const box = root.querySelector(`[data-pane="${s.tab === "readiness" ? "readiness" : "execute"}"] [data-organize-body]`) || root.querySelector("[data-organize-body]");
        if (!box) return;
        if (!plan().plan_id) { box.innerHTML = ""; return; }
        const t = model.get("tasks") || {};
        s.taskSelect = s.taskSelect || {};
        s.org = s.org || {};
        const tv = view("tasks");
        const f = Object.assign({ actor: "", scope: "", wave: "", query: "" }, tv.params || {});
        const visible = tv.rows || [];
        const selectedIds = Object.keys(s.taskSelect).filter((k) => s.taskSelect[k]);
        const matchingAll = s.taskAll && s.taskAll.count === tv.total;
        const selectedCount = matchingAll ? tv.total : selectedIds.length;
        const scopes = t.scopes || [];
        const waves = (t.waves || []).filter((w) => w.wave);
        const fresh = t.source_freshness || {};
        const banners =
            (fresh.snapshot_id && !fresh.verified ? banner("", I.alert, `<strong>Source freshness unverified.</strong> Saved inventory from ${esc(fresh.inventoried_at)} by ${esc(fresh.inventoried_by)}. ${esc(fresh.detail)}`) : "") +
            (t.read_only ? banner("error", I.alert, esc(t.read_only)) : "");
        const pageAll = visible.length && visible.every((o) => s.taskSelect[o.op_id]);
        const filters = `<div class="slls-p2f-toolbar">
            <select class="slls-p2f-input" style="width:auto" data-task-filter="actor" aria-label="Filter by assignee">${option("", "Everyone", f.actor)}${option("__mine", "Assigned to me", f.actor)}${option("__none", "Unassigned", f.actor)}${(t.actors || []).map(([key, text]) => option(key, text, f.actor)).join("")}</select>
            <select class="slls-p2f-input" style="width:auto" data-task-filter="scope" aria-label="Filter by scope">${option("", "All scopes", f.scope)}${scopes.map(([id, name]) => option(id, name || id, f.scope)).join("")}</select>
            <select class="slls-p2f-input" style="width:auto" data-task-filter="wave" aria-label="Filter by wave">${option("", "All waves", f.wave)}${option("__none", "No wave", f.wave)}${waves.map((w) => option(w.wave, w.wave, f.wave)).join("")}</select>
            <label class="slls-p2f-check"><input type="checkbox" data-task-select-all ${pageAll && !matchingAll ? "checked" : ""} ${busyAttr()}><span>Select this page</span></label>
            ${tv.total > visible.length ? `<label class="slls-p2f-check"><input type="checkbox" data-task-select-matching ${matchingAll ? "checked" : ""} ${busyAttr()}><span>Select all ${esc(num(tv.total))} matching</span></label>` : ""}
            <span class="slls-p2f-muted">${esc(num(tv.total))} of ${esc(num(stats().total))} changes · ${esc(num(selectedCount))} selected</span></div>`;
        const dis = selectedCount ? busyAttr() : "disabled";
        const people = t.people || [];
        const personNote = (p) => p.type === "Group" ? "group: membership is not checked" : p.type && p.type !== "User" ? String(p.type).toLowerCase() : !p.can_update_state ? `${p.role || "no role"}: can read, cannot approve or run` : p.role || "";
        const picked = people.find((p) => [p.value, p.upn, p.object_id].some((v) => v && String(v).toLowerCase() === String(s.org.actor || "").trim().toLowerCase()));
        const pickHint = !String(s.org.actor || "").trim() ? "" : picked ? `<span class="slls-p2f-muted">${esc(personNote(picked))}</span>` : `<span class="slls-p2f-muted">Not in the people list: matched by name until that person connects.</span>`;
        const org = `<div class="p2f-bulkset${selectedCount ? " on" : ""}"><div class="p2f-bulkset-h">${selectedCount ? `With ${esc(num(selectedCount))} selected` : "Select changes to assign them, put them in a wave or set their priority"}</div><div class="slls-p2f-toolbar">
            <input class="slls-p2f-input" style="width:18em" data-org="actor" list="slls-p2f-people" placeholder="Assignee: type a name or email" aria-label="Assignee" autocomplete="off" value="${esc(s.org.actor)}"><datalist id="slls-p2f-people">${people.map((p) => `<option value="${esc(p.value)}" label="${esc(personNote(p))}">`).join("")}</datalist>
            <select class="slls-p2f-input" style="width:auto" data-org="scope" aria-label="Assigned scope">${option("", "No scope", s.org.scope || "")}${scopes.map(([id, name]) => option(id, name || id, s.org.scope || "")).join("")}</select>
            <button class="slls-p2f-btn" data-org-assign ${dis}>${I.users}<span>Assign</span></button>
            <input class="slls-p2f-input" style="width:9em" data-org="wave" list="slls-p2f-waves" placeholder="Wave name" aria-label="Wave" value="${esc(s.org.wave)}"><datalist id="slls-p2f-waves">${waves.map((w) => `<option value="${esc(w.wave)}">`).join("")}</datalist>
            <button class="slls-p2f-btn" data-org-wave ${dis}><span>Set wave</span></button></div>
            ${pickHint || t.people_problem ? `<div class="slls-p2f-toolbar">${pickHint}${t.people_problem ? `<span class="slls-p2f-muted">${esc(t.people_problem)}</span>` : ""}</div>` : ""}
            <div class="slls-p2f-toolbar">
            <select class="slls-p2f-input" style="width:auto" data-org="level" aria-label="Priority">${option("", "Clear priority", s.org.level || "")}${["critical", "high", "medium", "low"].map((l) => option(l, l, s.org.level || "")).join("")}</select>
            <input class="slls-p2f-input" style="width:12em" data-org="rationale" placeholder="Rationale" aria-label="Rationale" value="${esc(s.org.rationale)}">
            <input class="slls-p2f-input" style="width:12em" data-org="evidence" placeholder="Usage evidence" aria-label="Usage evidence" value="${esc(s.org.evidence)}">
            <input class="slls-p2f-input" style="width:12em" data-org="evidence_source" placeholder="Evidence source" aria-label="Evidence source" value="${esc(s.org.evidence_source)}">
            <button class="slls-p2f-btn" data-org-priority ${dis}><span>Set priority</span></button></div></div>`;
        const rows = visible.map((o) => {
            const waits = (o.waits || []).map((d) => `<div class="slls-p2f-note warn">${esc(d.title)} (${esc(label(d.status))}${d.wave ? `, ${esc(d.wave)}` : ""})</div>`).join("");
            const assigned = o.assigned_actor || o.assigned_scope ? `${o.assigned_actor ? `<span title="${esc(o.assigned_upn || (o.assigned_principal ? "" : "Name only: bound to an identity when this person connects"))}">${esc(o.assigned_actor)}</span>` : ""}${o.assigned_scope ? `<div class="slls-p2f-muted">${esc(o.assigned_scope_name || o.assigned_scope)}</div>` : ""}` : pill("unassigned");
            return `<tr><td><input type="checkbox" data-task-select="${esc(o.op_id)}" ${s.taskSelect[o.op_id] ? "checked" : ""} ${busyAttr()} aria-label="Select ${esc(o.title)}"></td>
                <td class="p2f-orgchange"><strong>${esc(KIND_LABEL[o.kind] || label(o.kind))}</strong><div class="slls-p2f-muted">${esc(o.title)}</div></td><td>${esc(o.scope_name || o.scope)}</td><td>${assigned}</td>
                <td style="white-space:nowrap">${o.wave ? esc(o.wave) : '<span class="slls-p2f-muted">&ndash;</span>'}</td><td>${pill(o.priority || "unknown", PRIORITY_CLASS[o.priority] || "")}${o.priority_note ? `<div class="slls-p2f-muted">${esc(o.priority_note)}</div>` : ""}</td>
                <td>${pill(label(o.outcome === "applied" ? "applied" : o.status), OP_STATUS_CLASS[o.outcome === "applied" ? "applied" : o.status])} ${approvalPill(o)}${(o.blockers || []).slice(0, 2).map((b) => `<div class="slls-p2f-note bad">${esc(b)}</div>`).join("")}</td><td>${waits}</td></tr>`;
        });

        const tasksCard = card(I.users, "Assignments", `<p class="slls-p2f-hint">Assigning grants no access and approves nothing: each person approves their own work, and changing an assignment, wave or priority voids affected approvals.</p>` +
            banners + filters + org + pager("tasks", true, "Search changes") + table(["", "Change", "Scope", "Assigned", "Wave", "Priority", "Status", "Waits for"], rows, "No changes match the filter.") + pagerFoot("tasks") + (t.notice ? `<p class="p2f-fine">${esc(t.notice)}</p>` : ""));
        const waveRows = (t.waves || []).map((w) => {
            const pre = (w.external_prerequisites || []).map((p) => `<div class="slls-p2f-note ${p.done ? "" : "warn"}">${esc(p.title)} (${esc(p.wave || "no wave")}: ${esc(label(p.status))})</div>`).join("") +
                (w.external_total > (w.external_prerequisites || []).length ? `<div class="slls-p2f-muted">and ${esc(num(w.external_total - w.external_prerequisites.length))} more</div>` : "");
            const actions = w.wave ? `<button class="slls-p2f-btn" data-wave-approve="${esc(w.wave)}" ${w.ready ? busyAttr() : "disabled"}>${I.check}<span>Approve ${esc(w.ready)}</span></button> <button class="slls-p2f-btn primary" data-wave-execute="${esc(w.wave)}" ${w.approved_now ? busyAttr() : "disabled"}>${I.play}<span>Run</span></button>` : '<span class="slls-p2f-muted">Not run by a wave</span>';
            return `<tr><td><strong>${esc(w.label)}</strong></td><td class="num">${esc(w.count)}</td><td>${pill(w.priority, PRIORITY_CLASS[w.priority] || "")}</td><td>${pill(w.status, WAVE_CLASS[w.status] || "")}</td>
                <td>${esc(w.ready)} ready, ${esc(w.approved_now)} approved, ${esc(w.done)} done, ${esc(w.blocked)} blocked</td><td>${pre || '<span class="slls-p2f-muted">&ndash;</span>'}</td><td>${actions}</td></tr>`;
        });
        const wavesCard = card(I.workflow, "Waves", `<p class="slls-p2f-hint">Each wave is approved and run on its own; work outside it is left as it is and completed work never repeats.</p>` +
            table(["Wave", "Changes", "Priority", "Status", "Progress", "Prerequisites in other waves", ""], waveRows, "No changes yet."));
        box.innerHTML = tasksCard + wavesCard;
    }
    // ---------------------------------------------------------------- Retirement readiness (FR-51)
    const CONTINUITY_CLASS = { confirmed: "good", not_confirmed: "bad", unverified: "warn", unavailable: "warn", unknown: "", conflict: "bad" };
    // Verify (UX v3): "Can I close this migration?" A verdict line over five gates
    // computed from live state, then Coverage, Outstanding work, Sign-off and Report.
    const SIGNOFF_HOW = {
        labels: ["Open a few migrated items in Fabric and check their sensitivity label and its protection.", "https://learn.microsoft.com/fabric/governance/information-protection"],
        access: ["Review workspace roles and item permissions of the migrated items with the data owners.", "https://learn.microsoft.com/fabric/security/permission-model"],
        dlp: ["Confirm the DLP policies for Fabric cover the migrated data in the Purview portal.", "https://learn.microsoft.com/fabric/governance/data-loss-prevention-overview"],
        audit: ["Confirm Fabric activities reach the audit log and the monitoring the customer relies on.", "https://learn.microsoft.com/fabric/admin/track-user-activities"],
        business_context: ["Check the exported glossary, critical data elements and data products have an owner.", "https://learn.microsoft.com/fabric/governance/domains"],
        consumers: ["List the APIs, reports and integrations that read Purview, and who moves each one.", "https://learn.microsoft.com/fabric/governance/governance-compliance-overview"],
    };
    const SIGNOFF_STATUS = [["confirmed", "Confirmed"], ["not_applicable", "Not applicable"], ["not_confirmed", "Not confirmed"], ["unverified", "Unknown"]];
    const SIGNOFF_TEXT = { confirmed: ["Confirmed", "done"], not_applicable: ["Not applicable", "done"], not_confirmed: ["Not confirmed", "blocked"], unverified: ["Unknown", "later"], unavailable: ["Unavailable", "later"], unknown: ["Unknown", "later"], conflict: ["Conflicting evidence", "blocked"] };
    const VERIFY_TABS = [["coverage", "Coverage"], ["outstanding", "Outstanding work"], ["signoff", "Sign-off"], ["report", "Report"]];
    function copyText(text, done) {
        const fallback = () => { const ta = document.createElement("textarea"); ta.value = text; ta.setAttribute("readonly", ""); ta.style.position = "fixed"; ta.style.opacity = "0"; root.appendChild(ta); ta.select(); try { document.execCommand && document.execCommand("copy"); } catch (e) {} ta.remove(); };
        try { if (navigator.clipboard && navigator.clipboard.writeText) navigator.clipboard.writeText(text).catch(fallback); else fallback(); } catch (e) { fallback(); }
        s.lastCopied = text;
        K.toast(done || "Copied. Paste it into an email or Teams message.");
    }
    function verifyGates() {
        const st = stats(), r = model.get("readiness") || {}, c = model.get("closeout") || {};
        const qLeft = qOpen(qRows()).length;
        const landingNot = ((model.get("landing") || {}).rows || []).filter((x) => x.state !== "ready").length;
        const attention = (st.stale || 0) + (st.drifted || 0) + (st.attention || 0);
        const toRun = (st.to_approve != null ? st.to_approve : st.ready || 0) + (st.approved || 0);
        const handed = typeof handedWaiting === "function" ? handedWaiting() : null;
        const mp = view("manual");
        const todo = mp.todo != null ? mp.todo : (mp.total || 0);
        const cont = r.continuity || [];
        const unsettled = cont.filter((x) => !["confirmed", "not_applicable"].includes(x.status)).length;
        const unver = (c.counts || {}).unverifiable || 0;
        const applied = [toRun ? `${num(toRun)} not run yet` : "", attention ? `${num(attention)} need attention` : "", landingNot ? `${num(landingNot)} created but not ready` : "", handed && handed.count ? `${num(handed.count)} waiting on ${handed.who} (handed off)` : ""].filter(Boolean);
        return [
            { key: "decided", title: "Everything decided", ok: !qLeft, text: qLeft ? `${num(qLeft)} decision${qLeft === 1 ? "" : "s"} still open` : "No open decisions", fix: `<button class="slls-p2f-link" data-plan-questions>Open decisions</button>` },
            { key: "applied", title: "Changes applied and landed", ok: !applied.length, text: applied.length ? applied.join(" \u00b7 ") : `${num(st.applied || 0)} applied, nothing failed or waiting`, fix: `<button class="slls-p2f-link" data-home-go="execute" data-run-tab="results">Run \u203a Results</button>` },
            { key: "manual", title: "Manual setup done", ok: !todo, text: todo ? `${num(todo)} manual task${todo === 1 ? "" : "s"} to do` : "No manual task left", fix: `<button class="slls-p2f-link" data-home-go="execute" data-run-tab="tasks">Run \u203a Manual tasks</button>` },
            { key: "lost", title: "Nothing silently lost", ok: !!c.fingerprint && !c.stale && !unver, text: !c.fingerprint ? "No closeout generated yet" : c.stale ? "The closeout is out of date" : unver ? `${num(unver)} field${unver === 1 ? "" : "s"} can't be verified` : `${num(c.total || 0)} fields accounted for`, fix: `<button class="slls-p2f-link" data-verify-tab="coverage">Coverage</button>` },
            { key: "signoff", title: "Customer sign-off", ok: !!cont.length && !unsettled, text: !r.generated_at ? "Reading the checks\u2026" : unsettled ? `${num(unsettled)} of ${num(cont.length)} checks not confirmed` : "Every check is confirmed or not applicable", fix: `<button class="slls-p2f-link" data-verify-tab="signoff">Sign-off</button>` },
        ];
    }
    function coverageHtml(c) {
        if (!c.fingerprint) return card(I.scan, "Coverage", K.empty("scan", "No closeout yet", "Generate the closeout to account for every populated Purview field."), `<button class="slls-p2f-btn primary" data-closeout ${busyAttr()}>${I.refresh}<span>Generate closeout</span></button>`);
        const groups = c.by_source || [];
        const seg = (g) => CLOSEOUT_OUTCOMES.map(([k, l, t]) => { const n = (g.counts || {})[k] || 0; return n ? `<span class="p2f-covseg" data-tone="${t}" style="flex:${n}" title="${esc(l)}: ${esc(num(n))}"></span>` : ""; }).join("");
        const cell = (g, k, l) => { const n = (g.counts || {})[k] || 0; return n ? `<button class="slls-p2f-link p2f-covn" data-cov-open="${esc(g.key)}" data-cov-concept="${g.concept ? 1 : ""}" title="${esc(l)}: open in Plan \u203a Explore">${esc(num(n))}</button>` : '<span class="slls-p2f-muted">\u2013</span>'; };
        const rows = groups.map((g) => `<tr data-testid="coverage-row"><td><b>${esc(label(g.key))}</b><div class="p2f-covbar" aria-hidden="true">${seg(g)}</div></td>${CLOSEOUT_OUTCOMES.map(([k, l]) => `<td class="num">${cell(g, k, l)}</td>`).join("")}<td class="num">${esc(num(g.total))}</td></tr>`);
        const legend = `<div class="p2f-covlegend">${CLOSEOUT_OUTCOMES.map(([k, l, t]) => `<span><i data-tone="${t}"></i>${esc(l)} <b>${esc(num((c.counts || {})[k] || 0))}</b></span>`).join("")}</div>`;
        const stale = c.stale ? `<div data-testid="closeout-stale" class="p2f-stale" role="status">${I.alert}<div><b>Out of date</b><p>${esc((c.stale_reasons || []).join(", "))}. Generate the closeout again for current numbers.</p></div></div>` : "";
        return card(I.scan, "Coverage", `<p class="slls-p2f-hint">Every populated Purview field, per source: migrated, transformed, kept for later, excluded with a reason, or unverifiable. Select a count to see those items in Plan \u203a Explore.</p>${stale}${legend}` +
            (groups.length ? `<div class="p2f-restable">${table(["Purview source", ...CLOSEOUT_OUTCOMES.map(([, l]) => l), "Fields"], rows, "")}</div>` : `<p class="slls-p2f-hint">Generate the closeout again to see the numbers per source.</p>`),
            `<button class="slls-p2f-btn" data-closeout ${busyAttr()}>${I.refresh}<span>Generate again</span></button>`);
    }
    function outstandingHtml(r) {
        const owners = Object.entries(r.outstanding_by_assignee || {}).sort((a, b) => b[1] - a[1]);
        const f = (view("tasks").params || {});
        const actors = (model.get("tasks") || {}).actors || [];
        const keyOf = (name) => name === "Unassigned" ? "__none" : ((actors.find(([, t]) => t === name) || [])[0] || "");
        const chips = owners.length ? `<div class="p2f-fchips p2f-owners" role="group" aria-label="Filter by owner"><button class="slls-p2f-chip ${!f.actor ? "on" : ""}" aria-pressed="${!f.actor}" data-owner="">Everyone <b>${esc(num(r.outstanding_total || 0))}</b></button>${owners.map(([who, n]) => { const k = keyOf(who); return `<button class="slls-p2f-chip ${k && f.actor === k ? "on" : ""}" aria-pressed="${!!k && f.actor === k}" data-owner="${esc(k)}" data-testid="owner-chip" ${k ? "" : "disabled"}>${ava(who, "sm")}${esc(who)} <b>${esc(num(n))}</b></button>`; }).join("")}</div>` : "";
        const notes = (r.unsettled_tasks || []).map((x) => `<div class="slls-p2f-note warn">Not settled: ${esc(x.title)} (${esc(label(x.status))})</div>`).join("") +
            (r.landing_not_ready || []).map((x) => `<div class="slls-p2f-note warn">Landing not ready: ${esc(x.title)} (${esc(label(x.state))})</div>`).join("");
        return `<div data-testid="verify-outstanding">${r.outstanding_total ? card(I.users, "Outstanding work", `<p class="slls-p2f-hint">What's left, by owner. Select changes to assign them; assigning grants no access and approves nothing.</p>${chips}${notes}`) + `<div class="p2f-organize-inline" data-organize-body></div>` : K.empty("check", "No outstanding work", "Every planned change is done or nothing is left to do.")}</div>`;
    }
    function signoffHtml(r) {
        const cont = r.continuity || [];
        const items = cont.map((c) => {
            const how = SIGNOFF_HOW[c.key] || ["Confirm with the customer.", ""];
            const st = SIGNOFF_TEXT[c.status] || SIGNOFF_TEXT.unknown;
            return `<li class="p2f-sign" data-testid="signoff-check" data-check="${esc(c.key)}"><div class="p2f-sign-h"><b>${esc(c.title)}</b><span class="ui-chip" data-tone="${st[1]}">${esc(st[0])}</span></div>
                <p class="p2f-fine">${c.security ? "Security check \u00b7 " : ""}How to verify: ${esc(how[0])}${how[1] ? ` <a href="${esc(how[1])}" target="_blank" rel="noopener">Docs</a>` : ""}</p>
                ${c.by ? `<p class="p2f-fine">${esc(c.by)} \u00b7 ${esc(ago(c.at))}${c.evidence ? ` \u00b7 ${esc(c.evidence)}` : ""}${c.source ? ` \u00b7 confirmed by ${esc(c.source)}` : ""}</p>` : ""}
                <details class="p2f-more"><summary>Record evidence</summary><div class="p2f-evidence-fields"><label>Status<select class="slls-p2f-input" data-cont-status="${esc(c.key)}" aria-label="Status for ${esc(c.title)}">${option("", "Status\u2026", "")}${SIGNOFF_STATUS.map(([v, t]) => option(v, t, "")).join("")}</select></label>
                <label>Note or link<input class="slls-p2f-input" data-cont-evidence="${esc(c.key)}" placeholder="What was checked, or a link" aria-label="Evidence for ${esc(c.title)}"></label><label>Who confirmed it<input class="slls-p2f-input" data-cont-source="${esc(c.key)}" placeholder="Name or team" aria-label="Who confirmed ${esc(c.title)}"></label><button class="slls-p2f-btn" data-cont-save="${esc(c.key)}" ${busyAttr()}>Save evidence</button></div></details></li>`;
        }).join("");
        return card(I.shield, "Sign-off", `<p class="slls-p2f-hint">The customer confirms what this tool can't test. Without evidence a check stays Unknown.</p><ul class="p2f-continuity-list">${items || K.skeleton(3)}</ul>`,
            `<button class="slls-p2f-btn" data-signoff-copy data-testid="signoff-copy" ${cont.length ? "" : "disabled"}>${I.copy || I.download}<span>Copy request to customer</span></button>`);
    }
    function reportHtml(r, c) {
        const VERDICT = { complete: ["Complete", "done"], accept: ["Waiting for acceptance", "needs"], incomplete: ["Not complete", "blocked"] };
        const past = (c.reports || []).map((x) => { const v = VERDICT[x.verdict] || VERDICT.incomplete; return `<li data-testid="report-row">${I.history}<span><b>${esc(ago(x.at))}</b><small>${esc(x.by || "")} \u00b7 ${esc(num(x.total))} fields</small></span><span class="ui-chip" data-tone="${v[1]}">${esc(v[0])}</span></li>`; }).join("");
        const dl = `<div class="p2f-export-group" role="group" aria-label="Download the checklist"><span>Checklist</span><button class="slls-p2f-btn" data-readiness-download data-testid="readiness-download">${I.download}<span>CSV and JSON</span></button></div>`;
        return closeoutCard() + card(I.download, "Downloads", `<p class="slls-p2f-hint">The checklist holds every outstanding change and customer check; the closeout exports hold keys, outcomes and hashes, never values.</p>${dl}`) +
            card(I.history, "Past reports", past ? `<ul class="p2f-reports">${past}</ul>` : `<p class="slls-p2f-hint">No closeout generated yet.</p>`);
    }
    function drawReadiness() {
        const box = pane("readiness");
        if (!connected()) { box.innerHTML = `<div class="slls-p2f-empty">Connect to a Purview account first.</div>`; return; }
        const r = model.get("readiness") || {};
        const c = model.get("closeout") || {};
        const gates = verifyGates();
        const open = gates.filter((g) => !g.ok).length;
        const verdict = open ? `<b>Not ready to close</b><span>${esc(num(open))} of 5 gates open</span>` : `<b>Ready to close</b><span><button class="slls-p2f-link" data-verify-tab="report" data-testid="verify-generate">Generate closeout report</button></span>`;
        const head = `<div class="p2f-verdict" data-tone="${open ? "needs" : "done"}" data-testid="verify-verdict" role="status">${open ? I.alert : I.check}<div>${verdict}</div><details class="p2f-more p2f-learn"><summary>Learn more</summary><p class="p2f-fine" data-testid="readiness-line">Known outcomes only: this is a verdict on this migration, not on retiring Purview tenant-wide.${r.statement ? ` ${esc(r.statement)}` : ""}</p></details></div>`;
        const gateList = `<ol class="p2f-gates" data-testid="verify-gates">${gates.map((g, i) => `<li data-gate="${g.key}" data-ok="${g.ok}"><span class="n">${g.ok ? I.check : i + 1}</span><div><b>${esc(g.title)}</b><small>${esc(g.text)}</small></div>${g.ok ? "" : g.fix}</li>`).join("")}</ol>`;
        if (!VERIFY_TABS.some(([k]) => k === s.verifyTab)) s.verifyTab = "coverage";
        const tabs = `<div class="p2f-seg p2f-vtabs" role="tablist" aria-label="Verify">${VERIFY_TABS.map(([k, t]) => `<button type="button" role="tab" aria-selected="${s.verifyTab === k}" tabindex="${s.verifyTab === k ? 0 : -1}" data-verify-tab="${k}" data-testid="verify-tab-${k}">${esc(t)}</button>`).join("")}</div>`;
        const refresh = `<button class="slls-p2f-btn" data-readiness-refresh ${busyAttr()}>${I.refresh}<span>${r.generated_at ? "Refresh" : "Build checklist"}</span></button>`;
        const body = s.verifyTab === "coverage" ? coverageHtml(c) + (r.generated_at ? sourceCoverageHtml(r) : "")
            : s.verifyTab === "outstanding" ? (r.generated_at ? outstandingHtml(r) : K.skeleton(4))
            : s.verifyTab === "signoff" ? signoffHtml(r)
            : reportHtml(r, c);
        const focusTab = document.activeElement && box.contains(document.activeElement) && document.activeElement.getAttribute("data-verify-tab");
        box.innerHTML = pageHead("Verify", "Can you close this migration? Check the gates, record the customer's sign-off, then generate the closeout.", refresh) + head + gateList + tabs + `<div role="tabpanel" data-testid="verify-panel-${s.verifyTab}">${body}</div>`;
        if (focusTab) { const b = box.querySelector(`[role="tab"][data-verify-tab="${focusTab}"]`); if (b) b.focus({ preventScroll: true }); }
        if (s.verifyTab === "outstanding" && r.generated_at && r.outstanding_total) {
            if (!(view("tasks").params || {}).open && !s.verifyAsked) { s.verifyAsked = true; bgDispatch("view", { view: "tasks", open: "1" }); }
            drawTasks();
        }
    }
    function sourceCoverageHtml(r) {
        const src = r.source || {};
        const fresh = src.freshness || {};
        const scopes = (src.incomplete_scopes || []).map((x) => `<tr><td>${esc(label(x.experience))}</td><td>${esc(label(x.entity))}</td><td>${pill(label(x.status), EXTRACTION_CLASS[x.status])}</td><td>${esc(x.detail)}</td></tr>`);
        const sourceCard = card(I.scan, "Source coverage", facts([["Inventory complete", src.complete ? "yes" : "no"], ["Saved inventory", fresh.inventoried_at], ["Source access this session", fresh.verified ? "verified" : "unverified"]]) +
            (src.statement ? `<p class="slls-p2f-hint">${esc(src.statement)}</p>` : "") + (scopes.length ? table(["Experience", "Scope", "Outcome", "Detail"], scopes, "") : "") +
            ((r.gaps || []).length ? "" : `<p class="slls-p2f-hint">Every source has a validated Fabric landing path.</p>`) + `<h4>Metadata kept for later</h4>` + table(["Metadata", "Count"], (r.preserved || []).map((c) => `<tr><td>${esc(c.capability)}</td><td class="num">${esc(c.count)}</td></tr>`), "None recorded."));
        const gapsCard = !(r.gaps || []).length ? "" : card(I.alert, "Gaps", table(["Purview source", "Assets", "Critical", "Note"], (r.gaps || []).map((g) => `<tr><td>${esc(g.source)}</td><td class="num">${esc(g.assets)}</td><td>${g.critical ? pill("critical", "bad") : ""}</td><td>${esc(g.note)}</td></tr>`), "No source without a validated Fabric landing path."));
        return `<details class="p2f-more p2f-verify-source"><summary>Source coverage and preserved metadata</summary>${sourceCard}${gapsCard}</details>`;
    }
    // FR-90: the closeout account, its STALE state and the 'migration complete' gate.
    const CLOSEOUT_OUTCOMES = [["migrated", "Migrated", "good"], ["transformed", "Transformed", "good"], ["kept", "Kept in Purview", "warn"], ["unverifiable", "Unverifiable", "bad"], ["intentionally_excluded", "Intentionally excluded", ""]];
    // Outstanding work as people say it, never the engine's kind.
    function workTitle(o) {
        const d = o.destination || o.scope_name || "";
        if (o.kind === "assign_domain_role") return `Administrators of the ${d} domain`;
        if (o.kind === "set_domain_certifiers") return `Certifiers of the ${d} domain`;
        if (o.kind === "set_domain_contributors") return `Contributors to the ${d} domain`;
        if (o.kind === "set_domain_default_label") return `Default sensitivity label of the ${d} domain`;
        if (o.kind === "assign_workspace_role") return `Access to ${d}`;
        return o.title || kindText(o.kind);
    }
    function closeoutCard() {
        const c = model.get("closeout") || {};
        const gen = `<button class="slls-p2f-btn${c.fingerprint ? "" : " primary"}" data-closeout ${busyAttr()}>${I.refresh}<span>${c.fingerprint ? "Generate again" : "Generate closeout"}</span></button>`;
        if (!c.fingerprint) return card(I.check, "Migration closeout", `<p class="slls-p2f-hint">Accounts for every populated Purview field: migrated, transformed, kept, unverifiable or excluded. It reads Fabric again and changes nothing.</p>`, gen);
        const n = c.counts || {};
        const stale = c.stale ? `<div data-testid="closeout-stale" class="p2f-stale" role="status">${I.alert}<div><b>STALE \u00b7 not current evidence</b><p>${esc((c.stale_reasons || []).join(", "))}. Generate the closeout again before accepting or declaring completion.</p></div></div>` : "";
        const checks = (c.checks || []).map((x) => `<li data-closeout-check="${esc(x.key)}">${x.ok ? I.check : I.alert}<span>${esc(x.title)}</span>${pill(x.ok ? "Met" : "Not met", x.ok ? "good" : "warn")}</li>`).join("");
        const acc = c.accepted ? `<p class="slls-p2f-hint">Kept fields accepted by ${esc(c.accepted.actor || "")}, ${esc(c.accepted.at || "")}.</p>` : "";
        const canAccept = !c.stale && !c.accepted && c.fingerprint;
        const accept = canAccept ? `<div class="slls-p2f-row"><input class="slls-p2f-input" data-closeout-note placeholder="Why the kept fields are acceptable (optional)" aria-label="Acceptance note"><button class="slls-p2f-btn primary" style="flex:none" data-closeout-accept="${esc(c.fingerprint)}" ${busyAttr()}>Accept kept fields</button></div>` : "";
        const unread = (c.unread || []).map((m) => `<div class="slls-p2f-note warn">${esc(m)}</div>`).join("") + (c.unread_total > (c.unread || []).length ? `<p class="slls-p2f-hint">${esc(num(c.unread_total - c.unread.length))} more in the export.</p>` : "");
        // Exports never lock each other: a request made while the notebook works waits its turn.
        const exports = ["summary", "full", "html"].map((f) => `<button class="slls-p2f-btn" data-closeout-export="${f}" data-testid="closeout-export-${f}" ${(s.exportsAsked || {})[f] ? 'aria-busy="true"' : ""}>${(s.exportsAsked || {})[f] ? '<span class="slls-p2f-spin" aria-hidden="true"></span>' : ""}${I.download}<span>${f === "summary" ? "Summary CSV" : f === "full" ? "Every field CSV" : "HTML"}</span></button>`).join("");
        return `<div data-testid="closeout-card">` + card(I.check, "Migration closeout", stale +
            `<div class="p2f-closeout-counts">${CLOSEOUT_OUTCOMES.map(([k,l,t]) => `<div data-tone="${t}"><b>${esc(num(n[k] || 0))}</b><span>${esc(l)}</span></div>`).join("")}</div><p class="p2f-fine">${esc(num(c.total || 0))} fields accounted for</p>` +
            `<p class="p2f-gate" data-testid="closeout-gate">${!c.stale && c.complete ? pill("Migration complete", "good") : pill(c.stale ? "STALE" : "Not complete", "warn")} <span>${esc(c.stale ? "Generate again to check the current migration." : c.statement || "")}</span></p>` +
            `<ul class="p2f-closeout-checks">${checks}</ul>` + acc + accept + unread + `<div class="p2f-export-group" role="group" aria-label="Export closeout"><span>Export</span>${exports}</div>`, gen) + `</div>`;
    }    function drawLater() { drawDecide(); drawRequests(); drawExecute(); drawHistory(); }
    const PROVENANCE = { original: ["Original", ""], superseding: ["Superseding", "warn"], undo: ["Undo", "bad"] };
    const statCards = (pairs) => `<div class="slls-p2f-cards">${pairs.map(([k, v]) => `<div class="slls-p2f-stat"><div class="slls-p2f-stat-label">${esc(k)}</div><div class="slls-p2f-stat-value">${esc(v)}</div></div>`).join("")}</div>`;
    function undoRow(op) {
        const notes = [
            ...(op.blockers || []).map((b) => `<div class="slls-p2f-note ${op.status === "manual" ? "warn" : "bad"}">${esc(b)}</div>`),
            ...(op.warnings || []).map((w) => `<div class="slls-p2f-note">${esc(w)}</div>`),
            ...(op.irreversible || []).map((w) => `<div class="slls-p2f-note warn">${esc(w)}</div>`),
            op.note ? `<div class="slls-p2f-note">${esc(op.note)}</div>` : "",
        ].join("");
        const approval = approvalPill(op);
        const outcome = op.outcome ? `<div class="slls-p2f-inline">${pill(label(op.outcome), OUTCOME_CLASS[op.outcome])} <span class="slls-p2f-muted">${esc(op.outcome_detail)}</span></div>` : "";
        return `<tr><td><strong>${esc(KIND_LABEL[op.kind] || label(op.kind))}</strong><div class="slls-p2f-muted">${esc(op.title)}</div></td>
            <td>${esc(op.destination_label)}</td><td><span class="slls-p2f-muted">${esc(fmt(op.before))}</span> \u2192 ${esc(fmt(op.after))}</td>
            <td>${esc(op.requires || "No write")}</td><td>${pill(label(op.status === "ready" ? "reversible" : op.status === "noop" ? "nothing to reverse" : op.status), OP_STATUS_CLASS[op.status])} ${approval}${notes}${opControls(op)}${outcome}</td></tr>`;
    }
    // History (UX v3): Activity (every event, filtered and paged in the notebook) and
    // Applied changes (the undo workbench), with Reassess in the header.
    const HIST_TABS = [["activity", "Activity"], ["applied", "Applied changes"]];
    const ACT_TYPES = [["runs", "Runs", "play"], ["applied", "Changes applied", "check"], ["undo", "Undo", "refresh"], ["policy", "Policy saves", "sliders"], ["decisions", "Decisions", "book"], ["requests", "Requests", "users"], ["connections", "Connections", "link"], ["reads", "Reads and reassess", "scan"], ["other", "Other", "history"]];
    const ACT_OUTCOMES = [["applied", "Applied", "done"], ["failed", "Failed", "blocked"], ["undone", "Undone", "needs"]];
    const ACT_WHEN = [["today", "Today"], ["7d", "7 days"], ["30d", "30 days"], ["all", "All"], ["custom", "Custom"]];
    const histView = () => (s.histTab === "applied" ? "history" : "activity");
    const historyText = (value) => String(value || "").replace(/\b[0-9a-f]{8}-[0-9a-f-]{27,}\b/gi, "a migration item");
    function dayLabel(at) {
        const d = new Date(at);
        if (!at || isNaN(d)) return "Date not recorded";
        const today = new Date(), y = new Date(); y.setDate(today.getDate() - 1);
        const text = d.toLocaleDateString(undefined, { weekday: "short", day: "numeric", month: "short", ...(d.getFullYear() === today.getFullYear() ? {} : { year: "numeric" }) });
        return d.toDateString() === today.toDateString() ? `Today \u00b7 ${text}` : d.toDateString() === y.toDateString() ? `Yesterday \u00b7 ${text}` : text;
    }
    const timeOnly = (at) => { const d = new Date(at); return !at || isNaN(d) ? "" : d.toLocaleTimeString(undefined, { hour: "2-digit", minute: "2-digit" }); };
    function histFilters(name) {
        const v = view(name), p = v.params || {}, act = view("activity");
        const types = String(p.types || "").split(",").filter(Boolean);
        const counts = act.counts || {};
        const typeChips = name !== "activity" ? "" : `<div class="p2f-fchips p2f-htypes" role="group" aria-label="Type" data-testid="act-types"><button class="slls-p2f-chip ${types.length ? "" : "on"}" aria-pressed="${!types.length}" data-h-type="">All types</button>${ACT_TYPES.filter(([k]) => k !== "other" || counts[k] || types.includes(k)).map(([k, l]) => `<button class="slls-p2f-chip ${types.includes(k) ? "on" : ""}" aria-pressed="${types.includes(k)}" data-h-type="${k}" data-testid="act-type-${k}">${esc(l)} <b>${esc(num(counts[k] || 0))}</b></button>`).join("")}</div>`;
        const whoList = act.who || [];
        const who = `<label class="p2f-hf"><span>Who</span><select class="slls-p2f-input" data-h-who data-testid="act-who"><option value="">Anyone</option>${whoList.map(([a, n]) => `<option value="${esc(a)}" ${p.who === a ? "selected" : ""}>${esc(a)} (${esc(num(n))})</option>`).join("")}${p.who && !whoList.some(([a]) => a === p.who) ? `<option value="${esc(p.who)}" selected>${esc(p.who)}</option>` : ""}</select></label>`;
        const when = p.when || "all";
        const whenSeg = `<div class="p2f-seg p2f-hwhen" role="group" aria-label="When">${ACT_WHEN.map(([k, l]) => `<button type="button" aria-pressed="${when === k}" data-h-when="${k}" data-testid="act-when-${k}">${esc(l)}</button>`).join("")}</div>`;
        const custom = when !== "custom" ? "" : `<label class="p2f-hf"><span>From</span><input type="date" class="slls-p2f-input" data-h-since value="${esc(p.since || "")}"></label><label class="p2f-hf"><span>To</span><input type="date" class="slls-p2f-input" data-h-until value="${esc(p.until || "")}"></label>`;
        const oc = name === "activity" ? act.outcomes || {} : null;
        const outcome = `<div class="p2f-fchips" role="group" aria-label="Outcome">${ACT_OUTCOMES.map(([k, l, tone]) => `<button class="slls-p2f-chip ${p.outcome === k ? "on" : ""}" aria-pressed="${p.outcome === k}" data-h-outcome="${k}" data-testid="act-outcome-${k}"><i class="p2f-odot" data-tone="${tone}" aria-hidden="true"></i>${esc(l)}${oc ? ` <b>${esc(num(oc[k] || 0))}</b>` : ""}</button>`).join("")}</div>`;
        const any = p.query || types.length || p.who || when !== "all" || p.outcome;
        const search = `<div class="slls-p2f-search">${I.search}<input class="slls-p2f-input" data-view-search="${name}" placeholder="Search an object, rule or person (press Enter)" aria-label="Search history" value="${esc(p.query || "")}"></div>`;
        const exp = name === "activity" ? `<button class="slls-p2f-btn" data-act-export data-testid="act-export" ${(act.total || 0) ? "" : "disabled"}>${I.download}<span>Export CSV</span></button>` : "";
        return `<div class="p2f-hfilters" data-testid="history-filters"><div class="p2f-hrow">${search}${exp}</div>${typeChips}<div class="p2f-hrow">${who}${whenSeg}${custom}${outcome}${any ? `<button class="slls-p2f-link" data-h-clear data-testid="act-clear">Clear filters</button>` : ""}</div></div>`;
    }
    function activityHtml() {
        const v = view("activity");
        if (v !== s.actLast) {
            s.actLast = v;
            if (!v.offset) s.actRows = v.rows || [];
            else if (v.offset === (s.actRows || []).length) s.actRows = (s.actRows || []).concat(v.rows || []);
        }
        const rows = s.actRows || [];
        if (v.total == null) return `<div aria-busy="true">${K.skeleton(4)}</div>`;
        if (!rows.length) return v.all_total ? K.empty("search", "Nothing matches these filters", "Try another type, person or time range.") : K.empty("history", "No activity yet", "Runs, decisions, policy saves and Purview reads will appear here.");
        const p = v.params || {};
        const open = new Set(String(p.expand || "").split(",").filter(Boolean));
        const byType = Object.fromEntries(ACT_TYPES.map((x) => [x[0], x]));
        const tone = { applied: "done", failed: "blocked", undone: "needs" };
        const days = [];
        rows.forEach((r) => { const k = String(r.at || "").slice(0, 10); const last = days[days.length - 1]; if (last && last.k === k) last.rows.push(r); else days.push({ k, at: r.at, rows: [r] }); });
        const row = (r) => {
            const t = byType[r.type] || byType.other;
            const tally = r.tally || {};
            const runSum = [tally.applied ? `${num(tally.applied)} applied` : "", tally.undone ? `${num(tally.undone)} undone` : "", tally.failed ? `${num(tally.failed)} failed` : ""].filter(Boolean).join(", ") || `${num(r.children)} change${r.children === 1 ? "" : "s"}`;
            const isOpen = open.has(r.id);
            const toggle = r.run && r.children && !v.flat ? `<button class="p2f-act-run" data-act-run="${esc(r.id)}" aria-expanded="${isOpen}" data-testid="act-run" title="${isOpen ? "Hide" : "Show"} the changes in this run">${CHEV(isOpen)}<span>${esc(runSum)}</span></button>` : "";
            const detail = toggle ? "" : historyText(r.detail);
            const oc = r.outcome ? `<span class="ui-chip" data-tone="${tone[r.outcome]}">${esc(label(r.outcome))}</span>` : "";
            const undo = r.undoable ? `<button class="slls-p2f-link" data-undo-one="${esc(r.task_id)}" ${busyAttr()}>Undo\u2026</button>` : "";
            return `<li class="p2f-act${r.child ? " child" : ""}" data-type="${esc(r.type)}" data-testid="act-row"><span class="p2f-act-ic" data-type="${esc(r.type)}" aria-hidden="true">${I[t[2]] || I.history}</span><div class="p2f-act-main"><div class="p2f-act-h"><b>${esc(historyText(r.title))}</b>${toggle}</div>${detail ? `<p>${esc(detail)}</p>` : ""}</div><span class="p2f-act-meta"><span>${esc(r.actor || "Not recorded")}</span><time datetime="${esc(r.at || "")}" title="${esc(r.at || "")}">${esc(timeOnly(r.at))}</time></span><span class="p2f-act-oc">${oc}${undo}</span></li>`;
        };
        const more = rows.length < (v.total || 0) ? `<div class="p2f-act-more"><button class="slls-p2f-btn" data-act-more data-testid="act-more" ${busyAttr()}>Load older</button><span class="slls-p2f-muted">${esc(num(rows.length))} of ${esc(num(v.total))}</span></div>` : `<p class="slls-p2f-muted p2f-act-end">${esc(num(v.total))} event${v.total === 1 ? "" : "s"}${v.flat ? "" : " \u00b7 runs show their changes when opened"}</p>`;
        return `<div data-testid="history-timeline" class="p2f-acts-wrap">${days.map((d) => `<section class="p2f-day"><h4 class="p2f-dayh">${esc(dayLabel(d.at))}</h4><ol class="p2f-acts">${d.rows.map(row).join("")}</ol></section>`).join("")}</div>${more}`;
    }
    function drawHistory() {
        const box = pane("history");
        if (!connected()) { box.innerHTML = `<div class="slls-p2f-empty">Connect to a Purview account first.</div>`; return; }
        s.undoSelect = s.undoSelect || {};
        s.histTab = s.histTab || "activity";
        const h = model.get("history") || {};
        const reading = h.operations_total == null;
        const ra = model.get("reassessment") || {};
        const u = model.get("undo") || {};
        const list = (title, items) => (items || []).length ? `<div class="slls-p2f-note">${esc(title)}: ${esc(items.slice(0, 12).join(", "))}${items.length > 12 ? ` and ${items.length - 12} more` : ""}</div>` : "";
        const titled = (ids) => (ids || []).map((id) => (ra.titles || {})[id] || "A source item");
        const raBody = ra.snapshot_id ? statCards([["Proposed changes", (ra.proposed_changes || []).length], ["New work", (ra.new_work || []).length], ["Superseding", (ra.superseding || []).length], ["Changed in Fabric", (ra.drifted || []).length], ["Source removed", (ra.source_removed || []).length], ["Capability changes", (ra.capability_changes || []).length]]) +
            `<p class="slls-p2f-hint">${esc(ra.message)}</p>` + list("New in Purview", (ra.source || {}).new) + list("Changed in Purview", (ra.source || {}).changed) + list("No longer in Purview (kept in Fabric)", (ra.source || {}).removed) +
            list("Proposed for review", titled(ra.proposed_changes)) + list("Changed in Fabric after the migration (kept)", titled(ra.drifted)) + list("Applied, but no longer planned from the source (kept)", titled(ra.source_removed)) +
            (ra.capability_changes || []).map((c) => `<div class="slls-p2f-note warn">${esc(c.capability)}: ${esc(fmt(c.previous))} \u2192 ${esc(fmt(c.current))}. ${esc(c.note)}</div>`).join("") : "";
        const reassessBtn = `<button class="slls-p2f-btn" data-reassess data-testid="reassess" title="Read Purview and Fabric again. New or changed metadata becomes new work; edits made in Fabric are reported, never overwritten." ${busyAttr()}>${I.sync}<span>Reassess</span></button>`;
        const raCard = ra.snapshot_id ? `<div data-testid="history-reassess">${card(I.sync, "Last reassess", raBody)}</div>` : "";
        const selected = Object.keys(s.undoSelect).filter((k) => s.undoSelect[k]);
        const rows = viewRows("history").map((o) => {
            const [provText, provClass] = PROVENANCE[o.provenance] || [o.provenance, ""];
            const links = [o.link ? `${o.provenance === "undo" ? "Reverses" : "Replaces"} \u201c${o.link_title || "an earlier change"}\u201d` : "", o.superseded_by ? "Replaced by a later change" : "", o.reversed_by ? "Reversed by undo" : ""].filter(Boolean).map((x) => `<div class="slls-p2f-muted">${esc(x)}</div>`).join("");
            return `<tr${o.status === "reversed" ? ' class="gl-undone"' : ""}><td>${o.undoable ? `<input type="checkbox" data-undo-select="${esc(o.task_id)}" ${s.undoSelect[o.task_id] ? "checked" : ""} ${busyAttr()} aria-label="Select ${esc(o.title)} for undo">` : ""}</td>
                <td><strong>${esc(o.title)}</strong><div class="slls-p2f-muted">${esc(KIND_LABEL[o.kind] || label(o.kind))}</div>${links}<details class="p2f-more"><summary>Change details</summary>${pill(provText, provClass)}<p>Before: ${esc(fmt(o.prior))}</p>${o.result_id || o.result_name ? `<p>Result: ${esc(o.result_name || (String(o.title || "").match(/'([^']+)'/) || [])[1] || "Fabric item")}</p>` : ""}</details></td>
                <td>${o.status === "reversed" ? `<span data-testid="history-undone">${pill("Undone", "warn")}</span><div class="slls-p2f-muted">Undo restored the prior value.</div>` : `${pill(label(o.status), OUTCOME_CLASS[o.status])}<div class="slls-p2f-muted">${esc(o.detail)}</div>`}</td><td><span>${esc(o.actor)}</span><div class="slls-p2f-muted">${timeTag(o.at)}</div></td><td>${o.undoable ? `<button class="slls-p2f-btn" data-undo-one="${esc(o.task_id)}" ${busyAttr()}>Undo\u2026</button>` : ""}</td></tr>`;
        });
        const opsCard = card(I.history, "Applied changes", `<p class="slls-p2f-hint">Each change with who made it, the prior value and the result. Tick changes to plan their undo.</p>` +
            (reading ? `<p class="slls-p2f-hint">Reading applied changes\u2026</p>${K.skeleton(3)}` : (h.operations_total ? histFilters("history") + pager("history", false) : "") + `<div class="p2f-history-changes">${table(["", "Change", "Result", "Who and when", ""], rows, h.operations_total ? "No changes match these filters." : "Nothing has run yet.")}</div>${pagerFoot("history")}`),
            `<button class="slls-p2f-btn" data-undo-plan data-testid="undo-plan" ${selected.length ? busyAttr() : "disabled"}>${I.refresh}<span>Plan undo of ${esc(selected.length)} selected</span></button>`);
        const counts = u.counts || {};
        const undoCard = u.plan_id ? card(I.alert, "Undo plan",
            `<p class="slls-p2f-hint">Only changes the migration made, and that nobody changed since, are reversible. Reused resources are never deleted, labels are never weakened, and anything that cannot be verified as safe is left unchanged for manual review.</p>` +
            statCards([["Reversible", num(counts.ready)], ["Blocked", num(counts.blocked)], ["Manual cleanup", num(counts.manual)], ["Nothing to reverse", num(counts.noop)]]) +
            pager("undo", false) + table(["Reversal", "Destination", "Now \u2192 restored", "Requires", "Status"], viewRows("undo").map(undoRow), "No changes selected.") +
            `<h4>Not reversed by undo</h4>` + (u.not_reversed || []).map((n) => `<div class="slls-p2f-note">${esc(n)}</div>`).join("") +
            `<div class="slls-p2f-toolbar"><button class="slls-p2f-btn" data-undo-approve data-testid="undo-approve" ${u.reversible ? busyAttr() : "disabled"}>${I.check}<span>Approve ${esc(num(u.reversible))} reversal(s)</span></button>` +
            `<button class="slls-p2f-btn primary" data-undo-execute data-testid="undo-execute" ${u.approved ? busyAttr() : "disabled"}>${I.play}<span>Run the approved undo</span></button></div>`,
            `<span class="slls-p2f-muted">Undo plan revision ${esc(u.revision)}</span>`) : "";
        const types = String((view("activity").params || {}).types || "").split(",").filter(Boolean);
        const snapList = model.get("snapshots") || [];
        const snaps = snapList.map((x, i) => `<tr><td><span title="${esc(`ID ${x.snapshot_id}`)}">Read ${esc(num(snapList.length - i))}</span></td><td>${timeTag(x.started_at)}</td><td>${pill(label(x.status), x.status === "complete" ? "good" : "warn")}</td><td>${esc(x.actor)}</td><td class="num">${esc(x.objects)}</td></tr>`);
        const readsCard = types.includes("reads") ? card(I.scan, "Purview reads", table(["Read", "Started", "Status", "Actor", "Objects"], snaps, "No reads yet.")) : "";
        const asks = (h.asks || []).map((a) => `<tr><td>${esc(a.label || "")}</td><td>${esc(a.by)} \u2192 ${esc(a.to)}<div class="slls-p2f-muted">${esc(a.mode === "review" ? `review: ${a.value_label || ""}` : a.mode === "run" ? "approve and run" : "decide")}</div></td><td>${a.answer ? `${esc(a.answer.by)} ${esc(ASK_DONE[a.answer.action] || a.answer.action)}${a.answer.value_label ? `: ${esc(a.answer.value_label)}` : ""}<div class="slls-p2f-muted">${timeTag(a.answer.at)}</div>` : pill("waiting", "warn")}</td><td>${timeTag(a.at)}</td></tr>`);
        const asksCard = asks.length && types.includes("requests") ? `<div data-testid="history-asks">${card(I.users, "Requests to decide, review or run", `<p class="slls-p2f-hint">Who asked whom, and who answered. Answers are recorded under the person's own name.</p>` + table(["Decision", "Asked", "Answer", "Asked at"], asks, ""))}</div>` : "";
        const made = h.connections || [];
        const connRows = made.map((r) => `<tr data-testid="history-connection"><td><strong>${esc(r.name)}</strong><div class="slls-p2f-muted">${esc([r.type, r.network, r.credential].filter(Boolean).join(" \u00b7 "))}</div></td><td>${r.for ? esc(r.for) : '<span class="slls-p2f-muted">Not chosen for a change</span>'}${r.chosen ? `<div class="slls-p2f-muted">Chosen for ${esc(num(r.chosen))} decision${r.chosen === 1 ? "" : "s"}</div>` : ""}</td><td><span>${esc(r.actor || "Not recorded")}</span><div class="slls-p2f-muted">${timeTag(r.created_at)}</div></td><td>${r.deleted_at ? `<span data-testid="history-connection-deleted">${pill("Deleted", "warn")}</span>` : s.connUndoArm === r.id ? `<div class="p2f-cc-arm"><span class="slls-p2f-muted">Decisions that chose it go back to what they were.</span><button class="slls-p2f-btn primary" data-conn-undo="${esc(r.id)}" ${busyAttr()} data-testid="history-connection-undo-confirm">Delete from Fabric</button></div>` : `<button class="slls-p2f-btn" data-conn-undo="${esc(r.id)}" ${busyAttr()} data-testid="history-connection-undo">Delete\u2026</button>`}</td></tr>`);
        const connCard = made.length ? `<div data-testid="history-connections">${card(I.link, "Connections you created", `<p class="slls-p2f-hint">Created from this notebook; only these can be deleted here, and only while no decision or applied change uses them. Others who run the plan need access to them. <a href="https://app.fabric.microsoft.com/groups/me/gateways" target="_blank" rel="noopener">Manage users</a></p>` + table(["Connection", "Used for", "Who and when", ""], connRows, ""))}</div>` : "";
        const tabCount = { activity: view("activity").all_total, applied: h.operations_total };
        const tabs = `<div class="p2f-seg p2f-vtabs" role="tablist" aria-label="History">${HIST_TABS.map(([k, t]) => `<button type="button" role="tab" aria-selected="${s.histTab === k}" tabindex="${s.histTab === k ? 0 : -1}" data-hist-tab="${k}" data-testid="hist-tab-${k}">${esc(t)}${tabCount[k] != null ? ` <b>${esc(num(tabCount[k]))}</b>` : ""}</button>`).join("")}</div>`;
        const body = s.histTab === "applied" ? undoCard + opsCard + connCard
            : card(I.history, "Activity", histFilters("activity") + activityHtml()) + raCard + asksCard + readsCard;
        const focusTab = document.activeElement && box.contains(document.activeElement) && document.activeElement.getAttribute("data-hist-tab");
        box.innerHTML = pageHead("History", "Who changed what, when it happened, and the result. Newest first.", reassessBtn) + automaticPlanNotice(model.get("home") || {}) + tabs + `<div role="tabpanel" data-testid="hist-panel-${s.histTab}">${body}</div>`;
        if (focusTab) { const b = box.querySelector(`[role="tab"][data-hist-tab="${focusTab}"]`); if (b) b.focus({ preventScroll: true }); }
    }
    // data-state on [data-testid=status]: pending (sent), busy (running), done or error
    // (the notebook finished request data-seq; data-done-seq is the last one finished).
    function markState() {
        const el = $("[data-status]");
        if (!el) return;
        const d = model.get("done") || {}, busy = !!model.get("busy");
        const finished = s.seq && Number(d.seq) >= s.seq;
        el.dataset.state = !s.seq ? "idle" : finished ? (d.ok ? "done" : "error") : busy ? "busy" : "pending";
        el.dataset.seq = String(s.seq || 0);
        el.dataset.doneSeq = String(d.seq || 0);
        el.dataset.doneAction = d.action || "";
    }
    function drawStatus() {
        markState();
        const st = model.get("status") || {};
        const busy = !!model.get("busy");
        if (busy) s.pending = null;
        if (busy && !s.busySince) s.busySince = Date.now();
        if (!busy) s.busySince = null;
        const waited = s.pending ? Date.now() - s.pending.at : 0;
        if (!s.pending && !busy) headerBusy(null);
        if (s.pending && waited > PENDING_STALL_MS) {
            headerBusy(null);
            $("[data-status]").innerHTML = banner("error", I.alert, `<strong>The notebook has not started this step</strong> (requested <span data-elapsed>${clock(waited)}</span> ago). It may still be finishing another cell, or its session may have stopped (see the session status at the bottom left of the notebook). If the session stopped, run the cell again: saved work, including an interrupted inventory, is kept.`);
            return;
        }
        if (s.pending) {
            if (typeof markWorking === "function") markWorking();
            const what = s.working && s.workingLabel ? `\u201c${esc(s.workingLabel.replace(/\s*\(working\u2026\)$/, ""))}\u201d: ` : "";
            $("[data-status]").innerHTML = `<span class="p2f-sr">${what}${what ? "sent" : "Sent"} to the notebook, waiting for it to start\u2026</span>`;
            headerBusy("Waiting for the notebook", waited);
            return;
        }
        // Busy without a message (e.g. before the first update reaches the browser)
        // still says why the controls are disabled.
        const message = st.message || (busy ? "Working\u2026 the controls are available again when this step finishes." : "");
        const elapsed = busy ? ` <span class="slls-p2f-muted">(<span data-elapsed>${clock(Date.now() - s.busySince)}</span>)</span>` : "";
        const silent = busy && Date.now() - (s.heardAt || Date.now()) > KERNEL_SILENT_MS;
        const unlock = silent ? `<div class="slls-p2f-note warn">No update from the notebook for ${clock(Date.now() - s.heardAt)}. If the notebook shows no cell or step running, the message that ends this step may have been lost. <button class="slls-p2f-btn" data-unlock>Unlock the controls</button></div>` : "";
        if (typeof markWorking === "function") markWorking();
        // The result of the last action is a toast that goes away by itself; only errors,
        // warnings and work in progress stay on the page.
        const passing = message && !busy && st.kind !== "error" && st.kind !== "warning";
        if (passing) {
            // Toast a message once, when it first arrives after something was done in this view.
            const d = model.get("done") || {}, u = s.userReq;
            if (u && Number(d.seq) >= u.seq && !u.doneAt) u.doneAt = Date.now();
            const mine = !!(u && u.doneAt && Date.now() - u.doneAt < 4000);
            if (s.toastedStatus !== message) { s.toastedStatus = message; if (mine && !(s.answerToastAt && Date.now() - s.answerToastAt < 15000)) K.toast(message); }
            $("[data-status]").innerHTML = `<span class="p2f-sr" aria-hidden="true" data-status-last>${esc(message)}</span>` + reviewNotice();
            return;
        }
        if (busy && !silent && st.kind !== "error" && st.kind !== "warning") {
            // Work in progress shows on the clicked control and in the header, so the page
            // does not shift; screen readers still hear the progress.
            $("[data-status]").innerHTML = `<span class="p2f-sr">${esc(message)}</span>`;
            headerBusy(message, Date.now() - s.busySince);
            return;
        }
        headerBusy(null);
        $("[data-status]").innerHTML = (message ? banner(st.kind === "error" ? "error" : st.kind === "warning" ? "warn" : "", st.kind === "error" ? I.alert : I.info, esc(message) + elapsed + unlock) : "") + (busy ? "" : reviewNotice());
    }
    // New review requests and suggestions: a small header indicator on every page,
    // gone once seen or dismissed (remembered in this browser).
    function headerNotice(n) {
        const el = $("[data-hdr-notice]");
        if (!el) return;
        const on = !!(n && n.id) && s.noticeSeen !== n.id;
        el.hidden = !on;
        if (!on) return;
        const k = (n.requests || 0) + (n.suggestions || 0);
        el.dataset.reviewNotice = n.id;
        el.dataset.noticeStep = n.requests && !n.suggestions ? "requests" : "plan";
        el.title = [n.requests ? `${num(n.requests)} new review request${n.requests === 1 ? "" : "s"}` : "", n.suggestions ? `${num(n.suggestions)} new suggestion${n.suggestions === 1 ? "" : "s"}` : ""].filter(Boolean).join(" and ");
        el.innerHTML = `${I.users}<b>${esc(num(k))}</b><span class="p2f-sr">${esc(el.title)}</span>`;
    }
    function headerBusy(text, ms) {
        const el = $("[data-hdr-busy]");
        if (!el) return;
        if (!text) { el.hidden = true; el.innerHTML = ""; return; }
        const short = String(text).replace(/\u2026.*$/, "\u2026");
        el.hidden = false;
        el.title = text;
        el.innerHTML = `<span class="slls-p2f-spin" aria-hidden="true"></span><span class="t">${esc(short.length > 60 ? short.slice(0, 58) + "\u2026" : short)}</span><span class="n" data-elapsed>${clock(ms || 0)}</span>`;
    }
    function reviewNotice() {
        const n = (model.get("suggestions") || {}).notice;
        headerNotice(n);
        if (!n || !n.id || s.noticeSeen === n.id || !["overview", "requests"].includes(curStep())) return "";
        const parts = [];
        if (n.suggestions) parts.push(`${num(n.suggestions)} new suggestion${n.suggestions === 1 ? "" : "s"}${(n.from || []).length ? ` from ${esc((n.from || []).join(", "))}` : ""}`);
        if (n.requests) parts.push(`${num(n.requests)} new review request${n.requests === 1 ? "" : "s"}`);
        return `<div data-testid="review-notice" data-review-notice="${esc(n.id)}">${banner("success", I.sync, `${parts.join(" and ")}. ${n.suggestions ? '<button class="slls-p2f-btn" data-home-go="decide" data-home-queue="suggestions">Show</button>' : '<button class="slls-p2f-btn" data-notice-step="requests">Show</button>'} <button class="slls-p2f-link" data-notice-dismiss>Dismiss</button>`)}</div>`;
    }
    // Elapsed times tick in the browser, so a long step never looks frozen even
    // between progress messages from the notebook.
    s.activeAt = Date.now();
    ["click", "keydown"].forEach((name) => root.addEventListener(name, () => { s.activeAt = Date.now(); }, true));
    root.addEventListener("keydown", (e) => {
        // Run's stepper and Verify's tabs are tab lists: arrows, Home and End move between them.
        const rt = e.target && e.target.closest && e.target.closest('[role="tab"][data-run-tab], [role="tab"][data-verify-tab], [role="tab"][data-hist-tab]');
        if (rt && ["ArrowRight", "ArrowLeft", "Home", "End"].includes(e.key)) {
            const attr = ["data-run-tab", "data-verify-tab", "data-hist-tab"].find((a) => rt.hasAttribute(a));
            const tabs = [...root.querySelectorAll(`[role="tab"][${attr}]`)], i = tabs.indexOf(rt);
            const next = e.key === "Home" ? 0 : e.key === "End" ? tabs.length - 1 : (i + (e.key === "ArrowRight" ? 1 : tabs.length - 1)) % tabs.length;
            const key = tabs[next].getAttribute(attr);
            e.preventDefault(); tabs[next].click();
            const again = root.querySelector(`[role="tab"][${attr}="${key}"]`); if (again) again.focus();
            return;
        }
        if (e.key === "Escape" && s.pickGid) { s.pickGid = null; s.createForm = null; drawDecide(); return; }
        if (e.key === "Escape" && s.qListOpen && e.target.closest && e.target.closest(".p2f-qlist, [data-q-switch]")) { s.qListOpen = false; drawDecide(); const sw = root.querySelector("[data-q-switch]"); if (sw) sw.focus(); return; }
        // Questions in focus mode: 1-9 choose, Enter confirms, J/K move, S later, A ask.
        if (s.tab === "decide" && dtab() === "worklist" && s.qMode !== "list" && !s.pickGid && !e.ctrlKey && !e.metaKey && !e.altKey) {
            const tag = (e.target && e.target.tagName) || "";
            const typing = /^(INPUT|TEXTAREA|SELECT)$/.test(tag) || (e.target && e.target.isContentEditable);
            if (!typing && root.querySelector("[data-testid='wl-card']")) {
                const k = e.key;
                const q = (sel) => root.querySelector(sel);
                let hit = null;
                if (/^[1-9]$/.test(k)) hit = q(`[data-testid='wl-card'] [data-q-key="${k}"]`);
                else if (k === "Enter" && !/^(BUTTON|A|SUMMARY)$/.test(tag)) { const c = q("[data-q-confirm]"); if (c && !c.disabled) hit = c; }
                else if (k === "s" || k === "S") hit = q("[data-testid='wl-card'] [data-wl-skip]");
                else if (k === "a" || k === "A") hit = q("[data-testid='wl-card'] [data-wl-ask]");
                if (hit) { e.preventDefault(); e.stopPropagation(); hit.click(); return; }
            }
        }
        // The picker's columns: arrows move within a column, right opens, left goes back.
        const opt = e.target && e.target.closest ? e.target.closest(".gl-pk .gl-opt") : null;
        if (!opt || !["ArrowDown", "ArrowUp", "ArrowRight", "ArrowLeft", "Home", "End"].includes(e.key)) return;
        e.preventDefault();
        const cols = [...root.querySelectorAll(".gl-pk .gl-col")];
        const col = opt.closest(".gl-col");
        const ci = cols.indexOf(col);
        const opts = [...col.querySelectorAll(".gl-opt")];
        const i = opts.indexOf(opt);
        const focus = (list, b) => { if (!b) return; list.forEach((o) => o.setAttribute("tabindex", "-1")); b.setAttribute("tabindex", "0"); b.focus(); };
        if (e.key === "ArrowDown") focus(opts, opts[i + 1]);
        else if (e.key === "ArrowUp") focus(opts, opts[i - 1]);
        else if (e.key === "Home") focus(opts, opts[0]);
        else if (e.key === "End") focus(opts, opts[opts.length - 1]);
        else if (e.key === "ArrowRight" && ci < cols.length - 1 && opt.getAttribute("aria-disabled") !== "true") { s.pickFocusCol = ci + 1; opt.click(); }
        else if (e.key === "ArrowLeft" && ci > 0) { const prev = [...cols[ci - 1].querySelectorAll(".gl-opt")]; focus(prev, prev.find((o) => o.classList.contains("on")) || prev[0]); }
    });
    // After the picker is drawn: focus the column the keyboard moved to, or the current choice.
    function pickFocus() {
        const cols = [...root.querySelectorAll(".gl-pk .gl-col")];
        if (!cols.length) return;
        if (s.pickFocusCol != null) {
            const col = cols[s.pickFocusCol];
            const target = col && (col.querySelector(".gl-opt.on") || col.querySelector(".gl-opt"));
            if (target) { s.pickFocusCol = null; target.focus(); }
            return;
        }
        if (s.pickFocusInit) {
            // Wait for the notebook's answer: it brings the starting selection.
            if (destPick().gid !== s.pickGid) return;
            s.pickFocusInit = false;
            const on = [...root.querySelectorAll(".gl-pk .gl-opt.on")].pop();
            (on || root.querySelector(".gl-pk [data-pick-search]") || cols[0]).focus();
        }
    }
    const onFocus = () => { if (root.isConnected) pollReviews(); };
    window.addEventListener("focus", onFocus);
    if (typeof document !== "undefined") document.addEventListener("visibilitychange", onFocus);
    const ticker = setInterval(() => {
        if (!root.isConnected) {
            clearInterval(ticker);
            window.removeEventListener("focus", onFocus);
            if (typeof document !== "undefined") document.removeEventListener("visibilitychange", onFocus);
            return;
        }
        if (Date.now() - (s.polledAt || 0) > POLL_EVERY_MS && Date.now() - s.activeAt < POLL_ACTIVE_MS) pollReviews();
        if (s.pending && Date.now() - s.pending.at > PENDING_STALL_MS && !root.querySelector("[data-status] .error")) { drawStatus(); return; }
        if (model.get("busy") && Date.now() - (s.heardAt || Date.now()) > KERNEL_SILENT_MS && !root.querySelector("[data-unlock]")) { drawStatus(); return; }
        const start = s.pending ? s.pending.at : s.busySince;
        if (start) root.querySelectorAll("[data-elapsed]").forEach((el) => { el.textContent = clock(Date.now() - start); });
    }, 1000);
    // What each step shows on the rail: a count (questions, approvals, requests) or a tick.
    function railBadge(step) {
        const h = model.get("home") || {};
        const ak = h.asks || {};
        const st = stats();
        if (step === "connect") return connected() ? ["done", "\u2713", "Connected"] : null;
        if (step === "discover") return (model.get("snapshot") || {}).snapshot_id ? ["done", "\u2713", "Inventory read"] : null;
        if (step === "plan") {
            const pc = pol().adopted ? (pol().counts || {}) : null;
            const n = pc ? decLeft(pc) : (wlData().left || 0);
            return n ? ["attention", num(n), `${num(n)} open decision${n === 1 ? "" : "s"}`] : null;
        }
        if (step === "run") { const n = st.to_approve != null ? st.to_approve : st.ready != null ? st.ready : h.to_approve; return st.approved ? ["", num(st.approved), `${num(st.approved)} approved`] : n ? ["", num(n), `${num(n)} ready to approve`] : null; }
        if (step === "requests") { const nt = (model.get("suggestions") || {}).notice || {}; const n = (ak.for_me || 0) + (ak.run_for_me || 0) + pendingReviews() + (nt.id && s.noticeSeen !== nt.id ? nt.requests || 0 : 0); return n ? ["attention", num(n), `${num(n)} waiting for you`] : null; }
        if (step === "policy" && s.polDirty) return ["attention", "\u2022", "Unsaved changes"];
        return null;
    }
    function drawRail() {
        const ok = connected();
        const cur = curStep();
        const item = ([key, text, icon, , , secondary]) => {
            const b = railBadge(key);
            const off = !["overview", "connect"].includes(key) && !ok;
            return `${secondary && key === "requests" ? '<div class="p2f-rail-div" role="presentation"></div>' : ""}<button type="button" class="p2f-step ${cur === key ? "active" : ""}" data-step="${key}" ${cur === key ? 'aria-current="page"' : ""} ${off ? "disabled" : ""} title="${esc(text)}${b ? ` \u00b7 ${esc(b[2])}` : ""}"><span class="p2f-step-ic">${icon}${b ? `<span class="p2f-step-dot ${b[0]}" aria-hidden="true"></span>` : ""}</span><span class="p2f-step-t">${esc(text)}</span>${b ? `<span class="p2f-step-n ${b[0]}" aria-hidden="true">${esc(b[1])}</span><span class="p2f-sr">, ${esc(b[2])}</span>` : ""}</button>`;
        };
        const c = model.get("connection") || {};
        const foot = ok ? `<div class="p2f-rail-foot" title="${esc(c.purview_account || "")}"><span class="p2f-live" aria-hidden="true"></span><span>${esc(c.purview_account || "Connected")}</span></div>` : "";
        $("[data-rail]").innerHTML = STEPS.map(item).join("") + foot;
        root.querySelectorAll("[data-pane]").forEach((p) => p.classList.toggle("active", p.dataset.pane === s.tab));
        const cp = pane("connect");
        if (cp) cp.dataset.view = s.tab === "connect" ? cur : "";
        if (cp && cur === "connect") { const cb = $("[data-connect-box]"); if (cb && !cb.open) cb.open = true; }
        drawCrumb();
        measure();
        const lhName = c.lakehouse_name || (model.get("form") || {}).lakehouse_name || s.form.lakehouse_name;
        const sub = c.purview_account ? `${c.purview_account} \u2192 ${c.workspace_name || "Fabric"}${lhName ? ` \u00b7 state: ${lhName}` : ""}` : "Plan and move Microsoft Purview governance into Fabric";
        $("[data-subtitle]").textContent = sub;
        const reload = $("[data-reload]");
        reload.classList.toggle("sl-spinning", !!model.get("picker_loading"));
        reload.disabled = !!model.get("picker_loading");
        $("[data-connect]").disabled = !!model.get("busy");
    }
    const drawTabs = drawRail;
    // Only the visible pane is drawn (another is drawn when its tab opens), so a large
    // estate does not redraw every tab on each message from the notebook.
    const PANE_DRAW = { connect: () => drawHome(), inventory: () => drawInventory(), decide: () => drawDecide(), tasks: () => drawRequests(), execute: () => drawExecute(), history: () => drawHistory(), readiness: () => drawReadiness() };
    function inspMoreSync(el) {
        (el ? [el] : [...root.querySelectorAll(".p2f-insp")]).forEach((x) => x.classList.toggle("at-end", x.scrollHeight - x.scrollTop - x.clientHeight < 8));
    }
    root.addEventListener("scroll", (e) => { if (e.target && e.target.classList && e.target.classList.contains("p2f-insp")) inspMoreSync(e.target); }, true);
    if (typeof MutationObserver === "function") {
        let inspQueued = false;
        new MutationObserver(() => { if (inspQueued) return; inspQueued = true; Promise.resolve().then(() => { inspQueued = false; inspMoreSync(); }); }).observe(root, { childList: true, subtree: true });
    }
    function draw() {
        s.drawQueued = false;
        if (!connected() && s.tab !== "connect") s.tab = "connect";
        const restore = keepFocus();
        applyTheme(); drawThemeButton(); drawTabs(); drawStatus(); drawDeviceCode(); drawPickers(); drawAuth();
        drawConnection(); drawPreflight();
        (PANE_DRAW[s.tab] || (() => {}))();
        // Hidden tabs keep no stale copy of their content: it is drawn again when the tab
        // opens, and a selector then matches only what is on screen.
        Object.keys(PANE_DRAW).forEach((key) => {
            if (key === s.tab) return;
            const box = key === "connect" ? $("[data-home]") : pane(key);
            if (box && box.firstChild) box.innerHTML = "";
        });
        K.countUp(root);
        restore();
        markWorking();
    }
    // The clicked button shows that its request is working (a spinner, aria-busy and
    // "Working" for screen readers) until the notebook has finished it; the controls
    // stay locked as before.
    function buttonSelector(b) {
        const attrs = [...b.attributes].filter((x) => x.name.startsWith("data-") && !["data-busy-lock", "data-working"].includes(x.name));
        if (!attrs.length) return null;
        return "button" + attrs.map((x) => `[${x.name}="${String(x.value).replace(/["\\]/g, "\\$&")}"]`).join("");
    }
    function markWorking() {
        const ex = model.get("execution") || {};
        const running = !!ex.running && !s.paused && EXECUTE_ACTIONS.includes(s.workingAction);
        // Done when the notebook published this action's result, even if it is still
        // busy with later work (summaries, other requests).
        const active = running || (!s.workingResult && (!!model.get("busy") || !!s.pending));
        root.querySelectorAll("[data-working]").forEach((b) => {
            if (active && s.working && b.matches(s.working)) return;
            b.removeAttribute("data-working");
            b.removeAttribute("aria-busy");
            b.querySelectorAll(".slls-p2f-spin, .slls-p2f-sr-working").forEach((x) => x.remove());
        });
        if (!active) { s.working = null; return; }
        if (!s.working) return;
        let b = null;
        try { b = root.querySelector(s.working); } catch (e) { b = null; }
        if (!b || b.hasAttribute("data-working")) return;
        b.setAttribute("data-working", "");
        b.setAttribute("aria-busy", "true");
        b.insertAdjacentHTML("afterbegin", '<span class="slls-p2f-spin" aria-hidden="true"></span>');
        b.insertAdjacentHTML("beforeend", '<span class="slls-p2f-sr-working"> (working\u2026)</span>');
    }
    root.addEventListener("click", (event) => {
        const b = event.target.closest && event.target.closest("button[data-busy-lock]");
        if (!b || b.disabled) return;
        const sel = buttonSelector(b);
        s.clicked = sel ? { sel, label: b.textContent.trim(), at: Date.now() } : null;
    }, true);
    // An action's result: the traits it publishes (status comes last).
    ["plan", "undo", "export", "closeout", "connection", "assessment", "done"].forEach((name) => model.on(`change:${name}`, () => {
        if (s.pending) return;
        if (name === "done" || name === "connection" || name === "export" || (name === "plan" && s.workingAction !== "plan")) { s.workingResult = true; s.homeSignIn = false; }
        if (s.workingResult && s.working) markWorking();
    }));
    // Several traits arrive in one message; they are drawn once.
    const LIGHT = new Set(["status", "busy", "progress"]);
    function scheduleDraw(name) {
        s.changed = s.changed || new Set();
        s.changed.add(name);
        if (s.drawQueued) return;
        s.drawQueued = true;
        Promise.resolve().then(() => {
            if (!s.drawQueued) return;
            const changed = s.changed;
            s.changed = new Set();
            // Run is drawn in full: its counts say "running" only while the notebook works.
            const light = [...changed].every((n) => LIGHT.has(n)) && s.tab !== "inventory" && s.tab !== "execute" && !!plan().plan_id;
            if (light) { s.drawQueued = false; drawLight(); } else draw();
        });
    }
    function drawLight() {
        const busy = !!model.get("busy");
        drawStatus();
        root.querySelectorAll("[data-busy-lock]").forEach((b) => { b.disabled = busy; });
        const connect = $("[data-connect]");
        if (connect) connect.disabled = busy;
    }
    // Background publications must not interrupt typing or keyboard destination browsing.
    function keepFocus() {
        const a = document.activeElement;
        const picker = a && root.contains(a) && a.matches(".gl-pk .gl-opt");
        if (!a || !root.contains(a) || (!picker && (!["INPUT", "TEXTAREA"].includes(a.tagName) || ["checkbox", "radio"].includes(a.type)))) return () => {};
        const sel = picker ? buttonSelector(a) : [...a.attributes].filter((x) => x.name.startsWith("data-")).map((x) => `[${x.name}="${String(x.value).replace(/["\\]/g, "\\$&")}"]`).join("");
        if (!sel) return () => {};
        const value = a.value, start = a.selectionStart, end = a.selectionEnd;
        return () => {
            if (a.isConnected) return;
            const b = root.querySelector(sel);
            if (!b) return;
            if (picker) {
                b.closest(".gl-col").querySelectorAll(".gl-opt").forEach((o) => { o.tabIndex = o === b ? 0 : -1; });
                b.focus({ preventScroll: true });
                return;
            }
            b.value = value;
            b.focus();
            try { b.setSelectionRange(start, end); } catch (e) {}
        };
    }
    function measure() {
        // Sticky bars stop below the top stepper on narrow cells (the rail is beside them otherwise).
        const rail = $("[data-rail]");
        const top = rail && root.offsetWidth && root.offsetWidth < 700 ? rail.offsetHeight : 0;
        root.style.setProperty("--slls-p2f-sticky-h", `${top}px`);
    }
    // Entering or leaving full screen (or resizing the notebook) moves the tabs.
    if (typeof ResizeObserver === "function") {
        let raf = 0;
        new ResizeObserver(() => { cancelAnimationFrame(raf); raf = requestAnimationFrame(measure); }).observe(root);
    }
    document.addEventListener("fullscreenchange", () => requestAnimationFrame(measure));
    function drawCrumb() {
        const bar = $("[data-crumbbar]");
        if (!bar) return;
        const n = typeof selectionCount === "function" ? selectionCount() : 0;
        // Only the filters narrowing Plan's list (the step is named by the rail and its heading).
        const parts = [];
        if (s.tab === "decide" && dtab() === "all" && s.allMode === "ops") {
            const dp = (model.get("decide") || {}).params || {};
            if (dp.queue) parts.push(`Queue: ${esc(label(dp.queue))}`);
            if (dp.sub_label) parts.push(esc(dp.sub_label));
            if (dp.reason_label) parts.push(`Blocker: ${esc(dp.reason_label)}`);
            if (dp.rule) parts.push(`Covered by rule: ${esc(dp.rule)} (every queue)`);
        }
        if (n) parts.push(`${esc(num(n))} selected`);
        bar.innerHTML = parts.length ? `<b>Showing</b> ${parts.join(" \u00b7 ")}` : "";
    }
    // The pane a link names, as its step (Decide opens at its current view).
    function goTab(key) {
        const st = key === "decide" ? (DTAB_STEP[dtab()] || "questions") : key === "connect" ? "overview" : TAB_STEP[key] || key;
        goStep(st);
    }
    function goStep(key) {
        if (key === "questions") { openPlanQuestions(); return; }
        const b = root.querySelector(`[data-step="${key}"]`);
        if (b && !b.disabled) b.click();
    }
    function showPalette() {
        K.palette(STEPS.map(([key, text]) => ({ label: `Go to ${text}`, hint: "Step", run: () => goStep(key) })).concat([
            { label: "Toggle light/dark", hint: "Theme", run: () => { const b = $("[data-theme]"); if (b) b.click(); } },
            { label: "Toggle row density", hint: "Layout", run: () => { const b = $("[data-density-toggle]"); if (b) b.click(); } },
            { label: "Keyboard shortcuts", hint: "?", run: showSheet },
            { label: "Take the quick tour", hint: "Help", run: () => startTour(true) },
        ]));
    }
    function showSheet() {
        K.sheet([["Ctrl+K", "Command palette"], ["1–9", "Choose an answer (Open decisions)"], ["Enter", "Confirm the answer (Open decisions)"], ["s / a", "Decide later or ask someone (Open decisions)"], ["j / k", "Next / previous decision or row"], ["a / r", "Accept / reject the focused suggestion"], ["/", "Focus search"], ["?", "This cheat sheet"], ["Esc", "Close dialogs"]], "Keyboard shortcuts");
    }
    function startTour(force) {
        K.tour([
            { sel: "[data-rail]", title: "Steps", text: "Work top to bottom: connect, discover, set the policy, make the open decisions, then run. Nothing changes in Fabric until you approve." },
            { sel: "[data-palette]", title: "Command palette", text: "Press Ctrl+K to jump anywhere. Press ? for shortcuts." },
        ], { key: "tour", force: !!force, container: $(".slls-p2f-body") });
    }
    root.addEventListener("click", (event) => {
        if (event.target.closest("[data-palette]")) showPalette();
        else if (event.target.closest("[data-help]")) { showSheet(); }
        else if (event.target.closest("[data-density-toggle]")) {
            const next = K.density() === "compact" ? "comfortable" : "compact";
            K.density(next);
            const b = $("[data-density-toggle]");
            if (b) { b.setAttribute("aria-pressed", String(next === "compact")); b.title = next === "compact" ? "Comfortable rows" : "Compact rows"; }
        }
    });
    K.keys((k) => {
        if (k === "palette") { showPalette(); return true; }
        if (k === "?") { showSheet(); return true; }
        if (k === "/") {
            const i = root.querySelector(".slls-p2f-pane.active [data-decide-search], .slls-p2f-pane.active [data-obj-search], .slls-p2f-pane.active [data-view-search], .slls-p2f-pane.active input[type=search]");
            if (!i) return false;
            i.focus();
            return true;
        }
        const rows = Array.from(root.querySelectorAll(".slls-p2f-pane.active [data-detail], .active [data-detail]"));
        if ((k === "j" || k === "k") && s.tab === "decide" && dtab() === "worklist" && !s.pickGid) { wlMove(k === "j" ? 1 : -1); return true; }
        if ((k === "j" || k === "k") && rows.length) {
            const at = rows.indexOf(document.activeElement);
            rows[Math.max(0, Math.min(rows.length - 1, at + (k === "j" ? 1 : -1)))].focus();
            return true;
        }
        if (k === "a" || k === "r") {
            const row = document.activeElement && document.activeElement.closest ? document.activeElement.closest("tr, .slls-p2f-row") : null;
            const btn = row && row.querySelector(k === "a" ? "[data-sug-accept]" : "[data-sug-reject]");
            if (btn && !btn.disabled) { btn.click(); return true; }
        }
        return false;
    });

    function openTab(key) {
        if (K.tourClose) K.tourClose();
        s.tab = key; model.set("tab", s.tab); model.save_changes(); draw();
        if (s.tab === "readiness" && !model.get("busy")) {
            if (!(model.get("readiness") || {}).generated_at) bgDispatch("readiness");
            else if ((model.get("closeout") || {}).generated_at) bgDispatch("closeout_refresh");
        }
        if (s.tab === "inventory" && plan().plan_id && !(model.get("explore") || {}).rows) bgDispatch("explore", { path: [] });
        if (["decide", "inventory"].includes(s.tab) && plan().plan_id && (model.get("decide") || {}).stale) bgDispatch("view", { view: "groups" });
        if (["decide", "tasks", "execute", "history"].includes(s.tab)) requestSavedPlan();
        pollReviews();
    }
    // A journey step: its pane, and for Decide its view (as the view's own button does).
    function openStep(key) {
        if (key === "questions") { openPlanQuestions(); return; }
        const st = STEPS.find((x) => x[0] === key);
        if (!st) return;
        const [, , , tab] = st;
        const view = key === "plan" && plan().plan_id && !(wlData().left || 0) ? "all" : st[4];
        if (tab === "connect") s.connectView = key;
        if (tab === "decide") {
            const same = DTAB_STEP[dtab()] === key && s.tab === "decide";
            if (!same) {
                s.dtab = view; s.pickGid = null; s.confirm = null; s.where = false;
                if (view === "worklist") { s.wlExcl = false; s.wlConfirm = null; }
            }
            openTab("decide");
            if (!same && view === "all" && plan().plan_id) { if (planMode() !== "ops") bgDispatch("objects", { mode: "changes" }); }
            return;
        }
        openTab(tab);
    }

    root.addEventListener("click", (event) => {
        const laterChange = event.target.closest("[data-q-later-change]");
        if (laterChange) {
            // Concepts kept for later are set on Policy > Concepts.
            s.polTab = "mappings";
            openStep("policy");
            setTimeout(() => { const f = root.querySelector("[data-pol-concept]"); const g = f && (f.closest(".pol-concept") || f); if (g) { if (g.scrollIntoView) g.scrollIntoView({ block: "start", behavior: "smooth" }); if (f.focus) f.focus({ preventScroll: true }); } }, 0);
            return;
        }
        const notice = event.target.closest("[data-review-notice]");
        if (notice) { s.noticeSeen = notice.dataset.reviewNotice; try { localStorage.setItem("slls-p2f-notice-seen", s.noticeSeen); } catch (e) { /* storage may be blocked */ } }
        const noticeStep = event.target.closest("[data-notice-step]");
        if (noticeStep) { openStep(noticeStep.dataset.noticeStep); return; }
        const stepBtn = event.target.closest("[data-step]");
        if (stepBtn && !stepBtn.disabled) { openStep(stepBtn.dataset.step); return; }
        const tab = event.target.closest("[data-tab]");
        if (tab && !tab.disabled) {
            openTab(tab.dataset.tab);
            return;
        }
        if (event.target.closest("[data-notice-dismiss]")) { drawStatus(); return; }
        if (event.target.closest("[data-inventory]")) { dispatch("inventory"); return; }
        if (event.target.closest("[data-preflight-run]")) { dispatch("preflight"); return; }
        if (event.target.closest("[data-plan]")) { dispatch("plan"); return; }
        const manualStep = event.target.closest("[data-run-manual-step]");
        if (manualStep && !manualStep.disabled) {
            const op = viewRows("manual").find((o) => o.op_id === manualStep.dataset.runManualStep);
            const step = op && (op.checklist || []).find((x) => x.key === manualStep.dataset.key);
            if (!step) return;
            s.runManualConfirm = {
                text: `Record "${step.label}" as ${step.done ? "still to do" : "completed and verified by you"}? This only records the prerequisite; it does not create resources, approve or run the migration change.`,
                action: "decide",
                payload: { subject: op.op_id, aspect: `prereq:${step.key}`, value: !step.done },
            };
            drawExecute();
            return;
        }
        const manualCheck = event.target.closest("[data-run-manual]");
        if (manualCheck && !manualCheck.disabled) {
            const op = viewRows("manual").find((o) => o.op_id === manualCheck.dataset.runManual);
            if (!op) return;
            const done = (op.review || {}).status === "acknowledged";
            s.runManualConfirm = {
                text: done ? `Reopen "${op.title}" as work still to do? This only updates the migration record; nothing changes in Fabric.` : `Confirm you completed "${op.title}" outside this tool. This records your acknowledgement only; it does not create resources, verify the setup, approve changes or run anything in Fabric.`,
                payload: bulkPayload(done ? "reopen" : "acknowledge", { op_ids: [op.op_id] }),
            };
            drawExecute();
            return;
        }
        if (event.target.closest("[data-run-manual-cancel]")) { s.runManualConfirm = null; drawExecute(); return; }
        if (event.target.closest("[data-run-manual-confirm]") && s.runManualConfirm) {
            const payload = s.runManualConfirm.payload, action = s.runManualConfirm.action || "bulk";
            s.runManualConfirm = null;
            dispatch(action, payload);
            if (action === "bulk") toastReview(payload);
            return;
        }
        const sourceApproval = event.target.closest("[data-approve-source]");
        if (sourceApproval && !sourceApproval.disabled) {
            const group = (stats().approval_sources || {})[sourceApproval.dataset.approveSource] || {};
            if (group.count && group.ready_digest) dispatch("approve", { source: sourceApproval.dataset.approveSource, ready_digest: group.ready_digest, count: group.count });
            return;
        }
        if (event.target.closest("[data-approve-selected]")) {
            // Boxes ticked on screen count too (a tick made while Run was redrawing).
            root.querySelectorAll("[data-ready-pick]:checked").forEach((el) => { s.readySel = s.readySel || {}; if (!s.readySel[el.dataset.readyPick]) s.readySel[el.dataset.readyPick] = el.dataset.fp; });
            const fingerprints = Object.assign({}, s.readySel || {});
            s.readySel = {};
            dispatch("approve", { op_ids: Object.keys(fingerprints), fingerprints, with_dependencies: true });
            return;
        }
        if (event.target.closest("[data-ready-page]")) {
            s.readySel = s.readySel || {};
            root.querySelectorAll("[data-ready-pick]").forEach((el) => { s.readySel[el.dataset.readyPick] = el.dataset.fp; });
            draw();
            return;
        }
        if (event.target.closest("[data-ready-earlier]")) {
            s.readySel = s.readySel || {};
            viewRows("ready").filter((o) => o.approval === "earlier").forEach((o) => { s.readySel[o.op_id] = o.fingerprint; });
            draw();
            return;
        }
        const readyPick = event.target.closest("[data-ready-pick]");
        if (readyPick) {
            s.readySel = s.readySel || {};
            if (readyPick.checked) s.readySel[readyPick.dataset.readyPick] = readyPick.dataset.fp;
            else delete s.readySel[readyPick.dataset.readyPick];
            draw();
            return;
        }
        if (event.target.closest("[data-approve]")) {
            // Approve exactly the ready operations summarized and listed on screen; the
            // notebook refuses if they changed since (FR-11).
            dispatch("approve", { ready_digest: plan().ready_digest, count: stats().ready });
            return;
        }
        const pageBtn = event.target.closest("[data-page]");
        if (pageBtn) { dispatch("view", { view: pageBtn.dataset.page, offset: Number(pageBtn.dataset.offset) || 0 }); return; }
        if (event.target.closest("[data-execute]")) { s.paused = false; dispatch("execute"); return; }
        if (event.target.closest("[data-reassess]")) { dispatch("reassess"); return; }
        if (event.target.closest("[data-readiness-refresh]")) { dispatch("readiness"); return; }
        if (event.target.closest("[data-device-sign-in]")) { dispatch("device_sign_in", { form: Object.assign({}, s.form) }); return; }
        if (event.target.closest("[data-choose-key-vault]")) {
            s.form.auth_mode = "key_vault"; s.connectView = "connect"; s.tab = "connect"; s.connFormOpen = true; $("[data-connect-box]").open = true; draw();
            const uri = connectPane.querySelector('[data-form="key_vault_uri"]');
            if (uri) { if (uri.scrollIntoView) uri.scrollIntoView({ block: "center" }); uri.focus(); }
            return;
        }
        if (event.target.closest("[data-home-sign-in]")) {
            // Never locked: a click while the notebook works (for example loading the
            // saved plan's summary) waits its turn instead of doing nothing.
            const form = Object.assign({}, s.form);
            s.homeSignIn = true;
            if (form.auth_mode === "key_vault" && form.key_vault_uri) dispatch("connect", { form });
            else dispatch("device_sign_in", { form: Object.assign(form, { auth_mode: "device_code" }) });
            if (model.get("busy")) K.toast("Sign-in requested; it starts after the current step.");
            drawHome();
            return;
        }
        if (event.target.closest("[data-open-connect]")) {
            s.connectView = "connect"; s.tab = "connect"; draw();
            const boxEl = $("[data-connect-box]");
            boxEl.open = true;
            if (boxEl.scrollIntoView) boxEl.scrollIntoView({ block: "start" });
            return;
        }
        const homeGo = event.target.closest("[data-home-go]");
        if (homeGo) {
            if (homeGo.dataset.runTab) s.runTab = homeGo.dataset.runTab;
            if (homeGo.dataset.verifyTab) s.verifyTab = homeGo.dataset.verifyTab;
            if (homeGo.hasAttribute("data-ask-open")) { s.dtab = "worklist"; s.wlId = null; s.wlIdx = 0; s.where = false; }
            s.tab = homeGo.dataset.homeGo; model.set("tab", s.tab); model.save_changes();
            const exact = homeGo.dataset.homeReason ? { reason: homeGo.dataset.homeReason, reason_label: homeGo.dataset.homeLabel || "", query: "" } : {};
            s.pendingScope = homeGo.dataset.homeReason ? Object.assign({ queue: homeGo.dataset.homeQueue }, exact) : null;
            if (homeGo.dataset.homeQueue) { s.dtab = "all"; s.pick = {}; s.allSel = null; dispatch("view", Object.assign({ view: "groups", queue: homeGo.dataset.homeQueue }, homeGo.dataset.homeKind ? { kind: homeGo.dataset.homeKind } : {}, exact)); }
            if (s.tab === "inventory") dispatch("explore", { path: [] });
            draw();
            return;
        }
        if (event.target.closest("[data-mark-seen]")) { dispatch("mark_seen"); return; }
        const explorePath = event.target.closest("[data-explore-path]");
        if (explorePath) {
            const p = explorePath.dataset.explorePath;
            if (s.tab !== "inventory") { s.tab = "inventory"; model.set("tab", s.tab); model.save_changes(); draw(); }
            dispatch("explore", { path: p ? [p] : [] });
            return;
        }
        const drill = event.target.closest("[data-drill-queue]");
        if (drill) {
            s.tab = "decide"; model.set("tab", s.tab); model.save_changes(); s.pick = {}; s.allSel = null;
            const drillParams = { queue: drill.dataset.drillQueue, source: drill.dataset.drillSource, query: "", sub: drill.dataset.drillSub || "", sub_label: drill.dataset.drillLabel || "" };
            s.pendingScope = drillParams;
            dispatch("view", Object.assign({ view: "groups" }, drillParams));
            draw();
            return;
        }
        { const ex = event.target.closest("[data-export]"); if (ex) { dispatch("export", ex.dataset.export ? { view: ex.dataset.export } : {}); return; } }
        const rulePrev = event.target.closest("[data-rule-preview]");
        if (rulePrev) {
            const form = rulePrev.closest("[data-group-form]");
            const value = ((form && form.querySelector("[data-group-value]")) || {}).value || "";
            const name = ((form && form.querySelector("[data-rule-name]")) || {}).value || "";
            if (!value.trim() || !name.trim()) { model.set("status", { message: "Give the rule a name and a value first.", kind: "error" }); drawStatus(); return; }
            const scope = JSON.parse(rulePrev.dataset.rulePreview);
            s.groupForm = null;
            dispatch("rule_preview", { scope, name: name.trim(), rule_action: { intent: rulePrev.dataset.intent, aspect: rulePrev.dataset.aspect, value: value.trim() } });
            return;
        }
        const ruleSave = event.target.closest("[data-rule-save]");
        if (ruleSave) { dispatch("rule_save", { count: Number(ruleSave.dataset.count), digest: ruleSave.dataset.digest }); return; }
        if (event.target.closest("[data-rule-cancel]")) { dispatch("rule_preview", {}); return; }
        const ruleApply = event.target.closest("[data-rule-apply]");
        if (ruleApply) { dispatch("rule_save", { rule_id: ruleApply.dataset.ruleApply, count: Number(ruleApply.dataset.count), digest: ruleApply.dataset.digest }); return; }
        const ruleShow = event.target.closest("[data-rule-show]");
        if (ruleShow) { s.pick = {}; s.allSel = null; s.pendingScope = { rule: ruleShow.dataset.ruleShow }; dispatch("view", { view: "groups", queue: "", rule: ruleShow.dataset.ruleShow, show_hidden: true }); drawDecide(); return; }
        const ruleRemove = event.target.closest("[data-rule-remove]");
        if (ruleRemove) { dispatch("rule_remove", { rule_id: ruleRemove.dataset.ruleRemove }); return; }
        const viewOpen = event.target.closest("[data-view-open]");
        if (viewOpen) { const v = (decideView().views || []).find((v) => v.id === viewOpen.dataset.viewOpen); s.dtab = "all"; s.allMode = (v && v.params && v.params.plan_view) ? "changes" : "ops"; s.planDraft = false; s.pick = {}; s.allSel = null; dispatch("view_open", { id: viewOpen.dataset.viewOpen }); drawDecide(); return; }
        const viewDelete = event.target.closest("[data-view-delete]");
        if (viewDelete) { dispatch("view_delete", { id: viewDelete.dataset.viewDelete }); return; }
        if (event.target.closest("[data-view-save]")) { saveView(); return; }
        if (event.target.closest("[data-load-connections]")) { dispatch("load_connections"); return; }
        const cPick = event.target.closest("[data-conn-pick]");
        if (cPick) { const cur = wlCurrent().row; if (cur) { s.connPick = s.connPick || {}; s.connPick[cur.id] = cPick.dataset.connPick; drawDecide(); } return; }
        if (event.target.closest("[data-conn-all]")) { s.connAll = (wlCurrent().row || {}).id; drawDecide(); return; }
        if (event.target.closest("[data-conn-search-toggle]")) { s.connSearch = s.connSearch != null ? null : ""; s.connAll = null; drawDecide(); const i = root.querySelector("[data-conn-search]"); if (i) i.focus(); return; }
        const clearScope = event.target.closest("[data-clear-scope]");
        if (clearScope) {
            const k = clearScope.dataset.clearScope, p = decideView().params || {};
            s.pick = {}; s.allSel = null;
            // A source-level drill-down is a Source filter shown as a chip; clearing it clears that filter.
            s.pendingScope = null;
            dispatch("view", Object.assign({ view: "groups", [k]: "", [`${k}_label`]: "" }, k === "sub" && !p.sub ? { source: "" } : {}, k === "rule" ? { queue: "needs" } : {}));
            return;
        }
        if (event.target.closest("[data-where-open]")) { s.dtab = "where"; s.where = true; s.pickGid = null; dispatch("dest_view", { offset: 0, query: "", status: "" }); drawDecide(); return; }
        if (policyClick(event)) return;
        const dtabBtn = event.target.closest("[data-dtab], [data-dtab-go]");
        if (dtabBtn) {
            let k = dtabBtn.dataset.dtab || dtabBtn.dataset.dtabGo;
            if (k === "byrule" || k === "rules") { openPlanChanges({ group: "rule" }); return; }
            s.dtab = k; s.pickGid = null; s.confirm = null; s.planDraft = false;
            if (k === "where") { s.dtab = "all"; s.where = false; s.allMode = "changes"; s.xLens = "destination"; s.xNode = ""; s.xWhere = true; xRequest(); bgDispatch("dest_view", { offset: 0, query: "", status: "" }); }
            else if (k === "all") { s.where = false; s.planDraft = false; if (dtabBtn.hasAttribute("data-plan-bulk")) { s.allMode = "ops"; bgDispatch("view", { view: "groups", queue: (decideView().params || {}).queue || "needs" }); } else if (planMode() !== "ops" && !(objView().params || {}).lens) s.objAsked = null; }
            drawDecide();
            return;
        }
        const myUndo = event.target.closest("[data-my-undo]");
        if (myUndo) { undoAnswer(myUndo.dataset.myUndo); K.toast("Answer undone: the decision is open again."); draw(); return; }
        if (event.target.closest("[data-conn-change]")) { s.connFormOpen = !s.connFormOpen; drawConnection(); return; }
        if (event.target.closest("[data-side-toggle]")) { s.side = !s.side; drawDecide(); return; }
        const hTab = event.target.closest("[data-hist-tab]");
        if (hTab) { s.histTab = hTab.dataset.histTab; drawHistory(); const b = root.querySelector(`[role="tab"][data-hist-tab="${s.histTab}"]`); if (b) b.focus(); return; }
        const hType = event.target.closest("[data-h-type]");
        if (hType) {
            const cur = String((view("activity").params || {}).types || "").split(",").filter(Boolean);
            const k = hType.dataset.hType;
            const next = !k ? [] : cur.includes(k) ? cur.filter((x) => x !== k) : [...cur, k];
            dispatch("view", { view: "activity", types: next.join(","), expand: "" }); return;
        }
        const hWhen = event.target.closest("[data-h-when]");
        if (hWhen) { dispatch("view", { view: histView(), when: hWhen.dataset.hWhen, ...(hWhen.dataset.hWhen === "custom" ? {} : { since: "", until: "" }) }); return; }
        const hOut = event.target.closest("[data-h-outcome]");
        if (hOut) { const cur = (view(histView()).params || {}).outcome; dispatch("view", { view: histView(), outcome: cur === hOut.dataset.hOutcome ? "" : hOut.dataset.hOutcome }); return; }
        if (event.target.closest("[data-h-clear]")) { dispatch("view", { view: histView(), query: "", types: "", who: "", when: "", since: "", until: "", outcome: "", expand: "" }); return; }
        const actRun = event.target.closest("[data-act-run]");
        if (actRun) {
            const open = new Set(String((view("activity").params || {}).expand || "").split(",").filter(Boolean));
            if (open.has(actRun.dataset.actRun)) open.delete(actRun.dataset.actRun); else open.add(actRun.dataset.actRun);
            s.actFocus = actRun.dataset.actRun;
            dispatch("view", { view: "activity", expand: [...open].join(",") }); return;
        }
        if (event.target.closest("[data-act-more]")) { dispatch("view", { view: "activity", offset: (s.actRows || []).length }); return; }
        if (event.target.closest("[data-act-export]")) { dispatch("history_export"); return; }
        if (event.target.closest("[data-undo-one]") && s.tab === "history") s.histTab = "applied";
        const runTab = event.target.closest("[data-run-tab]");
        const vTab = event.target.closest("[data-verify-tab]");
        if (vTab && !vTab.dataset.homeGo) {
            s.verifyTab = vTab.dataset.verifyTab;
            if (s.verifyTab === "outstanding" && !(view("tasks").params || {}).open) bgDispatch("view", { view: "tasks", open: "1", actor: "" });
            drawReadiness();
            const b = root.querySelector(`[role="tab"][data-verify-tab="${s.verifyTab}"]`); if (b && vTab.getAttribute("role") === "tab") b.focus();
            return;
        }
        const owner = event.target.closest("[data-owner]");
        if (owner) { dispatch("view", { view: "tasks", open: "1", actor: owner.dataset.owner }); return; }
        const covOpen = event.target.closest("[data-cov-open]");
        if (covOpen) {
            openStep("plan"); s.dtab = "all"; s.xRows = "items"; s.xNode = "";
            s.xLens = covOpen.dataset.covConcept ? "concept" : "source";
            s.xStype = covOpen.dataset.covConcept ? "" : covOpen.dataset.covOpen;
            xRequest(); drawDecide(); return;
        }
        if (event.target.closest("[data-x-stype-clear]")) { s.xStype = ""; xRequest(); drawDecide(); return; }
        if (event.target.closest("[data-signoff-copy]")) {
            const cont = ((model.get("readiness") || {}).continuity || []).filter((x) => !["confirmed", "not_applicable"].includes(x.status));
            const lines = cont.map((x) => `- ${x.title}\n  How to verify: ${(SIGNOFF_HOW[x.key] || ["Confirm with us."])[0]}${(SIGNOFF_HOW[x.key] || [])[1] ? ` (${SIGNOFF_HOW[x.key][1]})` : ""}`);
            copyText(`Hello,\n\nTo close the Purview to Fabric migration, please confirm the following${lines.length ? "" : " (all are already confirmed)"}. For each one, reply with Confirmed or Not applicable, and a note or link as evidence.\n\n${lines.join("\n")}\n\nThank you.`, "Request copied. Paste it into an email to the customer.");
            return;
        }
        if (runTab && runTab.dataset.homeGo) s.runTab = runTab.dataset.runTab;
        else if (runTab) { s.runTab = runTab.dataset.runTab; drawExecute(); const b = root.querySelector(`[data-run-tab="${s.runTab}"][role="tab"]`); if (b && runTab.getAttribute("role") === "tab") b.focus(); return; }
        const runRes = event.target.closest("[data-run-results]");
        if (runRes) { dispatch("view", { view: "outcomes", landing: runRes.dataset.runResults }); return; }
        const manShow = event.target.closest("[data-run-manual-show]");
        if (manShow) { dispatch("view", { view: "manual", show: manShow.dataset.runManualShow }); return; }
        if (event.target.closest("[data-run-writers]")) { const g = root.querySelector('[data-testid="run-blocked"]'); if (g && g.scrollIntoView) g.scrollIntoView({ behavior: "smooth", block: "start" }); const b = g && g.querySelector("button"); if (b) b.focus({ preventScroll: true }); return; }
        if (event.target.closest("[data-run-choose]")) { const c = root.querySelector("[data-testid='run-choose']"); if (c) { if (c.scrollIntoView) c.scrollIntoView({ behavior: "smooth", block: "start" }); const f = c.querySelector("input"); if (f) f.focus({ preventScroll: true }); } return; }
        const qOpt = event.target.closest("[data-q-opt]");
        if (qOpt) { const cur = wlCurrent().row; if (cur) { s.qSel = s.qSel || {}; s.qSel[cur.id] = Number(qOpt.dataset.qOpt); drawDecide(); const c = root.querySelector("[data-q-confirm]"); if (c && !c.disabled) c.focus(); } return; }
        const qRem = event.target.closest("[data-q-remember]");
        if (qRem) { const cur = wlCurrent().row; s.qRemember = qRem.checked && cur ? cur.id : null; drawDecide(); return; }
        const qOther = event.target.closest("[data-q-other] > summary");
        if (qOther) { const det = qOther.parentElement; const cur = wlCurrent().row; s.qOther = !det.open && cur ? cur.id : null; return; }
        const qMode = event.target.closest("[data-q-mode]");
        if (qMode) s.qMode = qMode.dataset.qMode;
        if (qMode && !qMode.dataset.wlPick) { drawDecide(); return; }
        const wlPick = event.target.closest("[data-wl-pick]");
        if (wlPick) { s.wlId = wlPick.dataset.wlPick; s.wlIdx = Number(wlPick.dataset.i) || 0; s.wlExcl = false; s.wlConfirm = null; s.qListOpen = false; drawDecide(); return; }
        if (event.target.closest("[data-q-switch]")) { s.qListOpen = !s.qListOpen; drawDecide(); if (s.qListOpen) { const f = root.querySelector('.p2f-qlist [aria-current="true"]'); if (f) f.focus(); } return; }
        const whereExp = event.target.closest("[data-where-expand]");
        if (whereExp) { s.whereOpen = s.whereOpen || {}; s.whereOpen[whereExp.dataset.whereExpand] = !s.whereOpen[whereExp.dataset.whereExpand]; drawDecide(); return; }
        const wlGo = event.target.closest("[data-wl-go]");
        if (wlGo) { s.tab = "decide"; s.dtab = "worklist"; s.where = false; s.pickGid = null; s.wlId = wlGo.dataset.wlGo; s.wlExcl = false; s.wlConfirm = null; draw(); return; }
        if (event.target.closest("[data-wl-next]")) { wlMove(1); return; }
        if (event.target.closest("[data-wl-ask]")) {
            const cur = wlCurrent().row;
            if (!cur) return;
            s.askFor = s.askFor === cur.id ? null : cur.id;
            s.askTarget = null;
            s.ask = s.askFor ? Object.assign({ mode: cur.done ? "review" : "decide" }, s.ask && s.ask.row === cur.id ? s.ask : {}, { row: cur.id }) : null;
            drawDecide();
            const i = root.querySelector('[data-ask-field="person"]');
            if (i) i.focus();
            return;
        }
        if (event.target.closest("[data-ask-cancel]") || event.target.matches("[data-ask-scrim]")) { s.askFor = null; s.ask = null; s.askTarget = null; draw(); return; }
        const askRun = event.target.closest("[data-ask-run],[data-ask-run-op]");
        if (askRun) {
            const d = askRun.dataset;
            const op = d.askRunOp ? ((model.get("detail") || {}).operation || {}) : null;
            const ws = op ? (op.run_blocked || {}).workspace_name : d.ws;
            const wsId = op ? (op.run_blocked || {}).workspace_id : d.askRun;
            const g = ((model.get("tasks") || {}).handoff || {}).blocked || [];
            const grp = g.find((x) => x.workspace_id === wsId) || {};
            s.askFor = null; s.ask = { mode: "run" };
            s.askTarget = { run: true, run_ws: wsId, op_id: op ? op.op_id : null, ws, writers: grp.writers == null ? null : grp.writers, n: op ? 1 : Number(d.n || 0), decide: false,
                left: op ? ((op.run_blocked || {}).open || []).map((k) => OPEN_TEXT[k] || label(k).toLowerCase()).join(", ") : openText(grp.open),
                label: op ? (op.title || "A change") : `${num(Number(d.n || 0))} change(s) in ${ws}`, title: op ? `Ask someone to run \u201c${op.title || "this change"}\u201d` : grp.decide ? `Ask someone to decide and run the work in ${ws}` : `Ask someone to approve and run the work in ${ws}` };
            draw(); const i = root.querySelector('[data-ask-field="person"]'); if (i) i.focus();
            return;
        }
        const askApprove = event.target.closest("[data-ask-approve]");
        if (askApprove) { dispatch("ask_approve", { ask_id: askApprove.dataset.askApprove, digest: askApprove.dataset.digest }); return; }
        const askDest = event.target.closest("[data-ask-dest]");
        if (askDest) {
            const d = askDest.dataset;
            s.askFor = null; s.ask = { mode: "review" };
            s.askTarget = { gid: d.askDest, n: Number(d.n || 0), decide: false, choice: { value: { kind: "current" }, label: d.valueLabel || "" }, label: `Where it lands: ${d.label}`, title: `Ask someone to review where ${d.label} lands` };
            drawDecide(); const i = root.querySelector('[data-ask-field="person"]'); if (i) i.focus();
            return;
        }
        const askOp = event.target.closest("[data-ask-op]");
        if (askOp) {
            const op = (model.get("detail") || {}).operation || {};
            const open = op.status === "needs_decision";
            s.askFor = null; s.ask = { mode: open ? "decide" : "review" };
            s.askTarget = { op_id: askOp.dataset.askOp, n: 1, decide: open, choice: open ? null : { value: { kind: "current" }, label: op.destination_label || op.title || "" }, label: op.title || "A change", title: `Ask someone about \u201c${op.title || "this change"}\u201d` };
            drawDecide(); const i = root.querySelector('[data-ask-field="person"]'); if (i) i.focus();
            return;
        }
        const askMode = event.target.closest("[data-ask-mode]");
        if (askMode) { s.ask = Object.assign(s.ask || {}, { mode: askMode.dataset.askMode }); draw(); return; }
        if (event.target.closest("[data-ask-send]")) {
            const a = s.ask || {};
            const cur = wlCurrent().row;
            const tg = s.askTarget || (cur ? cardAskTarget(cur) : null);
            if (!tg) return;
            if (!String(a.person || "").trim()) { K.toast("Choose who to ask."); return; }
            const review = !tg.run && (a.mode === "review" || !tg.decide);
            const choice = review ? tg.choice : null;
            if (review && !choice) { K.toast("Choose your answer on the card first."); return; }
            dispatch("ask", Object.assign({ person: String(a.person).trim(), note: String(a.note || "").trim(), mode: tg.run ? "run" : review ? "review" : "decide", label: tg.label, value: choice ? choice.value : null, value_label: choice ? choice.label : null },
                tg.run ? (tg.op_id ? { op_id: tg.op_id } : { run_ws: tg.run_ws }) : tg.selection ? { selection: tg.selection } : tg.gid ? { gid: tg.gid } : tg.op_id ? { op_id: tg.op_id } : { row: tg.row }));
            if (tg.selection) xClearPick();
            s.askFor = null; s.ask = null; s.askTarget = null;
            draw();
            return;
        }
        const askDone = event.target.closest("[data-ask-done]");
        if (askDone) { dispatch("ask_done", { ask_id: askDone.dataset.askDone }); return; }
        if (event.target.closest("[data-run-organize]")) {
            s.orgOpen = true; s.runTab = "run"; openStep("run");
            setTimeout(() => { const o = root.querySelector("[data-organize]"); if (o) { if (o.scrollIntoView) o.scrollIntoView({ block: "start", behavior: "smooth" }); const sm = o.querySelector("summary"); if (sm) sm.focus({ preventScroll: true }); } }, 0);
            return;
        }
        const askWithdraw = event.target.closest("[data-ask-withdraw]");
        if (askWithdraw) { dispatch("ask_withdraw", { ask_id: askWithdraw.dataset.askWithdraw }); return; }
        if (event.target.closest("[data-wl-ask-confirm]")) {
            const cur = wlCurrent().row;
            const a = cur && cur.request;
            const v = a && a.value;
            if (!v) return;
            const tag = { ask_id: a.id, ask_action: "confirmed", ask_label: a.value_label || "" };
            if (v.kind === "current" || cur.done || cur.type === "review") dispatch("ask_answer", tag);
            else if (v.kind === "dest") dispatch("dest_set", Object.assign({ gid: v.gid, value: v.value }, tag));
            else if (v.kind === "defer") dispatch("concept_defer", Object.assign({ kind: v.concept, value: true }, tag));
            else dispatch("bulk", Object.assign(bulkPayload("set", allSel({ wl: true, group: cur.group, sub: cur.sub, count: cur.ops, digest: cur.digest }), { intent: v.intent, aspect: v.aspect, value: v.value }), tag));
            K.toast(`Confirmed ${a.by}'s choice: ${a.value_label || ""}`);
            wlAdvance();
            return;
        }
        if (event.target.closest("[data-wl-skip]")) { const cur = wlCurrent().row; if (cur) { s.wlSkip = s.wlSkip || {}; s.wlSkip[cur.id] = true; } wlMove(1); return; }
        const wlDefer = event.target.closest("[data-wl-defer]");
        if (wlDefer) {
            const kind = wlDefer.dataset.wlDefer;
            dispatch("concept_defer", { kind, value: true });
            K.toast("Moved to Later: kept until Fabric can receive them.", { undo: () => dispatch("concept_defer", { kind, value: false }), hold: () => !!model.get("busy") || !!s.pending });
            return;
        }
        const wlUndoDefer = event.target.closest("[data-wl-defer-undo]");
        if (wlUndoDefer) { dispatch("concept_defer", { kind: wlUndoDefer.dataset.wlDeferUndo, value: false }); return; }
        const objCur = event.target.closest("button[data-obj-curation]");
        if (objCur) { openObjects({ mode: "objects", curation: objCur.dataset.objCuration, query: "", status: "", coll: "" }); return; }
        const objColl = event.target.closest("[data-obj-coll]");
        if (objColl) { openObjects({ mode: "objects", coll: objColl.dataset.objColl, curation: "", query: "", status: "" }); return; }
        const objConcepts = event.target.closest("[data-obj-concepts]");
        if (objConcepts) { openObjects({ mode: "concepts", ckind: objConcepts.dataset.objConcepts, query: "" }, objConcepts.dataset.objHere !== undefined); return; }
        if (event.target.closest("[data-views-toggle]")) { s.viewsOpen = !s.viewsOpen; drawDecide(); return; }
        const discObj = event.target.closest("[data-discover-objects]");
        if (discObj) {
            const k = discObj.dataset.discoverObjects;
            s.dtab = "all"; s.where = false; s.pickGid = null; s.planDraft = false; s.allMode = "changes";
            xLegacy(k === "concepts" ? { mode: "concepts", ckind: discObj.dataset.ckind || "", query: "" } : { mode: "objects", status: "landing", dest: "", outcome: "", by: "", query: "", curation: "", coll: "" });
            openTab("decide");
            return;
        }
        // Plan > Explore
        const xl = event.target.closest("[data-x-lens]");
        if (xl) { s.xLens = xl.dataset.xLens; s.xNode = ""; s.xStype = ""; s.xWhere = false; s.allMode = "changes"; xRequest(); drawDecide(); return; }
        const xr = event.target.closest("[data-x-rows]");
        if (xr) { s.xRows = xr.dataset.xRows; s.allMode = "changes"; xRequest(); drawDecide(); return; }
        const xt = event.target.closest("[data-x-tree-toggle]");
        if (xt) { const id = xt.dataset.xTreeToggle; s.xTreeOpen = Object.assign({}, s.xTreeOpen, { [id]: xt.getAttribute("aria-expanded") !== "true" }); drawDecide(); return; }
        const xn = event.target.closest("[data-x-node]");
        if (xn) { s.xNode = xn.dataset.xNode; if (s.xNode) s.xTreeOpen = Object.assign({}, s.xTreeOpen, { [s.xNode]: true }); xRequest(); drawDecide(); return; }
        const xe = event.target.closest("[data-x-expand]");
        if (xe) { const k = xe.dataset.xExpand; s.xOpen = Object.assign({}, s.xOpen, { [k]: !(s.xOpen || {})[k] }); drawDecide(); return; }
        const xp = event.target.closest("[data-x-pick]");
        if (xp) { const k = xp.dataset.xPick; s.xPick = Object.assign({}, s.xPick); if (xp.checked) s.xPick[k] = String(xp.dataset.ops || "").split(" ").filter(Boolean); else delete s.xPick[k]; s.confirm = null; drawDecide(); return; }
        const xpp = event.target.closest("[data-x-pick-page]");
        if (xpp) { s.xPick = Object.assign({}, s.xPick); xPageKeys(objView()).forEach(([k, ops]) => { if (xpp.checked) s.xPick[k] = ops; else delete s.xPick[k]; }); drawDecide(); return; }
        if (event.target.closest("[data-x-all]")) { s.xAll = true; s.xSeq = (s.xSeq || 0) + 1; dispatch("explore_match", { xseq: s.xSeq }); drawDecide(); return; }
        if (event.target.closest("[data-x-clear]")) { xClearPick(); s.confirm = null; s.xSkip = false; drawDecide(); return; }
        if (event.target.closest("[data-x-decide]")) { s.xDecide = true; s.xDecideOpt = null; s.xRemember = false; s.xOptSeq = (s.xOptSeq || 0) + 1; dispatch("explore_options", { selection: xSelection(), xseq: s.xOptSeq }); drawDecide(); const f = root.querySelector("[data-x-decide-opt]"); if (f) f.focus(); return; }
        const xo = event.target.closest("[data-x-decide-opt]");
        if (xo) { s.xDecideOpt = xo.value; drawDecide(); const f = root.querySelector(`[data-x-decide-opt][value="${typeof CSS !== "undefined" && CSS.escape ? CSS.escape(xo.value) : xo.value}"]`); if (f) f.focus(); return; }
        const xrem = event.target.closest("[data-x-remember]");
        if (xrem) { s.xRemember = xrem.checked; return; }
        if (event.target.closest("[data-x-decide-cancel]") || event.target.matches("[data-x-decide-scrim]")) { s.xDecide = false; drawDecide(); return; }
        if (event.target.closest("[data-x-decide-apply]")) {
            const d = objView().decide || {};
            const opt = s.xDecideOpt || (root.querySelector("[data-x-decide-opt]:checked") || {}).value || "defer";
            const sel = xSelection(), n = xSelCount();
            const reasonEl = root.querySelector("[data-x-skip-reason]");
            const reason = String((reasonEl && reasonEl.value) || s.bulkReason || "").trim();
            if (opt === "exclude" && !reason) { K.toast("Say why they are skipped."); return; }
            let payload, answer = null;
            if (opt.startsWith("set:")) {
                const [, i, j] = opt.split(":").map(Number);
                const x = (d.decisions || [])[i] || {};
                const [value] = (x.options || [])[j] || [];
                payload = bulkPayload("set", sel, { intent: x.intent, aspect: x.aspect, value });
                answer = { kind: "group", aspect: x.aspect, value };
            } else payload = bulkPayload(opt, sel, { reason });
            if (s.xRemember && opt !== "reopen") { s.dtab = "policy"; s.polTab = "rules"; dispatch("policy_rule_from", { selection: sel, label: `${num(n)} selected changes`, answer }); }
            dispatch("bulk", payload); toastReview(payload);
            xClearPick(); s.xDecide = false; s.bulkReason = "";
            drawDecide();
            return;
        }
        const xb = event.target.closest("[data-x-bulk]");
        if (xb) { const payload = bulkPayload(xb.dataset.xBulk, xSelection(), { until: "" }); dispatch("bulk", payload); toastReview(payload); xClearPick(); drawDecide(); return; }
        if (event.target.closest("[data-x-skip]")) { s.xSkip = !s.xSkip; s.xAssign = false; drawDecide(); const f = root.querySelector("[data-x-skip-reason]"); if (f) f.focus(); return; }
        if (event.target.closest("[data-x-skip-save]")) {
            const reason = String((root.querySelector("[data-x-skip-reason]") || {}).value || "").trim();
            if (!reason) { K.toast("Say why they are skipped."); return; }
            const payload = bulkPayload("exclude", xSelection(), { reason });
            dispatch("bulk", payload); toastReview(payload); xClearPick(); s.xSkip = false; drawDecide();
            return;
        }
        if (event.target.closest("[data-x-assign]")) { s.xAssign = !s.xAssign; s.xSkip = false; drawDecide(); const f = root.querySelector("[data-x-assign-who]"); if (f) f.focus(); return; }
        if (event.target.closest("[data-x-assign-save]")) {
            const who = String((root.querySelector("[data-x-assign-who]") || {}).value || "").trim();
            if (!who) { K.toast("Choose who to assign them to."); return; }
            dispatch("organize", { field: "assign", actor: who, selection: xSelection() });
            xClearPick(); s.xAssignWho = ""; drawDecide();
            return;
        }
        if (event.target.closest("[data-x-ask]")) {
            const n = xSelCount();
            s.askFor = null; s.ask = { mode: "decide" };
            s.askTarget = { selection: xSelection(), n, decide: true, choice: { value: { kind: "current" }, label: "Their current decisions" }, label: `${num(n)} selected change${n === 1 ? "" : "s"}`, title: `Ask someone about ${num(n)} change${n === 1 ? "" : "s"}` };
            drawDecide(); const i = root.querySelector('[data-ask-field="person"]'); if (i) i.focus();
            return;
        }
        if (event.target.closest("[data-x-rule]")) { const n = xSelCount(); s.dtab = "policy"; s.polTab = "rules"; s.polHighlight = null; dispatch("policy_rule_from", { selection: xSelection(), label: `${num(n)} selected changes` }); xClearPick(); drawDecide(); return; }
        if (event.target.closest("[data-x-where]")) { s.xWhere = !s.xWhere; if (s.xWhere) bgDispatch("dest_view", { offset: 0, query: "", status: "" }); drawDecide(); return; }
        if (event.target.closest("[data-x-concepts-policy]")) { s.dtab = "policy"; s.polTab = "mappings"; drawDecide(); return; }
        const xpre = event.target.closest("[data-x-preset]");
        if (xpre) {
            const k = xpre.dataset.xPreset; s.viewsOpen = false; xClearPick();
            s.allMode = "ops"; dispatch("view", { view: "groups", queue: k });
            drawDecide();
            return;
        }
        if (event.target.closest("[data-x-back]")) { s.allMode = "changes"; xClearPick(); s.objAsked = null; drawDecide(); return; }
        const allMode = event.target.closest("[data-all-mode]");
        if (allMode) {
            const k = allMode.dataset.allMode;
            if (k === "ops") { s.allMode = "ops"; dispatch("view", { view: "groups", queue: (decideView().params || {}).queue || "needs" }); drawDecide(); return; }
            s.allMode = "changes"; xLegacy({ mode: k, dest: "", outcome: "", by: "" });
            drawDecide();
            return;
        }
        const objMoved = event.target.closest("[data-obj-moved]");
        if (objMoved) { dispatch("objects", { status: objMoved.dataset.objMoved }); return; }
        const objDest = event.target.closest("[data-obj-dest]");
        if (objDest) { dispatch("objects", { dest: objDest.dataset.objDest }); return; }
        const objCkind = event.target.closest("button[data-obj-ckind]");
        if (objCkind) { dispatch("objects", { ckind: objCkind.dataset.objCkind, offset: 0 }); return; }
        const objOut = event.target.closest("[data-obj-outcome]");
        if (objOut) { dispatch("objects", { outcome: objOut.dataset.objOutcome }); return; }
        const objPage = event.target.closest("[data-obj-page]");
        if (objPage) { dispatch("objects", { offset: Math.max(0, Number(objPage.dataset.objPage)) }); return; }
        const objClear = event.target.closest("[data-obj-clear]");
        if (objClear) { dispatch("objects", { [objClear.dataset.objClear]: "" }); return; }
        if (event.target.closest("[data-pick-userec]")) {
            const p = destPick();
            if (p.rec && p.gid === s.pickGid) {
                const gid = s.pickGid, labelText = s.pickLabel || "The source";
                s.pickGid = null; s.createForm = null;
                const fam = s.pickFamily;
                dispatch("dest_set", { gid, value: recToValue(p.rec) });
                destAnswered(gid, labelText, fam, `${labelText} will land in the recommended place.`);
                drawDecide();
            }
            return;
        }
        if (event.target.matches("[data-pick-scrim]")) { s.pickGid = null; s.createForm = null; drawDecide(); return; }
        if (event.target.closest("[data-tpl-save]")) { dispatch("template_set", { value: templateValue() }); return; }
        if (event.target.closest("[data-tpl-preview]")) { dispatch("template_preview", { value: templateValue() }); return; }
        if (event.target.closest("[data-tpl-reset]")) { templateReset(); return; }
        if (event.target.closest("[data-tpl-close]")) { event.target.closest("details").open = false; return; }
        const tplPage = event.target.closest("[data-tpl-page]");
        if (tplPage) { dispatch("template_page", { offset: Number(tplPage.dataset.tplPage) || 0 }); return; }
        const curate = event.target.closest("[data-wl-curate]");
        if (curate) {
            const cur = wlCurrent().row || {};
            dispatch("curation_defer", { gid: curate.dataset.wlCurate, digest: curate.dataset.digest, confirm: s.wlConfirm === cur.id, undo_key: `u${Date.now().toString(36)}${++undoSeq}` });
            wlAdvance();
            return;
        }
        const curateUndo = event.target.closest("[data-wl-curate-undo]");
        if (curateUndo) { dispatch("curation_undo", { gid: curateUndo.dataset.wlCurateUndo }); return; }
        if (event.target.closest("[data-wl-later]")) {
            const cur = wlCurrent().row;
            if (!cur) return;
            if (cur.type === "dest") { s.wlSkip = s.wlSkip || {}; s.wlSkip[cur.id] = true; wlMove(1); return; }
            const payload = bulkPayload("defer", allSel({ wl: true, group: cur.group, sub: cur.sub, count: cur.ops, digest: cur.digest }));
            dispatch("bulk", payload); toastReview(payload); wlAdvance();
            return;
        }
        if (event.target.closest("[data-wl-ack]")) {
            const cur = wlCurrent().row;
            if (!cur) return;
            const payload = bulkPayload("acknowledge", allSel({ wl: true, group: cur.group, sub: cur.sub, count: cur.ops, digest: cur.digest }));
            dispatch("bulk", payload); toastReview(payload); wlAdvance();
            return;
        }
        const wlConf = event.target.closest("[data-wl-confirm]");
        if (wlConf) { s.wlConfirm = wlConf.checked ? (wlCurrent().row || {}).id : null; drawDecide(); return; }
        if (event.target.closest("[data-wl-excl-open]")) { s.wlExcl = !s.wlExcl; drawDecide(); const i = root.querySelector("[data-wl-excl-reason]"); if (i) i.focus(); return; }
        const wlExcl = event.target.closest("[data-wl-exclude]");
        if (wlExcl) {
            const reason = ((root.querySelector("[data-wl-excl-reason]") || {}).value || "").trim();
            if (!reason) { K.toast("Say why this is excluded."); return; }
            const cur = wlCurrent().row;
            const payload = bulkPayload("exclude", allSel({ wl: true, group: cur.group, sub: cur.sub, count: cur.ops, digest: cur.digest }), { reason });
            dispatch("bulk", payload); toastReview(payload); wlAdvance();
            return;
        }
        const wlItems = event.target.closest("[data-wl-items]");
        if (wlItems) {
            const p = JSON.parse(wlItems.dataset.wlItems);
            s.dtab = "all"; s.where = false; s.pick = {}; s.allSel = null;
            dispatch("view", Object.assign({ view: "groups" }, p));
            drawDecide();
            return;
        }
        const wlDest = event.target.closest("[data-wl-dest-use]");
        if (wlDest) {
            const cur = wlCurrent().row;
            if (cur && cur.rec && cur.rec.workspace) {
                const gid = cur.gid;
                dispatch("dest_set", { gid, value: recToValue(cur.rec) });
                destAnswered(gid, cur.label, cur.family, `${cur.label} will land in ${cur.rec.workspace.name}.`);
                wlAdvance();
            }
            return;
        }
        const aspectGo = event.target.closest("[data-wl-aspect-go]");
        if (aspectGo) { s.wlAspect = aspectGo.dataset.wlAspectGo; drawDecide(); return; }
        const wlApply = event.target.closest("[data-wl-apply]");
        if (wlApply) {
            const form = wlApply.closest("[data-group-form]");
            const scope = JSON.parse(wlApply.dataset.scope);
            const typed = ((form && form.querySelector("[data-group-value]")) || {}).value;
            const value = wlApply.dataset.rec !== undefined && !(wlApply.dataset.aspect === "connection" && (typed || "").trim()) ? wlApply.dataset.rec : (typed || "").trim();
            if (!value) { K.toast("Choose or type an answer first."); return; }
            const extra = { intent: wlApply.dataset.intent, aspect: wlApply.dataset.aspect, value };
            const payload = bulkPayload("set", allSel(Object.assign({ wl: true }, scope)), extra);
            dispatch("bulk", payload);
            K.toast(`Applied to ${num(scope.count)} change(s).`, { undo: () => dispatch("bulk", bulkPayload("unset", { undo_key: payload.undo_key }, { intent: extra.intent, aspect: extra.aspect })), hold: () => !!model.get("busy") || !!s.pending });
            wlAdvance();
            return;
        }
        const dUse = event.target.closest("[data-dest-use]");
        if (dUse) {
            const row = (destView().rows || []).find((r) => r.gid === dUse.dataset.destUse);
            if (row && row.recommendation) dispatch("dest_set", { gid: row.gid, value: recToValue(row.recommendation) });
            return;
        }
        const dClear = event.target.closest("[data-dest-clear]");
        if (dClear) { dispatch("dest_set", { gid: dClear.dataset.destClear, value: null }); return; }
        const dAlt = event.target.closest("[data-wl-dest-alt]");
        if (dAlt) {
            const gid = dAlt.dataset.wlDestAlt, value = JSON.parse(dAlt.dataset.alt || "{}");
            dispatch("dest_set", { gid, value });
            destAnswered(gid, dAlt.dataset.label, "", `${dAlt.dataset.label || "It"} will land in ${(value.workspace || {}).name || "the chosen workspace"}.`);
            wlAdvance();
            return;
        }
        const dChoose = event.target.closest("[data-dest-choose]");
        if (dChoose) {
            s.pickGid = dChoose.dataset.destChoose; s.pickLabel = dChoose.dataset.label; s.pickFamily = dChoose.dataset.family;
            s.pickState = dChoose.dataset.pickWs ? { query: "", domain: dChoose.dataset.pickDom || null, workspace: dChoose.dataset.pickWs, workspaceName: dChoose.dataset.pickWsName || "" } : { query: "", domain: null }; s.createForm = dChoose.dataset.createFirst !== undefined ? { name: "", capacity: "", domain: "", lakehouse: "" } : null;
            s.pickFocusInit = true;
            pickRequest({ start: true });
            drawDecide();
            return;
        }
        const dPage = event.target.closest("[data-dest-page]");
        if (dPage) { dispatch("dest_view", { offset: Math.max(0, Number(dPage.dataset.destPage)) }); return; }
        if (event.target.closest("[data-accept-preview]")) { s.acceptConfirm = false; dispatch("dest_accept_preview", {}); return; }
        if (event.target.closest("[data-accept-cancel]")) { s.acceptConfirm = false; dispatch("dest_accept_preview", { cancel: true }); return; }
        if (event.target.closest("[data-accept-apply]")) {
            const p = destView().preview || {};
            dispatch("dest_accept", { gids: p.gids || [], confirm: !!s.acceptConfirm });
            return;
        }
        if (event.target.closest("[data-pick-close]")) { s.pickGid = null; s.createForm = null; drawDecide(); return; }
        const pDom = event.target.closest("[data-pick-domain]");
        if (pDom) {
            const v = pDom.dataset.pickDomain;
            pickRequest({ state: { domain: v === "__all" ? null : v === "__none" ? "" : v, workspace: null, workspaceName: "", item: null } });
            return;
        }
        const pWs = event.target.closest("[data-pick-ws]");
        if (pWs) {
            if (pWs.getAttribute("aria-disabled") === "true") return;
            const pk = s.pickState = s.pickState || {};
            pk.workspace = pWs.dataset.pickWs; pk.workspaceName = pWs.dataset.name; pk.workspaceDomain = pWs.dataset.domain; pk.item = null;
            if (s.pickFamily === "shortcut") pickRequest(); else drawDecide();
            return;
        }
        const pPage = event.target.closest("[data-pick-page]");
        if (pPage) { pickRequest({ offset: Math.max(0, Number(pPage.dataset.pickPage)) }); return; }
        const pItem = event.target.closest("[data-pick-item]");
        if (pItem) { s.pickState.item = { id: pItem.dataset.pickItem, name: pItem.dataset.name }; s.pickState.newLakehouse = ""; drawDecide(); return; }
        if (event.target.closest("[data-pick-confirm]")) {
            const pk = s.pickState || {};
            const p = destPick();
            const ws = (p.workspaces || []).find((w) => w.id === pk.workspace);
            const domId = (ws && ws.domainId) || pk.domain || null;
            const value = { workspace: { id: pk.workspace, name: pk.workspaceName }, lakehouse: null, domain: domId ? { id: domId, name: ((p.domains || []).find((d) => d.id === domId) || {}).name || "" } : null };
            if (s.pickFamily === "shortcut") {
                if (pk.item) value.lakehouse = pk.item;
                else if ((pk.newLakehouse || "").trim()) value.lakehouse = { new: { name: pk.newLakehouse.trim() } };
                else { K.toast("Choose a lakehouse, or name a new one."); return; }
            }
            const gid = s.pickGid, lbl = s.pickLabel, fam = s.pickFamily; s.pickGid = null;
            dispatch("dest_set", { gid, value });
            destAnswered(gid, lbl, fam, `${lbl || "It"} will land in ${pk.workspaceName || "the chosen workspace"}.`);
            return;
        }
        if (event.target.closest("[data-pick-newlh-use]")) { s.pickState = s.pickState || {}; if (!s.pickState.newLakehouse) s.pickState.newLakehouse = `lh_${((s.pickState.workspaceName || "landing").toLowerCase().match(/[a-z0-9]+/g) || ["landing"]).join("_")}`; s.pickState.item = null; drawDecide(); return; }
        if (event.target.closest("[data-create-open]")) { const pk0 = s.pickState || {}; s.createForm = s.createForm || { name: "", capacity: "", domain: pk0.domain || "", lakehouse: "" }; drawDecide(); const n = root.querySelector('[data-create="name"]'); if (n) n.focus(); return; }
        if (event.target.closest("[data-create-cancel]")) { s.createForm = null; drawDecide(); return; }
        if (event.target.closest("[data-create-save]")) {
            const cf = s.createForm || {}, p = destPick();
            if (!(cf.name || "").trim()) { K.toast("Name the new workspace."); return; }
            if (!cf.capacity) { K.toast("Choose a capacity for the new workspace."); return; }
            const cap = (p.capacities || []).find((c) => c.id === cf.capacity) || {};
            const dom = (p.domains || []).find((d) => d.id === cf.domain);
            const nw = { name: cf.name.trim(), capacity_id: cf.capacity, capacity_name: cap.displayName || "" };
            if (dom) { nw.domain_id = dom.id; nw.domain_name = dom.name; }
            const value = { workspace: { new: nw }, lakehouse: null, domain: dom ? { id: dom.id, name: dom.name } : null };
            if (s.pickFamily === "shortcut") {
                if (!(cf.lakehouse || "").trim()) { K.toast("Name the new lakehouse."); return; }
                value.lakehouse = { new: { name: cf.lakehouse.trim() } };
            }
            const gid = s.pickGid, lbl = s.pickLabel, fam = s.pickFamily; s.pickGid = null; s.createForm = null;
            dispatch("dest_set", { gid, value });
            destAnswered(gid, lbl, fam, `${lbl || "It"} will land in the new workspace ${nw.name}.`);
            return;
        }
        const queueBtn = event.target.closest("[data-queue]");
        if (queueBtn) { s.dtab = "all"; s.where = false; s.pickGid = null; s.pick = {}; s.allSel = null; s.confirm = null; s.groupForm = null; s.expanded = null; dispatch("view", { view: "groups", queue: queueBtn.dataset.queue }); return; }
        const chip = event.target.closest("[data-chip]");
        if (chip) { const p = decideView().params || {}; s.allSel = null; dispatch("view", { view: "groups", [chip.dataset.chip]: !p[chip.dataset.chip] }); return; }
        const gToggle = event.target.closest("[data-group-toggle]");
        if (gToggle) { s.gopen = s.gopen || {}; s.gopen[gToggle.dataset.groupToggle] = !s.gopen[gToggle.dataset.groupToggle]; drawDecide(); return; }
        const subExpand = event.target.closest("[data-sub-expand]");
        if (subExpand) {
            const key = subExpand.dataset.subExpand;
            if (s.expanded === key) { s.expanded = null; drawDecide(); return; }
            s.expanded = key;
            const [group, sub] = key.split("|");
            dispatch("view", { view: "items", group, sub });
            return;
        }
        if (event.target.closest("[data-all-matching]")) { s.pick = {}; s.allSel = allSel({ count: decideView().rows_total, digest: decideView().rows_digest }); s.allSel.label = ""; drawDecide(); return; }
        const scopeBtn = event.target.closest("[data-select-scope]");
        if (scopeBtn) { s.pick = {}; s.allSel = allSel(JSON.parse(scopeBtn.dataset.selectScope)); s.allSel.label = scopeBtn.dataset.label || ""; drawDecide(); return; }
        if (event.target.closest("[data-clear-selection]")) { s.pick = {}; s.allSel = null; drawDecide(); return; }
        const bulkBtn = event.target.closest("[data-bulk]");
        if (bulkBtn) {
            const op = bulkBtn.dataset.bulk, n = selectionCount();
            const extra = { reason: s.bulkReason || "", wave: s.bulkWave || "", level: s.bulkLevel || "", until: op === "defer" ? (s.bulkUntil || "").trim() : "" };
            const payload = bulkPayload(op, currentSelection(), extra);
            const text = { defer: extra.until ? `Later, until '${extra.until}'` : "Defer", exclude: "Exclude", acknowledge: "Acknowledge", reopen: "Reopen", wave: `Set wave '${extra.wave || "none"}' on`, priority: `Set priority '${extra.level || "none"}' on` }[op];
            askConfirm(`${text} ${num(n)} change(s)? Changes moved to Later or Skipped leave the plan until reopened; approvals of edited changes no longer apply. Nothing changes in Fabric.`, payload);
            return;
        }
        if (event.target.closest("[data-confirm]") && s.confirm) { const payload = s.confirm.payload; s.confirm = null; s.pick = {}; s.allSel = null; xClearPick(); dispatch("bulk", payload); toastReview(payload); return; }
        if (event.target.closest("[data-confirm-cancel]")) { s.confirm = null; drawDecide(); return; }
        const gDecide = event.target.closest("[data-group-decide]");
        if (gDecide) { s.groupForm = s.groupForm === gDecide.dataset.groupDecide ? null : gDecide.dataset.groupDecide; drawDecide(); return; }
        if (event.target.closest("[data-group-cancel]")) { s.groupForm = null; drawDecide(); return; }
        const gSave = event.target.closest("[data-group-save]");
        if (gSave) {
            const form = gSave.closest("[data-group-form]");
            const input = form && form.querySelector("[data-group-value]");
            const value = input ? input.value.trim() : "";
            if (!value) return;
            const scope = JSON.parse(gSave.dataset.groupSave);
            const n = Number(gSave.dataset.count) || 0;
            const payload = bulkPayload("set", allSel(scope), { intent: gSave.dataset.intent, aspect: gSave.dataset.aspect, value });
            s.groupForm = null;
            askConfirm(`Record '${value}' as the ${label(gSave.dataset.aspect)} of ${num(n)} change(s)? Approvals of edited changes no longer apply. Nothing changes in Fabric.`, payload);
            return;
        }
        const detailBtn = event.target.closest("[data-detail]");
        if (detailBtn) { s.detailOp = detailBtn.dataset.detail; s.detailFrom = s.tab; if (s.tab === "decide" && dtab() === "worklist" && !s.side) s.side = true; if (s.tab === "decide") drawDecide(); else if (s.tab === "execute") drawExecute(); dispatch("detail", { op_id: s.detailOp }); return; }
        if (event.target.closest("[data-detail-close]")) { s.detailOp = null; s.detailFrom = null; model.set("detail", {}); dispatch("detail", { op_id: "" }); return; }
        const oneBtn = event.target.closest("[data-one]");
        if (oneBtn) { const payload = JSON.parse(oneBtn.dataset.one); dispatch("bulk", payload); toastReview(payload); return; }
        const deferBtn = event.target.closest("[data-detail-defer]");
        if (deferBtn) {
            const until = ((root.querySelector("[data-detail-until]") || {}).value || "").trim();
            const dPayload = bulkPayload("defer", { op_ids: [deferBtn.dataset.detailDefer] }, { until });
            dispatch("bulk", dPayload); toastReview(dPayload);
            return;
        }
        const exBtn = event.target.closest("[data-detail-exclude]");
        if (exBtn) {
            const reason = (root.querySelector("[data-detail-reason]") || {}).value || "";
            if (!reason.trim()) { s.confirm = null; model.set("status", { message: "Give a reason to exclude it.", kind: "error" }); drawStatus(); return; }
            const exPayload = bulkPayload("exclude", { op_ids: [exBtn.dataset.detailExclude] }, { reason });
            dispatch("bulk", exPayload); toastReview(exPayload);
            return;
        }
        const assignBtn = event.target.closest("[data-detail-assign]");
        if (assignBtn) {
            const actor = (root.querySelector("[data-detail-assignee]") || {}).value || "";
            dispatch("organize", { op_ids: [assignBtn.dataset.detailAssign], field: "assign", actor: actor.trim(), scope: "" });
            return;
        }
        const setBtn = event.target.closest("[data-detail-set]");
        if (setBtn) {
            const d = (model.get("detail") || {}).operation || {};
            const field = setBtn.dataset.detailSet;
            const value = field === "wave" ? (root.querySelector("[data-detail-wave]") || {}).value || "" : (root.querySelector("[data-detail-level]") || {}).value || "";
            dispatch("bulk", bulkPayload(field, { op_ids: [d.op_id] }, field === "wave" ? { wave: value } : { level: value }));
            return;
        }

        const sugKey = event.target.closest("[data-sug-accept],[data-sug-reject]");
        if (sugKey) {
            const accept = sugKey.hasAttribute("data-sug-accept");
            const item = accept ? sugKey.dataset.sugAccept : sugKey.dataset.sugReject;
            delete s.sugSelect[item];
            dispatch(accept ? "suggestion_accept" : "suggestion_reject", { items: [item], reason: s.sugReason || "" });
            return;
        }
        const sugBulk = event.target.closest("[data-sug-accept-selected],[data-sug-reject-selected]");
        if (sugBulk) {
            const items = Object.keys(s.sugSelect || {}).filter((k) => s.sugSelect[k]);
            s.sugSelect = {};
            dispatch(sugBulk.hasAttribute("data-sug-accept-selected") ? "suggestion_accept" : "suggestion_reject", { items, reason: s.sugReason || "" });
            return;
        }
        const propBtn = event.target.closest("[data-proposal-accept],[data-proposal-reject]");
        if (propBtn) {
            // Exactly the proposal's open changes as summarized on screen.
            const accept = propBtn.hasAttribute("data-proposal-accept");
            dispatch(accept ? "suggestion_accept" : "suggestion_reject", { proposal_id: accept ? propBtn.dataset.proposalAccept : propBtn.dataset.proposalReject, digest: propBtn.dataset.digest, reason: s.sugReason || "" });
            return;
        }
        const propFilter = event.target.closest("[data-proposal-filter]");
        if (propFilter) { dispatch("view", { view: "suggestions", proposal_id: propFilter.dataset.proposalFilter }); return; }
        const seen = event.target.closest("[data-review-seen]");
        if (seen) { dispatch("review_seen", { comment_id: seen.dataset.reviewSeen }); return; }
        const commentSave = event.target.closest("[data-comment-save]");
        if (commentSave) {
            const subject = commentSave.dataset.commentSave;
            const input = root.querySelector(`[data-comment-input="${CSS.escape(subject)}"]`);
            s.openComments = subject;
            dispatch("comment", { subject, text: input ? input.value : "" });
            return;
        }
        if (event.target.closest("[data-unlock]")) { model.set("busy", false); s.busySince = null; s.heardAt = Date.now(); draw(); return; }
        const orgBtn = event.target.closest("[data-org-assign],[data-org-wave],[data-org-priority]");
        if (orgBtn) {
            const tv = view("tasks");
            const field = orgBtn.hasAttribute("data-org-assign") ? "assign" : orgBtn.hasAttribute("data-org-wave") ? "wave" : "priority";
            const selection = s.taskAll && s.taskAll.count === tv.total
                ? { all_matching: Object.assign({}, tv.params || {}, { count: tv.total }) }
                : { op_ids: Object.keys(s.taskSelect || {}).filter((k) => s.taskSelect[k]) };
            s.taskSelect = {}; s.taskAll = null;
            dispatch("organize", Object.assign(selection, { field }, s.org || {}));
            return;
        }
        const waveApprove = event.target.closest("[data-wave-approve]");
        if (waveApprove) {
            // Approve exactly the wave's ready operations as summarized (FR-11, AC-53.2).
            const wave = waveApprove.dataset.waveApprove;
            const w = ((model.get("tasks") || {}).waves || []).find((x) => x.wave === wave) || {};
            dispatch("approve_wave", { wave, ready_digest: w.ready_digest, count: w.ready });
            return;
        }
        const waveExecute = event.target.closest("[data-wave-execute]");
        if (waveExecute) { s.paused = false; dispatch("execute_wave", { wave: waveExecute.dataset.waveExecute }); return; }
        const contSave = event.target.closest("[data-cont-save]");
        if (contSave) {
            const key = contSave.dataset.contSave;
            const val = (attr) => { const x = root.querySelector(`[${attr}="${CSS.escape(key)}"]`); return x ? x.value : ""; };
            dispatch("continuity", { check: key, status: val("data-cont-status"), evidence: val("data-cont-evidence"), source: val("data-cont-source") });
            return;
        }
        if (event.target.closest("[data-readiness-download]")) {
            const blob = new Blob([model.get("readiness_md") || ""], { type: "text/markdown" });
            const a = document.createElement("a");
            a.href = URL.createObjectURL(blob);
            a.download = "purview-retirement-readiness.md";
            a.click();
            setTimeout(() => URL.revokeObjectURL(a.href), 1000);
            return;
        }
        if (event.target.closest("[data-readiness]")) { dispatch("landing_readiness"); return; }
        if (event.target.closest("[data-closeout]")) { dispatch("closeout"); return; }
        const closeoutAccept = event.target.closest("[data-closeout-accept]");
        if (closeoutAccept) { const note = root.querySelector("[data-closeout-note]"); dispatch("closeout_accept", { fingerprint: closeoutAccept.dataset.closeoutAccept, note: note ? note.value : "" }); return; }
        const closeoutExport = event.target.closest("[data-closeout-export]");
        if (closeoutExport) {
            const f = closeoutExport.dataset.closeoutExport;
            s.exportsAsked = Object.assign(s.exportsAsked || {}, { [f]: true });
            dispatch("closeout_export", { format: f });
            K.toast(model.get("busy") ? "Requested; it downloads after the current step." : "Requested; it downloads when ready.");
            if (s.tab === "readiness") drawReadiness();
            return;
        }
        const assessmentBtn = event.target.closest("[data-assessment]");
        if (assessmentBtn) { dispatch("assessment", { format: assessmentBtn.dataset.assessment || "html" }); return; }        const inputSave = event.target.closest("[data-input-save]");
        if (inputSave) {
            const subject = inputSave.dataset.inputSave, aspect = inputSave.dataset.aspect;
            const input = root.querySelector(`[data-input="${CSS.escape(subject)}"][data-aspect="${CSS.escape(aspect)}"]`);
            dispatch("decide", { subject, aspect, value: input ? input.value.trim() : "" });
            return;
        }
        const undoOne = event.target.closest("[data-undo-one]");
        if (undoOne && !undoOne.disabled) {
            s.undoSelect = { [undoOne.dataset.undoOne]: true };
            dispatch("undo_plan", { task_ids: [undoOne.dataset.undoOne] });
            return;
        }
        if (event.target.closest("[data-undo-plan]")) {
            dispatch("undo_plan", { task_ids: Object.keys(s.undoSelect || {}).filter((k) => s.undoSelect[k]) });
            return;
        }
        if (event.target.closest("[data-undo-approve]")) {
            // Approve exactly the reversals summarized on screen (FR-11 applies to undo too, AC-32.3).
            const u = model.get("undo") || {};
            dispatch("undo_approve", { digest: u.reversible_digest, count: u.reversible });
            return;
        }
        if (event.target.closest("[data-undo-execute]")) { dispatch("undo_execute"); return; }
        if (event.target.closest("[data-pause]")) { s.paused = true; dispatch("pause"); return; }
        if (event.target.closest("[data-cancel]")) { s.paused = true; dispatch("cancel"); return; }
        const edit = event.target.closest("[data-edit]");
        if (edit) { s.editing = edit.dataset.edit; drawLater(); return; }
        const save = event.target.closest("[data-edit-save]");
        if (save) {
            const input = root.querySelector(`[data-edit-input="${CSS.escape(save.dataset.editSave)}"]`);
            s.editing = null;
            dispatch("decide", { subject: save.dataset.editSave, aspect: "value", value: input ? input.value : "" });
            return;
        }
        const attest = event.target.closest("[data-attest]");
        if (attest) {
            // Two clicks: an attestation is an explicit, recorded review (AC-25.8).
            if (s.confirmAttest !== attest.dataset.attest) { s.confirmAttest = attest.dataset.attest; drawLater(); return; }
            s.confirmAttest = null;
            dispatch("decide", { subject: attest.dataset.attest, aspect: "attest", value: true });
            return;
        }
        const download = event.target.closest("[data-report],[data-diagnostics]");
        if (download) {
            const isReport = download.hasAttribute("data-report");
            const text = isReport ? model.get("report_md") : model.get("diagnostics");
            const blob = new Blob([text || ""], { type: isReport ? "text/markdown" : "application/json" });
            const a = document.createElement("a");
            a.href = URL.createObjectURL(blob);
            a.download = isReport ? "purview-to-fabric-report.md" : "purview-to-fabric-diagnostics.json";
            a.click();
            setTimeout(() => URL.revokeObjectURL(a.href), 1000);
        }
    });
    root.addEventListener("input", (event) => {
        if (event.target.matches("input[data-org]")) { s.org = s.org || {}; s.org[event.target.dataset.org] = event.target.value; }
        if (event.target.matches("[data-ask-field]")) { s.ask = s.ask || {}; s.ask[event.target.dataset.askField] = event.target.value; return; }
        if (event.target.matches("[data-sug-reason]")) { s.sugReason = event.target.value; }
        if (event.target.matches("[data-bulk-reason]")) { s.bulkReason = event.target.value; }
        if (event.target.matches("[data-bulk-wave]")) { s.bulkWave = event.target.value; }
        if (event.target.matches("[data-bulk-until]")) { s.bulkUntil = event.target.value; }
        if (event.target.matches("[data-view-name]")) { s.viewName = event.target.value; }
        if (event.target.matches("[data-conn-search]")) {
            const pos = event.target.selectionStart;
            s.connSearch = event.target.value; drawDecide();
            const i = root.querySelector("[data-conn-search]"); if (i) { i.focus(); try { i.setSelectionRange(pos, pos); } catch (e) { /* not a text input */ } }
        }
        if (event.target.matches("[data-create]")) { s.createForm = s.createForm || {}; s.createForm[event.target.dataset.create] = event.target.value; }
        if (event.target.matches("[data-pick-newlh]")) { s.pickState = s.pickState || {}; s.pickState.newLakehouse = event.target.value; s.pickState.item = null; }
    });
    root.addEventListener("change", (event) => {
        if (policyChange(event)) return;
        if (event.target.matches("[data-ready-pick]")) {
            s.readySel = s.readySel || {};
            const had = !!s.readySel[event.target.dataset.readyPick];
            if (event.target.checked) s.readySel[event.target.dataset.readyPick] = event.target.dataset.fp;
            else delete s.readySel[event.target.dataset.readyPick];
            if (had !== event.target.checked) drawExecute();
            return;
        }
        if (event.target.matches("[data-tpl]")) { polDraft()._structure = templateValue(); polSimulate(); return; }
        if (event.target.matches("[data-obj-search]")) { dispatch("objects", { query: event.target.value.trim() }); return; }
        if (event.target.matches("select[data-obj-curation]")) { dispatch("objects", { curation: event.target.value }); return; }
        if (event.target.matches("[data-obj-by]")) { dispatch("objects", { by: event.target.value }); return; }
        if (event.target.matches("[data-obj-source]")) { dispatch("objects", { source: event.target.value }); return; }
        if (event.target.matches("[data-obj-kind]")) { dispatch("objects", { kind: event.target.value }); return; }
        if (event.target.matches("[data-obj-group]")) { dispatch("objects", { group: event.target.value }); return; }
        if (event.target.matches("[data-dest-search]")) { dispatch("dest_view", { offset: 0, query: event.target.value.trim() }); return; }
        if (event.target.matches("[data-dest-status]")) { dispatch("dest_view", { offset: 0, status: event.target.value }); return; }
        if (event.target.matches("[data-pick-search]")) { pickRequest({ state: { query: event.target.value.trim() } }); return; }
        if (event.target.matches("[data-accept-confirm]")) { s.acceptConfirm = event.target.checked; drawDecide(); return; }
        if (event.target.matches("select[data-create]")) { s.createForm = s.createForm || {}; s.createForm[event.target.dataset.create] = event.target.value; return; }
        if (event.target.matches("[data-h-who]")) { dispatch("view", { view: histView(), who: event.target.value }); return; }
        if (event.target.matches("[data-h-since], [data-h-until]")) { dispatch("view", { view: histView(), when: "custom", [event.target.matches("[data-h-since]") ? "since" : "until"]: event.target.value }); return; }
        if (event.target.matches("[data-view-search]")) { dispatch("view", { view: event.target.dataset.viewSearch, query: event.target.value.trim() }); return; }
        if (event.target.matches("[data-decide-search]")) { s.pick = {}; s.allSel = null; dispatch("view", { view: "groups", query: event.target.value.trim() }); return; }
        if (event.target.matches("[data-facet]")) { s.pick = {}; s.allSel = null; dispatch("view", { view: "groups", [event.target.dataset.facet]: event.target.value }); return; }
        if (event.target.matches("[data-show-hidden]")) { s.allSel = null; dispatch("view", { view: "groups", show_hidden: event.target.checked }); return; }
        if (event.target.matches("[data-match-all]")) { dispatch("view", { view: "matches", all: event.target.checked ? "1" : "" }); return; }
        if (event.target.matches("[data-bulk-level]")) { s.bulkLevel = event.target.value; return; }
        if (event.target.matches("[data-sort]")) { dispatch("view", { view: "groups", sort: event.target.value }); return; }
        if (event.target.matches("[data-group-aspect]")) { s.groupAspect = event.target.value; drawDecide(); return; }
        if (event.target.matches("[data-item-pick]")) {
            s.pick = s.pick || {}; s.allSel = null;
            s.pick[event.target.dataset.itemPick] = event.target.checked;
            drawDecide();
            return;
        }
        if (event.target.matches("[data-sug-select]")) {
            s.sugSelect = s.sugSelect || {};
            s.sugSelect[event.target.dataset.sugSelect] = event.target.checked;
            drawSuggestions();
            return;
        }
        if (event.target.matches("[data-task-select-all]")) {
            s.taskSelect = s.taskSelect || {}; s.taskAll = null;
            viewRows("tasks").forEach((o) => { s.taskSelect[o.op_id] = event.target.checked; });
            drawTasks();
            return;
        }
        if (event.target.matches("[data-task-select-matching]")) {
            s.taskSelect = {};
            s.taskAll = event.target.checked ? { count: view("tasks").total } : null;
            drawTasks();
            return;
        }
        if (event.target.matches("[data-task-select]")) {
            s.taskSelect = s.taskSelect || {}; s.taskAll = null;
            s.taskSelect[event.target.dataset.taskSelect] = event.target.checked;
            drawTasks();
            return;
        }
        if (event.target.matches("[data-task-filter]")) { s.taskSelect = {}; s.taskAll = null; dispatch("view", { view: "tasks", [event.target.dataset.taskFilter]: event.target.value }); return; }
        if (event.target.matches("select[data-org]")) { s.org = s.org || {}; s.org[event.target.dataset.org] = event.target.value; return; }
        // Show who was picked (role, group, or not in the list) once a value is chosen.
        if (event.target.matches('input[data-org="actor"]')) { s.org = s.org || {}; s.org.actor = event.target.value; drawTasks(); return; }
        if (event.target.matches("[data-undo-select]")) {
            s.undoSelect = s.undoSelect || {};
            s.undoSelect[event.target.dataset.undoSelect] = event.target.checked;
            drawHistory();
            return;
        }
        if (event.target.matches("[data-prereq]")) {
            // A person records guided setup done outside the tool (AC-21.2); it is attributed to them.
            dispatch("decide", { subject: event.target.dataset.prereq, aspect: `prereq:${event.target.dataset.key}`, value: event.target.checked });
            return;
        }
        if (event.target.matches("[data-multi]")) {
            const subject = event.target.dataset.multi, aspect = event.target.dataset.aspect;
            const value = [...root.querySelectorAll(`[data-multi="${CSS.escape(subject)}"][data-aspect="${CSS.escape(aspect)}"]`)].filter((b) => b.checked).map((b) => b.value);
            dispatch("decide", { subject, aspect, value });
            return;
        }
        if (event.target.matches("[data-asset-filter]")) { dispatch("view", { view: "assets", disposition: event.target.value }); return; }
        if (event.target.matches("[data-include]")) {
            dispatch("decide", { subject: event.target.dataset.include, aspect: "include", value: event.target.checked });
        }
        if (event.target.matches("[data-choice]") && event.target.value) {
            const aspect = event.target.dataset.aspect;
            const raw = event.target.value;
            const value = aspect === "overwrite" ? raw === "overwrite" : raw;
            dispatch("decide", { subject: event.target.dataset.choice, aspect, value });
        }
        if (event.target.matches("[data-match]") && event.target.value) {
            const value = event.target.value === "none" ? null : JSON.parse(event.target.value);
            dispatch("decide", { subject: event.target.dataset.match, aspect: "match", value });
        }
    });
    model.on("change:execution", () => {
        const ex = model.get("execution") || {};
        // Execution runs in small batches so Pause and Cancel take effect between them (FR-18).
        if (ex.running && !s.paused) setTimeout(() => { if (!s.paused) dispatch("execute_continue"); }, 50);
    });
    // Any answer from the notebook means it picked the request up.
    const VIEW_TRAITS = __VIEWS__.map((name) => `view_${name}`);
    ["status", "busy", "progress", "detail", "dest_view", "dest_pick", "wl_card", "objects", "policy", ...VIEW_TRAITS].forEach((name) => model.on(`change:${name}`, () => { s.pending = null; }));
    // A busy view with no message from the notebook for a long time may have missed
    // the update that ends the step; the controls can then be unlocked here. A step
    // that is still running keeps its order: the notebook runs one action at a time.
    s.heardAt = Date.now();
    // A view restored from a saved notebook after the kernel restarted belongs to a
    // widget that no longer exists there: anything it sends makes the kernel print
    // "No such comm" (seen in Fabric, above the new widget). It sends nothing on its
    // own until its kernel has spoken to it.
    s.kernelHeard = false;
    ["status", "busy", "progress", "plan", "done", "policy", "home", "connections", "conn_create"].forEach((name) => model.on(`change:${name}`, () => { s.kernelHeard = true; }));
    ["status", "busy", "progress", "plan", "execution", "snapshot", "connection", "undo", "history", "tasks", "readiness", "closeout", "assessment", "device_code", "suggestions", "decide", "detail", "dest_view", "dest_pick", "conn_create", ...VIEW_TRAITS].forEach((name) => model.on(`change:${name}`, () => { s.heardAt = Date.now(); }));
    s.exportParts = {};
    model.on("change:export", () => {
        const x = model.get("export") || {};
        if (!x.id) return;
        if (s.exportsAsked && x.kind && s.exportsAsked[x.kind]) { delete s.exportsAsked[x.kind]; if (s.tab === "readiness") scheduleDraw("closeout"); }
        const parts = (s.exportParts[x.id] = s.exportParts[x.id] || []);
        parts[x.index] = x.data;
        if (parts.filter((p) => p !== undefined).length !== x.total) return;
        delete s.exportParts[x.id];
        const ext = String(x.name || "").split(".").pop();
        const blob = new Blob([(ext === "csv" ? "\ufeff" : "") + parts.join("")], { type: ext === "html" ? "text/html" : ext === "json" ? "application/json" : "text/csv" });
        const a = document.createElement("a");
        a.href = URL.createObjectURL(blob);
        a.download = x.name || "export.csv";
        a.click();
        setTimeout(() => URL.revokeObjectURL(a.href), 1000);
    });
    model.on("change:decide", () => { s.pendingScope = null; });
    model.on("change:done", () => { s.pending = null; drawStatus(); });
    model.on("change:form", () => {
        s.form = Object.assign({}, s.form, model.get("form") || {});
        connectPane.querySelectorAll("[data-form]").forEach((input) => { input.value = s.form[input.dataset.form] || ""; });
        draw();
    });
    // A new connection may need its saved plan loaded again.
    model.on("change:connection", () => { if (!plan().plan_id) s.savedAsked = false; });
    model.on("change:tab", () => { s.tab = model.get("tab") || s.tab; draw(); });
    ["dark_mode", "workspaces", "lakehouses", "picker_loading", "connection", "preflight", "snapshot", "extractions", "coverage", "snapshots", "events", "operations", "progress", "busy", "status", "plan", "execution", "history", "undo", "reassessment", "landing", "tasks", "readiness", "closeout", "device_code", "suggestions", "decide", "detail", "dest_view", "dest_pick", "connections", "home", "explore", "wl_card", "objects", "policy", ...VIEW_TRAITS].forEach((name) => model.on(`change:${name}`, () => scheduleDraw(name)));
    model.on("change:policy", () => {
        const p = pol();
        // The simulation answering the latest edit ends "simulating" (AC-92.8).
        if (p.sim && (p.sim.seq == null || p.sim.seq === s.polSimSeq)) s.polSimulating = false;
        if (p.new_rule && JSON.stringify(p.new_rule) !== s.polNewSeen) {
            s.polNewSeen = JSON.stringify(p.new_rule);
            if (s.polRememberAction) { const a = s.polRememberAction; s.polRememberAction = null; dispatch(a.action, a.payload); }
            const d = polDraft();
            if (s.polRemember && !s.polDirty) {
                // Remember as a rule: the rule is saved at once (one click), with Undo.
                s.polRemember = null;
                const prev = JSON.parse(JSON.stringify(d));
                if (!(d.user_rules || []).some((r) => r.id === p.new_rule.id)) d.user_rules = (d.user_rules || []).concat([Object.assign({ enabled: true }, p.new_rule)]);
                const draft = JSON.parse(JSON.stringify(d));
                polDiscard();
                dispatch("policy_save", { draft });
                K.toast("Rule added to Policy", { action: { label: "View", run: () => openRule(p.new_rule.id) }, undo: () => dispatch("policy_save", { draft: prev }) });
            } else if (!(d.user_rules || []).some((r) => r.id === p.new_rule.id)) { d.user_rules = (d.user_rules || []).concat([p.new_rule]); s.dtab = "policy"; s.polTab = "rules"; polSimulate(); }
        }
        if (p.imported_draft && p.imported_draft.value && JSON.stringify(p.imported_draft) !== s.polImportSeen) {
            s.polImportSeen = JSON.stringify(p.imported_draft);
            s.polDraft = JSON.parse(JSON.stringify(p.imported_draft.value)); s.polDirty = true;
        }
        if (!s.polDirty) s.polDraft = null;
    });
    draw();
    if (model.get("auto_connect") && !connected()) {
        model.set("auto_connect", false);
        // Shown at once: the kernel may still be starting Spark when the widget appears.
        model.set("status", { message: "Preparing: connecting to the Purview account and opening the migration state. In a new Spark session the first lakehouse read starts Spark, which can take a minute or two.", kind: "info" });
        dispatch("connect", { form: Object.assign({}, s.form), auto: true });
    }
}
export default { render };
"""

_WIDGET_JS = (
    _WIDGET_JS.replace("__SLLS_ATTRIBUTION__", _ui_render_attribution_html())
    .replace("__I_SUN__", _UI_ICONS["sun"])
    .replace("__I_MOON__", _UI_ICONS["moon"])
    .replace("__I_FULLSCREEN__", _UI_ICONS["fullscreen"])
    .replace("__I_FULLSCREEN_EXIT__", _UI_ICONS["fullscreen_exit"])
    .replace("__I_SWAP__", _UI_ICONS["swap"])
    .replace("__I_REFRESH__", _UI_ICONS["refresh"])
    .replace("__I_SEARCH__", _UI_ICONS["search"])
    .replace("__I_LINK__", _UI_ICONS["link"])
    .replace("__I_SHIELD__", _UI_ICONS["shield_check"])
    .replace("__I_SCAN__", _UI_ICONS["scan_search"])
    .replace("__I_BOOK__", _UI_ICONS["book"])
    .replace("__I_DATABASE__", _UI_ICONS["database"])
    .replace("__I_WORKFLOW__", _UI_ICONS["workflow"])
    .replace("__I_PLAY__", _UI_ICONS["play"])
    .replace("__I_HISTORY__", _UI_ICONS["history"])
    .replace("__I_ALERT__", _UI_ICONS["alert"])
    .replace("__I_CHECK__", _UI_ICONS["check_circle"])
    .replace("__I_INFO__", _UI_ICONS["info"])
    .replace("__I_DOWNLOAD__", _UI_ICONS["download"])
    .replace("__I_SYNC__", _UI_ICONS["sync"])
    .replace("__I_USERS__", _UI_ICONS["users"])
    .replace("__I_HOME__", _UI_ICONS["home"])
    .replace("__I_SLIDERS__", _UI_ICONS["sliders"])
    .replace("__I_LIST_TREE__", _UI_ICONS["list_tree"])
    .replace("__I_TICK__", _UI_ICONS["check"])
    .replace("__I_GUIDED__", _UI_ICONS["guided"])
    .replace("__I_LATER__", _UI_ICONS["later"])
    .replace("__I_MINUS__", _UI_ICONS["minus"])
    .replace("__I_VERIFY__", _UI_ICONS["shield_check"])
    .replace("__P2F_OUTCOMES__", json.dumps(_OUTCOMES))
    .replace("__P2F_OUTCOME_NOTES__", json.dumps(_OUTCOME_NOTES))
    .replace("__VIEWS__", json.dumps(list(VIEWS)))
    .replace(
        "__GLANCE_ICONS__",
        json.dumps({name: _UI_ICONS[name] for name in _GLANCE_ICONS}),
    )
)
_WIDGET_JS = (
    _ui_fullscreen_setup_js()
    + "\n"
    + _UI_SEARCH_SELECT_JS
    + "\n"
    + _UI_KIT_JS
    + "\n"
    + _WIDGET_JS
)


# ---------------------------------------------------------------------------
# Python side
# ---------------------------------------------------------------------------
def _snapshot_summaries(state: contract.MigrationState) -> List[Dict[str, Any]]:
    object_counts: Dict[str, int] = {}
    for obj in state.records("source_objects"):
        object_counts[obj["snapshot_id"]] = object_counts.get(obj["snapshot_id"], 0) + 1
    return [
        {
            "snapshot_id": s["snapshot_id"],
            "started_at": s.get("started_at"),
            "completed_at": s.get("completed_at"),
            "status": s.get("status"),
            "actor": s.get("actor"),
            "objects": object_counts.get(s["snapshot_id"], 0),
        }
        for s in reversed(state.snapshots())
    ]


def _actor_label(event: Dict[str, Any]) -> Optional[str]:
    """The actor of an event, with the agent it declared it worked through."""

    via = (event.get("properties") or {}).get("via") or {}
    if isinstance(via, dict) and via.get("agent"):
        return f"{event.get('actor')} via {via['agent']}"
    return event.get("actor")


def _covers_text(rows: List[Dict[str, Any]]) -> Optional[str]:
    """What accepting these suggested changes decides, in words."""

    covers = [r.get("covers") for r in rows]
    if not covers or any(c is None for c in covers):
        return None
    if len(covers) == 1:
        return covers[0]["text"]
    total = sum(c["count"] for c in covers)
    return f"{total:,} change{'' if total == 1 else 's'}"


def _event_rows(state: contract.MigrationState) -> List[Dict[str, Any]]:
    events = sorted(
        state.records("events"), key=lambda e: e.get("at") or "", reverse=True
    )
    return [
        {"at": e.get("at"), "kind": e.get("kind"), "actor": _actor_label(e)}
        for e in events[:200]
    ]


_OP_FIELDS = (
    "op_id",
    "access_mapping",
    "fabric_role",
    "kind",
    "phase",
    "title",
    "drifted",
    "source_label",
    "destination_label",
    "before",
    "after",
    "requires",
    "disposition",
    "status",
    "blockers",
    "warnings",
    "irreversible",
    "choices",
    "choice",
    "choice_aspect",
    "editable",
    "included",
    "attestation",
    "depends_on",
    "fingerprint",
    "supersedes",
    "reverses",
    "note",
    "actor_permission",
    "run_blocked",
    "recommendation",
    "checklist",
    "inputs",
    "disclosures",
    "landing",
    "edit_value",
    "wave",
    "destination_group",
    "destination_account",
    "destination_group_label",
    "destination_source",
)


def _approval_state(
    op: Dict[str, Any], approved: Dict[str, str], approved_now: Dict[str, str]
) -> Optional[str]:
    """``approved`` (in this session), ``earlier`` (an earlier session's approval of
    this exact operation, which must be renewed; AC-46.5) or ``stale``."""

    if op["op_id"] in approved_now:
        return "approved" if approved_now[op["op_id"]] == op["fingerprint"] else "stale"
    if op["op_id"] in approved:
        return "earlier" if approved[op["op_id"]] == op["fingerprint"] else "stale"
    return None


# Requests listed per person (asked of them, and asked by them).
ASK_LIST_CAP = 50


def _ask_item(view: Dict[str, Any]) -> Dict[str, Any]:
    """One request as Requests lists it."""

    return {
        k: view.get(k)
        for k in (
            "id",
            "row",
            "label",
            "mode",
            "note",
            "by",
            "to",
            "at",
            "ops",
            "value_label",
            "open",
            "answer",
        )
    }


@_timed("publish.rows")
def _plan_size(plan: Any) -> int:
    """How many changes a saved plan holds (0 when unknown)."""

    try:
        return len((plan or {}).get("operations") or [])
    except Exception:
        return 0


def _operation_rows(
    operations: List[Dict[str, Any]],
    tasks: Dict[str, Dict[str, Any]],
    approved: Dict[str, str],
    approved_now: Optional[Dict[str, str]] = None,
) -> List[Dict[str, Any]]:
    rows = []
    for op in operations:
        task = tasks.get(op["op_id"]) or {}
        last = (task.get("outcomes") or [{}])[-1]
        approval = None
        if task.get("status") != contract.APPLIED:
            approval = _approval_state(
                op, approved, approved if approved_now is None else approved_now
            )
        assignment = assignment_of(op)
        rows.append(
            {k: op.get(k) for k in _OP_FIELDS}
            | {
                "approval": approval,
                "scope": op_scope(op),
                "assigned_actor": assignment["actor"],
                "assigned_principal": assignment["principal"],
                "assignee_key": assignee_key(assignment),
                "assigned_upn": friendly_upn(
                    (assignment["principal"] or {}).get("upn")
                ),
                "assigned_scope": assignment["scope"],
                "priority": (op.get("priority") or {}).get("level"),
                "priority_note": "; ".join(
                    str(x)
                    for x in (
                        (op.get("priority") or {}).get("rationale"),
                        (op.get("priority") or {}).get("evidence"),
                        (op.get("priority") or {}).get("evidence_source"),
                    )
                    if x
                )
                or None,
                "outcome": task.get("status"),
                "outcome_detail": plain_detail(last.get("detail")),
                "outcome_at": last.get("at"),
                "outcome_actor": last.get("actor"),
                "policy": _policy_note(op),
                "decided_by": _op_decided_by(op),
            }
        )
    return rows


_POLICY_NOTE_FIELDS = (
    "outcome",
    "rule",
    "title",
    "layer",
    "profile",
    "profile_label",
    "confidence",
    "rec_confidence",
    "settled",
    "waiting",
    "exception",
    "safety",
    "decided",
    "notes",
    "rules",
    "task",
    "matched",
)


def _policy_note(op: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """What a row shows of the policy's outcome on its operation (AC-92.9)."""

    note = op.get("policy")
    if not note:
        return None
    return {k: note[k] for k in _POLICY_NOTE_FIELDS if note.get(k) not in (None, "")}


def _op_decided_by(op: Dict[str, Any]) -> Optional[str]:
    """Who decided the operation's open question (AC-94.5): a rule, the person, or
    only the recommender."""

    note = op.get("policy") or {}
    if note.get("exception"):
        return "person"
    if note.get("decided") or (op.get("review_hidden") or {}).get("rule"):
        return "rule"
    if op.get("choice") is not None:
        return "person"
    if (op.get("recommendation") or {}).get("value") is not None:
        return "recommender"
    return None


def _history(state: contract.MigrationState, undoable: List[str]) -> Dict[str, Any]:
    """Per-operation provenance (AC-13.1, AC-13.2)."""

    tasks = state.records("tasks")
    titles = {t["task_id"]: t.get("title") or t["task_id"] for t in tasks}
    superseded_by = {
        t["supersedes"]: t["task_id"] for t in tasks if t.get("supersedes")
    }
    operations = []
    for task in tasks:
        outcomes = task.get("outcomes") or []
        applied = next(
            (o for o in outcomes if o.get("status") == contract.APPLIED), None
        )
        if task.get("reverses"):
            provenance = "undo"
            link = task["reverses"]
        elif task.get("supersedes"):
            provenance = "superseding"
            link = task["supersedes"]
        else:
            provenance = "original"
            link = None
        operations.append(
            {
                "task_id": task["task_id"],
                "title": task.get("title") or task.get("operation"),
                "kind": task.get("operation"),
                "status": task.get("status"),
                "provenance": provenance,
                "link": link,
                "link_title": titles.get(link) if link else None,
                "superseded_by": superseded_by.get(task["task_id"]),
                "reversed_by": task.get("reversed_by"),
                "actor": (applied or (outcomes[-1] if outcomes else {})).get("actor"),
                "at": (applied or (outcomes[-1] if outcomes else {})).get("at"),
                "prior": task.get("prior"),
                "result_id": (task.get("result") or {}).get("id"),
                "result_name": (task.get("result") or {}).get("displayName")
                or (task.get("result") or {}).get("name"),
                "detail": plain_detail(
                    (outcomes[-1] if outcomes else {}).get("detail")
                ),
                "undoable": task["task_id"] in undoable
                and task.get("status") == contract.APPLIED,
            }
        )
    operations.sort(key=lambda r: r.get("at") or "", reverse=True)
    # The Activity log is its own paged view (see _history_query).
    return {"operations": operations}


# ---------------------------------------------------------------------------
# Paged views: the browser only ever receives summaries and one page per list
# ---------------------------------------------------------------------------
# Every synced value stays far below what a notebook front end accepts in one
# message (seen in Fabric: a 20 MB plan never reached the browser).
PAGE_ROWS = 50

PAGE_BYTES = 250_000
LIST_CAP = 300
_SEARCHED = {
    "assets": ("name", "qualified_name", "source", "source_type"),
    "matches": ("name", "qualified_name", "source"),
    "history": ("title", "kind", "actor"),
}
_OP_SEARCHED = ("title", "kind", "source_label", "destination_label")
_SEARCHED["suggestions"] = ("title", "rationale", "agent", "author", "proposal_title")
# Paged operation lists whose rows carry their comments.
_OP_VIEWS = ("items", "ready", "tasks", "manual")
MATCH_ATTENTION = ("candidate", "ambiguous", "unresolved")
# Characters of CSV per synced message when a view is exported.
# Export chunk budget, in bytes of the escaped JSON sent to the browser.
EXPORT_CHUNK = 200_000
QUEUE_LABELS = {
    "needs": "Needs you",
    "ready": "Ready to approve",
    "blocked": "Blocked / attention",
    "drifted": "Changed in Fabric",
    "done": "Done",
    "hidden": "Later & skipped",
}
# Actions that record decisions and therefore re-plan every operation.
REPLANNING = frozenset(
    {
        "ask",
        "decide",
        "bulk",
        "organize",
        "rule_save",
        "suggestion_accept",
        "dest_set",
        "dest_accept",
        "wl_conns",
        "conn_create",
    }
)
# Paging, drilling down, opening details and checking for others' suggestions.
# Long actions that mostly wait on Purview or Fabric keep the garbage collector on
# (minutes of requests); every other action runs with it paused (see _timings).
_GC_KEPT_ACTIONS = frozenset(
    {
        "inventory",
        "execute",
        "execute_continue",
        "execute_wave",
        "undo_execute",
        "reassess",
        "device_sign_in",
        "landing_readiness",
        "readiness",
        "continuity",
        "assessment",
    }
)

_LIGHT_ACTIONS = frozenset(
    {
        "view",
        "detail",
        "explore",
        "poll_reviews",
        "dest_view",
        "dest_pick",
        "dest_accept_preview",
        "wl_card",
        "objects",
        "estate",
        "home_summary",
        "policy_view",
        "policy_simulate",
        "policy_byrule",
        "policy_rule_from",
        "policy_make_automatic",
        "policy_approve_preview",
        "policy_update_preview",
        "conn_create_open",
        "explore_match",
        "explore_options",
    }
)
# Seconds an action may run before it is stopped with an error (see _watchdog.py).
# Steps that legitimately take long (connecting, inventory, execution) have no limit.
ACTION_TIME_LIMIT_SECONDS = 600.0
ACTION_TIME_LIMITS = {"plan": 1800.0}
UNLIMITED_ACTIONS = frozenset(
    {
        "connect",
        "device_sign_in",
        "inventory",
        "execute",
        "execute_continue",
        "execute_wave",
        "undo_execute",
        "reassess",
        "landing_readiness",
        "readiness",
        "continuity",
        "export",
        "closeout",
        "closeout_export",
        "assessment",
    }
)
# Bulk review changes whose operations Undo can still reopen.
UNDO_KEPT = 20
CLOSEOUT_UNREAD_SHOWN = 20
COMMENTS_SHOWN = 5


def proposal_digest(rows: Iterable[Dict[str, Any]]) -> str:
    """Identifies exactly which open suggested changes a summary stands for."""

    return contract.payload_hash(
        sorted(f"{r['proposal_id']}|{r['change_id']}" for r in rows)
    )


def is_ready(row: Dict[str, Any]) -> bool:
    """Ready to approve: what 'Approve N ready operation(s)' covers."""

    return ready_to_approve(row) and row.get("outcome") != contract.APPLIED


def _decided_by(decision: Dict[str, Any], identity: Dict[str, Any]) -> bool:
    """Whether ``identity`` made ``decision``: by tenant and object ID, or by name for
    decisions recorded before the IDs were kept."""

    provenance = decision.get("provenance") or {}
    actor_id = provenance.get("actor_id") or {}
    if actor_id.get("object_id") and identity.get("object_id"):
        return actor_id.get("object_id") == identity.get("object_id") and (
            not actor_id.get("tenant_id")
            or not identity.get("tenant_id")
            or contract.same_identity_key(actor_id["tenant_id"], identity["tenant_id"])
        )
    name = provenance.get("actor")
    return (
        bool(name)
        and str(name).casefold() == str(identity.get("name") or "").casefold()
    )


# Sign-in errors that mean Conditional Access blocks the device code flow (AC-01.7).
_CONDITIONAL_ACCESS = re.compile(
    r"AADSTS(5300\d|50005|530\d{3})|conditional access", re.IGNORECASE
)


def _export_chunks(text: str, budget: int) -> List[str]:
    """Split CSV text into pieces whose JSON encoding stays within ``budget`` bytes.

    The budget is measured as sent (escaped JSON; ``\\uXXXX`` is never smaller than
    UTF-8), so non-ASCII names cannot push a chunk over the message limit (FR-78).
    """

    chunks: List[str] = []
    current: List[str] = []
    size = 0

    def cost(piece: str) -> int:
        return len(json.dumps(piece)) - 2

    for line in text.splitlines(keepends=True):
        pieces = [line]
        if cost(line) > budget:
            pieces, piece, used = [], "", 0
            for char in line:
                c = cost(char)
                if used + c > budget:
                    pieces.append(piece)
                    piece, used = "", 0
                piece, used = piece + char, used + c
            pieces.append(piece)
        for piece in pieces:
            c = cost(piece)
            if current and size + c > budget:
                chunks.append("".join(current))
                current, size = [], 0
            current.append(piece)
            size += c
    if current:
        chunks.append("".join(current))
    return chunks or [""]


def selection_digest(rows: Iterable[Dict[str, Any]]) -> str:
    """Identifies exactly which operations, in which form, a summary stands for."""

    return contract.payload_hash(
        sorted([r["op_id"], r.get("fingerprint")] for r in rows)
    )


def _matches_query(row: Dict[str, Any], fields: Iterable[str], query: str) -> bool:
    return not query or any(query in str(row.get(f) or "").casefold() for f in fields)


def task_filter(
    rows: Iterable[Dict[str, Any]], params: Dict[str, Any]
) -> List[Dict[str, Any]]:
    """The Tasks & waves filter, applied on the notebook side."""

    actor = params.get("actor") or ""
    scope = params.get("scope") or ""
    wave = params.get("wave") or ""
    query = str(params.get("query") or "").strip().casefold()
    result = []
    for row in rows:
        if params.get("open") and (
            row.get("outcome") == contract.APPLIED
            or row.get("status") in ("noop", "excluded")
        ):
            continue
        if actor == "__mine" and not row.get("assigned_to_me"):
            continue
        if actor == "__none" and (
            row.get("assigned_actor") or row.get("assigned_scope")
        ):
            continue
        if actor and not actor.startswith("__") and row.get("assignee_key") != actor:
            continue
        if scope and scope not in (row.get("scope"), row.get("assigned_scope")):
            continue
        if (wave == "__none" and row.get("wave")) or (
            wave and wave != "__none" and row.get("wave") != wave
        ):
            continue
        if not _matches_query(row, _OP_SEARCHED, query):
            continue
        result.append(row)
    return result


def page_of(
    rows: List[Dict[str, Any]], offset: int, limit: int = PAGE_ROWS
) -> Dict[str, Any]:
    """One page of rows, bounded by count and by size."""

    total = len(rows)
    offset = max(0, int(offset or 0))
    if offset >= total:
        offset = max(0, total - limit)
    page: List[Dict[str, Any]] = []
    size = 0
    for row in rows[offset : offset + limit]:
        n = len(json.dumps(row, default=str))
        if page and size + n > PAGE_BYTES:
            break
        page.append(row)
        size += n
    return {"rows": page, "total": total, "offset": offset, "limit": limit}


def _approval_source(row: Dict[str, Any]) -> str:
    from sempy_labs.migration._purview_to_fabric._decision_flow import decision_source

    source = decision_source(row)
    return "rules" if source in ("your_rules", "profile_rules") else source


def closeout_by_source(rows: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Closeout outcomes per Purview source type (or concept), largest first."""

    groups: Dict[str, Dict[str, Any]] = {}
    for r in rows:
        key = r.get("source_type") or r.get("source_kind") or "other"
        g = groups.setdefault(
            key,
            {
                "key": key,
                "concept": r.get("source_kind") == "unified_catalog",
                "total": 0,
                "counts": {},
            },
        )
        g["total"] += 1
        g["counts"][r["outcome"]] = g["counts"].get(r["outcome"], 0) + 1
    return sorted(groups.values(), key=lambda g: (-g["total"], g["key"]))


def closeout_reports(session: Any, limit: int = 10) -> List[Dict[str, Any]]:
    """The closeouts generated so far, newest first, with the verdict each showed."""

    try:
        events = [
            e
            for e in session._require_connected().records("events")
            if e.get("kind") == "closeout_generated"
        ]
        accepted = {
            (e.get("properties") or {}).get("fingerprint")
            for e in session._require_connected().records("events")
            if e.get("kind") == "closeout_kept_accepted"
        }
    except Exception:
        return []
    out = []
    for e in sorted(events, key=lambda e: e.get("at") or "", reverse=True)[:limit]:
        p = e.get("properties") or {}
        counts = p.get("counts") or {}
        clean = (
            p.get("reads_complete")
            and not counts.get("unverifiable")
            and not p.get("fabric_check_failures")
        )
        out.append(
            {
                "at": e.get("at"),
                "by": e.get("actor"),
                "total": p.get("total") or 0,
                "counts": counts,
                "verdict": (
                    "complete"
                    if clean and p.get("fingerprint") in accepted
                    else "accept" if clean else "incomplete"
                ),
            }
        )
    return out


# Changes that create something Fabric must still make ready (replicate, discover).
LANDING_KINDS = ("create_mirror", "create_shortcut")


def manual_done(row: Dict[str, Any]) -> bool:
    """A manual task is done once acknowledged, or once every step is recorded."""

    if (row.get("review") or {}).get("status") == "acknowledged":
        return True
    steps = row.get("checklist") or []
    return (
        row.get("kind") != "guided_landing"
        and bool(steps)
        and all(x.get("done") for x in steps)
    )


# Run order shown as waves: what each change builds, in dependency order.
RUN_WAVES = (
    ("structure", "Structure"),
    ("landing", "Landing"),
    ("metadata", "Metadata"),
    ("access", "Access"),
)


def run_wave(row: Dict[str, Any]) -> str:
    """The run wave of a change: structure, landing, metadata or access."""

    kind = row.get("kind") or ""
    if any(k in kind for k in ("role", "certifier", "access", "permission")):
        return "access"
    phase = row.get("phase") or ""
    if phase == "data":
        return "landing"
    if phase == "associations":
        return "metadata"
    return "structure"


def _run_waves(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    waves = {
        key: {"key": key, "title": title, "approved": 0, "applied": 0, "attention": 0}
        for key, title in RUN_WAVES
    }
    for r in rows:
        w = waves[run_wave(r)]
        outcome = r.get("outcome")
        if outcome == contract.APPLIED:
            w["applied"] += 1
        elif outcome in ("pending", "blocked", "uncertain", "failed"):
            w["attention"] += 1
        elif is_ready(r) and r.get("approval") == "approved":
            w["approved"] += 1
    return [
        w for w in waves.values() if w["approved"] or w["applied"] or w["attention"]
    ]


def plan_stats(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    """The Execute tab's counters, computed where every operation is known."""

    by_phase: Dict[str, int] = {}
    for row in rows:
        by_phase[row.get("phase") or ""] = by_phase.get(row.get("phase") or "", 0) + 1
    open_ = [r for r in rows if r.get("outcome") != contract.APPLIED]
    kinds: Dict[str, int] = {}
    sources: Dict[str, Dict[str, Any]] = {
        key: {"count": 0, "rules": []} for key in ("rules", "you", "recommendation")
    }
    source_rows: Dict[str, List[Dict[str, Any]]] = {key: [] for key in sources}
    rule_counts: Dict[str, int] = {}
    for r in rows:
        if is_ready(r) and r.get("approval") != "approved":
            kinds[r.get("kind") or ""] = kinds.get(r.get("kind") or "", 0) + 1
            key = _approval_source(r)
            if key not in sources:
                continue
            bucket = sources[key]
            bucket["count"] += 1
            source_rows[key].append(r)
            if key == "rules":
                title = r.get("rule") or (r.get("policy") or {}).get("title") or "Rule"
                rule_counts[title] = rule_counts.get(title, 0) + 1
    sources["rules"]["rules"] = [
        {"title": title, "count": count}
        for title, count in sorted(rule_counts.items(), key=lambda x: (-x[1], x[0]))[:8]
    ]
    for key, bucket in sources.items():
        bucket["ready_digest"] = selection_digest(source_rows[key])
    return {
        "total": len(rows),
        "by_phase": by_phase,
        # What is ready to approve, by change type (the Run page's breakdown).
        "to_approve_kinds": sorted(kinds.items(), key=lambda kv: -kv[1])[:8],
        "approval_sources": sources,
        "ready": sum(1 for r in rows if is_ready(r)),
        # Ready and not yet approved in this session (the Ready to approve tile).
        "to_approve": sum(
            1 for r in rows if is_ready(r) and r.get("approval") != "approved"
        ),
        "approved": sum(
            1 for r in open_ if is_ready(r) and r.get("approval") == "approved"
        ),
        "stale": sum(1 for r in rows if r.get("approval") == "stale"),
        "earlier": sum(1 for r in open_ if r.get("approval") == "earlier"),
        "applied": sum(1 for r in rows if r.get("outcome") == contract.APPLIED),
        "drifted": sum(1 for r in rows if r.get("drifted")),
        "attention": sum(
            1
            for r in rows
            if r.get("outcome") in ("pending", "blocked", "uncertain", "failed")
        ),
        "outcomes": sum(1 for r in rows if r.get("outcome")),
        # Approved and run changes by wave (Run > Run).
        "waves": _run_waves(rows),
        # The pre-run check: changes still waiting for a Fabric connection.
        "needs_connection": sum(
            1
            for r in rows
            if r.get("status") == "needs_decision"
            and any("connection" in str(b).lower() for b in r.get("blockers") or [])
        ),
    }


class MigrationController(
    ExploreMixin, DestinationsMixin, PolicyMixin, ConnectionsMixin
):
    """Python side of the widget: turns UI actions into engine calls.

    Kept independent of anywidget so it can be driven by tests and by the
    offline preview. ``widget`` is any object with the widget's attributes.

    Parameters
    ----------
    widget : typing.Any
        The widget (or a stand-in) whose attributes are updated.
    session_factory : typing.Callable
        ``session_factory(form) -> MigrationSession``.
    list_workspaces : typing.Callable
        ``list_workspaces() -> [{"id", "name"}]``.
    list_lakehouses : typing.Callable
        ``list_lakehouses(workspace_id) -> [{"id", "name"}]``.
    """

    def __init__(
        self,
        widget: Any,
        session_factory: Callable[[Dict[str, Any]], Any],
        list_workspaces: Callable[[], List[Dict[str, str]]],
        list_lakehouses: Callable[[str], List[Dict[str, str]]],
        device_code_provider: Optional[Callable[..., Any]] = None,
    ):
        self.widget = widget
        self.session_factory = session_factory
        self.list_workspaces = list_workspaces
        self.list_lakehouses = list_lakehouses
        self.session = None
        self.device_code_provider = device_code_provider or device_code_token_provider
        # A Purview token source the person signed in with; memory only.
        self.purview_provider = None
        self.execution_wave: Optional[str] = None
        self._scope_names: Dict[str, Optional[str]] = {}
        self._busy_depth = 0
        self._people_cache: Optional[Dict[str, Any]] = None
        # Every operation row of the published plan; the browser gets pages of it.
        self.rows: List[Dict[str, Any]] = []
        self._ctx: Any = None
        self._comments: Dict[str, List[Dict[str, Any]]] = {}
        self._open_by_op: Dict[str, int] = {}
        self._lists: Dict[str, List[Dict[str, Any]]] = {v: [] for v in VIEWS}
        # Suggestion keys and review request IDs already noticed (see _review_notice).
        self._noticed: Optional[Tuple[set, set]] = None
        self._view_params: Dict[str, Dict[str, Any]] = {v: {"offset": 0} for v in VIEWS}
        self._undo_sets: Dict[str, List[str]] = {}
        self._view_params["groups"] = {"offset": 0, "queue": "needs"}
        self._view_params["matches"] = {"offset": 0, "all": ""}
        self._detail_op: Optional[str] = None

    # -- helpers ------------------------------------------------------------
    def _people(self) -> Dict[str, Any]:
        """The assignable people of the migration workspace, read once per connection."""

        if self._people_cache is None and self.session is not None:
            self._people_cache = self.session.people()
        return self._people_cache or {"people": [], "problem": None}

    def _resolve_assignee(self, text: str) -> Optional[Dict[str, Any]]:
        """The picked person for the text in the assignee box, if it names one."""

        wanted = text.strip().casefold()
        if not wanted:
            return None
        people = self._people()["people"]
        for person in people:
            values = (
                principal_label(person),
                person.get("upn"),
                friendly_upn(person.get("upn")),
                person.get("object_id"),
            )
            if any(v and str(v).casefold() == wanted for v in values):
                return person
        # A display name alone picks a person only when it is unambiguous.
        named = [p for p in people if str(p.get("name") or "").casefold() == wanted]
        return named[0] if len(named) == 1 else None

    def _status(self, message: str, kind: str = "info") -> None:
        self.widget.status = {"message": message, "kind": kind}

    # -- paged views ----------------------------------------------------------
    def _view_rows(self, name: str) -> List[Dict[str, Any]]:
        """Every row of a view after its filter, in display order."""

        params = self._view_params[name]
        query = str(params.get("query") or "").strip().casefold()
        if name == "items":
            return sorted(
                queues.in_group(
                    queues.matching(self.rows, self._view_params["groups"]),
                    params.get("group"),
                    params.get("sub"),
                ),
                key=lambda r: -r.get("impact", 0),
            )
        if name == "matches" and not params.get("all"):
            rows = [
                m for m in self._lists["matches"] if m.get("status") in MATCH_ATTENTION
            ]
            return [r for r in rows if _matches_query(r, _SEARCHED["matches"], query)]
        if name == "ready":
            return [
                r
                for r in self.rows
                if is_ready(r) and _matches_query(r, _OP_SEARCHED, query)
            ]
        if name == "outcomes":
            rows = [
                r
                for r in self.rows
                if r.get("outcome") and _matches_query(r, _OP_SEARCHED, query)
            ]
            if params.get("landing") == "not_ready":
                states = self._landing_states()
                rows = [r for r in rows if self._landing_of(r, states) == "not_ready"]
            return rows
        if name == "tasks":
            return task_filter(self.rows, params)
        if name == "activity":
            rows, self._activity_facets = history_query.query_activity(
                self._lists.get("activity") or [], params
            )
            return rows
        if name == "history":
            return history_query.filter_changes(self._lists["history"], params)
        if name == "manual":
            rows = [
                r
                for r in self.rows
                if (r.get("kind") == "guided_landing" or bool(r.get("checklist")))
                and _matches_query(r, _OP_SEARCHED, query)
            ]
            show = params.get("show") or ""
            if show in ("todo", "done"):
                rows = [r for r in rows if manual_done(r) == (show == "done")]
            elif show == "mine":
                rows = [r for r in rows if r.get("assigned_to_me")]
            return rows
        rows = self._lists[name]
        if name == "assets" and params.get("disposition"):
            rows = [a for a in rows if a.get("disposition") == params["disposition"]]
        if name == "suggestions" and params.get("proposal_id"):
            rows = [r for r in rows if r.get("proposal_id") == params["proposal_id"]]
        fields = _SEARCHED.get(name)
        if fields and query:
            rows = [r for r in rows if _matches_query(r, fields, query)]
        return rows

    def _publish_view(self, name: str) -> None:
        from sempy_labs.migration._purview_to_fabric._timings import phase

        with phase(f"publish.view.{name}"):
            self._publish_view_now(name)

    def _publish_view_now(self, name: str) -> None:
        if name == "groups":
            self._publish_groups()
            return
        params = self._view_params[name]
        page = page_of(self._view_rows(name), params.get("offset", 0))
        params["offset"] = page["offset"]
        if name == "tasks":
            by_id = {r["op_id"]: r for r in self.rows}
            page["rows"] = [dict(r, waits=self._waits(r, by_id)) for r in page["rows"]]
        if name == "outcomes":
            # The Landing column: created is not ready until Fabric reports it.
            states = self._landing_states()
            page["rows"] = [
                dict(r, landing=self._landing_of(r, states)) for r in page["rows"]
            ]
            page["not_ready"] = sum(
                1
                for r in self.rows
                if r.get("outcome") and self._landing_of(r, states) == "not_ready"
            )
        if name == "activity":
            page.update(getattr(self, "_activity_facets", None) or {})
            page["all_total"] = len(self._lists.get("activity") or [])
        if name == "manual":
            every = [
                r
                for r in self.rows
                if r.get("kind") == "guided_landing" or bool(r.get("checklist"))
            ]
            page["todo"] = sum(1 for r in every if not manual_done(r))
            page["done"] = len(every) - page["todo"]
            page["mine"] = sum(1 for r in every if r.get("assigned_to_me"))
        if name == "ready":
            from sempy_labs.migration._purview_to_fabric._decision_flow import (
                decision_source,
            )

            page["rows"] = [
                dict(r, decision_source=decision_source(r)) for r in page["rows"]
            ]
        if name in _OP_VIEWS:
            # Comments travel with the operations on the page only.
            page["rows"] = [self._with_comments(r) for r in page["rows"]]
        page["params"] = {k: v for k, v in params.items() if k != "offset"}
        setattr(self.widget, f"view_{name}", page)

    def _landing_states(self) -> Dict[str, Dict[str, Any]]:
        """The last readiness check of each landing, by its title."""

        return {
            str(r.get("title")): r
            for r in (getattr(self.widget, "landing", None) or {}).get("rows") or []
        }

    @staticmethod
    def _landing_of(row: Dict[str, Any], states: Dict[str, Dict[str, Any]]) -> Any:
        """ready, not_ready, unchecked, or None when the change lands nothing."""

        if row.get("kind") not in LANDING_KINDS:
            return None
        if row.get("outcome") != contract.APPLIED:
            return None
        found = states.get(str(row.get("title")))
        if found is None:
            return "unchecked"
        return "ready" if found.get("state") == "ready" else "not_ready"

    def _with_comments(self, row: Dict[str, Any]) -> Dict[str, Any]:
        from sempy_labs.migration._purview_to_fabric._proposals import comment_view

        comments = self._comments.get(row["op_id"]) or []
        return dict(
            row,
            comments=[comment_view(c) for c in comments[-COMMENTS_SHOWN:]],
            comments_total=len(comments),
            open_suggestions=self._open_by_op.get(row["op_id"], 0),
        )

    # -- suggestions, comments and review requests ---------------------------------
    @_timed("publish.annotate")
    def _annotate(self) -> None:
        """Refresh comments, open suggestions and review requests from the state."""

        from sempy_labs.migration._purview_to_fabric import _proposals as proposals
        from sempy_labs.migration._purview_to_fabric._proposals import (
            comment_view,
            comments_by_subject,
            inbox_rows,
            open_review_requests,
            refresh_reviews,
        )

        session = self.session
        if session is None or session.state is None:
            return
        refresh_reviews(session)
        state = session.state
        self._comments = comments_by_subject(state)
        rows = inbox_rows(session, self._ctx) if self._ctx is not None else []
        self._lists["suggestions"] = rows
        self._open_by_op = {}
        by_proposal: Dict[str, List[Dict[str, Any]]] = {}
        for row in rows:
            by_proposal.setdefault(row["proposal_id"], []).append(row)
            if row.get("op_id"):
                self._open_by_op[row["op_id"]] = (
                    self._open_by_op.get(row["op_id"], 0) + 1
                )
        summaries = []
        for proposal in sorted(
            state.records("proposals"),
            key=lambda p: p.get("created_at") or "",
            reverse=True,
        ):
            open_rows = by_proposal.get(proposal["proposal_id"])
            if not open_rows:
                continue
            provenance = proposal.get("provenance") or {}
            summaries.append(
                {
                    k: proposal.get(k)
                    for k in (
                        "proposal_id",
                        "title",
                        "rationale",
                        "evidence",
                        "author",
                        "created_at",
                    )
                }
                | {
                    "agent": provenance.get("agent"),
                    "model": provenance.get("model"),
                    "via": provenance.get("via"),
                    "open": len(open_rows),
                    "open_digest": proposal_digest(open_rows),
                    "covers": _covers_text(open_rows),
                }
            )
        reviews = open_review_requests(state)
        notice = self._review_notice(rows, reviews)
        self.widget.suggestions = {
            "open_total": len(rows),
            "proposals": summaries[:LIST_CAP],
            "proposals_total": len(summaries),
            "review_requests": [comment_view(c) for c in reviews[:20]],
            "review_total": len(reviews),
            "intents": list(proposals.INTENTS),
            **({"notice": notice} if notice else {}),
        }
        self._publish_view("suggestions")

    def _review_notice(
        self, rows: List[Dict[str, Any]], reviews: List[Dict[str, Any]]
    ) -> Optional[Dict[str, Any]]:
        """What other sessions suggested or asked for since this one last noticed.

        Compared with everything noticed so far, not with the previous refresh: any
        action that reads the suggestions again (a comment, a decision, a plan) would
        otherwise take in new ones silently, and the next check finds nothing new.
        What was there when the migration opened is not new. A notice stays until a
        newer one replaces it; the browser hides one the person has seen.
        """

        keys = {(r["proposal_id"], r["change_id"]) for r in rows}
        ids = {c["comment_id"] for c in reviews}
        base = self._noticed
        previous = (getattr(self.widget, "suggestions", None) or {}).get("notice")
        if self._ctx is None:
            # Without a plan no suggestion is listed yet; the first listing is the base.
            return previous
        self._noticed = (keys, ids) if base is None else (base[0] | keys, base[1] | ids)
        if base is None:
            return None
        new = [r for r in rows if (r["proposal_id"], r["change_id"]) not in base[0]]
        requests = [c for c in reviews if c["comment_id"] not in base[1]]
        if not new and not requests:
            return previous
        authors = sorted(
            {str(x.get("agent") or x.get("author") or "another session") for x in new}
            | {
                str(
                    (c.get("provenance") or {}).get("agent")
                    or c.get("author")
                    or "another session"
                )
                for c in requests
            }
        )
        return {
            "id": contract.payload_hash(
                sorted(f"{r['proposal_id']}|{r['change_id']}" for r in new)
                + sorted(c["comment_id"] for c in requests)
            ),
            "suggestions": len(new),
            "requests": len(requests),
            "from": authors[:3],
        }

    def poll_reviews(self, data: Dict[str, Any]) -> None:
        """Notice suggestions, comments and review requests other sessions (people or
        agents) saved since the last look.

        A version check of the proposals and comments tables only; when they changed,
        only those collections are read again. Nothing is planned, and the queues,
        counts and Home are updated with a notice of what is new.
        """

        session = self.session
        if session is None or session.state is None or self._ctx is None:
            return
        try:
            token = session.store.review_versions(
                session.state.migration["migration_id"]
            )
        except Exception:
            return
        if token is not None and token == getattr(self, "_review_token", None):
            return
        self._review_token = token
        # The notice of what is new is worked out when the suggestions are listed.
        self._republish_annotations()
        self._publish_asks()

    def _republish_annotations(self) -> None:
        self._annotate()
        for name in _OP_VIEWS:
            self._publish_view(name)

    def _suggestion_items(self, data: Dict[str, Any]) -> Optional[List[tuple]]:
        """The selected ``(proposal_id, change_id)`` pairs, or None when the browser's
        summary of a proposal no longer matches its open changes."""

        if data.get("proposal_id"):
            rows = [
                r
                for r in self._lists["suggestions"]
                if r["proposal_id"] == data["proposal_id"]
            ]
            if proposal_digest(rows) != data.get("digest"):
                self._republish_annotations()
                self._status(
                    "The suggestion changed since it was shown, so nothing was done. "
                    "Review it again.",
                    "error",
                )
                return None
            return [(r["proposal_id"], r["change_id"]) for r in rows]
        items = []
        for key in data.get("items") or []:
            proposal_id, _, change_id = str(key).partition("|")
            if proposal_id and change_id:
                items.append((proposal_id, change_id))
        return items

    def suggestion_accept(self, data: Dict[str, Any]) -> None:
        from sempy_labs.migration._purview_to_fabric._proposals import accept_changes

        session = self._require_session()
        items = self._suggestion_items(data)
        if items is None:
            return
        if not items:
            self._status("Select the suggestions to accept first.", "error")
            return
        result = accept_changes(session, items, ctx=self._ctx)
        self._publish_plan(result.get("plan"))
        refused = result["not_accepted"]
        if result.get("policy_rules"):
            # An agent's policy rule: a draft of the person's own, simulated, saved only
            # by the person (AC-92.14).
            first = result["policy_rules"][0]
            self._publish_policy(new_rule=dict(first["rule"]))
            self._status(
                f"The suggested policy rule '{first['rule']['title']}' is a draft in "
                "Policy: check its simulation and Save it to apply it.",
                "success",
            )
            return
        if result.get("rules"):
            self._preview_suggested_rule(result, refused)
            return
        self._status(
            f"Accepted {result['accepted']} suggestion(s) as your decisions"
            + (
                f"; {len(refused)} not accepted: {refused[0]['reason']}"
                if refused
                else ". Affected approvals must be renewed; nothing has been changed in Fabric."
            ),
            "error" if refused else "success",
        )

    def _preview_suggested_rule(
        self, result: Dict[str, Any], refused: List[Dict[str, Any]]
    ) -> None:
        """Show a suggested rule as a preview on the current plan; it is applied only
        when the person confirms that preview (AC-73.7)."""

        from sempy_labs.migration._purview_to_fabric import _rules as rules

        first = result["rules"][0]
        self._rule_preview = {
            "rule": first["rule"],
            **rules.preview(self.rows, first["rule"], self._ctx),
            "suggested": first["suggested"],
        }
        self._republish_annotations()
        self._publish_view("groups")
        more = len(result["rules"]) - 1
        self._status(
            (
                f"Accepted {result['accepted']} suggestion(s) as your decisions. "
                if result["accepted"]
                else ""
            )
            + f"Check the preview of the suggested rule '{first['rule']['name']}' and "
            "confirm it to apply it"
            + (f"; {more} more suggested rule(s) stay open" if more else "")
            + (
                f"; {len(refused)} not accepted: {refused[0]['reason']}"
                if refused
                else ""
            )
            + ". Nothing has been changed in Fabric.",
            "error" if refused else "success",
        )

    def suggestion_reject(self, data: Dict[str, Any]) -> None:
        from sempy_labs.migration._purview_to_fabric._proposals import reject_changes

        session = self._require_session()
        items = self._suggestion_items(data)
        if items is None:
            return
        if not items:
            self._status("Select the suggestions to reject first.", "error")
            return
        result = reject_changes(
            session, items, reason=(data.get("reason") or "").strip() or None
        )
        self._republish_annotations()
        self._status(
            f"Rejected {result['rejected']} suggestion(s); the plan is unchanged.",
            "success",
        )

    def comment(self, data: Dict[str, Any]) -> None:
        from sempy_labs.migration._purview_to_fabric._proposals import add_comment

        text = (data.get("text") or "").strip()
        if not text:
            self._status("Write a comment first.", "error")
            return
        add_comment(self._require_session(), str(data.get("subject") or ""), text)
        self._republish_annotations()
        self._status("Comment added.", "success")

    # -- asking someone else to decide (FR-44) -------------------------------------------
    def ask(self, data: Dict[str, Any]) -> None:
        """Ask a person to make a Worklist decision, or to review this person's choice:
        its operations are assigned to them and a review request records the note."""

        from sempy_labs.migration._purview_to_fabric._glance_ui import ASK_PREFIX
        from sempy_labs.migration._purview_to_fabric._proposals import ask_person

        session = self._require_session()
        row_id = str(data.get("row") or "")
        text = str(data.get("person") or "").strip()
        if not text:
            self._status("Choose who to ask.", "error")
            return
        ops = (getattr(self, "_wl_ops", None) or {}).get(row_id)
        if data.get("mode") == "run":
            # Approve and run: work this person cannot run (no write on its workspace).
            ws = str(data.get("run_ws") or "")
            wanted = {str(data["op_id"])} if data.get("op_id") else None
            ops = [
                r["op_id"]
                for r in self._run_blocked_rows()
                if (
                    wanted is None
                    and (r["run_blocked"] or {}).get("workspace_id") == ws
                )
                or (wanted is not None and r["op_id"] in wanted)
            ] or None
            row_id = f"run.{data['op_id']}" if wanted else f"run.{ws}"
            if ops is None:
                self._publish_plan()
                self._status(
                    "Nothing here is waiting for someone who can run it any more.",
                    "error",
                )
                return
        elif isinstance(data.get("selection"), dict):
            # Plan > Explore: the selected changes (picked, or all matching).
            found = self._selection_rows(data)
            if found is None:
                return
            ops = [r["op_id"] for r in found] or None
            row_id = f"sel.{queues.digest(found)[:16]}"
        elif data.get("gid"):
            # A destination already chosen: its operations, reviewed after the fact.
            gid = str(data["gid"])
            group = next((g for g in self._dest_groups() if g["gid"] == gid), None)
            ops = [m["op_id"] for m in (group or {}).get("_members") or []] or None
            row_id = f"dest.{gid}"
        elif data.get("op_id"):
            # One operation from its details, decided or applied.
            op_id = str(data["op_id"])
            ops = [op_id] if any(r["op_id"] == op_id for r in self.rows) else None
            row_id = f"op.{op_id}"
        if ops is None and not row_id.startswith("defer."):
            self._publish_view("groups")
            self._status(
                "This decision changed since it was shown, so nobody was asked. Open it "
                "again.",
                "error",
            )
            return
        mode = data.get("mode") if data.get("mode") in ("review", "run") else "decide"
        value = data.get("value") if mode == "review" else None
        if mode == "review" and value is None:
            self._status(
                "Choose your answer on the card first, or ask them to decide it.",
                "error",
            )
            return
        person = self._resolve_assignee(text)
        record, plan = ask_person(
            session,
            ASK_PREFIX + row_id,
            {"principal": person} if person else {"actor": text},
            mode=mode,
            note=str(data.get("note") or "").strip() or None,
            op_ids=ops or [],
            label=str(data.get("label") or "") or None,
            value=value,
            value_label=str(data.get("value_label") or "") or None,
        )
        if plan is not None:
            self._publish_plan(plan)
        else:
            self._annotate()
            self._publish_asks()
        who = principal_label(person) if person else text
        note = ""
        if person and person.get("type") == "Group":
            note = (
                " Group membership is not checked, so it is not under 'Assigned to "
                "me' for its members."
            )
        elif person and not person.get("can_update_state"):
            note = (
                f" {who} has the {person.get('role') or 'no'} role on the migration "
                "workspace: they can read it but not save the decision."
            )
        elif person is None:
            note = (
                f" '{text}' is not in the people list; it is matched by name until "
                "that person connects."
            )
        self._status(
            f"Asked {who} to "
            + {
                "review": "review your choice",
                "run": "approve and run them under their own identity",
            }.get(mode, "decide")
            + (f" ({len(ops)} change(s) assigned to them)" if ops else "")
            + ". It grants no access and is no approval."
            + note,
            "success",
        )

    def _run_blocked_rows(self) -> List[Dict[str, Any]]:
        """Work this person cannot run (no write role on its workspace) that someone
        who can write there can finish: run it, or decide what is open and run it."""

        return [
            r
            for r in self.rows
            if (r.get("run_blocked") or {}).get("need") in ("run", "decide", "waits")
            and r.get("status") in ("blocked", "needs_decision")
        ]

    def _writers(self, workspace_id: str) -> Optional[List[str]]:
        """Who can write to a workspace (its role assignments), when they can be listed."""

        cache = self.__dict__.setdefault("_writers_cache", {})
        if workspace_id not in cache:
            try:
                rows = self.session.fabric.list_workspace_principals(workspace_id)
                cache[workspace_id] = [
                    principal_label(dict(p, tenant_id=None))
                    for p in rows
                    if p.get("role") in ("Admin", "Member", "Contributor")
                ]
            except Exception:
                cache[workspace_id] = None
        return cache[workspace_id]

    def _handoff(self) -> Dict[str, Any]:
        """Work handed to someone who can run it: what this person cannot run (by
        workspace, with who can and any open request), and what others asked this
        person to approve and run."""

        from sempy_labs.migration._purview_to_fabric._proposals import asks

        session = self.session
        if session is None or session.state is None or self._ctx is None:
            return {}
        me = session._actor_identity()
        records = [
            c for c in asks(session.state) if (c.get("ask") or {}).get("mode") == "run"
        ]
        open_runs = [c for c in records if not c.get("resolved_by")]
        groups: Dict[str, Dict[str, Any]] = {}
        for row in self._run_blocked_rows():
            rb = row["run_blocked"]
            g = groups.setdefault(
                rb["workspace_id"],
                {
                    "workspace_id": rb["workspace_id"],
                    "workspace": rb["workspace_name"],
                    "role": rb["role"],
                    "count": 0,
                    "kinds": {},
                    "ready": 0,
                    "decide": 0,
                    "waits": 0,
                    "open": {},
                },
            )
            g["count"] += 1
            g["kinds"][row["kind"]] = g["kinds"].get(row["kind"], 0) + 1
            need = rb.get("need")
            g["ready" if need == "run" else need] += 1
            for aspect in rb.get("open") or []:
                g["open"][aspect] = g["open"].get(aspect, 0) + 1
        for ws, g in groups.items():
            g["writers"] = self._writers(ws)
        by_id = {r["op_id"]: r for r in self.rows}
        for ws, g in groups.items():
            request = next(
                (
                    c
                    for c in open_runs
                    if str(c.get("subject") or "").endswith(f"|run.{ws}")
                ),
                None,
            )
            g["request"] = self._ask_view(request, me) if request else None
            if request:
                asked = (request.get("ask") or {}).get("op_ids") or []
                g["request"]["ran"] = sum(
                    1
                    for o in asked
                    if (by_id.get(o) or {}).get("outcome") == contract.APPLIED
                )
                g["request"]["asked"] = len(asked)
        for_me = []
        for c in open_runs:
            view = self._ask_view(c, me)
            if not view["mine"]:
                continue
            op_ids = (c.get("ask") or {}).get("op_ids") or []
            rows = [by_id[o] for o in op_ids if o in by_id]
            ready = [r for r in rows if is_ready(r)]
            to_decide = [r for r in rows if open_decisions(r)]
            # What else holds asked work back for this person (not a decision).
            held = next(
                (
                    b
                    for r in rows
                    if r.get("status") == "blocked"
                    for b in r.get("blockers") or []
                    if not str(b).startswith(queues.DECISION_BLOCKERS)
                ),
                None,
            )
            for_me.append(
                dict(
                    view,
                    total=len(op_ids),
                    ready=len(ready),
                    decide=len(to_decide),
                    open=sorted({a for r in to_decide for a in open_decisions(r)}),
                    held=held,
                    approved=sum(1 for r in rows if r.get("approval") == "approved"),
                    applied=sum(1 for r in rows if r.get("outcome") == "applied"),
                    digest=selection_digest(ready),
                    titles=[r.get("title") for r in rows[:5]],
                )
            )
        return {
            "blocked": sorted(groups.values(), key=lambda g: -g["count"]),
            "for_me": for_me,
        }

    def _publish_handoff(self) -> None:
        tasks = dict(getattr(self.widget, "tasks", None) or {})
        tasks["handoff"] = self._handoff()
        self.widget.tasks = tasks

    def ask_approve(self, data: Dict[str, Any]) -> None:
        """Approve, as this person, the asked operations that are ready for them
        (only what was shown: AC-11)."""

        from sempy_labs.migration._purview_to_fabric._proposals import asks

        session = self._require_session()
        record = next(
            (
                c
                for c in asks(session.state)
                if c["comment_id"] == str(data.get("ask_id") or "")
            ),
            None,
        )
        if record is None:
            self._status("That request no longer exists.", "error")
            return
        wanted = set((record.get("ask") or {}).get("op_ids") or [])
        rows = [r for r in self.rows if r["op_id"] in wanted and is_ready(r)]
        fingerprints = self._shown_fingerprints(rows, data.get("digest"))
        if fingerprints is None or not rows:
            self._publish_plan()
            self._status(self._CHANGED_SINCE_SHOWN, "error")
            return
        approval = session.approve(fingerprints=fingerprints)
        self._publish_plan()
        self._status(
            f"Approved {len(approval['operations'])} change(s) as "
            f"{approval['actor']}. Run them from here; nothing has been changed yet.",
            "success",
        )

    def _answer_runs(self) -> None:
        """A request to run is answered once everything asked that could run has run,
        with the outcomes (whoever ran them); work still open (a decision, guided
        setup) is counted as such and stays assigned."""

        from sempy_labs.migration._purview_to_fabric._proposals import (
            asks,
            resolve_ask,
        )

        session = self.session
        answered = False
        for c in asks(session.state):
            ask = c.get("ask") or {}
            if ask.get("mode") != "run" or c.get("resolved_by"):
                continue
            by_id = {r["op_id"]: r for r in self.rows}
            # Work that left the plan (for example merged into another operation) is
            # not counted, unless it was applied.
            op_ids = [
                o
                for o in ask.get("op_ids") or []
                if o in by_id
                or (session.state.get("tasks", o) or {}).get("status")
                == contract.APPLIED
            ]
            tasks = {o: session.state.get("tasks", o) for o in op_ids}
            if not any(tasks.values()):
                continue
            # Nothing that could still run now (ready or approved) is left out.
            if any(
                tasks[o] is None
                and (
                    is_ready(by_id.get(o) or {})
                    or (by_id.get(o) or {}).get("approval") == "approved"
                )
                for o in op_ids
            ):
                continue
            outcomes: Dict[str, int] = {}
            for t in tasks.values():
                key = (t or {}).get("status") or "still open"
                outcomes[key] = outcomes.get(key, 0) + 1
            if outcomes.get("pending"):
                continue
            # What ran first, then what is still open.
            text = ", ".join(
                f"{n:,} {label}"
                for label, n in sorted(
                    outcomes.items(), key=lambda kv: (kv[0] == "still open", -kv[1])
                )
            )
            resolve_ask(session, c["comment_id"], "ran", text, outcomes=outcomes)
            answered = True
        if answered:
            self._annotate()
            self._publish_asks()

    def ask_answer(self, data: Dict[str, Any]) -> None:
        """Confirm a choice that is already recorded (or applied): the request is
        answered and nothing is decided again."""

        from sempy_labs.migration._purview_to_fabric._proposals import resolve_ask

        resolve_ask(
            self._require_session(),
            str(data.get("ask_id") or ""),
            "confirmed",
            str(data.get("ask_label") or "") or None,
        )
        self._annotate()
        self._publish_asks()
        self._status(
            "Confirmed. Nothing was decided again and nothing changed.", "success"
        )

    def ask_done(self, data: Dict[str, Any]) -> None:
        """The person asked marks a request done (handled outside the tool, or no
        longer needed); nothing is decided and nothing changes."""

        from sempy_labs.migration._purview_to_fabric._proposals import resolve_ask

        resolve_ask(self._require_session(), str(data.get("ask_id") or ""), "done")
        self._annotate()
        self._publish_asks()
        self._status("Marked done. Nothing was decided and nothing changed.")

    def ask_withdraw(self, data: Dict[str, Any]) -> None:
        from sempy_labs.migration._purview_to_fabric._proposals import resolve_ask

        resolve_ask(self._require_session(), str(data.get("ask_id") or ""), "withdrawn")
        self._annotate()
        self._publish_asks()
        self._status("Request withdrawn; the work stays assigned until you change it.")

    def _answer_ask(self, data: Dict[str, Any], before: Any) -> None:
        """A decision recorded on a card someone was asked about answers the request."""

        ask_id = (data or {}).get("ask_id")
        status = getattr(self.widget, "status", None) or {}
        if (data or {}).get("action") not in ("dest_set", "bulk", "concept_defer"):
            return
        if not ask_id or (status is not before and status.get("kind") == "error"):
            return
        from sempy_labs.migration._purview_to_fabric._proposals import resolve_ask

        action = "confirmed" if data.get("ask_action") == "confirmed" else "decided"
        resolve_ask(
            self._require_session(),
            str(ask_id),
            action,
            str(data.get("ask_label") or "") or None,
        )
        self._annotate()
        self._publish_asks()

    def review_seen(self, data: Dict[str, Any]) -> None:
        from sempy_labs.migration._purview_to_fabric._proposals import (
            resolve_review_request,
        )

        resolve_review_request(self._require_session(), str(data.get("comment_id")))
        self._annotate()
        self._status("Marked as seen.", "success")

    @staticmethod
    def _waits(
        row: Dict[str, Any], by_id: Dict[str, Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        """The unfinished operations this one waits for."""

        waits = []
        for dep_id in row.get("depends_on") or []:
            dep = by_id.get(dep_id)
            if (
                dep is None
                or dep.get("status") in ("applied", "noop")
                or dep.get("outcome") == contract.APPLIED
            ):
                continue
            waits.append(
                {
                    "title": dep.get("title"),
                    "status": dep.get("status"),
                    "wave": dep.get("wave"),
                }
            )
        return waits[:10]

    # -- Decide: queues, groups, facets, bulk changes and the detail panel ------------------
    def _asset_index(self) -> Dict[str, Dict[str, Any]]:
        assets = self._lists.get("assets") or []
        if not assets and self.session is not None:
            try:
                assets = (self.session.coverage() or {}).get("assets") or []
            except Exception:
                assets = []
        return {a["object_key"]: a for a in assets}

    def _publish_groups(self) -> None:
        from sempy_labs.migration._purview_to_fabric import _rules as rules

        params = self._view_params["groups"]
        rows = queues.matching(self.rows, params)
        found = queues.groups(rows, params.get("sort") or "impact")
        page = page_of(found, params.get("offset", 0), queues.GROUP_PAGE)
        params["offset"] = page["offset"]
        page["params"] = {k: v for k, v in params.items() if k != "offset"}
        page["rows_total"] = len(rows)
        self.widget.view_groups = page
        labels = {
            "workspace": {
                r["scope"]: r.get("scope_name") or r["scope"]
                for r in self.rows
                if r.get("scope")
            },
            "assignee": {
                r["assignee_key"]: r.get("assigned_actor") or ""
                for r in self.rows
                if r.get("assignee_key")
            },
        }
        left = len(
            {
                r.get("source_qn") or r.get("source_label") or r["op_id"]
                for r in self.rows
                if r["queue"] == "needs" and r.get("status") == "needs_decision"
            }
        )
        # The meter's denominator is the most decisions that were ever open.
        self._decide_total = max(getattr(self, "_decide_total", 0), left)
        buckets = self.session.outcome_buckets(self.rows)
        needs = [r for r in self.rows if buckets[r["op_id"]] == "left"]
        problem = None
        try:
            worklist = self._worklist()
        except Exception as exc:  # noqa: BLE001 - expose the failure, never completion
            problem = (
                f"Open decisions could not be prepared: {type(exc).__name__}: {exc}"
            )
            worklist = {}
        if needs and not worklist.get("left"):
            problem = problem or (
                "Some changes still need you, but their open decisions could not be "
                "prepared. Review them in Changes."
            )
        if problem:
            # Group directly from the plan, without profile-dependent enrichment.
            # Keep the error visible; a failed read is never a successful empty list.
            worklist = {
                "left": len(queues.worklist(needs)) or len(needs),
                "changes": len(needs),
                "items": len(self.rows),
                "items_resolved": len(self.rows) - len(needs),
                "rows": [],
                "rows_total": 0,
                "stages": [],
                "problem": problem,
            }
        elif self.session.policy_problem:
            worklist["problem"] = self.session.policy_problem
        self.widget.decide = {
            "total": self._decide_total,
            "worklist": worklist,
            "queues": queues.queue_counts(
                self.rows,
                len(self._lists.get("suggestions") or []),
                sum(
                    1
                    for m in self._lists["matches"]
                    if m.get("status") in MATCH_ATTENTION
                ),
            ),
            "facets": queues.facet_counts(self.rows, params, labels),
            "params": page["params"],
            "left": left,
            "rows_total": len(rows),
            "rows_digest": queues.digest(rows),
            "hidden": sum(
                1
                for r in self.rows
                if r["queue"] == "hidden" and r["home_queue"] == params.get("queue")
            ),
            "changed": sum(1 for r in self.rows if r.get("changed")),
            "rules": [
                dict(r, **(getattr(self, "_rule_stats", {}).get(r["id"]) or {}))
                for r in getattr(self, "_rules", [])
            ][:LIST_CAP],
            "views": (
                rules.saved_views(self._ctx.decisions)[:LIST_CAP]
                if self._ctx is not None
                else []
            ),
            "rule_preview": getattr(self, "_rule_preview", None),
        }

    def _selection_rows(self, data: Dict[str, Any]) -> Optional[List[Dict[str, Any]]]:
        """The operations a bulk action covers: picked IDs, or every operation matching
        the current filter (and group), refused when they changed since shown (the
        count, and the digest of exactly which operations were shown)."""

        selection = data.get("selection") or {}
        if selection.get("undo_key"):
            wanted = set(self._undo_sets.get(str(selection["undo_key"])) or [])
            if not wanted:
                self._status(
                    "That change can no longer be undone here; reopen the changes "
                    "from Skipped.",
                    "error",
                )
                return None
            return [r for r in self.rows if r["op_id"] in wanted]
        if isinstance(selection.get("parts"), list):
            # Several Worklist decisions at once (the accounts of the connections
            # card): each must still be exactly what was shown.
            rows: List[Dict[str, Any]] = []
            for part in selection["parts"][:2000]:
                found = self._selection_rows(
                    {"selection": {"all": dict(part or {}, wl=True)}}
                )
                if found is None:
                    return None
                rows.extend(found)
            return rows
        if isinstance(selection.get("explore"), dict):
            # Plan > Explore: every change the list matches, as it was shown.
            rows, problem = self.explore_selection_rows(selection["explore"])
            if rows is None:
                self._status(problem, "error")
            return rows
        if isinstance(selection.get("all"), dict):
            scope = selection["all"]
            if scope.get("wl"):
                # A Worklist decision: its own open operations, whatever the list shows.
                rows = [
                    r
                    for r in queues.in_group(
                        self.rows, scope.get("group") or None, scope.get("sub") or None
                    )
                    if queues.is_open_decision(r)
                ]
            else:
                rows = queues.in_group(
                    queues.matching(self.rows, self._view_params["groups"]),
                    scope.get("group") or None,
                    scope.get("sub") or None,
                )
            expected = scope.get("count")
            if (
                expected is None
                or len(rows) != int(expected)
                or (scope.get("digest") and scope["digest"] != queues.digest(rows))
            ):
                self._publish_view("groups")
                self._status(
                    f"The changes matching the selection changed (now {len(rows):,}), "
                    "so nothing was recorded. Check the list and try again.",
                    "error",
                )
                return None
            return rows
        wanted = {str(x) for x in selection.get("op_ids") or []}
        return [r for r in self.rows if r["op_id"] in wanted]

    _BULK_REVIEW = {
        "defer": "deferred",
        "exclude": "excluded",
        "acknowledge": "acknowledged",
    }
    _BULK_DONE = {
        "defer": "Deferred",
        "exclude": "Excluded",
        "acknowledge": "Acknowledged",
        "reopen": "Reopened",
    }

    def _bulk_intents(
        self, data: Dict[str, Any], rows: List[Dict[str, Any]], reason: Optional[str]
    ) -> Optional[List[Dict[str, Any]]]:
        op = data.get("op")
        if op in self._BULK_REVIEW:
            value = {
                "status": self._BULK_REVIEW[op],
                "reason": reason,
                "until": (data.get("until") or "").strip() or None,
            }
            return [
                {"intent": "review", "op_id": r["op_id"], "value": value} for r in rows
            ]
        if op == "reopen":
            return [
                {"intent": "review", "op_id": r["op_id"], "value": None} for r in rows
            ]
        if op == "recommend":
            # Use the recommendation for each change that has one (Explore > Decide).
            from sempy_labs.migration._purview_to_fabric._policy import (
                _derived_recommendation,
            )

            found = []
            for r in rows:
                rec = _derived_recommendation(r) if open_decisions(r) else None
                if rec:
                    found.append(
                        {
                            "intent": "choice",
                            "op_id": r["op_id"],
                            "aspect": rec[0],
                            "value": rec[1],
                        }
                    )
            if not found:
                self._status(
                    "None of the selected changes has an open decision with a "
                    "recommendation, so nothing was recorded.",
                    "error",
                )
            return found
        if op == "wave":
            wave = (data.get("wave") or "").strip() or None
            return [
                {"intent": "wave", "op_id": r["op_id"], "value": wave} for r in rows
            ]
        if op == "priority":
            level = data.get("level") or None
            value = {"level": level, "rationale": reason} if level else None
            return [
                {"intent": "priority", "op_id": r["op_id"], "value": value}
                for r in rows
            ]
        if op == "include":
            value = bool(data.get("value"))
            return [
                {"intent": "include", "op_id": r["op_id"], "value": value} for r in rows
            ]
        if op == "set":
            return [
                {
                    "intent": data.get("intent"),
                    "op_id": r["op_id"],
                    "aspect": data.get("aspect"),
                    "value": data.get("value"),
                }
                for r in rows
            ]
        if op == "unset":
            return [
                {
                    "intent": data.get("intent"),
                    "op_id": r["op_id"],
                    "aspect": data.get("aspect"),
                    "value": None,
                }
                for r in rows
            ]
        return None

    def bulk(self, data: Dict[str, Any]) -> None:
        """Record one change on many operations at once (one plan revision)."""

        from sempy_labs.migration._purview_to_fabric._proposals import (
            ProposalError,
            apply_direct,
            check_changes,
        )

        session = self._require_session()
        rows = self._selection_rows(data)
        if rows is None:
            return
        if not rows:
            self._status("Select the changes first.", "error")
            return
        reason = (data.get("reason") or "").strip() or None
        intents = self._bulk_intents(data, rows, reason)
        if not intents:
            return
        valid, reasons = check_changes(intents, self._ctx)
        if not valid:
            self._status(
                "Nothing was recorded: "
                + (reasons[0]["reason"] if reasons else "there is nothing to change."),
                "error",
            )
            return
        skipped = {r["index"] for r in reasons}
        try:
            result = apply_direct(
                session,
                [i for n, i in enumerate(intents) if n not in skipped],
                rationale=reason,
                ctx=self._ctx,
            )
        except ProposalError as exc:
            self._status(f"Nothing was recorded: {exc}", "error")
            return
        if data.get("undo_key") and (
            data.get("op") in self._BULK_REVIEW or data.get("op") == "set"
        ):
            # What Undo reopens, kept for the last few changes of this session.
            self._undo_sets[str(data["undo_key"])] = [
                i["op_id"] for n, i in enumerate(intents) if n not in skipped
            ]
            while len(self._undo_sets) > UNDO_KEPT:
                self._undo_sets.pop(next(iter(self._undo_sets)))
        hidden_before = sum(1 for r in self.rows if r["queue"] == "hidden")
        self._publish_plan(result.get("plan"))
        what = self._BULK_DONE.get(data.get("op"), "Recorded the change for")
        # Work that waits for a deferred or excluded operation leaves the plan with it.
        moved = sum(1 for r in self.rows if r["queue"] == "hidden") - hidden_before
        follow = (
            abs(moved) - result["recorded"]
            if data.get("op") in ("defer", "exclude", "reopen")
            else 0
        )
        self._status(
            f"{what} {result['recorded']:,} change(s)"
            + (
                f", and {follow:,} that wait for them "
                + ("are back" if data.get("op") == "reopen" else "are held with them")
                if follow > 0
                else ""
            )
            + (
                f"; {len(reasons):,} skipped ({reasons[0]['reason']})"
                if reasons
                else ""
            )
            + ". Approvals of edited changes no longer apply; nothing changed in Fabric.",
            "error" if reasons else "success",
        )

    def wl_conns(self, data: Dict[str, Any]) -> None:
        """The connections card (FR-94): the connection chosen for each selected source
        account, or every selected account deferred, recorded as one change. Each
        account's operations must be exactly the ones shown."""

        from sempy_labs.migration._purview_to_fabric._proposals import (
            ProposalError,
            apply_direct,
            check_changes,
        )

        session = self._require_session()
        items = [i for i in data.get("items") or [] if isinstance(i, dict)][:2000]
        if not items:
            self._status("Select the accounts first.", "error")
            return
        defer = data.get("op") == "defer"
        intents: List[Dict[str, Any]] = []
        for item in items:
            if not defer and not item.get("value"):
                continue
            part = {k: item.get(k) for k in ("group", "sub", "count", "digest")}
            rows = self._selection_rows({"selection": {"all": dict(part, wl=True)}})
            if rows is None:
                return
            if defer:
                intents += self._bulk_intents(
                    {"op": "defer"}, rows, "No matching Fabric connection yet"
                )
            else:
                intents += [
                    {
                        "intent": "input",
                        "op_id": r["op_id"],
                        "aspect": "connection",
                        "value": item["value"],
                    }
                    for r in rows
                ]
        if not intents:
            self._status(
                "Choose a connection for the selected accounts first.", "error"
            )
            return
        valid, reasons = check_changes(intents, self._ctx)
        if not valid:
            self._status(
                "Nothing was recorded: "
                + (reasons[0]["reason"] if reasons else "there is nothing to change."),
                "error",
            )
            return
        skipped = {r["index"] for r in reasons}
        try:
            result = apply_direct(
                session,
                [i for n, i in enumerate(intents) if n not in skipped],
                rationale="Connections card",
                ctx=self._ctx,
            )
        except ProposalError as exc:
            self._status(f"Nothing was recorded: {exc}", "error")
            return
        self._publish_plan(result.get("plan"))
        accounts = len(items)
        self._status(
            (
                f"Moved the work of {accounts:,} account(s) to Later"
                if defer
                else f"Recorded the connection of {accounts:,} account(s)"
            )
            + f" ({result['recorded']:,} change(s)). Nothing changed in Fabric.",
            "success",
        )

    # -- P2: rules, saved views, connections, changed since the previous inventory ---------
    def _changed_keys(self) -> Dict[str, str]:
        """Source objects new or changed in the latest inventory, by object key."""

        state = self.session.state
        complete = [s for s in state.snapshots() if s.get("status") != "in_progress"]
        if len(complete) < 2:
            return {}
        latest, previous = complete[-1]["snapshot_id"], complete[-2]["snapshot_id"]
        cached = getattr(self, "_changed_cache", None)
        if cached and cached[0] == (latest, previous):
            return cached[1]
        before = {
            o["object_key"]: o.get("payload_hash")
            for o in state.records("source_objects", snapshot_id=previous)
        }
        changed = {}
        for obj in state.records("source_objects", snapshot_id=latest):
            old = before.get(obj["object_key"])
            if old is None:
                changed[obj["object_key"]] = "new"
            elif old != obj.get("payload_hash"):
                changed[obj["object_key"]] = "changed"
        self._changed_cache = ((latest, previous), changed)
        return changed

    @_timed("publish.rules")
    def _annotate_rules(self) -> None:
        from sempy_labs.migration._purview_to_fabric import _rules as rules

        changed = self._changed_keys()
        for row in self.rows:
            row.pop("rule", None)
            row.pop("rules", None)
            row.pop("rule_exceptions", None)
            keys = (self._ctx.ops.get(row["op_id"]) or {}).get("source_keys") or []
            marks = {changed[k] for k in keys if k in changed}
            row["changed"] = "new" if "new" in marks else ("changed" if marks else None)
        self._rules = rules.active_rules(self._ctx.decisions)
        self._rule_stats = rules.covered_by(self.rows, self._rules, self._ctx)
        from sempy_labs.migration._purview_to_fabric._decision_flow import (
            publish_decision,
        )

        for row in self.rows:
            row.update(
                publish_decision(row, self._ctx.decisions, self.session._policy_eval)
            )

    def _refresh_decisions(self) -> None:
        """Re-read decisions recorded without a new plan (views, removed rules)."""

        if self._ctx is not None:
            self._ctx._decisions = None
            self._annotate_rules()
        self._publish_view("groups")

    def _scope_rows(self, scope: Dict[str, Any]) -> List[Dict[str, Any]]:
        return queues.in_group(
            queues.matching(self.rows, self._view_params["groups"]),
            scope.get("group") or None,
            scope.get("sub") or None,
        )

    def rule_preview(self, data: Dict[str, Any]) -> None:
        """Show how many operations a rule would change before it is saved."""

        from sempy_labs.migration._purview_to_fabric import _rules as rules
        from sempy_labs.migration._purview_to_fabric._proposals import _Invalid

        self._require_session()
        if not data.get("rule_action"):
            self._rule_preview = None
            self._publish_view("groups")
            return
        scope_rows = self._scope_rows(data.get("scope") or {})
        try:
            rule = rules.normalize_rule(
                {
                    "name": data.get("name"),
                    "criteria": rules.criteria_for(
                        scope_rows, self._view_params["groups"]
                    ),
                    "action": data.get("rule_action"),
                }
            )
        except _Invalid as exc:
            self._status(str(exc), "error")
            return
        self._rule_preview = {"rule": rule, **rules.preview(self.rows, rule, self._ctx)}
        self._publish_view("groups")

    def rule_save(self, data: Dict[str, Any]) -> None:
        """Record exactly the previewed rule decisions (count and digest), or apply an
        existing rule to its pending matches; a suggested rule is accepted here."""

        from sempy_labs.migration._purview_to_fabric import _rules as rules
        from sempy_labs.migration._purview_to_fabric._proposals import (
            close_accepted_rule,
            open_rule_change,
        )

        session = self._require_session()
        preview = getattr(self, "_rule_preview", None)
        existing = next(
            (r for r in getattr(self, "_rules", []) if r["id"] == data.get("rule_id")),
            None,
        )
        rule = existing or (preview or {}).get("rule")
        if rule is None:
            self._status("Preview the rule first.", "error")
            return
        suggested = None if existing else (preview or {}).get("suggested")
        try:
            if suggested:
                open_rule_change(
                    session, suggested["proposal_id"], suggested["change_id"]
                )
            result = rules.apply_rule(
                session,
                self.rows,
                rule,
                self._ctx,
                expected=data.get("count"),
                record_rule=existing is None,
                suggested=suggested,
                expected_digest=data.get("digest"),
            )
        except ValueError as exc:
            self._rule_preview = None
            self._publish_view("groups")
            self._status(str(exc), "error")
            return
        if suggested:
            close_accepted_rule(
                session, suggested["proposal_id"], suggested["change_id"]
            )
            self._republish_annotations()
        self._rule_preview = None
        # Decide then lists what the rule covers, in whichever queues it now is.
        self._view_params["groups"] = {
            "queue": "",
            "rule": rule["name"],
            "show_hidden": (rule.get("action") or {}).get("intent") == "review",
            "offset": 0,
        }
        self._view_params["items"] = {"offset": 0}
        self._publish_plan(result.get("plan"))
        # Decided operations leave Needs decision; say where they are now.
        where: Dict[str, int] = {}
        for row in self.rows:
            if rule["name"] in (row.get("rules") or []):
                where[row["queue"]] = where.get(row["queue"], 0) + 1
        moved = ", ".join(
            f"{QUEUE_LABELS.get(q, q)} {n:,}"
            for q, n in sorted(where.items(), key=lambda x: -x[1])
        )
        self._status(
            f"Rule '{rule['name']}' recorded {result['recorded']:,} decision(s); "
            f"{result['exceptions']:,} change(s) keep their own decision."
            + (
                f" The changes it covers are now in: {moved}; Plan lists them."
                if moved
                else ""
            )
            + " Approvals of edited changes no longer apply; nothing changed in Fabric.",
            "success",
        )

    def rule_remove(self, data: Dict[str, Any]) -> None:
        from sempy_labs.migration._purview_to_fabric import _rules as rules

        removed = next(
            (r for r in getattr(self, "_rules", []) if r["id"] == data.get("rule_id")),
            None,
        )
        rules.remove_rule(self._require_session(), str(data.get("rule_id")))
        if removed and self._view_params["groups"].get("rule") == removed["name"]:
            # Its 'Covered by rule' list ends with it.
            self._view_params["groups"] = {"queue": "needs", "offset": 0}
            self._view_params["items"] = {"offset": 0}
        self._refresh_decisions()
        self._status(
            "Rule removed. The decisions it recorded stay; change them individually or with another rule.",
            "success",
        )

    def view_save(self, data: Dict[str, Any]) -> None:
        from sempy_labs.migration._purview_to_fabric import _rules as rules
        from sempy_labs.migration._purview_to_fabric._proposals import _Invalid

        session = self._require_session()
        try:
            existing = rules.saved_views(self._ctx.decisions) if self._ctx else []
            decision = rules.view_decision(
                data.get("name"),
                (
                    data.get("params")
                    if isinstance(data.get("params"), dict)
                    else self._view_params["groups"]
                ),
                session._actor_name(),
                existing,
            )
        except _Invalid as exc:
            self._status(str(exc), "error")
            return
        replaced = any(v["id"] == decision[2]["id"] for v in existing)
        session.decide_many([decision], replan=False)
        self._refresh_decisions()
        self._status(
            f"{'Updated' if replaced else 'Saved'} the view '{decision[2]['name']}' for "
            "everyone on this migration.",
            "success",
        )

    def view_open(self, data: Dict[str, Any]) -> None:
        from sempy_labs.migration._purview_to_fabric import _rules as rules

        found = next(
            (
                v
                for v in rules.saved_views(self._ctx.decisions)
                if v["id"] == data.get("id")
            ),
            None,
        )
        if found is None:
            return
        if (found.get("params") or {}).get("plan_view"):
            self.objects_view(dict(found["params"], offset=0))
            return
        self._view_params["groups"] = dict(found.get("params") or {}, offset=0)
        self._view_params["items"] = {"offset": 0}
        self._publish_view("items")
        self._publish_view("groups")

    def view_delete(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        session.decide_many([(f"view|{data.get('id')}", "view", None)], replan=False)
        self._refresh_decisions()

    def load_connections(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        lister = getattr(session.fabric, "list_connections", None)
        try:
            rows = lister() if callable(lister) else []
        except Exception as exc:
            self._status(
                f"Your connections cannot be listed ({safe_detail(str(exc), 200)}); type the connection ID.",
                "error",
            )
            return
        self.widget.connections = rows[:LIST_CAP]
        if not data.get("auto"):
            self._status(
                f"{len(rows):,} connection(s) you can use are listed in the connection boxes."
            )

    # -- P3: Home, drill-down, export ------------------------------------------------------------
    def _visit_subject(self) -> Optional[str]:
        identity = self.session._actor_identity() if self.session else {}
        if not identity.get("object_id"):
            return None
        return contract.key_identity_subject(
            f"visit|{identity.get('tenant_id')}|{identity['object_id']}"
        )

    def _asset_changes(
        self, before: Optional[str], after: Optional[str]
    ) -> Dict[str, int]:
        if not before or not after or before == after:
            return {"new": 0, "changed": 0, "removed": 0}
        cached = getattr(self, "_asset_change_cache", None)
        if cached and cached[0] == (before, after):
            return cached[1]
        state = self.session.state

        def assets(sid):
            return {
                o["object_key"]: o.get("payload_hash")
                for o in state.records("source_objects", snapshot_id=sid)
                if o.get("object_type") == "asset"
            }

        old, new = assets(before), assets(after)
        result = {
            "new": sum(1 for k in new if k not in old),
            "changed": sum(1 for k, h in new.items() if k in old and old[k] != h),
            "removed": sum(1 for k in old if k not in new),
        }
        self._asset_change_cache = ((before, after), result)
        return result

    def _since_last_visit(self, ctx: Any = None, rows: Any = None) -> Dict[str, Any]:
        """What changed since this person marked the migration as seen (by tenant and
        object ID, so it follows the person, not the name)."""

        session = self.session
        state = session.state
        ctx = ctx if ctx is not None else self._ctx
        rows = rows if rows is not None else self.rows
        subject = self._visit_subject()
        marker = ctx.decisions.get(subject, "visit") if subject and ctx else None
        latest = state.latest_snapshot(completed_only=True)
        if not isinstance(marker, dict):
            return {"tracked": bool(subject), "first": True}
        at = marker.get("at") or ""
        me = session._actor_identity()
        proposals_after = [
            p for p in state.records("proposals") if (p.get("created_at") or "") > at
        ]
        outcomes: Dict[str, int] = {}
        for task in state.records("tasks"):
            for outcome in task.get("outcomes") or []:
                if (outcome.get("at") or "") > at and outcome.get(
                    "detail"
                ) != "Dispatching.":
                    outcomes[outcome.get("status")] = (
                        outcomes.get(outcome.get("status"), 0) + 1
                    )
        decided = [
            d
            for d in state.records("decisions")
            if ((d.get("provenance") or {}).get("decided_at") or "") > at
            and not _decided_by(d, me)
            and not str(d.get("source_key", "")).startswith(("visit|", "auth|"))
        ]
        changed = self._source_changes(
            marker.get("snapshot_id"), (latest or {}).get("snapshot_id")
        )
        ops = ctx.ops if ctx is not None else {}
        return {
            "tracked": True,
            "first": False,
            "at": at,
            "assets": self._asset_changes(
                marker.get("snapshot_id"), (latest or {}).get("snapshot_id")
            ),
            "proposals": len(proposals_after),
            "suggested_changes": sum(
                len(p.get("changes") or []) for p in proposals_after
            ),
            "outcomes": outcomes,
            "decisions_by_others": len(decided),
            "resurfaced": sum(
                1
                for r in rows
                if r.get("resurfaced")
                and any(
                    k in changed
                    for k in (ops.get(r["op_id"]) or {}).get("source_keys") or []
                )
            ),
        }

    def _source_changes(self, before: Optional[str], after: Optional[str]) -> set:
        """Source objects new or changed between two inventories."""

        if not after or before == after:
            return set()
        cached = getattr(self, "_source_change_cache", None)
        if cached and cached[0] == (before, after):
            return cached[1]
        state = self.session.state
        old = {
            o["object_key"]: o.get("payload_hash")
            for o in (
                state.records("source_objects", snapshot_id=before) if before else []
            )
        }
        result = {
            o["object_key"]
            for o in state.records("source_objects", snapshot_id=after)
            if old.get(o["object_key"]) != o.get("payload_hash")
        }
        self._source_change_cache = ((before, after), result)
        return result

    @_timed("publish.home")
    def _publish_home(
        self, rows: Any = None, ctx: Any = None, saved: Optional[Dict[str, Any]] = None
    ) -> None:
        session = self.session
        if session is None or session.state is None:
            return
        snapshot = session.state.latest_snapshot()
        ctx = ctx if ctx is not None else self._ctx
        rows = rows if rows is not None else self.rows
        counts = queues.queue_counts(rows, 0, 0) if rows else {}
        stats = plan_stats(rows) if rows else {}
        blockers: Dict[Any, Dict[str, Any]] = {}
        for row in rows:
            if row.get("queue") not in ("needs", "blocked"):
                continue
            text = queues.reason_label((row.get("blockers") or [""])[0])
            if not text:
                continue
            entry = blockers.setdefault(
                (row["queue"], row.get("kind"), row.get("reason")),
                {
                    "text": text,
                    "count": 0,
                    "queue": row["queue"],
                    "kind": row.get("kind"),
                    "reason": row.get("reason"),
                },
            )
            entry["count"] += 1
        progress: Dict[str, Dict[str, int]] = {}
        for row in rows:
            bucket = progress.setdefault(row.get("source") or "Other", {})
            bucket[row["queue"]] = bucket.get(row["queue"], 0) + 1
        self.widget.home = {
            "plan_id": (ctx.plan if ctx is not None else {}).get("plan_id"),
            "plan_update": (
                ctx.plan if ctx is not None else session.latest_plan() or {}
            ).get("automatic_update"),
            "objects": (
                sum((snapshot or {}).get("counts", {}).values()) if snapshot else 0
            ),
            "assets": ((snapshot or {}).get("counts") or {}).get("asset", 0),
            "snapshot_status": (snapshot or {}).get("status"),
            "operations": len(rows),
            "queues": counts,
            "approved": stats.get("approved", 0),
            "applied": stats.get("applied", 0),
            # Run's own number, so Overview's first view and Run agree.
            "to_approve": stats.get("to_approve", 0),
            "blockers": sorted(blockers.values(), key=lambda b: -b["count"])[:6],
            "progress": sorted(
                (
                    {"source": k, "total": sum(v.values()), **v}
                    for k, v in progress.items()
                ),
                key=lambda p: -p["total"],
            )[:15],
            "since": self._since_last_visit(ctx, rows) if ctx is not None else {},
            "suggestions": len(self._lists.get("suggestions") or []),
            "asks": self._home_asks(),
            # Shown from the saved plan revision before the plan is loaded (light).
            "saved": saved,
        }

    def home_summary(self, data: Dict[str, Any]) -> None:
        try:
            self._home_summary_now(data)
        finally:
            if self._history_due and self.session is not None and self.session.state:
                self._publish_history_views()

    def _home_summary_now(self, data: Dict[str, Any]) -> None:
        """Home on open: the funnel, requests and what changed since the last visit,
        read from the saved plan revision. Light: nothing is planned and Fabric is not
        read; when no current saved plan exists, only requests are shown."""

        session = self.session
        if session is None or session.state is None or self._ctx is not None:
            return
        from sempy_labs.migration._purview_to_fabric._proposals import (
            PlanContext,
            refresh_reviews,
        )

        try:
            refresh_reviews(session)
        except Exception:
            pass
        try:
            plan = session.saved_plan(hold=True)
        except Exception:
            plan = None
        latest = session.latest_plan()
        if plan is None:
            self._publish_policy()
            self.widget.home = {
                "partial": True,
                "plan_state": "stale" if latest else "none",
                "changes": _plan_size(latest),
                "asks": self._home_asks(),
                "snapshot_status": (session.state.latest_snapshot() or {}).get(
                    "status"
                ),
            }
            return
        operations = _operation_rows(
            plan["operations"],
            plan.get("tasks") or {},
            plan.get("approved") or {},
            plan.get("approved_now") or {},
        )
        ctx = PlanContext(session, plan)
        queues.enrich(operations, ctx.ops, ctx.decisions, self._asset_index(), {})
        saved = {"revision": plan.get("revision"), "at": plan.get("created_at")}
        # The policy is evaluated over the held revision before Home is published, so
        # the first Overview shows the same outcomes and questions as Questions later
        # (never the saved rows' statuses without the policy's decisions).
        self._publish_policy()
        self._asks_quick, self._asks_later = True, False
        try:
            self._publish_home(rows=operations, ctx=ctx, saved=saved)
        finally:
            self._asks_quick = False
        if self._asks_later:
            # The requests arrived (waited for here): Home again, with them.
            self._publish_home(rows=operations, ctx=ctx, saved=saved)

    def _home_asks(self) -> Dict[str, Any]:
        """Decisions others asked of this person, and answers to their own requests."""

        from sempy_labs.migration._purview_to_fabric import _proposals as proposals

        session = self.session
        if session is None or session.state is None:
            return {}
        if getattr(self, "_asks_quick", False) and set(
            proposals.REVIEW_COLLECTIONS
        ) & set(session.state.pending_collections()):
            # Requests are still being read in the background: Home is shown first
            # and its requests right after (see home_summary).
            self._asks_later = True
            return {"loading": True}
        me = session._actor_identity()
        views = [self._ask_view(c, me) for c in proposals.asks(session.state)]
        runs = [v for v in views if v["open"] and v["mine"] and v["mode"] == "run"]
        for_me = [v for v in views if v["open"] and v["mine"] and v["mode"] != "run"]
        answered = self._answered_asks(me)
        return {
            "run_for_me": sum(v["ops"] for v in runs),
            "run_from": sorted({v["by"] for v in runs})[:3],
            "for_me": len(for_me),
            "from": sorted({v["by"] for v in for_me})[:3],
            "waiting": [
                {"to": v["to"], "label": v["label"], "at": v["at"]}
                for v in views
                if v["open"] and v["by_me"]
            ][:5],
            "answered": answered,
            # Requests: the open asks addressed to this person, and the ones they sent.
            "inbox": [
                _ask_item(v)
                for v in sorted(views, key=lambda v: v["at"] or "", reverse=True)
                if v["open"] and v["mine"]
            ][:ASK_LIST_CAP],
            "outbox": [
                _ask_item(v)
                for v in sorted(
                    views, key=lambda v: (v["open"], v["at"] or ""), reverse=True
                )
                if v["by_me"]
            ][:ASK_LIST_CAP],
        }

    def mark_seen(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        subject = self._visit_subject()
        if subject is None:
            return
        latest = session.state.latest_snapshot(completed_only=True)
        session.decide_many(
            [
                (
                    subject,
                    "visit",
                    {
                        "at": contract.utc_now(),
                        "snapshot_id": (latest or {}).get("snapshot_id"),
                    },
                )
            ],
            replan=False,
        )
        if self._ctx is None:
            # Home shows the saved plan's summary (the plan is not loaded yet).
            self.home_summary({})
        else:
            self._ctx._decisions = None
            self._publish_home()
        self._status(
            "Marked as seen; the next visit shows what changed from now on.", "success"
        )

    def explore(self, data: Dict[str, Any]) -> None:
        """Drill down: Purview source -> account or workspace, with counts per queue."""

        path = [str(p) for p in data.get("path") or []][:1]
        rows = self.rows
        if path:
            rows = [r for r in rows if (r.get("source") or "Other") == path[0]]
            key = queues.sub_label
        else:
            key = lambda r: r.get("source") or "Other"  # noqa: E731
        levels: Dict[str, Dict[str, Any]] = {}
        for row in rows:
            name = key(row)
            entry = levels.setdefault(
                name,
                {
                    "name": name,
                    "account": row.get("account") or "",
                    "sub": queues.sub_key(row) if path else "",
                    "count": 0,
                    "queues": {},
                    "dispositions": {},
                },
            )
            entry["count"] += 1
            entry["queues"][row["queue"]] = entry["queues"].get(row["queue"], 0) + 1
            d = row.get("disposition") or ""
            entry["dispositions"][d] = entry["dispositions"].get(d, 0) + 1
        found = sorted(levels.values(), key=lambda e: -e["count"])
        page = page_of(found, int(data.get("offset") or 0))
        self.widget.explore = {"path": path, **page}

    def export(self, data: Dict[str, Any]) -> None:
        """Send the current Decide view (every matching operation), or every Purview
        object with where it lands (``view="objects"``), as CSV, in chunks."""

        import csv
        import io

        if data.get("view") == "objects":
            return self._export_objects()
        entries: Dict[str, Any] = {}
        rows = [
            dict(
                r,
                becomes=glance.fabric_type(r.get("kind")),
                location_path=" \u203a ".join(
                    p["n"]
                    for p in glance.item_crumb(
                        glance.crumb_of_entry(*e) if e else [], r.get("kind")
                    )
                ),
            )
            for r in queues.matching(self.rows, self._view_params["groups"])
            for e in [self._group_entry(r.get("destination_group"), entries)]
        ]
        columns = [
            "source_label",
            "source",
            "source_qn",
            "becomes",
            "destination_label",
            "location_path",
            "op_id",
            "kind",
            "title",
            "status",
            "queue",
            "disposition",
            "account",
            "wave",
            "priority",
            "assigned_actor",
            "approval",
            "outcome",
            "rule",
            "changed",
            "blockers",
        ]
        buffer = io.StringIO()
        writer = csv.writer(buffer)
        writer.writerow(columns)
        for row in rows:
            values = dict(row, blockers=" | ".join(row.get("blockers") or []))
            writer.writerow(
                ["" if values.get(c) is None else values.get(c) for c in columns]
            )
        self._send_csv(buffer.getvalue(), "purview-to-fabric-operations.csv")
        self._status(
            f"Exported {len(rows):,} change(s) as CSV. Changes come back only through the tool or the Python API.",
            "success",
        )

    def _group_entry(
        self, gid: Optional[str], cache: Dict[str, Any]
    ) -> Optional[tuple]:
        if not gid or self._ctx is None:
            return None
        if gid not in cache:
            value = destinations.entry(self._ctx.decisions, gid)
            cache[gid] = (destinations.summarize(value), value) if value else None
        return cache[gid]

    def _send_csv(self, text: str, name: str, kind: Optional[str] = None) -> None:
        export_id = contract.new_id()
        chunks = _export_chunks(text, EXPORT_CHUNK)
        for index, chunk in enumerate(chunks):
            self.widget.export = {
                "id": export_id,
                "index": index,
                "total": len(chunks),
                "name": name,
                "data": chunk,
                **({"kind": kind} if kind else {}),
            }

    def _export_objects(self) -> None:
        import csv
        import io

        index = self._glance_index()
        if index is None:
            self._status("Run an inventory first.", "warning")
            return
        sources = {k: a.get("source") for k, a in self._asset_index().items()}
        rows = glance.object_map(
            index,
            self._ctx.ops.values() if self._ctx is not None else [],
            self._ctx.decisions if self._ctx is not None else None,
            sources,
        )
        buffer = io.StringIO()
        writer = csv.writer(buffer)
        writer.writerow(glance.OBJECT_MAP_COLUMNS)
        for row in rows:
            writer.writerow(
                [
                    "" if row.get(c) is None else row[c]
                    for c in glance.OBJECT_MAP_COLUMNS
                ]
            )
        self._send_csv(buffer.getvalue(), "purview-to-fabric-objects.csv")
        self._status(
            f"Exported {len(rows):,} Purview object(s) with where they land as CSV.",
            "success",
        )

    def detail(self, data: Dict[str, Any]) -> None:
        self._detail_op = str(data.get("op_id") or "") or None
        self._publish_detail()

    def _publish_detail(self) -> None:
        from sempy_labs.migration._purview_to_fabric._agent import explain_operation

        op_id = self._detail_op
        row = (
            next((r for r in self.rows if r["op_id"] == op_id), None) if op_id else None
        )
        if row is None or self._ctx is None or op_id not in self._ctx.ops:
            self._detail_op = None
            self.widget.detail = {}
            return
        detail = explain_operation(self.session, self._ctx, self._with_comments(row))
        detail["decisions"] = detail["decisions"][-30:]
        detail["comments"] = detail["comments"][-20:]
        # The panel never shows these; on a large mirror they are most of the message.
        for key in ("source_hashes", "source_keys", "destination", "core_fingerprint"):
            detail["operation"].pop(key, None)
        # The object the operation is about, with its curation (object-centric view).
        detail["object"] = self._detail_object(row)
        self.widget.detail = detail

    def view(self, data: Dict[str, Any]) -> None:
        """Show another page of a list, or filter or search it."""

        name = data.get("view")
        if name not in VIEWS:
            return
        params = dict(self._view_params[name])
        if name == "groups" and "queue" in data:
            # Another queue starts without the previous queue's facets.
            params = {k: params[k] for k in ("query", "show_hidden") if k in params}
        keys = ("query", "actor", "scope", "wave", "disposition", "proposal_id", "all")
        keys += ("landing", "show", "open")
        # History: the Activity and Applied changes filters.
        keys += ("types", "who", "when", "since", "until", "outcome", "expand")
        if name == "groups":
            keys = (
                ("query", "queue", "sort")
                + queues.FACETS
                + ("sub", "sub_label", "reason", "reason_label", "rule")
                + ("out", "out_rule", "out_text", "out_label")
            )
        if name == "items":
            keys = ("group", "sub")
        for key in keys:
            if key in data:
                params[key] = str(data.get(key) or "")
                params["offset"] = 0
        for key in (
            "show_hidden",
            "suggested",
            "resurfaced",
            "changed",
            "policy_hidden",
        ):
            if key in data:
                params[key] = bool(data.get(key))
                params["offset"] = 0
        if data.get("policy_hidden") or data.get("out"):
            # Hidden by policy, or one reason of the strip's deferred or hidden work:
            # every queue's hidden work (AC-94.5).
            params["show_hidden"] = True
            params["queue"] = ""
        if "out" in data and not data.get("out"):
            for key in ("out_rule", "out_text", "out_label"):
                params.pop(key, None)
        params.setdefault("offset", 0)
        if "offset" in data:
            params["offset"] = int(data.get("offset") or 0)
        self._view_params[name] = params
        if name == "groups":
            self._view_params["items"] = {"offset": 0}
            self._publish_view("items")
        self._publish_view(name)

    def _publish(self) -> None:
        """Push the session's current state to the widget."""

        session = self.session
        state = session.state if session else None
        if state is None:
            return
        snapshot = state.latest_snapshot()
        self.widget.snapshot = dict(snapshot) if snapshot else {}
        self.widget.extractions = (
            sorted(
                state.records("extractions", snapshot_id=snapshot["snapshot_id"]),
                key=lambda e: (e.get("experience") or "", e.get("entity") or ""),
            )
            if snapshot
            else []
        )
        coverage = session.coverage() if snapshot else None
        if coverage:
            coverage = dict(coverage)
            self._lists["assets"] = coverage.pop("assets")
            coverage["assets_total"] = len(self._lists["assets"])
        else:
            self._lists["assets"] = []
        self.widget.coverage = coverage or {}
        self._publish_view("assets")
        self.widget.snapshots = _snapshot_summaries(state)
        from sempy_labs.migration._purview_to_fabric._report import operation_summary

        self.widget.operations = operation_summary(state)
        report = session.report()
        self.widget.report_md = render_markdown(report)
        if set(state.pending_collections()) & {"events", "comments", "proposals"}:
            # The history, requests and diagnostics need what is still being read
            # in the background: published with Home (opening does not wait).
            self._history_due = True
            return
        self._publish_history_views()

    _history_due = False

    def _publish_history_views(self) -> None:
        """The history, requests and diagnostics views."""

        state = self.session.state
        self._history_due = False
        self.widget.events = _event_rows(state)
        self.widget.diagnostics = json.dumps(
            export_diagnostics(state), indent=1, default=str
        )
        self._publish_history()

    # -- actions --------------------------------------------------------------
    # Seconds an action may run; None or 0 for no limit (overridable, e.g. in tests).
    time_limits: Dict[str, Optional[float]] = {}

    def _time_limit(self, action: Optional[str]) -> Optional[float]:
        if action in self.time_limits:
            return self.time_limits[action]
        if action in UNLIMITED_ACTIONS or action in _LIGHT_ACTIONS:
            return None
        return ACTION_TIME_LIMITS.get(action, ACTION_TIME_LIMIT_SECONDS)

    def _report_stage(self, text: str) -> None:
        """Show the stage a long step is in, so it never looks frozen."""

        self._stage_text = text
        self._status(f"{text}\u2026")
        self._stage_status = self.widget.status

    def _note_stop(self) -> None:
        self._stopped_stage = getattr(self, "_stage_text", None)

    def _stopped(self, limit: float) -> None:
        stage = getattr(self, "_stopped_stage", None)
        if self.session is not None:
            # The next change plans in full rather than patching what was interrupted.
            self.session._plan_cache = None
        minutes = max(1, round(limit / 60))
        self._status(
            f"This step took longer than {minutes} minute(s) and was stopped"
            + (f" while: {stage[:1].lower()}{stage[1:]}" if stage else "")
            + ". What it recorded so far is kept; Build plan brings the plan up to "
            "date. The tool is usable again.",
            "error",
        )

    def handle(self, data: Dict[str, Any]) -> None:
        from sempy_labs.migration._purview_to_fabric._quiet import (
            capture_output,
            quiet_logs,
        )
        from sempy_labs.migration._purview_to_fabric._watchdog import (
            ActionTimedOut,
            time_limit,
        )

        if isinstance(data, dict) and "_requests" in data:
            data = {k: v for k, v in data.items() if k != "_requests"}
        status_before = getattr(self.widget, "status", None)
        failed = False
        action = (data or {}).get("action")
        limit = self._time_limit(action)
        self._stage_text = self._stage_status = self._stopped_stage = None
        session = self.session
        if session is not None:
            session.progress = self._report_stage
        recorded = timings.recording(str(action))
        rec = recorded.__enter__()
        self._holds = contextlib.ExitStack()
        self._held_store = None
        output = None
        try:
            with capture_output() as output, quiet_logs(), self._holds:
                # Background table maintenance waits until the action ends (the tool idle).
                self._hold_store()
                with (
                    timings.paused_gc()
                    if action not in _GC_KEPT_ACTIONS
                    else contextlib.nullcontext()
                ), time_limit(limit, on_stop=self._note_stop):
                    failed = self._handle(data) is False
        except ActionTimedOut:
            failed = True
            self._stopped(limit)
        finally:
            status = getattr(self.widget, "status", None) or {}
            if (
                failed
                or (status is not status_before and status.get("kind") == "error")
            ) and (getattr(self.widget, "home", None) or {}).get("evaluating"):
                self.widget.home = {
                    "partial": True,
                    "plan_state": "review",
                    "problem": (self.widget.status or {}).get("message")
                    or "The plan could not be evaluated. Refresh the plan to retry.",
                }
            if output is not None:
                diagnostic = output.diagnostic()
                if diagnostic:
                    rec.messages.insert(0, f"Captured output:\n{diagnostic}")
            recorded.__exit__(None, None, None)
            self._publish_timings(rec)
            if session is not None:
                session.progress = None
            if (
                self._stage_status is not None
                and getattr(self.widget, "status", None) is self._stage_status
            ):
                # The step ended without a message of its own: no stage stays shown.
                self.widget.status = status_before
            self._stage_text = self._stage_status = None
            seq = (data or {}).get("seq")
            if seq is not None:
                status = getattr(self.widget, "status", None) or {}
                failed = failed or (
                    status is not status_before and status.get("kind") == "error"
                )
                # A stable signal that this request finished (tests and automation wait on it).
                self.widget.done = {
                    "seq": seq,
                    "action": (data or {}).get("action"),
                    "ok": not failed,
                }

    def _hold_store(self) -> None:
        """Hold the session store's background work (maintenance, keeping reads on
        disk) until the action ends; called again once connecting opened a store."""

        store = getattr(self.session, "store", None)
        holds = getattr(self, "_holds", None)
        if (
            store is None
            or holds is None
            or store is getattr(self, "_held_store", None)
        ):
            return
        hold = getattr(store, "hold_maintenance", None)
        if callable(hold):
            holds.enter_context(hold())
            self._held_store = store

    def _publish_timings(self, rec: Any) -> None:
        """Log the action's per-phase timings (DEBUG) and keep the latest on the widget's
        ``timings`` trait, so a tester can send the breakdown from Fabric. Quick light
        actions (paging, polls) are not kept."""

        try:
            result = rec.finish()
            if (
                result["action"] in _LIGHT_ACTIONS
                and result["seconds"] < 1.0
                and not result.get("messages")
            ):
                return
            timings.log(result)
            recent = [result] + list(
                (getattr(self.widget, "timings", None) or {}).get("recent") or []
            )[:19]
            self.widget.timings = {
                "last": result,
                "text": timings.text(result),
                "recent": recent,
            }
            diagnostics = json.loads(getattr(self.widget, "diagnostics", None) or "{}")
            diagnostics["action_output"] = [
                {"action": item["action"], "messages": item["messages"]}
                for item in recent
                if item.get("messages")
            ]
            self.widget.diagnostics = json.dumps(diagnostics, default=str)
        except Exception:  # noqa: BLE001 - diagnostics never fail an action
            pass

    def _handle(self, data: Dict[str, Any]) -> Optional[bool]:
        action = (data or {}).get("action")
        handlers = {
            "connect": self.connect,
            "preflight": self.preflight,
            "inventory": self.inventory,
            "load_lakehouses": self.load_lakehouses,
            "reload_workspaces": self.reload_workspaces,
            "plan": self.plan,
            "decide": self.decide,
            "approve": self.approve,
            "execute": self.execute,
            "execute_continue": self.execute,
            "pause": self.pause,
            "cancel": self.cancel,
            "reassess": self.reassess,
            "landing_readiness": self.landing_readiness,
            "undo_plan": self.undo_plan,
            "undo_approve": self.undo_approve,
            "undo_execute": self.undo_execute,
            "organize": self.organize,
            "approve_wave": self.approve_wave,
            "execute_wave": self.execute_wave,
            "readiness": self.readiness,
            "continuity": self.continuity,
            "history_export": self.history_export,
            "closeout": self.closeout,
            "closeout_accept": self.closeout_accept,
            "closeout_export": self.closeout_export,
            "closeout_refresh": self.closeout_refresh,
            "assessment": self.assessment,
            "device_sign_in": self.device_sign_in,
            "suggestion_accept": self.suggestion_accept,
            "bulk": self.bulk,
            "wl_conns": self.wl_conns,
            "rule_preview": self.rule_preview,
            "rule_save": self.rule_save,
            "rule_remove": self.rule_remove,
            "view_save": self.view_save,
            "view_open": self.view_open,
            "view_delete": self.view_delete,
            "load_connections": self.load_connections,
            "conn_create": self.conn_create,
            "conn_delete": self.conn_delete,
            "mark_seen": self.mark_seen,
            "export": self.export,
            "suggestion_reject": self.suggestion_reject,
            "comment": self.comment,
            "review_seen": self.review_seen,
            "dest_set": self.dest_set,
            "dest_accept": self.dest_accept,
            "concept_defer": self.concept_defer,
            "curation_defer": self.curation_defer,
            "template_set": self.template_set,
            "template_preview": self.template_preview,
            "template_page": self.template_page,
            "curation_undo": self.curation_undo,
            "ask": self.ask,
            "ask_answer": self.ask_answer,
            "ask_approve": self.ask_approve,
            "ask_withdraw": self.ask_withdraw,
            "ask_done": self.ask_done,
            "policy_adopt": self.policy_adopt,
            "policy_save": self.policy_save,
            "policy_reset": self.policy_reset,
            "policy_clear": self.policy_clear,
            "policy_export": self.policy_export,
            "policy_import": self.policy_import,
            "policy_update_adopt": self.policy_update_adopt,
            "policy_exception": self.policy_exception,
            "policy_preview": self.policy_preview,
            "policy_reset_op": self.policy_reset_op,
            "policy_approve": self.policy_approve,
        }
        handler = handlers.get(action)
        if action in _LIGHT_ACTIONS:
            # Paging, drilling down, opening details and checking for others' suggestions
            # are instant and never lock the controls.
            try:
                {
                    "view": self.view,
                    "detail": self.detail,
                    "explore": self.explore,
                    "poll_reviews": self.poll_reviews,
                    "dest_view": self.dest_view,
                    "dest_pick": self.dest_pick,
                    "dest_accept_preview": self.dest_accept_preview,
                    "wl_card": self.wl_card,
                    "objects": self.objects_view,
                    "estate": self.estate_view,
                    "home_summary": self.home_summary,
                    "policy_view": self.policy_view,
                    "policy_simulate": self.policy_simulate,
                    "policy_byrule": self.policy_byrule,
                    "policy_rule_from": self.policy_rule_from,
                    "policy_make_automatic": self.policy_make_automatic,
                    "policy_approve_preview": self.policy_approve_preview,
                    "policy_update_preview": self.policy_update_preview,
                    "conn_create_open": self.conn_create_open,
                    "explore_match": self.explore_match,
                    "explore_options": self.explore_options,
                }[action](data)
            except Exception as exc:
                self._status(
                    f"{type(exc).__name__}: {safe_detail(str(exc), 500)}", "error"
                )
            return
        if handler is None:
            return
        self._busy_depth += 1
        self.widget.busy = True
        if action in REPLANNING and self.rows and self._busy_depth == 1:
            # Recording a decision re-plans every operation; on a large estate that takes
            # a while, so say so before the controls lock.
            self._status(
                f"Recording the change, then updating the plan for {len(self.rows):,} "
                "changes; each step is shown here as it starts."
            )
        before = getattr(self.widget, "status", None)
        try:
            handler(data)
            self._answer_ask(data, before)
        except Exception as exc:
            self._status(f"{type(exc).__name__}: {safe_detail(str(exc), 500)}", "error")
        finally:
            self._busy_depth -= 1
            if self._busy_depth <= 0:
                self._busy_depth = 0
                self.widget.busy = False
                # traitlets only sends a change; re-send so a browser that missed an
                # earlier update (seen in Fabric) cannot stay disabled.
                send_state = getattr(self.widget, "send_state", None)
                if callable(send_state):
                    send_state(["busy", "status"])

    def reload_workspaces(self, data: Dict[str, Any]) -> None:
        self.widget.picker_loading = True
        try:
            self.widget.workspaces = self.list_workspaces()
        finally:
            self.widget.picker_loading = False

    def load_lakehouses(self, data: Dict[str, Any]) -> None:
        workspace_id = str(data.get("workspace_id") or "")
        if not workspace_id:
            return
        self.widget.picker_loading = True
        try:
            lakehouses = dict(self.widget.lakehouses)
            lakehouses[workspace_id] = self.list_lakehouses(workspace_id)
            self.widget.lakehouses = lakehouses
        finally:
            self.widget.picker_loading = False

    def connect(self, data: Dict[str, Any]) -> None:
        form = dict(self.widget.form)
        form.update(data.get("form") or {})
        self.widget.form = form
        auto = bool(data.get("auto"))
        if not (form.get("purview_account") or "").strip():
            self._status("Enter the Purview account to migrate.", "error")
            return
        if not form.get("lakehouse_id") and not form.get("lakehouse_name"):
            self._status(
                "Select the lakehouse that stores the migration state.", "error"
            )
            return
        self._status(
            f"Connecting to Purview account '{form['purview_account'].strip()}' and opening "
            f"the migration state in lakehouse '{form.get('lakehouse_name') or form.get('lakehouse_id')}'. "
            "In a new Spark session the first lakehouse read starts Spark, which can take "
            "a minute or two."
        )
        # Nothing from an earlier connection attempt (another credential) may remain.
        self.widget.connection = {}
        self.widget.preflight = {}
        if self.purview_provider is None and form.get("auth_mode") != "device_code":
            self.widget.device_code = {}
        self.session = None
        self._people_cache = None
        self._noticed = None
        self._glance_reset()
        self.session = self.session_factory(form)
        self._hold_store()
        not_tried = False
        if form.get("auth_mode") in (None, "", "default", "device_code"):
            if self.purview_provider is not None:
                self.session.use_purview_token_provider(self.purview_provider)
            elif form.get("auth_mode") == "device_code":
                self.device_sign_in({"form": form})
                return
            elif auto and notebook_identity_known_to_fail(
                getattr(self.session, "token_provider", None)
            ):
                # Opening the tool does not wait for a request that cannot work; the
                # person chooses how to sign in (or their last choice is used).
                self.session.use_purview_token_provider(
                    purview_sign_in_needed_provider()
                )
                not_tried = True
                # Known before the migration state opens (which can take a minute in a
                # new Spark session): the way to connect is shown at once.
                self.widget.connection = {
                    "purview_account": form["purview_account"].strip(),
                    "purview_sign_in_needed": True,
                    "blocked": True,
                    "opening": True,
                }
        connection = self.session.connect()
        if not_tried and not connection.get("blocked"):
            remembered = self._remembered_auth()
            if remembered and remembered["auth_mode"] == "key_vault":
                self.connect({"form": dict(form, **remembered)})
                return
            if remembered and remembered["auth_mode"] == "device_code":
                # Preselected; an interactive sign-in only starts when the person asks.
                form = dict(form, auth_mode="device_code")
                self.widget.form = form
        if not connection.get("blocked"):
            timeout = getattr(self.session.fabric, "notebook_session_timeout", None)
            connection = dict(
                connection,
                session_timeout_minutes=timeout() if callable(timeout) else None,
            )
        self.widget.connection = connection
        if connection.get("blocked"):
            if connection.get("purview_sign_in_needed"):
                self._status(
                    "Choose how to sign in to Purview: a service principal from Key "
                    "Vault, or sign in with a code. Fabric notebooks do not issue Purview "
                    "tokens for the notebook identity."
                )
                return
            self._status(
                "The migration is blocked; see the connection details.", "error"
            )
            return
        if (self.widget.device_code or {}).get("state") == "failed" and (
            connection.get("source_access") or {}
        ).get("available"):
            # Purview is readable now: an earlier failed sign-in no longer applies.
            self.widget.device_code = {}
        if (connection.get("source_access") or {}).get("available") is not False:
            self._remember_auth(form)
        self.preflight({})
        self._publish()
        if connection.get("purview_sign_in_needed"):
            self._status(
                f"Opened the saved migration of '{connection['purview_account']}'. To read "
                "Purview again, choose how to sign in to Purview on the Connect tab."
            )
            return
        snapshot = self.session.state.latest_snapshot() if self.session.state else None
        self._status(
            f"Connected to '{connection['purview_account']}'. "
            + (
                "The saved inventory and plan are shown; open Plan to continue."
                if snapshot
                else "Review the preflight, then run the inventory."
            ),
            "success",
        )

    # Remembered per person in the migration state: the mode and Key Vault secret
    # NAMES only (values are read from Key Vault at run time and never stored).
    _AUTH_NAMES = (
        "key_vault_uri",
        "key_vault_tenant_id",
        "key_vault_client_id",
        "key_vault_client_secret",
    )

    def _auth_subject(self) -> Optional[str]:
        identity = self.session._actor_identity() if self.session else {}
        if not identity.get("object_id"):
            return None
        return contract.key_identity_subject(
            f"auth|{identity.get('tenant_id')}|{identity['object_id']}"
        )

    def _auth_preference(self, form: Dict[str, Any]) -> Optional[Dict[str, str]]:
        mode = form.get("auth_mode") or "default"
        if mode not in ("default", "key_vault", "device_code"):
            return None
        value = {"auth_mode": mode}
        if mode == "key_vault":
            names = {k: str(form.get(k) or "").strip() for k in self._AUTH_NAMES}
            if not all(names.values()):
                return None
            value.update(names)
        return value

    def _remembered_auth(self) -> Optional[Dict[str, str]]:
        """The Purview authentication this person last connected with, if any."""

        state = getattr(self.session, "state", None)
        subject = self._auth_subject()
        if state is None or subject is None:
            return None
        latest = None
        for record in state.records("decisions"):
            if (
                contract.key_identity_subject(record.get("source_key")) == subject
                and record.get("choice") == "auth"
            ):
                at = (record.get("provenance") or {}).get("decided_at") or ""
                if latest is None or at >= latest[0]:
                    latest = (at, record)
        value = ((latest[1].get("destination") or {}).get("value")) if latest else None
        return self._auth_preference(value) if isinstance(value, dict) else None

    def _remember_auth(self, form: Dict[str, Any]) -> None:
        subject = self._auth_subject()
        value = self._auth_preference(form)
        if subject is None or value is None or self._remembered_auth() == value:
            return
        try:
            self.session.decide_many([(subject, "auth", value)], replan=False)
        except Exception:
            # Best effort: not remembering a preference never blocks the migration.
            pass

    def device_sign_in(self, data: Dict[str, Any]) -> None:
        """Interactive Purview sign-in (device code); waits for the person to finish."""

        if self.session is None:
            self.connect(data)
            return

        def prompt(info: Dict[str, Any]) -> None:
            self.widget.device_code = dict(info, state="waiting")
            self._status(
                "Open the sign-in page and enter the code to sign in to Purview. "
                "Waiting for you to finish..."
            )

        provider = self.device_code_provider(self.session.fabric.tenant_id(), prompt)
        try:
            provider()
        except Exception as exc:
            self.widget.device_code = {
                "state": "failed",
                "message": safe_detail(str(exc), 400),
            }
            self._status(
                (
                    (
                        "Your organization blocks device code sign-in (Conditional Access). "
                        "Use a service principal instead: choose 'Service principal (Key Vault)' "
                        "and give the Key Vault and secret names."
                    )
                    if _CONDITIONAL_ACCESS.search(str(exc))
                    else "Purview sign-in did not complete."
                ),
                "error",
            )
            return
        self.purview_provider = provider
        # The code is no longer needed once used; only the state remains on screen.
        self.widget.device_code = {"state": "signed_in"}
        form = dict(self.widget.form)
        form.update(data.get("form") or {})
        # Remembered as this person's way to sign in to Purview for this migration.
        form["auth_mode"] = "device_code"
        self.connect({"form": form})

    def preflight(self, data: Dict[str, Any]) -> None:
        if self.session is None:
            return
        self.widget.preflight = self.session.preflight()

    def inventory(self, data: Dict[str, Any]) -> None:
        if self.session is None:
            self._status("Connect first.", "error")
            return

        last = {"at": 0.0, "key": None}

        def activity(detail: Dict[str, Any]) -> None:
            # Throttled: every trait update is a message to the browser.
            now = time.monotonic()
            key = (detail.get("phase"), detail.get("scope"))
            if key == last["key"] and now - last["at"] < PROGRESS_INTERVAL:
                return
            last.update(at=now, key=key)
            self.widget.progress = {
                "current": detail.get("step") or 0,
                "total": detail.get("steps") or 0,
                "label": detail.get("scope") or "",
                "phase": detail.get("phase"),
                "done": detail.get("done"),
                "of": detail.get("total"),
                "unit": detail.get("unit"),
            }

        self.widget.tab = "inventory"
        waiting = self.session.interrupted_inventory()
        if waiting:
            details = (
                f" and {waiting['details_done']:,} of {waiting['details_total']:,} "
                "asset details"
                if waiting.get("details_total")
                else ""
            )
            self._status(
                f"Resuming the interrupted inventory from {waiting['started_at']}: "
                f"{waiting['scopes_done']} of {waiting['scopes']} scopes{details} are "
                "already saved and are not read again. Nothing is written to Purview "
                "or Fabric."
            )
        else:
            self._status("Inventory running. Nothing is written to Purview or Fabric.")
        activity({"phase": "Starting", "step": 0, "steps": 0})
        try:
            snapshot = self.session.inventory(activity=activity)
        finally:
            self.widget.progress = {}
            self._publish()
        visibility = (self.widget.coverage or {}).get("visibility") or {}
        if snapshot["status"] == contract.SNAPSHOT_COMPLETE:
            self._status("Inventory complete.", "success")
        elif visibility.get("severity") == "access":
            # Nothing failed: some scopes are outside this identity's permissions.
            denied = len(visibility.get("incomplete_scopes") or [])
            self._status(
                "Inventory read everything this identity can access. Visibility is "
                f"incomplete: {denied} scope{'' if denied == 1 else 's'} "
                f"{'is' if denied == 1 else 'are'} not readable with its permissions; "
                "see Coverage and Scopes read.",
                "warning",
            )
        else:
            self._status(
                "Inventory finished with incomplete scopes; see the scopes and recovery "
                "actions below.",
                "error",
            )

    # -- planning and execution (Phase 2) -------------------------------------------
    def _require_session(self):
        if self.session is None:
            raise RuntimeError("Connect first.")
        return self.session

    def _publish_plan(
        self, plan: Optional[Dict[str, Any]] = None, stage_text: Optional[str] = None
    ) -> None:
        if getattr(self, "_dest_cache", None):
            # Source groups can change with the plan; shared tokens are recomputed.
            self._dest_cache["noise"] = None
        session = self._require_session()
        self.widget.home = dict(
            getattr(self.widget, "home", None) or {}, evaluating=True
        )
        if plan is None:

            def stage(text: str) -> None:
                self._status(
                    f"{stage_text}: {text}\u2026"
                    if stage_text
                    else f"Building the plan: {text}\u2026 Nothing is changed."
                )

            plan = session.plan(progress=stage)
        self._status(
            f"Preparing the plan for display ({len(plan['operations']):,} changes)\u2026"
        )
        operations = _operation_rows(
            plan["operations"],
            plan.get("tasks") or {},
            plan.get("approved") or {},
            plan.get("approved_now") or {},
        )
        self._lists["matches"] = [
            {
                k: m.get(k)
                for k in (
                    "source_key",
                    "name",
                    "qualified_name",
                    "source",
                    "status",
                    "candidates",
                    "basis",
                    "detail",
                    "item_level",
                )
            }
            | {
                "item": (
                    {
                        k: (m.get("item") or {}).get(k)
                        for k in ("id", "displayName", "type", "workspaceId")
                    }
                    if m.get("item")
                    else None
                )
            }
            for m in plan.get("matches") or []
            if m["status"] != "not_applicable"
        ]
        self._publish_tasks(plan, operations)
        self.rows = operations
        from sempy_labs.migration._purview_to_fabric._proposals import PlanContext

        self._ctx = PlanContext(session, plan)
        self._ctx.people = lambda: self._people()["people"]
        self._annotate()
        queues.enrich(
            operations,
            self._ctx.ops,
            self._ctx.decisions,
            self._asset_index(),
            self._open_by_op,
        )
        self.rows = operations
        self._annotate_rules()
        self.widget.plan = {
            "plan_id": plan["plan_id"],
            "revision": plan["revision"],
            "stats": plan_stats(operations),
            "ready_digest": selection_digest(r for r in operations if is_ready(r)),
            "deferred": plan.get("deferred") or [],
            "matches_total": len(self._lists["matches"]),
            "not_applicable": sum(
                1 for m in plan.get("matches") or [] if m["status"] == "not_applicable"
            ),
            "source_freshness": plan.get("source_freshness"),
        }
        for name in (
            "groups",
            "items",
            "matches",
            "ready",
            "outcomes",
            "tasks",
            "manual",
        ):
            if (
                name == "groups"
                and getattr(self.widget, "tab", None) == "execute"
                and len(operations) > DEFER_WORKLIST_OPS
            ):
                # Run does not show the Worklist (the largest view to build, seen in
                # Fabric: most of opening Run); it is built when Decide opens.
                self.widget.decide = dict(self.widget.decide or {}, stale=True)
                continue
            self._publish_view(name)
        self._publish_destinations()
        if self._detail_op:
            self._publish_detail()
        from sempy_labs.migration._purview_to_fabric._report import operation_summary

        self.widget.operations = operation_summary(session.state)
        self.widget.events = _event_rows(session.state)
        if self._history_due:
            self._publish_history_views()
        else:
            self._publish_history()
        self._publish_handoff()
        self._refresh_closeout(plan)
        self._publish_policy()
        self._publish_home()

    def _publish_approvals(self) -> None:
        """After approving: only the approval of each shown operation, the counts and
        the views that show them change. Nothing is planned again (approving changes
        no plan input); without the plan shown, it is published in full."""

        session = self._require_session()
        plan = session.held_plan()
        if (
            plan is None
            or not self.rows
            or (self.widget.plan or {}).get("plan_id") != plan.get("plan_id")
        ):
            self._publish_plan()
            return
        tasks = plan.get("tasks") or {}
        approved, now = plan["approved"], plan["approved_now"]
        for row in self.rows:
            if (tasks.get(row["op_id"]) or {}).get("status") != contract.APPLIED:
                row["approval"] = _approval_state(row, approved, now)
        if self._ctx is not None and isinstance(getattr(self._ctx, "plan", None), dict):
            self._ctx.plan["approved"], self._ctx.plan["approved_now"] = approved, now
        # The counts first: they are what the person waits for.
        self.widget.plan = dict(self.widget.plan, stats=plan_stats(self.rows))
        # The Worklist does not show approvals; it is not rebuilt.
        for name in ("ready", "items"):
            self._publish_view(name)
        self._publish_tasks(plan, self.rows)
        self._publish_home()
        self._publish_handoff()

    @_timed("publish.history")
    def _publish_history(self) -> None:
        session = self.session
        if session is None or session.state is None:
            return
        undoable = [t["task_id"] for t in session.undo_candidates()]
        history = _history(session.state, undoable)
        self._lists["history"] = history.pop("operations")
        history["operations_total"] = len(self._lists["history"])
        history["asks"] = self._history_asks()
        history["connections"] = self.connection_receipts()
        # Activity: every event, filtered and paged here (the timeline is not sent).
        self._lists["activity"] = history_query.activity_events(
            session.state, _actor_label, undoable
        )
        history["activity_total"] = len(self._lists["activity"])
        self.widget.history = history
        # The page shown is rebuilt from the new list, so an execution or an undo
        # shows at once (it lagged one step behind when views were published first).
        self._publish_view("history")
        self._publish_view("activity")

    def history_export(self, data: Dict[str, Any]) -> None:
        """Export CSV: every Activity row matching the current filter."""

        if "activity" not in self._lists:
            self._publish_history()
        rows = history_query.matching(
            self._lists.get("activity") or [], self._view_params["activity"]
        )
        self._send_csv(history_query.to_csv(rows), "purview-to-fabric-history.csv")
        self._status(f"Exported {len(rows):,} history event(s) as CSV.", "success")

    def _history_asks(self) -> List[Dict[str, Any]]:
        """Who asked whom to decide what, and who answered (latest 50)."""

        from sempy_labs.migration._purview_to_fabric._proposals import asks

        session = self.session
        me = session._actor_identity()
        return [
            {k: v for k, v in self._ask_view(c, me).items() if k != "value"}
            for c in asks(session.state)[:50]
        ]

    def _publish_asks(self) -> None:
        """Requests changed (here or in another session): the Worklist, Home, Run and
        the History list of requests; nothing is planned."""

        self._publish_view("groups")
        self._publish_home()
        self._publish_handoff()
        if self.widget.history:
            self.widget.history = dict(self.widget.history, asks=self._history_asks())
        self._publish_view("history")

    def _scope_name(self, scope: Optional[str]) -> Optional[str]:
        if not scope or scope == TENANT_SCOPE:
            return "Tenant" if scope else None
        if scope not in self._scope_names:
            try:
                self._scope_names[scope] = self.session.fabric.workspace_name(scope)
            except Exception:
                self._scope_names[scope] = None
        return self._scope_names[scope] or scope

    @_timed("publish.tasks")
    def _publish_tasks(
        self, plan: Dict[str, Any], operations: List[Dict[str, Any]]
    ) -> None:
        """Assignment, waves and priorities (FR-44, FR-52, FR-53)."""

        session = self._require_session()
        identity = session._actor_identity()
        actors: Dict[str, str] = {}
        for row in operations:
            row["scope_name"] = self._scope_name(row["scope"])
            row["assigned_scope_name"] = self._scope_name(row["assigned_scope"])
            assignment = {
                "actor": row.get("assigned_actor"),
                "scope": row.get("assigned_scope"),
                "principal": row.get("assigned_principal"),
            }
            row["assigned_to_me"] = assignment_matches(assignment, identity)
            if row.get("assignee_key"):
                actors.setdefault(row["assignee_key"], row["assigned_actor"] or "")
        people = self._people()
        self.widget.tasks = {
            "me": session._actor_name(),
            "actors": sorted(actors.items(), key=lambda kv: kv[1].casefold()),
            "people": [
                {
                    "value": principal_label(p),
                    "object_id": p["object_id"],
                    "type": p.get("type"),
                    "upn": friendly_upn(p.get("upn")),
                    "role": p.get("role"),
                    "can_update_state": p.get("can_update_state"),
                }
                for p in people["people"]
            ],
            "people_problem": people["problem"],
            "scopes": sorted(
                {(r["scope"], r["scope_name"]) for r in operations},
                key=lambda x: (x[0] != TENANT_SCOPE, str(x[1]).lower()),
            ),
            "waves": self._wave_rows(plan, operations),
            "notice": VISIBILITY_NOTICE,
            "source_freshness": plan.get("source_freshness"),
            "read_only": session.persistence_error,
        }

    @staticmethod
    def _wave_rows(
        plan: Dict[str, Any], operations: List[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        """Wave summaries without per-operation lists; 'Approve N' covers the
        wave's ready operations, identified by ``ready_digest``."""

        ready: Dict[Optional[str], List[Dict[str, Any]]] = {}
        for row in operations:
            if is_ready(row):
                ready.setdefault(row.get("wave"), []).append(row)
        waves = []
        for wave in wave_summaries(plan, plan.get("approved_now") or {}):
            wave = dict(wave)
            wave.pop("operations", None)
            rows = ready.get(wave["wave"], [])
            wave["ready"] = len(rows)
            wave["approved"] = sum(row.get("approval") == "approved" for row in rows)
            wave["ready_digest"] = selection_digest(rows)
            external = wave.get("external_prerequisites") or []
            wave["external_total"] = len(external)
            wave["external_prerequisites"] = external[:20]
            waves.append(wave)
        return waves

    def _publish_readiness(self) -> None:
        session = self._require_session()
        readiness = session.retirement_readiness(session.held_plan())
        for row in readiness["outstanding"]:
            row["scope_name"] = self._scope_name(row["scope"])
        self.widget.readiness_md = render_readiness(readiness, session.purview_account)
        readiness = dict(readiness)
        readiness["outstanding_total"] = len(readiness["outstanding"])
        readiness["outstanding"] = readiness["outstanding"][:LIST_CAP]
        self.widget.readiness = readiness

    def _publish_undo(self, plan: Optional[Dict[str, Any]] = None) -> None:
        session = self._require_session()
        plan = plan or session.plan_undo()
        rows = _operation_rows(
            plan["operations"],
            plan.get("tasks") or {},
            session.approved_operations(),
            session.approved_operations(current_session=True),
        )
        self._lists["undo"] = rows
        reversible = [
            r
            for r in rows
            if r.get("status") == "ready" and r.get("outcome") != contract.APPLIED
        ]
        counts: Dict[str, int] = {}
        for row in rows:
            counts[row["status"]] = counts.get(row["status"], 0) + 1
        self.widget.undo = {
            "plan_id": plan["plan_id"],
            "revision": plan["revision"],
            "selection": plan.get("selection") or [],
            "counts": counts,
            "reversible": len(reversible),
            "reversible_digest": selection_digest(reversible),
            "approved": sum(
                1
                for r in rows
                if r.get("approval") == "approved"
                and r.get("outcome") != contract.APPLIED
            ),
            "not_reversed": plan.get("not_reversed") or [],
        }
        self._publish_view("undo")
        self._publish_history()

    # -- reassessment, history and undo (Phase 3) --------------------------------------
    def landing_readiness(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        rows = session.landing_readiness()
        self.widget.landing = {"rows": rows}
        self._publish_plan()
        waiting = [r for r in rows if r["state"] != "ready"]
        self._status(
            (
                "Every landing is ready."
                if rows and not waiting
                else (
                    f"{len(waiting)} landing(s) are not ready yet; see Landing readiness."
                    if rows
                    else "Nothing has landed yet."
                )
            ),
            "error" if any(r["state"] == "failed" for r in rows) else "info",
        )

    def reassess(self, data: Dict[str, Any]) -> None:
        session = self._require_session()

        def progress(current: int, total: int, entity: str) -> None:
            self.widget.progress = {"current": current, "total": total, "label": entity}

        self.widget.tab = "history"
        self._status("Reassessing Purview and Fabric. Nothing is changed.")
        try:
            report = session.reassess(progress=progress)
        finally:
            self.widget.progress = {}
            self._publish()
        self.widget.reassessment = report
        self._publish_plan()
        self._status(report["message"], "success")

    def undo_plan(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        task_ids = [str(t) for t in data.get("task_ids") or []]
        # Only the selected changes are planned for reversal, not the whole plan.
        self._status(
            f"Planning the reversal of {len(task_ids):,} change"
            f"{'' if len(task_ids) == 1 else 's'}\u2026 Nothing is reversed."
        )
        plan = session.plan_undo(
            task_ids,
            progress=lambda text: self._status(
                f"Planning the undo: {text}\u2026 Nothing is reversed."
            ),
        )
        self._publish_undo(plan)
        counts: Dict[str, int] = {}
        for op in plan["operations"]:
            counts[op["status"]] = counts.get(op["status"], 0) + 1
        self._status(
            "Undo planned: "
            + ", ".join(f"{n} {k.replace('_', ' ')}" for k, n in sorted(counts.items()))
            + ". Nothing is reversed until you approve it."
        )

    def undo_approve(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        fingerprints = data.get("fingerprints")
        if not isinstance(fingerprints, dict) and "digest" in data:
            shown = [
                r
                for r in self._lists["undo"]
                if r.get("status") == "ready" and r.get("outcome") != contract.APPLIED
            ]
            fingerprints = self._shown_fingerprints(shown, data.get("digest"))
            if fingerprints is None:
                self._publish_undo()
                self._status(self._CHANGED_SINCE_SHOWN, "error")
                return
        approval = session.approve_undo(
            fingerprints=(
                {str(k): str(v) for k, v in fingerprints.items()}
                if isinstance(fingerprints, dict)
                else None
            )
        )
        self._publish_undo()
        changed = approval.get("not_approved") or []
        self._status(
            f"Approved {len(approval['operations'])} reversal(s) as {approval['actor']}"
            + (
                f"; {len(changed)} changed since you reviewed them and were not approved."
                if changed
                else ". Nothing has been reversed yet."
            ),
            "error" if changed else "success",
        )

    def undo_execute(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        summary = session.execute_undo(
            progress=lambda text: self._status(f"Undo: {text}\u2026")
        )
        self._status("Undo: showing the reversals\u2026")
        self._publish_undo()
        self._publish_plan(stage_text="Undo: updating the plan with the results")
        # Run shows this undo run's own result, not the earlier migration run's.
        run = {key: len(set(summary.get(key) or [])) for key in RUN_OUTCOMES}
        self.widget.execution = dict(
            self.widget.execution or {}, running=False, run=run, run_kind="undo"
        )
        if summary.get("stopped") == "persistence_failure":
            self._status(
                summary.get("message") or "The migration state could not be saved.",
                "error",
            )
            return
        problems = sum(
            len(summary.get(k) or [])
            for k in ("pending", "blocked", "uncertain", "failed")
        )
        self._status(
            f"Undo finished: {len(summary.get('applied') or [])} reversed"
            + (f", {problems} need attention." if problems else "."),
            "error" if problems else "success",
        )

    def plan(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        if data.get("saved"):
            # Opening a view that needs the plan: the plan held, else the saved
            # revision (no planning, no Purview read), else a plan is built.
            held = session.held_plan()
            if held is None:
                self._status("Loading the saved plan\u2026 Nothing is changed.")
                try:
                    held = session.saved_plan(hold=True)
                except Exception:  # noqa: BLE001 - not readable: plan as usual
                    held = None
            if held is not None:
                self._publish_plan(held)
                stats = self.widget.plan.get("stats") or {}
                self._status(
                    f"Showing the saved plan revision {held.get('revision')}: "
                    f"{stats.get('total', 0):,} change(s). Nothing was planned "
                    "again; Refresh plan reads Fabric again.",
                    "success",
                )
                return
        # Building the plan again adopts what others (people or agents) decided since.
        try:
            saved = session.store.load_collections(
                session.state.migration["migration_id"],
                ["decisions", "approvals", "tasks", "proposals", "comments"],
            )
            if saved:
                session.state.merge_from(saved)
        except Exception:
            pass
        if data.get("saved"):
            # The saved plan is not current (see saved_plan_rejected): built from the
            # Fabric reads and policy decisions its check just made.

            def stage(text: str) -> None:
                self._status(f"Building the plan: {text}\u2026 Nothing is changed.")

            try:
                updated = session.plan_from_saved(progress=stage)
            except MigrationBlockedError as exc:
                self.widget.home = {
                    "partial": True,
                    "plan_state": "review",
                    "problem": str(exc),
                    "asks": self._home_asks(),
                }
                self._status(str(exc), "warning")
                return
            self._publish_plan(updated)
        else:
            self._publish_plan()
        stats = self.widget.plan.get("stats") or {}
        self._status(
            f"Plan revision {self.widget.plan.get('revision')}: {stats.get('total', 0):,} "
            f"change(s), {stats.get('ready', 0):,} ready to approve. Nothing has been changed."
        )

    _CHANGED_SINCE_SHOWN = (
        "Some of the changes were edited since they were shown, so nothing was approved. "
        "Review the updated list and approve again."
    )

    @staticmethod
    def _shown_fingerprints(
        rows: List[Dict[str, Any]], digest: Any
    ) -> Optional[Dict[str, str]]:
        """``{op_id: fingerprint}`` of the rows a summary stood for, or None when the
        browser's summary no longer matches them (FR-11: approve only what was shown).
        """

        if digest != selection_digest(rows):
            return None
        return {r["op_id"]: r["fingerprint"] for r in rows}

    def decide(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        subject = str(data["subject"])
        before = next((r for r in self.rows if r["op_id"] == subject), None)
        ruled = list((before or {}).get("rules") or [])
        plan = session.decide(subject, str(data["aspect"]), data.get("value"))
        self._publish_plan(plan)
        if subject.startswith("undo|"):
            self._publish_undo()
            self._status("Review recorded. Approve the undo plan to reverse anything.")
            return
        after = next((r for r in self.rows if r["op_id"] == subject), None)
        message = "Plan revised. Approvals of edited changes no longer apply."
        kind = "success"
        if after is not None:
            left = [n for n in ruled if n in (after.get("rule_exceptions") or [])]
            if left:
                message += (
                    f" This change now keeps its own value; rule "
                    f"'{', '.join(left)}' no longer covers it."
                )
            if after.get("status") in ("blocked", "needs_decision") and after.get(
                "blockers"
            ):
                message += f" It is {after['status'].replace('_', ' ')}: {after['blockers'][0]}"
                kind = "warning"
        self._status(message, kind)

    def approve(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        fingerprints = data.get("fingerprints")
        source = data.get("source")
        if source is not None:
            if source not in ("rules", "you", "recommendation"):
                raise ValueError("Choose a valid decision source to approve.")
            if (
                not data.get("ready_digest")
                or isinstance(fingerprints, dict)
                or data.get("op_ids")
            ):
                raise ValueError(
                    "Approval by decision source needs its current approval check."
                )
            fingerprints = self._shown_fingerprints(
                [
                    r
                    for r in self.rows
                    if is_ready(r)
                    and r.get("approval") != "approved"
                    and _approval_source(r) == source
                ],
                data["ready_digest"],
            )
            if fingerprints is None:
                self._publish_plan()
                self._status(self._CHANGED_SINCE_SHOWN, "error")
                return
        added = 0
        if data.get("with_dependencies") and isinstance(fingerprints, dict):
            fingerprints, added = self._with_ready_dependencies(fingerprints)
            data = dict(data, op_ids=list(fingerprints))
        if not isinstance(fingerprints, dict) and "ready_digest" in data:
            fingerprints = self._shown_fingerprints(
                [r for r in self.rows if is_ready(r)], data.get("ready_digest")
            )
            if fingerprints is None:
                self._publish_plan()
                self._status(self._CHANGED_SINCE_SHOWN, "error")
                return
        approval = session.approve(
            data.get("op_ids"),
            fingerprints=(
                {str(k): str(v) for k, v in fingerprints.items()}
                if isinstance(fingerprints, dict)
                else None
            ),
            plan=session.held_plan(),
        )
        self._publish_approvals()
        changed = approval.get("not_approved") or []
        if changed:
            self._status(
                f"Approved {len(approval['operations'])} change(s) as {approval['actor']}; "
                f"{len(changed)} changed since you reviewed them and were not approved. Review them and approve again.",
                "error",
            )
            return
        self._status(
            f"Approved {len(approval['operations'])} change(s) as {approval['actor']}"
            + (f", including {added} ready change(s) they depend on" if added else "")
            + ". Nothing has been changed yet.",
            "success",
        )

    def _with_ready_dependencies(
        self, fingerprints: Dict[str, Any]
    ) -> Tuple[Dict[str, str], int]:
        """A selection plus the ready operations it depends on (transitively), so a
        small approved run is complete (AC-46). Operations shown to the person keep
        the fingerprint they saw; added ones are as they are now."""

        by_id = {r["op_id"]: r for r in self.rows}
        chosen = {str(k): str(v) for k, v in fingerprints.items()}
        todo = list(chosen)
        added = 0
        while todo:
            row = by_id.get(todo.pop())
            for dep in (row or {}).get("depends_on") or []:
                dep_row = by_id.get(dep)
                if dep in chosen or dep_row is None or not is_ready(dep_row):
                    continue
                chosen[dep] = dep_row["fingerprint"]
                added += 1
                todo.append(dep)
        return chosen, added

    def execute(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        if data.get("action") == "execute":
            self.execution_wave = None
        if data.get("action") != "execute_continue":
            # A new run: its own outcomes are shown apart from earlier runs'.
            self._run_totals = {}
        # A wave runs from Run > Organize, where its buttons are.
        self.widget.tab = "execute"
        summary = session.execute(
            max_ops=EXECUTION_BATCH,
            wave=self.execution_wave,
            progress=lambda text: self._status(f"Run: {text}\u2026"),
        )
        counts = {k: len(v) if isinstance(v, list) else v for k, v in summary.items()}
        running = bool(summary.get("remaining")) and summary.get("stopped") is None
        # This run's outcome per operation (its latest, when a batch retried it), so
        # an operation is counted once.
        outcome_of = getattr(self, "_run_totals", None)
        if outcome_of is None:
            outcome_of = self._run_totals = {}
        for key in RUN_OUTCOMES:
            for op_id in summary.get(key) or []:
                outcome_of[op_id] = key
        totals = {key: 0 for key in RUN_OUTCOMES}
        for key in outcome_of.values():
            totals[key] += 1
        # The plan (and its counts) is published first, so the summary never shows the
        # run finished with the counts of before it.
        # The run's own plan is reused when nothing changed, and patched for applied
        # work that is provably local; anything else is planned in full.

        def stage(text: str) -> None:
            self._status(f"Run: updating the plan with the results: {text}\u2026")

        self._publish_plan(
            (
                session.plan_after_run(progress=stage)
                if hasattr(session, "plan_after_run")
                else None
            ),
            stage_text="Run: updating the plan with the results",
        )
        self.widget.execution = dict(
            counts, running=running, run=dict(totals), run_kind="migration"
        )
        if not running:
            self._answer_runs()
        if summary.get("stopped") == "persistence_failure":
            self._status(
                summary.get("message") or "The migration state could not be saved.",
                "error",
            )
        elif running:
            self._status("Executing approved changes...")
        elif summary.get("stopped") == "state_lock":
            self._status(
                "The migration state could not be locked for this run, so nothing was "
                "changed in Fabric. The changes stay approved and pending: run "
                "again. If it repeats, check that you can write to the "
                "migration state's lakehouse.",
                "error",
            )
        elif summary.get("stopped") == "auth":
            self._status(
                "Fabric refused the notebook's sign-in (the session's token expired or "
                "was revoked), so the run stopped and nothing more was changed. The "
                "changes stay approved and pending: restart the session, sign in "
                "again, and run again.",
                "error",
            )
        elif summary.get("stopped") == "throttled":
            self._status(
                f"Fabric is throttling; resume after {summary.get('retry_after') or 0:.0f} s. "
                "Completed work is kept.",
                "error",
            )
        else:
            problems = sum(
                counts.get(k, 0) for k in ("pending", "blocked", "uncertain", "failed")
            )
            self._status(
                (
                    "Execution finished."
                    if not problems
                    else f"Execution finished with {problems} change(s) needing attention."
                ),
                "success" if not problems else "error",
            )

    def pause(self, data: Dict[str, Any]) -> None:
        self._require_session().pause()
        self.widget.execution = dict(
            self.widget.execution or {}, running=False, stopped="paused"
        )
        self._status("Paused. Nothing further is scheduled; run again to continue.")

    # -- tasks, waves, priorities and readiness (Phase 5) --------------------------------
    def organize(self, data: Dict[str, Any]) -> None:
        """Assign, place in a wave or prioritize the selected operations."""

        session = self._require_session()
        op_ids = [str(x) for x in data.get("op_ids") or []]
        matching = data.get("all_matching")
        if isinstance(data.get("selection"), dict):
            # Plan > Explore: the selected changes, or every change the list matches.
            found = self._selection_rows(data)
            if found is None:
                return
            op_ids = [r["op_id"] for r in found]
        elif isinstance(matching, dict):
            # "Select all N matching": resolved here, where every operation is known.
            rows = task_filter(self.rows, matching)
            if len(rows) != int(matching.get("count") or -1):
                self._publish_plan()
                self._status(
                    "The changes matching the filter were edited since they were shown, so "
                    "nothing was recorded. Check the list and try again.",
                    "error",
                )
                return
            op_ids = [r["op_id"] for r in rows]
        if not op_ids:
            self._status("Select the changes to organize first.", "error")
            return
        field = data.get("field")
        if field == "assign":
            text = (data.get("actor") or "").strip()
            person = self._resolve_assignee(text)
            plan = session.assign(
                op_ids,
                actor=None if person else (text or None),
                scope=(data.get("scope") or "").strip() or None,
                principal=person,
            )
            done, note = "Assignment recorded", ""
            if person and person.get("type") == "Group":
                note = (
                    " Group membership is not checked, so the work does not appear "
                    "under 'Assigned to me' for its members."
                )
            elif person and not person.get("can_update_state"):
                note = (
                    f" {principal_label(person)} has the {person.get('role') or 'no'} role "
                    "on the migration workspace: they can read the migration state but not "
                    "save approvals or run the work."
                )
            elif text and person is None:
                note = (
                    f" '{text}' is not in the people list; it is matched by name until "
                    "that person connects and is then bound to their identity."
                )
        elif field == "wave":
            plan = session.set_wave(op_ids, (data.get("wave") or "").strip() or None)
            done, note = "Wave recorded", ""
        elif field == "priority":
            plan = session.set_priority(
                op_ids,
                data.get("level") or None,
                rationale=(data.get("rationale") or "").strip() or None,
                evidence=(data.get("evidence") or "").strip() or None,
                evidence_source=(data.get("evidence_source") or "").strip() or None,
            )
            done, note = "Priority recorded", ""
        else:
            return
        self._publish_plan(plan)
        self._status(
            f"{done} for {len(op_ids)} change(s). It grants no access or approval; "
            "affected approvals must be renewed." + note,
            "success",
        )

    def approve_wave(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        wave = data.get("wave") or None
        fingerprints = data.get("fingerprints")
        if not isinstance(fingerprints, dict) and "ready_digest" in data:
            fingerprints = self._shown_fingerprints(
                [r for r in self.rows if is_ready(r) and r.get("wave") == wave],
                data.get("ready_digest"),
            )
            if fingerprints is None:
                self._publish_plan()
                self._status(self._CHANGED_SINCE_SHOWN, "error")
                return
        approval = session.approve(
            fingerprints=(
                {str(k): str(v) for k, v in fingerprints.items()}
                if isinstance(fingerprints, dict)
                else None
            ),
            wave=wave,
            # The plan shown (a full plan of a large estate takes minutes in Fabric).
            plan=session.held_plan(),
        )
        self._publish_approvals()
        changed = approval.get("not_approved") or []
        self._status(
            f"Approved {len(approval['operations'])} change(s) of '{wave}' as {approval['actor']}"
            + (
                f"; {len(changed)} changed since you reviewed them and were not approved."
                if changed
                else ". Nothing has been changed yet."
            ),
            "error" if changed else "success",
        )

    def execute_wave(self, data: Dict[str, Any]) -> None:
        self.execution_wave = data.get("wave") or None
        self.execute(data)

    def readiness(self, data: Dict[str, Any]) -> None:
        self._publish_readiness()
        self._refresh_closeout(self._require_session().held_plan())
        self._status(
            "Checklist refreshed. It reports known outcomes only and changed nothing in Purview."
        )

    def continuity(self, data: Dict[str, Any]) -> None:
        session = self._require_session()
        status = data.get("status")
        if status not in CONTINUITY_STATUSES:
            self._status("Choose a status for the check.", "error")
            return
        session.record_continuity(
            str(data.get("check")),
            status,
            evidence=(data.get("evidence") or "").strip() or None,
            source=(data.get("source") or "").strip() or None,
        )
        self._publish_readiness()
        self._status("Evidence recorded with your name and the time.", "success")

    # -- FR-90 closeout and FR-91 assessment ----------------------------------------
    @_timed("publish.closeout")
    def _refresh_closeout(self, plan: Optional[Dict[str, Any]] = None) -> None:
        """Recheck a generated closeout's gate, so it shows STALE as soon as the plan,
        inventory or decisions change (AC-90.4). Never fails what called it."""

        try:
            if not (getattr(self.widget, "closeout", None) or {}).get(
                "generated_at"
            ) and not self._require_session()._latest_event("closeout_generated"):
                return
            # The plan just built is the latest one: no store read for it.
            self._publish_closeout(plan=plan)
        except Exception:
            pass

    def _publish_closeout(
        self,
        view: Optional[Dict[str, Any]] = None,
        plan: Optional[Dict[str, Any]] = None,
    ) -> None:
        """A small closeout trait: counts, gate and the first unread scopes only."""

        session = self._require_session()
        gate = session.closeout_gate(plan)
        previous = getattr(self.widget, "closeout", None) or {}
        unread = (
            view.get("unread_scopes") if view is not None else previous.get("unread")
        ) or []
        self.widget.closeout = dict(
            gate,
            unread=[u.get("message") for u in unread[:CLOSEOUT_UNREAD_SHOWN]],
            unread_total=len(unread),
            fabric_check_failures=(
                view.get("fabric_check_failures")
                if view is not None
                else previous.get("fabric_check_failures")
            ),
            # Verify > Coverage: every field's outcome per Purview source type.
            by_source=(
                closeout_by_source(view.get("rows") or [])
                if view is not None
                else previous.get("by_source")
            ),
            # Verify > Report: closeouts generated before, with what each showed.
            reports=closeout_reports(session),
        )

    def closeout(self, data: Dict[str, Any]) -> None:
        view = self._require_session().closeout()
        self._publish_closeout(view)
        self._status(
            f"Closeout generated: {view['total']:,} field(s) accounted for. Fabric was "
            "read again; nothing was changed in Fabric or Purview.",
            "success",
        )

    def closeout_accept(self, data: Dict[str, Any]) -> None:
        self._require_session().accept_kept(
            str(data.get("fingerprint") or ""),
            note=(data.get("note") or "").strip() or None,
        )
        self._publish_closeout()
        self._status(
            "Your acceptance of the fields kept in Purview is recorded with your name "
            "and the time. It is not a verdict that Purview can be retired.",
            "success",
        )

    def closeout_refresh(self, data: Dict[str, Any]) -> None:
        """Recheck the closeout's gate only (opening Readiness): light, so an export
        clicked right after does not wait for a whole readiness refresh."""

        self._refresh_closeout(self._require_session().held_plan())

    def closeout_export(self, data: Dict[str, Any]) -> None:
        from sempy_labs.migration._purview_to_fabric import _closeout as closeout

        session = self._require_session()
        fmt = data.get("format") or "summary"
        if fmt == "html":
            text, ext = session.closeout_html(), "html"
        else:
            text, ext = session.closeout_csv(full=fmt == "full"), "csv"
        # Named by its content, so two exports of the same closeout are one file. The
        # gate is not rechecked here (plan changes and Readiness recheck it), so an
        # export takes no more than writing the file.
        self._send_csv(text, closeout.evidence_name(text, ext), kind=fmt)
        self._status(
            "Closeout exported. It holds keys, outcomes and hashes, never values."
        )

    def assessment(self, data: Dict[str, Any]) -> None:
        from sempy_labs.migration._purview_to_fabric import _assessment as assessment

        session = self._require_session()
        report = session.assessment()
        fmt = data.get("format") or "html"
        render = {
            "html": assessment.to_html,
            "json": assessment.to_json,
            "csv": assessment.to_csv,
        }[fmt if fmt in ("html", "json", "csv") else "html"]
        self.widget.assessment = {
            "snapshot_id": report["snapshot_id"],
            "generated_at": report["generated_at"],
            "reads_complete": report["reads_complete"],
            "lower_bounds": sum(
                1 for r in report["reconciliation"] if r["lower_bound"]
            ),
            "coverage": report["coverage"]["totals"],
            "effort": {
                k: v for k, v in report["effort"].items() if k != "operations_by_kind"
            },
        }
        text = render(report)
        name = f"purview-assessment-{str(report['snapshot_id'])[:8]}.{fmt if fmt in ('json', 'csv') else 'html'}"
        self._send_csv(text, name)
        self._status(
            "Assessment downloaded. It is read-only: nothing was written to Fabric or "
            "Purview. It covers what this account can read only.",
            "success",
        )

    def cancel(self, data: Dict[str, Any]) -> None:
        result = self._require_session().cancel()
        self.widget.execution = dict(
            self.widget.execution or {}, running=False, stopped="cancelled"
        )
        self._publish_plan()
        self._status(result["message"])


_WIDGET_CLASS = None


class _StaleCommFilter:
    """Drops the kernel's "No such comm" warning. A view of this tool restored from a
    saved notebook (after the kernel restarted) still sends to the widget it showed,
    which this kernel never had; the warning then appears above the new widget (seen in
    Fabric). It is harmless and says nothing the person can act on."""

    def filter(self, record: Any) -> bool:
        return not str(getattr(record, "msg", "")).startswith("No such comm")


def _quiet_stale_comms() -> None:
    import logging

    for name in ("Comm", "IPKernelApp"):
        logger = logging.getLogger(name)
        if not any(isinstance(f, _StaleCommFilter) for f in logger.filters):
            logger.addFilter(_StaleCommFilter())


def _widget_class():
    """The anywidget class, created on first use (anywidget is imported lazily)."""

    global _WIDGET_CLASS
    if _WIDGET_CLASS is None:
        import anywidget
        import traitlets

        class _PurviewToFabricWidget(anywidget.AnyWidget):
            _esm = _WIDGET_JS
            _css = _WIDGET_CSS

            dark_mode = traitlets.Bool(False).tag(sync=True)
            auto_connect = traitlets.Bool(False).tag(sync=True)
            tab = traitlets.Unicode("connect").tag(sync=True)
            form = traitlets.Dict(default_value={}).tag(sync=True)
            workspaces = traitlets.List(default_value=[]).tag(sync=True)
            lakehouses = traitlets.Dict(default_value={}).tag(sync=True)
            picker_loading = traitlets.Bool(False).tag(sync=True)
            connection = traitlets.Dict(default_value={}).tag(sync=True)
            preflight = traitlets.Dict(default_value={}).tag(sync=True)
            snapshot = traitlets.Dict(default_value={}).tag(sync=True)
            extractions = traitlets.List(default_value=[]).tag(sync=True)
            coverage = traitlets.Dict(default_value={}).tag(sync=True)
            snapshots = traitlets.List(default_value=[]).tag(sync=True)
            events = traitlets.List(default_value=[]).tag(sync=True)
            operations = traitlets.Dict(default_value={}).tag(sync=True)
            report_md = traitlets.Unicode("").tag(sync=True)
            diagnostics = traitlets.Unicode("").tag(sync=True)
            progress = traitlets.Dict(default_value={}).tag(sync=True)
            busy = traitlets.Bool(False).tag(sync=True)
            status = traitlets.Dict(default_value={}).tag(sync=True)
            plan = traitlets.Dict(default_value={}).tag(sync=True)
            execution = traitlets.Dict(default_value={}).tag(sync=True)
            history = traitlets.Dict(default_value={}).tag(sync=True)
            undo = traitlets.Dict(default_value={}).tag(sync=True)
            reassessment = traitlets.Dict(default_value={}).tag(sync=True)
            landing = traitlets.Dict(default_value={}).tag(sync=True)
            tasks = traitlets.Dict(default_value={}).tag(sync=True)
            readiness = traitlets.Dict(default_value={}).tag(sync=True)
            readiness_md = traitlets.Unicode("").tag(sync=True)
            closeout = traitlets.Dict(default_value={}).tag(sync=True)
            assessment = traitlets.Dict(default_value={}).tag(sync=True)
            device_code = traitlets.Dict(default_value={}).tag(sync=True)
            suggestions = traitlets.Dict(default_value={}).tag(sync=True)
            decide = traitlets.Dict(default_value={}).tag(sync=True)
            detail = traitlets.Dict(default_value={}).tag(sync=True)
            connections = traitlets.List(default_value=[]).tag(sync=True)
            # The create-connection form: never a secret (those use a one-shot message).
            conn_create = traitlets.Dict(default_value={}).tag(sync=True)
            home = traitlets.Dict(default_value={}).tag(sync=True)
            explore = traitlets.Dict(default_value={}).tag(sync=True)
            export = traitlets.Dict(default_value={}).tag(sync=True)
            pending_action = traitlets.Dict(default_value={}).tag(sync=True)
            run = traitlets.Int(0).tag(sync=True)
            # The browser action the notebook finished last: {seq, action, ok}.
            done = traitlets.Dict(default_value={}).tag(sync=True)
            dest_view = traitlets.Dict(default_value={}).tag(sync=True)
            dest_pick = traitlets.Dict(default_value={}).tag(sync=True)
            wl_card = traitlets.Dict(default_value={}).tag(sync=True)
            policy = traitlets.Dict(default_value={}).tag(sync=True)
            objects = traitlets.Dict(default_value={}).tag(sync=True)
            # Support diagnostics: the per-phase timings of the latest actions.
            timings = traitlets.Dict(default_value={}).tag(sync=True)

            def send_state(self, key=None):
                from sempy_labs.migration._purview_to_fabric._timings import phase

                with phase("publish.serialize"):
                    return super().send_state(key)

        _WIDGET_CLASS = type(
            "_PurviewToFabricWidget",
            (_PurviewToFabricWidget,),
            {
                f"view_{name}": traitlets.Dict(default_value={}).tag(sync=True)
                for name in VIEWS
            },
        )
    return _WIDGET_CLASS


def queued_actions(data: Dict[str, Any], seen: Dict[str, int]) -> List[Dict[str, Any]]:
    """The requests in a browser message not run yet, in order. A message carries the
    requests the browser has not seen finish (``_requests``), because the browser merges
    unsent changes while the notebook works and a later request would otherwise replace
    an earlier one. ``seen["last"]`` is the last request number started."""

    items = list(data.get("_requests") or []) + [
        {k: v for k, v in data.items() if k != "_requests"}
    ]
    result = []
    for position, item in enumerate(items):
        if not isinstance(item, dict) or not item.get("action"):
            continue
        seq = item.get("seq")
        if seq is None:
            if position == len(items) - 1:
                result.append(item)  # requests without a number (review polls)
            continue
        if int(seq) <= seen.get("last", 0):
            continue
        seen["last"] = int(seq)
        result.append(item)
    return result


def create_widget(
    controller_factory: Callable[[Any], MigrationController], **traits: Any
) -> Any:
    """Create the widget and wire its controller. Used by the public function and the preview."""

    widget = _widget_class()(**traits)
    controller = controller_factory(widget)
    seen: Dict[str, int] = {"last": 0}

    def on_run(_change):
        for item in queued_actions(dict(widget.pending_action or {}), seen):
            _run_widget_task(controller.handle, (item,))

    widget.observe(on_run, names=["run"])
    on_message = getattr(controller, "on_custom_message", None)
    if callable(on_message) and hasattr(widget, "on_msg"):
        # Secrets for a new connection arrive here, never as synced state.
        widget.on_msg(on_message)
    widget._controller = controller
    return widget


def _production_session_factory(
    purview_credential: Any, source_options: Optional[Dict[str, Any]]
) -> Callable[[Dict[str, Any]], Any]:
    def factory(form: Dict[str, Any]):
        from sempy_labs.migration._purview_to_fabric._auth import (
            default_token_provider,
            key_vault_token_provider,
        )
        from sempy_labs.migration._purview_to_fabric._engine import MigrationSession
        from sempy_labs.migration._purview_to_fabric._fabric import (
            SemanticLinkFabricAdapter,
        )
        from sempy_labs.migration._purview_to_fabric._state import LakehouseStateStore

        if form.get("auth_mode") == "key_vault":
            missing = [
                k
                for k in (
                    "key_vault_uri",
                    "key_vault_tenant_id",
                    "key_vault_client_id",
                    "key_vault_client_secret",
                )
                if not form.get(k)
            ]
            if missing:
                raise ValueError(
                    f"Key Vault settings are missing: {', '.join(missing)}."
                )
            token = key_vault_token_provider(
                form["key_vault_uri"],
                form["key_vault_tenant_id"],
                form["key_vault_client_id"],
                form["key_vault_client_secret"],
            )
        else:
            token = default_token_provider(purview_credential)
        workspace = form.get("workspace_id") or None
        store = LakehouseStateStore(
            lakehouse=form.get("lakehouse_id") or form.get("lakehouse_name"),
            workspace=workspace,
        )
        return MigrationSession(
            purview_account=form["purview_account"],
            store=store,
            fabric=SemanticLinkFabricAdapter(),
            purview_token_provider=token,
            workspace=workspace,
            migration_id=form.get("migration_id") or None,
            source_options=source_options,
        )

    return factory


def _with_service_principal(handler: Callable, service_principal: Any) -> Callable:
    """Run ``handler`` with Semantic Link Labs' service-principal context set."""

    def run(data):
        reset = _service_principal_context.set(service_principal)
        try:
            return handler(data)
        finally:
            _service_principal_context.reset(reset)

    return run


@log
def purview_to_fabric(
    purview_account: Optional[str] = None,
    workspace: Optional[str | UUID] = None,
    lakehouse: Optional[str | UUID] = None,
    migration_id: Optional[str] = None,
    purview_credential: Optional[Any] = None,
    dark_mode: bool = False,
    purview_auth: Optional[str] = None,
):
    """
    Displays the interactive Purview to Fabric migration tool.

    The tool inventories a Microsoft Purview account (Data Map and Unified
    Catalog), reports what can move to Fabric OneLake Catalog and what is
    preserved, guided or a gap, and plans the supported changes: Fabric domains,
    workspace-to-domain placement, item descriptions, native asset tags and
    existing sensitivity labels. Each change is reviewable and runs only after
    you approve it; Purview itself is only ever read. Every step is recorded in a
    versioned migration state stored in a lakehouse so the migration can be
    resumed, handed to a colleague, reassessed against later source and
    destination changes, and audited. Changes the tool made can be reversed
    through an approved undo plan when doing so is verifiably safe.

    Work can be assigned to people or workspace scopes, grouped into
    separately approved waves and prioritized with the customer's rationale
    and usage evidence. Assignees are picked from the people with a role on the
    migration workspace and recorded by their Microsoft Entra tenant and object
    ID, so a rename or a B2B guest address does not lose their work; a typed
    name is bound to the person's identity when they connect. A colleague without
    Purview access can open the saved
    migration, see their work and complete it; each person approves their own
    work in their own session, because a recorded approval or assignment never
    authorizes a change by itself. A retirement-readiness checklist lists
    known outcomes and the continuity checks the customer still owns; it never
    declares Purview safe to retire.

    Access to the migration is controlled by the lakehouse that stores its
    state: anyone who can read that lakehouse can read the whole migration
    state. Filtering the task view by person, scope or wave is a convenience
    and not access control.

    Purview authentication, in order of precedence: ``purview_credential``; an
    active :func:`sempy_labs.service_principal_authentication` context; a
    service principal whose details are read from Azure Key Vault (chosen in
    the tool); otherwise the notebook identity. Fabric notebooks currently do not
    issue Purview tokens for the notebook identity, so inside Fabric use a service
    principal (Key Vault or :func:`sempy_labs.service_principal_authentication`) or
    `purview_credential`; the tool explains this when it cannot connect.

    Parameters
    ----------
    purview_account : str, default=None
        The Purview account name (the ``<account>`` in
        ``https://<account>.purview.azure.com``). Defaults to None which asks for
        it in the tool.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace that holds the migration-state lakehouse.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    lakehouse : str | uuid.UUID, default=None
        The lakehouse that stores the migration state. Defaults to None which
        uses the lakehouse attached to the notebook, if any, or asks for it.
    migration_id : str, default=None
        Reopen a specific migration. Defaults to None which reopens the latest
        migration of the Purview account, or starts a new one.
    purview_credential : azure.core.credentials.TokenCredential, default=None
        A credential used to obtain Purview tokens (for example an
        ``azure.identity`` credential).
    dark_mode : bool, default=False
        If True, renders the tool with the dark theme.
    purview_auth : str, default=None
        ``"device_code"`` signs in to Purview interactively right away: the tool
        shows a sign-in URL and code, and you sign in with the account you use in
        Fabric. Defaults to None, which uses the way you last signed in to Purview
        for this migration (remembered per person in the migration state: the
        mode and Key Vault secret names, never secret values or tokens; a
        remembered device code sign-in is preselected but starts only when you
        ask). Inside Fabric the notebook identity, which cannot get Purview
        tokens, is not tried on opening; the tool asks how to sign in instead.
        Some organizations block device code sign-in with Conditional Access; use
        a service principal from Azure Key Vault then. The token is kept in memory
        only.
    """

    if purview_auth not in (None, "device_code"):
        raise ValueError("purview_auth must be None or 'device_code'.")

    from IPython.display import display
    from sempy_labs._helper_functions import (
        resolve_lakehouse_name_and_id,
        resolve_workspace_name_and_id,
    )
    from sempy_labs._ui_components import list_picker_lakehouses, list_picker_workspaces

    workspace_name, workspace_id = resolve_workspace_name_and_id(workspace)
    workspace_id = str(workspace_id)
    lakehouse_name, lakehouse_id = "", ""
    try:
        lakehouse_name, lakehouse_id = resolve_lakehouse_name_and_id(
            lakehouse=lakehouse, workspace=workspace_id
        )
        lakehouse_id = str(lakehouse_id)
    except Exception:
        if lakehouse is not None:
            raise

    form = {
        "purview_account": purview_account or "",
        "workspace_id": workspace_id,
        "workspace_name": workspace_name,
        "lakehouse_id": lakehouse_id,
        "lakehouse_name": lakehouse_name,
        "migration_id": migration_id or "",
        "auth_mode": purview_auth or "default",
    }
    # Seeded before display(): a trait assigned right after display() can race the
    # comm handshake and never reach the browser.
    workspaces = list_picker_workspaces(workspace_id, workspace_name)
    lakehouses = {workspace_id: list_picker_lakehouses(workspace_id)}
    # Widget actions run after this cell's `with service_principal_authentication(...)`
    # block has exited, so an active service principal is captured now and
    # re-applied around every action.
    service_principal = _service_principal_context.get()

    def controller_factory(w):
        controller = MigrationController(
            w,
            _production_session_factory(purview_credential, None),
            lambda: list_picker_workspaces(workspace_id, workspace_name),
            list_picker_lakehouses,
        )
        if service_principal is not None:
            controller.handle = _with_service_principal(
                controller.handle, service_principal
            )
        return controller

    widget = create_widget(
        controller_factory,
        dark_mode=bool(dark_mode),
        form=form,
        workspaces=workspaces,
        lakehouses=lakehouses,
        # With both supplied the tool connects as soon as it renders (2-line use).
        auto_connect=bool(purview_account and lakehouse_id),
    )
    _quiet_stale_comms()
    display(widget)
