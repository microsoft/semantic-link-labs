"""Render the Purview to Fabric migration tool offline, against fake services.

Usage (from the repository root)::

    python -m tests.purview_to_fabric.preview --out preview.html
    python -m tests.purview_to_fabric.preview --start inventory --scenario denied --dark

The real widget, controller and engine run in-process against the fakes in
``tests/purview_to_fabric/fakes.py``. Every action's resulting widget state is
recorded and embedded in a self-contained HTML page together with the widget's
ESM and CSS, with a small stand-in for the anywidget model. Opening the page in
a browser shows the actual UI; clicking Connect, Recheck or Run inventory
replays the recorded results.
"""

import argparse
import json
import os
from typing import Any, Dict

from sempy_labs.migration._purview_to_fabric import _widget
from sempy_labs.migration._purview_to_fabric._engine import MigrationSession
from sempy_labs.migration._purview_to_fabric._http import PurviewClient, RateLimiter
from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore
from tests.purview_to_fabric import fakes

LAKEHOUSES = [
    {"id": "44444444-4444-4444-4444-444444444444", "name": "MigrationState"},
    {"id": "55555555-5555-5555-5555-555555555555", "name": "Bronze"},
]

SCENARIOS = {
    "full": {"routes": {"fabric_assets": True, "landing_assets": True}, "admin": True},
    "denied": {"routes": {"deny_collections": True}, "admin": False},
    "unstable": {"routes": {"unstable_paging": True}, "admin": True},
    "empty": {"routes": {"empty": True}, "admin": True},
}


def _state_of(widget) -> Dict[str, Any]:
    names = [n for n in widget.trait_names(sync=True) if not n.startswith("_")]
    return json.loads(json.dumps({n: getattr(widget, n) for n in names}, default=str))


def _prepare_landings(controller, widget):
    """Choose connections and record part of the guided setup, as a reviewer would.

    Returns a callable that completes the remaining setup before approval.
    """

    sql = "mirror|azuresqldatabase|contoso.database.windows.net|sales"
    delta = "shortcut|data_map:asset:g-delta"

    def decide(subject, aspect, value):
        controller.handle(
            {"action": "decide", "subject": subject, "aspect": aspect, "value": value}
        )

    decide(sql, "connection", fakes.CONN_SQL)
    for key in ("identity", "grants", "network"):
        decide(sql, f"prereq:{key}", True)
    decide(delta, "connection", fakes.CONN_ADLS)
    decide(delta, "lakehouse", fakes.LAKEHOUSE_LANDING)
    return lambda: decide(sql, "prereq:target_protection", True)


def _organize(controller, widget):
    """Organize the plan the way a planner would: waves, an assignment, a priority."""

    rows = controller.rows
    definitions = [o["op_id"] for o in rows if o["phase"] == "definitions"]
    associations = [o["op_id"] for o in rows if o["phase"] == "associations"]
    controller.handle(
        {
            "action": "organize",
            "op_ids": definitions,
            "field": "wave",
            "wave": "Wave 1",
        }
    )
    controller.handle(
        {
            "action": "organize",
            "op_ids": associations,
            "field": "wave",
            "wave": "Wave 2",
        }
    )
    sales = [
        o["op_id"]
        for o in rows
        if o["phase"] == "associations" and o["scope"] == fakes.WS_SALES
    ]
    controller.handle(
        {
            "action": "organize",
            "op_ids": sales,
            "field": "assign",
            "actor": "ren@contoso.com",
            "scope": fakes.WS_SALES,
        }
    )
    controller.handle(
        {
            "action": "organize",
            "op_ids": sales[:2],
            "field": "priority",
            "level": "critical",
            "rationale": "Month-end finance close",
            "evidence": "1,200 queries a week",
            "evidence_source": "Finance usage report",
        }
    )


def build_preview(
    scenario: str = "full", start: str = "connect", dark: bool = False
) -> str:
    """Return a self-contained HTML page showing the tool against fakes."""

    options = SCENARIOS[scenario]
    store = MemoryStateStore()
    # One stateful tenant, so what execution writes shows up in later reads.
    fabric = fakes.FakeFabric(admin=options["admin"])
    # One table fails to replicate, to show readiness separate from creation (AC-24.3).
    fabric.mirror_table_failures.add("dbo.Customers")

    def session_factory(form, token=None):
        token = token or fakes.FakeTokenProvider()
        http = fakes.FakeSession(fakes.purview_routes(**options["routes"]))
        client = PurviewClient(
            http,
            token,
            rate_limiter=RateLimiter(limits={}),
            max_retries=0,
            sleep=lambda _: None,
        )
        return MigrationSession(
            form["purview_account"],
            store,
            fabric,
            token,
            purview_client=client,
        )

    form = {
        "purview_account": fakes.ACCOUNT,
        "workspace_id": fakes.WORKSPACE_ID,
        "workspace_name": "Governance Migration",
        "lakehouse_id": LAKEHOUSES[0]["id"],
        "lakehouse_name": LAKEHOUSES[0]["name"],
        "auth_mode": "default",
    }
    workspaces = fakes.FakeFabric().list_workspaces()
    widget = _widget.create_widget(
        lambda w: _widget.MigrationController(
            w, session_factory, lambda: workspaces, lambda _ws: list(LAKEHOUSES)
        ),
        dark_mode=dark,
        form=form,
        workspaces=workspaces,
        lakehouses={fakes.WORKSPACE_ID: list(LAKEHOUSES)},
    )
    controller = widget._controller
    initial = _state_of(widget)
    actions: Dict[str, Dict[str, Any]] = {}
    controller.handle({"action": "reload_workspaces"})
    actions["reload_workspaces"] = _state_of(widget)
    controller.handle({"action": "connect", "form": form})
    actions["connect"] = _state_of(widget)
    controller.handle({"action": "preflight"})
    actions["preflight"] = _state_of(widget)
    controller.handle({"action": "inventory"})
    actions["inventory"] = _state_of(widget)
    controller.handle({"action": "plan"})
    actions["plan"] = _state_of(widget)
    actions["plan"]["tab"] = "decide"
    landing = _prepare_landings(controller, widget) if scenario == "full" else None
    if landing:
        actions["data"] = dict(_state_of(widget), tab="execute")
        landing()
    _organize(controller, widget)
    actions["organize"] = dict(_state_of(widget), tab="tasks")
    controller.handle({"action": "approve"})
    actions["approve"] = _state_of(widget)
    controller.handle({"action": "execute"})
    while widget.execution.get("running"):
        controller.handle({"action": "execute_continue"})
    actions["execute"] = actions["execute_continue"] = _state_of(widget)
    controller.handle({"action": "landing_readiness"})
    actions["landing_readiness"] = dict(_state_of(widget), tab="execute")
    controller.handle({"action": "pause"})
    actions["pause"] = _state_of(widget)
    executed = actions["execute"]
    # Phase 3: someone edits a migrated description in Fabric, then the source is reassessed.
    fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["description"] = "Edited in Fabric"
    controller.handle({"action": "reassess"})
    actions["reassess"] = _state_of(widget)
    selection = [o["task_id"] for o in controller._lists["history"] if o["undoable"]]
    controller.handle({"action": "undo_plan", "task_ids": selection})
    for op in controller._lists["undo"]:
        if any("record the review" in b for b in op["blockers"]):
            controller.handle(
                {
                    "action": "decide",
                    "subject": op["op_id"],
                    "aspect": "attest",
                    "value": True,
                }
            )
    actions["undo_plan"] = dict(_state_of(widget), tab="history")
    controller.handle({"action": "undo_approve"})
    actions["undo_approve"] = dict(_state_of(widget), tab="history")
    controller.handle({"action": "undo_execute"})
    actions["undo_execute"] = dict(_state_of(widget), tab="history")
    controller.handle({"action": "readiness"})
    for check, status, evidence in (
        ("labels", "confirmed", "Spot check of 20 migrated items"),
        ("dlp", "unverified", None),
    ):
        controller.handle(
            {
                "action": "continuity",
                "check": check,
                "status": status,
                "evidence": evidence,
                "source": "Contoso security team" if evidence else None,
            }
        )
    actions["readiness"] = actions["continuity"] = dict(
        _state_of(widget), tab="readiness"
    )
    if start == "delegated":
        # Ren opens the saved migration without Purview access (FR-45).
        fabric._actor = "ren@contoso.com"
        ren = _widget.create_widget(
            lambda w: _widget.MigrationController(
                w,
                lambda f: session_factory(
                    f, fakes.FakeTokenProvider(name="ren@contoso.com", fail=True)
                ),
                lambda: workspaces,
                lambda _ws: list(LAKEHOUSES),
            ),
            dark_mode=dark,
            form=form,
            workspaces=workspaces,
            lakehouses={fakes.WORKSPACE_ID: list(LAKEHOUSES)},
        )
        ren._controller.handle({"action": "connect", "form": form})
        ren._controller.handle({"action": "plan"})
        state = dict(_state_of(ren), tab="tasks", dark_mode=dark)
        return _page(state, {"plan": state, "connect": dict(state, tab="connect")})
    if start == "connected":
        initial = actions["preflight"]
    elif start == "inventory":
        initial = actions["inventory"]
    elif start == "plan":
        initial = actions["plan"]
    elif start == "approved":
        initial = dict(actions["approve"], tab="execute")
    elif start == "executed":
        initial = dict(executed, tab="execute")
    elif start == "history":
        initial = dict(executed, tab="history")
    elif start == "reassessed":
        initial = dict(actions["reassess"], tab="history")
    elif start in ("undo", "undone"):
        initial = actions["undo_plan" if start == "undo" else "undo_execute"]
    elif start == "data":
        initial = actions.get("data") or dict(actions["plan"], tab="execute")
    elif start == "landed":
        initial = actions["landing_readiness"]
    elif start == "tasks":
        initial = dict(executed, tab="tasks")
    elif start == "readiness":
        initial = actions["readiness"]
    elif start == "device_code":
        initial = dict(
            actions["connect"],
            tab="connect",
            device_code={
                "state": "waiting",
                "verification_uri": "https://microsoft.com/devicelogin",
                "user_code": "PV2F-TEST",
                "expires_on": "2026-11-29T00:15:00+00:00",
            },
        )
        initial["form"] = dict(initial["form"], auth_mode="device_code")
    initial["dark_mode"] = dark
    return _page(initial, actions)


def _page(initial: Dict[str, Any], actions: Dict[str, Dict[str, Any]]) -> str:
    def embed(value: Any) -> str:
        return json.dumps(value).replace("</", "<\\/")

    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; script-src 'unsafe-inline' blob:; style-src 'unsafe-inline'; img-src data: blob:">
<title>Purview to Fabric migration - offline preview</title>
<style>body {{ margin: 24px; background: #f2f2f2; }}</style>
<style>{_widget._WIDGET_CSS}</style>
</head><body>
<div id="host"></div>
<script type="module">
const ESM = {embed(_widget._WIDGET_JS)};
const INITIAL = {embed(initial)};
const ACTIONS = {embed(actions)};
class PreviewModel {{
    constructor(state) {{ this.state = state; this.handlers = {{}}; this.lastRun = state.run; }}
    get(name) {{ return this.state[name]; }}
    set(name, value) {{ this.state[name] = value; this.emit(name); }}
    on(event, callback) {{ (this.handlers[event] = this.handlers[event] || []).push(callback); }}
    emit(name) {{ (this.handlers["change:" + name] || []).forEach((callback) => callback()); }}
    save_changes() {{
        const action = (this.state.pending_action || {{}}).action;
        if (this.state.run === this.lastRun || !action) return;
        this.lastRun = this.state.run;
        const result = ACTIONS[action];
        if (!result) return;
        this.set("busy", true);
        setTimeout(() => {{
            const keep = {{ dark_mode: this.state.dark_mode, run: this.state.run }};
            Object.entries(result).forEach(([key, value]) => {{ this.state[key] = value; }});
            Object.assign(this.state, keep, {{ busy: false }});
            Object.keys(result).forEach((key) => this.emit(key));
        }}, 500);
    }}
}}
const url = URL.createObjectURL(new Blob([ESM], {{ type: "text/javascript" }}));
const module = await import(url);
module.default.render({{ model: new PreviewModel(INITIAL), el: document.getElementById("host") }});
</script>
</body></html>
"""


def main(argv=None) -> str:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", default="purview_to_fabric_preview.html")
    parser.add_argument("--scenario", choices=sorted(SCENARIOS), default="full")
    parser.add_argument(
        "--start",
        choices=(
            "connect",
            "connected",
            "inventory",
            "plan",
            "approved",
            "executed",
            "history",
            "reassessed",
            "undo",
            "undone",
            "data",
            "landed",
            "tasks",
            "readiness",
            "delegated",
            "device_code",
        ),
        default="connect",
    )
    parser.add_argument("--dark", action="store_true")
    args = parser.parse_args(argv)
    html = build_preview(args.scenario, args.start, args.dark)
    with open(args.out, "w", encoding="utf-8") as handle:
        handle.write(html)
    print(os.path.abspath(args.out))
    return args.out


if __name__ == "__main__":
    main()
