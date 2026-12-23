"""The interactive tool: public entry point, UI source checks and the controller."""

import base64
import gzip
import json
from inspect import signature
from types import SimpleNamespace

from sempy_labs.migration._purview_to_fabric import _widget
from sempy_labs.migration._purview_to_fabric._fabric import SemanticLinkFabricAdapter
from tests.purview_to_fabric import fakes
from tests.purview_to_fabric.preview import build_preview


def test_initial_widget_state_fits_fabric_request_limit():
    widget = _widget._widget_class()()
    try:
        state = widget.get_state()
        assert len(_widget._WIDGET_JS.encode()) > 524288
        assert len(json.dumps(state).encode()) < 524288
        encoded = state["_esm"].split('atob("', 1)[1].split('"', 1)[0]
        assert gzip.decompress(base64.b64decode(encoded)).decode() == _widget._WIDGET_JS
    finally:
        widget.close()


def test_public_entry_point_is_exported_from_migration():
    from sempy_labs.migration import purview_to_fabric

    assert purview_to_fabric is _widget.purview_to_fabric
    parameters = signature(purview_to_fabric).parameters
    assert list(parameters) == [
        "purview_account",
        "workspace",
        "lakehouse",
        "migration_id",
        "purview_credential",
        "dark_mode",
        "purview_auth",
        "mode",
    ]
    assert all(p.default is None for n, p in parameters.items() if n != "dark_mode")
    assert parameters["dark_mode"].default is False


def test_widget_sources_have_no_unresolved_templates():
    assert "__I_" not in _widget._WIDGET_JS
    assert "__SLLS_" not in _widget._WIDGET_JS
    assert "__LIGHT_THEME__" not in _widget._WIDGET_CSS
    assert "__DARK_THEME__" not in _widget._WIDGET_CSS
    assert "export default { render };" in _widget._WIDGET_JS
    assert "function createSearchSelect" in _widget._WIDGET_JS
    assert "function sllsSetupFullscreen" in _widget._WIDGET_JS


def test_widget_inserts_untrusted_values_only_through_escaping():
    js = _widget._WIDGET_JS
    # Values are rendered with esc(); nothing is evaluated or fetched.
    assert "const esc = (v)" in js
    for forbidden in (
        "eval(",
        "new Function",
        "fetch(",
        "XMLHttpRequest",
        "window.open",
    ):
        assert forbidden not in js


def test_every_collapse_uses_the_shared_chevron():
    # No browser disclosure marker and no tiny triangle glyph: every <summary> and tree
    # toggle draws the same 16 px chevron, which turns when open.
    js, css = _widget._WIDGET_JS, _widget._WIDGET_CSS
    for glyph in (
        "\u25b8",
        "\u25be",
        "\u25b6",
        "\u25bc",
        "\\u25B8",
        "\\u25BE",
        "\\u25b8",
        "\\u25be",
    ):
        assert glyph not in js, glyph
    assert ".slls-pv2fab summary { display:block; list-style:none;" in css
    assert ".slls-pv2fab summary::-webkit-details-marker { display:none; }" in css
    assert '.slls-pv2fab summary::marker { content:""; }' in css
    assert "details[open] > summary::before { transform:rotate(90deg); }" in css
    assert "width:16px; height:16px;" in css and "background-color:currentColor;" in css
    assert (
        ".slls-pv2fab-caret { border:0; background:none; cursor:pointer; color:var(--ui-text); width:24px; height:24px;"
        in css
    )
    # Nothing opts back into the native marker.
    assert "list-style:disclosure" not in css and "list-style: disclosure" not in css


def _stand_in():
    return SimpleNamespace(
        form={},
        workspaces=[],
        lakehouses={},
        picker_loading=False,
        connection={},
        preflight={},
        snapshot={},
        extractions=[],
        coverage={},
        snapshots=[],
        events=[],
        operations={},
        report_md="",
        diagnostics="",
        progress={},
        busy=False,
        status={},
        tab="connect",
        plan={},
        execution={},
        history={},
        undo={},
        reassessment={},
        landing={},
        tasks={},
        readiness={},
        readiness_md="",
        closeout={},
        assessment={},
        device_code={},
    )


def test_controller_plans_approves_and_executes_in_batches():
    widget = _stand_in()
    fabric = fakes.FakeFabric()

    def factory(form):
        session, _ = fakes.make_session(fabric=fabric, fabric_assets=True)
        return session

    controller = _widget.MigrationController(widget, factory, lambda: [], lambda ws: [])
    controller.handle(
        {
            "action": "connect",
            "form": {"purview_account": fakes.ACCOUNT, "lakehouse_id": "lh"},
        }
    )
    controller.handle({"action": "inventory"})
    controller.handle({"action": "plan"})
    assert widget.plan["revision"] == 1 and controller.rows
    assert any(m["status"] == "ambiguous" for m in controller._lists["matches"])
    assert fabric.writes == []

    controller.handle(
        {"action": "decide", "subject": "tag|pii", "aspect": "include", "value": False}
    )
    assert widget.plan["revision"] == 2
    shown = {
        op["op_id"]: op["fingerprint"]
        for op in controller.rows
        if op["status"] == "ready" and op["included"]
    }
    stale = dict(shown, **{next(iter(shown)): "seen-before-a-change"})
    controller.handle({"action": "approve", "fingerprints": stale})
    assert "changed since you reviewed" in widget.status["message"]
    controller.handle({"action": "approve", "fingerprints": shown})
    assert any(op["approval"] == "approved" for op in controller.rows)
    assert fabric.writes == []

    controller.handle({"action": "execute"})
    assert widget.tab == "execute"
    batches = 1
    while widget.execution.get("running"):
        controller.handle({"action": "execute_continue"})
        batches += 1
    assert widget.execution["applied"] or batches > 1
    applied = [op for op in controller.rows if op["outcome"] == "applied"]
    assert applied and all(op["approval"] is None for op in applied)
    assert not any(w[0] == "create_tag" and w[1] == "pii" for w in fabric.writes)

    controller.handle({"action": "cancel"})
    assert (
        widget.execution["stopped"] == "cancelled"
        and "not reversed" in widget.status["message"]
    )


def test_tasks_tab_organizes_waves_and_runs_only_the_selected_wave():
    widget = _stand_in()
    fabric = fakes.FakeFabric()

    def factory(form):
        session, _ = fakes.make_session(fabric=fabric, fabric_assets=True)
        return session

    controller = _widget.MigrationController(widget, factory, lambda: [], lambda ws: [])
    controller.handle(
        {
            "action": "connect",
            "form": {"purview_account": fakes.ACCOUNT, "lakehouse_id": "lh"},
        }
    )
    controller.handle({"action": "inventory"})
    controller.handle({"action": "plan"})
    domains = [
        op["op_id"]
        for op in controller.rows
        if op["kind"] == "create_domain" and op["status"] == "ready"
    ]
    assert "not access control" in widget.tasks["notice"]
    controller.handle(
        {"action": "organize", "op_ids": domains, "field": "wave", "wave": "Wave 1"}
    )
    controller.handle(
        {
            "action": "organize",
            "op_ids": domains[:1],
            "field": "assign",
            "actor": "ren@contoso.com",
        }
    )
    controller.handle(
        {
            "action": "organize",
            "op_ids": domains[:1],
            "field": "priority",
            "level": "critical",
            "rationale": "Finance",
        }
    )
    rows = {op["op_id"]: op for op in controller.rows}
    # Typed as an email of someone in the people list: picked by identity.
    assert rows[domains[0]]["assigned_actor"] == "Ren (ren@contoso.com)"
    assert rows[domains[0]]["assigned_principal"]["object_id"] == "oid-ren"
    assert rows[domains[0]]["priority"] == "critical"
    assert rows[domains[0]]["priority_note"] == "Finance"
    assert rows[domains[0]]["scope_name"] == "Tenant"
    wave = {w["wave"]: w for w in widget.tasks["waves"]}["Wave 1"]
    assert wave["priority"] == "critical" and wave["ready"] == len(domains)

    fingerprints = {d: rows[d]["fingerprint"] for d in domains}
    controller.handle(
        {"action": "approve_wave", "wave": "Wave 1", "fingerprints": fingerprints}
    )
    assert {
        op["op_id"] for op in controller.rows if op["approval"] == "approved"
    } == set(domains)
    controller.handle({"action": "execute_wave", "wave": "Wave 1"})
    while widget.execution.get("running"):
        controller.handle({"action": "execute_continue"})
    assert widget.tab == "execute"
    assert {w[0] for w in fabric.writes} == {"create_domain"}

    controller.handle({"action": "readiness"})
    assert widget.readiness["continuity"][0]["status"] == "unknown"
    assert "not approval to retire Purview" in widget.readiness_md
    controller.handle(
        {
            "action": "continuity",
            "check": "labels",
            "status": "confirmed",
            "evidence": "Spot check",
            "source": "Security team",
        }
    )
    checks = {c["key"]: c for c in widget.readiness["continuity"]}
    assert checks["labels"]["status"] == "confirmed"
    assert "Spot check" in widget.readiness_md


def test_history_tab_shows_provenance_and_runs_an_approved_undo():
    widget = _stand_in()
    fabric = fakes.FakeFabric()

    def factory(form):
        session, _ = fakes.make_session(fabric=fabric, fabric_assets=True)
        return session

    controller = _widget.MigrationController(widget, factory, lambda: [], lambda ws: [])
    controller.handle(
        {
            "action": "connect",
            "form": {"purview_account": fakes.ACCOUNT, "lakehouse_id": "lh"},
        }
    )
    controller.handle({"action": "inventory"})
    controller.handle({"action": "plan"})
    workspace_op = next(
        op for op in controller.rows if op["kind"] == "assign_workspace_domain"
    )
    assert "'Sales EMEA'" in workspace_op["title"]  # names, not IDs
    controller.handle({"action": "approve"})
    controller.handle({"action": "execute"})
    while widget.execution.get("running"):
        controller.handle({"action": "execute_continue"})

    rows = {r["task_id"]: r for r in controller._lists["history"]}
    description = f"item_description|{fakes.WS_SALES}/{fakes.ITEM_LH}"
    assert (
        rows[description]["provenance"] == "original" and rows[description]["undoable"]
    )
    controller.handle({"action": "undo_plan", "task_ids": [description]})
    undo_op = controller._lists["undo"][0]
    assert undo_op["status"] == "ready" and undo_op["reverses"] == description
    writes = len(fabric.writes)
    controller.handle({"action": "undo_execute"})
    assert len(fabric.writes) == writes  # nothing approved yet (AC-32.3)
    controller.handle(
        {
            "action": "undo_approve",
            "fingerprints": {undo_op["op_id"]: undo_op["fingerprint"]},
        }
    )
    controller.handle({"action": "undo_execute"})
    assert "1 reversed" in widget.status["message"]
    rows = {r["task_id"]: r for r in controller._lists["history"]}
    assert rows[description]["status"] == "reversed"
    assert rows[description]["reversed_by"] == f"undo|{description}"
    assert rows[f"undo|{description}"]["provenance"] == "undo"
    assert rows[f"undo|{description}"]["link"] == description
    assert any(
        t["outcome"] == "undone" and t["type"] == "undo"
        for t in controller._lists["activity"]
    )

    controller.handle({"action": "reassess"})
    assert widget.reassessment["snapshot_id"] and widget.tab == "history"


def test_data_tab_records_guided_setup_and_reports_landing_readiness():
    widget = _stand_in()
    fabric = fakes.FakeFabric()

    def factory(form):
        session, _ = fakes.make_session(
            fabric=fabric, fabric_assets=True, landing_assets=True
        )
        return session

    controller = _widget.MigrationController(widget, factory, lambda: [], lambda ws: [])
    controller.handle(
        {
            "action": "connect",
            "form": {"purview_account": fakes.ACCOUNT, "lakehouse_id": "lh"},
        }
    )
    controller.handle({"action": "inventory"})
    controller.handle({"action": "plan"})
    shortcut = "shortcut|data_map:asset:g-delta"
    for aspect, value in (
        ("connection", fakes.CONN_ADLS),
        ("lakehouse", fakes.LAKEHOUSE_LANDING),
    ):
        controller.handle(
            {"action": "decide", "subject": shortcut, "aspect": aspect, "value": value}
        )
    op = next(o for o in controller.rows if o["op_id"] == shortcut)
    assert op["status"] == "ready" and op["disclosures"] and op["inputs"]
    mirror = next(o for o in controller.rows if o["kind"] == "create_mirror")
    assert mirror["checklist"] and not mirror["checklist"][0]["done"]
    controller.handle(
        {
            "action": "decide",
            "subject": mirror["op_id"],
            "aspect": f"prereq:{mirror['checklist'][0]['key']}",
            "value": True,
        }
    )
    mirror = next(o for o in controller.rows if o["op_id"] == mirror["op_id"])
    assert mirror["checklist"][0]["done"]
    controller.handle(
        {"action": "approve", "fingerprints": {shortcut: op["fingerprint"]}}
    )
    controller.handle({"action": "execute"})
    controller.handle({"action": "landing_readiness"})
    rows = {r["task_id"]: r for r in widget.landing["rows"]}
    assert rows[shortcut]["state"] == "ready"


def _controller(widget, **options):
    def factory(form):
        session, _ = fakes.make_session(**options)
        return session

    return _widget.MigrationController(
        widget, factory, lambda: [], lambda ws: [{"id": "lh", "name": "State"}]
    )


def test_controller_requires_an_account_and_a_state_lakehouse():
    widget = _stand_in()
    controller = _controller(widget)
    controller.handle({"action": "connect", "form": {"lakehouse_id": "lh"}})
    assert (
        widget.status["kind"] == "error"
        and "Purview account" in widget.status["message"]
    )
    controller.handle(
        {
            "action": "connect",
            "form": {"purview_account": "contoso", "lakehouse_id": ""},
        }
    )
    assert "lakehouse" in widget.status["message"]
    assert widget.busy is False


def test_controller_connects_runs_preflight_and_inventory():
    widget = _stand_in()
    controller = _controller(widget)
    form = {"purview_account": fakes.ACCOUNT, "lakehouse_id": "lh"}
    controller.handle({"action": "connect", "form": form})
    assert widget.connection["migration_id"]
    assert widget.preflight["checks"]
    assert widget.status["kind"] == "success"

    seen = []
    original = controller.session.inventory

    def inventory(activity=None, **kwargs):
        return original(
            activity=lambda d: (seen.append(d["phase"]), activity(d)), **kwargs
        )

    controller.session.inventory = inventory
    controller.handle({"action": "inventory"})
    assert seen and seen[-1] == "Summarizing"
    assert widget.snapshot["status"] == "complete"
    assert widget.coverage["by_disposition"]["Execute"] > 0
    assert widget.tab == "inventory"
    assert widget.progress == {}
    assert "# Purview to Fabric migration report" in widget.report_md
    assert widget.snapshots and widget.events


def test_controller_reports_errors_without_leaking_secrets():
    widget = _stand_in()

    def factory(form):
        raise RuntimeError(
            "Key Vault said: client_secret=abc123 Bearer eyJabcdefgh.eyJabcdefgh.sig"
        )

    controller = _widget.MigrationController(widget, factory, lambda: [], lambda ws: [])
    controller.handle(
        {"action": "connect", "form": {"purview_account": "x", "lakehouse_id": "lh"}}
    )
    assert widget.status["kind"] == "error"
    assert "abc123" not in widget.status["message"]
    assert "eyJabcdefgh" not in widget.status["message"]


def test_controller_loads_lakehouses_per_workspace():
    widget = _stand_in()
    _controller(widget).handle({"action": "load_lakehouses", "workspace_id": "ws-9"})
    assert widget.lakehouses == {"ws-9": [{"id": "lh", "name": "State"}]}


def test_plan_and_destination_edits_before_inventory_keep_the_empty_plan():
    widget = _stand_in()
    controller = _controller(widget)
    controller.handle(
        {
            "action": "connect",
            "form": {"purview_account": "contoso", "lakehouse_id": "lh"},
        }
    )
    controller.handle({"action": "plan", "saved": True})
    assert widget.plan == {}
    assert "Read Purview" in widget.status["message"]

    controller.handle(
        {
            "action": "dest_set",
            "gid": "collection|sales|*",
            "value": {"workspace": {"id": "ws-9", "name": "Sales"}},
        }
    )
    assert widget.plan == {}
    assert widget.status["kind"] == "success"


def test_destination_edits_reuse_display_names_without_reading_graph(monkeypatch):
    widget = _stand_in()
    controller = _controller(widget)
    controller.handle(
        {
            "action": "connect",
            "form": {"purview_account": "contoso", "lakehouse_id": "lh"},
        }
    )
    reads = []

    def resolve(ids):
        reads.append(ids)
        return {"person": {"name": "Ren"}}

    monkeypatch.setattr(controller.session.fabric, "resolve_directory_names", resolve)
    plan = {"operations": [{"principal_labels": {"person": "Unnamed user"}}]}
    controller._with_entra_names(plan)
    updated = controller._with_entra_names(plan, refresh=False)
    assert updated["operations"][0]["principal_labels"] == {"person": "Ren"}
    assert reads == [["person"]]


def test_controller_creates_or_reuses_the_default_state_lakehouse(monkeypatch):
    widget = _stand_in()
    widget.form = {"setup_workspace_id": "ws-9", "workspace_id": "ws-9"}
    controller = _controller(widget)
    calls = []

    def create(self, workspace_id, name):
        calls.append((workspace_id, name))
        return {"id": "new-lh", "displayName": name}

    monkeypatch.setattr(SemanticLinkFabricAdapter, "create_lakehouse", create)
    action = {
        "action": "create_state_lakehouse",
        "form": {"workspace_id": "ws-9"},
    }

    controller.handle(action)
    assert calls == [("ws-9", "PV2FabMigration")]
    assert widget.form["lakehouse_id"] == "new-lh"
    assert widget.progress == {}

    controller.list_lakehouses = lambda workspace_id: widget.lakehouses[workspace_id]
    controller.handle(action)
    assert calls == [("ws-9", "PV2FabMigration")]
    assert widget.form["lakehouse_id"] == "new-lh"


def test_service_principal_context_is_reapplied_around_widget_actions():
    from sempy_labs._authentication import token_provider

    seen = []
    service_principal = object()
    handler = _widget._with_service_principal(
        lambda data: seen.append(token_provider.get()), service_principal
    )
    handler({"action": "connect"})
    assert seen == [service_principal]
    assert token_provider.get() is None


def test_offline_preview_renders_the_real_widget():
    html = build_preview(start="inventory")
    assert "Purview to Fabric migration - offline preview" in html
    assert "createSearchSelect" in html
    assert '"status": "complete"' in html


def test_a_reconnect_never_keeps_the_previous_attempts_connection_or_preflight():
    """Demo finding: a stale notebook-identity failure stayed after a Key Vault connect."""

    widget = _stand_in()
    attempts = iter(["notebook", "broken", "key_vault"])

    def refused(*_args, **_kwargs):
        raise RuntimeError(
            "The notebook identity cannot obtain a Purview token (INTERNAL_ERROR)"
        )

    def factory(form):
        attempt = next(attempts)
        if attempt == "broken":
            raise ValueError("Key Vault settings are missing: key_vault_uri.")
        session, _ = fakes.make_session(
            token=refused if attempt == "notebook" else None
        )
        return session

    controller = _widget.MigrationController(widget, factory, lambda: [], lambda ws: [])
    form = {"purview_account": fakes.ACCOUNT, "lakehouse_id": "lh"}
    controller.handle({"action": "connect", "form": form})
    assert "INTERNAL_ERROR" in str(widget.connection)

    controller.handle({"action": "connect", "form": dict(form, auth_mode="key_vault")})
    assert widget.status["kind"] == "error"
    assert widget.connection == {} and widget.preflight == {}
    assert controller.session is None

    controller.handle({"action": "connect", "form": dict(form, auth_mode="key_vault")})
    assert not widget.connection["blocked"]
    assert widget.connection["source_access"]["available"] is True
    assert "INTERNAL_ERROR" not in str(widget.connection) + str(widget.preflight)


def test_busy_clears_after_nested_and_failing_actions_and_is_resent():
    """Demo finding: Connect stayed disabled after an action finished."""

    widget = _stand_in()
    sent = []
    widget.send_state = lambda keys: sent.append((list(keys), widget.busy))
    controller = _controller(widget)
    seen = []

    def nested(data):
        controller.handle({"action": "reload_workspaces"})
        seen.append(widget.busy)
        raise RuntimeError("boom")

    controller.preflight = nested
    controller.handle({"action": "preflight"})
    assert seen == [True]  # an inner action does not clear the outer one's busy state
    assert widget.busy is False and widget.status["kind"] == "error"
    assert sent == [(["busy", "status"], False)]


def test_connect_again_after_a_default_mode_failure_answers_at_once(monkeypatch):
    """Outside Fabric, retrying uses the cached failure without starting sign-in."""

    import sys
    import threading
    import time
    import types

    from sempy_labs.migration._purview_to_fabric import _auth

    monkeypatch.setattr(_auth, "_in_fabric_notebook", lambda: False)
    monkeypatch.setattr(_auth, "_NOTEBOOK_FAILURE", {})
    release, calls = threading.Event(), []

    def get_token(audience):
        calls.append(audience)
        release.wait(5)
        raise RuntimeError("INTERNAL_ERROR")

    stub = types.ModuleType("notebookutils")
    stub.credentials = SimpleNamespace(getToken=get_token)
    monkeypatch.setitem(sys.modules, "notebookutils", stub)
    widget = _stand_in()
    sent = []
    widget.send_state = lambda keys: sent.append(widget.busy)

    def factory(form):
        session, _ = fakes.make_session(
            token=_auth.notebook_token_provider(timeout=0.2)
        )
        return session

    device_attempts = []

    def device(tenant, prompt):
        device_attempts.append(tenant)
        raise AssertionError("Unexpected device sign-in outside Fabric")

    controller = _widget.MigrationController(
        widget, factory, lambda: [], lambda ws: [], device_code_provider=device
    )
    form = {"purview_account": fakes.ACCOUNT, "lakehouse_id": "lh"}
    try:
        controller.handle({"action": "connect", "form": form})
        assert widget.connection["blocked"] and widget.busy is False
        started = time.monotonic()
        controller.handle({"action": "connect", "form": form})
        assert time.monotonic() - started < 0.15
    finally:
        release.set()
    assert widget.connection["blocked"] and widget.busy is False
    assert sent == [False, False] and len(calls) == 1
    assert device_attempts == []


def test_inventory_reports_live_progress_and_says_when_it_resumes():
    """Seen in Fabric: a long inventory showed no progress; a stopped one restarted."""

    from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore

    class Recording(SimpleNamespace):
        def __setattr__(self, name, value):
            if name == "progress" and value:
                self.__dict__.setdefault("seen", []).append(dict(value))
            super().__setattr__(name, value)

    store, fabric = MemoryStateStore(), fakes.FakeFabric()
    fabric.notebook_session_timeout = lambda: 20
    first, http = fakes.make_session(store=store, fabric=fabric)
    first.source.entity_batch_size, first.source.read_workers = 1, 1
    first.source.checkpoint_rows = 1
    first.connect()
    original, reads = http.request, []

    def stops(method, url, **kwargs):
        if "/entity/bulk" in url:
            reads.append(url)
            if len(reads) > 2:
                raise KeyboardInterrupt
        return original(method, url, **kwargs)

    http.request = stops
    try:
        first.inventory()
    except KeyboardInterrupt:
        pass

    widget = Recording(**vars(_stand_in()))

    def factory(form):
        session, _ = fakes.make_session(store=store, fabric=fabric)
        session.source.entity_batch_size = 1
        return session

    controller = _widget.MigrationController(widget, factory, lambda: [], lambda ws: [])
    controller.handle(
        {
            "action": "connect",
            "form": {"purview_account": fakes.ACCOUNT, "lakehouse_id": "lh"},
        }
    )
    assert widget.connection["session_timeout_minutes"] == 20
    statuses = []
    controller._status = lambda message, kind="info": statuses.append(message)
    controller.handle({"action": "inventory"})
    assert "Resuming the interrupted inventory" in statuses[0]
    assert "asset details are already saved" in statuses[0]
    assert widget.snapshot["status"] == "complete" and widget.progress == {}
    phases = [p["phase"] for p in widget.seen]
    assert phases[0] == "Starting" and "Reading asset details" in phases
    details = [p for p in widget.seen if p["phase"] == "Reading asset details"][0]
    assert details["done"] == 2 and details["of"] > 2 and details["unit"] == "assets"
    js = _widget._WIDGET_JS
    assert "idle minutes" in js and "has not started this step" in js


def _run_draw_status(state):
    """Run the widget's own drawStatus() in node with the given view state."""

    import shutil
    import subprocess

    import pytest

    node = shutil.which("node")
    if node is None:
        pytest.skip("node is not installed")
    js = _widget._WIDGET_JS
    start = js.index("    function drawStatus() {")
    end = js.index("    // Elapsed times tick in the browser")
    head, rest = js.split("    const PENDING_STALL_MS", 1)
    consts, rest = rest.split("    const clock", 1)
    consts = "    const PENDING_STALL_MS" + consts
    clock = "    const clock" + rest.split("\n", 1)[0]
    program = (
        "const state = " + json.dumps(state) + ";\n"
        "const now = Date.now();\n"
        "const s = { pending: state.pending_ago === null ? null : { action: 'inventory', at: now - state.pending_ago },"
        " busySince: state.busy ? now - 1000 : null, heardAt: now - state.heard_ago };\n"
        "const model = { get: (k) => ({ busy: state.busy, status: state.status })[k] };\n"
        "const esc = (v) => String(v ?? '');\n"
        'const banner = (kind, icon, html) => `<div class="${kind}">${html}</div>`;\n'
        "const I = { info: '', alert: '' };\n"
        "const slot = { innerHTML: '' };\n"
        "const header = { innerHTML: '' };\n"
        "const $ = (sel) => (sel === '[data-hdr-busy]' ? header : slot);\n"
        "const markState = () => {};\n"
        + consts
        + clock
        + "\n"
        + js[start:end]
        + "\ndrawStatus(); process.stdout.write(slot.innerHTML);\n"
    )
    done = subprocess.run(
        [node, "-e", program], capture_output=True, text=True, timeout=60
    )
    assert done.returncode == 0, done.stderr
    return done.stdout


def test_the_status_says_when_the_notebook_has_not_picked_up_a_click():
    """Seen in Fabric: a click on Run inventory never reached the notebook, silently."""

    waiting = _run_draw_status(
        {"pending_ago": 3000, "busy": False, "heard_ago": 0, "status": {}}
    )
    assert "Sent to the notebook, waiting for it to start" in waiting
    stalled = _run_draw_status(
        {"pending_ago": 25000, "busy": False, "heard_ago": 0, "status": {}}
    )
    assert "has not started this step" in stalled and "run the cell again" in stalled
    running = _run_draw_status(
        {
            "pending_ago": None,
            "busy": True,
            "heard_ago": 5000,
            "status": {"message": "Inventory running."},
        }
    )
    assert "Inventory running." in running and "data-unlock" not in running
    silent = _run_draw_status(
        {
            "pending_ago": None,
            "busy": True,
            "heard_ago": 240000,
            "status": {"message": "Inventory running."},
        }
    )
    assert "No update from the notebook for 4:00" in silent and "data-unlock" in silent


class _SizeRecorder(SimpleNamespace):
    """A widget stand-in that records the JSON size of every synced value sent."""

    def __setattr__(self, name, value):
        super().__setattr__(name, value)
        if name != "sent":
            self.sent.append((name, len(json.dumps(value, default=str))))


def test_large_plans_and_inventories_reach_the_browser_in_small_pages():
    """Seen in Fabric: a 20 MB plan (8,758 operations) and a 2.6 MB coverage of
    131k objects never reached the browser, so Build plan seemed to do nothing."""

    import copy
    import time

    widget = _SizeRecorder(**vars(_stand_in()), sent=[])
    session, _ = fakes.make_session(fabric=fakes.FakeFabric(), fabric_assets=True)
    controller = _widget.MigrationController(
        widget, lambda form: session, lambda: [], lambda ws: []
    )
    controller.handle(
        {
            "action": "connect",
            "form": {"purview_account": fakes.ACCOUNT, "lakehouse_id": "lh"},
        }
    )
    controller.handle({"action": "inventory"})
    small = session.plan()
    ops = []
    while len(ops) < 10_000:
        n = len(ops) // len(small["operations"])
        for op in small["operations"]:
            op = copy.deepcopy(op)
            op["op_id"] = f"{op['op_id']}#{n}"
            op["fingerprint"] = f"{op['fingerprint']}#{n}"
            op["depends_on"] = [f"{d}#{n}" for d in op.get("depends_on") or []]
            op["wave"] = f"Wave {n % 3}" if n % 4 else None
            ops.append(op)
    ops = ops[:10_000]
    coverage = session.coverage()
    assets = [
        dict(a, object_key=f"{a['object_key']}#{i}", name=f"{a['name']} {i}")
        for i in range(130_000 // len(coverage["assets"]) + 1)
        for a in coverage["assets"]
    ][:130_000]
    session.coverage = lambda *a, **k: dict(coverage, assets=assets)

    def big_plan(progress=None):
        return dict(
            small,
            operations=ops,
            tasks={},
            approved=session.approved_operations(),
            approved_now=session.approved_operations(current_session=True),
        )

    session.plan = big_plan

    widget.sent.clear()
    started = time.perf_counter()
    controller.handle({"action": "inventory"})
    controller.handle({"action": "plan"})
    assert time.perf_counter() - started < 60
    biggest = max(widget.sent, key=lambda s: s[1])
    assert biggest[1] <= _widget.PAGE_BYTES, biggest
    assert sum(n for _, n in widget.sent) < 5_000_000

    stats = widget.plan["stats"]
    assert stats["total"] == 10_000 and stats["ready"] > 0
    assert widget.view_assets["total"] == 130_000
    assert len(widget.view_assets["rows"]) <= _widget.PAGE_ROWS
    assert (
        sum(
            widget.decide["queues"][q]
            for q in ("needs", "ready", "blocked", "drifted", "done", "hidden")
        )
        == 10_000
    )
    assert len(widget.view_groups["rows"]) <= 20
    group = widget.view_groups["rows"][0]
    controller.handle(
        {
            "action": "view",
            "view": "items",
            "group": group["key"],
            "sub": group["subs"][0]["key"],
        }
    )
    assert widget.view_items["total"] == group["subs"][0]["count"]
    assert len(widget.view_items["rows"]) <= _widget.PAGE_ROWS
    controller.handle({"action": "view", "view": "assets", "query": "4242"})
    assert widget.view_assets["total"] and all(
        "4242" in a["name"] for a in widget.view_assets["rows"]
    )

    # 'Approve N' approves exactly the N summarized operations, and nothing when
    # the browser's summary is out of date (FR-11).
    controller.handle({"action": "approve", "ready_digest": "seen-before-a-change"})
    assert "nothing was approved" in widget.status["message"]
    assert not session.approved_operations(current_session=True)
    controller.handle(
        {"action": "approve", "ready_digest": widget.plan["ready_digest"]}
    )
    assert widget.status["message"].startswith(f"Approved {stats['ready']} change(s)")
    assert len(session.approved_operations(current_session=True)) == stats["ready"]

    # A selection of every operation matching a filter is resolved in the notebook.
    controller.handle({"action": "view", "view": "tasks", "wave": "Wave 1"})
    matching = dict(widget.view_tasks["params"], count=widget.view_tasks["total"])
    controller.handle(
        {
            "action": "organize",
            "field": "wave",
            "wave": "Wave 2",
            "all_matching": dict(matching, count=1),
        }
    )
    assert "nothing was recorded" in widget.status["message"]
    assigned = []
    session.set_wave = lambda op_ids, wave: assigned.extend(op_ids) or big_plan()
    controller.handle(
        {
            "action": "organize",
            "field": "wave",
            "wave": "Wave 2",
            "all_matching": matching,
        }
    )
    assert len(assigned) == matching["count"] > _widget.PAGE_ROWS


def test_source_approval_uses_the_shown_digest_without_publishing_all_fingerprints():
    """Source summaries remain bounded while approvals stay exact and guarded."""

    from tests.purview_to_fabric import happy_path

    controller, widget, _ = happy_path.controller()
    controller.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    buckets = widget.plan["stats"]["approval_sources"]
    source, bucket = next(
        (key, value) for key, value in buckets.items() if value["count"]
    )
    expected = {
        row["op_id"]
        for row in controller.rows
        if _widget.is_ready(row)
        and row.get("approval") != "approved"
        and _widget._approval_source(row) == source
    }
    assert all("fingerprints" not in value for value in buckets.values())
    controller.handle(
        {"action": "approve", "source": source, "ready_digest": "stale-source-summary"}
    )
    assert "nothing was approved" in widget.status["message"]
    assert not controller.session.approved_operations(current_session=True)
    controller.handle(
        {"action": "approve", "source": source, "ready_digest": bucket["ready_digest"]}
    )
    assert set(controller.session.approved_operations(current_session=True)) == expected

    # An empty source means approve nothing, never a fallback to approve all.
    empty = widget.plan["stats"]["approval_sources"][source]
    assert empty["count"] == 0
    controller.handle(
        {"action": "approve", "source": source, "ready_digest": empty["ready_digest"]}
    )
    assert set(controller.session.approved_operations(current_session=True)) == expected


def test_source_approval_rejects_missing_checks_and_unknown_sources():
    """Malformed source requests cannot fall back to approving the whole plan."""

    widget = _stand_in()
    controller = _controller(widget)
    controller.handle(
        {
            "action": "connect",
            "form": {"purview_account": fakes.ACCOUNT, "lakehouse_id": "lh"},
        }
    )
    controller.handle({"action": "approve", "source": "you"})
    assert "current approval check" in widget.status["message"]
    controller.handle(
        {"action": "approve", "source": "unknown", "ready_digest": "untrusted"}
    )
    assert "valid decision source" in widget.status["message"]
    assert not controller.session.approved_operations(current_session=True)


def test_source_approval_never_includes_changes_kept_for_later():
    from tests.purview_to_fabric import happy_path

    controller, widget, _ = happy_path.with_uncurated(4)
    controller.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    hidden = {
        row["op_id"]
        for row in controller.rows
        if row.get("status") == "ready"
        and (row.get("review") or {}).get("status") == "deferred"
    }
    assert hidden
    assert not any(
        _widget.is_ready(row) for row in controller.rows if row["op_id"] in hidden
    )
    bucket = widget.plan["stats"]["approval_sources"]["rules"]
    assert all(
        item["title"] != "Keep assets nobody curates for later"
        for item in bucket["rules"]
    )
    controller.handle(
        {"action": "approve", "source": "rules", "ready_digest": bucket["ready_digest"]}
    )
    assert not hidden.intersection(
        controller.session.approved_operations(current_session=True)
    )
    controller.session.approve()
    assert not hidden.intersection(
        controller.session.approved_operations(current_session=True)
    )
    approved = _widget.plan_stats(controller.rows)["approved"]
    for row in controller.rows:
        if row["op_id"] in hidden:
            row["approval"] = "approved"
    assert _widget.plan_stats(controller.rows)["approved"] == approved


def test_a_selection_is_approved_with_the_ready_operations_it_depends_on():  # AC-46
    widget = _stand_in()
    fabric = fakes.FakeFabric()

    def factory(form):
        session, _ = fakes.make_session(fabric=fabric, fabric_assets=True)
        return session

    controller = _widget.MigrationController(widget, factory, lambda: [], lambda ws: [])
    controller.handle(
        {
            "action": "connect",
            "form": {"purview_account": fakes.ACCOUNT, "lakehouse_id": "lh"},
        }
    )
    controller.handle({"action": "inventory"})
    controller.handle({"action": "plan"})
    ready = {op["op_id"]: op for op in controller.rows if op["status"] == "ready"}
    child = next(
        op for op in ready.values() if set(op.get("depends_on") or []) & set(ready)
    )
    controller.handle(
        {
            "action": "approve",
            "op_ids": [child["op_id"]],
            "fingerprints": {child["op_id"]: child["fingerprint"]},
            "with_dependencies": True,
        }
    )
    approved = {op["op_id"] for op in controller.rows if op["approval"] == "approved"}
    assert child["op_id"] in approved and approved < set(ready)
    assert set(child["depends_on"]) & set(ready) <= approved
    assert "they depend on" in widget.status["message"]
    assert fabric.writes == []


def test_this_run_counts_each_operation_once_across_batches(monkeypatch):
    from tests.purview_to_fabric import happy_path

    ctl, widget, _ = happy_path.controller()
    ready = {r["op_id"]: r["fingerprint"] for r in ctl.rows if r["status"] == "ready"}
    op_id = next(iter(ready))
    ctl.handle({"action": "approve", "fingerprints": {op_id: ready[op_id]}})
    batches = iter(
        [
            # The same operation reported in several lists and again in a later batch.
            {"pending": [op_id], "uncertain": [op_id], "remaining": True},
            {"pending": [op_id], "failed": [op_id], "remaining": True},
            {"pending": [op_id], "remaining": False, "stopped": "auth"},
        ]
    )
    monkeypatch.setattr(ctl.session, "execute", lambda **kw: dict(next(batches)))
    ctl.handle({"action": "execute"})
    ctl.handle({"action": "execute_continue"})
    ctl.handle({"action": "execute_continue"})
    run = widget.execution["run"]
    assert sum(run.values()) == 1 and run["pending"] == 1
    assert "sign-in" in widget.status["message"] and widget.status["kind"] == "error"
    # A new run starts its own count.
    monkeypatch.setattr(
        ctl.session, "execute", lambda **kw: {"applied": [op_id], "remaining": False}
    )
    ctl.handle({"action": "execute"})
    assert widget.execution["run"]["applied"] == 1
    assert sum(widget.execution["run"].values()) == 1


def test_this_run_never_counts_checks_of_earlier_work(monkeypatch):
    from tests.purview_to_fabric import happy_path

    ctl, widget, _ = happy_path.controller()
    monkeypatch.setattr(
        ctl.session,
        "execute",
        lambda **kw: {
            "applied": ["a"],
            "drifted": ["x", "y", "z"],
            "verified": ["v"],
            "unverifiable": ["u"],
            "remaining": False,
        },
    )
    ctl.handle({"action": "execute"})
    run = widget.execution["run"]
    assert run["applied"] == 1 and sum(run.values()) == 1


def test_a_request_merged_away_while_the_notebook_works_still_runs():
    # Seen in Fabric: Sign in clicked while the state opened; the browser then sent
    # home_summary, merged over it. Each message carries the unfinished requests.
    seen = {"last": 0}
    connect = {"action": "connect", "seq": 1}
    assert _widget.queued_actions(connect, seen) == [connect]
    merged = {
        "action": "home_summary",
        "seq": 3,
        "_requests": [connect, {"action": "device_sign_in", "seq": 2}],
    }
    assert [a["action"] for a in _widget.queued_actions(merged, seen)] == [
        "device_sign_in",
        "home_summary",
    ]
    assert _widget.queued_actions(merged, seen) == []  # each runs once
    assert _widget.queued_actions({"action": "poll_reviews"}, seen) == [
        {"action": "poll_reviews"}
    ]


def _no_more_planning(monkeypatch, session):
    def refused(*args, **kwargs):
        raise AssertionError("planned again")

    monkeypatch.setattr(session, "plan", refused)


def test_approving_publishes_the_counts_without_planning_again(monkeypatch):
    from tests.purview_to_fabric import happy_path

    ctl, widget, _ = happy_path.controller()
    ready = next(r for r in ctl.rows if r["status"] == "ready")
    before = widget.plan["stats"]["to_approve"]
    _no_more_planning(monkeypatch, ctl.session)
    ctl.handle(
        {
            "action": "approve",
            "op_ids": [ready["op_id"]],
            "fingerprints": {ready["op_id"]: ready["fingerprint"]},
        }
    )
    assert widget.status["kind"] == "success", widget.status
    stats = widget.plan["stats"]
    assert stats["to_approve"] == before - 1 and stats["approved"] == 1
    assert next(r for r in ctl.rows if r["op_id"] == ready["op_id"])["approval"] == (
        "approved"
    )
    # Readiness, and opening it again, reuse the plan shown too.
    ctl.handle({"action": "readiness"})
    ctl.handle({"action": "closeout_refresh"})


def test_a_large_plan_shown_on_run_builds_the_worklist_when_decide_opens(
    monkeypatch,
):
    from tests.purview_to_fabric import happy_path

    ctl, widget, _ = happy_path.controller()
    monkeypatch.setattr(_widget, "DEFER_WORKLIST_OPS", 0)
    widget.tab = "execute"
    ctl.handle({"action": "plan"})
    assert widget.decide["stale"]
    ctl.handle({"action": "view", "view": "groups"})
    assert not widget.decide.get("stale") and widget.decide["worklist"]


def test_a_first_connect_saves_twice_and_reads_nothing_back():
    # Seen live: about 200 s between "tables ready" and "Connected" on a first launch;
    # each save is a Delta commit and each read a Delta scan in Fabric.
    from tests.purview_to_fabric import happy_path

    ctl, widget, _ = happy_path.fresh_notebook()
    workspace = happy_path.fakes.WORKSPACE_ID
    lakehouse = widget.lakehouses[workspace][0]
    calls = []
    original = ctl.session_factory

    def factory(form):
        session = original(form)
        store = session.store
        for name in ("save", "load", "load_collections"):
            real = getattr(store, name)

            def counted(*args, _real=real, _name=name, **kwargs):
                calls.append(_name)
                return _real(*args, **kwargs)

            setattr(store, name, counted)
        return session

    ctl.session_factory = factory
    ctl.handle(
        {
            "action": "connect",
            "seq": 1,
            "form": {
                "workspace_id": workspace,
                "lakehouse_id": lakehouse["id"],
                "lakehouse_name": lakehouse["name"],
            },
        }
    )
    assert widget.status["kind"] == "success", widget.status
    assert calls == ["save", "save"]
    state = ctl.session.store.load(ctl.session.state.migration["migration_id"])
    assert sorted(e["kind"] for e in state.records("events")) == [
        "connected",
        "preflight",
    ]
    assert {e["actor"] for e in state.records("events")} == {
        ctl.session.connection["actor"]["name"]
    }
    assert sorted(d["choice"] for d in state.records("decisions")) == [
        "auth",
        "preflight",
    ]


def test_a_failed_run_batch_stops_running():
    """Seen in review: a batch that raised left Running on, so Run and Approve stayed
    disabled."""

    from tests.purview_to_fabric import happy_path

    ctl, widget, _ = happy_path.controller()
    widget.execution = {"running": True, "applied": 3}

    def fail(**_kwargs):
        raise RuntimeError("Fabric went away")

    ctl.session.execute = fail
    ctl.handle({"action": "execute_continue"})
    assert widget.execution["running"] is False
    assert widget.execution["stopped"] == "error"
    assert widget.execution["applied"] == 3
    assert (
        widget.status["kind"] == "error"
        and "Fabric went away" in widget.status["message"]
    )
    assert widget.busy is False


def test_a_queued_continue_does_not_undo_a_pause():
    """Seen in review: with the widget shown twice, a continue queued by one view
    resumed a run the other view had paused."""

    from tests.purview_to_fabric import happy_path

    ctl, widget, _ = happy_path.controller()
    calls = []
    ctl.session.execute = lambda **kwargs: calls.append(kwargs) or {}
    widget.execution = {"running": True, "applied": 2}
    ctl.handle({"action": "pause"})
    ctl.handle({"action": "execute_continue"})
    assert calls == []
    assert widget.execution["stopped"] == "paused"
    assert widget.execution["running"] is False

    widget.execution = {"running": True}
    ctl.session.control.pause_requested = True
    ctl.handle({"action": "execute_continue"})
    assert calls == []


# Live round 2: a deferred mirror's start was still a manual task, and "N changes
# still wait for a Fabric connection" counted deferred work -------------------------
def test_work_with_its_own_open_step_is_held_with_a_deferred_prerequisite():
    from sempy_labs.migration._purview_to_fabric import _policy
    from sempy_labs.migration._purview_to_fabric._planning import (
        propagate_dependencies,
    )

    mirror = {
        "op_id": "mirror",
        "title": "Mirror 'SalesDB'",
        "status": "deferred",
        "included": True,
        "depends_on": [],
        "blockers": ["Deferred by the policy's landing mapping"],
    }
    start = {
        "op_id": "start",
        "title": "Start replication",
        "status": "needs_decision",
        "included": True,
        "depends_on": ["mirror"],
        "blockers": ["Guided setup pending: a step done by hand"],
        "checklist": [{"key": "step", "done": False}],
    }
    propagate_dependencies([mirror, start])
    assert start["status"] == "deferred"
    assert start["blockers"][0].startswith("Deferred: its prerequisite")
    assert _policy.op_bucket(start, None) == "deferred"  # not a manual task


def test_deferred_work_is_not_counted_as_waiting_for_a_connection():
    blocker = ["Choose the Fabric connection to use, or create one."]
    rows = [
        {"op_id": "a", "status": "needs_decision", "blockers": blocker},
        {
            "op_id": "b",
            "status": "needs_decision",
            "blockers": blocker,
            "review": {"status": "deferred"},
        },
        {
            "op_id": "c",
            "status": "needs_decision",
            "blockers": blocker,
            "included": False,
        },
        {"op_id": "d", "status": "deferred", "blockers": blocker},
    ]
    assert _widget.plan_stats(rows)["needs_connection"] == 1
