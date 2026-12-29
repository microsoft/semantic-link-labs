"""Creating Fabric connections from the widget (FR-82, AC-82.3 as amended)."""

import json
import logging

import pytest

from sempy_labs.migration._purview_to_fabric import _connection_create as cc
from tests.purview_to_fabric import happy_path as hp

SECRET = "Sup3r-S3cret-Value!42"
KV_REF = "4399ab2c-7551-4c0e-8aa7-18fc2f217626"
GATEWAY = "8f72eea3-d989-4a5a-aeed-02b3aaa2ddd0"


def _adopted():
    ctl, widget, fabric = hp.controller()
    ctl.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    ctl.handle({"action": "decide_view", "tab": "worklist"})
    return ctl, widget, fabric


def _account(widget):
    row = next(r for r in widget.decide["worklist"]["rows"] if r["type"] == "conns")
    return next(a for a in row["accounts"] if cc.kind_of(a["source"]) == "adls")


def _scope(account):
    item = {k: account[k] for k in ("group", "sub", "digest")}
    item["count"] = account["ops"]
    return {"items": [item]}


def _spec(widget, **extra):
    form = widget.conn_create
    spec = {
        "kind": form["kind"],
        "name": form["name"],
        "params": {p["name"]: p["value"] for p in form["params"]},
        "credential": "ServicePrincipal",
        "fields": {"tenantId": "contoso-tenant", "servicePrincipalClientId": "app-1"},
    }
    spec.update(extra)
    return spec


def _everything(ctl, widget, fabric):
    """Every place a secret must never reach: saved state, synced traits, receipts and
    History, the browser's request and the fake's own record of writes."""

    state = ctl.session.state
    docs = {c: state.records(c) for c in state.collections}
    traits = {
        k: getattr(widget, k)
        for k in dir(widget)
        if not k.startswith("_") and not callable(getattr(widget, k, None))
    }
    return json.dumps([docs, traits, fabric.writes], default=str)


def test_the_form_is_prefilled_from_purview_and_lists_safest_first():
    form = cc.form_for(
        "Azure Data Lake Storage Gen2",
        "contososales.dfs.core.windows.net",
        [{"name": "ADLS contososales"}],
    )
    assert form["supported"] and form["type"] == "AzureDataLakeStorage"
    assert form["params"][0]["value"] == "https://contososales.dfs.core.windows.net"
    assert form["name"] == "ADLS contososales (2)"
    keys = [c["key"] for c in form["credentials"]]
    assert keys[:3] == ["WorkspaceIdentity", cc.KEY_VAULT, "ServicePrincipal"]
    assert cc.DOCS_URL in json.dumps(form) and cc.GATEWAY_DOCS_URL in json.dumps(form)


def test_unsupported_sources_point_to_fabric_with_both_doc_links():
    form = cc.form_for("SQL Server", "sql01.contoso.local", [])
    assert form["supported"] is False and form["kind"] is None
    assert "Manage connections and gateways" in form["help"]
    assert form["docs"] == cc.DOCS_URL and form["gateway_docs"] == cc.GATEWAY_DOCS_URL


def test_service_supported_credentials_narrow_the_choices():
    form = cc.form_for("Azure SQL Database", "db.database.windows.net", [], ["Basic"])
    assert [c["key"] for c in form["credentials"]] == [cc.KEY_VAULT, "Basic"]


def test_a_key_vault_reference_never_carries_a_secret():
    spec = {
        "kind": "sql",
        "name": "Sales DB",
        "params": {"server": "db.database.windows.net", "database": "sales"},
        "credential": cc.KEY_VAULT,
        "secret_kind": "Basic",
        "fields": {"username": "loader"},
        "key_vault": {"connection_id": KV_REF, "secret_name": "sales-loader"},
    }
    creds = cc.build_payload(spec)["credentialDetails"]["credentials"]
    assert creds == {
        "credentialType": "Basic",
        "username": "loader",
        "passwordReference": {"connectionId": KV_REF, "secretName": "sales-loader"},
    }


def test_workspace_identity_and_virtual_network_gateway():
    spec = {
        "kind": "adls",
        "name": "Lake",
        "params": {"server": "https://lake.dfs.core.windows.net"},
        "credential": "WorkspaceIdentity",
        "network": "vnet",
        "gateway_id": GATEWAY,
    }
    payload = cc.build_payload(spec)
    assert payload["connectivityType"] == "VirtualNetworkGateway"
    assert payload["gatewayId"] == GATEWAY
    assert payload["credentialDetails"]["skipTestConnection"] is False
    assert payload["credentialDetails"]["credentials"] == {
        "credentialType": "WorkspaceIdentity"
    }


def test_create_tests_chooses_and_never_keeps_the_secret(caplog, capsys):
    caplog.set_level(logging.DEBUG)
    ctl, widget, fabric = _adopted()
    account = _account(widget)
    ctl.handle(
        {
            "action": "conn_create_open",
            "source": account["source"],
            "account": account["account"],
            "scope": _scope(account),
        }
    )
    assert widget.conn_create["open"] and widget.conn_create["supported"]
    ctl.on_custom_message(
        widget,
        {
            "type": "pv2fab_secret",
            "token": "t1",
            "values": {"servicePrincipalSecret": SECRET},
        },
    )
    ctl.handle(
        {
            "action": "conn_create",
            "token": "t1",
            "spec": _spec(widget),
            "scope": _scope(account),
            "label": account["label"],
        }
    )
    created = fabric.created_payloads[-1]
    assert (
        created["credentialDetails"]["credentials"]["servicePrincipalSecret"] == SECRET
    )
    cid = widget.conn_create["created"]["id"]
    assert widget.conn_create["created"]["chosen"] == account["ops"]
    assert "Fabric tested it" in widget.status["message"]
    assert widget.history["connections"][0]["id"] == cid
    assert any(e["kind"] == "connection_created" for e in ctl._lists["activity"])
    assert len(ctl.secret_inbox) == 0
    fabric.created_payloads.clear()  # Fabric itself received it; nothing else may
    assert SECRET not in _everything(ctl, widget, fabric)
    assert SECRET not in caplog.text and SECRET not in "".join(capsys.readouterr())


def test_a_failure_echoing_the_request_is_scrubbed():
    from sempy_labs.migration._purview_to_fabric._fabric import FabricOperationError

    ctl, widget, fabric = _adopted()
    account = _account(widget)
    ctl.handle(
        {
            "action": "conn_create_open",
            "source": account["source"],
            "account": account["account"],
        }
    )
    fabric.fail["create_connection"] = [
        FabricOperationError(
            "invalid", f"InvalidCredentialDetails: secret={SECRET}", 400
        )
    ]
    ctl.on_custom_message(
        widget,
        {
            "type": "pv2fab_secret",
            "token": "t2",
            "values": {"servicePrincipalSecret": SECRET},
        },
    )
    ctl.handle({"action": "conn_create", "token": "t2", "spec": _spec(widget)})
    assert (
        widget.status["kind"] == "error"
        and "\u2022\u2022\u2022" in widget.status["message"]
    )
    fabric.created_payloads.clear()
    assert SECRET not in _everything(ctl, widget, fabric)
    assert not widget.history.get("connections")


@pytest.mark.parametrize(
    "error, text",
    [
        (("denied", 403), "Connection.ReadWrite.All"),
        (("invalid", 400, "IncorrectCredentials"), "refused the credentials"),
    ],
)
def test_clear_errors_for_missing_scope_and_a_failed_test(error, text):
    from sempy_labs.migration._purview_to_fabric._fabric import FabricOperationError

    ctl, widget, fabric = _adopted()
    account = _account(widget)
    ctl.handle(
        {
            "action": "conn_create_open",
            "source": account["source"],
            "account": account["account"],
        }
    )
    fabric.fail["create_connection"] = [
        FabricOperationError(error[0], error[2] if len(error) > 2 else "no", error[1])
    ]
    ctl.handle(
        {"action": "conn_create", "spec": _spec(widget, credential="WorkspaceIdentity")}
    )
    assert text in widget.status["message"]


def test_a_secret_that_did_not_arrive_creates_nothing():
    ctl, widget, fabric = _adopted()
    account = _account(widget)
    ctl.handle(
        {
            "action": "conn_create_open",
            "source": account["source"],
            "account": account["account"],
        }
    )
    ctl.handle({"action": "conn_create", "token": "never-sent", "spec": _spec(widget)})
    assert "again; it is never kept" in widget.status["message"]
    assert not getattr(fabric, "created_payloads", [])


def test_undo_deletes_only_an_unused_connection_the_tool_created():
    ctl, widget, fabric = _adopted()
    account = _account(widget)
    scope = _scope(account)
    ctl.handle(
        {
            "action": "conn_create_open",
            "source": account["source"],
            "account": account["account"],
            "scope": scope,
        }
    )
    ctl.handle(
        {
            "action": "conn_create",
            "spec": _spec(widget, credential="WorkspaceIdentity"),
            "scope": scope,
        }
    )
    cid = widget.conn_create["created"]["id"]
    # Someone else chose it too: it is in use, so it stays.
    from sempy_labs.migration._purview_to_fabric._planning import Decisions

    used = Decisions(ctl.session.state, policy=False).subjects("connection")
    other = next(
        r["op_id"]
        for r in ctl.rows
        if any(i.get("aspect") == "connection" for i in r.get("inputs") or [])
        and used.get(r["op_id"]) != cid
    )
    ctl.handle(
        {"action": "decide", "subject": other, "aspect": "connection", "value": cid}
    )
    ctl.handle({"action": "conn_delete", "id": cid})
    assert "in use" in widget.status["message"] and cid in fabric.connections
    ctl.handle(
        {
            "action": "decide",
            "subject": other,
            "aspect": "connection",
            "value": {"use_policy": True},
        }
    )
    ctl.handle({"action": "conn_delete", "id": cid})
    assert widget.status["kind"] == "success", widget.status
    assert cid not in fabric.connections
    assert ("delete_connection", cid) in fabric.writes
    # A connection the tool did not create is never deleted here.
    existing = next(iter(fabric.connections))
    ctl.handle({"action": "conn_delete", "id": existing})
    assert existing in fabric.connections and widget.status["kind"] == "error"
