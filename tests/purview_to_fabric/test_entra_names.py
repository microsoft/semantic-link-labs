"""People are named from Microsoft Entra (display only), never shown by object ID."""

from types import SimpleNamespace

import pytest

from sempy_labs.migration._purview_to_fabric._fabric import (
    FabricOperationError,
    SemanticLinkFabricAdapter,
)
from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore
from tests.purview_to_fabric import fakes

REN = "b13cdeb6-5169-4c8c-8d4e-61a1eb363bad"
GROUP = "0f0f0f0f-1111-2222-3333-444455556666"
LOCKED = "11111111-2222-3333-4444-555555555555"


def test_notebook_sender_name_uses_graph_scope_and_escaped_upn(monkeypatch):
    import sys

    calls = []

    def token(scope):
        calls.append(scope)
        return "notebook-test-token"

    monkeypatch.setitem(
        sys.modules,
        "notebookutils",
        SimpleNamespace(credentials=SimpleNamespace(getToken=token)),
    )
    adapter = SemanticLinkFabricAdapter()
    adapter.use_graph_credential(object(), "service principal")

    def send(token, request):
        calls.append((token, request))
        return {"displayName": "Adi Rao"}

    monkeypatch.setattr(adapter, "_send_graph", send)
    assert adapter.notebook_user_name("adi+demo@contoso.com") == "Adi Rao"
    assert adapter.notebook_user_name("ADI+DEMO@CONTOSO.COM") == "Adi Rao"
    assert calls == [
        "https://graph.microsoft.com",
        ("notebook-test-token", "users/adi%2Bdemo%40contoso.com?$select=displayName"),
    ]


def _jwt(claims):
    import base64
    import json

    body = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=")
    return f"e30.{body}.sig"


TENANT = "72f988bf-86f1-41af-91ab-2d7cd011db47"


def _notebook_tokens(monkeypatch, graph):
    import sys

    def token(audience):
        if audience == "pbi":
            return _jwt({"tid": TENANT, "upn": "admin2@fabricPM.onmicrosoft.com"})
        return graph(audience)

    monkeypatch.setitem(
        sys.modules,
        "notebookutils",
        SimpleNamespace(credentials=SimpleNamespace(getToken=token)),
    )


def test_tenant_name_is_requested_once_using_the_tools_credential(monkeypatch):
    adapter, _calls = _adapter(monkeypatch, None)
    calls = []

    def get_token(scope, **kwargs):
        calls.append(scope)
        return SimpleNamespace(token="tool-graph")

    def graph(token, request, *, timeout):
        assert token == "tool-graph"
        assert request == f"organization/{TENANT}?$select=displayName"
        assert timeout == 5
        return {"displayName": "fabricPM"}

    adapter.use_graph_credential(SimpleNamespace(get_token=get_token), "device code")
    monkeypatch.setattr(adapter, "_send_graph", graph)
    assert adapter.notebook_tenant_name(TENANT) == "fabricPM"
    assert calls == ["https://graph.microsoft.com/.default"]


def test_tenant_without_graph_shows_its_sign_in_domain_and_no_name(monkeypatch):
    from sempy_labs import _authentication

    def unsupported(audience):
        pytest.fail(f"Connect asked for an unexpected audience: {audience}")

    _notebook_tokens(monkeypatch, unsupported)
    monkeypatch.setattr(
        _authentication, "token_provider", SimpleNamespace(get=lambda: None)
    )
    assert SemanticLinkFabricAdapter().notebook_tenant() == {
        "id": TENANT,
        "domain": "fabricpm.onmicrosoft.com",
    }


def test_a_hanging_graph_request_never_delays_connect(monkeypatch):
    import threading
    import time

    from sempy_labs.migration._purview_to_fabric import _fabric
    from tests.purview_to_fabric import happy_path

    release = threading.Event()
    attempts = []

    def stall(*_args, **_kwargs):
        attempts.append(threading.current_thread())
        release.wait(5)
        return {"displayName": "Too late"}

    _notebook_tokens(monkeypatch, stall)
    monkeypatch.setattr(_fabric, "_TENANT_LOOKUP_TIMEOUT", 0.1)
    adapter, _calls = _adapter(monkeypatch, None)
    adapter.use_graph_credential(
        SimpleNamespace(
            get_token=lambda *_a, **_k: SimpleNamespace(token="tool-graph")
        ),
        "device code",
    )
    monkeypatch.setattr(adapter, "_send_graph", stall)
    ctl, widget, fabric = happy_path.fresh_notebook()
    fabric.notebook_tenant = adapter.notebook_tenant
    fabric.notebook_tenant_name = adapter.notebook_tenant_name
    try:
        ctl.handle({"action": "connect", "form": dict(widget.form, lakehouse_id="lh")})
        assert widget.status["message"].startswith("Connected")
        assert not attempts
        assert widget.connection["notebook_tenant"] == {
            "id": TENANT,
            "domain": "fabricpm.onmicrosoft.com",
        }
        action = {
            "action": "load_tenant_name",
            "migration_id": widget.connection["migration_id"],
        }
        start = time.monotonic()
        ctl.handle(action)
        assert time.monotonic() - start < 1
        assert widget.connection["notebook_tenant"]["name_checked"]
        assert "name" not in widget.connection["notebook_tenant"]
        ctl.handle(action)
        assert len(attempts) == 1
    finally:
        release.set()
        for worker in attempts:
            if worker is not threading.current_thread():
                worker.join(1)


def _adapter(monkeypatch, graph):
    from sempy_labs import _authentication

    monkeypatch.setattr(
        _authentication, "token_provider", SimpleNamespace(get=lambda: None)
    )
    adapter = SemanticLinkFabricAdapter()
    adapter.use_graph_credential(object(), "device code")
    calls = []

    def send(request, method="get", body=None):
        calls.append((method, request, body))
        return graph(method, request, body)

    monkeypatch.setattr(adapter, "_graph_by_credential", send)
    return adapter, calls


def test_names_are_read_in_one_getbyids_call_and_cached(monkeypatch):
    def graph(method, request, body):
        assert (method, request) == ("post", "directoryObjects/getByIds")
        return {
            "value": [
                {
                    "@odata.type": "#microsoft.graph.user",
                    "id": REN,
                    "displayName": "Ren Tanaka",
                    "userPrincipalName": "pv2fab-ren@contoso.com",
                },
                {
                    "@odata.type": "#microsoft.graph.group",
                    "id": GROUP,
                    "displayName": "Finance Admins",
                },
            ]
        }

    adapter, calls = _adapter(monkeypatch, graph)
    names = adapter.resolve_directory_names([REN, GROUP, LOCKED])
    assert names[REN] == {
        "name": "Ren Tanaka",
        "upn": "pv2fab-ren@contoso.com",
        "type": "User",
    }
    assert names[GROUP]["name"] == "Finance Admins" and names[GROUP]["type"] == "Group"
    assert "not found" in names[LOCKED]["problem"]
    assert len(calls) == 1 and sorted(calls[0][2]["ids"]) == sorted(
        [REN, GROUP, LOCKED]
    )
    adapter.resolve_directory_names([REN, GROUP])
    assert len(calls) == 1  # names read are kept


def test_without_directory_read_all_users_and_groups_are_read_in_batches(monkeypatch):
    def graph(method, request, body):
        if request == "directoryObjects/getByIds":
            raise FabricOperationError("denied", "Forbidden", status=403)
        assert (method, request) == ("post", "$batch") and len(body["requests"]) <= 20
        responses = []
        for r in body["requests"]:
            url = r["url"]
            if url.startswith(f"/users/{REN}"):
                answer = (
                    200,
                    {
                        "displayName": "Ren Tanaka",
                        "userPrincipalName": "pv2fab-ren@contoso.com",
                    },
                )
            elif url.startswith("/users/"):
                answer = (404, {"error": {"code": "Request_ResourceNotFound"}})
            elif url.startswith(f"/groups/{GROUP}"):
                answer = (200, {"displayName": "Finance Admins"})
            else:
                answer = (403, {"error": {"code": "Authorization_RequestDenied"}})
            responses.append({"id": r["id"], "status": answer[0], "body": answer[1]})
        return {"responses": responses}

    adapter, calls = _adapter(monkeypatch, graph)
    names = adapter.resolve_directory_names([REN, GROUP, LOCKED])
    assert names[REN]["name"] == "Ren Tanaka"
    assert names[GROUP] == {"name": "Finance Admins", "upn": None, "type": "Group"}
    assert "needs GroupMember.Read.All" in names[LOCKED]["problem"]
    assert "device code" in names[LOCKED]["problem"]
    assert [c[1] for c in calls] == ["directoryObjects/getByIds", "$batch", "$batch"]
    # A name Graph could not read is asked again later, not on every redraw.
    adapter.resolve_directory_names([LOCKED])
    assert len(calls) == 3
    adapter._NAME_RETRY_SECONDS = -1
    adapter.resolve_directory_names([LOCKED, REN])
    assert len(calls) == 6  # getByIds, then users and groups for LOCKED only
    assert all(LOCKED in str(c[2]) and REN not in str(c[2]) for c in calls[3:])


def test_without_a_graph_identity_names_say_what_is_needed(monkeypatch):
    from sempy_labs import _authentication

    monkeypatch.setattr(
        _authentication, "token_provider", SimpleNamespace(get=lambda: None)
    )
    names = SemanticLinkFabricAdapter().resolve_directory_names([REN])
    assert "User.ReadBasic.All" in names[REN]["problem"]


def test_people_search_uses_graph_search_by_name_or_upn(monkeypatch):
    def graph(method, request, body):
        assert method == "get" and request.startswith('users?$search="displayName:ren"')
        return {
            "value": [
                {
                    "id": REN,
                    "displayName": "Ren Tanaka",
                    "userPrincipalName": "pv2fab-ren@contoso.com",
                }
            ]
        }

    adapter, _ = _adapter(monkeypatch, graph)
    found = adapter.search_people("ren")
    assert found == {
        "people": [
            {
                "object_id": REN,
                "type": "User",
                "name": "Ren Tanaka",
                "upn": "pv2fab-ren@contoso.com",
            }
        ],
        "problem": None,
    }
    assert adapter.search_people("r") == {"people": [], "problem": None}


# -- planning: names are display only ------------------------------------------------

SALES = "unified_catalog:governance_domain:" + fakes.DOMAIN_SALES
ADMINS = f"domain_admins|{SALES}"


class EntraFabric(fakes.FakeFabric):
    """A Fabric fake whose Microsoft Graph names ``directory`` (others: ``problem``)."""

    def __init__(self, directory=None, problem="needs User.ReadBasic.All"):
        super().__init__(admin=True)
        self.directory = directory or {}
        self.problem = problem
        self.lookups = []

    def resolve_directory_names(self, identities):
        self.lookups.append(list(identities))
        return {
            i: (
                dict(self.directory[i])
                if i in self.directory
                else {"problem": self.problem}
            )
            for i in identities
        }


def _plan(fabric):
    session, _ = fakes.make_session(
        store=MemoryStateStore(),
        fabric=fabric,
        fabric_assets=True,
        uc_domains_via_products=True,
    )
    session.connect()
    session.inventory()
    return session, {op["op_id"]: op for op in session.plan()["operations"]}


def _bound(op):
    return {k: op.get(k) for k in ("after", "fingerprint", "destination")} | {
        "value": (op.get("recommendation") or {}).get("value")
    }


def test_the_domain_admin_decision_names_people_from_entra_without_changing_its_value():
    _, unnamed = _plan(EntraFabric())
    session, named = _plan(
        EntraFabric(
            {"oid-ana": {"name": "Ana Lima", "upn": "ana@contoso.com", "type": "User"}}
        )
    )
    op = named[ADMINS]
    assert op["principal_labels"]["oid-ana"] == "Ana Lima"
    assert "Ana Lima" in op["recommendation"]["label"]
    assert not op.get("principal_problems")
    # What the decision and its approval are bound to is the same with or without names.
    assert _bound(op) == _bound(unnamed[ADMINS])
    # Graph could not name her: the name Purview gives is kept, so nothing is unnamed.
    assert unnamed[ADMINS]["principal_labels"]["oid-ana"] == "Ana"
    assert not unnamed[ADMINS].get("principal_problems")
    # One batched lookup per plan, not one per person or per redraw.
    fabric = session.fabric
    before = len(fabric.lookups)
    session.plan()
    assert len(fabric.lookups) - before <= 1


def test_access_decisions_name_role_holders_from_entra_and_say_why_when_not():
    from tests.purview_to_fabric.test_governance_access import (
        AccessFabric,
        _access,
        _payload,
        _session,
    )

    class Named(AccessFabric):
        def resolve_directory_names(self, identities):
            return {
                i: (
                    {
                        "name": "Ren Tanaka",
                        "upn": "pv2fab-ren@contoso.com",
                        "type": "User",
                    }
                    if i == REN
                    else {"problem": "needs User.ReadBasic.All"}
                )
                for i in identities
            }

    session, _ = _session(
        fabric=Named(),
        uc=[_payload("governance_domain_owner", principals=[REN, LOCKED])],
    )
    ops = _access(session)
    labels, problems = {}, {}
    for op in ops:
        labels.update(op["principal_labels"])
        problems.update(op.get("principal_problems") or {})
    assert labels[REN] == "Ren Tanaka"
    assert labels[LOCKED].startswith("Unnamed user")
    assert problems == {LOCKED: "needs User.ReadBasic.All"}
    assert {p["id"] for op in ops for p in op["destination"]["principals"]} == {
        REN,
        LOCKED,
    }


@pytest.mark.parametrize(
    "person,expected",
    [
        (
            {"name": "Ren Tanaka", "upn": "pv2fab-ren@contoso.com"},
            "Ren Tanaka \u00b7 pv2fab-ren@contoso.com",
        ),
        ({"name": "Finance Admins", "type": "Group"}, "Finance Admins \u00b7 group"),
    ],
)
def test_people_are_shown_by_name_with_their_upn_as_secondary_text(person, expected):
    from sempy_labs.migration._purview_to_fabric._delegation import person_text

    assert person_text(person) == expected


def test_hand_off_names_people_from_entra_not_their_workspace_role_name():
    """Demo dry run: the picker showed 'PV2Fab Ren (delegate) (pv2fab-ren@…)', the name of
    the workspace role assignment. Graph's displayName is used everywhere instead,
    with the UPN as secondary text, and the old typed forms still resolve."""

    from sempy_labs.migration._purview_to_fabric import _proposals as proposals
    from tests.purview_to_fabric.test_ask import ADI, REN, _person
    from tests.purview_to_fabric.test_handoff import _fabric

    class Named(type(_fabric())):
        def resolve_directory_names(self, identities):
            names = {
                "oid-ren": {"name": "Ren Tanaka", "upn": REN, "type": "User"},
                "oid-adi": {"name": "Adi Levi", "upn": ADI, "type": "User"},
            }
            return {i: names.get(i, {"problem": "not found"}) for i in identities}

        def search_people(self, text, limit=8):
            return {
                "people": [
                    {
                        "object_id": "oid-zel",
                        "type": "User",
                        "name": "Zelda Ito",
                        "upn": "zelda@contoso.com",
                    },
                    {
                        "object_id": "oid-ren",
                        "type": "User",
                        "name": "Ren Tanaka",
                        "upn": REN,
                    },
                ],
                "problem": None,
            }

    fabric = Named(admin=True)
    base = _fabric()
    fabric.roles, fabric.principals = base.roles, base.principals
    fabric.principals[fakes.WS_SALES][0]["name"] = "PV2Fab Ren (delegate)"
    adi, aw = _person(MemoryStateStore(), fabric, ADI, inventory=True)
    ren_text = f"Ren Tanaka \u00b7 {REN}"
    (group,) = aw.tasks["handoff"]["blocked"]
    assert group["writers"] == [ren_text]
    assert ren_text in [p["value"] for p in aw.tasks["people"]]
    assert not [p for p in aw.tasks["people"] if "delegate" in p["value"]]
    adi.handle({"action": "people_search", "q": "ren"})
    found = aw.tasks["people_search"]
    # Who is listed already is not repeated under "From Microsoft Entra".
    assert found["q"] == "ren" and [p["value"] for p in found["people"]] == [
        "Zelda Ito \u00b7 zelda@contoso.com"
    ]
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "run_ws": fakes.WS_SALES,
            "person": ren_text,
            "label": f"{group['count']} changes in Sales EMEA",
        }
    )
    assert aw.status["kind"] == "success" and "Ren Tanaka" in aw.status["message"]
    record = proposals.asks(adi.session.state)[-1]
    assert REN in str(record)


def test_a_saved_plan_is_renamed_for_display_only_when_graph_can_name_people():
    from sempy_labs.migration._purview_to_fabric._widget import MigrationController

    unnamed, locked = "Unnamed user \u20263bad", "Unnamed user \u20265555"
    op = {
        "op_id": "domain_admins|x",
        "after": {
            "principals": [{"id": REN, "name": unnamed}, {"id": LOCKED, "name": locked}]
        },
        "fingerprint": "abc",
        "principal_labels": {REN: unnamed, LOCKED: locked},
        "recommendation": {
            "label": f"Grant to {unnamed} and {locked}",
            "value": "grant:v",
        },
        "choices": [{"label": f"Grant to {unnamed}", "value": "grant:v"}],
        "warnings": [f"{unnamed} is not in the migration workspace"],
    }
    fabric = EntraFabric({REN: {"name": "Ren Tanaka", "upn": "ren@contoso.com"}})
    stub = SimpleNamespace(session=SimpleNamespace(fabric=fabric))
    plan = MigrationController._with_entra_names(stub, {"operations": [op]})
    (shown,) = plan["operations"]
    assert shown["principal_labels"] == {REN: "Ren Tanaka", LOCKED: locked}
    assert shown["recommendation"] == {
        "label": f"Grant to Ren Tanaka and {locked}",
        "value": "grant:v",
    }
    assert shown["choices"][0]["label"] == "Grant to Ren Tanaka"
    assert shown["warnings"] == ["Ren Tanaka is not in the migration workspace"]
    assert shown["principal_problems"] == {LOCKED: "needs User.ReadBasic.All"}
    assert shown["after"] == op["after"] and shown["fingerprint"] == "abc"
    assert op["principal_labels"][REN] == unnamed  # the saved plan is not changed
