"""Governance role mapping uses readable policy memberships, never asset contacts."""

import copy

import pytest

from sempy_labs.migration._purview_to_fabric import _policy as policy
from sempy_labs.migration._purview_to_fabric._access import ROLE_IDS, memberships
from sempy_labs.migration._purview_to_fabric._mappings import merge
from tests.purview_to_fabric import fakes


def _payload(
    role, scope=fakes.DOMAIN_SALES, kind="BusinessDomainReference", principals=None
):
    role_id = next(k for k, v in ROLE_IDS.items() if v == role)
    return {
        "id": f"policy-{role}",
        "name": f"{role} policy",
        "properties": {
            "entity" if kind != "CollectionReference" else "collection": {
                "type": kind,
                "referenceName": scope,
            },
            "attributeRules": [
                {
                    "id": f"{role_id}:{scope}",
                    "dnfCondition": [
                        [
                            {
                                "attributeName": "derived.purview.role",
                                "attributeValueIncludes": role_id,
                            },
                            {
                                "attributeName": "principal.microsoft.id",
                                "attributeValueIncludedIn": principals
                                or ["oid-reader"],
                            },
                        ]
                    ],
                }
            ],
        },
    }


class AccessFabric(fakes.FakeFabric):
    def __init__(self):
        super().__init__(admin=True)
        self.groups = []
        self.group_members = {}
        self.principals[fakes.WORKSPACE_ID][0]["role"] = "Admin"

    def list_group_members(self, group_id):
        return self.group_members.get(group_id)

    def add_workspace_role(self, workspace_id, role, principal):
        row = dict(
            object_id=principal["id"],
            type=principal["type"],
            role=role,
            assignment_id="assignment-" + principal["id"],
            name=principal["id"],
        )
        self.principals.setdefault(workspace_id, []).append(row)
        self.writes.append(("add_workspace_role", workspace_id, principal["id"], role))
        return {"id": row["assignment_id"]}

    def remove_workspace_role(self, workspace_id, assignment_id):
        self.principals[workspace_id] = [
            p
            for p in self.principals.get(workspace_id, [])
            if p.get("assignment_id") != assignment_id
        ]
        self.writes.append(("remove_workspace_role", workspace_id, assignment_id))


def _session(profile="fast-lift-and-shift", fabric=None, uc=None, dm=None):
    fabric = fabric or AccessFabric()
    session, http = fakes.make_session(
        fabric=fabric, fabric_assets=True, uc_domains_via_products=True
    )
    if dm:
        # A matched Fabric asset explicitly belongs to this collection.
        original = next(
            answer for method, path, answer in http.routes if path == "/entity/bulk"
        )

        def bulk(call):
            response = original(call)
            for entity in response.json().get("entities", []):
                if entity.get("guid") == "g-lh-sales":
                    entity["collectionId"] = "sales"
            return response

        http.routes.insert(0, ("GET", "/entity/bulk", bulk))
    http.routes.insert(
        0, ("GET", "/catalog/policies", fakes.FakeResponse(200, {"values": uc or []}))
    )
    http.routes.insert(
        0,
        (
            "GET",
            "/policyStore/metadataPolicies",
            fakes.FakeResponse(200, {"values": dm or []}),
        ),
    )
    session.connect()
    session.inventory()
    session.decide(policy.SUBJECT, policy.ASPECT, policy.adopt(profile))
    return session, fabric


def _access(session):
    return [op for op in session.plan()["operations"] if op.get("access_mapping")]


@pytest.mark.parametrize(
    "role,target",
    [
        ("governance_domain_owner", "Admins"),
        ("data_steward", "Contributors"),
    ],
)
def test_domain_roles_create_explicit_approval_questions(role, target):
    session, fabric = _session(uc=[_payload(role)])
    ops = _access(session)
    assert ops and {op["kind"] for op in ops} == {"assign_domain_role"}
    assert {op["destination"]["role"] for op in ops} == {target}
    assert all(op["status"] == "needs_decision" for op in ops)
    session.approve()
    session.execute()
    assert not [
        w
        for w in fabric.writes
        if w[0] == "assign_domain_role" and "oid-reader" in str(w)
    ]


def test_access_decisions_name_people_never_by_a_bare_object_id():
    """Demo dry run: without Graph (a notebook), a Purview role holder was shown by
    its object ID in the decision's title and answers. The signed-in person is
    named; anyone else unnamed is 'Unnamed user …'. The grant still binds the IDs."""

    import re

    from sempy_labs.migration._purview_to_fabric._queues import sub_label

    me = "b13cdeb6-5169-4c8c-8d4e-61a1eb363bad"
    stranger = "0f0f0f0f-1111-2222-3333-444455556666"
    fabric = AccessFabric()
    fabric.object_id = me
    session, _ = _session(
        fabric=fabric,
        uc=[_payload("governance_domain_owner", principals=[me, stranger])],
    )
    ops = _access(session)
    labels = {}
    for op in ops:
        labels.update(op["principal_labels"])
    assert labels == {me: fabric.actor()["name"], stranger: "Unnamed user \u20266666"}
    shown = [sub_label(op) for op in ops] + [
        c["label"] for op in ops for c in op["choices"]
    ]
    shown += [op["recommendation"]["label"] for op in ops]
    guid = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
    assert shown and not [t for t in shown if guid.search(t)]
    assert {p["id"] for op in ops for p in op["destination"]["principals"]} == {
        me,
        stranger,
    }


def test_workspace_mapping_reads_collection_roles_and_requires_human_approval():
    session, fabric = _session(
        dm=[_payload("data_reader", "sales", "CollectionReference")]
    )
    ops = [o for o in _access(session) if o["kind"] == "assign_workspace_role"]
    assert ops
    op = next(o for o in ops if o["destination"]["workspace_id"] == fakes.WORKSPACE_ID)
    assert op["destination"]["role"] == "Viewer"
    assert (
        "Workspace roles give access to the data, not just its metadata."
        in op["warnings"]
    )
    assert op["status"] == "needs_decision"
    session.decide(op["op_id"], "grant", op["recommendation"]["value"])
    op = next(o for o in _access(session) if o["op_id"] == op["op_id"])
    assert op["status"] == "ready"
    session.approve([op["op_id"]])
    session.execute()
    assert (
        "add_workspace_role",
        fakes.WORKSPACE_ID,
        "oid-reader",
        "Viewer",
    ) in fabric.writes
    undo = session.plan_undo([op["op_id"]])
    reverse = next(
        o for o in undo["operations"] if o["kind"] == "remove_workspace_role"
    )
    assert reverse["destination"]["assignment"]["object_id"] == "oid-reader"
    session.approve_undo()
    session.execute_undo()
    assert not [
        p
        for p in fabric.principals[fakes.WORKSPACE_ID]
        if p["object_id"] == "oid-reader"
    ]
    assert fabric.principals[fakes.WORKSPACE_ID][0]["role"] == "Admin"


def test_existing_workspace_role_is_never_replaced_or_downgraded():
    fabric = AccessFabric()
    fabric.principals[fakes.WORKSPACE_ID].append(
        {"object_id": "oid-reader", "role": "Admin", "assignment_id": "preexisting"}
    )
    session, fabric = _session(
        fabric=fabric, dm=[_payload("data_reader", "sales", "CollectionReference")]
    )
    op = next(
        o
        for o in _access(session)
        if o["destination"].get("workspace_id") == fakes.WORKSPACE_ID
    )
    session.decide(op["op_id"], "grant", op["recommendation"]["value"])
    op = next(o for o in _access(session) if o["op_id"] == op["op_id"])
    assert op["status"] == "blocked"
    assert any("another workspace role" in b for b in op["blockers"])
    session.approve()
    session.execute()
    assert not [w for w in fabric.writes if w[0] == "add_workspace_role"]


def test_workspace_contributor_is_not_treated_as_an_access_administrator():
    fabric = AccessFabric()
    fabric.principals[fakes.WORKSPACE_ID][0]["role"] = "Contributor"
    session, _ = _session(
        fabric=fabric, dm=[_payload("data_reader", "sales", "CollectionReference")]
    )
    op = next(
        o
        for o in _access(session)
        if o["destination"].get("workspace_id") == fakes.WORKSPACE_ID
    )
    assert op["status"] == "blocked"
    assert "Admin permission" in " ".join(op["blockers"])


def test_group_preference_shows_membership_and_changes_invalidate_answers():
    fabric = AccessFabric()
    fabric.groups = [{"id": "gov-group", "name": "gov-sales-admins"}]
    fabric.group_members["gov-group"] = [{"id": "u-one", "name": "Ana"}]
    session, _ = _session(fabric=fabric, uc=[_payload("governance_domain_owner")])
    op = _access(session)[0]
    assert op["after"]["principals"] == [
        {
            "id": "gov-group",
            "type": "Group",
            "name": "gov-sales-admins",
            "members": [{"id": "u-one", "name": "Ana"}],
        }
    ]
    assert "Ana" in " ".join(op["warnings"])
    session.decide(op["op_id"], "grant", op["recommendation"]["value"])
    fabric.group_members["gov-group"] = [{"id": "u-two", "name": "Ren"}]
    session.refresh_fabric_reads()
    changed = _access(session)[0]
    assert changed["status"] == "needs_decision"
    assert changed["recommendation"]["value"] != op["recommendation"]["value"]


def test_conditional_and_inherited_role_rules_are_not_widened_to_grants():
    source = _payload("data_curator", "sales", "CollectionReference")
    assert memberships(source)[0]["role"] == "data_curator"
    conditional = copy.deepcopy(source)
    conditional["properties"]["attributeRules"][0]["dnfCondition"][0].append(
        {
            "attributeName": "resource.purview.collection",
            "attributeValueIncludes": "child",
        }
    )
    assert memberships(conditional) == []
    inherited = copy.deepcopy(source)
    inherited["properties"]["attributeRules"][0]["dnfCondition"] = [
        [
            {
                "attributeName": "derived.purview.permission",
                "attributeValueIncludes": "parent",
            }
        ]
    ]
    assert memberships(inherited) == []


def test_shipped_access_defaults_and_invalid_automatic_policy():
    default = policy.Policy(policy.adopt("microsoft-default")).mappings["access_roles"]
    assert default["governance_domain_owner"] == {
        "domain": "Admins",
        "workspace": "skip",
        "mode": "suggest",
    }
    assert default["data_steward"]["domain"] == "Contributors"
    assert all(r["workspace"] == "skip" for r in default.values())
    conservative = policy.Policy(policy.adopt("conservative")).mappings["access_roles"]
    assert all(r["mode"] in ("ask", "skip") for r in conservative.values())
    fast = policy.Policy(policy.adopt("fast-lift-and-shift")).mappings["access_roles"]
    assert fast["data_curator"]["workspace"] == "Contributor"
    assert fast["data_reader"]["workspace"] == "Viewer"
    for pid in policy.shipped():
        assert all(
            r["mode"] != "automatic"
            for r in policy.Policy(policy.adopt(pid)).mappings["access_roles"].values()
        )
    with pytest.raises(policy.PolicyError, match="never Automatic"):
        merge({}, {"access_roles": {"data_reader": {"mode": "automatic"}}})


def test_domain_dispatch_receipt_and_undo_own_only_new_principals():
    from sempy_labs.migration._purview_to_fabric._execution import Executor
    from sempy_labs.migration._purview_to_fabric._undo import UndoPlanner
    from sempy_labs.migration._purview_to_fabric._planning import _op

    fabric = AccessFabric()
    fabric.domain_roles = {("domain-sales", "Admins"): {"already-admin"}}
    executor = Executor.__new__(Executor)
    executor.fabric = fabric
    executor.resolve = lambda value: value
    dest = {
        "domain": "domain-sales",
        "role": "Admins",
        "principals": [
            {"id": "already-admin", "type": "User"},
            {"id": "new-admin", "type": "User"},
        ],
    }
    result = executor.dispatch({"kind": "assign_domain_role", "destination": dest})
    assert result["owned_principals"] == [{"id": "new-admin", "type": "User"}]
    planner = UndoPlanner.__new__(UndoPlanner)
    op = _op("undo-grant", "undo", "undo", "Undo grant")
    planner._undo_assign_domain_role(op, {"destination": dest, "result": result})
    assert op["destination"]["principals"] == result["owned_principals"]
    executor._dispatch_undo(op, op["destination"])
    assert fabric.domain_roles[("domain-sales", "Admins")] == {"already-admin"}
    unknown = _op("old-undo", "undo", "undo", "Old unproven grant")
    planner._undo_assign_domain_role(unknown, {"destination": dest, "result": {}})
    assert unknown["status"] == "blocked"
    assert unknown["destination"]["principals"] == []


def test_a_principal_who_already_had_the_role_keeps_it_after_undo():
    """AC-97.4: roles are read before granting; pre-existing holders are recorded as
    'already had it, nothing granted' and undo never removes them."""
    from sempy_labs.migration._purview_to_fabric._execution import (
        Executor,
        _applied_detail,
    )
    from sempy_labs.migration._purview_to_fabric._undo import UndoPlanner
    from sempy_labs.migration._purview_to_fabric._planning import _op

    fabric = AccessFabric()
    fabric.principals[fakes.WORKSPACE_ID].append(
        dict(
            object_id="already-viewer",
            type="User",
            role="Viewer",
            assignment_id="theirs",
            name="already-viewer",
        )
    )
    fabric.domain_roles = {("domain-sales", "Admins"): {"already-admin"}}
    executor = Executor.__new__(Executor)
    executor.fabric = fabric
    executor.resolve = lambda value: value
    planner = UndoPlanner.__new__(UndoPlanner)

    ws = {
        "workspace_id": fakes.WORKSPACE_ID,
        "role": "Viewer",
        "principals": [{"id": "already-viewer", "type": "User"}],
    }
    result = executor.dispatch({"kind": "assign_workspace_role", "destination": ws})
    assert result["owned_assignments"] == [] and result["noop"]
    assert _applied_detail(result) == "Already had it; nothing granted."
    assert not [w for w in fabric.writes if w[0] == "add_workspace_role"]
    undo = _op("undo-ws", "undo", "undo", "Undo workspace grant")
    planner._undo_assign_workspace_role(undo, {"destination": ws, "result": result})
    assert undo["status"] == "noop" and undo["destination"]["assignment"] == {}

    dom = {
        "domain": "domain-sales",
        "role": "Admins",
        "principals": [{"id": "already-admin", "type": "User"}],
    }
    result = executor.dispatch({"kind": "assign_domain_role", "destination": dom})
    assert result["owned_principals"] == []
    assert _applied_detail(result) == "Already had it; nothing granted."
    dom["principals"].append({"id": "new-admin", "type": "User"})
    result = executor.dispatch({"kind": "assign_domain_role", "destination": dom})
    assert _applied_detail(result).startswith("Granted to 1; 1 already had it")
    undo = _op("undo-dom", "undo", "undo", "Undo domain grant")
    planner._undo_assign_domain_role(undo, {"destination": dom, "result": result})
    executor._dispatch_undo(undo, undo["destination"])
    assert fabric.domain_roles[("domain-sales", "Admins")] == {"already-admin"}


def test_domain_access_and_workspace_access_can_both_be_requested():
    session, _ = _session(dm=[_payload("data_reader", "sales", "CollectionReference")])
    value = session.policy_value()
    value["mappings"] = {
        "access_roles": {
            "data_reader": {
                "domain": "Contributors",
                "workspace": "Viewer",
                "mode": "ask",
            }
        }
    }
    session.decide(policy.SUBJECT, policy.ASPECT, value)
    kinds = {op["kind"] for op in _access(session)}
    assert kinds == {"assign_domain_role", "assign_workspace_role"}


def test_data_steward_documented_quality_scope_resolves_only_to_inventory_domain():
    session, _ = _session(
        uc=[_payload("data_steward", kind="DGDataQualityScopeReference")]
    )
    assert _access(session)[0]["destination"]["role"] == "Contributors"
    session, _ = _session(
        uc=[
            _payload(
                "data_steward",
                scope="not-a-known-domain",
                kind="DGDataQualityScopeReference",
            )
        ]
    )
    assert _access(session) == []


def test_duplicate_named_groups_are_never_picked_arbitrarily():
    fabric = AccessFabric()
    fabric.groups = [
        {"id": "g-one", "name": "gov-sales-admins"},
        {"id": "g-two", "name": "gov-sales-admins"},
    ]
    session, _ = _session(fabric=fabric, uc=[_payload("governance_domain_owner")])
    assert _access(session)[0]["after"]["principals"][0]["id"] == "oid-reader"


def test_remember_as_rule_is_scoped_to_governance_and_target_roles():
    from sempy_labs.migration._purview_to_fabric._policy_ui import draft_rule
    from sempy_labs.migration._purview_to_fabric._widget import _operation_rows

    session, _ = _session(dm=[_payload("data_reader", "sales", "CollectionReference")])
    rows = _operation_rows(
        [
            o
            for o in _access(session)
            if o["destination"].get("workspace_id") == fakes.WORKSPACE_ID
        ],
        {},
        {},
    )
    rule = draft_rule("access-card", rows)
    assert rule["outcome"] == "decide"
    assert rule["when"]["governance_role"] == "data_reader"
    assert rule["when"]["fabric_role"] == "Viewer"
    assert rule["when"]["access_target"] == rows[0]["destination_label"]


@pytest.mark.parametrize(
    "mode,expected", [("suggest", "ready"), ("ask", "needs_decision")]
)
def test_access_rules_never_make_grants_automatic_and_ask_stays_explicit(
    mode, expected
):
    session, _ = _session(dm=[_payload("data_reader", "sales", "CollectionReference")])
    value = session.policy_value()
    value["mappings"] = {"access_roles": {"data_reader": {"mode": mode}}}
    value["user_rules"] = [
        {
            "id": "my-access",
            "title": "Offer source readers",
            "outcome": "settle",
            "when": {"kind": "assign_workspace_role"},
            "then": {"accept": "recommendation"},
        }
    ]
    session.decide(policy.SUBJECT, policy.ASPECT, value)
    op = next(
        o
        for o in _access(session)
        if o["destination"].get("workspace_id") == fakes.WORKSPACE_ID
    )
    assert op["status"] == expected
    assert op["policy"]["outcome"] == "decide"
    assert not op["policy"].get("settled")


def test_workspace_undo_keeps_role_changed_after_our_grant():
    session, fabric = _session(
        dm=[_payload("data_reader", "sales", "CollectionReference")]
    )
    op = next(
        o
        for o in _access(session)
        if o["destination"].get("workspace_id") == fakes.WORKSPACE_ID
    )
    session.decide(op["op_id"], "grant", op["recommendation"]["value"])
    session.approve([op["op_id"]])
    session.execute()
    next(
        p
        for p in fabric.principals[fakes.WORKSPACE_ID]
        if p["object_id"] == "oid-reader"
    )["role"] = "Admin"
    undo = session.plan_undo([op["op_id"]])
    reverse = next(
        o for o in undo["operations"] if o["kind"] == "remove_workspace_role"
    )
    assert reverse["status"] == "blocked"
    session.approve_undo()
    session.execute_undo()
    assert not [w for w in fabric.writes if w[0] == "remove_workspace_role"]


def test_existing_identical_workspace_role_has_no_undo_owned_grant():
    session, fabric = _session(
        dm=[_payload("data_reader", "sales", "CollectionReference")]
    )
    fabric.principals[fakes.WORKSPACE_ID].append(
        {
            "object_id": "oid-reader",
            "role": "Viewer",
            "assignment_id": "external",
        }
    )
    session.refresh_fabric_reads()
    op = next(
        o
        for o in _access(session)
        if o["destination"].get("workspace_id") == fakes.WORKSPACE_ID
    )
    session.decide(op["op_id"], "grant", op["recommendation"]["value"])
    session.approve([op["op_id"]])
    session.execute()
    assert not [w for w in fabric.writes if w[0] == "add_workspace_role"]
    undo = session.plan_undo([op["op_id"]])
    assert all(o["status"] == "noop" for o in undo["operations"])


def test_multiple_principals_are_separate_actionable_questions():
    from sempy_labs.migration._purview_to_fabric._queues import question_unit

    session, _ = _session(
        dm=[
            _payload(
                "data_reader",
                "sales",
                "CollectionReference",
                ["reader-one", "reader-two"],
            )
        ]
    )
    ops = [
        o
        for o in _access(session)
        if o["destination"].get("workspace_id") == fakes.WORKSPACE_ID
    ]
    assert len(ops) == 2
    assert len({question_unit(o, "choice:grant", ("", "")) for o in ops}) == 2
    session.decide(ops[0]["op_id"], "grant", ops[0]["recommendation"]["value"])
    updated = {o["op_id"]: o for o in _access(session)}
    assert updated[ops[0]["op_id"]]["status"] == "ready"
    assert updated[ops[1]["op_id"]]["status"] == "needs_decision"


def test_source_group_principal_is_not_mistaken_for_a_user():
    fabric = AccessFabric()
    fabric.resolve_access_principals = lambda ids: [
        {"id": value, "name": "Source readers", "type": "Group"} for value in ids
    ]
    fabric.group_members["source-group"] = [{"id": "member", "name": "Ana"}]
    session, _ = _session(
        fabric=fabric,
        dm=[_payload("data_reader", "sales", "CollectionReference", ["source-group"])],
    )
    op = next(
        o
        for o in _access(session)
        if o["destination"].get("workspace_id") == fakes.WORKSPACE_ID
    )
    assert op["destination"]["principals"] == [{"id": "source-group", "type": "Group"}]
    assert op["after"]["principals"][0]["members"] == [{"id": "member", "name": "Ana"}]


def test_metadata_policy_pagination_preserves_roles_and_denied_scope_is_visible():
    session, http = fakes.make_session()
    payload = _payload("data_reader", "sales", "CollectionReference")
    page_two = session.source.account_base + "/policyStore/metadataPolicies?page=2"
    http.routes.insert(
        0,
        (
            "GET",
            "/policyStore/metadataPolicies",
            lambda call: (
                fakes.FakeResponse(200, {"values": [payload]})
                if "page=2" in call["url"]
                else fakes.FakeResponse(200, {"values": [], "nextLink": page_two})
            ),
        ),
    )
    session.connect()
    session.inventory()
    extraction = next(
        e
        for e in session.state.records("extractions")
        if e["entity"] == "metadata_policies"
    )
    assert extraction["status"] == "extracted"
    assert extraction["pages"] == 2
    assert any(o["payload"] == payload for o in session.state.records("source_objects"))
    http.routes.insert(
        0, ("GET", "/policyStore/metadataPolicies", fakes.FakeResponse(403, {}))
    )
    session.inventory()
    extraction = next(
        e
        for e in session.state.records(
            "extractions", snapshot_id=session.state.latest_snapshot()["snapshot_id"]
        )
        if e["entity"] == "metadata_policies"
    )
    assert extraction["status"] == "denied"


def test_workspace_adapter_add_and_delete_use_documented_assignment_contract(
    monkeypatch,
):
    from sempy_labs.migration._purview_to_fabric._fabric import (
        SemanticLinkFabricAdapter,
    )

    calls = []

    def base_api(**kwargs):
        calls.append(kwargs)
        return fakes.FakeResponse(201, {"id": "assignment-new"})

    monkeypatch.setattr("sempy_labs._helper_functions._base_api", base_api)
    adapter = SemanticLinkFabricAdapter.__new__(SemanticLinkFabricAdapter)
    adapter._call = lambda fn, **kwargs: fn()
    principal = {"id": "group-id", "type": "Group"}
    assert (
        adapter.add_workspace_role("workspace", "Viewer", principal)["id"]
        == "assignment-new"
    )
    adapter.remove_workspace_role("workspace", "assignment-new")
    assert calls == [
        {
            "request": "/v1/workspaces/workspace/roleAssignments",
            "method": "post",
            "payload": {"role": "Viewer", "principal": principal},
            "status_codes": 201,
            "client": "fabric_sp",
        },
        {
            "request": "/v1/workspaces/workspace/roleAssignments/assignment-new",
            "method": "delete",
            "status_codes": 200,
            "client": "fabric_sp",
        },
    ]


def test_unverifiable_admin_permission_keeps_redacted_diagnostic(monkeypatch):
    """A failed permission lookup stays blocked, with a usable safe reason."""

    from sempy_labs.migration._purview_to_fabric import _access, _timings
    from tests.purview_to_fabric import fakes

    fabric = fakes.FakeFabric()

    def denied(workspace):
        raise RuntimeError("Insufficient privileges; password=synthetic-secret")

    messages = []
    monkeypatch.setattr(fabric, "list_workspace_principals", denied)
    monkeypatch.setattr(_timings, "message", messages.append)
    assert _access.workspace_grant_permission(fabric, "workspace") == "unknown"
    assert len(messages) == 1
    assert "Insufficient privileges" in messages[0]
    assert "synthetic-secret" not in messages[0]
