"""Assignees by Entra identity (FR-44, FR-45): the people picker, matching by tenant
and object ID, and binding name-only assignees when they connect."""

from sempy_labs.migration._purview_to_fabric import _widget
from sempy_labs.migration._purview_to_fabric._contract import identity_key
from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore
from tests.purview_to_fabric import fakes
from tests.purview_to_fabric.test_widget import _stand_in

GUEST_OID = "00000000-0000-4000-8000-0000000000a1"
GUEST = {
    "object_id": GUEST_OID,
    "type": "User",
    "name": "Alex Taylor",
    "upn": "alex_fabrikam.com#EXT#@contoso.onmicrosoft.com",
    "role": "Contributor",
}
GROUP = {
    "object_id": "oid-team",
    "type": "Group",
    "name": "Migration team",
    "upn": None,
    "role": "Member",
}
VIEWER = {
    "object_id": "oid-vic",
    "type": "User",
    "name": "Vic",
    "upn": "vic@contoso.com",
    "role": "Viewer",
}
ROBOT = {
    "object_id": "oid-robot",
    "type": "ServicePrincipal",
    "name": "pv2fab-automation",
    "upn": None,
    "role": "Contributor",
}


def _lab():
    store, fabric = MemoryStateStore(), fakes.FakeFabric()
    fabric.principals[fakes.WORKSPACE_ID] += [GUEST, GROUP, VIEWER, ROBOT]
    adi, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
    adi.connect()
    adi.inventory()
    return store, fabric, adi


def _as(store, fabric, name, object_id=None):
    fabric._actor, fabric.object_id = name, object_id
    session, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
    session.connect()
    return session


def _ops(session, n=2):
    return [op["op_id"] for op in session.plan()["operations"]][:n]


def _mine(session):
    return [row["op_id"] for row in session.work_view(mine=True)["operations"]]


def _person(session, object_id):
    return next(p for p in session.people()["people"] if p["object_id"] == object_id)


def test_people_are_the_migration_workspace_role_holders():
    _, _, adi = _lab()
    people = {p["object_id"]: p for p in adi.people()["people"]}
    assert set(people) == {
        "oid-adi",
        "oid-ren",
        GUEST_OID,
        "oid-team",
        "oid-vic",
    }  # not the service principal "oid-robot": nobody to assign work to
    # AC-42.10: the tenant is a key; the object ID stays clear for matching.
    assert all(p["tenant_id"] == identity_key(fakes.TENANT) for p in people.values())
    assert people[GUEST_OID]["can_update_state"] is True
    assert people["oid-vic"]["can_update_state"] is False  # Viewer: reads, cannot save
    # People first, then groups.
    assert [p["type"] for p in adi.people()["people"]][-1] == "Group"


def test_a_people_list_that_cannot_be_read_falls_back_to_typed_names():
    _, fabric, adi = _lab()
    fabric.fail["list_workspace_principals"] = [fakes.fabric_error("denied", 403)]
    result = adi.people()
    assert result["people"] == []
    assert "Type the person's user principal name" in result["problem"]


def test_a_picked_guest_is_stored_by_tenant_and_object_id_and_found_as_me():
    store, fabric, adi = _lab()
    ops = _ops(adi)
    adi.assign(ops, principal=_person(adi, GUEST_OID))
    value = adi.state.records("decisions")[-1]["destination"]["value"]
    assert value["principal"] == {
        "tenant_id": identity_key(fakes.TENANT),
        "object_id": GUEST_OID,
        "type": "User",
        "name": "Alex Taylor",
        "upn": "alex_fabrikam.com#EXT#@contoso.onmicrosoft.com",
    }
    assert value["actor"] == "Alex Taylor (alex@fabrikam.com)"

    # The guest's token name is their home address, not the #EXT# UPN.
    guest = _as(store, fabric, "alex@fabrikam.com", GUEST_OID)
    assert set(_mine(guest)) == set(ops)
    # Renamed later: still the same identity, still their work.
    renamed = _as(store, fabric, "alex.t@fabrikam.com", GUEST_OID)
    assert set(_mine(renamed)) == set(ops)
    # Someone else with the assigned name is not the assignee.
    impostor = _as(store, fabric, "Alex Taylor (alex@fabrikam.com)", "oid-other")
    assert _mine(impostor) == []


def test_a_group_assignee_is_never_me():
    store, fabric, adi = _lab()
    ops = _ops(adi)
    adi.assign(ops, principal=_person(adi, "oid-team"))
    member = _as(store, fabric, "Migration team", "oid-team")
    assert _mine(member) == []
    filtered = adi.work_view(actor="Migration team")["operations"]
    assert {row["op_id"] for row in filtered} == set(ops)


def test_a_name_only_assignee_is_bound_when_they_connect_and_survives_a_rename():
    store, fabric, adi = _lab()
    ops = _ops(adi)
    adi.assign(ops, actor="ren@contoso.com")  # legacy or typed-in: a name only
    before = {op["op_id"]: op["fingerprint"] for op in adi.plan()["operations"]}

    ren = _as(store, fabric, "ren@contoso.com", "oid-ren")
    binding = [d for d in ren.state.records("decisions") if d["choice"] == "bind"]
    assert [b["source_key"] for b in binding] == ["assignee|ren@contoso.com"]
    assert binding[0]["destination"]["value"]["object_id"] == "oid-ren"
    assert any(e["kind"] == "assignee_bound" for e in ren.state.records("events"))
    assert set(_mine(ren)) == set(ops)
    # Binding changes no assignment, so no approval is voided.
    after = {op["op_id"]: op["fingerprint"] for op in ren.plan()["operations"]}
    assert after == before

    # Connecting again does not bind twice.
    _as(store, fabric, "ren@contoso.com", "oid-ren")
    assert (
        len(
            [
                d
                for d in store.load(adi.state.migration["migration_id"]).records(
                    "decisions"
                )
                if d["choice"] == "bind"
            ]
        )
        == 1
    )

    renamed = _as(store, fabric, "ren.k@contoso.com", "oid-ren")
    assert set(_mine(renamed)) == set(ops)
    # Once bound, the name alone no longer makes someone the assignee.
    other = _as(store, fabric, "ren@contoso.com", "oid-somebody-else")
    assert _mine(other) == []


def test_the_tasks_tab_picks_people_and_filters_by_identity():
    store, fabric, _ = _lab()
    fabric._actor, fabric.object_id = "alex@fabrikam.com", GUEST_OID
    widget = _stand_in()

    def factory(form):
        session, _ = fakes.make_session(store=store, fabric=fabric, fabric_assets=True)
        return session

    controller = _widget.MigrationController(widget, factory, lambda: [], lambda ws: [])
    controller.handle(
        {
            "action": "connect",
            "form": {"purview_account": fakes.ACCOUNT, "lakehouse_id": "lh"},
        }
    )
    controller.handle({"action": "plan"})
    people = {p["object_id"]: p for p in widget.tasks["people"]}
    assert people[GUEST_OID]["value"] == "Alex Taylor \u00b7 alex@fabrikam.com"
    assert people["oid-vic"]["can_update_state"] is False
    ops = [op["op_id"] for op in controller.rows][:3]

    controller.handle(
        {
            "action": "organize",
            "field": "assign",
            "op_ids": ops[:2],
            "actor": people[GUEST_OID]["value"],
        }
    )
    controller.handle(
        {"action": "organize", "field": "assign", "op_ids": ops[2:], "actor": "Vic"}
    )
    assert "can read the migration state but not save" in widget.status["message"]
    rows = {r["op_id"]: r for r in controller.rows}
    assert [rows[o]["assigned_to_me"] for o in ops] == [True, True, False]
    assert rows[ops[0]]["assigned_upn"] == "alex@fabrikam.com"
    assert (
        rows[ops[0]]["assignee_key"] == f"id:{identity_key(fakes.TENANT)}/{GUEST_OID}"
    )
    assert dict(widget.tasks["actors"]) == {
        f"id:{identity_key(fakes.TENANT)}/{GUEST_OID}": "Alex Taylor (alex@fabrikam.com)",
        f"id:{identity_key(fakes.TENANT)}/oid-vic": "Vic (vic@contoso.com)",
    }

    controller.handle(
        {
            "action": "organize",
            "field": "assign",
            "op_ids": ops[2:],
            "actor": "nobody@fabrikam.com",
        }
    )
    assert "not in the people list" in widget.status["message"]
    row = next(r for r in controller.rows if r["op_id"] == ops[2])
    assert row["assigned_principal"] is None
    assert row["assignee_key"] == "name:nobody@fabrikam.com"
