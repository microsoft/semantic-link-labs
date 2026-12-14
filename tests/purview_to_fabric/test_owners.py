"""Owners and experts are a names-only, reversible description projection."""

import pytest

from sempy_labs.migration._purview_to_fabric import _policy as policy
from sempy_labs.migration._purview_to_fabric._fabric import (
    DESCRIPTION_LIMIT,
    FabricOperationError,
    SemanticLinkFabricAdapter,
)
from tests.purview_to_fabric import fakes

DESC = f"item_description|{fakes.WS_SALES}/{fakes.ITEM_LH}"
OWNER = "11111111-2222-3333-4444-555555555555"


def _session(
    monkeypatch,
    description="Purview description",
    people=None,
    current="",
    profile=None,
    **options,
):
    entities = fakes.fabric_datamap_entities()
    asset = entities["g-lh-sales"]
    asset["attributes"]["description"] = description
    asset["contacts"] = (
        people
        if people is not None
        else {
            "Owner": [{"id": OWNER, "displayName": "Ana"}],
            "Expert": [{"id": "expert-id", "mail": "expert@contoso.com"}],
        }
    )
    monkeypatch.setattr(fakes, "fabric_datamap_entities", lambda: entities)
    fabric = fakes.FakeFabric()
    fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["description"] = current
    session, _ = fakes.make_session(fabric=fabric, fabric_assets=True, **options)
    session.connect()
    session.inventory()
    if profile:
        session.adopt_profile(profile)
    else:
        session.save_policy(
            {"mappings": {"concepts": {"owners": {"to": "description"}}}}
        )
    return session, fabric


def _description(session):
    return next(
        o for o in session.plan()["operations"] if o["op_id"].split("|g", 1)[0] == DESC
    )


@pytest.mark.parametrize("source", ["Purview description", ""])
def test_empty_destination_combines_description_and_names_and_undoes(
    monkeypatch, source
):
    session, fabric = _session(monkeypatch, description=source)
    op = _description(session)
    expected = (
        source + "\n\n" if source else ""
    ) + "Owners: Ana · Experts: expert@contoso.com"
    assert op["before"] == "" and op["after"] == expected
    assert "Policy Concepts > Owners and experts" in op["owners"]["reason"]
    session.approve([DESC])
    session.execute()
    assert fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["description"] == expected
    owners = next(
        r
        for r in session.closeout()["rows"]
        if r["name"] == "lh_sales" and r["field"] == "owner"
    )
    assert owners["outcome"] == "transformed"
    assert "description" in owners["note"]
    # A new plan must not append the same names again or lose their accounting.
    assert _description(session)["after"] == expected
    session.plan_undo([DESC])
    session.approve_undo()
    session.execute_undo()
    assert fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["description"] == ""


def test_existing_description_is_unchanged_and_owners_kept_even_with_overwrite(
    monkeypatch,
):
    session, fabric = _session(monkeypatch, current="Fabric curated")
    op = _description(session)
    assert op["after"] == "Purview description"
    assert op["owners"]["status"] == "kept" and "Existing" in op["owners"]["reason"]
    session.approve()
    session.execute()
    assert (
        fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["description"] == "Fabric curated"
    )
    owners = next(
        r
        for r in session.closeout()["rows"]
        if r["name"] == "lh_sales" and r["field"] == "owner"
    )
    assert owners["outcome"] == "kept" and "Existing" in owners["note"]
    session.decide(DESC, "overwrite", True)
    assert "Owners:" not in _description(session)["after"]


def test_unresolved_object_id_never_becomes_a_description(monkeypatch):
    session, fabric = _session(
        monkeypatch, description="", people={"Owner": [{"id": OWNER}]}
    )
    op = _description(session)
    assert op["after"] == "" and op["owners"]["status"] == "kept"
    assert "could not be resolved" in op["owners"]["reason"]
    session.approve()
    session.execute()
    assert fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["description"] == ""
    assert OWNER not in str(fabric.writes)
    owners = next(
        r
        for r in session.closeout()["rows"]
        if r["name"] == "lh_sales" and r["field"] == "owner"
    )
    assert owners["outcome"] == "kept" and "could not be resolved" in owners["note"]


def test_names_shorten_without_cutting_source_and_wait_when_none_fit(monkeypatch):
    people = {
        "Owner": [
            {"id": f"p{i}", "displayName": n}
            for i, n in enumerate(["Ana", "Ben", "Cal", "Dee", "Eve"])
        ]
    }
    source = "x" * (DESCRIPTION_LIMIT - len("\n\nOwners: Ana, Ben +3 more"))
    session, _ = _session(monkeypatch, description=source, people=people)
    op = _description(session)
    assert op["after"] == source + "\n\nOwners: Ana, Ben +3 more"
    assert len(op["after"]) == DESCRIPTION_LIMIT
    session, _ = _session(
        monkeypatch, description="x" * DESCRIPTION_LIMIT, people=people
    )
    op = _description(session)
    assert op["after"] == "x" * DESCRIPTION_LIMIT
    assert op["owners"]["status"] == "kept" and "do not fit" in op["owners"]["reason"]


@pytest.mark.parametrize(
    "profile,target",
    [
        ("microsoft-default", "defer"),
        ("conservative", "defer"),
        ("fast-lift-and-shift", "description"),
    ],
)
def test_profile_defaults_and_cleaning_do_not_duplicate_names(
    monkeypatch, profile, target
):
    assert policy.get_profile(profile)["mappings"]["concepts"]["owners"]["to"] == target
    session, _ = _session(monkeypatch, description="<b>Source</b>", profile=profile)
    op = _description(session)
    if target == "description":
        assert op["after"].endswith("\n\nOwners: Ana · Experts: expert@contoso.com")
        assert op["after"].count("Owners:") == 1
    else:
        assert "Owners:" not in op["after"]


def test_graph_names_use_existing_credential_path_and_fail_closed(monkeypatch):
    from types import SimpleNamespace
    from sempy_labs import _authentication

    monkeypatch.setattr(
        _authentication, "token_provider", SimpleNamespace(get=lambda: None)
    )
    adapter = SemanticLinkFabricAdapter()
    adapter.use_graph_credential(object(), "device code")
    calls = []

    def graph(request):
        calls.append(request)
        if "missing" in request:
            raise FabricOperationError("permission", "Forbidden")
        return {"displayName": "Ana", "userPrincipalName": "ana@contoso.com"}

    monkeypatch.setattr(adapter, "_graph_by_credential", graph)
    assert adapter.resolve_people([OWNER, "missing"]) == [
        {"id": OWNER, "displayName": "Ana", "userPrincipalName": "ana@contoso.com"}
    ]
    assert all("$select=id,displayName,userPrincipalName,mail" in c for c in calls)


def test_cleaning_preserves_the_owners_suffix_without_duplicate_or_truncation(
    monkeypatch,
):
    from sempy_labs.migration._purview_to_fabric._mappings import transform_value

    session, _ = _session(monkeypatch, description="<b>Source</b>")
    op = _description(session)
    cleaned = transform_value(op, {"transform": "clean", "truncate": True})
    assert cleaned == "Source\n\nOwners: Ana · Experts: expert@contoso.com"
    session.decide(DESC, "value", cleaned)
    assert _description(session)["after"] == cleaned


def test_graph_display_name_is_preferred_and_upn_is_the_fallback(monkeypatch):
    looked_up = []

    def resolve(self, identities):
        looked_up.extend(identities)
        return [{"id": OWNER, "displayName": "Resolved Ana"}]

    monkeypatch.setattr(fakes.FakeFabric, "resolve_people", resolve)
    session, _ = _session(
        monkeypatch, people={"Owner": [{"id": OWNER, "mail": "ana@contoso.com"}]}
    )
    assert _description(session)["after"].endswith("Owners: Resolved Ana")
    assert OWNER in looked_up
    monkeypatch.setattr(
        fakes.FakeFabric,
        "resolve_people",
        lambda self, ids: [{"id": OWNER, "userPrincipalName": "ana@contoso.com"}],
    )
    session, _ = _session(monkeypatch, people={"Owner": [{"id": OWNER}]})
    assert _description(session)["after"].endswith("Owners: ana@contoso.com")


def test_skipping_owners_only_does_not_write_and_is_excluded_at_closeout(monkeypatch):
    session, fabric = _session(monkeypatch, description="")
    session.save_policy({"mappings": {"concepts": {"owners": {"to": "ignore"}}}})
    op = _description(session)
    assert op["after"] == "" and op["owners"]["status"] == "excluded"
    session.approve()
    session.execute()
    assert fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["description"] == ""
    owners = next(
        r
        for r in session.closeout()["rows"]
        if r["name"] == "lh_sales" and r["field"] == "owner"
    )
    assert owners["outcome"] == "intentionally_excluded"


def test_new_domain_description_can_include_its_owners(monkeypatch):
    session, _ = _session(
        monkeypatch,
        extra_domains=[
            {
                "id": "owned-domain",
                "name": "Owned",
                "description": "Domain text",
                "contacts": {"Owner": [{"id": OWNER, "displayName": "Ana"}]},
            }
        ],
    )
    op = next(
        o
        for o in session.plan()["operations"]
        if o["kind"] == "create_domain" and o["source_label"] == "Owned"
    )
    assert op["after"]["description"] == "Domain text\n\nOwners: Ana"
    assert op["owners"]["status"] == "description"


def test_new_mirror_projects_only_its_database_owners_not_table_owners(monkeypatch):
    entities = fakes.landing_entities()
    entities["g-sales-db"]["contacts"] = {
        "Owner": [{"id": OWNER, "displayName": "Ana"}]
    }
    entities["g-customers"]["contacts"] = {
        "Expert": [{"id": "table-expert", "displayName": "Not on database"}]
    }
    monkeypatch.setattr(fakes, "landing_entities", lambda: entities)
    session, _ = _session(monkeypatch, landing_assets=True)
    op = next(
        o
        for o in session.plan()["operations"]
        if o["op_id"].startswith("mirror_description|azuresqldatabase|")
    )
    assert op["after"] == "Sales OLTP database\n\nOwners: Ana"


def test_written_graph_names_remain_transformed_after_reopen_without_graph(monkeypatch):
    monkeypatch.setattr(
        fakes.FakeFabric,
        "resolve_people",
        lambda self, identities: [{"id": OWNER, "displayName": "Resolved Ana"}],
    )
    session, fabric = _session(monkeypatch, people={"Owner": [{"id": OWNER}]})
    session.approve([DESC])
    session.execute()
    monkeypatch.setattr(fakes.FakeFabric, "resolve_people", lambda self, identities: [])
    reopened, _ = fakes.make_session(
        store=session.store, fabric=fabric, fabric_assets=True
    )
    reopened.connect()
    reopened.inventory()
    op = _description(reopened)
    assert op["after"] == "Purview description\n\nOwners: Resolved Ana"
    owners = next(
        r
        for r in reopened.closeout()["rows"]
        if r["name"] == "lh_sales" and r["field"] == "owner"
    )
    assert owners["outcome"] == "transformed"


@pytest.mark.parametrize(
    "people,expected",
    [
        (
            {"Expert": [{"id": OWNER, "displayName": "Chen Li"}]},
            "Experts: Chen Li",
        ),
        (
            {
                "Owner": [
                    {"id": OWNER, "displayName": "Ana Ruiz"},
                    {"id": OWNER, "displayName": "Ana Ruiz"},
                ],
                "owners": [{"id": OWNER, "displayName": "Ana Ruiz"}],
                "Expert": [
                    {"id": OWNER, "displayName": "Ana Ruiz"},
                    {"id": "expert-id", "displayName": "Chen Li"},
                ],
            },
            "Owners: Ana Ruiz · Experts: Ana Ruiz, Chen Li",
        ),
    ],
)
def test_contact_roles_stay_distinct_and_membership_is_deduplicated(
    monkeypatch, people, expected
):
    session, _ = _session(monkeypatch, description="", people=people)
    assert _description(session)["after"] == expected


@pytest.mark.parametrize(
    "identity,supplied,resolved,expected",
    [
        ("ana@contoso.com", {"displayName": "Ana Ruiz"}, {}, "Ana Ruiz"),
        (
            OWNER,
            {"displayName": "Supplied Ana"},
            {"displayName": "Graph Ana"},
            "Graph Ana",
        ),
        (
            OWNER,
            {"displayName": "Supplied Ana"},
            {"userPrincipalName": "graph@contoso.com"},
            "Supplied Ana",
        ),
        (
            OWNER,
            {"email": "supplied@contoso.com"},
            {"userPrincipalName": "graph@contoso.com"},
            "graph@contoso.com",
        ),
    ],
)
def test_display_names_precede_upn_email_and_email_identity_fallback(
    monkeypatch, identity, supplied, resolved, expected
):
    monkeypatch.setattr(
        fakes.FakeFabric,
        "resolve_people",
        lambda self, identities: [dict(resolved, id=identity)] if resolved else [],
    )
    session, _ = _session(
        monkeypatch,
        description="",
        people={"Owner": [dict(supplied, id=identity)]},
    )
    assert _description(session)["after"] == "Owners: " + expected


def test_shortening_counts_omitted_members_per_role_without_dropping_a_role(
    monkeypatch,
):
    people = {
        "Owner": [
            {"id": f"o{i}", "displayName": name}
            for i, name in enumerate(["Ana", "Ben", "Cal"])
        ],
        "Expert": [
            {"id": f"e{i}", "displayName": name}
            for i, name in enumerate(["Chen", "Dee", "Eve"])
        ],
    }
    line = "Owners: Ana +2 more · Experts: Chen +2 more"
    source = "x" * (DESCRIPTION_LIMIT - len("\n\n" + line))
    session, _ = _session(monkeypatch, description=source, people=people)
    assert _description(session)["after"] == source + "\n\n" + line
    session, _ = _session(monkeypatch, description=source + "x", people=people)
    op = _description(session)
    assert op["after"] == source + "x"
    assert op["owners"]["status"] == "kept" and "do not fit" in op["owners"]["reason"]


def test_unresolved_expert_keeps_all_names_later_instead_of_writing_partial_roles(
    monkeypatch,
):
    session, _ = _session(
        monkeypatch,
        description="",
        people={
            "Owner": [{"id": OWNER, "displayName": "Ana Ruiz"}],
            "Expert": [{"id": "unresolved-expert"}],
        },
    )
    op = _description(session)
    assert op["after"] == "" and op["owners"]["status"] == "kept"
