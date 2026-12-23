"""At a glance: what each Purview object becomes in Fabric and where (Worklist tiers,
deferrals, curation outcomes, the picker's starting point, objects and concepts)."""

from sempy_labs.migration._purview_to_fabric import _destinations as destinations
from sempy_labs.migration._purview_to_fabric import _glance as glance
from tests.purview_to_fabric import happy_path
from tests.purview_to_fabric.test_decide import _controller
from tests.purview_to_fabric.test_landing import SQL, START, _prepare_sql, _session

DB_DESCRIPTION = (
    "mirror_description|azuresqldatabase|contoso-sales.database.windows.net|salesdb"
)
DB_LABEL = "mirror_label|azuresqldatabase|contoso-sales.database.windows.net|salesdb"
DB_TAGS = "mirror_tags|azuresqldatabase|contoso-sales.database.windows.net|salesdb"


def _rows(widget):
    return widget.decide["worklist"]["rows"]


def test_the_worklist_leads_with_confident_decisions_then_impact():
    controller, widget, _ = happy_path.controller()
    rows = _rows(widget)
    order = [glance.TIER_ORDER[r["tier"]] for r in rows]
    assert order == sorted(order) and order[0] == 0
    high = [r for r in rows if r["tier"] == "high"]
    # Where things land first, then what they need, then what is kept for later.
    kinds = [r["type"] for r in high]
    assert (
        kinds.index("defer") > max(i for i, k in enumerate(kinds) if k != "defer") - 1
    )
    assert high[0]["title"] == "Sales" and high[0]["where"][-1]["n"] == "lh_sales"
    tiers = {t[0]: t[3] for t in widget.decide["worklist"]["tiers"]}
    assert tiers["high"] == len(high) and tiers["guided"] == 1


def test_every_row_says_what_becomes_what_and_where():
    controller, widget, _ = happy_path.controller()
    for row in _rows(widget):
        assert row["from"]["name"] and row["to"]["name"], row["id"]
    sales = next(
        r for r in _rows(widget) if r["type"] == "dest" and r["label"] == "Sales"
    )
    assert sales["to"]["name"] == "4 shortcuts, 1 mirrored database"
    assert [p["k"] for p in sales["where"]] == ["domain", "workspace", "lakehouse"]
    # A single object is named for itself, not for the server it is on.
    assert any(r["title"] == "SalesDB" for r in _rows(widget))


def test_a_big_low_confidence_decision_is_not_buried():
    def row(i, tier, count):
        return {
            "id": f"r{i}",
            "label": f"r{i}",
            "tier": tier,
            "count": count,
            "type": "group",
        }

    rows = [row(i, "high", 3) for i in range(6)] + [row(9, "low", 5644)]
    glance.order_rows(rows)
    assert rows[-1]["id"] == "r9"  # tier order keeps it with the Low decisions ...
    big = glance.biggest(rows, 8000)  # ... and the Worklist points to it
    assert big["id"] == "r9" and big["share"] == 71 and big["tier"] == "low"
    assert glance.biggest(rows[-3:], 8000) is None  # already in first view
    small = [row(i, "high", 3) for i in range(6)] + [row(9, "low", 40)]
    assert glance.biggest(small, 100) is None


def test_keeping_a_concept_for_later_has_no_plan_effect():
    controller, widget, _ = happy_path.controller()
    before = {r["op_id"]: r["fingerprint"] for r in controller.rows}
    revision = widget.plan["revision"]
    left = widget.decide["worklist"]["left"]
    controller.handle({"action": "concept_defer", "kind": "glossary_terms"})
    row = next(r for r in _rows(widget) if r["id"] == "defer.glossary_terms")
    assert row["done"] and row["deferred"]["by"]
    # A concept kept for later is never a question, so the count is unchanged.
    assert widget.decide["worklist"]["left"] == left
    assert widget.plan["revision"] == revision
    assert {r["op_id"]: r["fingerprint"] for r in controller.rows} == before
    controller.handle(
        {"action": "concept_defer", "kind": "glossary_terms", "value": False}
    )
    assert not next(r for r in _rows(widget) if r["id"] == "defer.glossary_terms")[
        "done"
    ]
    assert widget.decide["worklist"]["left"] == left


def test_only_concepts_fabric_cannot_receive_yet_become_decisions():
    # Collections, policies and OKRs are kept with no decision; never Worklist rows.
    controller, widget, *_ = _controller()
    kinds = {r["kind"] for r in _rows(widget) if r["type"] == "defer"}
    assert kinds and kinds <= set(glance.CONCEPT_BY_KIND)
    assert not any(
        "Collection" in str(r.get("label")) or "polic" in str(r.get("label")).lower()
        for r in _rows(widget)
    )


def test_glossary_terms_are_shown_per_glossary_with_their_configuration():
    controller, widget, _ = happy_path.controller()
    row = next(r for r in _rows(widget) if r["id"] == "defer.glossary_terms")
    assert [(s["name"], s["count"]) for s in row["sections"]] == [
        ("Business glossary", 8)
    ]
    customer = next(
        c for c in row["sections"][0]["concepts"] if c["name"] == "Customer"
    )
    assert customer["definition"].startswith("A person or company")
    assert (
        customer["status"] == "Approved" and "Abbreviation: CUST" in customer["extra"]
    )
    assert "assets" not in customer  # the concept's own configuration only


def test_a_shared_company_prefix_never_makes_a_match():
    sources = ["contoso-sales", "contoso-finance", "contoso-marketing"]
    names = ["Contoso Sales", "Contoso Finance", "Contoso Supply Chain"]
    ignore = destinations.shared_tokens(sources, names + names)
    assert ignore == {"contoso"}
    domains = [{"id": n, "name": n} for n in names]
    workspaces = [{"id": n, "name": n, "domainId": n, "role": "Admin"} for n in names]
    noisy = destinations.recommend(["contoso-marketing"], domains, workspaces)
    assert noisy["workspace"] is not None  # matched on 'contoso' alone
    clean = destinations.recommend(
        ["contoso-marketing"], domains, workspaces, ignore=ignore
    )
    assert clean["workspace"] is None and clean["domain"] is None
    sales = destinations.recommend(
        ["contoso-sales"], domains, workspaces, ignore=ignore
    )
    assert sales["workspace"]["name"] == "Contoso Sales"
    assert destinations.shared_tokens(sources[:2], names) == frozenset()


def test_a_new_mirror_carries_the_database_description_and_label():
    controller, widget, _ = happy_path.controller()
    ops = {r["op_id"]: r for r in controller.rows}
    mirror = next(
        r
        for r in controller.rows
        if r["kind"] == "create_mirror" and "salesdb" in r["op_id"]
    )
    for op_id in (DB_DESCRIPTION, DB_LABEL):
        op = controller._ctx.ops[op_id]
        assert op["depends_on"] == [mirror["op_id"]]
        assert op["destination"]["item_id"] == {"op": mirror["op_id"]}
    # Its native tags too, with their definitions: no second approval once it exists.
    tags = controller._ctx.ops[DB_TAGS]
    assert tags["after"] == {"tags": ["certified"]}
    assert tags["depends_on"] == sorted([mirror["op_id"], "tag|certified"])
    assert tags["destination"]["item_id"] == {"op": mirror["op_id"]}
    assert ops[DB_DESCRIPTION]["after"] == "The sales system of record."
    row = next(r for r in _rows(widget) if r.get("title") == "SalesDB")
    item = row["items"][0]
    assert item["n"] == "SalesDB" and item["j"] == "mirrored_database"
    outcomes = dict((c, o) for c, o in item["c"])
    assert outcomes["desc"] == outcomes["label"] == outcomes["tag"] == "go"
    travel = {(c, o): n for c, o, n, _ in row["travel"]}
    # Table descriptions stay preserved; they never roll up to the database (AC-26.4).
    assert travel[("desc", "go")] == 1 and travel[("desc", "kept")] == 3


def test_the_mirror_description_is_written_once_the_mirror_exists():
    session, fabric, _ = _session()
    _prepare_sql(session)
    desc = SQL.replace("mirror|", "mirror_description|")
    plan = session.plan()
    op = next(o for o in plan["operations"] if o["op_id"] == desc)
    assert op["after"] == "Sales OLTP database" and op["before"] == ""
    session.approve([SQL, START, desc])
    session.execute()
    session.execute()
    item = session.state.get("tasks", SQL)["result"]["id"]
    assert session.state.get("tasks", desc)["status"] == "applied"
    workspace = op["destination"]["workspace_id"]
    assert fabric.get_item(workspace, item)["description"] == "Sales OLTP database"


def _tagged_database(monkeypatch):
    from tests.purview_to_fabric import fakes

    original = fakes.landing_entities

    def tagged():
        entities = original()
        entities["g-sales-db"]["labels"] = ["oltp"]
        return entities

    monkeypatch.setattr(fakes, "landing_entities", tagged)


def test_a_new_mirror_gets_its_database_tags_in_the_same_run(monkeypatch):
    _tagged_database(monkeypatch)
    session, fabric, _ = _session()
    _prepare_sql(session)
    tags = SQL.replace("mirror|", "mirror_tags|")
    plan = session.plan()
    op = next(o for o in plan["operations"] if o["op_id"] == tags)
    assert op["after"] == {"tags": ["oltp"]} and op["status"] == "ready"
    session.approve([SQL, START, "tag|oltp", tags])
    session.execute()
    session.execute()
    assert session.state.get("tasks", tags)["status"] == "applied"
    item = session.state.get("tasks", SQL)["result"]["id"]
    workspace = op["destination"]["workspace_id"]
    names = [t["displayName"] for t in fabric.get_item(workspace, item)["tags"]]
    assert names == ["oltp"]
    # Once the mirror exists it is the database's landed item: nothing is planned twice.
    again = session.plan()["operations"]
    assert not any(
        o["kind"] == "apply_item_tags"
        and "data_map:asset:g-sales-db" in o["source_keys"]
        and o["status"] not in ("applied", "noop")
        for o in again
    )


def test_the_picker_starts_at_the_recommendation():
    controller, widget, _ = happy_path.controller()
    gid = next(
        r["gid"] for r in _rows(widget) if r["type"] == "dest" and r["label"] == "Sales"
    )
    controller.handle(
        {"action": "dest_pick", "gid": gid, "start": True, "hint": "Sales"}
    )
    pick = widget.dest_pick
    assert pick["rec"]["confidence"] == "high"
    assert [p["n"] for p in pick["where_rec"]] == ["Sales", "Sales", "lh_sales"]
    assert pick["selected"]["from"] == "recommended"
    assert pick["items"]["workspace_id"] == pick["selected"]["workspace"]["id"]
    sandbox = next(w for w in pick["workspaces"] if w["name"] == "Sales Sandbox")
    assert sandbox["writable"] is False and sandbox["role"] == "Viewer"


def test_objects_show_their_curation_and_concepts_their_configuration():
    controller, widget, _ = happy_path.controller()
    controller.handle({"action": "objects", "mode": "objects", "curation": "term"})
    page = widget.objects
    assert page["rows_total"] and all(
        any(c[0] == "term" for c in r["cur"]) for r in page["rows"]
    )
    customers = next(r for r in page["rows"] if r["name"] == "customers")
    assert customers["becomes"]["i"] == "shortcut"
    assert ("term", "later") in {(c[0], c[1]) for c in customers["cur"]}
    controller.handle(
        {"action": "objects", "mode": "concepts", "ckind": "glossary_terms"}
    )
    concepts = widget.objects["rows"]
    assert len(concepts) == 8 and all(
        c["fabric"]["name"] == "Kept for later" for c in concepts
    )
    controller.handle({"action": "concept_defer", "kind": "glossary_terms"})
    controller.handle({"action": "objects", "mode": "concepts", "ckind": ""})
    rows = widget.objects["rows"]
    assert {c["fabric"]["name"] for c in rows if c["kind"] == "glossary_terms"} == {
        "Kept for later"
    }
    sales = next(c for c in rows if c["name"] == "Sales")
    assert sales["fabric"]["how"] == "exists"


def test_the_detail_starts_with_the_object_and_its_curation():
    controller, widget, _ = happy_path.controller()
    controller.handle(
        {"action": "detail", "op_id": "shortcut|data_map:asset:h-customers"}
    )
    obj = widget.detail["object"]
    assert obj["name"] == "customers" and obj["coll"] == "Sales"
    rows = {c[0]: c for c in obj["curation"]}
    assert rows["term"][2] == ["Customer"] and rows["term"][4] == "later"
    assert rows["desc"][4] == "kept"  # a shortcut has no description in Fabric


def test_agents_read_each_object_with_where_it_lands_and_its_curation():
    from sempy_labs.migration._purview_to_fabric._agent import PurviewToFabricSession

    controller, widget, _ = happy_path.controller()
    gid = next(
        r["gid"] for r in _rows(widget) if r["type"] == "dest" and r["label"] == "Sales"
    )
    controller.handle({"action": "dest_pick", "gid": gid, "start": True})
    controller.handle(
        {"action": "dest_set", "gid": gid, "value": widget.dest_pick["rec"]["value"]}
    )
    agent = PurviewToFabricSession(controller.session)
    rows = {r["name"]: r for r in agent.query("object_map", limit=100)["rows"]}
    db = rows["SalesDB"]
    assert (
        db["becomes"] == "Mirrored database"
        and db["location_path"] == "Sales \u203a Sales"
    )
    assert db["desc_outcome"] == db["label_outcome"] == "go"
    customers = rows["customers"]
    assert customers["location_path"] == "Sales \u203a Sales \u203a lh_sales"
    assert customers["term_outcome"] == "later" and customers["desc_outcome"] == "kept"
    model = agent.read_models()["object_map"]
    assert len(model) == len(rows) and set(model[0]) >= {
        "location_path",
        "curation_json",
    }


def test_the_objects_export_lists_each_object_with_where_it_lands():
    import csv
    import io

    controller, widget, _ = happy_path.controller()
    gid = next(
        r["gid"] for r in _rows(widget) if r["type"] == "dest" and r["label"] == "Sales"
    )
    controller.handle({"action": "dest_pick", "gid": gid, "start": True})
    controller.handle(
        {"action": "dest_set", "gid": gid, "value": widget.dest_pick["rec"]["value"]}
    )
    controller.handle({"action": "export", "view": "objects"})
    assert (
        widget.export["name"] == "purview-to-fabric-objects.csv"
        and widget.export["total"] == 1
    )
    rows = {r["name"]: r for r in csv.DictReader(io.StringIO(widget.export["data"]))}
    assert rows["orders"]["becomes"] == "OneLake shortcut"
    assert rows["orders"]["location_path"] == "Sales \u203a Sales \u203a lh_sales"
    controller.handle({"action": "export"})
    ops = list(csv.DictReader(io.StringIO(widget.export["data"])))
    assert list(ops[0])[:3] == ["source_label", "source", "source_qn"]


def test_the_picker_flags_a_listing_only_when_catalog_search_failed(monkeypatch):
    import sempy_labs._helper_functions as helpers
    from sempy_labs.migration._purview_to_fabric._fabric import (
        SemanticLinkFabricAdapter,
    )

    def failing(**_):
        raise RuntimeError("429 Too Many Requests")

    adapter = SemanticLinkFabricAdapter()
    monkeypatch.setattr(helpers, "_base_api", failing)
    monkeypatch.setattr(adapter, "list_workspace_items", lambda ws: [])
    assert adapter.search_catalog("", workspace_id="ws")["fallback"] is True

    controller, widget, _ = happy_path.controller()
    gid = next(
        r["gid"] for r in _rows(widget) if r["type"] == "dest" and r["label"] == "Sales"
    )
    controller.handle({"action": "dest_pick", "gid": gid, "start": True})
    workspace = widget.dest_pick["selected"]["workspace"]["id"]
    pick = {"action": "dest_pick", "gid": gid, "workspace_id": workspace}
    # A plain listing (no catalog in this adapter) is not a failure.
    controller.handle(pick)
    assert widget.dest_pick["items"]["fallback"] is False
    fabric = controller.session.fabric
    listing = fabric.search_catalog
    monkeypatch.setattr(
        fabric, "search_catalog", lambda *a, **k: dict(listing(*a, **k), fallback=True)
    )
    controller.handle(pick)
    assert widget.dest_pick["items"]["fallback"] is True


def test_glossaries_this_migration_uses_come_first():
    from types import SimpleNamespace

    from sempy_labs.migration._purview_to_fabric._glance_ui import GlanceMixin

    def term(guid, name, glossary):
        return {
            "object_key": f"data_map:term:{guid}",
            "object_type": "term",
            "name": name,
            "payload": {"anchor": {"glossaryGuid": glossary}},
        }

    objects = [
        {
            "object_key": "data_map:glossary:big",
            "object_type": "glossary",
            "name": "Enterprise",
        },
        {
            "object_key": "data_map:glossary:ours",
            "object_type": "glossary",
            "name": "Retail",
        },
        {
            "object_key": "data_map:asset:orders",
            "object_type": "asset",
            "name": "orders",
        },
        *(term(f"e{i}", f"E{i}", "big") for i in range(5)),
        term("r1", "Basket", "ours"),
        term("r2", "Customer", "ours"),
    ]
    used = {
        "relation": "has_term",
        "from_key": "data_map:asset:orders",
        "to_key": "data_map:term:r2",
    }
    index = glance.CurationIndex(objects, [used])
    me = SimpleNamespace(_concept_deferrals=lambda: {}, _mapped_concepts=set)
    row = GlanceMixin._defer_rows(me, index)[0]
    sections = row["sections"]
    assert [s["name"] for s in sections] == ["Retail", "Enterprise"]
    # The term in use leads its glossary.
    assert [c["name"] for c in sections[0]["concepts"]] == ["Customer", "Basket"]


def test_a_group_with_every_item_waiting_is_not_an_open_destination_decision():
    """Live run 1221: collections whose sources were all moved to Later stayed open as
    "Where should Commercial land?" with 0 changes, and held completion below 100%."""

    controller, widget, _ = happy_path.controller()
    sales = next(
        r for r in _rows(widget) if r["type"] == "dest" and r["label"] == "Sales"
    )
    for row in controller.rows:
        if row.get("destination_group") == sales["gid"]:
            row["queue"] = "hidden"
    rows = controller._worklist()["rows"]
    assert not [r for r in rows if r["type"] == "dest" and r["gid"] == sales["gid"]]
    assert all(r["count"] for r in rows if r["type"] == "dest")


def test_a_group_whose_changes_all_ran_is_not_an_open_destination_decision():
    """Live round 4: the destination of a mirror that was already applied stayed an
    open decision ("1 open decision · 0 changes need you") and held Verify's gate."""

    controller, widget, _ = happy_path.controller()
    sales = next(
        r for r in _rows(widget) if r["type"] == "dest" and r["label"] == "Sales"
    )
    left = controller._worklist()["left"]
    for row in controller.rows:
        if row.get("destination_group") == sales["gid"]:
            row["outcome"] = "applied"
    worklist = controller._worklist()
    assert not [
        r for r in worklist["rows"] if r["type"] == "dest" and r["gid"] == sales["gid"]
    ]
    assert worklist["left"] == left - 1


def test_a_lakehouse_whose_create_ran_is_no_longer_shown_as_new():
    """Live round 4: a lakehouse the migration had already created still read
    "new · planned" in the inspector and the destination rows."""

    controller, widget, _ = happy_path.controller()
    sales = next(
        r for r in _rows(widget) if r["type"] == "dest" and r["label"] == "Sales"
    )
    rec = sales["rec"]
    controller.handle(
        {
            "action": "dest_set",
            "gid": sales["gid"],
            "value": {
                "workspace": {"id": rec["workspace"]["id"], "name": "Sales"},
                "lakehouse": {"new": {"name": "lh_sales_landing"}},
            },
        }
    )
    controller.handle({"action": "plan"})

    def entry():
        group = next(g for g in controller._dest_groups() if g["gid"] == sales["gid"])
        return group["entry"]

    assert entry()["lakehouse_new"] is True
    create = next(
        r
        for r in controller.rows
        if r["kind"] == "create_lakehouse" and r["destination_group"] == sales["gid"]
    )
    shortcut = next(
        r
        for r in controller.rows
        if r["kind"] == "create_shortcut" and r["destination_group"] == sales["gid"]
    )

    def becomes():
        where = controller._becomes([shortcut], {}, {})["where"]
        return next(p for p in where if p["k"] == "lakehouse")

    assert becomes()["new"] is True
    create["outcome"] = "applied"
    assert entry() == dict(entry(), lakehouse="lh_sales_landing", lakehouse_new=False)
    assert becomes() == {"k": "lakehouse", "n": "lh_sales_landing", "new": False}


def test_a_shortcut_into_a_created_lakehouse_names_it_as_existing():
    """Live round 4: once its lakehouse was created, a shortcut still read "Files/x in
    a lakehouse this plan creates" in Requests and Run > Results."""

    from sempy_labs.migration._purview_to_fabric._widget import _operation_rows

    create = {
        "op_id": "lakehouse|new|g",
        "kind": "create_lakehouse",
        "title": "Create lakehouse 'lh_landing'",
        "fingerprint": "f1",
        "destination": {"workspace_id": "ws", "name": "lh_landing"},
    }
    shortcut = {
        "op_id": "shortcut|x",
        "kind": "create_shortcut",
        "title": "Shortcut to 'web_events'",
        "fingerprint": "f2",
        "destination_label": "Files/web_events in a lakehouse this plan creates",
        "destination": {
            "workspace_id": "ws",
            "lakehouse_id": {"op": create["op_id"]},
            "path": "Files",
            "name": "web_events",
        },
    }

    def label(tasks):
        rows = _operation_rows([create, shortcut], tasks, {})
        return next(r for r in rows if r["op_id"] == "shortcut|x")["destination_label"]

    assert label({}) == "Files/web_events in a lakehouse this plan creates"
    applied = {create["op_id"]: {"status": "applied", "outcomes": [{}]}}
    assert label(applied) == "Files/web_events in lakehouse 'lh_landing'"
