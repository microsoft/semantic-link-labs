"""Regressions for response shapes and layouts observed against a live tenant.

The shapes are sanitized copies of real Purview and Fabric responses; names and
IDs are synthetic.
"""

from types import SimpleNamespace

import pytest

from sempy_labs.migration._purview_to_fabric._coverage import outcome_for
from sempy_labs.migration._purview_to_fabric._fabric import (
    SemanticLinkFabricAdapter,
    Unverifiable,
    classify_fabric_error,
)
from sempy_labs.migration._purview_to_fabric._landing import mirror_location
from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore
from tests.purview_to_fabric import fakes

WS = "aaaaaaaa-1111-0000-0000-000000000001"
ITEM = "aaaaaaaa-2222-0000-0000-000000000001"
LABEL = "aaaaaaaa-3333-0000-0000-000000000001"


def _fabric_api(monkeypatch, responses):
    import sempy_labs._helper_functions as helpers

    def fake_base_api(request, **kwargs):
        payload = responses[request]
        if isinstance(payload, Exception):
            raise payload
        if kwargs.get("uses_pagination"):
            return [payload]
        return SimpleNamespace(json=lambda: payload)

    monkeypatch.setattr(helpers, "_base_api", fake_base_api)
    return SemanticLinkFabricAdapter()


# Fabric -------------------------------------------------------------------------------------
def test_an_item_read_without_tags_has_no_tags_and_its_label_is_read(monkeypatch):
    # Items - Get Item omits "tags" (and "folderId") when none are set.
    adapter = _fabric_api(
        monkeypatch,
        {
            f"/v1/workspaces/{WS}/items/{ITEM}": {
                "id": ITEM,
                "type": "Lakehouse",
                "displayName": "SalesLakehouse",
                "description": "",
                "workspaceId": WS,
                "logicalId": None,
                "sensitivityLabel": {"id": LABEL},
            }
        },
    )
    assert adapter.get_item(WS, ITEM)["tags"] == []
    assert adapter.get_item_label(WS, ITEM) == LABEL


def test_a_domain_default_label_is_read_and_absent_means_none(monkeypatch):
    # Live: Domains - Get Domain omits "defaultLabelId" when no default label is set.
    domain = "aaaaaaaa-4444-0000-0000-000000000002"
    adapter = _fabric_api(
        monkeypatch,
        {
            f"/v1/admin/domains/{domain}": {"id": domain, "displayName": "Finance"},
            f"/v1/admin/domains/{domain}-l": {"id": domain, "defaultLabelId": LABEL},
            f"/v1/admin/domains/{domain}-e": {
                "id": domain,
                "defaultLabelId": "00000000-0000-0000-0000-000000000000",
            },
            f"/v1/admin/domains/{domain}-x": {"errorCode": "DomainNotFound"},
        },
    )
    assert adapter.get_domain_default_label(domain) is None
    assert adapter.get_domain_default_label(f"{domain}-l") == LABEL
    assert adapter.get_domain_default_label(f"{domain}-e") is None
    with pytest.raises(Unverifiable):
        adapter.get_domain_default_label(f"{domain}-x")


def test_a_workspace_in_no_domain_is_read_as_having_none(monkeypatch):
    other = "aaaaaaaa-1111-0000-0000-000000000002"
    domain = "aaaaaaaa-4444-0000-0000-000000000001"
    adapter = _fabric_api(
        monkeypatch,
        {
            f"/v1/admin/workspaces/{WS}": {
                "id": WS,
                "name": "PV2Fab Test - Commercial",
                "state": "Active",
                "type": "Workspace",
                "tags": [],
            },
            f"/v1/admin/workspaces/{other}": {
                "id": other,
                "name": "Enterprise Insights",
                "type": "Workspace",
                "domainId": domain,
            },
            "/v1/admin/workspaces/unexpected": {"value": []},
        },
    )
    assert adapter.get_workspace_domain(WS) is None
    assert adapter.get_workspace_domain(other) == domain
    with pytest.raises(Unverifiable):
        adapter.get_workspace_domain("unexpected")


def test_a_viewer_sees_its_view_only_workspaces_and_cannot_write_them(monkeypatch):
    # List Workspaces returns every workspace with a role (Viewer included); the
    # roles filter returns those the identity can write to.
    finance, demo = WS, "aaaaaaaa-1111-0000-0000-000000000003"
    every = {
        "value": [
            {"id": finance, "displayName": "Contoso Finance", "type": "Workspace"},
            {"id": demo, "displayName": "PV2Fab Demo", "type": "Workspace"},
        ]
    }
    adapter = _fabric_api(
        monkeypatch,
        {
            "/v1/workspaces": every,
            "/v1/workspaces?roles=Admin,Member,Contributor": {
                "value": [{"id": demo, "displayName": "PV2Fab Demo"}]
            },
        },
    )
    listed = {w["name"]: w["role"] for w in adapter.list_workspaces_detailed()}
    assert listed == {"Contoso Finance": "Viewer", "PV2Fab Demo": "Contributor"}
    assert adapter.workspace_roles() == {finance: "read", demo: "write"}


# Purview ------------------------------------------------------------------------------------
def _inventoried(**options):
    session, http = fakes.make_session(
        store=MemoryStateStore(), fabric_assets=True, live_shapes=True, **options
    )
    session.connect()
    snapshot = session.inventory()
    return session, http, snapshot


def _extraction(session, snapshot, entity):
    return next(
        e
        for e in session.state.records(
            "extractions", snapshot_id=snapshot["snapshot_id"]
        )
        if e["entity"] == entity
    )


def _objects(session, snapshot):
    return session.state.records("source_objects", snapshot_id=snapshot["snapshot_id"])


def test_readable_unified_catalog_scopes_are_read_when_others_are_denied():
    # Live: /businessdomains (the probe) answered 403 while /policies answered 200.
    session, http, snapshot = _inventoried(uc_policies_only=True)
    assert _extraction(session, snapshot, "policies")["status"] == "extracted"
    for entity in (
        "governance_domains",
        "glossary_terms",
        "data_products",
        "objectives",
    ):
        assert _extraction(session, snapshot, entity)["status"] == "denied"
    assert session.coverage()["visibility"]["complete"] is False
    assert http.mutating_calls() == []


def test_objectives_are_named_by_their_definition():
    # Live: an objective has "definition" and no "name".
    session, http = fakes.make_session(store=MemoryStateStore(), live_shapes=True)
    fakes.patch_route(
        http,
        "GET",
        "/objectives",
        lambda p: {
            "value": [
                {"id": "okr-1", "definition": "Reduce downtime by 15%", "domain": "d"}
            ]
        },
    )
    session.connect()
    snapshot = session.inventory()
    okr = next(
        o for o in _objects(session, snapshot) if o["object_type"] == "objective"
    )
    assert okr["name"] == "Reduce downtime by 15%"


def test_data_asset_relationships_ask_only_the_kinds_the_spec_names():  # AC-04.8
    session, http, snapshot = _inventoried()
    kinds = {
        c["params"].get("entityType")
        for c in http.calls
        if "/dataAssets/" in c["url"] and c["url"].endswith("/relationships")
    }
    assert kinds == {"DATAPRODUCT", "TERM"}
    assert _extraction(session, snapshot, "data_asset_relationships")["status"] == (
        "extracted"
    )


def test_a_rejected_relationship_read_is_a_failure_not_an_empty_answer():
    session, http = fakes.make_session(
        store=MemoryStateStore(), fabric_assets=True, live_shapes=True
    )
    request = http.request

    def reject_terms(method, url, params=None, **kwargs):
        if (
            url.endswith("/relationships")
            and (params or {}).get("entityType") == "TERM"
        ):
            http.calls.append({"method": method, "url": url, "params": params})
            return fakes.FakeResponse(
                400, {"error": {"code": "DataCatalogInvalidEntity"}}
            )
        return request(method, url, params=params, **kwargs)

    http.request = reject_terms
    session.connect()
    snapshot = session.inventory()
    extraction = _extraction(session, snapshot, "data_asset_relationships")
    assert extraction["status"] == "partial"
    assert "failed" in extraction["detail"]
    # The refused kind is named (PV2FAB 3.13.15).
    assert "refused the relationship kind TERM" in extraction["detail"]
    assert session.coverage()["visibility"]["complete"] is False


def test_a_relationship_read_that_finds_no_asset_is_unverified_not_empty():
    session, http = fakes.make_session(
        store=MemoryStateStore(), fabric_assets=True, live_shapes=True
    )
    request = http.request

    def not_found(method, url, params=None, **kwargs):
        if url.endswith("/relationships"):
            http.calls.append({"method": method, "url": url, "params": params})
            return fakes.FakeResponse(404, {"error": {"code": "NotFound"}})
        return request(method, url, params=params, **kwargs)

    http.request = not_found
    session.connect()
    snapshot = session.inventory()
    extraction = _extraction(session, snapshot, "data_asset_relationships")
    assert extraction["status"] == "partial"
    assert "found no data asset (unverified" in extraction["detail"]


def test_glossary_objects_are_counted_once_with_their_categories():
    session, http, snapshot = _inventoried()
    objects = _objects(session, snapshot)
    by_type = {}
    for obj in objects:
        by_type.setdefault(obj["object_type"], []).append(obj)
    assert [o["name"] for o in by_type["glossary_category"]] == ["Finance"]
    assert not any(
        str(o.get("source_type") or "").startswith("AtlasGlossary") for o in objects
    )
    assert sorted(o["name"] for o in by_type["glossary_term"]) == ["Margin", "Revenue"]
    hydrated = [
        g for c in http.calls if "/entity/bulk" in c["url"] for g in c["params"]["guid"]
    ]
    assert (
        "t-revenue" not in hydrated
    )  # the glossary search hit is not hydrated as an asset


def test_unused_builtin_classifications_are_not_counted():
    session, _, snapshot = _inventoried()
    names = {
        o["name"]
        for o in _objects(session, snapshot)
        if o["object_type"] == "classification"
    }
    # Built-ins are kept only when an asset uses them; custom ones always.
    assert "MICROSOFT.PERSONAL.NAME" in names and "CONTOSO.CUSTOMER_ID" in names
    assert "MICROSOFT.GOVERNMENT.CYPRUS.TAX.IDENTIFICATION.NUMBER" not in names
    detail = _extraction(session, snapshot, "data_map_type_definitions")["detail"]
    assert "1 built-in classification definition(s)" in detail


def test_builtin_classifications_are_all_kept_when_assets_were_not_fully_read():
    session, _, snapshot = _inventoried(fail_bulk=True)
    names = {
        o["name"]
        for o in _objects(session, snapshot)
        if o["object_type"] == "classification"
    }
    assert "MICROSOFT.GOVERNMENT.CYPRUS.TAX.IDENTIFICATION.NUMBER" in names


def test_builtin_classification_rule():
    from sempy_labs.migration._purview_to_fabric._purview import (
        is_builtin_classification,
    )

    assert is_builtin_classification(
        {
            "name": "MICROSOFT.GOVERNMENT.CYPRUS.TAX.IDENTIFICATION.NUMBER",
            "createdBy": "admin",
        }
    )
    assert not is_builtin_classification({"name": "CONTOSO.PART_NUMBER"})


def test_lineage_processes_and_blob_accounts_have_their_own_outcomes():
    session, _, snapshot = _inventoried()
    objects = {o["source_id"]: o for o in _objects(session, snapshot)}
    process = objects["g-process"]
    assert process["object_type"] == "lineage_process"
    assert outcome_for(process)["disposition"] == "Preserve/defer"
    assert outcome_for(objects["g-account"])["source"] == "Azure Blob Storage"
    capabilities = {c["capability"] for c in session.coverage()["by_capability"]}
    assert {"Lineage processes", "Glossary categories (Data Map)"} <= capabilities


def test_fabric_items_scanned_as_processes_are_matched_like_other_items(monkeypatch):
    # Live: Purview scans Fabric notebooks, pipelines and Spark job definitions as
    # Process subtypes (with inputs/outputs) whose qualified name is the item URL.
    notebook_id = "44444444-0000-0000-0000-0000000000a1"
    url = f"https://app.fabric.microsoft.com/groups/{fakes.WS_SALES}/synapsenotebooks/{notebook_id}"
    shapes = fakes.live_shape_entities

    def with_notebook():
        entities = shapes()
        notebook = fakes._entity(
            "g-notebook", "fabric_synapse_notebook", "NB_Sales", url
        )
        notebook["attributes"].update(
            {"description": "Prepares sales.", "inputs": [], "outputs": []}
        )
        entities["g-notebook"] = notebook
        return entities

    monkeypatch.setattr(fakes, "live_shape_entities", with_notebook)
    fabric = fakes.FakeFabric()
    fabric.items[fakes.WS_SALES].append(
        {
            "id": notebook_id,
            "type": "Notebook",
            "displayName": "NB_Sales",
            "description": "",
            "tags": [],
        }
    )
    session, _ = fakes.make_session(
        fabric=fabric, store=MemoryStateStore(), fabric_assets=True, live_shapes=True
    )
    session.connect()
    snapshot = session.inventory()
    objects = {o["source_id"]: o for o in _objects(session, snapshot)}
    assert objects["g-notebook"]["object_type"] == "asset"
    assert outcome_for(objects["g-notebook"])["disposition"] == "Execute"
    assert objects["g-process"]["object_type"] == "lineage_process"
    assert [
        op["status"]
        for op in session.plan()["operations"]
        if op["kind"] == "set_item_description" and notebook_id in op["op_id"]
    ] == ["ready"]


# Landing ------------------------------------------------------------------------------------
@pytest.mark.parametrize(
    "layout,qualified_path,expected",
    [
        (
            "db_container",
            ["dbs", "orders", "colls", "order_events"],
            ("orders", "", "order_events"),
        ),
        (
            "db_schema_table",
            ["databases", "SALES_DW", "schemas", "PUBLIC", "tables", "DEMAND_FORECAST"],
            ("SALES_DW", "PUBLIC", "DEMAND_FORECAST"),
        ),
        ("schema_table", ["ERP", "SCM", "SUPPLIERS"], ("ERP", "SCM", "SUPPLIERS")),
        ("schema_table", ["FIN", "GL_BALANCES"], (None, "FIN", "GL_BALANCES")),
        ("db_schema_table", ["SalesDb", "dbo", "Orders"], ("SalesDb", "dbo", "Orders")),
        # SQL Server names carry the instance: mssql://host/MSSQLSERVER/db/schema/table.
        (
            "instance_db_schema_table",
            ["MSSQLSERVER", "SalesOLTP", "dbo", "Orders"],
            ("SalesOLTP", "dbo", "Orders"),
        ),
        (
            "instance_db_schema_table",
            ["SalesOLTP", "dbo", "Orders"],
            ("SalesOLTP", "dbo", "Orders"),
        ),
    ],
)
def test_mirror_locations_follow_purview_qualified_name_layouts(
    layout, qualified_path, expected
):
    assert mirror_location(layout, qualified_path) == expected


def _plan_ops(session):
    return {op["op_id"]: op for op in session.plan()["operations"]}


def _session_with(monkeypatch, extra, fabric=None):
    shapes = fakes.live_shape_entities

    def entities():
        found = shapes()
        found.update(extra)
        return found

    monkeypatch.setattr(fakes, "live_shape_entities", entities)
    session, _ = fakes.make_session(
        fabric=fabric or fakes.FakeFabric(),
        store=MemoryStateStore(),
        fabric_assets=True,
        live_shapes=True,
    )
    session.connect()
    session.inventory()
    return session


def test_a_sql_server_database_is_mirrored_with_its_tables_not_its_instance(
    monkeypatch,
):
    root = "mssql://sql01.contoso.local/MSSQLSERVER/SalesOLTP"
    session = _session_with(
        monkeypatch,
        {
            "g-sqlsrv-db": fakes._entity("g-sqlsrv-db", "mssql_db", "SalesOLTP", root),
            "g-sqlsrv-t": fakes._entity(
                "g-sqlsrv-t", "mssql_table", "Orders", f"{root}/dbo/Orders"
            ),
        },
    )
    mirrors = [
        op
        for op in session.plan()["operations"]
        if op["kind"] == "create_mirror" and "sql01" in op["op_id"]
    ]
    assert [op["title"] for op in mirrors] == ["Mirror 'SalesOLTP' (SQL Server)"]
    assert set(mirrors[0]["source_keys"]) == {
        "data_map:asset:g-sqlsrv-db",
        "data_map:asset:g-sqlsrv-t",
    }
    assert mirrors[0]["after"] == {"tables": ["dbo.Orders"]}


def test_a_unity_catalog_external_table_gets_a_storage_shortcut_on_an_approved_path(
    monkeypatch,
):
    metastore = "databricks://11111111-1111-1111-1111-111111111111"
    external = fakes._entity(
        "g-uc-ext",
        "databricks_table",
        "raw_events",
        f"{metastore}/catalogs/ops/schemas/iot/tables/raw_events",
    )
    external["attributes"].update(
        {"tableType": "EXTERNAL", "dataSourceFormat": "PARQUET"}
    )
    managed = fakes._entity(
        "g-uc-managed",
        "databricks_table",
        "orders",
        f"{metastore}/catalogs/ops/schemas/iot/tables/orders",
    )
    managed["attributes"]["tableType"] = "MANAGED"
    session = _session_with(
        monkeypatch, {"g-uc-ext": external, "g-uc-managed": managed}
    )
    ops = _plan_ops(session)
    shortcut = ops["shortcut|data_map:asset:g-uc-ext"]
    assert shortcut["kind"] == "create_shortcut"
    # No path is inferred from the metastore: the customer approves it.
    assert shortcut["status"] == "needs_decision"
    assert "storage_path" in {i["aspect"] for i in shortcut["inputs"]}
    assert "shortcut|data_map:asset:g-uc-managed" not in ops
    assert ops["guided|data_map:asset:g-uc-managed"]["kind"] == "guided_landing"


def test_a_unity_catalog_catalog_reuses_its_existing_mirrored_catalog(monkeypatch):
    item = "44444444-0000-0000-0000-0000000000c1"
    fabric = fakes.FakeFabric()
    fabric.items[fakes.WS_SALES].append(
        {
            "id": item,
            "type": "MirroredAzureDatabricksCatalog",
            "displayName": "Sales catalog",
            "description": "",
            "tags": [],
        }
    )
    fabric.list_databricks_catalogs = lambda: [
        {
            "id": item,
            "displayName": "Sales catalog",
            "workspaceId": fakes.WS_SALES,
            "catalogName": "PV2FAB_Sales",
        }
    ]
    metastore = "databricks://11111111-1111-1111-1111-111111111111"
    session = _session_with(
        monkeypatch,
        {
            "g-uc-sales": fakes._entity(
                "g-uc-sales",
                "databricks_catalog",
                "pv2fab_sales",
                f"{metastore}/catalogs/pv2fab_sales",
            ),
            "g-uc-ops": fakes._entity(
                "g-uc-ops",
                "databricks_catalog",
                "pv2fab_ops",
                f"{metastore}/catalogs/pv2fab_ops",
            ),
        },
        fabric,
    )
    ops = _plan_ops(session)
    reuse = ops["mirror|uc_catalog|data_map:asset:g-uc-sales"]
    assert (reuse["kind"], reuse["status"]) == ("reuse_mirror", "ready")
    assert reuse["destination"] == {"workspace_id": fakes.WS_SALES, "item_id": item}
    assert "guided|data_map:asset:g-uc-sales" not in ops
    assert ops["guided|data_map:asset:g-uc-ops"]["kind"] == "guided_landing"
    session.approve([reuse["op_id"]])
    session.execute()
    assert session.state.get("tasks", reuse["op_id"])["status"] == "applied"
    assert _plan_ops(session)[reuse["op_id"]]["status"] == "applied"
    undo = session.plan_undo([reuse["op_id"]])["operations"]
    # Someone else's catalog: undo keeps it and never deletes it.
    assert [(op["kind"], op["status"]) for op in undo] == [("keep", "noop")]
    assert any(i["id"] == item for i in fabric.items[fakes.WS_SALES])


def test_mirrors_are_named_by_their_database():
    session, _, _ = _inventoried()
    titles = {
        op["title"]
        for op in session.plan()["operations"]
        if op["kind"] == "create_mirror"
    }
    assert "Mirror 'orders' (Azure Cosmos DB for SQL API)" in titles
    assert "Mirror 'SALES_DW' (Snowflake)" in titles
    assert "Mirror 'ERP' (Oracle)" in titles


def test_only_the_deepest_storage_paths_get_shortcuts():
    session, _, _ = _inventoried()
    ops = _plan_ops(session)
    shortcuts = {k for k in ops if k.startswith("shortcut|")}
    assert "shortcut|data_map:asset:g-adls-path" in shortcuts
    assert "shortcut|data_map:asset:g-adls-rs" in shortcuts
    # The account root, the service root and the filesystem above the paths are left out.
    for parent in ("g-account", "g-adls-svc", "g-adls-fs"):
        assert f"shortcut|data_map:asset:{parent}" not in shortcuts
    resource_set = ops["shortcut|data_map:asset:g-adls-rs"]
    assert any("fixed folder '/telemetry/raw'" in w for w in resource_set["warnings"])


def test_a_tag_differing_only_in_separators_needs_an_explicit_choice():
    # Purview tag names cannot contain spaces; Fabric has "Finance Certified".
    fabric = fakes.FakeFabric()
    fabric.tags = [
        t for t in fabric.tags if t["displayName"].casefold() != "finance-certified"
    ]
    fabric.tags.append(
        {
            "id": "aaaaaaaa-5555-0000-0000-000000000001",
            "displayName": "Finance Certified",
            "scope": {"type": "Tenant"},
        }
    )
    session, _ = fakes.make_session(fabric=fabric, fabric_assets=True)
    session.connect()
    session.inventory()
    op = _plan_ops(session)["tag|finance-certified"]
    assert op["status"] == "needs_decision"
    assert {c["value"] for c in op["choices"]} == {
        "aaaaaaaa-5555-0000-0000-000000000001",
        "create",
    }
    session.decide(op["op_id"], "reuse", "aaaaaaaa-5555-0000-0000-000000000001")
    assert _plan_ops(session)["tag|finance-certified"]["kind"] == "reuse_tag"
    session.decide(op["op_id"], "reuse", "create")
    created = _plan_ops(session)["tag|finance-certified"]
    assert created["kind"] == "create_tag" and created["status"] == "ready"


TAG = "aaaaaaaa-6666-0000-0000-000000000001"
OTHER_WS = "aaaaaaaa-1111-0000-0000-000000000003"


def _workspaces(*entries):
    return {"workspaces": [dict(e, state="Active", type="Workspace") for e in entries]}


def test_tag_uses_are_read_from_each_workspace_item_list(monkeypatch):
    # Admin item lists carry no tags at all; List Items returns them when applied.
    adapter = _fabric_api(
        monkeypatch,
        {
            "/v1/admin/workspaces": _workspaces(
                {"id": WS, "name": "PV2Fab Test - Commercial", "tags": []}
            ),
            f"/v1/workspaces/{WS}/items": {
                "value": [
                    {
                        "id": ITEM,
                        "displayName": "SalesLakehouse",
                        "tags": [{"id": TAG, "displayName": "Gold_Dataset"}],
                    },
                    {
                        "id": "aaaaaaaa-2222-0000-0000-000000000002",
                        "displayName": "MarketingLakehouse",
                    },
                ]
            },
        },
    )
    uses = adapter.list_tag_assignments([TAG])
    assert uses[TAG] == [
        {"workspace_id": WS, "item_id": ITEM, "name": "SalesLakehouse"}
    ]


def test_tag_uses_are_unknown_when_a_workspace_cannot_be_read(monkeypatch):
    import sempy_labs.admin as admin

    def scan_refused(workspace):
        raise RuntimeError("401 Unauthorized: not a Fabric administrator")

    monkeypatch.setattr(admin, "scan_workspaces", scan_refused)
    adapter = _fabric_api(
        monkeypatch,
        {
            "/v1/admin/workspaces": _workspaces(
                {"id": WS, "name": "PV2Fab Test - Commercial"},
                {"id": OTHER_WS, "name": "Someone's workspace"},
            ),
            f"/v1/workspaces/{WS}/items": {"value": []},
            f"/v1/workspaces/{OTHER_WS}/items": RuntimeError(
                "401 Unauthorized: User is not authorized"
            ),
        },
    )
    with pytest.raises(Unverifiable, match="1 workspace"):
        adapter.list_tag_assignments([TAG])


def _scanned_other_workspace(monkeypatch, scanned_items, listed_ids):
    import sempy_labs.admin as admin
    from sempy_labs.migration._purview_to_fabric import _fabric

    monkeypatch.setattr(_fabric, "_ADMIN_ITEMS", {})
    monkeypatch.setattr(
        admin,
        "scan_workspaces",
        lambda workspace: {
            "workspaces": [
                {"id": OTHER_WS.upper(), "Lakehouse": scanned_items, "reports": []}
            ]
        },
    )
    return _fabric_api(
        monkeypatch,
        {
            "/v1/admin/workspaces": _workspaces(
                {"id": WS, "name": "PV2Fab Test - Commercial"},
                {"id": OTHER_WS, "name": "Someone's workspace"},
            ),
            f"/v1/workspaces/{WS}/items": {"value": []},
            f"/v1/workspaces/{OTHER_WS}/items": RuntimeError(
                "401 Unauthorized: User is not authorized"
            ),
            "/v1/admin/items": {
                "itemEntities": [{"id": i, "workspaceId": OTHER_WS} for i in listed_ids]
            },
        },
    )


def test_a_fabric_admin_establishes_tag_uses_in_unreadable_workspaces_by_scanning(
    monkeypatch,
):
    # Live: the admin metadata scan lists each item's tag IDs, matching List Items.
    used = "aaaaaaaa-2222-0000-0000-000000000009"
    untagged = "aaaaaaaa-2222-0000-0000-000000000008"
    adapter = _scanned_other_workspace(
        monkeypatch,
        [{"id": used, "name": "Their lakehouse", "tags": [TAG]}, {"id": untagged}],
        [used, untagged],
    )
    assert adapter.list_tag_assignments([TAG])[TAG] == [
        {"workspace_id": OTHER_WS, "item_id": used, "name": "Their lakehouse"}
    ]


def test_a_scan_missing_an_item_leaves_the_tag_use_unknown(monkeypatch):
    adapter = _scanned_other_workspace(
        monkeypatch,
        [{"id": "aaaaaaaa-2222-0000-0000-000000000009"}],
        [
            "aaaaaaaa-2222-0000-0000-000000000009",
            "aaaaaaaa-2222-0000-0000-00000000000a",
        ],
    )
    with pytest.raises(Unverifiable, match="Someone's workspace"):
        adapter.list_tag_assignments([TAG])


def test_workspace_level_tags_count_as_uses(monkeypatch):
    adapter = _fabric_api(
        monkeypatch,
        {
            "/v1/admin/workspaces": _workspaces(
                {"id": WS, "name": "Sales", "tags": [{"id": TAG}]}
            ),
            f"/v1/workspaces/{WS}/items": {"value": []},
        },
    )
    assert adapter.list_tag_assignments([TAG])[TAG][0]["item_id"] is None


# Reconciled writes and undo ------------------------------------------------------------------
LH_TAGS = f"item_tags|{fakes.WS_SALES}/{fakes.ITEM_LH}"


def _protected_label_error():
    # Live: Get Item / Get Definition of an item under a protected default label.
    exc = RuntimeError(
        '403 {"errorCode":"ItemHasProtectedLabel","message":"Requested item has a protected label"}'
    )
    exc.status_code = 403
    return classify_fabric_error(exc, False)


def test_a_protected_item_is_reported_as_protected_not_empty_or_a_crash():
    error = _protected_label_error()
    assert error.kind == "denied"
    assert "protected sensitivity label" in error.detail
    fabric = fakes.FakeFabric()
    fabric.fail["get_item"] = [_protected_label_error for _ in range(50)]
    session, _ = fakes.make_session(
        fabric=fabric, store=MemoryStateStore(), fabric_assets=True
    )
    session.connect()
    session.inventory()
    plan = session.plan()
    match = next(m for m in plan["matches"] if m["name"] == "lh_sales")
    assert match["status"] == "unverified"
    assert "protected sensitivity label" in match["detail"]
    assert not [
        o
        for o in plan["operations"]
        if fakes.ITEM_LH in o["op_id"] and o["status"] == "ready"
    ]


def test_an_item_type_the_item_api_refuses_is_not_reported_as_a_permission_problem():
    # Live: Get Item of a Power BI dashboard answers 403 FeatureNotAvailable.
    def refused():
        exc = RuntimeError(
            '403 {"errorCode":"FeatureNotAvailable","message":"The feature is not available"}'
        )
        exc.status_code = 403
        return classify_fabric_error(exc, False)

    assert refused().kind == "unsupported"
    fabric = fakes.FakeFabric()
    fabric.fail["get_item"] = [refused for _ in range(50)]
    session, _ = fakes.make_session(
        fabric=fabric, store=MemoryStateStore(), fabric_assets=True
    )
    session.connect()
    session.inventory()
    match = next(m for m in session.plan()["matches"] if m["name"] == "lh_sales")
    assert match["status"] == "unverified"
    assert "does not support this item type" in match["detail"]
    assert "denied" not in match["detail"]


def _uncertain_tag_write():
    fabric = fakes.FakeFabric()
    fabric.tags.append(
        {"id": "t-old", "displayName": "Old", "scope": {"type": "Tenant"}}
    )
    fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["tags"] = [
        {"id": "t-old", "displayName": "Old"}
    ]
    # Live: SLL's apply_tags POST succeeded, then its success message failed to print.
    # The adapter classifies that non-HTTP failure of a write as an uncertain outcome.
    error = classify_fabric_error(
        UnicodeEncodeError("charmap", "x", 0, 1, "undefined"), True
    )
    assert error.kind == "uncertain"
    fabric.fail["apply_tags_after"] = [error]
    session, _ = fakes.make_session(
        fabric=fabric, store=MemoryStateStore(), fabric_assets=True
    )
    session.connect()
    session.inventory()
    session.approve()
    first = session.execute()
    assert LH_TAGS in first["uncertain"]
    writes = len(fabric.writes)
    second = session.execute()
    assert (
        LH_TAGS in second["applied"] and len(fabric.writes) == writes
    )  # reconciled, not retried
    return session, fabric


def test_a_reconciled_tag_write_records_what_it_added_and_is_undone():
    session, fabric = _uncertain_tag_write()
    task = session.state.get("tasks", LH_TAGS)
    assert task["outcomes"][-1]["detail"].startswith("Reconciled")
    assert (
        "t-old" not in task["result"]["applied_tags"] and task["result"]["applied_tags"]
    )
    undo = {op["reverses"]: op for op in session.plan_undo([LH_TAGS])["operations"]}
    assert undo[LH_TAGS]["status"] == "ready"
    session.approve_undo()
    session.execute_undo()
    assert fabric._item(fakes.WS_SALES, fakes.ITEM_LH)["tags"] == [
        {"id": "t-old", "displayName": "Old"}
    ]


def test_a_tag_result_without_its_additions_blocks_undo_instead_of_skipping_it():
    session, fabric = _uncertain_tag_write()
    task = session.state.get("tasks", LH_TAGS)
    # A task recorded before additions were kept for reconciled writes.
    session.state.update("tasks", LH_TAGS, result={"id": task["result"]["id"]})
    undo = {op["reverses"]: op for op in session.plan_undo([LH_TAGS])["operations"]}
    assert undo[LH_TAGS]["status"] == "blocked"
    assert "remove the migration's tags manually" in " ".join(undo[LH_TAGS]["blockers"])


# Fabric notebook runtime ------------------------------------------------------------------------
_GET_TOKEN_500 = (
    "An error occurred while calling z:mssparkutils.credentials.getToken.\n: java.io.IOException: 500 "
    '{"code":"INTERNAL_ERROR","subCode":0,"message":"An internal error occurred.","httpStatusCode":500} '
    "[BEGIN_IMPULSE_EXCEPTION] [ImpulseErrorCode:Spark_System_TM_INTERNAL_ERROR]\n\tat com.microsoft.azure.trident"
)


def test_a_notebook_purview_token_failure_is_short_and_actionable(monkeypatch):
    import sys
    import types

    from sempy_labs.migration._purview_to_fabric import _auth
    from sempy_labs.migration._purview_to_fabric._auth import notebook_token_provider

    monkeypatch.setattr(_auth, "_NOTEBOOK_FAILURE", {})

    def get_token(audience):
        raise RuntimeError(_GET_TOKEN_500)

    stub = types.ModuleType("notebookutils")
    stub.credentials = SimpleNamespace(getToken=get_token)
    monkeypatch.setitem(sys.modules, "notebookutils", stub)
    with pytest.raises(RuntimeError) as raised:
        notebook_token_provider()()
    message = str(raised.value)
    assert "INTERNAL_ERROR" in message and "Key Vault" in message
    assert "java" not in message and len(message) < 400


def test_a_hanging_notebook_purview_token_is_bounded_and_asked_once(monkeypatch):
    """Seen live: the Purview audience can hang for more than 45 s before failing.

    The widget builds a new provider on every Connect, so the failure is remembered
    across providers: a second Connect right after the first answers at once
    (seen in Fabric: Connect stayed disabled for 15 s after a default-mode failure).
    """

    import sys
    import threading
    import time
    import types

    from sempy_labs.migration._purview_to_fabric import _auth
    from sempy_labs.migration._purview_to_fabric._auth import (
        PurviewTokenUnavailable,
        notebook_token_provider,
    )

    monkeypatch.setattr(_auth, "_NOTEBOOK_FAILURE", {})
    release, calls = threading.Event(), []

    def get_token(audience):
        calls.append(audience)
        release.wait(5)
        raise RuntimeError("USER_PBI_DEPENDENCYUSERERROR_NONRETRIABLE")

    stub = types.ModuleType("notebookutils")
    stub.credentials = SimpleNamespace(getToken=get_token)
    monkeypatch.setitem(sys.modules, "notebookutils", stub)
    now = [1000.0]
    started = time.monotonic()
    try:
        for _ in range(3):  # a new provider each time, as for each Connect
            with pytest.raises(PurviewTokenUnavailable) as raised:
                notebook_token_provider(timeout=0.2, clock=lambda: now[0])()
            assert "TimeoutError" in str(raised.value)
    finally:
        release.set()
    assert time.monotonic() - started < 2
    assert len(calls) == 1

    # The memory expires, so a later fix in the platform is picked up.
    stub.credentials = SimpleNamespace(getToken=lambda audience: "token")
    now[0] += _auth.NOTEBOOK_FAILURE_MEMORY_SECONDS + 1
    _auth._NOTEBOOK_FAILURE["worker"].join(5)
    assert notebook_token_provider(clock=lambda: now[0])() == "token"


class _FakeSpark:
    def __init__(self):
        self.sql_statements, self.saved = [], []

    def sql(self, statement):
        self.sql_statements.append(statement)

    def createDataFrame(self, rows, schema):
        spark = self

        class _Writer:
            def format(self, fmt):
                return self

            def mode(self, mode):
                self.mode_ = mode
                return self

            def save(self, path):
                spark.saved.append((path, self.mode_))

        return SimpleNamespace(write=_Writer())


def _lease_store(monkeypatch, existing):
    import sys
    import types

    import sempy_labs._helper_functions as helpers
    from sempy_labs.migration._purview_to_fabric._state import LakehouseStateStore

    spark = _FakeSpark()
    tables = set(existing)
    delta = types.ModuleType("delta")
    delta.tables = types.ModuleType("delta.tables")
    delta.tables.DeltaTable = SimpleNamespace(
        isDeltaTable=lambda s, path: path in tables
    )
    monkeypatch.setitem(sys.modules, "delta", delta)
    monkeypatch.setitem(sys.modules, "delta.tables", delta.tables)
    monkeypatch.setattr(helpers, "_pure_python_notebook", lambda: False)
    monkeypatch.setattr(helpers, "_create_spark_session", lambda: spark)
    store = object.__new__(LakehouseStateStore)
    store._lease_table_ready = False
    path = "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Tables/dbo/purview_migration_leases"
    store._path = lambda collection: path
    return store, spark, path


def test_an_existing_lease_table_is_used_without_ddl(monkeypatch):
    # Live: CREATE TABLE IF NOT EXISTS delta.`<path>` fails on an existing table in a
    # schema-enabled lakehouse (SCHEMA_NOT_FOUND), so every claim after the first failed.
    store, spark, path = _lease_store(
        monkeypatch,
        existing=[
            "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Tables/dbo/purview_migration_leases"
        ],
    )
    store._spark()
    store._spark()
    assert spark.sql_statements == [] and spark.saved == []


def test_a_missing_lease_table_is_created_once_without_ddl(monkeypatch):
    store, spark, path = _lease_store(monkeypatch, existing=[])
    store._spark()
    store._spark()
    assert spark.saved == [(path, "ignore")] and spark.sql_statements == []


@pytest.mark.parametrize(
    "asset_type,qualified_name,source",
    [
        # Fabric scan types embed other products' names (seen live: fabric_synapse_notebook).
        ("fabric_synapse_notebook", None, "Fabric"),
        ("fabric_synapse_warehouse", None, "Fabric"),
        ("fabric_data_factory_pipeline", None, "Fabric"),
        ("fabric_lakehouse_table", None, "Fabric"),
        ("powerbi_dataset", None, "Power BI"),
        (
            "powerbi_dataset",
            "https://app.fabric.microsoft.com/groups/w/datasets/d",
            "Power BI",
        ),
        # The qualified name's host decides, whatever the type is called.
        (
            "synapse_notebook",
            "https://app.fabric.microsoft.com/groups/w/synapsenotebooks/n",
            "Fabric",
        ),
        (
            "lakehouse_table",
            "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Tables/t",
            "Fabric",
        ),
        ("dataset", "https://app.powerbi.com/groups/w/datasets/d", "Power BI"),
        # Substrings of other vendors' type names no longer shadow them.
        ("databricks_lakehouse_monitor", None, "Azure Databricks Hive Metastore"),
        ("azure_cosmosdb_mongodb_collection", None, "MongoDB"),
        ("azure_cosmosdb_cassandra_table", None, "Cassandra"),
        ("azure_cosmosdb_sqlapi_collection", None, "Azure Cosmos DB for SQL API"),
        ("johannah_custom_type", None, "Custom Atlas entities or unrecognized source"),
        # Unchanged.
        (
            "azure_synapse_dedicated_sql_table",
            None,
            "Azure Dedicated SQL pool (formerly SQL DW)",
        ),
        (
            "azure_synapse_serverless_sql_table",
            None,
            "Azure Synapse Analytics (Workspace)",
        ),
        ("sap_hana_table", None, "SAP HANA"),
        ("sap_s4hana_table", None, "SAP S/4HANA"),
        (
            "azure_sql_table",
            "mssql://srv.database.windows.net/db/dbo/t",
            "Azure SQL Database",
        ),
        # Live Unity Catalog scan types; Hive Metastore objects sit in hive_metastore.
        (
            "databricks_catalog",
            "databricks://11111111-1111-1111-1111-111111111111/catalogs/sales",
            "Azure Databricks Unity Catalog",
        ),
        ("databricks_catalog", None, "Azure Databricks Unity Catalog"),
        (
            "databricks_table",
            "databricks://11111111-1111-1111-1111-111111111111/catalogs/sales/schemas/retail/tables/orders",
            "Azure Databricks Unity Catalog",
        ),
        (
            "databricks_table",
            "databricks://w/catalogs/hive_metastore/schemas/fin/tables/gl",
            "Azure Databricks Hive Metastore",
        ),
        (
            "azure_databricks_table",
            "databricks://adb-1.azuredatabricks.net/hive_metastore/default/sales",
            "Azure Databricks Hive Metastore",
        ),
    ],
)
def test_asset_types_are_not_shadowed_by_other_products_names(
    asset_type, qualified_name, source
):
    from sempy_labs.migration._purview_to_fabric._coverage import source_for_type

    assert source_for_type(asset_type, qualified_name) == source


# Notebook output (demo finding: one status line per state write pushed the widget away)
def test_state_writes_and_fabric_calls_print_nothing(monkeypatch, capsys, tmp_path):
    """State rows are appended straight to each table path, resolved once per store
    (seen live: resolving the lakehouse on every write cost 4-17 s per save)."""

    import sempy_labs._helper_functions as helpers
    from sempy_labs.migration._purview_to_fabric import _contract as contract
    from sempy_labs.migration._purview_to_fabric._state import LakehouseStateStore

    DeltaTable = pytest.importorskip("deltalake").DeltaTable

    def resolve(*_args, **_kwargs):
        raise AssertionError("a state write must not resolve the lakehouse again")

    monkeypatch.setattr(helpers, "resolve_workspace_name_and_id", resolve)
    monkeypatch.setattr(helpers, "resolve_lakehouse_name_and_id", resolve)
    monkeypatch.setattr(helpers, "_pure_python_notebook", lambda: True)
    store = object.__new__(LakehouseStateStore)
    store._path = lambda collection: str(tmp_path / f"purview_migration_{collection}")
    state = contract.MigrationState()
    state.put(
        "migration",
        contract.make_migration(
            tenant_id="t",
            purview_account="p",
            workspace_id="ws",
            workspace_name="W",
            actor="a",
        ),
    )
    store.save(state)
    store.save(state)  # nothing pending: nothing written
    table = DeltaTable(str(tmp_path / "purview_migration_migration"))
    assert table.version() == 0
    rows = table.to_pyarrow_table().to_pylist()
    assert [r["record_id"] for r in rows] == [state.migration["record_id"]]
    assert rows[0]["revision"] == 1 and str(table.schema().fields[2].type) == (
        'PrimitiveType("long")'
    )

    def noisy_call():
        print("Tags applied to the item")
        return 7

    assert SemanticLinkFabricAdapter._call(noisy_call, write=True) == 7
    print("visible")
    assert capsys.readouterr().out == "visible\n"


def test_quiet_output_restores_stdout_when_threads_overlap():
    import sys
    import threading

    from sempy_labs.migration._purview_to_fabric._quiet import quiet_output

    original = sys.stdout
    inside = threading.Barrier(2)
    leave_first = threading.Event()

    def first():
        with quiet_output():
            inside.wait()
            leave_first.wait()

    def second():
        with quiet_output():
            inside.wait()
        leave_first.set()

    threads = [threading.Thread(target=first), threading.Thread(target=second)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    # Overlapping exits in the other order than the entries still restore stdout.
    assert sys.stdout is original


# People picker: Workspaces - List Workspace Role Assignments -------------------------------------
def test_workspace_role_assignments_become_assignable_people(monkeypatch):
    # Shapes as returned live (synthetic IDs); the guest's UPN is its #EXT# form.
    adapter = _fabric_api(
        monkeypatch,
        {
            f"/v1/workspaces/{WS}/roleAssignments": {
                "value": [
                    {
                        "id": "aaaaaaaa-5555-0000-0000-000000000001",
                        "principal": {
                            "id": "aaaaaaaa-5555-0000-0000-000000000001",
                            "displayName": "Morgan",
                            "type": "User",
                            "userDetails": {
                                "userPrincipalName": "morgan@contoso.onmicrosoft.com"
                            },
                        },
                        "role": "Admin",
                    },
                    {
                        "id": "aaaaaaaa-5555-0000-0000-000000000002",
                        "principal": {
                            "id": "aaaaaaaa-5555-0000-0000-000000000002",
                            "displayName": "Sam Lee",
                            "type": "User",
                            "userDetails": {
                                "userPrincipalName": "sam_fabrikam.com#EXT#@contoso.onmicrosoft.com"
                            },
                        },
                        "role": "Contributor",
                    },
                    {
                        "id": "aaaaaaaa-5555-0000-0000-000000000003",
                        "principal": {
                            "id": "aaaaaaaa-5555-0000-0000-000000000003",
                            "displayName": "Migration team",
                            "type": "Group",
                            "groupDetails": {"groupType": "SecurityGroup"},
                        },
                        "role": "Member",
                    },
                    {
                        "id": "aaaaaaaa-5555-0000-0000-000000000004",
                        "principal": {
                            "id": "aaaaaaaa-5555-0000-0000-000000000004",
                            "displayName": "pv2fab-automation",
                            "type": "ServicePrincipal",
                            "servicePrincipalDetails": {"aadAppId": "app-1"},
                        },
                        "role": "Viewer",
                    },
                ]
            }
        },
    )
    from sempy_labs.migration._purview_to_fabric._delegation import principal_label

    people = adapter.list_workspace_principals(WS)
    assert [(p["object_id"][-1], p["type"], p["role"]) for p in people] == [
        ("1", "User", "Admin"),
        ("2", "User", "Contributor"),
        ("3", "Group", "Member"),
        ("4", "ServicePrincipal", "Viewer"),
    ]
    assert [principal_label(p) for p in people] == [
        "Morgan (morgan@contoso.onmicrosoft.com)",
        "Sam Lee (sam@fabrikam.com)",
        "Migration team (group)",
        "pv2fab-automation (service principal)",
    ]


class _Expr:
    def __init__(self, text):
        self.text = text

    def _op(self, other, sign):
        return _Expr(f"({self.text} {sign} {getattr(other, 'text', repr(other))})")

    def __eq__(self, other):  # noqa: D105
        return self._op(other, "==")

    def __le__(self, other):
        return self._op(other, "<=")

    def __and__(self, other):
        return self._op(other, "&")

    def __or__(self, other):
        return self._op(other, "|")

    __hash__ = None


class _LeaseTable:
    """A Delta lease table driven only through the path-based merge API."""

    def __init__(self):
        self.rows, self.conditions = [], []

    def merge_one(self, lease, update_condition):
        self.conditions.append(update_condition.text)
        for row in self.rows:
            if (row["migration_id"], row["op_id"]) == (
                lease["migration_id"],
                lease["op_id"],
            ):
                if row["owner"] == lease["owner"] or (
                    row["expires_at"] <= lease["acquired_at"]
                ):
                    row.update(lease)
                return
        self.rows.append(dict(lease))


def _merge_lease_store(monkeypatch, fail=None):
    import sys
    import types

    store, spark, path = _lease_store(monkeypatch, existing=[])
    table = _LeaseTable()

    class _Merge:
        def __init__(self, source):
            self.source, self.update = source, None

        def whenMatchedUpdateAll(self, condition):
            self.update = condition
            return self

        def whenNotMatchedInsertAll(self):
            return self

        def execute(self):
            if fail is not None:
                raise fail
            table.merge_one(self.source.lease, self.update)

    class _Delta:
        def alias(self, name):
            return self

        def merge(self, source, on):
            return _Merge(source)

    delta = sys.modules["delta.tables"]
    delta.DeltaTable = SimpleNamespace(
        isDeltaTable=lambda s, p: True, forPath=lambda s, p: _Delta()
    )

    spark.createDataFrame = lambda rows, schema=None: SimpleNamespace(
        lease=rows[0], alias=lambda name: SimpleNamespace(lease=rows[0])
    )

    def matching(cond):
        return [
            SimpleNamespace(asDict=lambda r=r: dict(r))
            for r in table.rows
            if repr(r["op_id"]) in cond.text and repr(r["migration_id"]) in cond.text
        ]

    frame = SimpleNamespace(
        filter=lambda cond: SimpleNamespace(collect=lambda: matching(cond))
    )
    spark.read = SimpleNamespace(format=lambda f: SimpleNamespace(load=lambda p: frame))
    functions = types.ModuleType("pyspark.sql.functions")
    functions.col = _Expr
    functions.lit = lambda v: _Expr(repr(v))
    monkeypatch.setitem(sys.modules, "pyspark.sql.functions", functions)
    return store, spark, table


def test_a_second_person_claims_leases_without_spark_sql_or_the_metastore(monkeypatch):
    # Seen in Fabric: 'MERGE INTO delta.`<path>`' failed for a second person running the
    # same notebook (HiveException: Unable to fetch mwc token). Leases use the Delta
    # merge API on the table's path, with no SQL and no catalog.
    store, spark, table = _merge_lease_store(monkeypatch)
    assert store.claim("m", "op|1", "adi-session", "adi")["owner"] == "adi-session"
    assert store.claim("m", "op|1", "ren-session", "ren")["owner"] == "adi-session"
    taken = store.claim("m", "op|2", "ren-session", "ren")
    assert taken["owner"] == "ren-session" and taken["actor"] == "ren"
    assert spark.sql_statements == []
    assert all("t.owner == s.owner" in c and "<=" in c for c in table.conditions)


def test_a_lease_error_with_an_unreadable_java_side_is_plain_text(monkeypatch):
    from sempy_labs.migration._purview_to_fabric._state import LeaseUnavailableError

    class Py4JJavaError(Exception):
        def __str__(self):
            raise RuntimeError(
                "An error occurred while calling o8609.toString. Trace: "
                "java.lang.IllegalArgumentException: object is not an instance of "
                "declaring class"
            )

    store, spark, table = _merge_lease_store(monkeypatch, fail=Py4JJavaError())
    with pytest.raises(LeaseUnavailableError) as raised:
        store.claim("m", "op|1", "ren-session", "ren")
    assert str(raised.value) == (
        "The migration state could not be locked for this operation."
    )
    assert raised.value.technical == "Py4JJavaError: Py4JJavaError"


def test_java_traces_are_left_out_of_operation_details():
    from sempy_labs.migration._purview_to_fabric._redaction import plain_detail

    old = (
        "Exclusive execution cannot be established: org.apache.hadoop.hive.ql."
        "metadata.HiveException: MetaException(message:Unable to fetch mwc token)"
    )
    assert plain_detail(old) == (
        "Exclusive execution cannot be established (technical details are in the log)."
    )
    assert plain_detail("Applied.") == "Applied."


def test_file_names_become_shortcut_names_fabric_accepts_and_say_so():
    # Seen live: Fabric refused 'invoices.csv' (ShortcutNameValidationError: no '.').
    from sempy_labs.migration._purview_to_fabric._landing import (
        shortcut_name,
        valid_shortcut_name,
    )

    assert shortcut_name("invoices.csv", tables=False) == "invoices_csv"
    assert shortcut_name("a+b%c", tables=False) == "a_b_c"
    assert valid_shortcut_name("invoices.csv", tables=False)
    assert valid_shortcut_name("invoices_csv", tables=False) is None


def test_fabric_explains_a_refused_call_in_its_own_words():
    from sempy_labs.migration._purview_to_fabric._fabric import classify_fabric_error

    class FabricHTTPException(Exception):
        status_code = 400

        def __str__(self):
            return (
                "400 Bad Request for url: https://api.fabric.microsoft.com/v1/workspaces/"
                "w/items/l/shortcuts?shortcutConflictPolicy=Abort\nError: "
                '{"requestId":"r","errorCode":"ShortcutNameValidationError","moreDetails"'
                ':[{"errorCode":"InvalidInput","message":"Shortcut name cannot contain '
                'the following character(s): . %"}],"message":"The shortcut name is '
                'invalid.","isRetriable":false}'
            )

    error = classify_fabric_error(FabricHTTPException(), write=True)
    assert error.kind == "invalid" and error.detail == (
        "ShortcutNameValidationError: The shortcut name is invalid. (Shortcut name "
        "cannot contain the following character(s): . %)"
    )


def test_files_land_as_one_shortcut_to_their_folder(monkeypatch):
    # Seen live: Fabric refuses a shortcut whose target is a file ('Shortcut creation
    # currently is not allowed when the target is file').
    lake = "https://contosofin.dfs.core.windows.net/finance"
    entities = {
        "g-inv": fakes._entity(
            "g-inv",
            "azure_datalake_gen2_path",
            "invoices.csv",
            f"{lake}/invoices/invoices.csv",
        ),
        "g-pay": fakes._entity(
            "g-pay",
            "azure_datalake_gen2_path",
            "invoice_payments.csv",
            f"{lake}/invoices/invoice_payments.csv",
        ),
        "g-budgets": fakes._entity(
            "g-budgets", "azure_datalake_gen2_path", "budgets", f"{lake}/budgets"
        ),
    }
    entities["g-budgets"]["attributes"]["isFile"] = False
    session = _session_with(monkeypatch, entities)
    ops = _plan_ops(session)
    assert "shortcut|data_map:asset:g-inv" not in ops
    folder = ops["shortcut|data_map:asset:g-pay"]  # the first file keeps its decisions
    assert folder["title"].startswith("Shortcut to folder 'invoices'")
    assert set(folder["source_keys"]) == {
        "data_map:asset:g-inv",
        "data_map:asset:g-pay",
    }
    assert folder["destination"]["name"] == "invoices"
    assert next(iter(folder["destination"]["target"].values()))["subpath"] == (
        "/finance/invoices"
    )
    assert any(
        "cannot create a shortcut to a single file" in w
        and "invoice_payments.csv, invoices.csv" in w
        for w in folder["warnings"]
    )
    budgets = ops["shortcut|data_map:asset:g-budgets"]
    assert next(iter(budgets["destination"]["target"].values()))["subpath"] == (
        "/finance/budgets"
    )


def test_what_counts_as_a_single_file():
    from sempy_labs.migration._purview_to_fabric._landing import is_storage_file

    def asset(name, is_file=None, kind="azure_datalake_gen2_path"):
        attributes = {} if is_file is None else {"isFile": is_file}
        return {
            "qualified_name": f"https://a.dfs.core.windows.net/c/{name}",
            "source_type": kind,
            "payload": {"attributes": attributes},
        }

    assert is_storage_file(asset("x/invoices.csv"))
    assert not is_storage_file(asset("x/invoices.csv", is_file=False))
    assert is_storage_file(asset("x/README", is_file=True))
    assert not is_storage_file(asset("x/budgets"))
    assert not is_storage_file(
        asset("x/{N}.parquet", kind="azure_datalake_gen2_resource_set")
    )


def test_a_file_whose_folder_holds_other_shortcuts_is_blocked_not_widened(monkeypatch):
    lake = "https://contosofin.dfs.core.windows.net/finance"
    session = _session_with(
        monkeypatch,
        {
            "g-readme": fakes._entity(
                "g-readme",
                "azure_datalake_gen2_path",
                "readme.txt",
                f"{lake}/readme.txt",
            ),
            "g-budgets": fakes._entity(
                "g-budgets", "azure_datalake_gen2_path", "budgets", f"{lake}/budgets"
            ),
        },
    )
    ops = _plan_ops(session)
    readme = ops["shortcut|data_map:asset:g-readme"]
    assert readme["status"] == "blocked"
    assert any("would expose that data twice" in b for b in readme["blockers"])
    assert "shortcut|data_map:asset:g-budgets" in ops


def test_a_viewer_who_is_a_fabric_administrator_still_lists_who_can_write(monkeypatch):
    """Demo dry run: "Who can write is unknown" for Contoso Finance, whose role
    assignments Fabric lists only to Members and above; the hand-off author is a
    Viewer there and a Fabric administrator."""

    from sempy_labs.migration._purview_to_fabric._fabric import FabricOperationError

    adapter = _fabric_api(
        monkeypatch,
        {
            f"/v1/workspaces/{WS}/roleAssignments": FabricOperationError(
                "denied", "Forbidden", 403
            ),
            f"/v1/admin/workspaces/{WS}/users": {
                "accessDetails": [
                    {
                        "principal": {
                            "id": "oid-ren",
                            "displayName": "Ren Tanaka",
                            "type": "User",
                            "userDetails": {"userPrincipalName": "ren@contoso.com"},
                        },
                        "workspaceAccessDetails": {
                            "type": "Workspace",
                            "workspaceRole": "Contributor",
                        },
                    }
                ]
            },
        },
    )
    (ren,) = adapter.list_workspace_principals(WS)
    assert (ren["name"], ren["upn"], ren["role"]) == (
        "Ren Tanaka",
        "ren@contoso.com",
        "Contributor",
    )
    assert ren["object_id"] == "oid-ren"


@pytest.mark.parametrize("domains", [0, 1])
def test_an_empty_unified_catalog_is_empty_not_denied(domains):
    """Seen in a new tenant: with no governance domain yet, /businessdomains answers
    200 with nothing and the other Unified Catalog lists answer 403 "Not authorized
    to access account". That is an empty catalog, not a missing role; with a domain,
    a 403 is still denied."""

    session, http = fakes.make_session(
        store=MemoryStateStore(), fabric_assets=True, live_shapes=True
    )
    request = http.request
    refused = ("/terms", "/criticalDataElements", "/dataProducts", "/objectives")
    domain = {"id": "dom-1", "name": "Sales"}

    def empty_catalog(method, url, params=None, **kwargs):
        path = url.split("?")[0]
        if path.endswith("/businessdomains"):
            http.calls.append({"method": method, "url": url, "params": params})
            return fakes.FakeResponse(200, {"value": [domain][:domains]})
        if "/datagovernance/catalog/" in path and path.endswith(refused):
            http.calls.append({"method": method, "url": url, "params": params})
            return fakes.FakeResponse(
                403, {"error": {"message": "Not authorized to access account"}}
            )
        return request(method, url, params=params, **kwargs)

    http.request = empty_catalog
    session.connect()
    snapshot = session.inventory()
    for entity in (
        "glossary_terms",
        "critical_data_elements",
        "data_products",
        "objectives",
    ):
        extraction = _extraction(session, snapshot, entity)
        if domains:
            assert extraction["status"] == "denied", extraction
        else:
            assert extraction["status"] == "extracted_empty", extraction
            assert "no governance domains yet" in extraction["detail"]
    incomplete = {
        x["entity"] for x in session.coverage()["visibility"]["incomplete_scopes"]
    }
    assert ("glossary_terms" in incomplete) == bool(domains)
