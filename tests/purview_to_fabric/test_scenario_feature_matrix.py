"""Feature matrix: every spec coverage row and every executed import type, end to end.

(a) One minimal Purview object per row of the spec's coverage tables ("Definitions and
    association coverage" and "Source coverage and landing options"): its disposition,
    and that nothing outside that disposition is planned or written.
(b) One lifecycle per import type the tool executes: planned disposition -> approve ->
    execute against FakeFabric -> rerun (no new writes) -> undo -> FakeFabric back to its
    pre-state, or the documented manual/blocked outcome where undo is intentionally unsafe.

Everything is offline: a programmable Purview session and a stateful fake Fabric tenant.
The tenant variant here mirrors the test tenant, which applies a protected default
sensitivity label to every new item (and where Get Item on such items can answer 403
``ItemHasProtectedLabel``).
"""

import copy
import json

import pytest

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._coverage import outcome_for
from sempy_labs.migration._purview_to_fabric._engine import (
    MigrationBlockedError,
    MigrationSession,
)
from sempy_labs.migration._purview_to_fabric._fabric import classify_fabric_error
from sempy_labs.migration._purview_to_fabric._http import PurviewClient, RateLimiter
from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore
from tests.purview_to_fabric import fakes

EXECUTE, GUIDED, PRESERVE, GAP = (
    contract.EXECUTE,
    contract.GUIDED,
    contract.PRESERVE,
    contract.GAP,
)
PORTAL = fakes.PORTAL
WS = fakes.WS_SALES
LANDING_WS = fakes.WORKSPACE_ID
LH_QN = f"{PORTAL}/{WS}/lakehouses/{fakes.ITEM_LH}"
LH = f"{WS}/{fakes.ITEM_LH}"
DS = f"{WS}/{fakes.ITEM_DS}"
CARRIER = (
    "g-carrier"  # a Data Map lakehouse matched to fakes.ITEM_LH by stable identity
)


# ---------------------------------------------------------------------------
# Offline doubles
# ---------------------------------------------------------------------------
def _entity(guid, type_name, name, qn, **extra):
    attributes = extra.pop("attributes", {})
    entity = {
        "guid": guid,
        "typeName": type_name,
        "attributes": {"name": name, "qualifiedName": qn, **attributes},
    }
    entity.update(extra)
    return entity


def _carrier(**extra):
    """The matched lakehouse every association row hangs its metadata on."""

    return _entity(CARRIER, "fabric_lakehouse", "lh_sales", LH_QN, **extra)


def _routes(
    entities=(),
    referred=None,
    domains=(),
    terms=(),
    cdes=(),
    products=(),
    data_assets=(),
    relationships=None,
    objectives=(),
    policies=(),
    glossaries=(),
    glossary_terms=None,
    categories=None,
    classification_defs=(),
    bm_defs=(),
    collections=(),
):
    """Purview answering with exactly the given objects (documented API shapes)."""

    by_guid = {e["guid"]: e for e in entities}
    referred = referred or {}
    relationships = relationships or {}
    glossary_terms = glossary_terms or {}
    categories = categories or {}

    def ok(payload):
        return fakes.FakeResponse(200, payload)

    def search(call):
        if (call["json"] or {}).get("continuationToken"):
            return ok({"value": []})
        return ok({"value": [{"id": g} for g in by_guid]})

    def bulk(call):
        guids = call["params"].get("guid") or []
        return ok(
            {
                "entities": [by_guid[g] for g in guids if g in by_guid],
                "referredEntities": referred,
            }
        )

    def glossary_children(call):
        guid = call["url"].split("/glossary/")[1].split("/")[0]
        if call["url"].endswith("/terms"):
            return ok(list(glossary_terms.get(guid, [])))
        return ok(list(categories.get(guid, [])))

    def relationship(call):
        asset_id = call["url"].split("/dataAssets/")[1].split("/")[0]
        kind = call["params"].get("entityType")
        return ok({"value": list(relationships.get((asset_id, kind), []))})

    def listing(values):
        return lambda call: ok({"value": list(values)})

    return [
        (
            "GET",
            "/types/typedefs",
            ok(
                {
                    "classificationDefs": list(classification_defs),
                    "businessMetadataDefs": list(bm_defs),
                }
            ),
        ),
        ("POST", "/search/query", search),
        ("GET", "/entity/bulk", bulk),
        ("GET", "/atlas/v2/glossary/", glossary_children),
        ("GET", "/atlas/v2/glossary", listing(glossaries)),
        ("GET", "/account/collections", listing(collections)),
        ("GET", "/businessdomains", listing(domains)),
        ("GET", "/catalog/terms", listing(terms)),
        ("GET", "/criticalDataElements", listing(cdes)),
        ("GET", "/dataProducts", listing(products)),
        ("GET", "/relationships", relationship),
        ("GET", "/dataAssets", listing(data_assets)),
        ("GET", "/catalog/policies", lambda call: ok({"values": list(policies)})),
        ("GET", "/objectives", listing(objectives)),
    ]


def _protected_label_denial():
    exc = RuntimeError(
        '403 {"errorCode":"ItemHasProtectedLabel","message":"Requested item has a protected label"}'
    )
    exc.status_code = 403
    return classify_fabric_error(exc, False)


class TenantFabric(fakes.FakeFabric):
    """FakeFabric as the test tenant behaves.

    ``default_label``: the protected default sensitivity label Fabric puts on every item
    created here (mirrors, landing lakehouses). ``unreadable``: item IDs whose Get Item
    answers 403 ItemHasProtectedLabel.
    """

    def __init__(self, default_label=None, **kwargs):
        super().__init__(**kwargs)
        self.default_label = default_label
        self.unreadable = set()

    def get_item(self, workspace_id, item_id):
        if item_id in self.unreadable:
            raise _protected_label_denial()
        return super().get_item(workspace_id, item_id)

    def create_mirrored_database(self, workspace_id, name, definition):
        created = super().create_mirrored_database(workspace_id, name, definition)
        if self.default_label:
            self.item_labels[created["id"]] = self.default_label
        return created

    # Fabric answers 404 for a deleted mirror (FakeFabric raises KeyError).
    def get_mirroring_status(self, workspace_id, item_id):
        if item_id not in self.mirrors:
            raise fakes.fabric_error("not_found", 404)
        return super().get_mirroring_status(workspace_id, item_id)

    def get_tables_mirroring_status(self, workspace_id, item_id):
        if item_id not in self.mirrors:
            raise fakes.fabric_error("not_found", 404)
        return super().get_tables_mirroring_status(workspace_id, item_id)

    def get_mirror_definition(self, workspace_id, item_id):
        if item_id not in self.mirrors:
            raise fakes.fabric_error("not_found", 404)
        return super().get_mirror_definition(workspace_id, item_id)


def _session(fabric=None, **purview):
    fabric = fabric if fabric is not None else TenantFabric()
    http = fakes.FakeSession(_routes(**purview))
    token = fakes.FakeTokenProvider()
    client = PurviewClient(
        http,
        token,
        rate_limiter=RateLimiter(limits={}),
        max_retries=1,
        sleep=lambda _: None,
    )
    session = MigrationSession(
        fakes.ACCOUNT,
        MemoryStateStore(),
        fabric,
        token,
        purview_client=client,
        source_options={"read_workers": 2},
    )
    session.connect()
    session.inventory()
    return session, fabric


def _ops(session):
    return {op["op_id"]: op for op in session.plan()["operations"]}


def _object(session, source_id):
    return next(
        o
        for o in session.state.records("source_objects")
        if o["source_id"] == source_id
    )


def _capabilities(session):
    return {
        c["capability"]: c["dispositions"] for c in session.coverage()["by_capability"]
    }


def _not_extracted(session):
    return {
        e["entity"]
        for e in session.state.records("extractions")
        if e.get("status") == contract.NOT_EXTRACTED
    }


# ---------------------------------------------------------------------------
# (a1) Source coverage and landing options — one row per spec table row
# ---------------------------------------------------------------------------
MIRROR, SHORTCUT, GUIDED_PATH, MATCH, NONE = (
    "mirror",
    "shortcut",
    "guided",
    "match",
    None,
)
_LANDING_KINDS = {
    MIRROR: {"create_mirror", "start_mirror"},
    SHORTCUT: {"create_shortcut"},
    GUIDED_PATH: {"guided_landing"},
    MATCH: set(),
    NONE: set(),
}
# The planned status of the landing operation before anyone decides anything.
_LANDING_STATUS = {
    MIRROR: ("create_mirror", "needs_decision"),  # connection + guided prerequisites
    SHORTCUT: ("create_shortcut", "needs_decision"),  # connection + lakehouse
    GUIDED_PATH: ("guided_landing", "guided"),  # never executed by the tool
}

# (spec "Purview source", spec "Fabric destination or option", disposition, landing,
#  Purview asset type, qualified name). Rows marked "Preserve only" in the spec with
# "No validated MVP landing path" are Gap (spec definitions: no validated landing path).
# fmt: off
SOURCE_COVERAGE_ROWS = [
    ("Azure Blob Storage", "OneLake shortcut", EXECUTE, SHORTCUT, "azure_blob_path", "https://contosoblob.blob.core.windows.net/raw/exports"),
    ("Azure Cosmos DB for SQL API", "Mirrored database", EXECUTE, MIRROR, "azure_cosmosdb_sqlapi_collection", "https://contoso-cosmos.documents.azure.com:443/dbs/orders/colls/order_events"),
    ("Azure Data Explorer", "Guided Kusto database shortcut in Real-Time Intelligence", GUIDED, GUIDED_PATH, "azure_data_explorer_table", "https://contoso.kusto.windows.net/telemetry/events"),
    ("Azure Data Factory", "Preserve only", PRESERVE, NONE, "azure_data_factory", "/subscriptions/s1/resourceGroups/rg/providers/Microsoft.DataFactory/factories/contoso-adf"),
    ("Azure Data Lake Storage Gen2", "OneLake shortcut; Data Source item via Metadata Sync", EXECUTE, SHORTCUT, "azure_datalake_gen2_path", "https://contoso.dfs.core.windows.net/raw/landing"),
    ("Azure Data Share", "Preserve only", PRESERVE, NONE, "azure_data_share", "https://contoso-share.westeurope.datashare.azure.com/shares/sales"),
    ("Azure Database for MySQL", "Mirrored database (documented preview)", EXECUTE, MIRROR, "azure_mysql_table", "mysql://contoso-mysql.mysql.database.azure.com/shop/orders"),
    ("Azure Database for PostgreSQL", "Mirrored database", EXECUTE, MIRROR, "azure_postgresql_table", "postgresql://contoso-pg.postgres.database.azure.com/sales/public/orders"),
    ("Azure Databricks Hive Metastore", "OneLake shortcut to eligible backing storage",
     EXECUTE, SHORTCUT, "azure_databricks_table", "databricks://adb-1.azuredatabricks.net/hive_metastore/default/sales"),
    ("Azure Databricks Unity Catalog", "Existing mirrored catalog or eligible storage shortcut; Data Source item via Metadata Sync",
     EXECUTE, GUIDED_PATH, "azure_databricks_unity_catalog_table", "databricks://adb-1.azuredatabricks.net/main/sales/orders"),
    ("Azure Dedicated SQL pool (formerly SQL DW)", "Preserve only", PRESERVE, NONE, "azure_synapse_dedicated_sql_table", "mssql://contoso-syn.sql.azuresynapse.net/pool/dbo/Orders"),
    ("Azure Files", "Preserve only", GAP, NONE, "azure_file_share", "https://contosofiles.file.core.windows.net/share"),
    ("Azure Machine Learning", "Preserve only", PRESERVE, NONE, "azure_ml_workspace", "azureml://contoso-ml"),
    ("Azure SQL Database", "Mirrored database; Data Source item via Metadata Sync", EXECUTE, MIRROR, "azure_sql_table", "mssql://contoso.database.windows.net/sales/dbo/Orders"),
    ("Azure SQL Managed Instance", "Mirrored database", EXECUTE, MIRROR, "azure_sql_mi_table", "mssql://contoso-mi.public.abc.database.windows.net/sales/dbo/Orders"),
    ("Azure Synapse Analytics (Workspace)", "Preserve only", PRESERVE, NONE, "azure_synapse_serverless_sql_table", "mssql://contoso-syn-ondemand.sql.azuresynapse.net/lake/dbo/Events"),
    ("Amazon RDS", "Preserve only", GAP, NONE, "aws_rds_postgresql_table", "postgresql://contoso.abc.us-east-1.rds.amazonaws.com/sales/public/orders"),
    ("Amazon Redshift", "Preserve only", GAP, NONE, "aws_redshift_table", "redshift://contoso.abc.us-east-1.redshift.amazonaws.com/dev/public/orders"),
    ("Cassandra", "Preserve only", GAP, NONE, "cassandra_table", "cassandra://cass.contoso.local/shop/orders"),
    ("Db2", "Preserve only", GAP, NONE, "db2_table", "db2://db2.contoso.local/SALES/ORDERS"),
    ("Google BigQuery", "Mirrored database", EXECUTE, MIRROR, "google_bigquery_table", "bigquery://contoso-project/sales/orders"),
    ("Hive Metastore Database", "OneLake shortcut to eligible backing storage", EXECUTE, SHORTCUT, "hive_table", "hive://metastore.contoso.local:9083/default/sales"),
    ("MongoDB", "Preserve only", GAP, NONE, "mongodb_collection", "mongodb://mongo.contoso.local/shop/orders"),
    ("MySQL", "Preserve only", GAP, NONE, "mysql_table", "mysql://mysql.contoso.local/shop/orders"),
    ("Oracle", "Mirrored database", EXECUTE, MIRROR, "oracle_table", "oracle://ora.contoso.local:1521/ERP/SCM/SUPPLIERS"),
    ("PostgreSQL", "Preserve only", GAP, NONE, "postgresql_table", "postgresql://pg.contoso.local/sales/public/orders"),
    ("SAP Business Warehouse", "SAP Datasphere-mediated mirror", GUIDED, GUIDED_PATH, "sap_bw_info_object", "sap-bw://bw-prod/0MATERIAL"),
    ("SAP HANA", "Preserve only", GAP, NONE, "sap_hana_table", "sap-hana://hana.contoso.local:30015/SALES/ORDERS"),
    ("Snowflake", "Mirrored database or existing Iceberg/catalog representation; Data Source item via Metadata Sync",
     EXECUTE, MIRROR, "snowflake_table", "snowflake://contoso.snowflakecomputing.com/databases/SALES_DW/schemas/PUBLIC/tables/DEMAND_FORECAST"),
    ("SQL Server", "Mirrored database; Data Source item via Metadata Sync", EXECUTE, MIRROR, "mssql_table", "mssql://sql01.contoso.local/sales/dbo/Orders"),
    ("SQL Server on Azure-Arc", "Mirrored database only if its underlying engine qualifies", EXECUTE, MIRROR, "azure_arc_sql_table", "mssql://arc-sql.contoso.local/sales/dbo/Orders"),
    ("Teradata", "Preserve only", GAP, NONE, "teradata_table", "teradata://edw/CRM/CUSTOMERS"),
    ("Amazon S3", "OneLake shortcut", EXECUTE, SHORTCUT, "aws_s3_v2_directory", "s3://contoso-bucket/exports"),
    ("Hadoop Distributed File System (HDFS)", "Preserve only", GAP, NONE, "hdfs_path", "hdfs://namenode.contoso.local:8020/data/sales"),
    ("Airflow", "Preserve only", PRESERVE, NONE, "airflow_dag", "airflow://airflow.contoso.local/load_orders"),
    ("Dataverse", "Shortcut to eligible managed-lake tables; Link to Fabric preparation", EXECUTE, SHORTCUT, "dataverse_table", "https://contoso.crm.dynamics.com/account"),
    ("Erwin", "Preserve only", PRESERVE, NONE, "erwin_model", "erwin://mart.contoso.local/Sales"),
    ("Fabric", "Match existing Fabric items and supported subitems", EXECUTE, MATCH, "fabric_lakehouse", LH_QN),
    ("Looker", "Preserve only", GAP, NONE, "looker_dashboard", "looker://contoso.looker.com/dashboards/1"),
    ("Power BI", "Match existing Fabric-tenant items", EXECUTE, MATCH, "powerbi_report", f"{PORTAL}/{WS}/reports/{fakes.ITEM_SALES_A}"),
    ("Qlik Sense", "Preserve only", GAP, NONE, "qlik_sense_app", "qlik://qlik.contoso.local/apps/sales"),
    ("Salesforce", "Preserve only", GAP, NONE, "salesforce_object", "salesforce://contoso.my.salesforce.com/Account"),
    ("SAP ECC", "SAP Datasphere-mediated mirror", GUIDED, GUIDED_PATH, "sap_ecc_table", "sap-ecc://erp-prod/MARA"),
    pytest.param(
        "SAP S/4HANA", "SAP Datasphere-mediated mirror", GUIDED, GUIDED_PATH, "sap_s4hana_table", "sap-s4hana://s4-prod/MARA",
    ),
    ("Tableau", "Preserve only", GAP, NONE, "tableau_workbook", "tableau://server/site/Revenue"),
    ("Custom Atlas entities or unrecognized source", "Match an existing Fabric item only when identity is proven; otherwise preserve only",
     PRESERVE, NONE, "contoso_custom_thing", "custom://contoso/thing"),
]
# fmt: on


def _row_id(row):
    values = row.values if hasattr(row, "values") else row
    return values[0]


@pytest.mark.parametrize(
    "row,destination,disposition,landing,type_name,qualified_name",
    SOURCE_COVERAGE_ROWS,
    ids=[_row_id(r) for r in SOURCE_COVERAGE_ROWS],
)
def test_source_row_has_its_disposition_and_plans_nothing_else(
    row, destination, disposition, landing, type_name, qualified_name
):
    asset = _entity("g-src", type_name, "src_object", qualified_name)
    session, fabric = _session(entities=[asset])

    outcome = outcome_for(_object(session, "g-src"))
    assert (outcome["source"], outcome["disposition"]) == (row, disposition)
    by_source = {s["source"]: s for s in session.coverage()["by_source"]}
    assert by_source[row]["disposition"] == disposition

    plan = session.plan()
    key = "data_map:asset:g-src"
    assert all(key in op["source_keys"] for op in plan["operations"])
    assert {op["kind"] for op in plan["operations"]} == _LANDING_KINDS[landing]
    if landing in _LANDING_STATUS:
        kind, status = _LANDING_STATUS[landing]
        assert {op["status"] for op in plan["operations"] if op["kind"] == kind} == {
            status
        }
    assert not [op for op in plan["operations"] if op["status"] == "ready"]
    match = next(m for m in plan["matches"] if m["source_key"] == key)
    assert (match["status"] == "matched") is (landing == MATCH)

    session.approve()
    session.execute()
    assert fabric.writes == []


def test_the_source_rows_cover_every_row_of_the_engine_and_spec_tables():
    from sempy_labs.migration._purview_to_fabric._coverage import (
        SOURCE_RULES,
        UNRECOGNIZED_SOURCE,
    )

    rows = [_row_id(r) for r in SOURCE_COVERAGE_ROWS]
    assert len(rows) == len(set(rows)) == 46
    assert sorted(rows) == sorted(
        [r[0] for r in SOURCE_RULES] + [UNRECOGNIZED_SOURCE[0]]
    )


# ---------------------------------------------------------------------------
# (a2) Definitions and association coverage — one row per spec table row
# ---------------------------------------------------------------------------
def _uc_twin(**extra):
    """A Unified Catalog data asset that is the carrier lakehouse (same_as link)."""

    return dict(
        {
            "id": "uc-lh",
            "name": "lh_sales",
            "source": {"assetId": CARRIER, "assetType": "fabric_lakehouse"},
        },
        **extra,
    )


DEFINITION_ROWS = [
    # (spec "Purview content", spec "MVP disposition", purview content,
    #  op kinds planned, {coverage capability: disposition}, deferred capabilities,
    #  entities reported as not extracted)
    (
        "Governance domain name, description, hierarchy",
        "Execute",
        dict(
            domains=[
                {"id": "dom-a", "name": "Alpha", "description": "Alpha data"},
                {"id": "dom-a1", "name": "Alpha Retail", "parentId": "dom-a"},
            ]
        ),
        # FR-88: with nothing to recommend, domain settings are kept with why.
        {
            "create_domain",
            "assign_domain_role",
            "set_domain_certifiers",
            "set_domain_default_label",
        },
        {"Governance domains": EXECUTE},
        set(),
        set(),
    ),
    (
        "Domain owners, stewards, contacts",
        "Preserve/defer",
        dict(
            domains=[
                {
                    "id": "dom-a",
                    "name": "Alpha",
                    "contacts": {
                        "owner": [{"id": "oid-ana", "description": "Ana"}],
                        "steward": [{"id": "oid-ren"}],
                    },
                }
            ]
        ),
        # FR-88: owners and stewards only recommend domain settings, which wait for a
        # person's decision (nothing is granted from them on their own).
        {
            "create_domain",
            "assign_domain_role",
            "set_domain_certifiers",
            "set_domain_default_label",
        },
        {"Owners, stewards and contacts": PRESERVE},
        {"Owners and contacts"},
        set(),
    ),
    (
        "Native Data Map asset tags and assignments",
        "Execute where representable",
        dict(entities=[_carrier(labels=["certified"])]),
        {"create_tag", "apply_item_tags"},
        {"Native Data Map asset tags": EXECUTE},
        set(),
        set(),
    ),
    (
        "Glossary terms, synonyms, hierarchy, term links",
        "Preserve/defer",
        dict(
            entities=[_carrier(meanings=[{"termGuid": "t-rev"}])],
            glossaries=[{"guid": "glos-1", "name": "Business Glossary"}],
            glossary_terms={
                "glos-1": [
                    {
                        "guid": "t-rev",
                        "name": "Revenue",
                        "synonyms": [{"termGuid": "t-inc"}],
                    },
                    {"guid": "t-inc", "name": "Income"},
                ]
            },
            categories={
                "glos-1": [
                    {
                        "guid": "cat-fin",
                        "name": "Finance",
                        "terms": [{"termGuid": "t-rev"}],
                    }
                ]
            },
            terms=[{"id": "uc-t", "name": "Revenue"}],
            data_assets=[_uc_twin()],
            relationships={("uc-lh", "TERM"): [{"entityId": "uc-t"}]},
        ),
        set(),
        {
            "Glossaries (Data Map)": PRESERVE,
            "Glossary terms (Data Map)": PRESERVE,
            "Glossary categories (Data Map)": PRESERVE,
            "Glossary terms (Unified Catalog)": PRESERVE,
            "Term assignments (Data Map)": PRESERVE,
            "Term assignments (Unified Catalog)": PRESERVE,
        },
        {
            "Glossary terms (Data Map)",
            "Glossary terms (Unified Catalog)",
            "Term assignments",
        },
        set(),
    ),
    (
        "Critical data elements",
        "Preserve/defer",
        dict(
            entities=[_carrier()],
            cdes=[{"id": "cde-1", "name": "Customer Id"}],
            data_assets=[_uc_twin()],
            # AC-04.8: CDE links of data assets are not requested (TERM and
            # DATAPRODUCT only), so assignments are not counted from them.
            relationships={("uc-lh", "CRITICALDATACOLUMN"): [{"entityId": "cde-1"}]},
        ),
        set(),
        {"Critical data elements": PRESERVE},
        {"Critical data elements"},
        set(),
    ),
    (
        "Classification definitions and assignments",
        "Preserve/defer",
        dict(
            entities=[_carrier(classifications=[{"typeName": "CONTOSO.CUSTOMER_ID"}])],
            classification_defs=[{"name": "CONTOSO.CUSTOMER_ID"}],
        ),
        set(),
        {
            "Classification definitions": PRESERVE,
            "Classification assignments": PRESERVE,
        },
        {"Classification definitions", "Classification assignments"},
        set(),
    ),
    (
        "Sensitive information types and detection rules",
        "Preserve/defer",
        dict(
            entities=[
                _carrier(classifications=[{"typeName": "MICROSOFT.PERSONAL.EMAIL"}])
            ],
            classification_defs=[{"name": "MICROSOFT.PERSONAL.EMAIL"}],
        ),
        set(),
        {
            "Classification definitions": PRESERVE,
            "Classification assignments": PRESERVE,
        },
        {"Classification definitions"},
        {"sensitive_information_types"},
    ),
    (
        "Existing global sensitivity-label assignments",
        "Execute where representable",
        dict(
            entities=[
                _carrier(attributes={"sensitivityLabel": fakes.LABEL_CONFIDENTIAL})
            ]
        ),
        {"set_item_label"},
        {},
        set(),
        set(),
    ),
    (
        "SQL-local sensitivity classifications",
        "Preserve/defer",
        dict(entities=[_carrier(sensitivityLabel="Confidential - GDPR")]),
        set(),
        {},
        {"Local (non-global) sensitivity classifications"},
        set(),
    ),
    (
        "Item-equivalent asset descriptions",
        "Execute",
        dict(entities=[_carrier(attributes={"description": "Curated sales data"})]),
        {"set_item_description"},
        {},
        set(),
        set(),
    ),
    (
        "Table/column descriptions and custom attributes",
        "Preserve/defer",
        dict(
            entities=[
                _entity(
                    "g-tbl",
                    "fabric_lakehouse_table",
                    "orders",
                    f"abfss://{WS}@onelake.dfs.fabric.microsoft.com/{fakes.ITEM_LH}/Tables/orders",
                    attributes={"description": "Orders table"},
                    labels=["table-tag"],
                )
            ],
            bm_defs=[{"name": "DataSteward", "attributeDefs": [{"name": "Team"}]}],
        ),
        set(),
        {"Custom attribute templates": PRESERVE},
        {
            "Table and column descriptions",
            "Table and column tag assignments",
            "Custom attribute templates",
        },
        set(),
    ),
    (
        "Domain membership",
        "Execute where representable",
        dict(
            domains=[{"id": "dom-s", "name": "Sales"}],
            entities=[_carrier()],
            data_assets=[_uc_twin(domain="dom-s")],
        ),
        {
            "create_domain",
            "assign_workspace_domain",
            "assign_domain_role",
            "set_domain_certifiers",
            "set_domain_default_label",
        },
        {"Domain membership": EXECUTE},
        set(),
        set(),
    ),
    (
        "Product endorsement",
        "Guided review; preserve source status",
        dict(products=[{"id": "dp-1", "name": "Sales 360", "endorsed": True}]),
        set(),
        {"Data products": PRESERVE},
        {"Data-product endorsement"},
        set(),
    ),
    (
        "Data-product definitions and membership",
        "Preserve/defer",
        dict(
            entities=[_carrier()],
            products=[{"id": "dp-1", "name": "Sales 360"}],
            data_assets=[_uc_twin()],
            relationships={("uc-lh", "DATAPRODUCT"): [{"entityId": "dp-1"}]},
        ),
        set(),
        {"Data products": PRESERVE, "Data-product membership": PRESERVE},
        {"Data products"},
        set(),
    ),
    (
        "Collections, access roles, policies, workflows",
        "Preserve/defer",
        dict(
            entities=[_carrier(collectionId="sales")],
            collections=[
                {"name": fakes.ACCOUNT, "friendlyName": "Root"},
                {
                    "name": "sales",
                    "friendlyName": "Sales",
                    "parentCollection": {"referenceName": fakes.ACCOUNT},
                },
            ],
            policies=[{"id": "pol-1", "name": "Sales access"}],
        ),
        set(),
        {
            "Collections": PRESERVE,
            "Collection membership": PRESERVE,
            "Governance policies": PRESERVE,
        },
        {"Collections", "Governance policies"},
        {"workflows"},
    ),
    (
        "Lineage edges and process entities",
        "Preserve/defer",
        dict(
            entities=[
                _carrier(),
                _entity(
                    "g-proc",
                    "Process",
                    "LoadOrders",
                    "adf://contoso-adf/pipelines/LoadOrders",
                    attributes={
                        "inputs": [{"guid": "g-ext", "typeName": "azure_sql_table"}],
                        "outputs": [{"guid": CARRIER, "typeName": "fabric_lakehouse"}],
                    },
                ),
            ]
        ),
        set(),
        {"Lineage processes": PRESERVE},
        {"Lineage processes"},
        {"lineage"},
    ),
    (
        "Data quality rules and results",
        "Preserve/defer",
        dict(entities=[_carrier()]),
        set(),
        {},
        set(),
        {"data_quality"},
    ),
    (
        "Health management and insights",
        "Preserve/defer",
        dict(entities=[_carrier()]),
        set(),
        {},
        set(),
        {"health_management"},
    ),
    (
        "OKRs and key results",
        "Preserve/defer",
        dict(objectives=[{"id": "okr-1", "definition": "Catalog 90% of assets"}]),
        set(),
        {"OKRs and key results": PRESERVE},
        {"OKRs"},
        set(),
    ),
    (
        "Unsupported/unknown metadata",
        "Preserve/defer",
        dict(
            entities=[
                _entity(
                    "g-odd",
                    "contoso_custom_thing",
                    "Ünïcødé ✓ 数据",
                    "custom://x",
                    unknownProperty={"nested": [1, "two", {"three": None}]},
                )
            ]
        ),
        set(),
        {"Technical assets": PRESERVE},
        set(),
        set(),
    ),
]

# What each planned op kind may write, so nothing outside a row's disposition is written.
_WRITES_OF = {
    "create_domain": {"create_domain"},
    # Domain settings write only after a person's decision (none is recorded here).
    "assign_domain_role": {"assign_domain_role"},
    "set_domain_certifiers": set(),
    "set_domain_default_label": {"set_domain_default_label"},
    "assign_workspace_domain": {"assign_workspace_domain"},
    "create_tag": {"create_tag"},
    "apply_item_tags": {"apply_tags"},
    "set_item_label": {"set_label"},
    "set_item_description": {"set_item_description"},
}
_TAG_OR_LABEL = {"create_tag", "reuse_tag", "apply_item_tags", "set_item_label"}


@pytest.mark.parametrize(
    "row,spec_disposition,purview,kinds,capabilities,deferred,not_extracted",
    DEFINITION_ROWS,
    ids=[r[0] for r in DEFINITION_ROWS],
)
def test_definition_row_has_its_disposition_and_plans_nothing_else(
    row, spec_disposition, purview, kinds, capabilities, deferred, not_extracted
):
    session, fabric = _session(**copy.deepcopy(purview))
    plan = session.plan()

    assert {op["kind"] for op in plan["operations"]} == kinds
    # Glossary, CDE, classification, SIT, local labels and products never become tags
    # or labels: only native tags and global label IDs do.
    assert not ({op["kind"] for op in plan["operations"]} & _TAG_OR_LABEL - kinds)
    found = _capabilities(session)
    for capability, disposition in capabilities.items():
        assert set(found[capability]) == {disposition}, capability
    assert deferred <= {d["capability"] for d in plan["deferred"]}
    assert not_extracted <= _not_extracted(session)

    session.approve()
    session.execute()
    allowed = set().union(*[_WRITES_OF[k] for k in kinds]) if kinds else set()
    assert {w[0] for w in fabric.writes} <= allowed
    if not kinds:
        assert fabric.writes == []  # Preserve/defer: nothing is written
    assert not any("role" in w[0] or "permission" in w[0] for w in fabric.writes)


def test_unknown_object_types_are_preserved_not_reported_as_migrated():
    outcome = outcome_for({"object_type": "contoso_future_thing"})
    assert outcome["disposition"] == PRESERVE
    assert "never reported as migrated" in outcome["note"].lower()


# ---------------------------------------------------------------------------
# (b) Import types the tool executes: plan -> approve -> execute -> rerun -> undo
# ---------------------------------------------------------------------------
ANY = object()  # wildcard inside an expected write tuple


def _snapshot(fabric):
    """Everything a migration can change in the fake tenant."""

    ids = {i["id"] for items in fabric.items.values() for i in items}
    return json.loads(
        json.dumps(
            {
                "domains": fabric.domains,
                "workspace_domain": fabric.workspace_domain,
                "items": fabric.items,
                "tags": fabric.tags,
                "labels": {k: v for k, v in fabric.item_labels.items() if k in ids},
                "mirrors": sorted(fabric.mirrors),
                "shortcuts": sorted("|".join(k) for k in fabric.shortcuts),
                "tables": {
                    "|".join(k): sorted(v)
                    for k, v in fabric.lakehouse_tables.items()
                    if v
                },
                "storage": fabric.storage,
            }
        )
    )


def _same_shape(actual, expected):
    if expected is ANY:
        return True
    if isinstance(expected, (list, tuple)):
        return (
            isinstance(actual, (list, tuple))
            and len(actual) == len(expected)
            and all(_same_shape(a, e) for a, e in zip(actual, expected))
        )
    return actual == expected


def _decide(session, op_id, **aspects):
    for aspect, value in aspects.items():
        session.decide(op_id, aspect, value)


def _complete_checklist(session, op_id):
    ops = _ops(session)
    start = op_id.replace("mirror|", "mirror_start|", 1)
    for one in (op_id, start):
        for item in (ops.get(one) or {}).get("checklist") or []:
            session.decide(one, f"prereq:{item['key']}", True)


def _undo_everything(session, task_ids):
    """Plan, review and approve undo until nothing reversible remains."""

    for _ in range(4):
        plan = session.plan_undo(task_ids)
        for op in plan["operations"]:
            if any("record the review" in b for b in op["blockers"]):
                session.decide(op["op_id"], "attest", True)
            if op["kind"] == "delete_mirror" and op["choice"] != "delete":
                session.decide(op["op_id"], "delete_data", "delete")
        plan = session.plan_undo(task_ids)
        if not any(op["status"] == "ready" for op in plan["operations"]):
            break
        session.approve_undo()
        session.execute_undo()
    return {op["reverses"]: op for op in session.plan_undo(task_ids)["operations"]}


RESTORED, MANUAL = "restored", "manual"


class Case:
    """One executable import type.

    ``arrange()`` returns ``(session, fabric, op_ids)`` after the decisions a user
    makes; ``writes`` is the exact write log (``ANY`` for generated IDs); ``undo`` is
    RESTORED (the tenant equals its pre-state) or MANUAL (intentionally not reversed;
    ``after_undo`` checks the documented outcome).
    """

    def __init__(
        self, name, arrange, writes, undo=RESTORED, check=None, after_undo=None
    ):
        self.name = name
        self.arrange = arrange
        self.writes = writes
        self.undo = undo
        self.check = check
        self.after_undo = after_undo


def _ready(session, *op_ids):
    ops = _ops(session)
    for op_id in op_ids:
        assert ops[op_id]["status"] == "ready", (op_id, ops[op_id]["blockers"])
        assert ops[op_id]["disposition"] == EXECUTE
    return list(op_ids)


# -- domains (FR-19, FR-20) ---------------------------------------------------------------
def _dom(source_id):
    return f"domain|unified_catalog:governance_domain:{source_id}"


def _arrange_domain_create():
    session, fabric = _session(
        domains=[{"id": "dom-a", "name": "Alpha", "description": "Alpha data"}]
    )
    return session, fabric, _ready(session, _dom("dom-a"))


def _arrange_subdomain():
    session, fabric = _session(
        domains=[
            {"id": "dom-a", "name": "Alpha"},
            {"id": "dom-a1", "name": "Alpha Retail", "parentId": "dom-a"},
        ]
    )
    assert _ops(session)[_dom("dom-a1")]["depends_on"] == [_dom("dom-a")]
    return session, fabric, _ready(session, _dom("dom-a"), _dom("dom-a1"))


def _arrange_domain_reuse():
    session, fabric = _session(domains=[{"id": "dom-f", "name": "Finance"}])
    assert _ops(session)[_dom("dom-f")]["status"] == "needs_decision"
    session.decide(_dom("dom-f"), "reuse", fakes.FABRIC_FINANCE)
    assert _ops(session)[_dom("dom-f")]["kind"] == "reuse_domain"
    return session, fabric, _ready(session, _dom("dom-f"))


def _arrange_domain_rename():
    session, fabric = _session(domains=[{"id": "dom-f", "name": "Finance"}])
    session.decide(_dom("dom-f"), "value", "Finance Purview")
    assert _ops(session)[_dom("dom-f")]["kind"] == "create_domain"
    return session, fabric, _ready(session, _dom("dom-f"))


def _arrange_domain_40():
    session, fabric = _session(domains=[{"id": "dom-l", "name": "D" * 40}])
    return session, fabric, _ready(session, _dom("dom-l"))


def _arrange_flatten():
    session, fabric = _session(
        domains=[
            {"id": "dom-a", "name": "Alpha"},
            {"id": "dom-a1", "name": "Alpha Retail", "parentId": "dom-a"},
            {"id": "dom-a2", "name": "Alpha Iberia", "parentId": "dom-a1"},
        ]
    )
    deep = _ops(session)[_dom("dom-a2")]
    assert deep["status"] == "needs_decision" and "depth 3" in deep["blockers"][0]
    session.decide(_dom("dom-a2"), "hierarchy", "flatten")
    assert _ops(session)[_dom("dom-a2")]["depends_on"] == [_dom("dom-a")]
    return (
        session,
        fabric,
        _ready(session, _dom("dom-a"), _dom("dom-a1"), _dom("dom-a2")),
    )


def _alpha_id(fabric):
    return next(d["id"] for d in fabric.domains if d["displayName"] == "Alpha")


def _parented_under_alpha(session, fabric):
    alpha = _alpha_id(fabric)
    parents = {d["displayName"]: d["parentDomainId"] for d in fabric.domains}
    assert parents["Alpha Retail"] == alpha and parents["Alpha Iberia"] == alpha


# -- workspace -> domain (FR-25) ----------------------------------------------------------
def _arrange_workspace_domain():
    session, fabric = _session(
        domains=[{"id": "dom-s", "name": "Sales"}],
        entities=[_carrier()],
        data_assets=[_uc_twin(domain="dom-s")],
    )
    move = f"workspace_domain|{WS}"
    assert _ops(session)[move]["depends_on"] == [_dom("dom-s")]
    return session, fabric, _ready(session, _dom("dom-s"), move)


# -- descriptions (FR-26) -----------------------------------------------------------------
def _model_entity(description="Revenue semantic model"):
    return _entity(
        "g-model",
        "powerbi_dataset",
        "Revenue Model",
        f"{PORTAL}/{WS}/datasets/{fakes.ITEM_DS}",
        attributes={"description": description},
    )


def _arrange_description_empty():
    session, fabric = _session(
        entities=[_carrier(attributes={"description": "Curated sales data"})]
    )
    op = _ops(session)[f"item_description|{LH}"]
    assert (op["before"], op["after"]) == ("", "Curated sales data")
    return session, fabric, _ready(session, f"item_description|{LH}")


def _arrange_description_overwrite():
    session, fabric = _session(entities=[_model_entity()])
    assert _ops(session)[f"item_description|{DS}"]["status"] == "excluded"
    session.decide(f"item_description|{DS}", "overwrite", True)
    return session, fabric, _ready(session, f"item_description|{DS}")


# -- native asset tags (FR-29, FR-49) -----------------------------------------------------
def _tagged(*tags, fabric=None):
    return _session(fabric=fabric, entities=[_carrier(labels=list(tags))])


def _arrange_tag_create():
    session, fabric = _tagged("certified")
    assert _ops(session)["tag|certified"]["kind"] == "create_tag"
    return session, fabric, _ready(session, "tag|certified", f"item_tags|{LH}")


def _tenant_tag(tag_id, name, fabric=None):
    fabric = fabric or TenantFabric()
    fabric.tags.append({"id": tag_id, "displayName": name, "scope": {"type": "Tenant"}})
    return fabric


def _arrange_tag_reuse():
    session, fabric = _tagged("certified", fabric=_tenant_tag("tag-c", "Certified"))
    op = _ops(session)["tag|certified"]
    assert op["kind"] == "reuse_tag" and op["destination"]["tag_id"] == "tag-c"
    return session, fabric, _ready(session, "tag|certified", f"item_tags|{LH}")


def _near_match_session():
    session, fabric = _tagged(
        "Supply_Chain", fabric=_tenant_tag("tag-sc", "Supply Chain")
    )
    op = _ops(session)["tag|supply_chain"]
    assert op["status"] == "needs_decision" and "only in" in op["blockers"][0]
    return session, fabric


def _arrange_tag_near_match_reuse():
    session, fabric = _near_match_session()
    session.decide("tag|supply_chain", "reuse", "tag-sc")
    return session, fabric, _ready(session, "tag|supply_chain", f"item_tags|{LH}")


def _arrange_tag_near_match_create():
    session, fabric = _near_match_session()
    session.decide("tag|supply_chain", "reuse", "create")
    return session, fabric, _ready(session, "tag|supply_chain", f"item_tags|{LH}")


def _nine_tags(fabric=None):
    fabric = fabric or TenantFabric()
    fabric._item(WS, fakes.ITEM_LH)["tags"] = [
        {"id": f"t{i}", "displayName": f"t{i}"} for i in range(9)
    ]
    return fabric


def _arrange_tag_tenth():
    session, fabric = _tagged("certified", fabric=_nine_tags())
    return session, fabric, _ready(session, "tag|certified", f"item_tags|{LH}")


# -- sensitivity labels (FR-27, FR-28) ----------------------------------------------------
def _labelled(label, current=None):
    fabric = TenantFabric()
    if current:
        fabric.item_labels[fakes.ITEM_LH] = current
    return _session(
        fabric=fabric, entities=[_carrier(attributes={"sensitivityLabel": label})]
    )


def _arrange_label_set():
    session, fabric = _labelled(fakes.LABEL_CONFIDENTIAL)
    return session, fabric, _ready(session, f"item_label|{LH}")


def _arrange_label_raise():
    session, fabric = _labelled(fakes.LABEL_CONFIDENTIAL, current=fakes.LABEL_GENERAL)
    assert _ops(session)[f"item_label|{LH}"]["before"] == {
        "label_id": fakes.LABEL_GENERAL
    }
    return session, fabric, _ready(session, f"item_label|{LH}")


def _label_kept(expected, earlier):
    def check(session, fabric):
        assert fabric.item_labels[fakes.ITEM_LH] == expected
        assert not any(w[0] == "set_label" and w[1] != expected for w in fabric.writes)
        undo = session.plan_undo([f"item_label|{LH}"])["operations"][0]
        assert (undo["kind"], undo["status"]) == ("manual_label", "manual")
        assert earlier in undo["blockers"][0]

    return check


# -- mirrors per source family (FR-21, FR-22, FR-24) --------------------------------------
# (spec row, asset type, qualified name, mirror source type, mounted (schema, table),
#  database property (families that need one), mirror name)
# fmt: off
MIRROR_FAMILIES = [
    ("Azure SQL Database", "azure_sql_table", "mssql://contoso.database.windows.net/sales/dbo/Orders", "AzureSqlDatabase", ("dbo", "Orders"), None, "sales"),
    ("Azure SQL Managed Instance", "azure_sql_mi_table", "mssql://contoso-mi.public.abc.database.windows.net/sales/dbo/Orders", "AzureSqlMI", ("dbo", "Orders"), None, "sales"),
    ("Azure Database for PostgreSQL", "azure_postgresql_table", "postgresql://contoso-pg.postgres.database.azure.com/sales/public/orders", "AzurePostgreSql", ("public", "orders"), None, "sales"),
    ("Azure Database for MySQL", "azure_mysql_table", "mysql://contoso-mysql.mysql.database.azure.com/shop/orders", "AzureMySql", ("shop", "orders"), None, "shop"),
    ("Azure Cosmos DB for SQL API", "azure_cosmosdb_sqlapi_collection", "https://contoso-cosmos.documents.azure.com:443/dbs/orders/colls/order_events",
     "CosmosDb", ("", "order_events"), "orders", "orders"),
    ("Snowflake", "snowflake_table", "snowflake://contoso.snowflakecomputing.com/databases/SALES_DW/schemas/PUBLIC/tables/DEMAND_FORECAST",
     "Snowflake", ("PUBLIC", "DEMAND_FORECAST"), "SALES_DW", "SALES_DW"),
    ("Google BigQuery", "google_bigquery_table", "bigquery://contoso-project/sales/orders", "GoogleBigQuery", ("sales", "orders"), None, "contoso_project"),
    ("Oracle", "oracle_table", "oracle://ora.contoso.local:1521/ERP/SCM/SUPPLIERS", "Oracle", ("SCM", "SUPPLIERS"), None, "ERP"),
    ("SQL Server", "mssql_table", "mssql://sql01.contoso.local/sales/dbo/Orders", "MSSQL", ("dbo", "Orders"), None, "sales"),
    ("SQL Server on Azure-Arc", "azure_arc_sql_table", "mssql://arc-sql.contoso.local/sales/dbo/Orders", "MSSQL", ("dbo", "Orders"), None, "sales"),
]
# fmt: on


def _mirror_ops(session):
    ops = session.plan()["operations"]
    mirror = next(o["op_id"] for o in ops if o["kind"] == "create_mirror")
    start = next(o["op_id"] for o in ops if o["kind"] == "start_mirror")
    return mirror, start


def _prepare_mirror(session):
    mirror, start = _mirror_ops(session)
    op = _ops(session)[mirror]
    assert op["status"] == "needs_decision" and "Guided setup pending" in " ".join(
        op["blockers"]
    )
    session.decide(mirror, "connection", fakes.CONN_SQL)
    _complete_checklist(session, mirror)
    return mirror, start


def _arrange_mirror(family, fabric=None, extra=()):
    _, type_name, qn, *_ = family

    def arrange():
        session, fab = _session(
            fabric=fabric() if fabric else None,
            entities=[_entity("g-tbl", type_name, "src_table", qn)] + list(extra),
        )
        mirror, start = _prepare_mirror(session)
        return session, fab, _ready(session, mirror, start)

    return arrange


def _mirror_definition(family):
    _, _, _, source_type, (schema, table), database, name = family

    def check(session, fabric):
        (mirror,) = fabric.mirrors.values()
        properties = mirror["definition"]["properties"]
        assert mirror["displayName"] == name and mirror["status"] == "Running"
        assert properties["source"]["type"] == source_type
        assert properties["source"]["typeProperties"]["connection"] == fakes.CONN_SQL
        assert properties["source"]["typeProperties"].get("database") == database
        assert [t["source"]["typeProperties"] for t in properties["mountedTables"]] == [
            {"schemaName": schema, "tableName": table}
        ]
        assert {r["state"] for r in session.landing_readiness()} == {"ready"}

    return check


def _mirror_case(family):
    return Case(
        f"mirror: {family[0]}",
        _arrange_mirror(family),
        [("create_mirror", family[6], LANDING_WS), ("start_mirroring", ANY)],
        check=_mirror_definition(family),
    )


# -- shortcuts per target (FR-23, AC-06.2) ------------------------------------------------
STORAGE_PATH = "https://contoso.dfs.core.windows.net/warehouse/sales"


def _arrange_shortcut(entity, path, fabric=None, **decisions):
    def arrange():
        fab = fabric() if fabric else TenantFabric()
        session, _ = _session(fabric=fab, entities=[entity])
        op_id = f"shortcut|data_map:asset:{entity['guid']}"
        op = _ops(session)[op_id]
        assert op["status"] == "needs_decision"
        assert op["landing"]["table_recognition"] is (path == "Tables")
        _decide(
            session,
            op_id,
            connection=fakes.CONN_ADLS,
            lakehouse=fakes.LAKEHOUSE_LANDING,
            **decisions,
        )
        if _ops(session)[op_id]["checklist"]:
            _complete_checklist(session, op_id)
        assert _ops(session)[op_id]["destination"]["path"] == path
        return session, fab, _ready(session, op_id)

    return arrange


def _shortcut_target(kind, **expected):
    def check(session, fabric):
        ((key, shortcut),) = fabric.shortcuts.items()
        assert key[:2] == (LANDING_WS, fakes.LAKEHOUSE_LANDING)
        target = dict(shortcut["target"][kind])
        assert target.pop("connectionId") == fakes.CONN_ADLS
        assert target == expected
        state = {r["state"] for r in session.landing_readiness()}
        assert state == {"ready"}
        if shortcut["path"] == "Files":
            text = " ".join(session.plan()["operations"][0]["disclosures"])
            assert "none is counted as migrated" in text  # AC-06.2

    return check


def _lake(guid, type_name, name, qn, **attributes):
    return _entity(guid, type_name, name, qn, attributes=attributes)


# fmt: off
SHORTCUT_CASES = [
    (
        "ADLS Gen2 folder -> Files",
        _lake("g-adls", "azure_datalake_gen2_path", "landing", "https://contoso.dfs.core.windows.net/raw/landing"),
        "Files", "landing", {},
        ("adlsGen2", {"location": "https://contoso.dfs.core.windows.net", "subpath": "/raw/landing"}),
    ),
    (
        "ADLS Gen2 verified Delta -> Tables",
        _lake("g-delta", "azure_datalake_gen2_resource_set", "sales_delta", "https://contoso.dfs.core.windows.net/curated/sales_delta", format="delta"),
        "Tables", "sales_delta", {},
        ("adlsGen2", {"location": "https://contoso.dfs.core.windows.net", "subpath": "/curated/sales_delta"}),
    ),
    (
        "Blob folder -> Files",
        _lake("g-blob", "azure_blob_path", "exports", "https://contosoblob.blob.core.windows.net/raw/exports"),
        "Files", "exports", {},
        ("azureBlobStorage", {"location": "https://contosoblob.blob.core.windows.net", "subpath": "/raw/exports"}),
    ),
    (
        "Blob verified Delta -> Tables",
        _lake("g-blobd", "azure_blob_path", "orders_delta", "https://contosoblob.blob.core.windows.net/curated/orders_delta", format="delta"),
        "Tables", "orders_delta", {},
        ("azureBlobStorage", {"location": "https://contosoblob.blob.core.windows.net", "subpath": "/curated/orders_delta"}),
    ),
    (
        "Amazon S3 prefix -> Files",
        _lake("g-s3", "aws_s3_v2_directory", "exports", "s3://contoso-bucket/exports"),
        "Files", "exports", {},
        ("amazonS3", {"location": "https://contoso-bucket.s3.amazonaws.com", "subpath": "/exports"}),
    ),
    (
        "Databricks Hive Metastore Delta table -> Tables on approved backing storage",
        _lake("g-dbx", "azure_databricks_table", "sales", "databricks://adb-1.azuredatabricks.net/hive_metastore/default/sales", format="delta"),
        "Tables", "sales", {"storage_path": STORAGE_PATH},
        ("adlsGen2", {"location": "https://contoso.dfs.core.windows.net", "subpath": "/warehouse/sales"}),
    ),
    (
        "Hive Metastore table -> Files on approved backing storage",
        _lake("g-hive", "hive_table", "sales", "hive://metastore.contoso.local:9083/default/sales"),
        "Files", "sales", {"storage_path": STORAGE_PATH},
        ("adlsGen2", {"location": "https://contoso.dfs.core.windows.net", "subpath": "/warehouse/sales"}),
    ),
    (
        "Dataverse managed-lake table -> Tables",
        _lake("g-dv", "dataverse_table", "account", "https://contoso.crm.dynamics.com/account"),
        "Tables", "account", {},
        ("dataverse", {"environmentDomain": "https://contoso.crm.dynamics.com", "tableName": "account"}),
    ),
]
# fmt: on


def _shortcut_case(name, entity, path, short_name, decisions, target):
    def labelled_landing():
        # The landing lakehouse arrived with the tenant's protected default label.
        fabric = TenantFabric(default_label=fakes.LABEL_CONFIDENTIAL)
        fabric.item_labels[fakes.LAKEHOUSE_LANDING] = fakes.LABEL_CONFIDENTIAL
        return fabric

    kind, expected = target

    def check(session, fabric):
        _shortcut_target(kind, **expected)(session, fabric)
        assert fabric.item_labels[fakes.LAKEHOUSE_LANDING] == fakes.LABEL_CONFIDENTIAL

    return Case(
        f"shortcut: {name}",
        _arrange_shortcut(entity, path, labelled_landing, **decisions),
        [("create_shortcut", f"{path}/{short_name}", False)],
        check=check,
    )


# -- tenant reality: new mirrors arrive with a protected default label --------------------
def _db_with_label(label):
    database = _entity(
        "g-db", "azure_sql_db", "sales", "mssql://contoso.database.windows.net/sales"
    )
    database["attributes"]["sensitivityLabel"] = label
    return database


def _arrange_labelled_mirror(default, source):
    family = MIRROR_FAMILIES[0]

    def arrange():
        session, fabric, op_ids = _arrange_mirror(
            family,
            fabric=lambda: TenantFabric(default_label=default),
            extra=[_db_with_label(source)],
        )()
        session.approve(op_ids)
        session.execute()
        session.execute()
        mirror_id = session.state.get("tasks", op_ids[0])["result"]["id"]
        assert fabric.item_labels[mirror_id] == default  # arrived with the default
        label = f"item_label|{LANDING_WS}/{mirror_id}"
        op = _ops(session)[label]
        assert op["before"] == {"label_id": default}  # treated as its existing label
        fabric.writes.clear()
        return session, fabric, _ready(session, label)

    return arrange


def _mirror_raised(session, fabric):
    (mirror_id,) = fabric.mirrors
    assert fabric.item_labels[mirror_id] == fakes.LABEL_HIGHLY
    undo = session.plan_undo([f"item_label|{LANDING_WS}/{mirror_id}"])["operations"][0]
    assert (undo["kind"], undo["status"]) == ("manual_label", "manual")


LIFECYCLE_CASES = [
    Case("domain: create", _arrange_domain_create, [("create_domain", "Alpha", None)]),
    Case(
        "domain: subdomain under its created parent",
        _arrange_subdomain,
        [("create_domain", "Alpha", None), ("create_domain", "Alpha Retail", ANY)],
    ),
    Case("domain: explicit reuse writes nothing", _arrange_domain_reuse, []),
    Case(
        "domain: rename instead of reuse",
        _arrange_domain_rename,
        [("create_domain", "Finance Purview", None)],
    ),
    Case(
        "domain: 40-character name",
        _arrange_domain_40,
        [("create_domain", "D" * 40, None)],
    ),
    Case(
        "domain: depth 3 flattened to the top-level ancestor",
        _arrange_flatten,
        [
            ("create_domain", "Alpha", None),
            ("create_domain", "Alpha Retail", ANY),
            ("create_domain", "Alpha Iberia", ANY),
        ],
        check=_parented_under_alpha,
    ),
    Case(
        "workspace -> domain",
        _arrange_workspace_domain,
        [("create_domain", "Sales", None), ("assign_workspace_domain", ANY, WS)],
    ),
    Case(
        "description: empty destination is set",
        _arrange_description_empty,
        [("set_item_description", fakes.ITEM_LH, "Curated sales data")],
    ),
    Case(
        "description: nonempty destination replaced only with overwrite",
        _arrange_description_overwrite,
        [("set_item_description", fakes.ITEM_DS, "Revenue semantic model")],
    ),
    Case(
        "tag: create and apply",
        _arrange_tag_create,
        [("create_tag", "certified", None), ("apply_tags", fakes.ITEM_LH, (ANY,))],
    ),
    Case(
        "tag: reuse an existing tenant tag (case-insensitive)",
        _arrange_tag_reuse,
        [("apply_tags", fakes.ITEM_LH, ("tag-c",))],
    ),
    Case(
        "tag: separator-only near match reused by decision",
        _arrange_tag_near_match_reuse,
        [("apply_tags", fakes.ITEM_LH, ("tag-sc",))],
    ),
    Case(
        "tag: separator-only near match, new tag by decision",
        _arrange_tag_near_match_create,
        [("create_tag", "Supply_Chain", None), ("apply_tags", fakes.ITEM_LH, (ANY,))],
    ),
    Case(
        "tag: tenth tag still fits the 10-tag limit",
        _arrange_tag_tenth,
        [("create_tag", "certified", None), ("apply_tags", fakes.ITEM_LH, (ANY,))],
    ),
    Case(
        "label: same-tenant label on an unlabelled item",
        _arrange_label_set,
        [("set_label", fakes.LABEL_CONFIDENTIAL, 1)],
        undo=MANUAL,
        after_undo=_label_kept(fakes.LABEL_CONFIDENTIAL, "no label before"),
    ),
    Case(
        "label: raised over a lower existing label",
        _arrange_label_raise,
        [("set_label", fakes.LABEL_CONFIDENTIAL, 1)],
        undo=MANUAL,
        after_undo=_label_kept(fakes.LABEL_CONFIDENTIAL, fakes.LABEL_GENERAL),
    ),
    Case(
        "label: new mirror with a lower default label is raised to the source label",
        _arrange_labelled_mirror(fakes.LABEL_GENERAL, fakes.LABEL_HIGHLY),
        [("set_label", fakes.LABEL_HIGHLY, 1)],
        undo=MANUAL,
        after_undo=_mirror_raised,
    ),
    *[_mirror_case(f) for f in MIRROR_FAMILIES],
    *[_shortcut_case(*c) for c in SHORTCUT_CASES],
]


@pytest.mark.parametrize("case", LIFECYCLE_CASES, ids=[c.name for c in LIFECYCLE_CASES])
def test_import_type_lifecycle(case):
    session, fabric, op_ids = case.arrange()
    pre = _snapshot(fabric)
    session.approve(op_ids)
    session.execute()
    session.execute()  # dependents that wait for a verified identity (mirror start)
    assert _same_shape(fabric.writes, case.writes), fabric.writes
    for op_id in op_ids:
        assert session.state.get("tasks", op_id)["status"] == contract.APPLIED
    if case.check:
        case.check(session, fabric)

    writes = len(fabric.writes)
    rerun = session.execute()
    assert len(fabric.writes) == writes  # completed work is verified, never redone
    assert not rerun["applied"]

    undo = _undo_everything(session, op_ids)
    if case.undo == RESTORED:
        assert _snapshot(fabric) == pre
        assert all(op["status"] == "noop" for op in undo.values()), {
            k: (o["status"], o["blockers"]) for k, o in undo.items()
        }
    else:
        assert {op["status"] for op in undo.values()} == {"manual"}
        case.after_undo(session, fabric)
    writes = len(fabric.writes)
    session.approve_undo()
    session.execute_undo()
    assert len(fabric.writes) == writes  # repeating undo changes nothing


# -- outcomes that are intentionally not executed -----------------------------------------
def _labelled_mirror_session(default, source, protect_new=False):
    """A mirror created and started by this migration in a tenant with a default label."""

    class Tenant(TenantFabric):
        def create_mirrored_database(self, workspace_id, name, definition):
            created = super().create_mirrored_database(workspace_id, name, definition)
            if protect_new:
                self.unreadable.add(created["id"])
            return created

    session, fabric, op_ids = _arrange_mirror(
        MIRROR_FAMILIES[0],
        fabric=lambda: Tenant(default_label=default),
        extra=[_db_with_label(source)] if source else [],
    )()
    session.approve(op_ids)
    session.execute()
    session.execute()
    return session, fabric, op_ids


def _mirror_label_op(default, source):
    def arrange():
        session, fabric, _ = _labelled_mirror_session(default, source)
        (mirror_id,) = fabric.mirrors
        fabric.writes.clear()
        return session, fabric, f"item_label|{LANDING_WS}/{mirror_id}"

    return arrange


def _only(session_fabric, op_id):
    session, fabric = session_fabric
    return session, fabric, op_id


def _hierarchy_deferred():
    session, fabric = _session(
        domains=[
            {"id": "dom-a", "name": "Alpha"},
            {"id": "dom-a1", "name": "Alpha Retail", "parentId": "dom-a"},
            {"id": "dom-a2", "name": "Alpha Iberia", "parentId": "dom-a1"},
        ]
    )
    session.decide(_dom("dom-a2"), "hierarchy", "defer")
    return session, fabric, _dom("dom-a2")


def _forced_tables():
    entity = _lake(
        "g-adls",
        "azure_datalake_gen2_path",
        "landing",
        "https://contoso.dfs.core.windows.net/raw/landing",
    )
    session, fabric = _session(entities=[entity])
    op_id = "shortcut|data_map:asset:g-adls"
    _decide(
        session,
        op_id,
        connection=fakes.CONN_ADLS,
        lakehouse=fakes.LAKEHOUSE_LANDING,
        representation="Tables",
    )
    return session, fabric, op_id


def _hive_without_path():
    entity = _lake(
        "g-hive",
        "hive_table",
        "sales",
        "hive://metastore.contoso.local:9083/default/sales",
    )
    session, fabric = _session(entities=[entity])
    op_id = "shortcut|data_map:asset:g-hive"
    _decide(
        session, op_id, connection=fakes.CONN_ADLS, lakehouse=fakes.LAKEHOUSE_LANDING
    )
    return session, fabric, op_id


def _protected_landing_lakehouse():
    fabric = TenantFabric(default_label=fakes.LABEL_CONFIDENTIAL)
    fabric.item_labels[fakes.LAKEHOUSE_LANDING] = fakes.LABEL_CONFIDENTIAL
    fabric.unreadable.add(fakes.LAKEHOUSE_LANDING)
    entity = _lake(
        "g-adls",
        "azure_datalake_gen2_path",
        "landing",
        "https://contoso.dfs.core.windows.net/raw/landing",
    )
    session, _ = _session(fabric=fabric, entities=[entity])
    op_id = "shortcut|data_map:asset:g-adls"
    _decide(
        session, op_id, connection=fakes.CONN_ADLS, lakehouse=fakes.LAKEHOUSE_LANDING
    )
    return session, fabric, op_id


def _guided(type_name, qn):
    def arrange():
        session, fabric = _session(entities=[_entity("g-src", type_name, "src", qn)])
        return session, fabric, "guided|data_map:asset:g-src"

    return arrange


def _writes_of(*kinds):
    return lambda w: w[0] in kinds


# (name, arrange -> (session, fabric, op_id), planned status, blocker/note phrase,
#  writes that must never happen)
# fmt: off
NOT_EXECUTED = [
    ("domain: 41-character name is blocked, never truncated",
     lambda: _only(_session(domains=[{"id": "dom-l", "name": "D" * 41}]), _dom("dom-l")),
     "blocked", "41 characters", lambda w: w[0] == "create_domain"),
    ("domain: existing name needs an explicit reuse/rename/defer decision",
     lambda: _only(_session(domains=[{"id": "dom-f", "name": "Finance"}]), _dom("dom-f")),
     "needs_decision", "already exists", lambda w: w[0] == "create_domain"),
    ("domain: depth 3 deferred by decision",
     _hierarchy_deferred, "deferred", "Deferred by decision",
     lambda w: w[:2] == ("create_domain", "Alpha Iberia")),
    ("description: nonempty destination is kept without overwrite",
     lambda: _only(_session(entities=[_model_entity()]), f"item_description|{DS}"),
     "excluded", "kept unless you choose", _writes_of("set_item_description")),
    ("tag: separator-only near match needs a decision",
     lambda: _only(_near_match_session(), "tag|supply_chain"),
     "needs_decision", "only in spaces, hyphens or underscores", _writes_of("create_tag", "apply_tags")),
    ("tag: eleventh tag exceeds the 10-tag limit",
     lambda: _only(_tagged("certified", "pii", fabric=_nine_tags()), f"item_tags|{LH}"),
     "blocked", "exceed 10", _writes_of("apply_tags")),
    ("label: item already carries the target label (tenant default) -> no-op",
     lambda: _only(_labelled(fakes.LABEL_CONFIDENTIAL, current=fakes.LABEL_CONFIDENTIAL), f"item_label|{LH}"),
     "noop", None, _writes_of("set_label")),
    ("label: item with a higher label is never downgraded",
     lambda: _only(_labelled(fakes.LABEL_CONFIDENTIAL, current=fakes.LABEL_HIGHLY), f"item_label|{LH}"),
     "blocked", "never replaced or downgraded", _writes_of("set_label")),
    ("label: a label ID that is not this tenant's is never assigned",
     lambda: _only(_labelled("66666666-9999-0000-0000-000000000009"), f"item_label|{LH}"),
     "blocked", "not a sensitivity label of this tenant", _writes_of("set_label")),
    ("label: new mirror arrived with the source label as its default -> no-op",
     _mirror_label_op(fakes.LABEL_CONFIDENTIAL, fakes.LABEL_CONFIDENTIAL),
     "noop", None, _writes_of("set_label")),
    ("label: new mirror arrived with a higher default label -> never downgraded",
     _mirror_label_op(fakes.LABEL_HIGHLY, fakes.LABEL_GENERAL),
     "blocked", "never replaced or downgraded", _writes_of("set_label")),
    ("shortcut: Files path forced to Tables is blocked",
     _forced_tables, "blocked", "verified Delta table path", _writes_of("create_shortcut")),
    ("shortcut: Hive table without an approved storage path",
     _hive_without_path, "needs_decision", "no path is inferred", _writes_of("create_shortcut")),
    ("guided: Azure Data Explorer -> Kusto database shortcut",
     _guided("azure_data_explorer_table", "https://contoso.kusto.windows.net/telemetry/events"),
     "guided", "Kusto database shortcut", _writes_of("create_shortcut", "create_mirror")),
    ("guided: SAP ECC via Datasphere",
     _guided("sap_ecc_table", "sap-ecc://erp-prod/MARA"),
     "guided", "Datasphere", _writes_of("create_shortcut", "create_mirror")),
    ("guided: SAP Business Warehouse via Datasphere",
     _guided("sap_bw_info_object", "sap-bw://bw-prod/0MATERIAL"),
     "guided", "Datasphere", _writes_of("create_shortcut", "create_mirror")),
    ("guided: Azure Databricks Unity Catalog",
     _guided("azure_databricks_unity_catalog_table", "databricks://adb-1.azuredatabricks.net/main/sales/orders"),
     "guided", "mirrored Azure Databricks catalog", _writes_of("create_shortcut", "create_mirror")),
    pytest.param(
        "shortcut: protected landing lakehouse (Get Item 403) is reported as protected",
        _protected_landing_lakehouse, "blocked", "protected sensitivity label", _writes_of("create_shortcut"),
    ),
]
# fmt: on


def _case_id(case):
    return (case.values if hasattr(case, "values") else case)[0]


@pytest.mark.parametrize(
    "name,arrange,status,phrase,forbidden",
    NOT_EXECUTED,
    ids=[_case_id(c) for c in NOT_EXECUTED],
)
def test_outcome_that_is_not_executed(name, arrange, status, phrase, forbidden):
    session, fabric, op_id = arrange()
    op = _ops(session)[op_id]
    assert op["status"] == status, op["blockers"]
    if phrase:
        assert phrase in " ".join(op["blockers"] + [op.get("note") or ""])
    with pytest.raises(MigrationBlockedError):
        session.approve([op_id])

    session.approve()  # everything else that is ready
    session.execute()
    session.execute()
    assert not [w for w in fabric.writes if forbidden(w)]
    assert op_id not in {t["task_id"] for t in session.undo_candidates()} or (
        session.state.get("tasks", op_id)["result"] or {}
    ).get("noop")


def test_a_new_mirror_under_a_protected_default_label_is_started_or_explained():
    session, fabric, (mirror, start) = _labelled_mirror_session(
        fakes.LABEL_CONFIDENTIAL, None, protect_new=True
    )
    assert session.state.get("tasks", mirror)["status"] == contract.APPLIED
    assert [w[0] for w in fabric.writes].count("create_mirror") == 1  # never duplicated
    task = session.state.get("tasks", start)
    started = any(w[0] == "start_mirroring" for w in fabric.writes)
    assert started or "protected sensitivity label" in task["outcomes"][-1]["detail"]
