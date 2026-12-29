"""Synthetic Purview estates of any size for the scenario suites.

``build_estate`` generates a deterministic Purview account (Data Map search with
``continuationToken`` paging, ``/entity/bulk`` hydration with referred columns,
typedefs, ``$skipToken`` collections, a limit/offset glossary and ``skip``/``top``
Unified Catalog lists) as :class:`fakes.FakeSession` routes, plus a matching
:class:`EstateFabric` holding the Fabric items that the Fabric-native assets
identify. The routes answer with the shapes of ``fakes.purview_routes`` but
honour every paging parameter, so counts that are exact multiples of a page
size (or one more or less) exercise the paginators' boundaries.

Each generated asset type carries the outcome the spec's source-coverage table
gives it (``ASSET_TYPES``), so ``Estate.expected`` is an independent oracle for
coverage. All identifiers are synthetic; nothing here reaches a network.
"""

import math
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple

from sempy_labs.migration._purview_to_fabric import _contract as contract
from tests.purview_to_fabric import fakes
from tests.purview_to_fabric.fakes import FakeFabric, FakeResponse, FakeSession

PORTAL = fakes.PORTAL
# Answers carry a placeholder body text: the client only checks that one exists,
# and serializing every page would dominate the cost of a large estate.
_TEXT = "{...}"

EXECUTE, GUIDED, PRESERVE, GAP = (
    contract.EXECUTE,
    contract.GUIDED,
    contract.PRESERVE,
    contract.GAP,
)


def guid(prefix: int, index: int) -> str:
    """A deterministic GUID-shaped identifier."""

    return f"{prefix:08x}-0000-4000-8000-{index:012x}"


@dataclass(frozen=True)
class AssetType:
    """One generated Atlas type and its row in the spec's source-coverage table."""

    type_name: str
    category: str  # fabric | mirror | shortcut | guided | gap | no_landing
    source: str
    disposition: str
    qualified_name: Callable[[int], str]
    fabric_kind: Optional[Tuple[str, str]] = None  # (URL segment, Fabric item type)
    table_like: bool = False


def _sql(i):
    return f"mssql://contoso-{i // 2000}.database.windows.net/sales{i // 200}/dbo/t{i}"


ASSET_TYPES: Dict[str, AssetType] = {
    t.type_name: t
    for t in (
        # Fabric-native items, matched by the workspace and item IDs in their names.
        AssetType(
            "fabric_lakehouse",
            "fabric",
            "Fabric",
            EXECUTE,
            None,
            ("lakehouses", "Lakehouse"),
        ),
        AssetType(
            "fabric_warehouse",
            "fabric",
            "Fabric",
            EXECUTE,
            None,
            ("warehouses", "Warehouse"),
        ),
        AssetType(
            "powerbi_dataset",
            "fabric",
            "Power BI",
            EXECUTE,
            None,
            ("datasets", "SemanticModel"),
        ),
        AssetType(
            "powerbi_report", "fabric", "Power BI", EXECUTE, None, ("reports", "Report")
        ),
        # Mirrorable sources.
        AssetType(
            "azure_sql_table", "mirror", "Azure SQL Database", EXECUTE, _sql, None, True
        ),
        AssetType(
            "snowflake_table",
            "mirror",
            "Snowflake",
            EXECUTE,
            lambda i: f"snowflake://contoso.snowflakecomputing.com/databases/DW{i // 500}"
            f"/schemas/PUBLIC/tables/T{i}",
            None,
            True,
        ),
        AssetType(
            "azure_cosmosdb_sqlapi_collection",
            "mirror",
            "Azure Cosmos DB for SQL API",
            EXECUTE,
            lambda i: f"https://contoso-cosmos.documents.azure.com:443/dbs/db{i // 500}"
            f"/colls/c{i}",
        ),
        # Shortcut paths (file assets).
        AssetType(
            "azure_datalake_gen2_path",
            "shortcut",
            "Azure Data Lake Storage Gen2",
            EXECUTE,
            lambda i: f"https://contosolake.dfs.core.windows.net/raw/zone{i // 1000}/p{i}",
        ),
        AssetType(
            "azure_blob_path",
            "shortcut",
            "Azure Blob Storage",
            EXECUTE,
            lambda i: f"https://contosoblob.blob.core.windows.net/exports/b{i}",
        ),
        # Guided landing paths.
        AssetType(
            "sap_ecc_table",
            "guided",
            "SAP ECC",
            GUIDED,
            lambda i: f"sap-ecc://erp-prod/T{i}",
            None,
            True,
        ),
        AssetType(
            "azure_data_explorer_table",
            "guided",
            "Azure Data Explorer",
            GUIDED,
            lambda i: f"https://contoso.kusto.windows.net/telemetry/e{i}",
        ),
        # Sources with no validated Fabric landing path (spec: "Preserve only").
        AssetType(
            "teradata_table",
            "gap",
            "Teradata",
            GAP,
            lambda i: f"teradata://edw/CRM/T{i}",
            None,
            True,
        ),
        AssetType(
            "tableau_workbook",
            "gap",
            "Tableau",
            GAP,
            lambda i: f"tableau://server/site/w{i}",
        ),
        AssetType(
            "db2_table",
            "gap",
            "Db2",
            GAP,
            lambda i: f"db2://mainframe/LEDGER/T{i}",
            None,
            True,
        ),
        AssetType(
            "mongodb_collection",
            "gap",
            "MongoDB",
            GAP,
            lambda i: f"mongodb://mongo.contoso.local/app/c{i}",
        ),
        AssetType(
            "hdfs_path",
            "gap",
            "Hadoop Distributed File System (HDFS)",
            GAP,
            lambda i: f"hdfs://namenode.contoso.local/warehouse/d{i}",
        ),
        AssetType(
            "salesforce_object",
            "gap",
            "Salesforce",
            GAP,
            lambda i: f"salesforce://contoso.my.salesforce.com/Object{i}",
        ),
        # No landing path either, but classified by other rows: an unrecognized
        # third-party type is preserved, and a Hive table lands only on an approved
        # backing storage path, which none of these has.
        AssetType(
            "informatica_mapping",
            "no_landing",
            "Custom Atlas entities or unrecognized source",
            PRESERVE,
            lambda i: f"informatica://powercenter/folder/m{i}",
        ),
        AssetType(
            "hive_table",
            "no_landing",
            "Hive Metastore Database",
            EXECUTE,
            lambda i: f"hive://metastore.contoso.local/default/t{i}",
            None,
            True,
        ),
    )
}

# A realistic default: most of the estate is landable or Fabric-native.
DEFAULT_MIX = {
    "fabric_lakehouse": 4,
    "powerbi_dataset": 3,
    "powerbi_report": 3,
    "azure_sql_table": 20,
    "snowflake_table": 10,
    "azure_cosmosdb_sqlapi_collection": 5,
    "azure_datalake_gen2_path": 8,
    "azure_blob_path": 2,
    "sap_ecc_table": 5,
    "azure_data_explorer_table": 5,
    "teradata_table": 10,
    "tableau_workbook": 5,
    "db2_table": 5,
    "informatica_mapping": 10,
    "hive_table": 5,
}

# An estate dominated by sources without a Fabric landing path.
GAP_MIX = {
    "teradata_table": 30,
    "tableau_workbook": 10,
    "db2_table": 10,
    "mongodb_collection": 8,
    "hdfs_path": 6,
    "salesforce_object": 6,
    "informatica_mapping": 10,
    "hive_table": 5,
    "sap_ecc_table": 5,
    "fabric_lakehouse": 4,
    "azure_sql_table": 4,
    "azure_datalake_gen2_path": 2,
}

DEFINITION_DISPOSITIONS = {
    "column": PRESERVE,
    "glossary": PRESERVE,
    "glossary_term": PRESERVE,
    "classification": PRESERVE,
    "custom_attribute_template": PRESERVE,
    "collection": PRESERVE,
    "governance_domain": EXECUTE,
    "term": PRESERVE,
    "critical_data_element": PRESERVE,
    "data_product": PRESERVE,
    "policy": PRESERVE,
    "objective": PRESERVE,
}


def allocate(total: int, mix: Dict[str, float]) -> Dict[str, int]:
    """Split ``total`` by weight (largest remainder), so the counts sum exactly."""

    weights = {k: float(v) for k, v in mix.items() if v}
    scale = sum(weights.values())
    raw = {k: total * w / scale for k, w in weights.items()}
    counts = {k: int(math.floor(v)) for k, v in raw.items()}
    rest = total - sum(counts.values())
    for k in sorted(raw, key=lambda k: (counts[k] - raw[k], k))[:rest]:
        counts[k] += 1
    return counts


def _interleave(counts: Dict[str, int]) -> List[str]:
    """A deterministic sequence in which every type is spread across all pages."""

    order = []
    for name, count in counts.items():
        order.extend(((j + 0.5) / count, name) for j in range(count))
    order.sort()
    return [name for _, name in order]


class EstateFabric(FakeFabric):
    """``FakeFabric`` with indexed item lookups, so a large tenant stays fast."""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self._index: Dict[Tuple[str, str], Dict[str, Any]] = {}
        self._by_name: Optional[Dict[str, List[Dict[str, Any]]]] = None
        self._indexed = -1

    def _reindex(self):
        size = sum(len(items) for items in self.items.values())
        if size != self._indexed:
            self._index = {
                (ws, item["id"]): item
                for ws, items in self.items.items()
                for item in items
            }
            self._by_name = {}
            for ws, items in self.items.items():
                for item in items:
                    self._by_name.setdefault(
                        str(item["displayName"]).casefold(), []
                    ).append(dict(item, workspaceId=ws))
            self._indexed = size

    def _item(self, workspace_id, item_id):
        self._reindex()
        return self._index.get((workspace_id, item_id))

    def find_items_by_name(self, name):
        self._reindex()
        return [dict(i) for i in self._by_name.get(str(name).casefold(), [])]


@dataclass
class Estate:
    """A generated account: routes, Fabric tenant and the expected outcomes."""

    routes: list
    fabric: EstateFabric
    type_counts: Dict[str, int]
    expected_objects: Dict[str, int]
    expected_by_disposition: Dict[str, int]
    merged_duplicate_assets: int
    asset_guids: Dict[str, List[str]] = field(default_factory=dict)
    page_size: int = 1000
    workspaces: List[str] = field(default_factory=list)

    @property
    def assets(self) -> int:
        return sum(self.type_counts.values())

    @property
    def expected_total(self) -> int:
        """Objects coverage counts: everything inventoried, twins counted once."""

        return sum(self.expected_objects.values()) - self.merged_duplicate_assets

    def keys_of(self, category: str) -> List[str]:
        """Data Map object keys of every asset generated in ``category``."""

        return [
            contract.object_key("data_map", "asset", g)
            for name, guids in self.asset_guids.items()
            if ASSET_TYPES[name].category == category
            for g in guids
        ]

    def keys_of_type(self, type_name: str) -> List[str]:
        """Data Map object keys of every asset generated as ``type_name``."""

        return [
            contract.object_key("data_map", "asset", g)
            for g in self.asset_guids.get(type_name, [])
        ]


def _page(values, offset, size):
    end = offset + size
    return values[offset:end]


def build_estate(
    assets: int,
    mix: Optional[Dict[str, float]] = None,
    page_size: int = 1000,
    trailing_token: bool = False,
    columns_every: int = 0,
    columns_per_table: int = 2,
    workspaces: int = 10,
    described_every: int = 2,
    tagged_every: int = 5,
    collections: int = 20,
    collection_page_size: int = 100,
    glossary_terms: int = 50,
    glossary_term_hits: int = 0,
    custom_classifications: int = 5,
    domains: int = 3,
    uc_terms: int = 10,
    cdes: int = 3,
    data_products: int = 2,
    uc_data_assets: int = 5,
    policies: int = 2,
    objectives: int = 2,
    uc_page_size: int = 100,
    deny: Tuple[str, ...] = (),
) -> Estate:
    """Generate an estate of ``assets`` Data Map assets plus its definitions.

    Parameters
    ----------
    assets : int
        Data Map assets returned by search (glossary-term hits come on top).
    mix : dict, default=None
        Weight per ``ASSET_TYPES`` name; defaults to ``DEFAULT_MIX``.
    page_size : int, default=1000
        The most hits one search page returns (the service maximum); requests for
        fewer get fewer.
    trailing_token : bool, default=False
        Also return a ``continuationToken`` with a full last page, answered by an
        empty page, as some services do at an exact page boundary.
    columns_every : int, default=0
        Every n-th table-like asset references ``columns_per_table`` columns
        through ``relationshipAttributes``; 0 generates no columns.
    deny : tuple, default=()
        Route fragments (for example ``"/account/collections"``) answered with 403.
    """

    counts = allocate(assets, mix or DEFAULT_MIX)
    sequence = _interleave(counts)
    ws_ids = [guid(0x33330000, w) for w in range(max(1, workspaces))]
    fabric = EstateFabric(
        workspaces=[
            {"id": fakes.WORKSPACE_ID, "name": "Governance Migration"},
            {"id": fakes.WS_SALES, "name": "Sales EMEA"},
        ]
        + [{"id": ws, "name": f"Estate {n}"} for n, ws in enumerate(ws_ids)]
    )
    for ws in ws_ids:
        fabric.items.setdefault(ws, [])
        fabric.workspace_domain[ws] = None

    classification_names = [f"CONTOSO.CLASS_{c}" for c in range(custom_classifications)]
    entities: Dict[str, Dict[str, Any]] = {}
    referred_of: Dict[str, Dict[str, Any]] = {}
    hits: List[Dict[str, Any]] = []
    asset_guids: Dict[str, List[str]] = {name: [] for name in counts}
    columns = 0
    table_index = 0
    collection_names = [fakes.ACCOUNT] + [f"coll-{c}" for c in range(collections - 1)]
    for index, type_name in enumerate(sequence):
        spec = ASSET_TYPES[type_name]
        g = guid(0xA0000000, index)
        asset_guids[type_name].append(g)
        attributes: Dict[str, Any] = {"name": f"{type_name}_{index}"}
        entity: Dict[str, Any] = {
            "guid": g,
            "typeName": type_name,
            "attributes": attributes,
        }
        if spec.fabric_kind:
            ws = ws_ids[index % len(ws_ids)]
            item_id = guid(0x44440000, index)
            segment, item_type = spec.fabric_kind
            attributes["qualifiedName"] = f"{PORTAL}/{ws}/{segment}/{item_id}"
            fabric.items[ws].append(
                {
                    "id": item_id,
                    "type": item_type,
                    "displayName": attributes["name"],
                    "description": "",
                    "tags": [],
                }
            )
            if described_every and index % described_every == 0:
                attributes["description"] = f"Curated {type_name} {index}"
            if tagged_every and index % tagged_every == 0:
                entity["labels"] = [f"estate-tag-{index % 7}"]
        else:
            attributes["qualifiedName"] = spec.qualified_name(index)
        if collection_names:
            entity["collectionId"] = collection_names[index % len(collection_names)]
        if classification_names and index % 11 == 0:
            entity["classifications"] = [
                {"typeName": classification_names[index % len(classification_names)]}
            ]
        if spec.table_like and columns_every:
            if table_index % columns_every == 0:
                refs = {}
                for c in range(columns_per_table):
                    cg = guid(0xC0000000 + c, index)
                    refs[cg] = {
                        "guid": cg,
                        "typeName": f"{type_name.rsplit('_', 1)[0]}_column",
                        "attributes": {
                            "name": f"col{c}",
                            "qualifiedName": f"{attributes['qualifiedName']}#col{c}",
                        },
                    }
                entity["relationshipAttributes"] = {
                    "columns": [{"guid": cg} for cg in refs]
                }
                referred_of[g] = refs
                columns += len(refs)
            table_index += 1
        entities[g] = entity
        hits.append({"id": g, "entityType": type_name})
    # Glossary terms also come back from search; they are inventoried once, by the
    # glossary scope, and must not count as assets.
    term_guids = [guid(0x7E700000, t) for t in range(glossary_terms)]
    step = max(1, len(hits) // max(1, glossary_term_hits)) if hits else 1
    for n, tg in enumerate(term_guids[:glossary_term_hits]):
        hits.insert(
            min(len(hits), (n + 1) * step),
            {"id": tg, "objectType": "Glossary terms", "name": f"Term {n}"},
        )

    def search(call):
        body = call["json"] or {}
        limit = min(int(body.get("limit") or page_size), page_size)
        offset = int(str(body.get("continuationToken") or "o0")[1:])
        values = _page(hits, offset, limit)
        payload: Dict[str, Any] = {"value": values, "@search.count": len(hits)}
        end = offset + len(values)
        if end < len(hits) or (trailing_token and values and end == len(hits)):
            payload["continuationToken"] = f"o{end}"
        return FakeResponse(200, payload, text=_TEXT)

    def bulk(call):
        guids = call["params"].get("guid") or []
        found = [entities[x] for x in guids if x in entities]
        referred: Dict[str, Any] = {}
        for x in guids:
            referred.update(referred_of.get(x, {}))
        return FakeResponse(
            200, {"entities": found, "referredEntities": referred}, text=_TEXT
        )

    def limit_offset(values):
        def answer(call):
            limit = int(call["params"].get("limit") or 1000)
            offset = int(call["params"].get("offset") or 0)
            return FakeResponse(200, _page(values, offset, limit), text=_TEXT)

        return answer

    def skip_top(values):
        def answer(call):
            top = int(call["params"].get("top") or uc_page_size)
            skip = int(call["params"].get("skip") or 0)
            return FakeResponse(
                200, {"value": _page(values, skip, min(top, uc_page_size))}, text=_TEXT
            )

        return answer

    collection_values = [{"name": fakes.ACCOUNT, "friendlyName": "Root"}] + [
        {
            "name": name,
            "friendlyName": name.title(),
            "parentCollection": {"referenceName": fakes.ACCOUNT},
        }
        for name in collection_names[1:]
    ]
    collection_values = collection_values[:collections]
    collections_url = f"https://{fakes.ACCOUNT}.purview.azure.com/account/collections"

    def account_collections(call):
        offset = int(str(call["params"].get("$skipToken") or "s0")[1:])
        values = _page(collection_values, offset, collection_page_size)
        payload: Dict[str, Any] = {"value": values}
        end = offset + len(values)
        if end < len(collection_values):
            payload["nextLink"] = (
                f"{collections_url}?api-version=2019-11-01-preview&$skipToken=s{end}"
            )
        return FakeResponse(200, payload, text=_TEXT)

    policy_values = [
        {"id": guid(0x90100000, p), "name": f"Policy {p}"} for p in range(policies)
    ]

    def uc_policies(call):
        offset = int(str(call["params"].get("skipToken") or "p0")[1:])
        values = _page(policy_values, offset, uc_page_size)
        payload: Dict[str, Any] = {"values": values}
        if offset + len(values) < len(policy_values):
            payload["skipToken"] = f"p{offset + len(values)}"
        return FakeResponse(200, payload, text=_TEXT)

    domain_ids = [guid(0xD0000000, d) for d in range(domains)]
    domain_values = [
        {"id": d, "name": f"Domain {n}", "description": f"Domain {n}"}
        for n, d in enumerate(domain_ids)
    ]

    def in_domain(n):
        return {"domain": domain_ids[n % len(domain_ids)]} if domain_ids else {}

    uc_term_values = [
        dict({"id": guid(0x7E710000, t), "name": f"UC term {t}"}, **in_domain(t))
        for t in range(uc_terms)
    ]
    cde_values = [
        dict({"id": guid(0xCDE00000, c), "name": f"CDE {c}"}, **in_domain(c))
        for c in range(cdes)
    ]
    product_values = [
        dict({"id": guid(0xDA700000, p), "name": f"Product {p}"}, **in_domain(p))
        for p in range(data_products)
    ]
    objective_values = [
        dict(
            {"id": guid(0x0B100000, o), "definition": f"Objective {o}"}, **in_domain(o)
        )
        for o in range(objectives)
    ]
    # Unified Catalog data assets that mirror Data Map assets (merged in coverage).
    twin_targets = [g for g in entities][:uc_data_assets]
    data_asset_values = [
        dict(
            {
                "id": guid(0xDA0A0000, n),
                "name": entities[g]["attributes"]["name"],
                "source": {
                    "assetId": g,
                    "assetType": entities[g]["typeName"],
                    "fqn": entities[g]["attributes"]["qualifiedName"],
                },
            },
            **in_domain(n),
        )
        for n, g in enumerate(twin_targets)
    ]

    def relationships(call):
        kind = call["params"].get("entityType")
        if kind not in ("DATAPRODUCT", "TERM", "CRITICALDATACOLUMN", "DATACOLUMN"):
            return FakeResponse(400, {"error": {"code": "DataCatalogInvalidEntity"}})
        return FakeResponse(200, {"value": []}, text=_TEXT)

    glossary_guid = guid(0x61000000, 0)
    term_values = [
        {"guid": tg, "name": f"Term {t}", "status": "Approved"}
        for t, tg in enumerate(term_guids)
    ]
    typedefs = {
        "classificationDefs": [
            {"name": name, "description": "Custom classification"}
            for name in classification_names
        ]
        + [{"name": "MICROSOFT.PERSONAL.UNUSED", "description": "Built in"}],
        "businessMetadataDefs": [
            {"name": "DataSteward", "attributeDefs": [{"name": "Team"}]}
        ],
    }
    routes = [
        ("GET", "/types/typedefs", FakeResponse(200, typedefs)),
        ("POST", "/search/query", search),
        ("GET", "/entity/bulk", bulk),
        ("GET", f"/glossary/{glossary_guid}/terms", limit_offset(term_values)),
        ("GET", f"/glossary/{glossary_guid}/categories", limit_offset([])),
        (
            "GET",
            "/atlas/v2/glossary",
            limit_offset([{"guid": glossary_guid, "name": "Business Glossary"}]),
        ),
        ("GET", "/account/collections", account_collections),
        ("GET", "/businessdomains", skip_top(domain_values)),
        ("GET", "/catalog/terms", skip_top(uc_term_values)),
        ("GET", "/criticalDataElements", skip_top(cde_values)),
        ("GET", "/dataProducts", skip_top(product_values)),
        ("GET", "/relationships", relationships),
        ("GET", "/dataAssets", skip_top(data_asset_values)),
        ("GET", "/catalog/policies", uc_policies),
        ("GET", "/policyStore/metadataPolicies", FakeResponse(200, {"values": []})),
        ("GET", "/objectives", skip_top(objective_values)),
    ]
    routes = [(m, f, fakes.denied() if f in deny else a) for m, f, a in routes]

    expected_objects = {
        "asset": assets,
        "column": columns,
        "glossary": 1,
        "glossary_term": glossary_terms,
        "classification": len(classification_names),
        "custom_attribute_template": 1,
        "collection": len(collection_values),
        "governance_domain": domains,
        "term": uc_terms,
        "critical_data_element": cdes,
        "data_product": data_products,
        "data_asset": len(data_asset_values),
        "policy": policies,
        "objective": objectives,
    }
    expected_by_disposition = {d: 0 for d in contract.DISPOSITIONS}
    for name, count in counts.items():
        expected_by_disposition[ASSET_TYPES[name].disposition] += count
    for object_type, count in expected_objects.items():
        if object_type in DEFINITION_DISPOSITIONS:
            expected_by_disposition[DEFINITION_DISPOSITIONS[object_type]] += count
    return Estate(
        routes=routes,
        fabric=fabric,
        type_counts=counts,
        expected_objects=expected_objects,
        expected_by_disposition=expected_by_disposition,
        merged_duplicate_assets=len(data_asset_values),
        asset_guids=asset_guids,
        page_size=page_size,
        workspaces=ws_ids,
    )


def make_estate_session(
    estate: Estate, store=None, token=None, migration_id=None, **source_options
):
    """A ``MigrationSession`` over ``estate`` (as ``fakes.make_session``), plus its HTTP fake."""

    from sempy_labs.migration._purview_to_fabric._engine import MigrationSession
    from sempy_labs.migration._purview_to_fabric._http import PurviewClient, RateLimiter
    from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore

    http = FakeSession(estate.routes)
    token = token or fakes.FakeTokenProvider()
    client = PurviewClient(
        http,
        token,
        rate_limiter=RateLimiter(limits={}),
        max_retries=1,
        sleep=lambda _: None,
    )
    options = {"read_workers": 2}
    options.update(source_options)
    session = MigrationSession(
        fakes.ACCOUNT,
        store if store is not None else MemoryStateStore(),
        estate.fabric,
        token,
        purview_client=client,
        migration_id=migration_id,
        source_options=options,
    )
    return session, http
