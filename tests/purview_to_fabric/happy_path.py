"""A small, clean happy-path estate: Contoso's Purview account moving into Fabric.

Used by the at-a-glance UI tests, the offline preview and screenshots. It shows each
kind of decision once, with good names and clear mappings: confident landings first
(a data lake that becomes shortcuts in an existing lakehouse, a SQL database that
becomes a mirrored database, a governance domain that reuses a Fabric domain),
governance concepts Fabric cannot receive yet (a business glossary, classifications,
a data product), then Medium and Low decisions and guided work. All identifiers are
synthetic; nothing here reaches a network.
"""

import uuid
from typing import Any, Dict, List, Optional, Tuple

from tests.purview_to_fabric import fakes
from tests.purview_to_fabric.fakes import FakeResponse

ACCOUNT = "contoso-purview"
DOMAIN_SALES = "aaaaaaaa-1111-0000-0000-000000000001"
DOMAIN_PLANT = "aaaaaaaa-1111-0000-0000-000000000002"
PRODUCT_C360 = "dddddddd-1111-0000-0000-000000000001"


def uid(name: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_DNS, "pv2fab-happy/" + name))


def _entity(guid, type_name, name, qn, collection, description=None, **extra):
    entity = {
        "guid": guid,
        "typeName": type_name,
        "attributes": {"name": name, "qualifiedName": qn},
        "collectionId": collection,
    }
    if description:
        entity["attributes"]["description"] = description
    label = extra.pop("sensitivity", None)
    if label:
        entity["attributes"]["sensitivityLabel"] = label
    entity.update(extra)
    return entity


def _terms(*names):
    return [{"termGuid": TERMS[n][0], "displayText": n} for n in names]


def _classes(*names):
    return [{"typeName": n} for n in names]


OWNER = {"Owner": [{"id": "oid-ana", "info": "Ana Ruiz"}]}
# Business glossary: name -> (guid, definition, abbreviation).
TERMS = {
    "Customer": ("t-customer", "A person or company that buys from Contoso.", "CUST"),
    "Order": ("t-order", "A confirmed request to buy products.", None),
    "Revenue": ("t-revenue", "Income from sales before costs.", None),
    "Product": ("t-product", "An item Contoso sells.", None),
    "Return": ("t-return", "A product a customer sends back.", None),
    "Invoice": ("t-invoice", "A bill sent to a customer for an order.", None),
    "Ledger": ("t-ledger", "The record of every financial transaction.", "GL"),
    "Production line": ("t-line", "A set of machines that makes one product.", None),
}
CLASSIFICATIONS = [
    ("MICROSOFT.PERSONAL.EMAIL", "Email address"),
    ("MICROSOFT.PERSONAL.PHONE_NUMBER", "Phone number"),
    ("MICROSOFT.FINANCIAL.CREDIT_CARD_NUMBER", "Credit card number"),
    ("CONTOSO.POSTAL_CODE", "Postal code (Contoso)"),
]


def entities() -> Dict[str, Dict[str, Any]]:
    sales = "https://contososales.dfs.core.windows.net/curated"
    fin = "https://contosofin.dfs.core.windows.net/ledger"
    sql = "mssql://contoso-sales.database.windows.net/SalesDB"
    snow = "snowflake://contoso.snowflakecomputing.com/databases/FINANCE_DW/schemas/PUBLIC/tables"
    found = [
        _entity(
            "h-orders",
            "azure_datalake_gen2_path",
            "orders",
            f"{sales}/orders",
            "sales",
            "Confirmed customer orders, one row per order line.",
            meanings=_terms("Order", "Customer"),
            contacts=OWNER,
        ),
        _entity(
            "h-customers",
            "azure_datalake_gen2_path",
            "customers",
            f"{sales}/customers",
            "sales",
            "Customer master data, one row per customer.",
            meanings=_terms("Customer"),
            contacts=OWNER,
            classifications=_classes(
                "MICROSOFT.PERSONAL.EMAIL", "MICROSOFT.PERSONAL.PHONE_NUMBER"
            ),
        ),
        _entity(
            "h-products",
            "azure_datalake_gen2_path",
            "products",
            f"{sales}/products",
            "sales",
            "The product catalog.",
            labels=["certified"],
            meanings=_terms("Product"),
        ),
        _entity(
            "h-returns",
            "azure_datalake_gen2_path",
            "returns",
            f"{sales}/returns",
            "sales",
            "Products customers sent back.",
            meanings=_terms("Return"),
        ),
        _entity(
            "h-salesdb",
            "azure_sql_db",
            "SalesDB",
            sql,
            "sales",
            "The sales system of record.",
            sensitivity=fakes.LABEL_CONFIDENTIAL,
            labels=["certified"],
            contacts=OWNER,
        ),
        _entity(
            "h-sql-orders",
            "azure_sql_table",
            "Orders",
            f"{sql}/dbo/Orders",
            "sales",
            "Order headers.",
            meanings=_terms("Order"),
        ),
        _entity(
            "h-sql-customers",
            "azure_sql_table",
            "Customers",
            f"{sql}/dbo/Customers",
            "sales",
            "Customer accounts.",
            meanings=_terms("Customer"),
            classifications=_classes("MICROSOFT.PERSONAL.EMAIL"),
        ),
        _entity(
            "h-sql-invoices",
            "azure_sql_table",
            "Invoices",
            f"{sql}/dbo/Invoices",
            "sales",
            "Invoices sent to customers.",
            meanings=_terms("Invoice"),
            classifications=_classes("MICROSOFT.FINANCIAL.CREDIT_CARD_NUMBER"),
        ),
        _entity(
            "h-gl",
            "azure_datalake_gen2_path",
            "gl_entries",
            f"{fin}/gl_entries",
            "finance",
            "General ledger entries.",
            meanings=_terms("Ledger"),
        ),
        _entity(
            "h-budgets",
            "azure_datalake_gen2_path",
            "budgets",
            f"{fin}/budgets",
            "finance",
            "Yearly budgets by cost center.",
        ),
        _entity(
            "h-snow-gl",
            "snowflake_table",
            "GL_BALANCES",
            f"{snow}/GL_BALANCES",
            "finance",
            "Month-end balances.",
            meanings=_terms("Ledger", "Revenue"),
        ),
        _entity(
            "h-snow-fx",
            "snowflake_table",
            "FX_RATES",
            f"{snow}/FX_RATES",
            "finance",
            "Daily exchange rates.",
        ),
        _entity(
            "h-line1",
            "aws_s3_v2_directory",
            "line1",
            "s3://iot-telemetry/line1/",
            "manufacturing",
            "Sensor readings from production line 1.",
            meanings=_terms("Production line"),
        ),
        _entity(
            "h-line2",
            "aws_s3_v2_directory",
            "line2",
            "s3://iot-telemetry/line2/",
            "manufacturing",
            "Sensor readings from production line 2.",
            classifications=_classes("CONTOSO.POSTAL_CODE"),
        ),
        _entity(
            "h-mara",
            "sap_ecc_table",
            "MARA",
            "sap_ecc://contoso_PRD_800_00/MARA",
            "manufacturing",
            "SAP material master.",
        ),
    ] + list(EXTRA_ENTITIES)
    return {e["guid"]: e for e in found}


# Entities added for one scenario (cleared by the factory that adds them).
EXTRA_ENTITIES: List[Dict[str, Any]] = []
ARCHIVE = "https://contososales.dfs.core.windows.net/archive"


def uncurated_entities(n: int = 3) -> List[Dict[str, Any]]:
    """Folders in the Sales archive that nobody described, owns, labels or uses."""

    return [
        _entity(
            f"h-old-{i}",
            "azure_datalake_gen2_path",
            f"export_{i}",
            f"{ARCHIVE}/export_{i}",
            "sales",
        )
        for i in range(n)
    ]


def with_uncurated(n: int = 3):
    """The happy path with ``n`` uncurated folders in the Sales account (FR-89)."""

    EXTRA_ENTITIES[:] = uncurated_entities(n)
    try:
        return controller()
    finally:
        EXTRA_ENTITIES.clear()


def policy_first():
    """The happy path as a first visit: Decide opens on Policy (AC-94.1)."""

    return controller(policy_first=True)


def _uc(values):
    def answer(call):
        return FakeResponse(200, {"value": values})

    return answer


# Account-level Unified Catalog lists an identity with only governance-domain roles
# cannot read ("Not authorized to access account"), as seen live.
ACCOUNT_LEVEL_UC = (
    "/catalog/terms",
    "/criticalDataElements",
    "/dataProducts",
    "/dataAssets",
    "/objectives",
)


def routes(domain_scoped: bool = False) -> List[Tuple[str, str, Any]]:
    """The estate's Purview API; ``domain_scoped`` denies the account-level UC lists."""

    if domain_scoped:
        forbidden = FakeResponse(
            403,
            {
                "error": {
                    "code": "Forbidden",
                    "message": "Not authorized to access account",
                }
            },
        )
        return [
            (m, path, forbidden if path in ACCOUNT_LEVEL_UC else answer)
            for m, path, answer in routes()
        ]
    data = entities()
    hits = [{"id": g} for g in data]

    def search(call):
        body = call["json"] or {}
        if body.get("continuationToken"):
            return FakeResponse(200, {"value": []})
        return FakeResponse(200, {"value": hits})

    def bulk(call):
        guids = call["params"].get("guid") or []
        return FakeResponse(
            200,
            {"entities": [data[g] for g in guids if g in data], "referredEntities": {}},
        )

    def relationships(call):
        if call["params"].get("entityType") not in (
            "DATAPRODUCT",
            "TERM",
            "CRITICALDATACOLUMN",
            "DATACOLUMN",
        ):
            return FakeResponse(400, {"error": {"code": "DataCatalogInvalidEntity"}})
        return FakeResponse(200, {"value": []})

    terms = [
        dict(
            {
                "guid": guid,
                "name": name,
                "status": "Approved",
                "longDescription": definition,
                "qualifiedName": f"{name}@Business glossary",
                "anchor": {"glossaryGuid": "glos-biz"},
            },
            **({"abbreviation": abbr} if abbr else {}),
            **(
                {"stewards": [{"id": "oid-ana"}]}
                if name in ("Customer", "Order")
                else {}
            ),
        )
        for name, (guid, definition, abbr) in TERMS.items()
    ]
    return [
        (
            "GET",
            "/types/typedefs",
            FakeResponse(
                200,
                {
                    "classificationDefs": [
                        {"name": n, "description": d} for n, d in CLASSIFICATIONS
                    ],
                    "businessMetadataDefs": [],
                },
            ),
        ),
        ("POST", "/search/query", search),
        ("GET", "/entity/bulk", bulk),
        ("GET", "/glossary/glos-biz/terms", FakeResponse(200, terms)),
        ("GET", "/glossary/glos-biz/categories", FakeResponse(200, [])),
        (
            "GET",
            "/atlas/v2/glossary",
            FakeResponse(200, [{"guid": "glos-biz", "name": "Business glossary"}]),
        ),
        (
            "GET",
            "/account/collections",
            FakeResponse(
                200,
                {
                    "value": [
                        {"name": ACCOUNT, "friendlyName": "Contoso"},
                        *(
                            {
                                "name": key,
                                "friendlyName": name,
                                "parentCollection": {"referenceName": ACCOUNT},
                            }
                            for key, name in (
                                ("sales", "Sales"),
                                ("finance", "Finance"),
                                ("manufacturing", "Manufacturing"),
                            )
                        ),
                    ]
                },
            ),
        ),
        (
            "GET",
            "/businessdomains",
            _uc(
                [
                    {
                        "id": DOMAIN_SALES,
                        "name": "Sales",
                        "description": "Everything Contoso sells and to whom.",
                        "status": "Published",
                        "contacts": {
                            "owner": [{"id": "oid-ana", "description": "Ana Ruiz"}]
                        },
                    },
                    {
                        "id": DOMAIN_PLANT,
                        "name": "Plant Ops",
                        "description": "Production lines and their telemetry.",
                        "status": "Published",
                    },
                ]
            ),
        ),
        ("GET", "/catalog/terms", _uc([])),
        ("GET", "/criticalDataElements", _uc([])),
        (
            "GET",
            "/dataProducts",
            _uc(
                [
                    {
                        "id": PRODUCT_C360,
                        "name": "Customer 360",
                        "domain": DOMAIN_SALES,
                        "status": "Published",
                        "type": "Analytical",
                        "description": "One trusted view of every customer.",
                        "endorsed": True,
                        "contacts": {
                            "owner": [{"id": "oid-ana", "description": "Ana Ruiz"}]
                        },
                    }
                ]
            ),
        ),
        ("GET", "/relationships", relationships),
        ("GET", "/dataAssets", _uc([])),
        ("GET", "/catalog/policies", lambda call: FakeResponse(200, {"values": []})),
        (
            "GET",
            "/policyStore/metadataPolicies",
            lambda call: FakeResponse(200, {"values": []}),
        ),
        ("GET", "/objectives", _uc([])),
    ]


class HappyFabric(fakes.FakeFabric):
    """Contoso's Fabric tenant: four domains, a few workspaces, clear connections."""

    SPACES = (
        # (workspace, domain, role, lakehouses)
        ("Sales", "Sales", "Contributor", ["lh_sales", "lh_sales_archive"]),
        ("Sales Sandbox", "Sales", "Viewer", ["lh_scratch"]),
        ("Finance Reporting", "Finance", "Contributor", ["lh_finance_reporting"]),
        ("Plant Operations", "Manufacturing", "Contributor", []),
        ("People Hub", "People", "Contributor", ["lh_people"]),
    )

    def __init__(self, **kwargs):
        spaces = [{"id": fakes.WORKSPACE_ID, "name": "Governance Migration"}] + [
            {"id": uid(n), "name": n} for n, _, _, _ in self.SPACES
        ]
        super().__init__(workspaces=spaces, **kwargs)
        self.domains = [
            {
                "id": uid("domain/" + d),
                "displayName": d,
                "description": "",
                "parentDomainId": None,
            }
            for d in ("Sales", "Finance", "Manufacturing", "People")
        ]
        self.workspace_domain = {fakes.WORKSPACE_ID: None}
        # The default identity's roles, when per-actor roles are not modelled.
        self.ws_roles = {fakes.WORKSPACE_ID: "Admin"}
        self.items = {fakes.WORKSPACE_ID: list(self.items.get(fakes.WORKSPACE_ID, []))}
        for name, domain, role, lakehouses in self.SPACES:
            self.workspace_domain[uid(name)] = uid("domain/" + domain)
            self.ws_roles[uid(name)] = role
            self.items[uid(name)] = [
                {
                    "id": uid(f"{name}/{lh}"),
                    "type": "Lakehouse",
                    "displayName": lh,
                    "description": "",
                    "tags": [],
                }
                for lh in lakehouses
            ]
        self.connections = {
            uid("conn/sales-lake"): {
                "id": uid("conn/sales-lake"),
                "displayName": "contososales lake",
                "connectivityType": "ShareableCloud",
                "connectionDetails": {
                    "type": "AzureDataLakeStorage",
                    "path": "https://contososales.dfs.core.windows.net",
                },
            },
            uid("conn/salesdb"): {
                "id": uid("conn/salesdb"),
                "displayName": "SalesDB",
                "connectivityType": "ShareableCloud",
                "connectionDetails": {
                    "type": "SQL",
                    "path": "contoso-sales.database.windows.net;SalesDB",
                },
            },
            uid("conn/fin-lake"): {
                "id": uid("conn/fin-lake"),
                "displayName": "contosofin finance lake",
                "connectivityType": "ShareableCloud",
                "connectionDetails": {
                    "type": "AzureDataLakeStorage",
                    "path": "https://finance-archive.dfs.core.windows.net",
                },
            },
        }

    def list_workspaces_detailed(self):
        if self.roles is not None:
            return super().list_workspaces_detailed()
        return [
            {
                "id": w["id"],
                "name": w["name"],
                "domainId": self.workspace_domain.get(w["id"]),
                "role": self.ws_roles.get(w["id"]) or "Admin",
            }
            for w in self.workspaces
        ]

    def workspace_roles(self):
        return {
            w["id"]: "read" if w["role"] == "Viewer" else "write"
            for w in self.list_workspaces_detailed()
        }

    def list_capacities(self):
        return [{"id": "cap-contoso", "displayName": "Contoso F64", "sku": "F64"}]


def make_session(
    store=None,
    fabric: Optional[HappyFabric] = None,
    domain_scoped: bool = False,
    **kwargs,
):
    """A MigrationSession over the happy-path estate, plus its HTTP session."""

    from sempy_labs.migration._purview_to_fabric._engine import MigrationSession
    from sempy_labs.migration._purview_to_fabric._http import PurviewClient, RateLimiter
    from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore

    http = fakes.FakeSession(routes(domain_scoped))
    token = kwargs.pop("token", None) or fakes.FakeTokenProvider()
    client = PurviewClient(
        http,
        token,
        rate_limiter=RateLimiter(limits={}),
        max_retries=1,
        sleep=lambda _: None,
    )
    session = MigrationSession(
        ACCOUNT,
        store if store is not None else MemoryStateStore(),
        fabric or HappyFabric(),
        token,
        purview_client=client,
        source_options={"read_workers": 2},
        **kwargs,
    )
    return session, http


def controller(
    widget=None,
    domain_scoped: bool = False,
    store=None,
    fabric: Optional["HappyFabric"] = None,
    actor: Optional[str] = None,
    plan: bool = True,
    policy_first: bool = False,
):
    """A controller connected to the happy-path estate, inventoried and planned.

    With ``store`` and ``fabric`` of another controller and an ``actor`` (a user
    principal name), it is that person opening the same migration: nothing is read
    from Purview again, the saved inventory is planned."""

    from sempy_labs.migration._purview_to_fabric import _widget
    from tests.purview_to_fabric.test_widget import _stand_in

    widget = widget or _stand_in()
    shared = fabric is not None
    fabric = fabric or HappyFabric()
    if actor:
        fabric._actor = actor
    store_holder: Dict[str, Any] = {}

    def factory(form, *args, **kwargs):
        if "session" not in store_holder:
            store_holder["session"] = make_session(
                store=store,
                fabric=fabric,
                domain_scoped=domain_scoped,
                **({"token": fakes.FakeTokenProvider(name=actor)} if actor else {}),
            )[0]
        return store_holder["session"]

    def lakehouses(workspace_id):
        return [
            {"id": i["id"], "name": i["displayName"]}
            for i in fabric.items.get(workspace_id, [])
            if i.get("type") == "Lakehouse"
        ]

    ctl = _widget.MigrationController(
        widget, factory, fabric.list_workspaces, lakehouses
    )
    # Decide opens on Policy on a first visit (AC-94.1); other tests start on What's left.
    ctl.open_policy_first = policy_first
    ctl.handle(
        {
            "action": "connect",
            "form": {"purview_account": ACCOUNT, "lakehouse_id": "lh"},
        }
    )
    if not shared:
        ctl.handle({"action": "inventory"})
    if plan:
        ctl.handle({"action": "plan"})
    return ctl, widget, fabric


def restarted_with_policy():
    """A migration with Microsoft default adopted, opened again after a kernel restart
    (Fabric round 13): Purview cannot be read and nothing is planned yet."""

    return needs_sign_in(profile="microsoft-default")


def inspector_destination():
    ctl, widget, fabric = controller()
    ctl.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    # Older saved rows can carry the full workspace option and an empty input.
    op_id = "shortcut|data_map:asset:h-orders"
    workspace_option = {"value": uid("Sales"), "label": "Sales"}
    ctl._publish_plan(ctl.session.decide(op_id, "workspace", workspace_option))
    op = ctl._ctx.ops[op_id]
    op["destination"] = dict(op["destination"], workspace_id=workspace_option)
    next(i for i in op["inputs"] if i["aspect"] == "workspace")["value"] = ""
    widget.workspaces = []
    widget.lakehouses = {}
    return ctl, widget, fabric


def inspector_connection():
    """A shortcut whose connection you chose, with no connections listed yet (live
    round 4: the Why line showed the connection's ID)."""

    ctl, widget, fabric = controller()
    ctl.handle({"action": "policy_adopt", "profile": "microsoft-default"})
    op_id = "shortcut|data_map:asset:h-orders"
    lake = next(
        k
        for k, c in fabric.connections.items()
        if c.get("displayName") == "contososales lake"
    )
    ctl._publish_plan(ctl.session.decide(op_id, "connection", lake))
    widget.connections = []
    return ctl, widget, fabric


def fresh_notebook(reopen=False):
    """A new notebook on Connect: nothing connected yet, the notebook workspace chosen
    and its workspaces listed, as the launcher opens it."""

    from sempy_labs.migration._purview_to_fabric import _widget
    from tests.purview_to_fabric.test_widget import _stand_in

    widget = _stand_in()
    if reopen:
        first, _, fabric = controller()
        store = first.session.store
        widget.expected_migration_id = first.session.state.migration["migration_id"]
    else:
        store, fabric = None, HappyFabric()
    fabric.notebook_tenant = lambda: {"id": uid("Tenant"), "domain": "contoso.com"}
    fabric.notebook_tenant_name = lambda _tenant: "Contoso"

    def factory(form, *args, **kwargs):
        return make_session(fabric=fabric, store=store)[0]

    def lakehouses(workspace_id):
        return [
            {"id": i["id"], "name": i["displayName"]}
            for i in fabric.items.get(workspace_id, [])
            if i.get("type") == "Lakehouse"
        ]

    ctl = _widget.MigrationController(
        widget, factory, fabric.list_workspaces, lakehouses
    )
    widget.workspaces = fabric.list_workspaces()
    widget.form = {
        "purview_account": ACCOUNT,
        "workspace_id": fakes.WORKSPACE_ID,
        "setup_workspace_id": fakes.WORKSPACE_ID,
    }
    widget.lakehouses = {fakes.WORKSPACE_ID: lakehouses(fakes.WORKSPACE_ID)}
    return ctl, widget, fabric


def reopening_notebook():
    return fresh_notebook(reopen=True)


def needs_sign_in(profile=None):
    """The saved migration opened again after a kernel restart: the notebook identity
    cannot read Purview, so a sign-in is needed (device code faked). With ``profile``
    that profile was adopted before the restart."""

    from sempy_labs.migration._purview_to_fabric import _widget
    from sempy_labs.migration._purview_to_fabric._auth import (
        device_code_token_provider,
    )
    from tests.purview_to_fabric.test_device_code import (
        _FakeDeviceCredential,
        _NotebookIdentity,
    )
    from tests.purview_to_fabric.test_widget import _stand_in

    first, _, fabric = controller()
    if profile:
        first.handle({"action": "policy_adopt", "profile": profile})
    store = first.session.store
    migration_id = first.session.state.migration["migration_id"]

    def factory(form, *args, **kwargs):
        return make_session(
            store=store,
            fabric=fabric,
            token=_NotebookIdentity(),
            migration_id=migration_id,
        )[0]

    def device(tenant, prompt):
        return device_code_token_provider(
            tenant, prompt, credential_factory=_FakeDeviceCredential
        )

    widget = _stand_in()
    ctl = _widget.MigrationController(
        widget,
        factory,
        fabric.list_workspaces,
        lambda ws: [],
        device_code_provider=device,
    )
    ctl.handle(
        {
            "action": "connect",
            "form": {"purview_account": ACCOUNT, "lakehouse_id": "lh"},
        }
    )
    return ctl, widget, fabric


def domains_exist():
    """Both Purview governance domains already exist in Fabric by name (as in the lab),
    and the group gov-sales-admins exists."""

    ctl, widget, fabric = controller(plan=False)
    fabric.domains.append(
        {
            "id": uid("domain/Plant Ops"),
            "displayName": "Plant Ops",
            "description": "Production lines and their telemetry.",
            "parentDomainId": None,
        }
    )
    fabric.groups = [{"id": uid("group/gov-sales-admins"), "name": "gov-sales-admins"}]
    ctl.handle({"action": "plan"})
    return ctl, widget, fabric


SALES_NOTE = "Please confirm the Sales lakehouse with your team."


def ask_ren(ctl, widget) -> Dict[str, Any]:
    """Adi asks Ren to review where Sales lands (the recommended place)."""

    row = next(
        r
        for r in widget.decide["worklist"]["rows"]
        if r["type"] == "dest" and r["label"] == "Sales"
    )
    rec = row["rec"]
    value = {
        "workspace": {"id": rec["workspace"]["id"], "name": rec["workspace"]["name"]},
        "lakehouse": {"id": rec["lakehouse"]["id"], "name": rec["lakehouse"]["name"]},
    }
    ctl.handle(
        {
            "action": "ask",
            "row": row["id"],
            "person": "Ren (ren@contoso.com)",
            "note": SALES_NOTE,
            "mode": "review",
            "label": "Where it lands: Sales",
            "value": {"kind": "dest", "gid": row["gid"], "value": value},
            "value_label": "Sales \u203a lh_sales",
        }
    )
    return row


def ren_controller(plan: bool = True):
    """Ren opens the migration after Adi asked them to review where Sales lands."""

    adi, widget, fabric = controller()
    ask_ren(adi, widget)
    return controller(
        store=adi.session.store, fabric=fabric, actor="ren@contoso.com", plan=plan
    )


def domain_scoped_controller():
    """The same estate read by an identity with governance-domain roles only."""

    return controller(domain_scoped=True)


def ren_arrives():
    """Ren opens the migration on Home: the plan is not loaded yet."""

    return ren_controller(plan=False)


# -- Adi decides, Ren runs: Adi cannot write to the Sales workspace -----------------------
SALES_SHORTCUTS = ("h-customers", "h-orders", "h-products", "h-returns")


def adi_cannot_write(decide_connection: bool = True):
    """Adi (Viewer on 'Sales') has decided where Sales lands and which connection reads
    it; its four shortcuts are ready, but only for someone who can write to 'Sales'.

    Without ``decide_connection`` (as seen in Fabric) the connection is still open too:
    someone with write decides it and runs them."""

    fabric = HappyFabric()
    sales = next(w["id"] for w in fabric.list_workspaces() if w["name"] == "Sales")
    every = {w["id"]: "write" for w in fabric.list_workspaces()}
    fabric.roles = {
        "adi@contoso.com": dict(every, **{sales: "read"}),
        "ren@contoso.com": dict(every),
    }
    fabric.principals[sales] = [
        {
            "object_id": "oid-ren",
            "type": "User",
            "name": "Ren",
            "upn": "ren@contoso.com",
            "role": "Contributor",
        },
        {
            "object_id": "oid-adi",
            "type": "User",
            "name": "Adi",
            "upn": "adi@contoso.com",
            "role": "Viewer",
        },
    ]
    ctl, widget, fabric = controller(fabric=fabric, plan=False)
    ctl.handle({"action": "inventory"})
    ctl.handle({"action": "plan"})
    row = next(
        r
        for r in widget.decide["worklist"]["rows"]
        if r["type"] == "dest" and r["label"] == "Sales"
    )
    rec = row["rec"]
    ctl.handle(
        {
            "action": "dest_set",
            "gid": row["gid"],
            "value": {
                "workspace": {"id": rec["workspace"]["id"], "name": "Sales"},
                "lakehouse": {"id": rec["lakehouse"]["id"], "name": "lh_sales"},
            },
        }
    )
    if decide_connection:
        lake = next(
            k
            for k, c in fabric.connections.items()
            if c.get("displayName") == "contososales lake"
        )
        plan = ctl.session.decide_many(
            [
                (f"shortcut|data_map:asset:{g}", "connection", lake)
                for g in SALES_SHORTCUTS
            ]
        )
        ctl._publish_plan(plan)
    return ctl, widget, fabric


def adi_leaves_decisions():
    """Adi (Viewer on 'Sales') chose where Sales lands but not which connection reads
    it: the Sales work needs someone with write to decide what is left and run it."""

    return adi_cannot_write(decide_connection=False)


def ren_asked_to_run(plan=True, *, decide=None):
    """Adi asks Ren to approve and run the Sales shortcuts; Ren opens the migration."""

    adi, widget, fabric = adi_cannot_write()
    group = widget.tasks["handoff"]["blocked"][0]
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "run_ws": group["workspace_id"],
            "person": "Ren (ren@contoso.com)",
            "note": "You can write to Sales; please run these.",
            "label": f"{group['count']} operations in Sales",
            **({"decide": decide} if decide else {}),
        }
    )
    return controller(
        store=adi.session.store, fabric=fabric, actor="ren@contoso.com", plan=plan
    )


def ren_cold_start():
    return ren_asked_to_run(plan=False)


# -- The Fabric repro: Adi (Viewer on 'Finance Reporting') leaves the connection to Ren -----
FINANCE_SHORTCUTS = ("h-budgets", "h-gl")
FINANCE_MIRROR = "mirror|snowflake|contoso.snowflakecomputing.com|finance_dw"


def adi_finance_view_only():
    """Adi (Viewer on 'Finance Reporting') picks it for Finance (View only) and excludes
    the Finance mirror; the shortcuts' connection is still open."""

    fabric = HappyFabric()
    finance = uid("Finance Reporting")
    every = {w["id"]: "write" for w in fabric.list_workspaces()}
    fabric.roles = {
        "adi@contoso.com": dict(every, **{finance: "read"}),
        "ren@contoso.com": dict(every),
    }
    fabric.principals[finance] = [
        {
            "object_id": "oid-ren",
            "type": "User",
            "name": "Ren",
            "upn": "ren@contoso.com",
            "role": "Contributor",
        }
    ]
    ctl, widget, fabric = controller(fabric=fabric, plan=False)
    ctl.handle({"action": "inventory"})
    ctl.handle({"action": "plan"})
    row = next(
        r
        for r in widget.decide["worklist"]["rows"]
        if r["type"] == "dest" and r["label"] == "Finance"
    )
    lakehouse = uid("Finance Reporting/lh_finance_reporting")
    ctl.handle(
        {
            "action": "dest_set",
            "gid": row["gid"],
            "value": {
                "workspace": {"id": finance, "name": "Finance Reporting"},
                "lakehouse": {"id": lakehouse, "name": "lh_finance_reporting"},
            },
        }
    )
    ctl._publish_plan(ctl.session.decide(FINANCE_MIRROR, "include", False))
    return ctl, widget, fabric


def ren_asked_to_decide_and_run(ren_reads_denied: bool = False):
    """Adi asks Ren to decide the Finance connection and run it; Ren opens the migration
    (with ``ren_reads_denied``, Ren's own read of the lakehouse's shortcuts fails too).
    """

    adi, widget, fabric = adi_finance_view_only()
    group = widget.tasks["handoff"]["blocked"][0]
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "run_ws": group["workspace_id"],
            "person": "Ren (ren@contoso.com)",
            "note": "Please choose the Finance connection and run them.",
            "label": f"{group['count']} operations in Finance Reporting",
        }
    )
    if ren_reads_denied:
        fabric.fail["list_shortcuts"] = [fakes.fabric_error("denied", 403)] * 20
    return controller(
        store=adi.session.store, fabric=fabric, actor="ren@contoso.com", plan=False
    )


def policy_simulation_fails():
    """Microsoft default adopted, but simulating a draft fails (an unexpected error)."""

    ctl, widget, fabric = controller()
    ctl.handle({"action": "policy_adopt", "profile": "microsoft-default"})

    def fail(*_args, **_kwargs):
        raise RuntimeError("The simulation could not read the plan.")

    ctl.session.simulate_policy = fail
    return ctl, widget, fabric


def policy_data_fails_once():
    """The Policy view's first read fails (an unexpected error); Retry reads it again."""

    ctl, widget, fabric = controller()
    real = ctl._publish_policy_data
    calls = []

    def flaky(**extra):
        calls.append(extra)
        if len(calls) == 1:
            raise RuntimeError("The policy could not be read.")
        return real(**extra)

    ctl._publish_policy_data = flaky
    widget.policy = {}
    return ctl, widget, fabric


def owner_reopens_with_an_agent_review_and_approved_work():
    """The owner returns after Ren ran two shortcuts and Copilot requested review."""
    from sempy_labs.migration._purview_to_fabric._agent import PurviewToFabricSession
    from sempy_labs.migration._purview_to_fabric import _contract as contract

    ren, rw, fabric = ren_asked_to_decide_and_run()
    ren.handle({"action": "plan", "saved": True})
    connection = next(
        k
        for k, c in fabric.connections.items()
        if c["displayName"] == "contosofin finance lake"
    )
    ren._publish_plan(
        ren.session.decide_many(
            [
                (f"shortcut|data_map:asset:{g}", "connection", connection)
                for g in FINANCE_SHORTCUTS
            ]
        )
    )
    (asked,) = rw.tasks["handoff"]["for_me"]
    assert asked["ready"] == 2, rw.status
    ren.handle(
        {"action": "ask_approve", "ask_id": asked["id"], "digest": asked["digest"]}
    )
    for _ in range(10):
        ren.handle({"action": "execute"})
        if not rw.execution.get("running"):
            break
    assert rw.execution["run"]["applied"] == 2, rw.execution

    plan = ren.session.held_plan() or ren.session.plan()
    ready = next(
        op
        for op in plan["operations"]
        if op["status"] == "ready"
        and (ren.session.state.get("tasks", op["op_id"]) or {}).get("status")
        != contract.APPLIED
    )
    ren.session.approve([ready["op_id"]], plan=plan)
    store = ren.session.store
    agent = PurviewToFabricSession(ren.session, agent="GitHub Copilot")
    proposal = agent.propose(
        [{"intent": "wave", "op_id": ready["op_id"], "value": "Marketing"}],
        rationale="Review Marketing before the rest of the migration.",
    )
    agent.request_review(
        "Please review the Marketing proposal.", proposal["proposal_id"]
    )
    return controller(store=store, fabric=fabric, actor="adi@contoso.com", plan=False)


def owner_reopens_with_agent_proposals(count: int = 1):
    """The owner has the migration open when an agent records ``count`` proposals
    through ``purview_to_fabric_session(..., agent=...)`` (live run, 1221); the
    widget notices them on its next poll."""
    from sempy_labs.migration._purview_to_fabric._agent import PurviewToFabricSession

    ctl, _widget, fabric = controller()
    owner, widget, _ = controller(
        store=ctl.session.store, fabric=fabric, actor="adi@contoso.com", plan=False
    )
    owner.handle({"action": "plan", "saved": True})
    plan = ctl.session.held_plan() or ctl.session.plan()
    ops = [
        op for op in plan["operations"] if op["status"] in ("ready", "needs_decision")
    ]
    agent = PurviewToFabricSession(ctl.session, agent="GitHub Copilot")
    for i in range(count):
        agent.propose(
            [{"intent": "wave", "op_id": ops[i]["op_id"], "value": f"Pilot {i + 1}"}],
            rationale=f"Pilot wave {i + 1} first.",
        )
    owner.handle({"action": "poll_reviews"})
    return owner, widget, fabric


def owner_reopens_with_two_agent_proposals():
    return owner_reopens_with_agent_proposals(count=2)


def plan_preparation_fails():
    ctl, widget, fabric = controller(plan=False)

    def fail(**_kwargs):
        raise RuntimeError("The saved plan could not be opened.")

    ctl.session.plan_from_saved = fail
    return ctl, widget, fabric


def ren_with_a_handoff_and_a_review_request():
    """Live round 2: Adi hands Ren the Sales work by a picked label only (no identity),
    and an agent asks for a review. Ren's "waiting for you" must count what Requests
    lists, and the hand off must be listed."""
    from sempy_labs.migration._purview_to_fabric._agent import PurviewToFabricSession

    adi, widget, fabric = adi_cannot_write()
    group = widget.tasks["handoff"]["blocked"][0]
    adi.handle(
        {
            "action": "ask",
            "mode": "run",
            "run_ws": group["workspace_id"],
            "person": "P2F Ren (migration operator) \u00b7 ren@contoso.com",
            "label": f"{group['count']} operations in Sales",
        }
    )
    agent = PurviewToFabricSession(adi.session, agent="GitHub Copilot")
    agent.request_review("Please review the Sales hand off.")
    return controller(
        store=adi.session.store, fabric=fabric, actor="ren@contoso.com", plan=True
    )
