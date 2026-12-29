"""Migration coverage (spec FR-06, "MVP coverage contract").

Every inventoried object gets exactly one current outcome (AC-06.1), taken from
the spec's definitions/association table and, for technical assets, from its
source-coverage table. Percentages are only computed over a fully visible,
non-empty scope; otherwise they are reported as undefined (AC-06.3).
"""

import functools
import re
from typing import Any, Dict, Iterable, List, Optional, Tuple

from sempy_labs.migration._purview_to_fabric._contract import (
    COMPLETE_EXTRACTION_STATES,
    DISPOSITIONS,
    EXECUTE,
    GAP,
    GUIDED,
    NOT_EXTRACTED,
    PRESERVE,
    SKIPPED,
    STRETCH,
)

# ---------------------------------------------------------------------------
# Definitions and associations (object type -> capability, disposition)
# ---------------------------------------------------------------------------
# (capability label, disposition, destination or outcome, boundary)
DEFINITION_RULES: Dict[str, Tuple[str, str, str, str]] = {
    "governance_domain": (
        "Governance domains",
        EXECUTE,
        "Fabric domains/subdomains; create or approved reuse",
        "Respect destination limits; flattening is a user decision.",
    ),
    "glossary": (
        "Glossaries (Data Map)",
        PRESERVE,
        "Retained in migration state",
        "No native glossary creation; no tag stand-in.",
    ),
    "glossary_category": (
        "Glossary categories (Data Map)",
        PRESERVE,
        "Retained with their terms in migration state",
        "No native glossary creation; no tag stand-in.",
    ),
    "lineage_process": (
        "Lineage processes",
        PRESERVE,
        "Retained with their input and output identities",
        "Lineage is not migrated in this release; export it before retirement.",
    ),
    "glossary_term": (
        "Glossary terms (Data Map)",
        PRESERVE,
        "Export accessible definitions and asset/column relationships",
        "No native glossary creation. Later by default; optional tag mapping by policy.",
    ),
    "term": (
        "Glossary terms (Unified Catalog)",
        PRESERVE,
        "Export accessible definitions and asset/column relationships",
        "No native glossary creation. Later by default; optional tag mapping by policy.",
    ),
    "critical_data_element": (
        "Critical data elements",
        PRESERVE,
        "Retain definitions and associations",
        "No native glossary conversion. Later by default; optional tag mapping by policy.",
    ),
    "classification": (
        "Classification definitions",
        PRESERVE,
        "Retain source object and column identities",
        "No native classification conversion. Later by default; optional tag mapping by policy.",
    ),
    "custom_attribute_template": (
        "Custom attribute templates",
        PRESERVE,
        "Retain exact source metadata",
        "Workload-specific write support is not a universal MVP contract.",
    ),
    "column": (
        "Columns and column metadata",
        PRESERVE,
        "Retain exact source metadata",
        "Table/column descriptions are not a universal MVP write contract.",
    ),
    "data_product": (
        "Data products",
        PRESERVE,
        "Preserve product identity, endorsement, owners and member links",
        "No lakehouse, share or domain is used as a product substitute; "
        "endorsement is a guided review.",
    ),
    "collection": (
        "Collections",
        PRESERVE,
        "Retain organization context",
        "No grants, role migration or domain substitution.",
    ),
    "policy": (
        "Governance policies",
        PRESERVE,
        "Retain accessible security context",
        "No grants, role migration or policy translation.",
    ),
    "objective": (
        "OKRs and key results",
        PRESERVE,
        "Retain objectives, targets, progress and relationships",
        "No Fabric governance-OKR destination.",
    ),
}
UNKNOWN_TYPE_RULE = (
    "Unsupported or unknown metadata",
    PRESERVE,
    "Preserve the accessible payload and its type",
    "Never discarded and never reported as migrated.",
)

RELATIONSHIP_RULES: Dict[str, Tuple[str, str, str]] = {
    "tagged": (
        "Native Data Map asset tags",
        EXECUTE,
        "Fabric item tag on a matched supported item (no table/column tag writes)",
    ),
    "in_domain": (
        "Domain membership",
        EXECUTE,
        "Approved workspace-to-domain assignment after previewing affected items",
    ),
    "has_term": (
        "Term assignments (Data Map)",
        PRESERVE,
        "Retained. Later by default; optional tag mapping by policy",
    ),
    "related_term": (
        "Term assignments (Unified Catalog)",
        PRESERVE,
        "Retained. Later by default; optional tag mapping by policy",
    ),
    "related_critical_data_element": ("CDE assignments", PRESERVE, "Retained"),
    "related_data_product": ("Data-product membership", PRESERVE, "Retained"),
    "classified_as": (
        "Classification assignments",
        PRESERVE,
        "Retained with object and column identities. Later by default; optional tag mapping by policy",
    ),
    "contact": (
        "Owners, stewards and contacts",
        PRESERVE,
        "Source identities and roles retained; never turned into permissions",
    ),
    "in_collection": ("Collection membership", PRESERVE, "Retained"),
    "has_column": ("Asset columns", PRESERVE, "Retained"),
    "child_of": ("Hierarchy", PRESERVE, "Retained for mapping"),
    "same_as": ("Data Map / Unified Catalog identity links", PRESERVE, "Retained"),
}
DEFINITION_DOMAIN_RULE = (
    "Domain of terms, CDEs and data products",
    PRESERVE,
    "Retained with the definition",
)

# ---------------------------------------------------------------------------
# Source coverage and landing options (spec table)
# ---------------------------------------------------------------------------
# (source, landing disposition, destination, MVP behavior, stretch option)
_MS = "Data Source item via Metadata Sync (stretch)"
SOURCE_RULES: List[Tuple[str, str, str, str, Optional[str]]] = [
    (
        "Azure Blob Storage",
        EXECUTE,
        "OneLake shortcut",
        "Files paths expose files, not tables; Tables only for a verified table format/path.",
        None,
    ),
    (
        "Azure Cosmos DB for SQL API",
        EXECUTE,
        "Mirrored database",
        "Only supported NoSQL accounts, containers and regions.",
        None,
    ),
    (
        "Azure Data Explorer",
        GUIDED,
        "Kusto database shortcut (Real-Time Intelligence)",
        "Read-only database shortcut; no automated creation.",
        None,
    ),
    (
        "Azure Data Factory",
        PRESERVE,
        "Preserve only",
        "Preserve metadata and lineage; no pipeline conversion or lineage replay.",
        None,
    ),
    (
        "Azure Data Lake Storage Gen2",
        EXECUTE,
        "OneLake shortcut",
        "Shortcut to selected paths; Files versus Tables follows verified format/path rules.",
        _MS,
    ),
    (
        "Azure Data Share",
        PRESERVE,
        "Preserve only",
        "No migration of share definitions or sharing grants.",
        None,
    ),
    (
        "Azure Database for MySQL",
        EXECUTE,
        "Mirrored database (preview)",
        "Only supported service/version/authentication.",
        None,
    ),
    (
        "Azure Database for PostgreSQL",
        EXECUTE,
        "Mirrored database",
        "Only supported Flexible Server configurations and prepared sources.",
        None,
    ),
    (
        "Azure Databricks Hive Metastore",
        EXECUTE,
        "OneLake shortcut to eligible backing storage",
        "Only resolved, customer-approved storage paths; no Hive Metastore import.",
        None,
    ),
    (
        "Azure Databricks Unity Catalog",
        # Landing plans it as guided work unless it finds an existing mirrored
        # catalog or an external table (_landing.GUIDED_PATHS): Manual, as Plan says.
        GUIDED,
        "Existing mirrored catalog or eligible storage shortcut",
        "Match existing catalog items or use an eligible path; no generic mirror is created.",
        _MS,
    ),
    (
        "Azure Dedicated SQL pool (formerly SQL DW)",
        PRESERVE,
        "Preserve only",
        "No mirror or SQL-pool migration in the MVP.",
        None,
    ),
    ("Azure Files", GAP, "Preserve only", "No validated MVP landing path.", None),
    (
        "Azure Machine Learning",
        PRESERVE,
        "Preserve only",
        "No workspace, model or process conversion.",
        None,
    ),
    (
        "Azure SQL Database",
        EXECUTE,
        "Mirrored database",
        "After source preparation, identity, network and selected-table checks.",
        _MS,
    ),
    (
        "Azure SQL Managed Instance",
        EXECUTE,
        "Mirrored database",
        "Only supported instance, network, identity and table configurations.",
        None,
    ),
    (
        "Azure Synapse Analytics (Workspace)",
        PRESERVE,
        "Preserve only",
        "No workspace, pipeline, Spark or SQL-pool conversion.",
        None,
    ),
    (
        "Amazon RDS",
        GAP,
        "Preserve only",
        "A supported engine hosted on RDS is not a supported source.",
        None,
    ),
    ("Amazon Redshift", GAP, "Preserve only", "No validated MVP landing path.", None),
    ("Cassandra", GAP, "Preserve only", "No validated MVP landing path.", None),
    ("Db2", GAP, "Preserve only", "No validated MVP landing path.", None),
    (
        "Google BigQuery",
        EXECUTE,
        "Mirrored database",
        "Supported datasets/tables with an authorized connection; source costs disclosed.",
        None,
    ),
    (
        "Hive Metastore Database",
        EXECUTE,
        "OneLake shortcut to eligible backing storage",
        "Only explicit eligible storage paths.",
        None,
    ),
    ("MongoDB", GAP, "Preserve only", "No validated MVP landing path.", None),
    ("MySQL", GAP, "Preserve only", "No validated MVP landing path.", None),
    (
        "Oracle",
        EXECUTE,
        "Mirrored database",
        "Supported versions after LogMiner, logging, gateway and privileges are prepared.",
        None,
    ),
    ("PostgreSQL", GAP, "Preserve only", "No validated MVP landing path.", None),
    (
        "SAP Business Warehouse",
        GUIDED,
        "SAP Datasphere-mediated mirror",
        "Guided Datasphere setup; mirror only after landing-zone verification.",
        None,
    ),
    (
        "SAP HANA",
        GAP,
        "Preserve only",
        "Guided eligibility review for Datasphere-supported extraction.",
        None,
    ),
    (
        "Snowflake",
        EXECUTE,
        "Mirrored database or existing Iceberg/catalog representation",
        "Only supported objects.",
        _MS,
    ),
    (
        "SQL Server on Azure-Arc",
        EXECUTE,
        "Mirrored database if its engine qualifies",
        "Arc registration alone is insufficient.",
        None,
    ),
    (
        "SQL Server",
        EXECUTE,
        "Mirrored database",
        "Supported versions after edition, OS, change-feed and gateway checks.",
        _MS,
    ),
    ("Teradata", GAP, "Preserve only", "No validated MVP landing path.", None),
    (
        "Amazon S3",
        EXECUTE,
        "OneLake shortcut",
        "Approved bucket/prefix with a supported endpoint and usable connection.",
        None,
    ),
    (
        "Hadoop Distributed File System (HDFS)",
        GAP,
        "Preserve only",
        "No validated MVP landing path.",
        None,
    ),
    ("Airflow", PRESERVE, "Preserve only", "No DAG migration or lineage replay.", None),
    (
        "Dataverse",
        EXECUTE,
        "Shortcut to eligible managed-lake tables",
        "Eligible managed-lake tables; guided maker-portal preparation may be required.",
        None,
    ),
    ("Erwin", PRESERVE, "Preserve only", "No model conversion.", None),
    (
        "Fabric",
        EXECUTE,
        "Match existing Fabric items and supported subitems",
        "No duplicate resources; verify tenant, workspace, item and subitem identity.",
        None,
    ),
    ("Looker", GAP, "Preserve only", "No report or model migration.", None),
    (
        "Power BI",
        EXECUTE,
        "Match existing Fabric-tenant items",
        "No report/model duplication or cross-tenant migration.",
        None,
    ),
    ("Qlik Sense", GAP, "Preserve only", "No application or report conversion.", None),
    ("Salesforce", GAP, "Preserve only", "No validated MVP landing path.", None),
    (
        "SAP ECC",
        GUIDED,
        "SAP Datasphere-mediated mirror",
        "Guided source/Datasphere setup; landing only after verification.",
        None,
    ),
    (
        "SAP S/4HANA",
        GUIDED,
        "SAP Datasphere-mediated mirror",
        "Guided source/Datasphere setup; landing only after verification.",
        None,
    ),
    ("Tableau", GAP, "Preserve only", "No workbook or report conversion.", None),
]
UNRECOGNIZED_SOURCE = (
    "Custom Atlas entities or unrecognized source",
    PRESERVE,
    "Match an existing Fabric item only when identity is proven",
    "No validated landing path; a destination is never inferred from a similar name.",
    None,
)
_SOURCE_BY_NAME = {rule[0]: rule for rule in SOURCE_RULES + [UNRECOGNIZED_SOURCE]}

# Normalized asset type (lower-case, non-alphanumerics as "_") -> source.
# Ordered: the first matching pattern wins, so specific forms come first. Fabric and
# Power BI come first because their scan types embed other products' names
# (fabric_synapse_notebook, fabric_data_factory_pipeline, ...); vendor names that
# also appear inside other vendors' types are anchored to the start.
_SOURCE_PATTERNS: List[Tuple[str, str]] = [
    (r"^fabric|^ms_fabric|^microsoft_fabric|^onelake|^lakehouse", "Fabric"),
    (r"^powerbi|^power_bi", "Power BI"),
    (r"^azure_sql_mi|sql_managed_instance", "Azure SQL Managed Instance"),
    (
        r"^azure_synapse_dedicated|sql_dw|dedicated_sql",
        "Azure Dedicated SQL pool (formerly SQL DW)",
    ),
    (r"^azure_synapse|^synapse", "Azure Synapse Analytics (Workspace)"),
    (r"^azure_sql|azure_sql_database", "Azure SQL Database"),
    # Only the NoSQL (SQL) API is mirrored; the MongoDB and Cassandra APIs are not.
    (r"cosmos.*mongo", "MongoDB"),
    (r"cosmos.*cassandra", "Cassandra"),
    (r"^azure_cosmosdb|^cosmos", "Azure Cosmos DB for SQL API"),
    (r"^azure_data_explorer|^kusto|data_explorer", "Azure Data Explorer"),
    (r"^azure_data_factory|^adf_|data_factory", "Azure Data Factory"),
    (
        r"^azure_datalake_gen2|^adls_gen2|data_lake_storage_gen2|datalake_gen2",
        "Azure Data Lake Storage Gen2",
    ),
    # Purview registers Azure Blob Storage as azure_storage_account > azure_storage_service
    # > azure_blob_container > azure_blob_path.
    (
        r"^azure_blob|blob_storage|^azure_storage_(account|service)",
        "Azure Blob Storage",
    ),
    (r"^azure_data_share|data_share", "Azure Data Share"),
    (r"^azure_mysql|database_for_mysql", "Azure Database for MySQL"),
    (r"^azure_postgresql|database_for_postgresql", "Azure Database for PostgreSQL"),
    (
        r"databricks.*(unity|uc_)|unity_catalog|^databricks_(metastore|catalog)$",
        "Azure Databricks Unity Catalog",
    ),
    (r"databricks", "Azure Databricks Hive Metastore"),
    (r"^azure_file|file_share", "Azure Files"),
    (r"machine_learning|^azure_ml|^aml_", "Azure Machine Learning"),
    (r"^aws_rds|amazon_rds", "Amazon RDS"),
    (r"redshift", "Amazon Redshift"),
    (r"^aws_s3|amazon_s3|^s3_", "Amazon S3"),
    (r"cassandra", "Cassandra"),
    (r"^db2|_db2", "Db2"),
    (r"bigquery", "Google BigQuery"),
    (r"^hive|hive_metastore", "Hive Metastore Database"),
    (r"mongodb", "MongoDB"),
    (r"^mysql", "MySQL"),
    (r"^oracle", "Oracle"),
    (r"^postgresql|^postgres", "PostgreSQL"),
    (r"^sap_bw|sap_business_warehouse", "SAP Business Warehouse"),
    (
        r"^sap_s4|s_4hana|s4hana",
        "SAP S/4HANA",
    ),  # before "hana": S/4HANA is not SAP HANA
    (r"^sap_hana|(^|_)hana(_|$)", "SAP HANA"),
    (r"^sap_ecc", "SAP ECC"),
    (r"snowflake", "Snowflake"),
    (r"arc_sql|azure_arc", "SQL Server on Azure-Arc"),
    (r"^mssql|sql_server", "SQL Server"),
    (r"teradata", "Teradata"),
    (r"^hdfs|hadoop", "Hadoop Distributed File System (HDFS)"),
    (r"airflow", "Airflow"),
    (r"dataverse|^dynamics|common_data_service", "Dataverse"),
    (r"erwin", "Erwin"),
    (r"looker", "Looker"),
    (r"qlik", "Qlik Sense"),
    (r"salesforce", "Salesforce"),
    (r"tableau", "Tableau"),
]
_COMPILED_PATTERNS = [(re.compile(p), source) for p, source in _SOURCE_PATTERNS]

# Asset types that are files or folders: a shortcut to them exposes files, so
# their table/column metadata is never counted as migrated (AC-06.2).
_FILE_TYPE_PATTERN = re.compile(
    r"(_path|_resource_set|_file|_folder|_directory|_container|_filesystem)$"
)


def normalize_type(value: Optional[str]) -> str:
    return _normalized(value if isinstance(value, str) else str(value or ""))


@functools.lru_cache(maxsize=8192)
def _normalized(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", value.lower()).strip("_")


# Hosts that identify Fabric and Power BI items whatever their asset type is called.
_HOST_SOURCES = (
    (re.compile(r"^https?://(app|msit)\.fabric\.microsoft\.com/", re.I), "Fabric"),
    (
        re.compile(
            r"^(https|abfss)://(\w+@)?onelake\.(dfs|blob)\.fabric\.microsoft\.com", re.I
        ),
        "Fabric",
    ),
    (re.compile(r"^https?://(app|msit)\.powerbi\.com/", re.I), "Power BI"),
)


def source_for_type(
    asset_type: Optional[str], qualified_name: Optional[str] = None
) -> str:
    """The spec's Purview source row for an Atlas or Unified Catalog asset type.

    A Fabric or Power BI qualified name breaks ties: such items are classed as
    Fabric or Power BI even when their scan type embeds another product's name.
    """

    by_type = _source_for_type_name(asset_type)
    if by_type in ("Fabric", "Power BI") or not qualified_name:
        return by_type
    for pattern, source in _HOST_SOURCES:
        if pattern.search(str(qualified_name)):
            return source
    if by_type in _DATABRICKS_SOURCES and str(qualified_name).startswith(
        "databricks://"
    ):
        # Unity Catalog scans name metastore/catalog/schema paths; Hive Metastore objects
        # appear under the legacy ``hive_metastore`` catalog (or as hive types).
        hive = "hive" in normalize_type(asset_type) or bool(
            re.search(r"/(catalogs/)?hive_metastore(/|$)", str(qualified_name), re.I)
        )
        return _DATABRICKS_SOURCES[1] if hive else _DATABRICKS_SOURCES[0]
    return by_type


_DATABRICKS_SOURCES = (
    "Azure Databricks Unity Catalog",
    "Azure Databricks Hive Metastore",
)


def _source_for_type_name(asset_type: Optional[str]) -> str:
    return _source_for_normalized(normalize_type(asset_type))


@functools.lru_cache(maxsize=4096)
def _source_for_normalized(normalized: str) -> str:
    if normalized:
        for pattern, source in _COMPILED_PATTERNS:
            if pattern.search(normalized):
                return source
    return UNRECOGNIZED_SOURCE[0]


def is_file_type(asset_type: Optional[str]) -> bool:
    return bool(_FILE_TYPE_PATTERN.search(normalize_type(asset_type)))


def source_rule(source: str) -> Tuple[str, str, str, str, Optional[str]]:
    return _SOURCE_BY_NAME.get(source, UNRECOGNIZED_SOURCE)


def outcome_for(obj: Dict[str, Any]) -> Dict[str, Any]:
    """The single current outcome of one inventoried object (AC-06.1)."""

    object_type = obj.get("object_type")
    if object_type in ("asset", "data_asset"):
        source = source_for_type(obj.get("source_type"), obj.get("qualified_name"))
        name, disposition, destination, behavior, stretch = source_rule(source)
        note = behavior
        if is_file_type(obj.get("source_type")) and disposition == EXECUTE:
            note = (
                "Files only: a shortcut exposes these files, not verified tables; "
                "table/column metadata is not counted as migrated."
            )
        return {
            "capability": "Technical assets",
            "source": name,
            "disposition": disposition,
            "destination": destination,
            "note": note,
            "stretch": stretch,
        }
    capability, disposition, destination, boundary = DEFINITION_RULES.get(
        object_type, UNKNOWN_TYPE_RULE
    )
    return {
        "capability": capability,
        "source": None,
        "disposition": disposition,
        "destination": destination,
        "note": boundary,
        "stretch": None,
    }


def _canonical_assets(
    objects: List[Dict[str, Any]], relationships: List[Dict[str, Any]]
):
    """Unified Catalog data assets that mirror a Data Map asset are counted once."""

    keys = {o["object_key"] for o in objects}
    duplicates = {
        r["from_key"]
        for r in relationships
        if r.get("relation") == "same_as" and r.get("to_key") in keys
    }
    return [o for o in objects if o["object_key"] not in duplicates], len(duplicates)


_EXPERIENCES = {"data_map": "Data Map", "unified_catalog": "Unified Catalog"}
_WHY = {
    "denied": "access was denied (HTTP 401/403) to the Purview identity",
    "partial": "they were only partly read",
    "failed": "reading them failed",
}
_ROLE_HINT = {
    "data_map": "Data Map access comes from collection roles (Data Reader).",
    "unified_catalog": "Unified Catalog access is granted separately from Data Map "
    "collection roles, through governance-domain and catalog reader roles; a "
    "collection-scoped service principal typically has none.",
}
# The role that lets an identity read scopes it was denied (shown with access-only gaps).
ACCESS_HINT = {
    "data_map": "To read them, grant the identity Data Reader on the collections.",
    "unified_catalog": "To read them, add the identity to Unified Catalog's Global "
    "Catalog Readers; a Data Catalog Reader role on individual governance domains "
    "does not cover the account-wide lists.",
}


def words(entity) -> str:
    return str(entity or "").replace("_", " ")


def _incomplete_sentences(incomplete, extractions) -> List[str]:
    """Which experience and scopes are missing, why, and what still proceeds."""

    by_experience: Dict[str, Dict[str, List[str]]] = {}
    for e in incomplete:
        by_experience.setdefault(e.get("experience") or "", {}).setdefault(
            e.get("status") or "failed", []
        ).append(words(e.get("entity")))
    sentences = []
    for experience, statuses in by_experience.items():
        label = _EXPERIENCES.get(experience, words(experience) or "Source")
        for status, entities in statuses.items():
            sentences.append(
                f"{label} scopes not read completely ({', '.join(entities)}): "
                f"{_WHY.get(status, 'they could not be read')}."
            )
        if "denied" in statuses and experience in _ROLE_HINT:
            sentences.append(_ROLE_HINT[experience])
    return sentences + _unblocked(by_experience, extractions)


def _unblocked(missing, extractions) -> List[str]:
    """The experiences read completely: their migration proceeds."""

    sentences = []
    complete = sorted(
        {
            _EXPERIENCES.get(e.get("experience"), words(e.get("experience")))
            for e in extractions
            if e.get("status") in COMPLETE_EXTRACTION_STATES
        }
        - {_EXPERIENCES.get(x, words(x)) for x in missing}
    )
    if complete:
        sentences.append(
            f"{' and '.join(complete)} was read completely; its migration is not blocked "
            "by the missing scopes."
        )
    return sentences


def visibility(
    extractions: Iterable[Dict[str, Any]], snapshot_status: str
) -> Dict[str, Any]:
    """Whether the inventoried scope is completely visible (AC-03.2, AC-35.3)."""

    incomplete, limitations = [], []
    for extraction in extractions:
        status = extraction.get("status")
        if status == NOT_EXTRACTED:
            limitations.append(extraction)
        elif status == SKIPPED:
            limitations.append(extraction)
        elif status not in COMPLETE_EXTRACTION_STATES:
            incomplete.append(extraction)
    complete = not incomplete and snapshot_status == "complete"
    # Gaps that are only access denials are a permissions limit, not a failure: the
    # inventory read everything the identity may read. Visibility is still incomplete
    # (AC-03.2) and totals stay lower bounds (AC-06.3); only the severity differs.
    access_only = (
        bool(incomplete)
        and snapshot_status != "in_progress"
        and all(e.get("status") == "denied" for e in incomplete)
    )
    severity = "complete" if complete else "access" if access_only else "error"
    if snapshot_status == "in_progress":
        statement = (
            "The inventory was interrupted; only the scopes listed as read are known."
        )
    elif complete:
        statement = (
            "Every scope this identity could request was read completely. Coverage covers "
            "what this identity can see; it is not a tenant-wide completeness claim."
        )
    elif access_only:
        by_experience: Dict[str, List[str]] = {}
        for e in incomplete:
            by_experience.setdefault(e.get("experience") or "", []).append(
                words(e.get("entity"))
            )
        parts = [
            f"{len(names)} {_EXPERIENCES.get(x, words(x) or 'source')} "
            f"scope{'' if len(names) == 1 else 's'} ({', '.join(names)})"
            for x, names in by_experience.items()
        ]
        hints = [
            hint
            for x in by_experience
            for hint in (_ROLE_HINT.get(x), ACCESS_HINT.get(x))
            if hint
        ]
        statement = " ".join(
            [
                "Read everything this identity can access. Visibility is incomplete: "
                f"{' and '.join(parts)} "
                f"{'was' if len(incomplete) == 1 else 'were'} not readable with its "
                "permissions (access denied).",
                *hints,
                *_unblocked(by_experience, extractions),
                "Totals are lower bounds and percentages are undefined.",
            ]
        )
    else:
        statement = (
            "Visibility is incomplete: "
            + " ".join(_incomplete_sentences(incomplete, extractions))
            + " Totals are lower bounds and percentages are undefined."
        )
    return {
        "complete": complete,
        "severity": severity,
        "access_hint": [
            ACCESS_HINT[x]
            for x in sorted(
                {e.get("experience") for e in incomplete if e.get("status") == "denied"}
            )
            if x in ACCESS_HINT
        ],
        "incomplete_scopes": [
            {
                "entity": e.get("entity"),
                "experience": e.get("experience"),
                "status": e.get("status"),
                "detail": e.get("detail"),
            }
            for e in incomplete
        ],
        "limitations": [
            {
                "entity": e.get("entity"),
                "experience": e.get("experience"),
                "detail": e.get("detail"),
            }
            for e in limitations
        ],
        "statement": statement,
    }


def compute_coverage(
    objects: List[Dict[str, Any]],
    relationships: List[Dict[str, Any]],
    extractions: List[Dict[str, Any]],
    snapshot_status: str,
    critical_sources: Optional[Iterable[str]] = None,
) -> Dict[str, Any]:
    """Coverage by source, asset, metadata capability and visibility (FR-06)."""

    canonical, merged = _canonical_assets(objects, relationships)
    vis = visibility(extractions, snapshot_status)

    by_disposition = {d: 0 for d in DISPOSITIONS}
    capabilities: Dict[str, Dict[str, Any]] = {}
    sources: Dict[str, Dict[str, Any]] = {}
    asset_rows = []
    for obj in canonical:
        outcome = outcome_for(obj)
        by_disposition[outcome["disposition"]] += 1
        cap = capabilities.setdefault(
            outcome["capability"],
            {
                "capability": outcome["capability"],
                "kind": "definition",
                "dispositions": {},
                "count": 0,
                "destination": outcome["destination"],
            },
        )
        cap["count"] += 1
        cap["dispositions"][outcome["disposition"]] = (
            cap["dispositions"].get(outcome["disposition"], 0) + 1
        )
        if outcome["source"]:
            src = sources.setdefault(
                outcome["source"],
                {
                    "source": outcome["source"],
                    "disposition": outcome["disposition"],
                    "destination": outcome["destination"],
                    "behavior": source_rule(outcome["source"])[3],
                    "stretch": outcome["stretch"],
                    "assets": 0,
                    "file_assets": 0,
                },
            )
            src["assets"] += 1
            if is_file_type(obj.get("source_type")):
                src["file_assets"] += 1
            asset_rows.append(
                {
                    "object_key": obj["object_key"],
                    "name": obj.get("name"),
                    "qualified_name": obj.get("qualified_name"),
                    "source_type": obj.get("source_type"),
                    "experience": obj.get("experience"),
                    **outcome,
                }
            )

    for relationship in relationships:
        rule = RELATIONSHIP_RULES.get(relationship.get("relation"))
        from_type = str(relationship.get("from_key") or "").split(":")[1:2]
        if relationship.get("relation") == "in_domain" and from_type not in (
            ["asset"],
            ["data_asset"],
        ):
            # Only asset membership maps to a workspace-to-domain assignment; the
            # domain of a term, CDE or data product is part of its definition.
            rule = DEFINITION_DOMAIN_RULE
        label, disposition, destination = rule or (
            "Other relationships",
            PRESERVE,
            "Retained",
        )
        cap = capabilities.setdefault(
            label,
            {
                "capability": label,
                "kind": "association",
                "dispositions": {},
                "count": 0,
                "destination": destination,
            },
        )
        cap["count"] += 1
        cap["dispositions"][disposition] = cap["dispositions"].get(disposition, 0) + 1

    total = sum(by_disposition.values())
    if not vis["complete"]:
        percentages: Dict[str, Optional[float]] = {d: None for d in DISPOSITIONS}
        percentage_note = (
            "Undefined: the denominator is unknown because visibility is incomplete."
        )
    elif total == 0:
        percentages = {d: None for d in DISPOSITIONS}
        percentage_note = (
            "Undefined: no governed objects were found in a fully visible scope."
        )
    else:
        percentages = {
            d: round(100.0 * n / total, 1) for d, n in by_disposition.items()
        }
        percentage_note = None

    critical = set(critical_sources or [])
    critical_gaps = [
        s
        for s in sources.values()
        if s["source"] in critical and s["disposition"] in (GAP,)
    ]
    return {
        "visibility": vis,
        "total_objects": total,
        "total_is_lower_bound": not vis["complete"],
        "merged_duplicate_assets": merged,
        "by_disposition": by_disposition,
        "percentages": percentages,
        "percentage_note": percentage_note,
        "by_capability": sorted(
            capabilities.values(), key=lambda c: (c["kind"], c["capability"])
        ),
        "by_source": sorted(
            sources.values(), key=lambda s: (-s["assets"], s["source"])
        ),
        "assets": asset_rows,
        "critical_gaps": critical_gaps,
        "partner_consideration": (
            "Critical sources have no validated Fabric landing path. Consider a partner "
            "catalog for them; this report does not claim Fabric replaces them completely "
            "(threshold policy: spec OQ-03)."
            if critical_gaps
            else None
        ),
        "stretch_options": sorted(
            {s["source"] for s in sources.values() if s["stretch"]}
        ),
        "dispositions": list(DISPOSITIONS),
        "guided_sources": sorted(
            s["source"] for s in sources.values() if s["disposition"] == GUIDED
        ),
        "stretch_label": STRETCH,
    }
