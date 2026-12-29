"""Data landing planning (spec FR-21..FR-24, AC-07.2, AC-08.3, AC-09.2/09.3, AC-12.2).

Purview-scanned sources without a Fabric identity can land in Fabric as a
mirrored database (a replicated copy) or a OneLake shortcut (a reference), or
need guided setup outside this tool. Each landing unit becomes one reviewable
operation that states what is replicated or referenced, its ongoing load and
cost, the source protections that do not carry across, and the prerequisites
a person must complete. The tool creates a connection only when a person asks, never reuses
source credentials, and never widens a mirror's table scope or a shortcut's
path on its own. Nothing here writes to Fabric.
"""

import re
from typing import Any, Dict, List, Optional, Tuple

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._coverage import (
    is_file_type,
    normalize_type,
    source_for_type,
)
from sempy_labs.migration._purview_to_fabric import _destinations as destinations
from sempy_labs.migration._purview_to_fabric._effects import dispatch_record
from sempy_labs.migration._purview_to_fabric._fabric import (
    FabricOperationError,
    Unverifiable,
)
from sempy_labs.migration._purview_to_fabric._planning import (
    BLOCKED,
    DONE,
    DEFERRED,
    NEEDS_DECISION,
    PHASE_ASSOCIATIONS,
    PHASE_DEFINITIONS,
    READY,
    _block,
    _description_of,
    _op,
    source_label_of,
)

PHASE_DATA = "data"
# Destination reads an identity without access to the workspace may fail (a Viewer
# cannot list a lakehouse's shortcuts); someone who can write there reads them again.
SHORTCUTS_UNREADABLE = "Existing shortcuts in the lakehouse cannot be read."
LAKEHOUSE_UNREADABLE = "The target lakehouse cannot be read"
# A path a person completes outside this tool; it is never executed (AC-22.4).
GUIDED = "guided"
RUNNING_STATES = ("Starting", "Running", "Paused")
# A mirror may be deleted only when no replication is active or winding down (AC-33.3).
DELETABLE_STATES = ("Stopped", "Initialized", "Initializing")

_COMMON_SQL = [
    (
        "identity",
        "The source server's managed identity is enabled for Fabric mirroring",
    ),
    ("grants", "The connection's login has the permissions mirroring requires"),
    ("network", "Fabric can reach the source (public endpoint, VNet or gateway)"),
]
_GATEWAY = (
    "gateway",
    "An on-premises data gateway serves the connection and is online",
)
MIRROR_FAMILIES: Dict[str, Dict[str, Any]] = {
    "Azure SQL Database": {
        "type": "AzureSqlDatabase",
        "layout": "db_schema_table",
        "prereqs": _COMMON_SQL,
        "source_identity": True,
    },
    "Azure SQL Managed Instance": {
        "type": "AzureSqlMI",
        "layout": "db_schema_table",
        "prereqs": _COMMON_SQL,
        "source_identity": True,
    },
    "SQL Server": {
        "type": "MSSQL",
        "layout": "instance_db_schema_table",
        "prereqs": [
            (
                "version",
                "The SQL Server version, edition and OS are supported for mirroring",
            ),
            ("change_feed", "Change feed prerequisites are configured on the source"),
            _GATEWAY,
            ("grants", "The connection's login has the permissions mirroring requires"),
        ],
    },
    "SQL Server on Azure-Arc": {
        "type": "MSSQL",
        "layout": "instance_db_schema_table",
        "prereqs": [
            (
                "engine",
                "The underlying SQL Server engine qualifies (Arc registration alone does not)",
            ),
            ("change_feed", "Change feed prerequisites are configured on the source"),
            _GATEWAY,
        ],
    },
    "Azure Database for PostgreSQL": {
        "type": "AzurePostgreSql",
        "layout": "db_schema_table",
        "prereqs": [
            ("flexible", "The source is a supported Flexible Server configuration"),
            (
                "server_parameters",
                "Logical replication server parameters and extensions are set",
            ),
            (
                "managed_identity",
                "The server's system-assigned managed identity is enabled",
            ),
            ("grants", "The connection's role has the permissions mirroring requires"),
        ],
        # Like Azure SQL, the portal grants the server's managed identity Read and
        # Write on the mirrored database; a mirror created through the API does not.
        "source_identity": True,
    },
    "Azure Database for MySQL": {
        "type": "AzureMySql",
        "layout": "db_table",
        "preview": True,
        "prereqs": [
            (
                "supported",
                "The service version and authentication are supported by the preview",
            ),
            ("binlog", "Binary logging settings required by mirroring are configured"),
        ],
    },
    "Azure Cosmos DB for SQL API": {
        "type": "CosmosDb",
        "layout": "db_container",
        "needs_database": True,
        "prereqs": [
            ("nosql", "The account uses the NoSQL API in a supported region"),
            ("continuous_backup", "Continuous backup is enabled on the account"),
        ],
    },
    "Snowflake": {
        "type": "Snowflake",
        "layout": "db_schema_table",
        "needs_database": True,
        "egress": True,
        "prereqs": [
            (
                "warehouse",
                "The connection's Snowflake user has a warehouse and the required grants",
            ),
        ],
    },
    "Google BigQuery": {
        "type": "GoogleBigQuery",
        "layout": "dataset_table",
        "egress": True,
        "prereqs": [
            (
                "service_account",
                "The connection's service account has the required BigQuery permissions",
            ),
            ("change_history", "Change history is enabled on the selected tables"),
        ],
    },
    "Oracle": {
        "type": "Oracle",
        "layout": "schema_table",
        "prereqs": [
            ("logminer", "Archive logging and LogMiner are enabled"),
            _GATEWAY,
            ("grants", "The connection's user has the privileges mirroring requires"),
        ],
    },
}
TARGET_PROTECTION = (
    "target_protection",
    "Equivalent protection is set up and verified in Fabric for the replicated data",
)
SHORTCUT_FAMILIES = {
    "Azure Data Lake Storage Gen2": "adlsGen2",
    "Azure Blob Storage": "azureBlobStorage",
    "Amazon S3": "amazonS3",
    "Azure Databricks Hive Metastore": "storage",
    "Hive Metastore Database": "storage",
    "Dataverse": "dataverse",
}
_DATASPHERE = (
    "Set up SAP Datasphere replication into an ADLS landing zone; the Fabric-side SAP "
    "mirror follows only after the landing zone is verified."
)
DATABRICKS_UC = "Azure Databricks Unity Catalog"
GUIDED_PATHS = {
    "Azure Data Explorer": "Create a Kusto database shortcut in a Real-Time Intelligence "
    "eventhouse to this database. It is a read-only database shortcut, not a OneLake file "
    "shortcut, and is not created automatically.",
    "Azure Databricks Unity Catalog": "Use an existing mirrored Azure Databricks catalog in "
    "Fabric (match it on the Data tab) or an eligible storage path; no generic database "
    "mirror is created.",
    "SAP Business Warehouse": _DATASPHERE,
    "SAP ECC": _DATASPHERE,
    "SAP S/4HANA": _DATASPHERE,
}
SECURITY_GAP = (
    "Not carried over: source row-level security, column masking, object-level "
    "permissions and source auditing. Equivalent protection must be set up in Fabric "
    "(workspace roles, OneLake security, SQL analytics endpoint permissions) before the "
    "data is shared."
)
_QUALIFIED = re.compile(
    r"^(?P<scheme>[a-z0-9+.\-]+)://(?P<host>[^/]+)/?(?P<rest>.*)$", re.IGNORECASE
)
_TABLE_NAME = re.compile(r"^[A-Za-z0-9_]{1,256}$")
_INVALID_NAME = re.compile(r'[\\/:*?"<>|#%]')
# Fabric refuses these in shortcut names (ShortcutNameValidationError, seen live:
# '" \\ / : | < > * ? . % +'); '#' is kept out too, as in OneLake paths.
_INVALID_SHORTCUT = re.compile(r'[\\/:*?"<>|#%.+]')


def split_qualified_name(
    qualified_name: Optional[str],
) -> Optional[Tuple[str, str, List[str]]]:
    """``(scheme, host, path segments)`` of a qualified name, without a column part."""

    match = _QUALIFIED.match(str(qualified_name or "").split("#", 1)[0])
    if not match:
        return None
    segments = [s for s in match.group("rest").split("/") if s]
    return match.group("scheme").lower(), match.group("host").lower(), segments


# Keyword segments some Purview sources put before each name, e.g. Cosmos DB
# ``/dbs/<db>/colls/<container>`` and Snowflake ``/databases/<db>/schemas/<s>/tables/<t>``.
_PATH_KEYWORDS = {
    "dbs",
    "colls",
    "databases",
    "schemas",
    "tables",
    "views",
    "containers",
    "collections",
}


def logical_segments(segments: List[str]) -> List[str]:
    """The name segments of a qualified-name path, without keyword segments."""

    if (
        segments
        and len(segments) % 2 == 0
        and all(s.lower() in _PATH_KEYWORDS for s in segments[0::2])
    ):
        return segments[1::2]
    return segments


def source_server(host: Optional[str]) -> str:
    """An Azure SQL server's (managed instance's, PostgreSQL flexible server's) name: its
    system-assigned managed identity has the same name (``contoso.database.windows.net``
    -> ``contoso``)."""

    return str(host or "").split(".")[0]


def mirror_location(
    layout: str, segments: List[str]
) -> Optional[Tuple[Optional[str], str, str]]:
    """``(database, schema, table)`` of a table asset under a mirror layout."""

    segments = logical_segments(segments)
    if layout == "instance_db_schema_table":
        # SQL Server: mssql://<host>/<instance>/<database>/<schema>/<table>
        if len(segments) >= 4:
            return segments[-3], segments[-2], segments[-1]
        layout = "db_schema_table"
    if layout == "schema_table" and len(segments) >= 3:
        # Oracle: oracle://<host>:<port>/<service>/<schema>/<table>
        return segments[-3], segments[-2], segments[-1]
    if layout == "db_schema_table" and len(segments) >= 3:
        return segments[0], segments[1], segments[2]
    if layout == "db_table" and len(segments) >= 2:
        return segments[0], segments[0], segments[1]
    if layout == "db_container" and len(segments) >= 2:
        return segments[0], "", segments[1]
    if layout in ("schema_table", "dataset_table") and len(segments) >= 2:
        return None, segments[0], segments[1]
    return None


def table_label(schema: Optional[str], table: str) -> str:
    return f"{schema}.{table}" if schema else table


def mounted_names(definition: Optional[Dict[str, Any]]) -> Optional[List[str]]:
    """Selected tables of a mirror definition, or None when it mirrors all tables."""

    mounted = ((definition or {}).get("properties") or {}).get("mountedTables")
    if mounted is None:
        return None
    return sorted(
        table_label(
            ((t.get("source") or {}).get("typeProperties") or {}).get("schemaName"),
            ((t.get("source") or {}).get("typeProperties") or {}).get("tableName"),
        )
        for t in mounted
    )


def _is_table_format(asset: Dict[str, Any]) -> bool:
    """A storage path qualifies for a Tables shortcut only with a recorded Delta format."""

    payload = asset.get("payload") or {}
    attributes = payload.get("attributes") or {}
    values = (
        attributes.get("format"),
        attributes.get("fileFormat"),
        payload.get("format"),
        asset.get("source_type"),
    )
    return any("delta" in str(v or "").lower() for v in values)


_ROOT_TARGETS = ("adlsGen2", "azureBlobStorage", "amazonS3")


def _is_external_table(asset: Dict[str, Any]) -> bool:
    """A Unity Catalog table whose files live in customer storage (not a view)."""

    attributes = (asset.get("payload") or {}).get("attributes") or {}
    return (
        normalize_type(asset.get("source_type")).endswith("_table")
        and str(attributes.get("tableType") or "").upper() == "EXTERNAL"
    )


def shortcut_candidates(
    storage: List[Tuple[str, Dict[str, Any]]],
) -> List[Tuple[str, Dict[str, Any]]]:
    """The storage assets to propose shortcuts for: the deepest inventoried paths.

    A storage account or service has no container to reference, and a container
    or folder with inventoried paths below it would duplicate their shortcuts,
    so both are left out; their selected paths are proposed instead.
    """

    def path_of(asset):
        parsed = split_qualified_name(asset.get("qualified_name"))
        if parsed is None:
            return None
        return f"{parsed[1]}/" + "/".join(parsed[2]).lower()

    paths = [path_of(asset) for _, asset in storage]
    # Every proper folder prefix of every path: a path with a deeper path under it
    # is a parent folder (one set lookup each, not a comparison with every path).
    prefixes = {
        p[: i + 1] for p in paths if p for i, char in enumerate(p[:-1]) if char == "/"
    }
    result = []
    leaves = []
    for (source, asset), path in zip(storage, paths):
        parsed = split_qualified_name(asset.get("qualified_name"))
        rooted = SHORTCUT_FAMILIES.get(source, "storage") in _ROOT_TARGETS
        if rooted and parsed and not parsed[2]:
            continue
        if path and path.rstrip("/") + "/" in prefixes:
            continue
        if rooted and parsed:
            leaves.append((source, asset))
        else:
            result.append((source, asset))
    return result + _storage_targets(storage, leaves)


def _path_key(asset: Dict[str, Any]) -> Optional[Tuple[str, ...]]:
    """``(host, segment, ...)`` of a storage path, lower-cased; a resource set (a file
    pattern) is keyed by its fixed folder, the path its shortcut references."""

    parsed = split_qualified_name(asset.get("qualified_name"))
    if parsed is None:
        return None
    fixed = []
    for segment in parsed[2]:
        if "{" in segment:
            break
        fixed.append(segment.lower())
    return (parsed[1], *fixed)


_FILE_EXTENSION = re.compile(r"\.[A-Za-z0-9]{1,10}$")


def is_storage_file(asset: Dict[str, Any]) -> bool:
    """A single file (not a folder or a file pattern): Purview's ``isFile``, else a
    path whose last segment has a file extension."""

    attributes = (asset.get("payload") or {}).get("attributes") or {}
    flag = attributes.get("isFile")
    if isinstance(flag, bool):
        return flag
    qualified = str(asset.get("qualified_name") or "")
    if "{" in qualified or "resource_set" in str(asset.get("source_type") or ""):
        return False
    parsed = split_qualified_name(qualified)
    return bool(parsed and len(parsed[2]) > 1 and _FILE_EXTENSION.search(parsed[2][-1]))


def _storage_targets(
    storage: List[Tuple[str, Dict[str, Any]]],
    leaves: List[Tuple[str, Dict[str, Any]]],
) -> List[Tuple[str, Dict[str, Any]]]:
    """One shortcut per distinct storage target.

    A folder with an inventoried ``_delta_log`` is a Delta table: one shortcut to the
    table folder (a verified table path) replaces shortcuts to its log, partitions and
    files. Resource sets in one folder share that folder's shortcut, and a path under
    another proposed target is already exposed by it. Fabric refuses a shortcut to a
    single file (seen live: 'Shortcut creation currently is not allowed when the target
    is file'), so files share one shortcut to their folder; it keeps the first file's
    operation, so decisions about it still apply.
    """

    folders: Dict[Tuple[str, ...], Tuple[str, Dict[str, Any]]] = {}
    delta_roots = set()
    for source, asset in storage:
        if SHORTCUT_FAMILIES.get(source, "storage") not in _ROOT_TARGETS:
            continue
        key = _path_key(asset)
        if key is None or "{" in str(asset.get("qualified_name")):
            continue
        folders.setdefault(key, (source, asset))
        if len(key) > 2 and key[-1] == "_delta_log":
            delta_roots.add(key[:-1])
    delta_roots &= set(folders)

    def root_of(key):
        for size in range(2, len(key) + 1):
            if key[:size] in delta_roots:
                return key[:size]
        return key

    grouped: Dict[Tuple[str, ...], List[Tuple[str, Dict[str, Any]]]] = {}
    files: Dict[Tuple[str, ...], List[Dict[str, Any]]] = {}
    for source, asset in leaves:
        key = _path_key(asset)
        if key is not None and len(key) > 2 and is_storage_file(asset):
            key = key[:-1]
            files.setdefault(root_of(key), []).append(asset)
        if key is not None and len(key) > 1:
            grouped.setdefault(root_of(key), []).append((source, asset))
    folder_of_files = {
        k for k in grouped if files.get(k) and len(files[k]) == len(grouped[k])
    }
    # Only a real target covers what is below it: a folder holding files never
    # widens over other proposed targets.
    targets = set(grouped) - folder_of_files
    result = []
    for key in sorted(grouped):
        if any(key[:size] in targets for size in range(2, len(key))):
            continue
        in_folder = files.get(key)
        if in_folder and len(in_folder) == len(grouped[key]):
            source, asset = min(
                grouped[key], key=lambda entry: str(entry[1].get("qualified_name"))
            )
            asset = {
                **asset,
                "_file_folder": True,
                "_files": sorted(str(f.get("name") or "") for f in in_folder),
                # Sorted: never in the order the inventory happens to be read.
                "_covers": sorted(f["object_key"] for f in in_folder),
                "_hashes": sorted(
                    f["payload_hash"] for f in in_folder if f.get("payload_hash")
                ),
                # The folder also holds data with shortcuts of its own.
                "_file_overlap": any(
                    k != key and k[: len(key)] == key for k in grouped
                ),
            }
        else:
            source, asset = folders.get(key) or min(
                grouped[key], key=lambda entry: str(entry[1].get("qualified_name"))
            )
        if key in delta_roots:
            asset = {**asset, "_delta_root": True}
        result.append((source, asset))
    return result


def valid_shortcut_name(name: str, tables: bool) -> Optional[str]:
    """None when valid, otherwise why (a name is never changed silently, AC-23.4)."""

    if not name or name != name.strip():
        return "Shortcut names cannot be empty or start or end with a space."
    if len(name) > 256:
        return "Shortcut names are limited to 256 characters."
    if tables and not _TABLE_NAME.match(name):
        return "Table shortcut names may use letters, digits and underscores only."
    if _INVALID_SHORTCUT.search(name):
        return 'Fabric does not allow . + \\ / : * ? " < > | # % in shortcut names.'
    return None


def shortcut_name(raw: str, tables: bool) -> str:
    """A name Fabric accepts for a shortcut to ``raw``: characters it refuses become
    '_' (``invoices.csv`` becomes ``invoices_csv``); the rename is shown, never silent.
    """

    pattern = r"[^A-Za-z0-9_]" if tables else _INVALID_SHORTCUT.pattern
    return re.sub(pattern, "_", str(raw or "").strip())[:256] or "shortcut"


def _target_entry(target: Dict[str, Any]) -> Tuple[str, Dict[str, Any]]:
    """The ``(kind, properties)`` of a shortcut target; Fabric adds a ``type`` key."""

    return next(
        (k, v) for k, v in target.items() if k != "type" and isinstance(v, dict)
    )


def _target_detail(target: Optional[Dict[str, Any]]) -> bool:
    """Whether a listed shortcut target has its details (a listing leaves them out for
    targets the caller cannot access)."""

    if not isinstance(target, dict):
        return False
    return any(isinstance(v, dict) and v for k, v in target.items() if k != "type")


def target_text(target: Optional[Dict[str, Any]]) -> Optional[str]:
    if not target:
        return None
    kind, value = _target_entry(target)
    where = value.get("location") or value.get("environmentDomain") or ""
    rest = value.get("subpath") or (
        "/" + str(value["tableName"]) if value.get("tableName") else ""
    )
    return f"{kind}: {where}{rest}"


def same_target(
    existing: Optional[Dict[str, Any]], wanted: Optional[Dict[str, Any]]
) -> bool:
    """Whether an existing shortcut target is exactly the planned one."""

    if not existing or not wanted:
        return False
    kind, value = _target_entry(wanted)
    current = existing.get(kind) or {}
    return all(
        str(current.get(k) or "").rstrip("/").lower()
        == str(v or "").rstrip("/").lower()
        for k, v in value.items()
    )


class LandingPlanner:
    """Adds data-landing operations to a ``Planner`` (sharing its reads and decisions)."""

    def __init__(self, planner, matches: List[Dict[str, Any]], workspace_id):
        self.p = planner
        self.matches = matches
        self.workspace_id = workspace_id

    # -- shared inputs -------------------------------------------------------------------------
    def _checklist(self, op: Dict[str, Any], items) -> List[str]:
        """Guided prerequisites people record as done; returns the open ones (AC-21.2)."""

        open_items = []
        for key, label in items:
            record = self.p.decisions.record(op["op_id"], f"prereq:{key}")
            done = record is not None and bool(
                self.p.decisions.get(op["op_id"], f"prereq:{key}")
            )
            provenance = (record or {}).get("provenance") or {}
            op["checklist"].append(
                {
                    "key": key,
                    "label": label,
                    "done": done,
                    "by": provenance.get("actor") if done else None,
                    "at": provenance.get("decided_at") if done else None,
                }
            )
            if not done:
                open_items.append(label)
        return open_items

    def _connection(self, op: Dict[str, Any]) -> Optional[str]:
        """The chosen connection, verified usable by this identity (AC-21.1)."""

        connection_id = self.p.decisions.get(op["op_id"], "connection")
        op["inputs"].append(
            {
                "aspect": "connection",
                "label": "Fabric connection ID",
                "value": connection_id or "",
                "kind": "text",
            }
        )
        if not connection_id:
            _block(
                op,
                NEEDS_DECISION,
                "Choose the Fabric connection to use, or create one. Source credentials are never "
                "reused.",
            )
            return None
        connection, error = self.p._read(
            f"connection|{connection_id}",
            lambda: self.p.fabric.get_connection(connection_id),
        )
        if error is not None:
            # Who can use a connection is per person: the actor permission pass
            # (MigrationSession._annotate_connection_use) blocks the change for whoever
            # cannot, so a saved plan stays the same change for everyone (its
            # fingerprint never depends on who planned it).
            return connection_id
        details = connection.get("connectionDetails") or {}
        op["warnings"].append(
            f"Uses connection '{connection.get('displayName') or connection_id}' "
            f"({details.get('type') or 'unknown type'})."
        )
        return connection_id

    def _group_entry(self, op: Dict[str, Any]):
        """The operation's source group and the destination map's entry for it."""

        asset = next(
            (
                self.p.assets[k]
                for k in op.get("source_keys") or []
                if k in self.p.assets
            ),
            None,
        )
        parent, account = destinations.op_groups(op, asset)
        op["destination_group"] = parent
        if parent is None:
            return None, None
        op["destination_account"] = account
        collection = destinations.collection_of(parent)
        source = parent.split("|")[2]
        op["destination_group_label"] = (
            self.p.collection_name(collection) if collection else source
        )
        own = destinations.entry(self.p.decisions, account)
        if own:
            return account, own
        return parent, destinations.entry(self.p.decisions, parent)

    def _planned(self, kind: str, gid: str, destination: Dict[str, Any], title, **f):
        """One planned create per group and kind, shared by the group's operations."""

        key = f"{kind}|{contract.payload_hash(gid)[:12]}"
        found = next((o for o in self.p.ops if o["op_id"] == key), None)
        if found is not None:
            return found
        op = _op(
            key,
            kind,
            PHASE_DEFINITIONS,
            title,
            source_label=gid,
            destination=destination,
            destination_label=title,
            destination_group=gid,
            after={"name": destination.get("name")},
        )
        self.p._apply_edits(op)
        self.p.ops.append(op)
        return op

    def _planned_workspace(self, gid: str, entry: Dict[str, Any]) -> Dict[str, Any]:
        new = destinations.planned_workspace(entry) or {}
        op = self._planned(
            "create_workspace",
            gid,
            {"name": new.get("name"), "capacity_id": new.get("capacity_id")},
            f"Create workspace '{new.get('name')}'",
            requires="Permission to create workspaces and to assign the chosen capacity",
        )
        if op["status"] == READY and (op["destination"].get("name") or "").strip():
            op["warnings"] = [
                "Creates a workspace on capacity "
                f"'{new.get('capacity_name') or new.get('capacity_id')}'. "
                "Deleting it later is a manual step; this tool does not delete workspaces."
            ]
            op["irreversible"] = ["A created workspace is not removed by Undo."]
        domain_id = new.get("domain_id")
        if domain_id and not any(
            o["op_id"] == f"workspace_domain|new|{op['op_id']}" for o in self.p.ops
        ):
            assign = _op(
                f"workspace_domain|new|{op['op_id']}",
                "assign_workspace_domain",
                PHASE_ASSOCIATIONS,
                f"Assign the new workspace '{new.get('name')}' to a domain",
                source_label=gid,
                destination={
                    "workspace_id": {"op": op["op_id"]},
                    "domain": domain_id,
                },
                destination_label=f"New workspace '{new.get('name')}' \u2192 domain "
                f"'{new.get('domain_name') or domain_id}'",
                requires="Fabric administrator or administrator of the target domain",
                depends_on=[op["op_id"]],
                destination_group=gid,
            )
            self.p._apply_edits(assign)
            self.p.ops.append(assign)
        return op

    def _planned_lakehouse(self, gid, entry, workspace_ref) -> Dict[str, Any]:
        new = destinations.planned_lakehouse(entry) or {}
        op = self._planned(
            "create_lakehouse",
            gid,
            {"workspace_id": workspace_ref, "name": new.get("name")},
            f"Create lakehouse '{new.get('name')}'",
            requires="Contributor on the target workspace",
        )
        if isinstance(workspace_ref, dict):
            op["depends_on"] = [workspace_ref["op"]]
        return op

    def _workspace(self, op: Dict[str, Any]) -> Any:
        """The target workspace: the operation's own choice, else the destination map,
        else the legacy default. A planned workspace is a reference to its create."""

        gid, entry = self._group_entry(op)
        workspace_id = self.p.decisions.get(op["op_id"], "workspace")
        source = "operation" if workspace_id else None
        ws = (entry or {}).get("workspace") or {}
        if not workspace_id and ws.get("id"):
            workspace_id, source = ws["id"], "map"
        elif not workspace_id and ws.get("new"):
            create = self._planned_workspace(gid, entry)
            workspace_id, source = {"op": create["op_id"]}, "map"
            op["depends_on"] = sorted(set(op["depends_on"]) | {create["op_id"]})
        if not workspace_id:
            workspace_id, source = self.workspace_id, "default"
        op["destination_source"] = source
        op["inputs"].append(
            {
                "aspect": "workspace",
                "label": "Target workspace ID",
                "value": workspace_id if isinstance(workspace_id, str) else "",
                "kind": "text",
                # A workspace this plan creates: nothing to decide, its ID comes at run time.
                **({"planned": True} if isinstance(workspace_id, dict) else {}),
            }
        )
        return workspace_id

    def _lakehouse(self, op: Dict[str, Any], workspace_id: Any) -> Any:
        """The target lakehouse: the operation's own choice, else the destination map."""

        lakehouse_id = self.p.decisions.get(op["op_id"], "lakehouse")
        if not lakehouse_id:
            gid, entry = self._group_entry(op)
            ws = (entry or {}).get("workspace") or {}
            if op.get("destination_source") == "operation" and (
                ws.get("new")
                or str(ws.get("id") or self.workspace_id).casefold()
                != str(workspace_id).casefold()
            ):
                return None
            lh = (entry or {}).get("lakehouse") or {}
            if lh.get("id"):
                lakehouse_id = lh["id"]
            elif lh.get("new") and workspace_id:
                create = self._planned_lakehouse(gid, entry, workspace_id)
                lakehouse_id = {"op": create["op_id"]}
                op["depends_on"] = sorted(set(op["depends_on"]) | {create["op_id"]})
        return lakehouse_id

    def _new_op(self, op_id: str, kind: str, title: str, **fields) -> Dict[str, Any]:
        fields.setdefault("checklist", [])
        fields.setdefault("inputs", [])
        fields.setdefault("disclosures", [])
        op = _op(op_id, kind, PHASE_DATA, title, **fields)
        self.p._apply_edits(op)
        self.p.ops.append(op)
        return op

    # -- build -------------------------------------------------------------------------------
    def build(self) -> None:
        from sempy_labs.migration._purview_to_fabric._matching import (
            MATCHED,
            NOT_MATCHED_BY_CHOICE,
        )

        units: Dict[str, Dict[str, Any]] = {}
        storage: List[Tuple[str, Dict[str, Any]]] = []
        for match in self.matches:
            # Assets this migration landed stay here, so their landing stays verified.
            if match["status"] in (MATCHED, NOT_MATCHED_BY_CHOICE) and not match.get(
                "landed"
            ):
                continue
            asset = self.p.assets.get(match["source_key"]) or self.p.by_key.get(
                match["source_key"]
            )
            if asset is None:
                continue
            source = source_for_type(
                asset.get("source_type"), asset.get("qualified_name")
            )
            if source in MIRROR_FAMILIES:
                self._collect(units, source, asset)
            elif source in SHORTCUT_FAMILIES:
                storage.append((source, asset))
            elif source == DATABRICKS_UC and self._plan_catalog_reuse(asset):
                continue
            elif source == DATABRICKS_UC and _is_external_table(asset):
                # An external table's files can be referenced by a storage shortcut once
                # the customer approves its backing path (spec source row).
                storage.append((source, asset))
            elif source in GUIDED_PATHS:
                self._plan_guided(source, asset)
        candidates = shortcut_candidates(storage)
        # What each shortcut and mirror was planned from, so one of them can be planned
        # again alone after a local decision (_incremental.py).
        self.p.landing_units = {
            "shortcuts": {
                f"shortcut|{asset['object_key']}": (source, asset)
                for source, asset in candidates
            },
            "mirrors": dict(units),
        }
        for source, asset in candidates:
            self._plan_shortcut(source, asset)
        for unit in sorted(units.values(), key=lambda u: u["key"]):
            self._plan_mirror(unit)

    def _plan_guided(self, source: str, asset: Dict[str, Any]) -> None:
        self._new_op(
            f"guided|{asset['object_key']}",
            "guided_landing",
            f"Guided landing for '{asset.get('name')}'",
            source_keys=[asset["object_key"]],
            source_label=f"{asset.get('name')} ({source})",
            destination_label=source,
            disposition=contract.GUIDED,
            status=GUIDED,
            note=GUIDED_PATHS[source],
            requires="Done by a person outside this tool",
        )

    def _plan_catalog_reuse(self, asset: Dict[str, Any]) -> bool:
        """Record an existing mirrored Azure Databricks catalog for a Unity Catalog
        catalog (spec source row: match existing catalog items; AC-07.2)."""

        if not normalize_type(asset.get("source_type")).endswith("_catalog"):
            return False
        catalogs, _ = self.p._read(
            "databricks_catalogs", self.p.fabric.list_databricks_catalogs
        )
        name = str(asset.get("name") or "").casefold()
        existing = [
            c for c in catalogs or [] if str(c.get("catalogName")).casefold() == name
        ]
        op_id = f"mirror|uc_catalog|{asset['object_key']}"
        applied = self.p._applied_id(op_id)
        if not existing and not applied:
            return False
        op = self._new_op(
            op_id,
            "reuse_mirror",
            f"Reuse the mirrored catalog of '{asset.get('name')}' ({DATABRICKS_UC})",
            source_keys=[asset["object_key"]],
            source_label=f"{asset.get('name')} ({DATABRICKS_UC})",
            landing={
                "representation": "Mirrored Azure Databricks catalog",
                "metadata": "catalog sync",
            },
        )
        if applied:
            recorded = dispatch_record(self.p._latest_applied_task(op_id)) or {}
            op.update(
                status=DONE,
                destination=dict(recorded.get("destination") or {}, item_id=applied),
                destination_label="Existing mirrored Azure Databricks catalog (reused)",
            )
            return True
        op["choices"] = [
            {
                "value": c["id"],
                "label": f"Reuse '{c['displayName']}' ({c['workspaceId']})",
            }
            for c in existing
        ]
        choice = self.p.decisions.get(op_id, "reuse")
        if choice is None and len(existing) == 1:
            choice = existing[0]["id"]
        op["choice"], op["choice_aspect"] = choice, "reuse"
        chosen = next((c for c in existing if c["id"] == choice), None)
        op["warnings"].append(
            "Matched on the catalog name: Fabric does not expose the Databricks metastore, "
            "so confirm it is the same catalog before approving. Nothing is created or "
            "changed; the reuse is only recorded."
        )
        if chosen is None:
            _block(
                op,
                NEEDS_DECISION,
                f"{len(existing)} mirrored catalogs are named '{asset.get('name')}'; "
                "choose the one that represents this catalog.",
            )
            return True
        op.update(
            destination={
                "workspace_id": chosen["workspaceId"],
                "item_id": chosen["id"],
            },
            destination_label=f"Existing mirrored Azure Databricks catalog '{chosen['displayName']}'",
        )
        return True

    # -- mirrors (FR-22) --------------------------------------------------------------------------
    def _collect(self, units, source: str, asset: Dict[str, Any]) -> None:
        family = MIRROR_FAMILIES[source]
        parsed = split_qualified_name(asset.get("qualified_name"))
        if parsed is None:
            return
        _, host, segments = parsed
        kind = normalize_type(asset.get("source_type"))
        if re.search(r"(_db|_database)$", kind):
            names = logical_segments(segments)
            if family["layout"] == "instance_db_schema_table" and len(names) >= 2:
                names = names[1:]  # skip the instance segment
            database = names[0] if names else None
            unit = self._unit(units, family, source, host, database)
            unit["database_asset"] = asset
            return
        located = mirror_location(family["layout"], segments)
        if located is None:
            return
        database, schema, table = located
        unit = self._unit(units, family, source, host, database)
        entry = {
            "key": asset["object_key"],
            "schema": schema,
            "table": table,
            "name": asset.get("name"),
        }
        if kind.endswith("_view"):
            entry["reason"] = (
                "views are not mirrored; excluded, not counted as mirrored."
            )
            unit["excluded"].append(entry)
        elif is_file_type(asset.get("source_type")):
            entry["reason"] = "not a table; excluded, not counted as mirrored."
            unit["excluded"].append(entry)
        else:
            unit["tables"].append(entry)

    @staticmethod
    def _unit(units, family, source, host, database):
        key = f"{family['type']}|{host}" + (f"|{database}" if database else "")
        key = key.lower()
        return units.setdefault(
            key,
            {
                "key": key,
                "source": source,
                "host": host,
                "database": database,
                "tables": [],
                "excluded": [],
                "database_asset": None,
            },
        )

    def _plan_mirror(self, unit: Dict[str, Any]) -> None:
        family = MIRROR_FAMILIES[unit["source"]]
        op_id = f"mirror|{unit['key']}"
        label = unit["database"] or unit["host"]
        tables = sorted(unit["tables"], key=lambda t: (t["schema"], t["table"]))
        names = [table_label(t["schema"], t["table"]) for t in tables]
        source_keys = sorted(
            [t["key"] for t in tables]
            + ([unit["database_asset"]["object_key"]] if unit["database_asset"] else [])
        )
        name = self.p.decisions.get(op_id, "value") or re.sub(
            r"[^A-Za-z0-9_]", "_", label
        )
        op = self._new_op(
            op_id,
            "create_mirror",
            f"Mirror '{label}' ({unit['source']})",
            source_keys=source_keys,
            source_hashes=sorted(
                self.p.by_key[k]["payload_hash"]
                for k in source_keys
                if k in self.p.by_key
            ),
            source_label=f"{unit['host']}/{unit['database'] or ''}".rstrip("/"),
            requires="Contributor on the target workspace and permission to use the connection",
            editable=True,
            edit_value=name,
            landing={"representation": "Mirrored database", "metadata": "replication"},
        )
        # The policy's landing mapping is applied per source (FR-93, AC-93.1).
        op["landing_source"] = unit["source"]
        chosen = self.p.decisions.get(op_id, "tables")
        selected = [n for n in names if chosen is None or n in set(chosen)]
        scope = self.p.decisions.get(op_id, "scope") or "selected"
        op["inputs"].append(
            {
                "aspect": "tables",
                "label": "Tables to mirror",
                "value": selected,
                "kind": "multi",
                "options": [{"value": n, "label": n} for n in names],
            }
        )
        op["choices"] = [
            {"value": "selected", "label": "Only the selected tables"},
            {"value": "all", "label": "All current and future tables"},
        ]
        op["choice"], op["choice_aspect"] = scope, "scope"
        for excluded in unit["excluded"]:
            op["warnings"].append(f"'{excluded['name']}': {excluded['reason']}")
        mounted = [
            {
                "source": {
                    "typeProperties": {
                        "schemaName": t["schema"],
                        "tableName": t["table"],
                    }
                }
            }
            for t in tables
            if table_label(t["schema"], t["table"]) in selected
        ]
        op["disclosures"] = self._mirror_disclosures(family, scope, len(mounted))
        if family.get("preview"):
            op["warnings"].append(
                "Documented preview source: supported and not blocked."
            )
        op["irreversible"].append(
            "Removing the mirror later deletes its replicated copy; source-side preparation "
            "(change capture, users, gateway) is never reversed by this tool."
        )
        op["after"] = {
            "tables": selected if scope == "selected" else "all (including future)"
        }
        applied = self.p._applied_id(op_id)
        applied_kind = (dispatch_record(self.p._latest_applied_task(op_id)) or {}).get(
            "kind"
        )
        if applied and applied_kind == "reuse_mirror":
            # Someone else's mirror, recorded once: never updated or started (AC-08.3).
            recorded = dispatch_record(self.p._latest_applied_task(op_id))
            op.update(
                kind="reuse_mirror",
                status=DONE,
                requires=None,
                editable=False,
                destination=dict(recorded.get("destination") or {}, item_id=applied),
                destination_label="Existing mirrored database (reused)",
                disclosures=[],
                irreversible=[],
            )
            return
        if applied:
            self._plan_update(op, applied, mounted, selected, scope)
            self._plan_start(op, unit)
            # Once created, the mirror is matched as the database's landed item; its
            # description and label are then planned for that item (_planning.py).
            return
        workspace_id = self._workspace(op)
        existing = self._existing_mirrors(unit, workspace_id)
        if existing and self._plan_reuse(op, existing, selected):
            return
        open_items = self._checklist(op, list(family["prereqs"]) + [TARGET_PROTECTION])
        connection_id = self._connection(op)
        source_properties: Dict[str, Any] = {"connection": connection_id}
        if family.get("needs_database"):
            source_properties["database"] = unit["database"]
        definition: Dict[str, Any] = {
            "properties": {
                "source": {"type": family["type"], "typeProperties": source_properties},
                "target": {
                    "type": "MountedRelationalDatabase",
                    "typeProperties": {"format": "Delta"},
                },
            }
        }
        if scope != "all":
            # Omitting mountedTables would mirror all current and future tables (AC-22.5).
            definition["properties"]["mountedTables"] = mounted
        op["destination"] = {
            "workspace_id": workspace_id,
            "name": name,
            "definition": definition,
        }
        op["destination_label"] = f"New mirrored database '{name}'"
        if scope == "selected" and not mounted:
            _block(op, BLOCKED, "No eligible tables are selected.")
        if open_items:
            _block(
                op,
                NEEDS_DECISION,
                "Guided setup pending: "
                + "; ".join(open_items)
                + ". The tool does not make these changes; record each one once done.",
            )
        if not workspace_id:
            _block(op, NEEDS_DECISION, "Choose the target workspace.")
        elif isinstance(workspace_id, dict):
            pass
        elif _INVALID_NAME.search(name) or not name.strip():
            _block(
                op,
                BLOCKED,
                "The mirrored database name is not valid; edit it (it is never renamed "
                "silently).",
            )
        else:
            items, _ = self.p._read(
                f"ws_items|{workspace_id}",
                lambda: self.p.fabric.list_workspace_items(workspace_id),
            )
            if any(
                str(i.get("displayName")).casefold() == name.casefold()
                and str(i.get("type")).lower() == "mirroreddatabase"
                for i in items or []
            ):
                _block(
                    op,
                    NEEDS_DECISION,
                    f"A mirrored database named '{name}' already exists in the workspace; "
                    "edit the name.",
                )
        self._plan_start(op, unit)
        self._plan_curation(op, unit)

    def _plan_curation(self, mirror_op: Dict[str, Any], unit: Dict[str, Any]) -> None:
        """The source database's own description, sensitivity label and native tags, on
        the mirrored database that represents it: the item-equivalent destination
        (FR-26, FR-27, FR-49).

        Table and column metadata stays preserved and is never rolled up (AC-26.4).
        Planned only before the mirror exists, against the identity it is created with
        (``{"op": ...}``); once created, the mirror is the database's landed match and
        its description and label are planned for that item (_planning.py)."""

        from sempy_labs.migration._purview_to_fabric._fabric import DESCRIPTION_LIMIT

        asset = unit.get("database_asset")
        if not asset:
            return
        key = asset["object_key"]
        views = self.p._asset_views(key) or [asset]
        workspace_id = (mirror_op.get("destination") or {}).get("workspace_id")
        item = {"op": mirror_op["op_id"]}
        name = (mirror_op.get("destination") or {}).get("name") or unit["database"]
        common = {
            "source_keys": [key],
            "source_hashes": (
                [self.p.by_key[key]["payload_hash"]] if key in self.p.by_key else []
            ),
            "depends_on": [mirror_op["op_id"]],
            "destination_label": f"MirroredDatabase '{name}'",
        }
        description = next((d for d in map(_description_of, views) if d), None)
        from sempy_labs.migration._purview_to_fabric._owners import contacts
        from sempy_labs.migration._purview_to_fabric._mappings import concept_target

        if description or (
            concept_target(self.p.mappings, "owners").get("to") == "description"
            and contacts(views)
        ):
            op_id = f"mirror_description|{unit['key']}"
            override = self.p.decisions.get(op_id, "value")
            after = override if override is not None else (description or "")
            current = ""
            op = _op(
                op_id,
                "set_item_description",
                PHASE_ASSOCIATIONS,
                f"Description of the mirrored database '{name}'",
                source_label=str(asset.get("name") or name),
                destination=dict(workspace_id=workspace_id, item_id=item),
                before=current,
                after=after,
                requires="Contributor (write) permission on the item",
                editable=True,
                **common,
            )
            self.p._with_owners(op, views)
            after = op["after"]
            self.p._apply_edits(op)
            self.p.ops.append(op)
            if len(after) > DESCRIPTION_LIMIT:
                _block(
                    op,
                    BLOCKED,
                    f"The description has {len(after)} characters; Fabric allows "
                    f"{DESCRIPTION_LIMIT}. Edit it or exclude it; it is never truncated.",
                )
        label = next((g for g, _ in map(source_label_of, views) if g), None)
        if label:
            op_id = f"mirror_label|{unit['key']}"
            op = _op(
                op_id,
                "set_item_label",
                PHASE_ASSOCIATIONS,
                f"Sensitivity label on the mirrored database '{name}'",
                source_label=label.lower(),
                destination=dict(
                    workspace_id=workspace_id,
                    item_id=item,
                    item_type="MirroredDatabase",
                ),
                before={"label_id": None},
                after={"label_id": label.lower()},
                requires="Fabric administrator with usage rights for the label (user identity)",
                **common,
            )
            self.p._apply_edits(op)
            self.p.ops.append(op)
            op["irreversible"].append(
                "The label also applies to the mirror's SQL analytics endpoint; removing it "
                "later does not necessarily remove it there."
            )
            labels, labels_error = self.p._read("labels", self.p.fabric.list_labels)
            known = {str(lab["id"]).lower() for lab in labels or []}
            if self.p.fabric.is_service_principal():
                _block(
                    op,
                    BLOCKED,
                    "Label assignment requires a user identity; it is not attempted as a "
                    "service principal.",
                )
            if labels_error is None and label.lower() not in known:
                _block(
                    op, BLOCKED, "The label is not a sensitivity label of this tenant."
                )
            elif labels_error is not None:
                op["warnings"].append(
                    "Unverified: the label exists in this tenant and your label policy."
                )
                if op["attestation"] is None:
                    _block(
                        op,
                        BLOCKED,
                        "An authorized reviewer must verify the label exists in this "
                        "tenant and your label policy, and record the review.",
                    )
        self._plan_mirror_tags(mirror_op, unit, views, workspace_id, item, name, common)

    def _plan_mirror_tags(
        self, mirror_op, unit, views, workspace_id, item, name, common
    ) -> None:
        """The source database's native Data Map tags on the new mirrored database
        (item-equivalent, FR-49), with the same definition, limit and domain checks as
        tags on any matched item, so they need no second approval after creation."""

        from sempy_labs.migration._purview_to_fabric._planning import TAGS_PER_ITEM

        from sempy_labs.migration._purview_to_fabric import _mappings

        keys = [v["object_key"] for v in views]
        native = (
            _mappings.concept_target(self.p.mappings, "native_tag").get("to") == "tag"
        )
        own = (
            {k.split(":", 2)[2] for k in self.p._related(keys, "tagged")}
            if native
            else set()
        )
        # Concepts the policy maps to tags, on the database and its tables: the
        # mirrored database is the item that owns them (FR-93).
        table_keys = keys + [t["key"] for t in unit.get("tables") or []]
        usage: Dict[str, int] = {}
        mapped: Dict[str, Any] = {}
        for concept, tag in self.p._mapped_tags(table_keys):
            mapped.setdefault(tag.casefold(), (concept, tag))
            usage[tag.casefold()] = usage.get(tag.casefold(), 0) + 1
        entry = {"item": {"tags": []}, "tags": set(own), "mapped": mapped}
        self.p._rank_mapped_tags(entry, usage)
        tags = sorted(entry["tags"], key=str.casefold)
        if not tags:
            return
        definitions = [
            self.p._tag_definition(tag, before=mirror_op["op_id"]) for tag in tags
        ]
        deps = [d["op_id"] for d in definitions]
        op = _op(
            f"mirror_tags|{unit['key']}",
            "apply_item_tags",
            PHASE_ASSOCIATIONS,
            f"Tags on the mirrored database '{name}'",
            source_label=", ".join(tags),
            destination={
                "workspace_id": workspace_id,
                "item_id": item,
                "item_type": "MirroredDatabase",
                "tags": [{"op": d} for d in deps],
            },
            before={"tag_ids": [], "known": True},
            after={"tags": tags},
            requires="Contributor (write) permission on the item",
            **dict(common, depends_on=sorted(set(common["depends_on"]) | set(deps))),
        )
        self.p._apply_edits(op)
        self.p.ops.append(op)
        if entry.get("deferred_tags"):
            op["warnings"].append(
                f"{len(entry['deferred_tags'])} mapped tag(s) are deferred by the "
                f"10-per-item limit: {', '.join(entry['deferred_tags'][:5])}"
            )
        if len(tags) > TAGS_PER_ITEM:
            _block(
                op,
                BLOCKED,
                f"The database has {len(tags)} tags; a Fabric item takes at most "
                f"{TAGS_PER_ITEM}. Exclude some; none are dropped silently.",
            )
        domain_tags = [
            tag
            for tag, d in zip(tags, definitions)
            if (d["destination"].get("scope") or {}).get("type") == "Domain"
        ]
        if not domain_tags:
            return
        available = None
        if isinstance(workspace_id, str):
            domain, error = self.p._read(
                f"ws_domain|{workspace_id}",
                lambda: self.p.fabric.get_workspace_domain(workspace_id),
            )
            available = None if error is not None else self.p._domain_lineage(domain)
        for tag, d in zip(tags, definitions):
            if tag not in domain_tags:
                continue
            scope = d["destination"].get("scope") or {}
            if available is None:
                _block(
                    op,
                    BLOCKED,
                    f"The domain of the mirror's workspace cannot be read yet, so domain "
                    f"tag '{tag}' cannot be checked (AC-49.6).",
                )
            elif scope.get("domainId") not in available:
                _block(
                    op,
                    BLOCKED,
                    f"Domain tag '{tag}' is not available in this workspace's domain "
                    "(or its parent domain).",
                )

    @staticmethod
    def _mirror_disclosures(family, scope: str, selected: int) -> List[str]:
        """What a mirror replicates, runs, loads and costs (AC-09.2, AC-09.3, AC-21.4)."""

        disclosures = [
            f"Data replication: every row of "
            f"{selected if scope == 'selected' else 'all'} table(s) is copied into OneLake "
            "as Delta tables.",
            "Ongoing operation: once started, source changes keep replicating until "
            "mirroring is stopped.",
            "Source load: an initial snapshot, then ongoing change capture.",
            "Capacity and storage: replication uses Fabric capacity and OneLake storage.",
            (
                "Source costs: the source provider may charge for compute and data egress."
                if family.get("egress")
                else "Egress: data movement across regions may be charged."
            ),
            "Metadata: table and column descriptions, classifications and terms are not "
            "migrated by mirroring.",
            SECURITY_GAP,
        ]
        if scope == "all":
            disclosures.insert(
                0,
                "Continuing scope: ALL current and FUTURE tables are mirrored; tables added "
                "later start replicating without another approval.",
            )
        return disclosures

    def _plan_reuse(self, op, existing, selected) -> bool:
        """Record an existing representation of the source instead of creating one."""

        op["choices"] = [
            {
                "value": m["id"],
                "label": f"Reuse existing mirror '{m['displayName']}' ({m['id']})",
            }
            for m in existing
        ] + [{"value": "new", "label": "Create a new mirror"}]
        choice = self.p.decisions.get(op["op_id"], "reuse")
        if choice is None and len(existing) == 1:
            choice = existing[0]["id"]
        op["choice"], op["choice_aspect"] = choice, "reuse"
        chosen = next((m for m in existing if m["id"] == choice), None)
        if chosen is None:
            if choice != "new":
                _block(
                    op,
                    NEEDS_DECISION,
                    f"{len(existing)} existing mirrored databases represent this source; "
                    "choose one or create a new mirror.",
                )
            return False
        mounted = chosen.get("tables")
        op.update(
            kind="reuse_mirror",
            requires=None,
            editable=False,
            destination={
                "workspace_id": chosen["workspaceId"],
                "item_id": chosen["id"],
            },
            destination_label=f"Existing mirrored database '{chosen['displayName']}'",
            before={"tables": mounted if mounted is not None else "all"},
            after={"tables": mounted if mounted is not None else "all"},
            disclosures=[],
            irreversible=[],
            status=READY,
        )
        if len(existing) > 1:
            op["warnings"].append(
                f"{len(existing) - 1} other representation(s) of this source stay as they "
                "are; nothing is replaced or deleted."
            )
        missing = [t for t in selected if mounted is not None and t not in mounted]
        if missing:
            op["warnings"].append(
                f"{len(missing)} inventoried table(s) are not in this mirror; they are not "
                "added automatically."
            )
        return True

    def _plan_update(self, op, item_id, mounted, selected, scope) -> None:
        """A mirror this migration created: scope changes need a new approval (AC-12.2)."""

        recorded = (
            dispatch_record(self.p._latest_applied_task(op["op_id"])) or {}
        ).get("destination") or {}
        workspace_id = recorded.get("workspace_id")
        op["destination_label"] = f"Mirrored database '{recorded.get('name')}'"
        current, error = self.p._read(
            f"mirror_def|{item_id}",
            lambda: self.p.fabric.get_mirror_definition(workspace_id, item_id),
        )
        op.update(destination={"workspace_id": workspace_id, "item_id": item_id})
        if error is not None:
            op["status"] = DONE
            op["warnings"].append(
                "The mirror's current table selection cannot be read."
            )
            return
        now = mounted_names(current)
        wanted = sorted(selected) if scope == "selected" else None
        if now == wanted:
            op["status"] = DONE
            return
        properties = dict((current or {}).get("properties") or {})
        if wanted is None:
            properties.pop("mountedTables", None)
        else:
            properties["mountedTables"] = mounted
        op.update(
            kind="update_mirror_tables",
            title=op["title"].replace("Mirror", "Change the tables of mirror", 1),
            destination={
                "workspace_id": workspace_id,
                "item_id": item_id,
                "definition": {"properties": properties},
            },
            before={"tables": now if now is not None else "all (including future)"},
            after={
                "tables": wanted if wanted is not None else "all (including future)"
            },
            requires="Contributor on the mirror's workspace",
        )
        op["warnings"].append(
            "This migration created the mirror; its table scope changes only with this approval."
        )
        if wanted == []:
            _block(
                op,
                BLOCKED,
                "No tables are selected; remove the mirror through undo instead.",
            )

    def _plan_start(self, mirror_op, unit) -> None:
        op = self._new_op(
            f"mirror_start|{unit['key']}",
            "start_mirror",
            f"Start replication of '{unit['database'] or unit['host']}'",
            source_keys=list(mirror_op["source_keys"]),
            source_label=mirror_op["source_label"],
            destination={
                "workspace_id": mirror_op["destination"].get("workspace_id"),
                "item": {"op": mirror_op["op_id"]},
            },
            destination_label=mirror_op["destination_label"],
            after={"replication": "running"},
            requires="Contributor on the target workspace",
            depends_on=[mirror_op["op_id"]],
            disclosures=[
                "Starts continuous replication: source load, capacity use and any source "
                "or egress charges begin now and continue until replication is stopped.",
                "Starting is not readiness: tables are ready only once they report "
                "replicating (see Landing readiness).",
            ],
            landing={"representation": "Mirrored database", "metadata": "replication"},
        )
        # The policy's landing mapping is applied per source (FR-93, AC-93.1).
        op["landing_source"] = unit["source"]
        if self.p._applied_id(op["op_id"]):
            # Replication was started once; a table-scope change does not start it again.
            op["status"] = DONE
        elif MIRROR_FAMILIES[unit["source"]].get("source_identity"):
            self._plan_source_access(mirror_op, op, unit)

    def _plan_source_access(self, mirror_op, start_op, unit) -> None:
        """The source server's managed identity needs Read and Write on the mirrored
        database to write replicated data to OneLake. The Fabric portal grants it when
        it creates a mirror; a mirror created through the REST API does not, and its
        replication then stays at 0 rows (SQL error 22736 on the source). Fabric has no
        API for item permissions, so it is granted as Contributor on the workspace when
        this person may grant it, and is otherwise a step done by hand before the start.
        """

        from sempy_labs.migration._purview_to_fabric._access import (
            workspace_grant_permission,
        )

        server = source_server(unit["host"])
        workspace_id = (mirror_op.get("destination") or {}).get("workspace_id")
        found, error = self.p._read(
            f"managed_identity|{server}",
            lambda: self.p.fabric.find_managed_identity(server),
        )
        found = found if error is None and isinstance(found, dict) else {}
        object_id = found.get("object_id")
        why = found.get("problem") or (
            "its managed identity could not be looked up" if error else None
        )
        if object_id and isinstance(workspace_id, str):
            rows, error = self.p._read(
                "access_roles|" + workspace_id,
                lambda: self.p.fabric.list_workspace_principals(workspace_id),
            )
            role = next(
                (
                    r.get("role")
                    for r in rows or []
                    if str(r.get("object_id")).casefold() == object_id.casefold()
                ),
                None,
            )
            if role in ("Admin", "Member", "Contributor"):
                return  # It can already write there.
            permission, perm_error = self.p._read(
                "access_admin|" + workspace_id,
                lambda: workspace_grant_permission(self.p.fabric, workspace_id),
            )
            if error is not None:
                why = "the workspace's roles cannot be read"
            elif role is not None:
                why = f"'{server}' already has the {role} role in the workspace"
            elif perm_error is not None or permission != "authorized":
                why = "granting workspace access needs the Workspace Admin role"
        elif object_id and not workspace_id:
            why = "the target workspace is not chosen yet"
        if object_id and not why:
            self._plan_source_grant(mirror_op, start_op, unit, server, object_id)
            return
        self._source_access_step(start_op, server, why)

    def _source_access_step(self, start_op, server, why) -> None:
        """Done by hand: recorded on the start, which waits for it (a manual task)."""

        open_items = self._checklist(
            start_op,
            [
                (
                    "source_access",
                    f"'{server}' (the source server's managed identity) has Read and "
                    "Write on the mirrored database: in Fabric, open the mirrored "
                    f"database, select Manage permissions, add '{server}' and allow Read "
                    "and Write (or give it the Contributor role on the workspace). A "
                    "mirror created through the API does not get this automatically.",
                )
            ],
        )
        if why:
            start_op["warnings"].append(f"Not granted by this tool: {why}.")
        if open_items:
            _block(
                start_op,
                NEEDS_DECISION,
                "Guided setup pending: "
                + "; ".join(open_items)
                + " Record it once done; without it replication stays at 0 rows.",
            )

    def _plan_source_grant(self, mirror_op, start_op, unit, server, object_id):
        """Contributor on the workspace for the source server's managed identity: a
        visible, undoable access grant the start waits for (never Automatic)."""

        op_id = f"mirror_access|{unit['key']}"
        workspace_id = mirror_op["destination"]["workspace_id"]
        principal = {"id": object_id, "type": "ServicePrincipal"}
        after = {
            "principals": [dict(principal, name=server)],
            "role": "Contributor",
        }
        op = _op(
            op_id,
            "assign_workspace_role",
            PHASE_DATA,
            f"Let '{server}' write the mirror of '{unit['database'] or unit['host']}'",
            source_keys=list(mirror_op["source_keys"]),
            source_label=mirror_op["source_label"],
            destination={
                "workspace_id": workspace_id,
                "role": "Contributor",
                "principals": [principal],
            },
            destination_label=mirror_op["destination_label"],
            after=after,
            depends_on=list(mirror_op.get("depends_on") or []),
            fabric_role="Contributor",
            requires="Workspace Admin",
            choice_aspect="grant",
        )
        op["principal_labels"] = {object_id: f"{server} (managed identity)"}
        # A source the policy keeps in Purview needs no access for its mirror.
        op["landing_source"] = unit["source"]
        op["choices"] = [
            {"value": "grant", "label": f"Contributor: {server} (managed identity)"},
            {"value": "defer", "label": "Skip · I grant it myself"},
        ]
        op["warnings"].append(
            "Mirroring needs the source server's managed identity to have Read and Write "
            "on the mirrored database; the Fabric portal grants it, the API does not. "
            "Fabric has no API for item permissions, so this grants Contributor on the "
            "workspace. Undo removes only this assignment."
        )
        choice = self.p.decisions.get(op_id, "grant")
        op["choice"] = choice
        op["inputs"] = [
            {
                "aspect": "grant",
                "kind": "choice",
                "label": "Access decision",
                "value": choice,
            }
        ]
        self.p._apply_edits(op)
        self.p.ops.append(op)
        if self.p._applied_after(op_id) == op["after"]:
            op["status"] = DONE
        elif choice == "defer":
            _block(op, DEFERRED, "Skipped by decision; no access is granted.")
            self._source_access_step(start_op, server, None)
            return
        elif choice != "grant":
            _block(
                op,
                NEEDS_DECISION,
                f"Choose whether to give '{server}' Contributor on the workspace; without "
                "Read and Write on the mirror, replication stays at 0 rows. Access is "
                "never Automatic.",
            )
        start_op["depends_on"] = sorted(set(start_op["depends_on"]) | {op_id})

    def _existing_mirrors(self, unit, workspace_id) -> List[Dict[str, Any]]:
        """Mirrored databases that already represent this physical source (AC-07.2)."""

        if not workspace_id or isinstance(workspace_id, dict):
            return []
        family = MIRROR_FAMILIES[unit["source"]]
        mirrors, _ = self.p._read(
            f"mirrors|{workspace_id}",
            lambda: self.p.fabric.list_mirrored_databases(workspace_id),
        )
        found = []
        for mirror in mirrors or []:
            definition, error = self.p._read(
                f"mirror_def|{mirror['id']}",
                lambda m=mirror: self.p.fabric.get_mirror_definition(
                    workspace_id, m["id"]
                ),
            )
            source = ((definition or {}).get("properties") or {}).get("source") or {}
            if error is not None or source.get("type") != family["type"]:
                continue
            props = source.get("typeProperties") or {}
            database = str(unit["database"] or "").casefold()
            if (
                family.get("needs_database")
                and str(props.get("database") or "").casefold() != database
            ):
                continue
            connection, conn_error = self.p._read(
                f"connection|{props.get('connection')}",
                lambda c=props.get("connection"): self.p.fabric.get_connection(c),
            )
            path = str(
                ((connection or {}).get("connectionDetails") or {}).get("path") or ""
            ).casefold()
            if conn_error is not None or unit["host"] not in path:
                continue
            if database and not family.get("needs_database") and database not in path:
                continue
            found.append(
                dict(mirror, workspaceId=workspace_id, tables=mounted_names(definition))
            )
        return found

    # -- shortcuts (FR-23) -------------------------------------------------------------------------
    def _plan_shortcut(self, source: str, asset: Dict[str, Any]) -> None:
        target_type = SHORTCUT_FAMILIES.get(source, "storage")
        op_id = f"shortcut|{asset['object_key']}"
        verified_table = (
            _is_table_format(asset)
            or bool(asset.get("_delta_root"))
            or target_type == "dataverse"
        )
        representation = self.p.decisions.get(op_id, "representation") or (
            "Tables" if verified_table else "Files"
        )
        raw_name = str(asset.get("name") or "shortcut")
        folder_parts = (
            split_qualified_name(asset.get("qualified_name")) or ("", "", [])
        )[2]
        if asset.get("_file_folder") and len(folder_parts) > 1:
            raw_name = folder_parts[-2]
        default_name = shortcut_name(raw_name, representation == "Tables")
        name = self.p.decisions.get(op_id, "value") or default_name
        op = self._new_op(
            op_id,
            "create_shortcut",
            (
                f"Shortcut to folder '{raw_name}' ({source})"
                if asset.get("_file_folder")
                else f"Shortcut to '{asset.get('name')}' ({source})"
            ),
            source_keys=list(asset.get("_covers") or [asset["object_key"]]),
            source_hashes=(
                list(asset["_hashes"])
                if asset.get("_file_folder")
                else [asset["payload_hash"]] if asset.get("payload_hash") else []
            ),
            source_label=str(asset.get("qualified_name") or asset.get("name")),
            requires="Contributor on the target lakehouse and permission to use the connection",
            editable=True,
            edit_value=name,
            landing={
                "representation": f"{representation} shortcut",
                "metadata": "reference",
                "table_recognition": representation == "Tables",
            },
        )
        op["landing_source"] = source
        op["choices"] = [
            {"value": "Files", "label": "Files (exposes files, not tables)"}
        ] + (
            [{"value": "Tables", "label": "Tables (verified Delta table path)"}]
            if verified_table
            else []
        )
        op["choice"], op["choice_aspect"] = representation, "representation"
        op["disclosures"] = [
            "Data reference: nothing is copied; reads go to the source storage, which may "
            "charge for transactions and egress.",
            (
                "Metadata discovery: Fabric discovers the Delta table after the shortcut "
                "exists; table metadata waits for that discovery."
                if representation == "Tables"
                else "Files only: the shortcut exposes files; no table or column metadata is "
                "migrated, and none is counted as migrated."
            ),
            "Access follows the connection's credentials; source permissions are not "
            "carried over.",
        ]
        if representation == "Tables" and not verified_table:
            _block(
                op,
                BLOCKED,
                "A Tables shortcut needs a verified Delta table path; use Files instead.",
            )
        workspace_id = self._workspace(op)
        lakehouse_id = self._lakehouse(op, workspace_id)
        op["inputs"].append(
            {
                "aspect": "lakehouse",
                "label": "Target lakehouse ID",
                "value": lakehouse_id if isinstance(lakehouse_id, str) else "",
                "kind": "text",
                **({"planned": True} if isinstance(lakehouse_id, dict) else {}),
            }
        )
        target, problem = self._shortcut_target(target_type, asset, op)
        open_items = (
            self._checklist(
                op,
                [
                    (
                        "managed_lake",
                        "Link to Fabric (managed-lake export) is prepared for this table",
                    )
                ],
            )
            if target_type == "dataverse"
            else []
        )
        connection_id = self._connection(op)
        if target is not None and connection_id:
            next(iter(target.values()))["connectionId"] = connection_id
        path = representation
        op["destination"] = {
            "workspace_id": workspace_id,
            "lakehouse_id": lakehouse_id,
            "path": path,
            "name": name,
            "target": target,
        }
        op["destination_label"] = (
            f"{path}/{name} in lakehouse {lakehouse_id or '(choose)'}"
        )
        op["after"] = {"shortcut": f"{path}/{name}", "target": target_text(target)}
        if problem:
            _block(
                op,
                NEEDS_DECISION if problem.startswith("Provide") else BLOCKED,
                problem,
            )
        name_problem = valid_shortcut_name(name, representation == "Tables")
        if name == default_name != raw_name.strip():
            # AC-23.4: the rename is visible, and the name can be edited.
            op["warnings"].append(
                f"Named '{name}': Fabric does not allow some characters of "
                f"'{raw_name}' in shortcut names. Edit the name to choose another."
            )
        if name_problem:
            _block(
                op, BLOCKED, name_problem + " Edit it; it is never renamed silently."
            )
        if open_items:
            _block(
                op,
                NEEDS_DECISION,
                "Guided setup pending: " + "; ".join(open_items) + ".",
            )
        if not workspace_id or not lakehouse_id:
            _block(op, NEEDS_DECISION, "Choose the target workspace and lakehouse.")
            return
        if isinstance(workspace_id, dict) or isinstance(lakehouse_id, dict):
            # The destination is planned, so there is nothing to read yet; once its
            # create ran, the lakehouse exists and is named as an existing one.
            op["destination_label"] = f"{path}/{name} in a lakehouse this plan creates"
            create_id = (
                lakehouse_id.get("op") if isinstance(lakehouse_id, dict) else None
            )
            create = next((o for o in self.p.ops if o["op_id"] == create_id), None)
            created = (create or {}).get("destination", {}).get("name")
            if created and self.p._applied_id(create_id):
                op["destination_label"] = f"{path}/{name} in lakehouse '{created}'"
            return
        lakehouse, lakehouse_error = self.p._read(
            f"item|{lakehouse_id}",
            lambda: self.p.fabric.get_item(workspace_id, lakehouse_id),
        )
        if lakehouse_error is not None:
            _block(
                op,
                BLOCKED,
                f"{LAKEHOUSE_UNREADABLE} ({lakehouse_error.kind})"
                + (
                    f": {lakehouse_error.detail}"
                    if getattr(lakehouse_error, "detail", None)
                    else "."
                ),
            )
            return
        if not lakehouse:
            _block(
                op, BLOCKED, "The target lakehouse cannot be found in that workspace."
            )
            return
        if str(lakehouse.get("type")).lower() != "lakehouse":
            _block(op, BLOCKED, "The target item is not a lakehouse.")
            return
        op["destination_label"] = (
            f"{path}/{name} in lakehouse '{lakehouse.get('displayName')}'"
        )
        if self.p._applied_id(op_id):
            op["status"] = DONE
            return
        existing, error = self._existing_shortcut(
            workspace_id, lakehouse_id, path, name
        )
        if error is not None:
            # Not a blocker: whoever runs it creates the shortcut with the conflict
            # policy 'Abort', so an existing shortcut is never overwritten; a name
            # conflict is reported at run time (seen in Fabric: a Contributor's
            # listing failed while creating would have worked).
            op["warnings"].append(
                f"{SHORTCUTS_UNREADABLE[:-1]} ({getattr(error, 'kind', 'unverifiable')}"
                + (f", HTTP {error.status}" if getattr(error, "status", None) else "")
                + "); a name conflict is found when it runs, and an existing shortcut "
                "is never overwritten."
            )
        elif existing and same_target(existing.get("target"), target):
            op.update(
                kind="reuse_shortcut", requires=None, disclosures=op["disclosures"][1:]
            )
            op["warnings"].append(
                "This shortcut already exists; it is recorded and reused."
            )
        elif existing:
            op["before"] = {
                "shortcut": f"{path}/{name}",
                "target": target_text(existing.get("target")),
            }
            if self.p.decisions.get(op_id, "overwrite"):
                op["destination"]["overwrite"] = True
                op["irreversible"].append(
                    "Overwriting replaces the existing shortcut's target; undo does not "
                    "restore it automatically."
                )
            else:
                _block(
                    op,
                    NEEDS_DECISION,
                    f"A shortcut '{path}/{name}' already exists with a different target; "
                    "rename this one or explicitly choose to overwrite it.",
                )

    def _existing_shortcut(self, workspace_id, lakehouse_id, path, name):
        """``(shortcut or None, read error)``: from one listing of the lakehouse's
        shortcuts (one read per lakehouse, not per shortcut: seen in Fabric, a group of
        shortcuts landing in an existing lakehouse made one slow read each, for many
        minutes); a listed shortcut without its target details is read on its own."""

        def key(p, n):
            return (str(p or "").strip("/").casefold(), str(n or "").casefold())

        def listing_of():
            try:
                listed = self.p.fabric.list_shortcuts(workspace_id, lakehouse_id)
            except NotImplementedError:
                return None
            return {key(s.get("path"), s.get("name")): s for s in listed or []}

        listing, error = self.p._read(
            f"shortcuts|{workspace_id}|{lakehouse_id}", listing_of
        )
        if error is not None:
            return None, error
        if listing is not None:
            found = listing.get(key(path, name))
            if found is None:
                return None, None
            if _target_detail(found.get("target")):
                return found, None
        return self.p._read(
            f"shortcut|{workspace_id}|{lakehouse_id}|{path}|{name}",
            lambda: self.p.fabric.get_shortcut(workspace_id, lakehouse_id, path, name),
        )

    def _shortcut_target(self, target_type, asset, op):
        """The exact target of a shortcut; a path is never widened (AC-23.4)."""

        parsed = split_qualified_name(asset.get("qualified_name"))
        if target_type == "storage":
            path = self.p.decisions.get(op["op_id"], "storage_path")
            op["inputs"].append(
                {
                    "aspect": "storage_path",
                    "label": "Approved backing storage path (https://<account>.dfs.core.windows.net/<container>/<path>)",
                    "value": path or "",
                    "kind": "text",
                }
            )
            if not path:
                return None, (
                    "Provide the customer-approved backing storage path; metastore "
                    "semantics are not imported and no path is inferred."
                )
            parsed = split_qualified_name(path)
            if parsed is None or not parsed[1].endswith(".dfs.core.windows.net"):
                return None, "The storage path must be an ADLS Gen2 https URL."
            target_type = "adlsGen2"
        if parsed is None:
            return None, "The source path cannot be read from its qualified name."
        _, host, segments = parsed
        fixed = []
        for segment in segments:
            if "{" in segment:
                break
            fixed.append(segment)
        if len(fixed) < len(segments):
            # A resource set's qualified name is a file pattern, not a path.
            op["warnings"].append(
                f"This is a resource set (a file pattern). The shortcut references its "
                f"fixed folder '/{'/'.join(fixed)}', which may also hold other files."
            )
            segments = fixed
        if asset.get("_file_folder") and len(segments) > 1:
            names = asset.get("_files") or []
            segments = segments[:-1]
            op["warnings"].append(
                "Fabric cannot create a shortcut to a single file, so this one "
                f"references the folder '/{'/'.join(segments)}' that holds "
                f"{', '.join(names[:5])}{' and more' if len(names) > 5 else ''}; "
                "other files in that folder are visible through it too."
            )
        if asset.get("_file_overlap"):
            return None, (
                f"Fabric cannot create a shortcut to a single file, and its folder "
                f"'/{'/'.join(segments)}' also holds data that gets shortcuts of its own, "
                "so a shortcut to the folder would expose that data twice. Move the "
                "file into a folder of its own, or land it by hand."
            )
        if not segments and target_type in ("adlsGen2", "azureBlobStorage", "amazonS3"):
            return None, "A shortcut needs a container or folder, not a whole account."
        subpath = "/" + "/".join(segments)
        if target_type in ("adlsGen2", "azureBlobStorage"):
            return {
                target_type: {"location": f"https://{host}", "subpath": subpath}
            }, None
        if target_type == "amazonS3":
            op["warnings"].append(
                "Check that the bucket's regional endpoint matches the connection."
            )
            return {
                "amazonS3": {
                    "location": f"https://{host}.s3.amazonaws.com",
                    "subpath": subpath,
                }
            }, None
        return {
            "dataverse": {
                "environmentDomain": f"https://{host}",
                "tableName": segments[-1] if segments else asset.get("name"),
            }
        }, None


# ---------------------------------------------------------------------------
# Readiness (FR-24)
# ---------------------------------------------------------------------------
def _unknown(what: str, exc: Exception) -> Dict[str, Any]:
    detail = getattr(exc, "detail", None) or ""
    cause = (
        ": " + detail.split(" (ItemHasProtectedLabel)")[0]
        if "protected sensitivity label" in detail
        else ""
    )
    return {
        "state": "unknown",
        "detail": f"{what} cannot be read ({getattr(exc, 'kind', 'unverifiable')}){cause}.",
    }


def source_identity_server(mirror_key: str) -> Optional[str]:
    """The source server whose managed identity must write a mirror's data, for the
    sources that need it (``mirror|azuresqldatabase|<host>|<db>``), else None."""

    parts = str(mirror_key or "").split("|")
    if len(parts) < 3:
        return None
    needs = {
        f["type"].lower() for f in MIRROR_FAMILIES.values() if f.get("source_identity")
    }
    return source_server(parts[2]) if parts[1] in needs else None


def source_identity_hint(server: str) -> str:
    return (
        f"The usual cause: '{server}' (the source server's managed identity) has no Read "
        "and Write on the mirrored database, so the source cannot write to OneLake (on "
        "Azure SQL, SQL error 22736, 'Error occurred while interacting with landing "
        "zone', on the source). A mirror created through the API does not get it automatically: in "
        f"Fabric, open the mirrored database, select Manage permissions and give '{server}' "
        "Read and Write, or give it the Contributor role on the workspace."
    )


def mirror_readiness(
    fabric,
    workspace_id: str,
    item_id: str,
    started: bool = False,
    source_identity: Optional[str] = None,
) -> Dict[str, Any]:
    """Readiness of a mirror, reported separately from its creation (AC-24.1, AC-24.3).

    ``started``: replication was started by this migration. ``source_identity``: the
    source server whose managed identity writes the replicated data; when replication
    was started but has not moved, missing access for it is named as the usual cause."""

    try:
        item = fabric.get_item(workspace_id, item_id)
    except (FabricOperationError, Unverifiable) as exc:
        return _unknown("The mirror", exc)
    if item is None:
        return {
            "state": "provisioning",
            "detail": "Created; the item is not available yet.",
        }
    try:
        status = fabric.get_mirroring_status(workspace_id, item_id)
        tables = fabric.get_tables_mirroring_status(workspace_id, item_id)
    except (FabricOperationError, Unverifiable) as exc:
        return _unknown("Replication status", exc)
    failed = [
        table_label(t.get("schema"), t.get("table"))
        for t in tables
        if t.get("error") or str(t.get("status")).lower() == "failed"
    ]
    current = status.get("status")
    if status.get("error"):
        state = "failed"
    elif current == "Initialized":
        state = "not_started"
    elif current in ("Stopped", "Stopping"):
        state = "stopped"
    elif failed:
        state = "failed"
    elif (
        current == "Running"
        and tables
        and all(
            str(t.get("status")).lower() in ("replicating", "running") for t in tables
        )
    ):
        state = "ready"
    else:
        state = "initializing"
    detail = {
        "ready": "Replicating.",
        "initializing": "Created and starting; tables are not replicated yet.",
        "not_started": "Created; replication has not started.",
        "stopped": "Replication is stopped.",
        "failed": "Replication failed; the created mirror remains.",
    }[state]
    found = {
        "state": state,
        "status": current,
        "error": status.get("error"),
        "tables": tables,
        "failed_tables": failed,
        "detail": detail,
    }
    if started and state in ("not_started", "initializing", "failed"):
        if state == "not_started":
            found["detail"] = "Started, but no rows have replicated yet."
        reason = status.get("error")
        if isinstance(reason, dict):
            reason = reason.get("message") or reason.get("errorCode")
        if reason:
            found["detail"] += f" Fabric reports: {reason}."
        if source_identity:
            found["likely_cause"] = "source_identity"
            found["detail"] += " " + source_identity_hint(source_identity)
    return found


def shortcut_readiness(fabric, destination: Dict[str, Any]) -> Dict[str, Any]:
    """A shortcut exists; a Tables shortcut is ready only once its table is discovered (AC-24.2)."""

    try:
        existing = fabric.get_shortcut(
            destination["workspace_id"],
            destination["lakehouse_id"],
            destination["path"],
            destination["name"],
        )
    except (FabricOperationError, Unverifiable) as exc:
        return _unknown("The shortcut", exc)
    if not existing:
        return {"state": "missing", "detail": "The shortcut no longer exists."}
    if destination["path"] != "Tables":
        return {
            "state": "ready",
            "detail": "Files reference; no table metadata is migrated.",
        }
    try:
        tables = fabric.list_lakehouse_tables(
            destination["workspace_id"], destination["lakehouse_id"]
        )
    except (FabricOperationError, Unverifiable):
        tables = None
    if tables is not None and destination["name"] in tables:
        return {"state": "ready", "detail": "The table is discovered."}
    return {
        "state": "pending_discovery",
        "detail": "Waiting for Fabric to discover the table; no table metadata is guessed.",
    }
