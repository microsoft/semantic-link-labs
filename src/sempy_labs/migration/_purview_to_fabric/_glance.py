"""What becomes what, and where: the object-centric view of the migration.

Every row the Decide screen shows is built around one of two core objects:

* a **data map object** (a Purview asset) with its curation as attributes - its
  description, sensitivity label, tags, glossary terms, classifications, owners,
  data products and critical data elements - each with what happens to it in
  Fabric (migrates with it, coming later, or kept);
* a **governance concept** (a governance domain, glossary term, classification,
  data product or critical data element) with its own configuration.

Curation is always shown on the asset ("orders - glossary term: Customer"), never
as a concept with a list of related assets. Everything here is derived from the
inventory and the plan, computed in the notebook, and sent to the browser in small
pages. Nothing here changes the plan.
"""

import re
from typing import Any, Dict, Iterable, List, Optional, Tuple

from sempy_labs.migration._purview_to_fabric import _coverage as coverage_rules
from sempy_labs.migration._purview_to_fabric._redaction import redact

# Outcomes of one piece of curation.
GO = "go"  # migrates with the object
LATER = "later"  # coming later: kept, ready to migrate later
KEPT = "kept"  # kept in the migration record; no Fabric destination planned

# Metadata Fabric cannot receive yet, by the spec's coverage contract (Preserve/defer,
# FR-29). The Worklist recommends deferring each with High confidence. The wording
# promises preservation only: "kept ... ready to migrate later".
COMING_LATER: Tuple[Dict[str, Any], ...] = (
    {
        "kind": "glossary_terms",
        "label": "Glossary terms",
        "one": "glossary term",
        "icon": "glossary",
        "types": ("term", "glossary_term"),
        "relations": ("has_term", "related_term"),
        "missing": "Fabric has no business glossary yet",
        "why": (
            "Glossary terms have no Fabric destination in this release (spec: "
            "Preserve/defer, FR-29). Each term, its definition and the assets it is on "
            "are kept in the migration record, ready to migrate later. Nothing is turned "
            "into tags."
        ),
    },
    {
        "kind": "classifications",
        "label": "Classifications",
        "one": "classification",
        "icon": "classification",
        "types": ("classification",),
        "relations": ("classified_as",),
        "missing": "Fabric has no classifications yet",
        "why": (
            "Classifications have no Fabric destination in this release (spec: "
            "Preserve/defer, AC-29.1). Each one stays with its asset and column in the "
            "migration record, ready to migrate later. Nothing is turned into tags or "
            "sensitivity labels."
        ),
    },
    {
        "kind": "data_products",
        "label": "Data products",
        "one": "data product",
        "icon": "data_product",
        "types": ("data_product",),
        "relations": ("related_data_product",),
        "missing": "Fabric has no data products yet",
        "why": (
            "Data products have no Fabric destination in this release (spec: "
            "Preserve/defer). Each product, its configuration and its member assets "
            "are kept in the migration record, ready to migrate later. No lakehouse, "
            "share or domain is used as a substitute."
        ),
    },
    {
        "kind": "critical_data_elements",
        "label": "Critical data elements",
        "one": "critical data element",
        "icon": "critical_data_element",
        "types": ("critical_data_element",),
        "relations": ("related_critical_data_element",),
        "missing": "Fabric has no critical data elements yet",
        "why": (
            "Critical data elements have no Fabric destination in this release (spec: "
            "Preserve/defer). Each one and the columns it covers are kept in the "
            "migration record, ready to migrate later. Nothing is turned into tags or "
            "terms."
        ),
    },
)
CONCEPT_BY_KIND = {c["kind"]: c for c in COMING_LATER}
DEFER_ASPECT = "defer"
CONCEPT_PREFIX = "concept|"

# Preserved metadata with no Fabric destination planned: shown as Kept, no decision.
KEPT_NO_DESTINATION: Tuple[Tuple[str, str, str], ...] = (
    (
        "contact",
        "Owners and stewards",
        "Kept with their roles; never turned into permissions.",
    ),
    (
        "lineage_process",
        "Lineage",
        "Kept with its inputs and outputs; lineage is not migrated.",
    ),
    ("collection", "Collections", "Kept; no grants or domain stand-in."),
    ("policy", "Governance policies", "Kept; no grants or policy translation."),
    ("objective", "OKRs", "Kept; no Fabric destination."),
    ("custom_attribute_template", "Custom attribute templates", "Kept."),
    ("glossary_category", "Glossary categories", "Kept with the glossary."),
)

# Curation kinds shown on an object, in display order: (code, label, icon).
CURATION = (
    ("desc", "Description", "description"),
    ("label", "Sensitivity label", "sensitivity_label"),
    ("tag", "Tags", "tag"),
    ("term", "Glossary terms", "glossary"),
    ("cls", "Classifications", "classification"),
    ("product", "Data products", "data_product"),
    ("cde", "Critical data elements", "critical_data_element"),
    ("owner", "Owners", "owner"),
)
CURATION_LABEL = {c: label for c, label, _ in CURATION}
# Curation that comes later (a concept), by code.
_LATER_CODES = {
    "term": "glossary_terms",
    "cls": "classifications",
    "product": "data_products",
    "cde": "critical_data_elements",
}
# Plan operations that carry a piece of curation to the matched Fabric item.
_CARRIERS = {
    "set_item_description": "desc",
    "set_item_label": "label",
    "apply_item_tags": "tag",
}
_RELATION_CODE = {
    "has_term": "term",
    "related_term": "term",
    "classified_as": "cls",
    "related_data_product": "product",
    "related_critical_data_element": "cde",
    "tagged": "tag",
    "contact": "owner",
}
ITEM_CAP = 3
CONCEPT_CAP = 4
TEXT_CAP = 160


# -- icons and names --------------------------------------------------------------------
_SOURCE_ICONS = (
    (re.compile(r"snowflake", re.I), "snowflake"),
    (re.compile(r"amazon s3|google cloud storage|\bs3\b", re.I), "s3_bucket"),
    (re.compile(r"\bsap\b", re.I), "sap"),
    (
        re.compile(r"data lake|blob|azure files|onelake|storage", re.I),
        "storage_account",
    ),
    (
        re.compile(
            r"sql|postgres|mysql|oracle|cosmos|bigquery|teradata|db2|database", re.I
        ),
        "sql_database",
    ),
)
_FABRIC_ICONS = {
    "create_shortcut": "shortcut",
    "reuse_shortcut": "shortcut",
    "create_mirror": "mirrored_database",
    "reuse_mirror": "mirrored_database",
    "start_mirror": "mirrored_database",
    "create_domain": "fabric_domain",
    "reuse_domain": "fabric_domain",
    "set_domain_description": "fabric_domain",
    "assign_workspace_domain": "workspace",
    "guided_landing": "guided",
    "set_item_description": "description",
    "set_item_label": "sensitivity_label",
    "apply_item_tags": "tag",
    "create_tag": "tag",
    "reuse_tag": "tag",
}
_FABRIC_TYPES = {
    "create_shortcut": ("OneLake shortcut", "OneLake shortcuts"),
    "reuse_shortcut": ("OneLake shortcut", "OneLake shortcuts"),
    "create_mirror": ("Mirrored database", "Mirrored databases"),
    "reuse_mirror": ("Mirrored database", "Mirrored databases"),
    "create_domain": ("Fabric domain", "Fabric domains"),
    "reuse_domain": ("Fabric domain", "Fabric domains"),
    "guided_landing": ("Set up manually", "Set up manually"),
}


def source_icon(source: Optional[str], asset_type: Optional[str] = None) -> str:
    """The icon key of a Purview source (or, with ``asset_type``, of one asset)."""

    if asset_type:
        if coverage_rules.is_file_type(asset_type) or re.search(
            r"folder|path|directory|container|prefix|bucket", str(asset_type), re.I
        ):
            return "folder"
        if re.search(r"table|view|collection|entity", str(asset_type), re.I):
            return "table"
    for pattern, icon in _SOURCE_ICONS:
        if pattern.search(str(source or "")):
            return icon
    return "table" if asset_type else "database"


def asset_kind(asset_type: Optional[str]) -> str:
    """A plain name for a Purview asset type: folder, table, database, file ..."""

    text = str(asset_type or "").lower()
    for pattern, name in (
        (r"resource_set", "resource set"),
        (r"_path$|_directory$|folder|prefix", "folder"),
        (r"filesystem|container|bucket", "container"),
        (r"_db$|_database$", "database"),
        (r"_view$", "view"),
        (r"table|_entity$|collection", "table"),
        (r"_server$|_service$|_mi$|_instance$", "server"),
        (r"object$|_file$", "file"),
    ):
        if re.search(pattern, text):
            return name
    return "asset"


def fabric_icon(kind: Optional[str]) -> str:
    return _FABRIC_ICONS.get(str(kind or ""), "database")


def fabric_type(kind: Optional[str], count: int = 1) -> str:
    one, many = _FABRIC_TYPES.get(str(kind or ""), ("Fabric item", "Fabric items"))
    return one if count == 1 else many


def short_text(value: Any, cap: int = TEXT_CAP) -> Optional[str]:
    """Untrusted source text, redacted and shortened for display."""

    if not isinstance(value, str) or not value.strip():
        return None
    text = redact(re.sub(r"\s+", " ", value).strip())[0]
    return text if len(text) <= cap else text[: cap - 1].rstrip() + "\u2026"


def concept_subject(kind: str) -> str:
    return f"{CONCEPT_PREFIX}{kind}"


# -- where it lands -------------------------------------------------------------------
def crumb_of_entry(
    entry: Optional[Dict[str, Any]], value: Optional[Dict[str, Any]] = None
) -> List[Dict[str, Any]]:
    """Domain > Workspace > Lakehouse parts of a recorded destination (summarized)."""

    if not entry:
        return []
    parts = []
    domain = entry.get("domain")
    if not domain and value:
        domain = (((value.get("workspace") or {}).get("new")) or {}).get("domain_name")
    if domain:
        parts.append({"k": "domain", "n": domain})
    if entry.get("workspace"):
        parts.append(
            {
                "k": "workspace",
                "n": entry["workspace"],
                "new": bool(entry.get("workspace_new")),
            }
        )
    if entry.get("lakehouse"):
        parts.append(
            {
                "k": "lakehouse",
                "n": entry["lakehouse"],
                "new": bool(entry.get("lakehouse_new")),
            }
        )
    return parts


def item_crumb(
    parts: List[Dict[str, Any]], kind: Optional[str]
) -> List[Dict[str, Any]]:
    """A mirrored database is itself the item in the workspace, so it has no lakehouse level."""

    if "mirror" in str(kind or ""):
        return [p for p in parts if p.get("k") != "lakehouse"]
    return parts


def crumb_of_rec(rec: Optional[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The same parts for a recommendation (``_rec_view`` shape)."""

    if not rec:
        return []
    parts = []
    domain = rec.get("domain") or {}
    workspace = rec.get("workspace") or {}
    if not domain.get("name"):
        new = ((rec.get("value") or {}).get("workspace") or {}).get("new") or {}
        if new.get("domain_name"):
            domain = {"name": new["domain_name"]}
    if domain.get("name"):
        parts.append({"k": "domain", "n": domain["name"]})
    if workspace.get("name"):
        parts.append(
            {
                "k": "workspace",
                "n": workspace["name"],
                "new": bool(workspace.get("new")),
            }
        )
    lakehouse = rec.get("lakehouse") or {}
    if lakehouse.get("name"):
        parts.append(
            {
                "k": "lakehouse",
                "n": lakehouse["name"],
                "new": bool(lakehouse.get("new")),
            }
        )
    return parts


# -- connections ----------------------------------------------------------------------
_CONN_TYPES = (
    (re.compile(r"data lake storage gen2", re.I), ("azuredatalakestorage",)),
    (re.compile(r"blob storage", re.I), ("azureblobs",)),
    (re.compile(r"azure sql|sql server", re.I), ("sql",)),
    (re.compile(r"postgres", re.I), ("postgresql",)),
    (re.compile(r"mysql", re.I), ("mysql",)),
    (re.compile(r"cosmos", re.I), ("cosmosdb",)),
    (re.compile(r"oracle", re.I), ("oracle",)),
    (re.compile(r"snowflake", re.I), ("snowflake",)),
    (re.compile(r"bigquery", re.I), ("googlebigquery",)),
    (re.compile(r"amazon s3", re.I), ("amazons3",)),
    (re.compile(r"dataverse", re.I), ("commondataservice", "dataverse")),
    (re.compile(r"databricks", re.I), ("azuredatabricksworkspace",)),
)


def _squash(value: Any) -> str:
    return re.sub(r"[^a-z0-9]", "", str(value or "").lower())


def connection_confidence(
    source: Optional[str], account: Optional[str], connections: Iterable[Dict[str, Any]]
) -> Optional[str]:
    """How confidently one of the person's connections matches a source account.

    The same rules as the Worklist connection card: the account in the endpoint is
    High, in the name Medium, and the only connection of a compatible type Low.
    ``None`` when nothing matches (or the connections are not known)."""

    acct = str(account or "").strip().lower()
    types = next(
        (t for pattern, t in _CONN_TYPES if pattern.search(str(source or ""))), None
    )
    host = (
        re.compile(r"(^|[/\s\"@])" + re.escape(acct) + r"(\.|[:;,/]|$)")
        if len(acct) >= 4
        else None
    )
    levels = []
    for c in connections or []:
        ctype = str(c.get("type") or "").lower()
        endpoint = bool(host and host.search(str(c.get("path") or "").lower()))
        if types and ctype not in types and not endpoint:
            continue
        named = len(acct) >= 4 and _squash(acct) in _squash(c.get("name"))
        levels.append(
            "high" if endpoint else "medium" if named else "low" if types else None
        )
    if "high" in levels:
        return "high"
    if "medium" in levels:
        return "medium"
    if types and levels.count("low") == 1:
        return "low"
    return None


def best_connection(
    source: Optional[str], account: Optional[str], connections: Iterable[Dict[str, Any]]
) -> Optional[Tuple[str, str]]:
    """``(connection id, confidence)`` of the connection that best matches a source
    account by the rules of :func:`connection_confidence`; None when none matches, or
    when two match equally well (the choice is then the person's)."""

    acct = str(account or "").strip().lower()
    types = next(
        (t for pattern, t in _CONN_TYPES if pattern.search(str(source or ""))), None
    )
    host = (
        re.compile(r"(^|[/\s\"@])" + re.escape(acct) + r"(\.|[:;,/]|$)")
        if len(acct) >= 4
        else None
    )
    found: Dict[str, List[str]] = {"high": [], "medium": [], "low": []}
    for c in connections or []:
        ctype = str(c.get("type") or "").lower()
        endpoint = bool(host and host.search(str(c.get("path") or "").lower()))
        if types and ctype not in types and not endpoint:
            continue
        named = len(acct) >= 4 and _squash(acct) in _squash(c.get("name"))
        level = "high" if endpoint else "medium" if named else "low" if types else None
        if level and c.get("id"):
            found[level].append(str(c["id"]))
    for level in ("high", "medium", "low"):
        if len(found[level]) == 1:
            return found[level][0], level
        if found[level]:
            return None
    return None


# -- tiers ----------------------------------------------------------------------------
TIERS = (
    ("high", "Quick wins", "High confidence"),
    ("medium", "Check these", "Medium confidence"),
    ("low", "Your call", "Low confidence"),
    ("guided", "Manual", "Manual"),
)
TIER_ORDER = {t: i for i, (t, _, _) in enumerate(TIERS)}
TIER_NAME = {t: name for t, name, _ in TIERS}
# Within a tier: where things land first, then what they need, then deferrals.
_KIND_RANK = {"dest": 0, "group": 1, "defer": 2, "curate": 2}


def order_rows(rows: List[Dict[str, Any]]) -> None:
    """Confidence tier first (High, Medium, Low, Guided), then impact: critical work,
    then how many items a decision settles."""

    rows.sort(
        key=lambda r: (
            TIER_ORDER.get(r.get("tier") or "low", 9),
            _KIND_RANK.get(r.get("type"), 1),
            -int(r.get("critical") or 0),
            -int(r.get("count") or 0),
            str(r.get("label") or ""),
        )
    )


def biggest(rows: List[Dict[str, Any]], covered: int) -> Optional[Dict[str, Any]]:
    """The open decision that settles the most items, when tier order puts it out of
    first view (after the first five decisions) and it is large (50 items or more)."""

    open_rows = [r for r in rows if not r.get("done")]
    big = max(open_rows, key=lambda r: r.get("count") or 0, default=None)
    if big is None or rows.index(big) < 5 or (big.get("count") or 0) < 50:
        return None
    return {
        "id": big["id"],
        "title": big.get("title") or big["label"],
        "count": big["count"],
        "tier": big["tier"],
        "share": round(100 * big["count"] / covered) if covered else 0,
    }


# -- the curation index ------------------------------------------------------------------
class CurationIndex:
    """Each asset's curation and the governance concepts, from one inventory snapshot.

    Built once per snapshot (one pass over the relationships); per-asset results are
    computed when asked for and kept."""

    def __init__(
        self, objects: List[Dict[str, Any]], relationships: List[Dict[str, Any]]
    ):
        self.by_key = {o["object_key"]: o for o in objects}
        self.out: Dict[str, List[Tuple[str, str, Dict[str, Any]]]] = {}
        self.columns: Dict[str, List[str]] = {}
        self.collection: Dict[str, str] = {}
        self.twins: Dict[str, List[str]] = {}
        self.used: Dict[str, set] = {kind: set() for kind in CONCEPT_BY_KIND}
        self._carrying: Dict[str, int] = {}
        self._parent: Optional[Dict[str, str]] = None
        relation_kind = {r: c["kind"] for c in COMING_LATER for r in c["relations"]}
        for rel in relationships:
            relation = rel["relation"]
            src = rel["from_key"]
            if relation == "in_collection":
                self.collection.setdefault(src, rel["to_key"])
            elif relation == "has_column":
                self.columns.setdefault(src, []).append(rel["to_key"])
            elif relation == "same_as":
                self.twins.setdefault(rel["to_key"], []).append(src)
            elif relation in _RELATION_CODE:
                self.out.setdefault(src, []).append(
                    (relation, rel["to_key"], rel.get("properties") or {})
                )
                kind = relation_kind.get(relation)
                if kind:
                    self.used[kind].add(rel["to_key"])
        self._memo: Dict[str, Dict[str, Any]] = {}
        self.label_names: Dict[str, str] = {}
        self._collection_names = {
            o["object_key"]: (o.get("payload") or {}).get("friendlyName")
            or o.get("name")
            for o in objects
            if o.get("object_type") == "collection"
        }

    # -- assets ---------------------------------------------------------------------------
    def collection_name(self, key: str) -> Optional[str]:
        target = self.collection.get(key)
        return self._collection_names.get(target) if target else None

    def _name(self, key: str) -> str:
        obj = self.by_key.get(key)
        if ":classification:" in key:
            return classification_name(obj or {"name": key.rsplit(":", 1)[-1]})
        if obj is not None:
            return str(
                (obj.get("payload") or {}).get("name")
                or obj.get("name")
                or key.rsplit(":", 1)[-1]
            )
        return key.rsplit(":", 1)[-1]

    def curation(self, key: str) -> Dict[str, Any]:
        """``{code: [values]}`` for one asset, its Unified Catalog twins and its columns."""

        found = self._memo.get(key)
        if found is not None:
            return found
        keys = [key] + self.twins.get(key, [])
        values: Dict[str, List[str]] = {}

        def add(code, value):
            bucket = values.setdefault(code, [])
            if value not in bucket:
                bucket.append(value)

        for k in keys:
            obj = self.by_key.get(k) or {}
            payload = obj.get("payload") or {}
            attributes = payload.get("attributes") or {}
            for text in (
                attributes.get("userDescription"),
                attributes.get("description"),
                payload.get("description"),
            ):
                if isinstance(text, str) and text.strip() and "desc" not in values:
                    add("desc", short_text(text))
            for container in (payload, attributes):
                for name in ("sensitivityLabel", "sensitivityLabelId", "labelId"):
                    label = container.get(name)
                    if isinstance(label, dict):
                        label = (
                            label.get("name")
                            or label.get("displayName")
                            or label.get("id")
                        )
                    if (
                        isinstance(label, str)
                        and label.strip()
                        and "label" not in values
                    ):
                        name = self.label_names.get(label.strip().lower(), label)
                        add("label", short_text(name, 60))
            for relation, to_key, props in self.out.get(k, []):
                code = _RELATION_CODE[relation]
                if code == "owner":
                    add(code, str(props.get("role") or "Contact"))
                elif code == "tag":
                    add(code, to_key.rsplit(":", 1)[-1])
                else:
                    add(code, self._name(to_key))
        for column in self.columns.get(key, []):
            for relation, to_key, _ in self.out.get(column, []):
                if relation in (
                    "classified_as",
                    "related_critical_data_element",
                    "has_term",
                ):
                    add(_RELATION_CODE[relation], self._name(to_key))
        self._memo[key] = values
        return values

    def outcomes(self, key: str, carried: Iterable[str]) -> List[List[Any]]:
        """``[[code, outcome, count, first value], ...]`` for one asset.

        ``carried`` are the curation codes the plan writes to the matched Fabric item
        (an item-equivalent destination); everything else is kept."""

        carried = set(carried)
        result = []
        for code, _, _ in CURATION:
            values = self.curation(key).get(code)
            if not values:
                continue
            if code in _LATER_CODES:
                outcome = LATER
            elif code in carried:
                outcome = GO
            else:
                outcome = KEPT
            result.append([code, outcome, len(values), values[0]])
        return result

    # -- concepts --------------------------------------------------------------------------
    def concept_objects(self, kind: str) -> List[Dict[str, Any]]:
        """The concepts of one kind that the inventory holds (classifications: only
        the ones some asset or column carries)."""

        spec = CONCEPT_BY_KIND[kind]
        if kind == "classifications":
            keys = sorted(self.used[kind])
            return [
                self.by_key.get(k)
                or {"object_key": k, "name": k.rsplit(":", 1)[-1], "payload": {}}
                for k in keys
            ]
        return sorted(
            (o for o in self.by_key.values() if o.get("object_type") in spec["types"]),
            key=lambda o: str(o.get("name") or ""),
        )

    def assets_carrying(self, kind: str) -> int:
        """How many assets carry a concept of this kind (on themselves or a column)."""

        if kind in self._carrying:
            return self._carrying[kind]
        if self._parent is None:
            self._parent = {c: a for a, cols in self.columns.items() for c in cols}
        relations = set(CONCEPT_BY_KIND[kind]["relations"])
        holders = {
            self._parent.get(src, src)
            for src, rels in self.out.items()
            if any(r in relations for r, _, _ in rels)
        }
        self._carrying[kind] = len(holders)
        return len(holders)

    def concept_usage(self, kind: str) -> Dict[str, set]:
        """``{concept key: {asset keys}}``: the in-scope assets (a column counts for its
        asset) that carry each concept of this kind."""

        memo = self.__dict__.setdefault("_usage", {})
        if kind in memo:
            return memo[kind]
        if self._parent is None:
            self._parent = {c: a for a, cols in self.columns.items() for c in cols}
        relations = set(CONCEPT_BY_KIND[kind]["relations"])
        usage: Dict[str, set] = {}
        for src, rels in self.out.items():
            for relation, to_key, _ in rels:
                if relation in relations:
                    usage.setdefault(to_key, set()).add(self._parent.get(src, src))
        memo[kind] = usage
        return usage

    def glossary_name(self, obj: Dict[str, Any]) -> str:
        """The glossary a term belongs to: its Data Map glossary, or for a Unified
        Catalog term, its governance domain."""

        payload = obj.get("payload") or {}
        anchor = (payload.get("anchor") or {}).get("glossaryGuid")
        if anchor:
            glossary = self.by_key.get(f"data_map:glossary:{anchor}") or {}
            return str(glossary.get("name") or "Glossary")
        domain = payload.get("domain") or payload.get("domainId")
        found = self.by_key.get(f"unified_catalog:governance_domain:{domain}")
        if found:
            return f"{found.get('name')} (Unified Catalog terms)"
        return "Other glossary terms"

    def has_concept(self, key: str, kind: str) -> bool:
        code = next(c for c, k in _LATER_CODES.items() if k == kind)
        return bool(self.curation(key).get(code))


def classification_name(obj: Dict[str, Any]) -> str:
    """A classification by its readable name ('Email address'), not its type name."""

    payload = obj.get("payload") or {}
    text = payload.get("description")
    if isinstance(text, str) and 0 < len(text.strip()) <= 40:
        return text.strip()
    return str(payload.get("name") or obj.get("name") or "")


def concept_config(obj: Dict[str, Any]) -> Dict[str, Any]:
    """The configuration of a governance concept: its definition, status and owners."""

    payload = obj.get("payload") or {}
    definition = (
        payload.get("description")
        or payload.get("longDescription")
        or payload.get("shortDescription")
        or payload.get("definition")
    )
    contacts = payload.get("contacts") or {}
    roles = []
    if isinstance(contacts, dict):
        for role, people in contacts.items():
            if people:
                roles.append(f"{str(role).capitalize()}: {len(people)}")
    for role in ("experts", "stewards"):
        if payload.get(role):
            roles.append(f"{role.capitalize()[:-1]}: {len(payload[role])}")
    name = str(
        payload.get("name")
        or obj.get("name")
        or obj.get("object_key", "").rsplit(":", 1)[-1]
    )
    if obj.get("object_type") == "classification" or ":classification:" in str(
        obj.get("object_key")
    ):
        # 'Email address', with its type name ('MICROSOFT.PERSONAL.EMAIL') as the detail.
        name, definition = classification_name(obj), name
    return {
        "key": obj.get("object_key"),
        "name": short_text(name, 80) or name,
        "definition": short_text(definition),
        "status": short_text(payload.get("status"), 30),
        "owners": roles[:2],
        "extra": [
            x
            for x in (
                short_text(payload.get("abbreviation"), 20)
                and f"Abbreviation: {short_text(payload.get('abbreviation'), 20)}",
                short_text(payload.get("dataType"), 30)
                and f"Data type: {short_text(payload.get('dataType'), 30)}",
                short_text(payload.get("type"), 30)
                and f"Type: {short_text(payload.get('type'), 30)}",
                "Endorsed" if payload.get("endorsed") else None,
                "System" if str(name).upper().startswith("MICROSOFT.") else None,
            )
            if x
        ],
    }


def deferred_value(decisions, kind: str) -> Optional[Dict[str, Any]]:
    """The recorded deferral of a concept kind, if any (``None`` when reopened)."""

    if decisions is None:
        return None
    value = decisions.get(concept_subject(kind), DEFER_ASPECT)
    return (
        value if isinstance(value, dict) and value.get("status") == "deferred" else None
    )


# -- the object map (read model and agent view) --------------------------------------------
OBJECT_MAP_COLUMNS = (
    (
        "object_key",
        "name",
        "source",
        "source_type",
        "collection",
        "becomes",
        "becomes_name",
        "location_path",
        "op_id",
        "status",
    )
    + tuple(f"{code}_outcome" for code, _, _ in CURATION)
    + ("curation_json",)
)
_PRIMARY = (
    "create_shortcut",
    "reuse_shortcut",
    "create_mirror",
    "reuse_mirror",
    "guided_landing",
)


def object_map(
    index: CurationIndex,
    operations: Iterable[Dict[str, Any]],
    decisions: Any,
    sources: Optional[Dict[str, str]] = None,
) -> List[Dict[str, Any]]:
    """One row per Purview asset: what it becomes in Fabric, where (Domain > Workspace >
    Lakehouse), and what happens to each piece of its curation (go, later, kept)."""

    import json

    from sempy_labs.migration._purview_to_fabric import _destinations as destinations

    operations = list(operations)
    carried: Dict[str, set] = {}
    by_asset: Dict[str, List[Dict[str, Any]]] = {}
    for op in operations:
        keys = op.get("source_keys") or []
        code = _CARRIERS.get(op.get("kind"))
        if (
            code
            and op.get("included") is not False
            and op.get("status")
            not in (
                "excluded",
                "deferred",
                "noop",
            )
        ):
            for k in keys:
                carried.setdefault(k, set()).add(code)
        mirror = "mirror" in str(op.get("kind"))
        for k in keys if mirror else keys[:1]:
            by_asset.setdefault(k, []).append(op)
    entries: Dict[str, Optional[List[Dict[str, Any]]]] = {}
    rows = []
    for key, obj in index.by_key.items():
        if obj.get("object_type") not in ("asset", "data_asset"):
            continue
        ops = by_asset.get(key) or []
        primary = next(
            (o for o in ops if o.get("kind") in _PRIMARY), ops[0] if ops else None
        )
        location = []
        if primary is not None:
            gid = primary.get("destination_group")
            if gid and gid not in entries:
                value = (
                    destinations.entry(decisions, gid)
                    if decisions is not None
                    else None
                )
                entries[gid] = (
                    crumb_of_entry(destinations.summarize(value), value)
                    if value
                    else []
                )
            location = item_crumb(
                entries.get(gid) or [] if gid else [], primary.get("kind")
            )
        outcomes = index.outcomes(key, carried.get(key, ()))
        row = {
            "object_key": key,
            "name": obj.get("name"),
            "source": (sources or {}).get(key),
            "source_type": obj.get("source_type"),
            "collection": index.collection_name(key),
            "becomes": fabric_type(primary.get("kind")) if primary else None,
            "becomes_name": (
                (
                    (primary.get("destination") or {}).get("name")
                    or primary.get("destination_label")
                )
                if primary
                else None
            ),
            "location_path": " \u203a ".join(p["n"] for p in location) or None,
            "op_id": primary["op_id"] if primary else None,
            "status": primary.get("status") if primary else None,
            "curation_json": json.dumps(
                [
                    {
                        "kind": CURATION_LABEL[c],
                        "outcome": o,
                        "count": n,
                        "values": (index.curation(key).get(c) or [])[:5],
                    }
                    for c, o, n, _ in outcomes
                ]
            ),
        }
        for code, _, _ in CURATION:
            row[f"{code}_outcome"] = None
        for code, outcome, _, _ in outcomes:
            row[f"{code}_outcome"] = outcome
        rows.append(row)
    rows.sort(key=lambda r: (r["collection"] or "", r["name"] or "", r["object_key"]))
    return rows
