"""Read-only extraction from Microsoft Purview (Data Map and Unified Catalog).

Ported from PV2FAB (``pv2fab/purview.py``). Every extractor returns an
:class:`ExtractionResult` that says explicitly whether the entity was read
completely, read empty, read partially, denied, absent or not extracted, so an
empty listing is never confused with one that did not run (AC-03.2, AC-04.2).
Payloads are preserved as received, minus secret values (FR-05, FR-36).
"""

import re
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from sempy_labs.migration._purview_to_fabric._contract import (
    DENIED,
    EXTRACTED,
    EXTRACTED_EMPTY,
    EXTRACTION_FAILED,
    NOT_EXTRACTED,
    NOT_PRESENT,
    PARTIAL,
    SKIPPED,
    object_key,
)
from sempy_labs.migration._purview_to_fabric._http import (
    ApiError,
    ContractError,
    PageResult,
    PurviewClient,
    collection_of,
    paginate_limit_offset,
    paginate_next_link,
    paginate_search_datamap,
    paginate_skip_token,
    paginate_skip_top,
    paginate_values_skip_token,
    parallel_map,
    validated_items,
)
from sempy_labs.migration._purview_to_fabric._redaction import redact, redact_text

DATAMAP_API_VERSION = "2023-09-01"
UNIFIED_API_VERSION = "2026-03-20-preview"
ACCOUNT_API_VERSION = "2019-11-01-preview"
UNIFIED_ENDPOINT = "https://api.purview-service.microsoft.com"

DATA_MAP = "data_map"
UNIFIED_CATALOG = "unified_catalog"
EXPERIENCE_LABELS = {DATA_MAP: "Data Map", UNIFIED_CATALOG: "Unified Catalog"}

PRESENT, ABSENT, UNKNOWN_STATE = "present", "absent", "unknown"

# Purview features with no export in this release. They are listed in every
# inventory as known features with an extraction limitation (AC-05.2) so they
# are never reported as migrated or as absent.
NOT_EXTRACTED_FEATURES = {
    "lineage": (
        DATA_MAP,
        "The lineage graph is not read or migrated in this release; process entities "
        "found in the catalog are preserved with their inputs and outputs. Lineage "
        "stays in Purview and must be exported before retirement.",
    ),
    "sensitive_information_types": (
        DATA_MAP,
        "Sensitive information types, scan rule sets and scan evidence are not read in "
        "this release (scanning data plane).",
    ),
    "data_quality": (
        UNIFIED_CATALOG,
        "Data quality rules, scores and history are not read in this release.",
    ),
    "health_management": (
        UNIFIED_CATALOG,
        "Health management actions and insights have no export contract in this release.",
    ),
    "workflows": (
        UNIFIED_CATALOG,
        "Workflows and approval history are not read in this release.",
    ),
}


# The relationship kinds asked of each Unified Catalog Data Asset (AC-04.8): TERM and
# DATAPRODUCT only. The service refuses others with HTTP 400 DataCatalogInvalidEntity
# (seen live: DOMAIN and CRITICALDATAELEMENT, which PV2FAB asked for until 3.13.15).
DATA_ASSET_RELATIONSHIP_KINDS = (
    ("TERM", "term"),
    ("DATAPRODUCT", "data_product"),
)


@dataclass
class ExtractedObject:
    object_type: str
    source_id: str
    name: Optional[str]
    payload: Dict[str, Any]
    source_type: Optional[str] = None
    qualified_name: Optional[str] = None
    parent: Optional[Tuple[str, str]] = None  # (object_type, source_id)


@dataclass
class ExtractedRelationship:
    from_ref: Tuple[str, str]
    relation: str
    to_ref: Tuple[str, str]
    to_experience: Optional[str] = None
    properties: Dict[str, Any] = field(default_factory=dict)


@dataclass
class ExtractionResult:
    entity: str
    experience: str
    status: str
    objects: List[ExtractedObject] = field(default_factory=list)
    relationships: List[ExtractedRelationship] = field(default_factory=list)
    pages: int = 0
    error_class: Optional[str] = None
    detail: Optional[str] = None
    redactions: int = 0
    # Objects and relationships already handed to ``PurviewSource.checkpoint`` (or
    # saved by an interrupted inventory); they are no longer in the lists above.
    saved: int = 0
    saved_relationships: int = 0


# Unified Catalog lists that answer 403 while the catalog has no governance domain.
_NEED_A_DOMAIN = frozenset(
    ("glossary_terms", "critical_data_elements", "data_products", "objectives")
)
NO_DOMAINS_YET = (
    "Unified Catalog has no governance domains yet, so there is nothing to read here."
)


def _status_for(items: list, problems: List[str], page: Optional[PageResult]) -> str:
    if problems or (page is not None and page.truncated):
        return PARTIAL
    return EXTRACTED if items else EXTRACTED_EMPTY


def _failure(
    entity: str, experience: str, exc: Exception, partial_objects=None
) -> ExtractionResult:
    if isinstance(exc, ApiError):
        status = DENIED if exc.status in (401, 403) else EXTRACTION_FAILED
        error_class, detail = exc.error_class, str(exc)
    elif isinstance(exc, ContractError):
        status, error_class, detail = EXTRACTION_FAILED, "CONTRACT", str(exc)
    else:
        raise exc
    if partial_objects:
        status = PARTIAL
    return ExtractionResult(
        entity,
        experience,
        status,
        objects=list(partial_objects or []),
        error_class=error_class,
        detail=detail,
    )


def _redact_result(result: "ExtractionResult") -> int:
    """Remove secrets from everything an extraction will persist; return the count."""

    total = 0

    def text(value):
        nonlocal total
        if not isinstance(value, str):
            return value
        value, count = redact_text(value)
        total += count
        return value

    for obj in result.objects:
        obj.payload, count = redact(obj.payload)
        total += count
        obj.name = text(obj.name)
        obj.qualified_name = text(obj.qualified_name)
        obj.source_type = text(obj.source_type)
        obj.source_id = text(obj.source_id)
        if obj.parent:
            obj.parent = (obj.parent[0], text(obj.parent[1]))
    for rel in result.relationships:
        rel.from_ref = (rel.from_ref[0], text(rel.from_ref[1]))
        rel.to_ref = (rel.to_ref[0], text(rel.to_ref[1]))
        rel.properties, count = redact(rel.properties)
        total += count
    return total


def _atlas_attr(attributes: Dict[str, Any], name: str) -> Any:
    value = attributes.get(name)
    return value if value not in ("", None) else None


def _guids(value: Any) -> List[str]:
    refs = value if isinstance(value, list) else [value]
    return [str(r["guid"]) for r in refs if isinstance(r, dict) and r.get("guid")]


GLOSSARY_TYPE_PREFIX = "AtlasGlossary"


def _is_glossary_hit(hit: Dict[str, Any]) -> bool:
    """A search hit for a glossary term, category or glossary (Data Map search)."""

    return str(hit.get("entityType") or "").startswith(GLOSSARY_TYPE_PREFIX) or str(
        hit.get("objectType") or ""
    ).lower().startswith("glossary")


def is_builtin_classification(definition: Dict[str, Any]) -> bool:
    """System classifications are named ``MICROSOFT.*`` and created by Purview."""

    return str(definition.get("name") or "").upper().startswith("MICROSOFT.")


def is_lineage_process(entity: Dict[str, Any]) -> bool:
    """Atlas Process entities (and subtypes) carry ``inputs`` and ``outputs``."""

    attributes = entity.get("attributes") or {}
    return entity.get("typeName") == "Process" or (
        "inputs" in attributes and "outputs" in attributes
    )


_GUID = r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
_FABRIC_ITEM_URL = re.compile(
    rf"^https://app\.(?:fabric\.microsoft|powerbi)\.com/groups/{_GUID}/[A-Za-z]+/{_GUID}/?$",
    re.IGNORECASE,
)


def is_fabric_item_process(entity: Dict[str, Any]) -> bool:
    """A Process subtype that is itself a Fabric item (notebook, pipeline, Spark job).

    Purview scans these Fabric items as Process types, but they are workspace
    items whose description and tags migrate like any other matched asset.
    """

    qualified_name = _atlas_attr(entity.get("attributes") or {}, "qualifiedName")
    return bool(_FABRIC_ITEM_URL.match(str(qualified_name or "")))


def is_atlas_column(entity: Dict[str, Any]) -> bool:
    lowered = str(entity.get("typeName") or "").lower()
    return "column" in lowered and not any(
        h in lowered for h in ("process", "lineage", "mapping")
    )


def atlas_columns(
    entity: Dict[str, Any], referred: Dict[str, Any]
) -> List[Dict[str, Any]]:
    """Column entities referenced by a table-like entity in one bulk response.

    Only referenced entities are followed (directly or through one
    ``tabular_schema`` hop); nothing is inferred from names.
    """

    if is_atlas_column(entity):
        return []
    found: Dict[str, Dict[str, Any]] = {}
    for value in (entity.get("relationshipAttributes") or {}).values():
        for guid in _guids(value):
            target = referred.get(guid)
            if not isinstance(target, dict):
                continue
            if is_atlas_column(target):
                found.setdefault(guid, target)
            elif str(target.get("typeName") or "").lower() == "tabular_schema":
                for inner in (target.get("relationshipAttributes") or {}).values():
                    for inner_guid in _guids(inner):
                        column = referred.get(inner_guid)
                        if isinstance(column, dict) and is_atlas_column(column):
                            found.setdefault(inner_guid, column)
    return list(found.values())


class PurviewSource:
    """Reads one Purview account through its Data Map and Unified Catalog APIs.

    Parameters
    ----------
    client : PurviewClient
        The read-only HTTP client.
    account_name : str
        The Purview account name (``<account>.purview.azure.com``).
    datamap_endpoint : str, default=None
        Overrides the Data Map host (e.g. a private endpoint). By default the
        account host and then the shared Purview service host are probed.
    unified_endpoint : str, default=None
        Overrides the Unified Catalog host.
    read_workers : int, default=4
        Concurrent reads for independent batches.
    read_relationships : bool, default=True
        Read Unified Catalog Data Asset relationships (terms, data products,
        critical data elements); one call per asset and kind.
    max_relationship_assets : int, default=5000
        Cap on the assets whose relationships are read; beyond it the
        extraction is reported as partial.
    """

    def __init__(
        self,
        client: PurviewClient,
        account_name: str,
        datamap_endpoint: Optional[str] = None,
        unified_endpoint: Optional[str] = None,
        read_workers: int = 4,
        page_size: int = 1000,
        entity_batch_size: int = 100,
        read_relationships: bool = True,
        max_relationship_assets: int = 5000,
    ):
        self.client = client
        self.account_name = account_name
        self.account_base = f"https://{account_name}.purview.azure.com"
        self.datamap_candidates = (
            [datamap_endpoint.rstrip("/")]
            if datamap_endpoint
            else [self.account_base, UNIFIED_ENDPOINT]
        )
        self.datamap_base = self.datamap_candidates[0]
        self.unified_base = (unified_endpoint or UNIFIED_ENDPOINT).rstrip("/")
        self.read_workers = max(1, int(read_workers))
        self.page_size = page_size
        self.entity_batch_size = entity_batch_size
        self.read_relationships = read_relationships
        self.max_relationship_assets = max_relationship_assets
        self.experiences: Dict[str, Dict[str, Any]] = {}
        # Data Asset ids read by the current inventory (None until read).
        self._uc_data_asset_ids: Optional[List[str]] = None
        # Outcome of each entity in the current inventory.
        self.statuses: Dict[str, str] = {}
        # Classification names used by the inventoried assets and columns.
        self._used_classifications: set = set()
        # ``activity(detail)`` receives progress while a scope is read: ``phase``,
        # ``done`` and ``total`` (None while unknown) and ``unit``.
        self.activity: Optional[Callable[[Dict[str, Any]], None]] = None
        # ``checkpoint(batch, done, total)`` receives the asset details read so far
        # (already redacted) so they can be saved before the scope finishes; an
        # interrupted inventory then resumes instead of starting again.
        self.checkpoint: Optional[Callable[["ExtractionResult", int, int], None]] = None
        self.checkpoint_seconds = 120.0
        self.checkpoint_rows = 25000
        # Asset and column IDs already saved by an interrupted inventory.
        self.resume_ids: set = set()

    # -- endpoints ----------------------------------------------------------
    def _dm(self, path: str) -> str:
        return f"{self.datamap_base}/datamap/api{path}"

    def _uc(self, path: str) -> str:
        return f"{self.unified_base}/datagovernance/catalog{path}"

    # -- detection -----------------------------------------------------------
    @staticmethod
    def _state_of(exc: Optional[Exception]) -> Tuple[str, str]:
        if exc is None:
            return PRESENT, "OK"
        status = getattr(exc, "status", None)
        if status == 404:
            return ABSENT, "NOT_FOUND"
        if status in (401, 403):
            return UNKNOWN_STATE, "ACCESS_DENIED"
        if status == 429:
            return UNKNOWN_STATE, "THROTTLED"
        if isinstance(status, int) and status >= 500:
            return UNKNOWN_STATE, "SERVICE_FAILURE"
        return UNKNOWN_STATE, getattr(exc, "error_class", "NETWORK")

    def _probe(
        self, url: str, params: Dict[str, Any], family: str
    ) -> Optional[Exception]:
        try:
            self.client.get(url, family=family, params=params)
            return None
        except ApiError as exc:
            return exc

    def detect(self) -> Dict[str, Dict[str, Any]]:
        """Three-state detection of each experience: present, absent or unknown.

        A 403 never means "absent": it means the experience could not be seen,
        so its scope stays incomplete (AC-03.2).
        """

        attempts = []
        state, reason, status = ABSENT, "NOT_FOUND", None
        for base in self.datamap_candidates:
            exc = self._probe(
                f"{base}/datamap/api/atlas/v2/types/typedefs",
                {"api-version": DATAMAP_API_VERSION},
                "purview_datamap",
            )
            state, reason = self._state_of(exc)
            status = getattr(exc, "status", 200)
            attempts.append({"host": base, "state": state, "status": status})
            if state != ABSENT:
                self.datamap_base = base
                break
        self.experiences[DATA_MAP] = {
            "state": state,
            "reason": reason,
            "status": status,
            "host": self.datamap_base,
            "attempts": attempts,
        }
        exc = self._probe(
            self._uc("/businessdomains"),
            {"api-version": UNIFIED_API_VERSION, "top": 1, "skip": 0},
            "uc_list",
        )
        state, reason = self._state_of(exc)
        self.experiences[UNIFIED_CATALOG] = {
            "state": state,
            "reason": reason,
            "status": getattr(exc, "status", 200),
            "host": self.unified_base,
        }
        return self.experiences

    # -- plan of extraction ---------------------------------------------------
    def entities(self) -> List[Tuple[str, str, Callable[[], ExtractionResult]]]:
        """``(entity, experience, extractor)`` for every entity of this account.

        Called once per inventory; it also forgets the previous inventory's results.
        """

        self.statuses = {}
        self._uc_data_asset_ids = None
        self._used_classifications = set()
        self.resume_ids = set()
        return [
            ("data_map_assets", DATA_MAP, self.extract_datamap_assets),
            ("data_map_glossary", DATA_MAP, self.extract_datamap_glossary),
            ("data_map_type_definitions", DATA_MAP, self.extract_datamap_typedefs),
            ("data_map_collections", DATA_MAP, self.extract_collections),
            ("metadata_policies", DATA_MAP, self.extract_metadata_policies),
            ("governance_domains", UNIFIED_CATALOG, self.extract_domains),
            ("glossary_terms", UNIFIED_CATALOG, self.extract_terms),
            ("critical_data_elements", UNIFIED_CATALOG, self.extract_cdes),
            ("data_products", UNIFIED_CATALOG, self.extract_data_products),
            ("data_assets", UNIFIED_CATALOG, self.extract_data_assets),
            (
                "data_asset_relationships",
                UNIFIED_CATALOG,
                self.extract_data_asset_relationships,
            ),
            ("policies", UNIFIED_CATALOG, self.extract_policies),
            ("objectives", UNIFIED_CATALOG, self.extract_objectives),
        ]

    def restore(
        self,
        statuses: Dict[str, str],
        data_asset_ids: Optional[List[str]],
        used_classifications: Iterable[str],
        resume_ids: Iterable[str],
    ) -> None:
        """Continue an interrupted inventory: what earlier scopes already read.

        Call after :meth:`entities`. Later scopes depend on earlier ones (the
        relationships of the data assets, the classifications the assets use).
        """

        self.statuses.update(statuses)
        if data_asset_ids is not None:
            self._uc_data_asset_ids = list(data_asset_ids)
        self._used_classifications.update(used_classifications)
        self.resume_ids = set(resume_ids)

    def _report(self, phase: str, done: int, total: Optional[int], unit: str) -> None:
        if self.activity is not None:
            self.activity({"phase": phase, "done": done, "total": total, "unit": unit})

    def _pages(self, phase: str) -> Callable[[int, int], None]:
        return lambda pages, items: self._report(phase, items, None, "results")

    def run(
        self, entity: str, experience: str, extractor: Callable
    ) -> ExtractionResult:
        """Run one extractor, honouring the detected state of its experience."""

        result = self._run(entity, experience, extractor)
        self.statuses[entity] = result.status
        result.redactions += _redact_result(result)
        return result

    def _run(
        self, entity: str, experience: str, extractor: Callable
    ) -> ExtractionResult:
        info = self.experiences.get(experience) or {}
        state = info.get("state")
        if state == ABSENT:
            return ExtractionResult(
                entity,
                experience,
                NOT_PRESENT,
                detail=f"{EXPERIENCE_LABELS[experience]} is not present for this account.",
            )
        if state == UNKNOWN_STATE and info.get("reason") != "ACCESS_DENIED":
            return ExtractionResult(
                entity,
                experience,
                DENIED if info.get("reason") == "ACCESS_DENIED" else EXTRACTION_FAILED,
                error_class=info.get("reason"),
                detail=f"{EXPERIENCE_LABELS[experience]} could not be read "
                f"({info.get('reason')}); this scope is incomplete, not empty.",
            )
        # A denied probe does not mean every scope is denied: roles are granted per
        # scope (for example policies but not domains), so each scope is read and
        # reports its own outcome (AC-03.2).
        try:
            return extractor()
        except (ApiError, ContractError) as exc:
            if (
                isinstance(exc, ApiError)
                and exc.status == 403
                and entity in _NEED_A_DOMAIN
                and self.statuses.get("governance_domains") == EXTRACTED_EMPTY
            ):
                # An enabled but empty Unified Catalog answers 403 "Not authorized to
                # access account" on these lists until the first governance domain
                # exists: nothing to read yet, not a missing role.
                return ExtractionResult(
                    entity, experience, EXTRACTED_EMPTY, detail=NO_DOMAINS_YET
                )
            return _failure(entity, experience, exc)

    # -- Data Map -------------------------------------------------------------
    def extract_datamap_assets(self) -> ExtractionResult:
        """Search + batched ``/entity/bulk`` hydration, keeping referenced columns.

        Details are handed to :attr:`checkpoint` every :attr:`checkpoint_seconds`
        or :attr:`checkpoint_rows` objects, and assets in :attr:`resume_ids` (saved
        by an interrupted inventory) are not read again.
        """

        entity, experience = "data_map_assets", DATA_MAP
        page = paginate_search_datamap(
            self.client,
            self._dm("/search/query"),
            DATAMAP_API_VERSION,
            self.page_size,
            on_page=self._pages("Listing Data Map assets"),
        )
        hits, problems = validated_items(page.items, ("id",), "search hit")
        # Glossary terms are also search results; they are inventoried (with their
        # glossary and categories) by the glossary scope, so they are counted once.
        listed = [hit["id"] for hit in hits if not _is_glossary_hit(hit)]
        done_before = self.resume_ids & set(listed)
        guids = [guid for guid in listed if guid not in done_before]
        size, total = self.entity_batch_size, len(guids)
        chunks = [
            guids[start:end]
            for start, end in zip(
                range(0, total, size), range(size, total + size, size)
            )
        ]

        def hydrate(chunk):
            payload = self.client.get(
                self._dm("/atlas/v2/entity/bulk"),
                family="purview_datamap",
                params={"guid": chunk, "api-version": DATAMAP_API_VERSION},
            )
            entities = collection_of(payload, "entities", "entity/bulk")
            referred = payload.get("referredEntities") or {}
            if not isinstance(referred, dict):
                raise ContractError("entity/bulk: referredEntities must be an object")
            return entities, referred

        result = ExtractionResult(entity, experience, EXTRACTED, pages=page.pages)
        result.saved = len(self.resume_ids)
        seen: set = set(self.resume_ids)
        failures: List[Exception] = []
        done, overall = len(done_before), len(listed)
        last = time.monotonic()
        self._report("Reading asset details", done, overall, "assets")
        for chunk, ok, value in parallel_map(hydrate, chunks, self.read_workers):
            done += len(chunk)
            if not ok:
                if isinstance(value, (ApiError, ContractError)):
                    failures.append(value)
                    continue
                raise value
            entities, referred = value
            for item in entities:
                self._add_atlas_entity(result, item, referred, seen)
            if self.checkpoint is not None and (
                len(result.objects) >= self.checkpoint_rows
                or time.monotonic() - last >= self.checkpoint_seconds
            ):
                self._flush(result, done, overall)
                last = time.monotonic()
            self._report("Reading asset details", done, overall, "assets")
        if failures and not (result.objects or result.saved):
            return _failure(entity, experience, failures[0])
        if failures:
            problems.append(f"{len(failures)} of {len(chunks)} detail batch(es) failed")
            result.error_class = getattr(failures[0], "error_class", "CONTRACT")
        result.status = _status_for(
            result.objects or ([None] if result.saved else []), problems, page
        )
        result.detail = "; ".join(problems) or None
        return result

    def _flush(self, result: ExtractionResult, done: int, total: int) -> None:
        """Hand the objects read so far to :attr:`checkpoint` (redacted first)."""

        if not (result.objects or result.relationships):
            return
        batch = ExtractionResult(
            result.entity,
            result.experience,
            result.status,
            objects=result.objects,
            relationships=result.relationships,
        )
        batch.redactions = _redact_result(batch)
        self._report("Saving progress", done, total, "assets")
        self.checkpoint(batch, done, total)
        result.redactions += batch.redactions
        result.saved += len(batch.objects)
        result.saved_relationships += len(batch.relationships)
        result.objects, result.relationships = [], []

    def _add_atlas_entity(self, result, item, referred, seen) -> None:
        guid = item.get("guid")
        if (
            not guid
            or guid in seen
            or str(item.get("typeName")).startswith(GLOSSARY_TYPE_PREFIX)
        ):
            return
        seen.add(guid)
        attributes = item.get("attributes") or {}
        if is_atlas_column(item):
            object_type = "column"
        elif is_lineage_process(item) and not is_fabric_item_process(item):
            object_type = "lineage_process"
        else:
            object_type = "asset"
        obj = ExtractedObject(
            object_type=object_type,
            source_id=str(guid),
            name=_atlas_attr(attributes, "name"),
            qualified_name=_atlas_attr(attributes, "qualifiedName"),
            source_type=item.get("typeName"),
            payload=item,
        )
        result.objects.append(obj)
        ref = (object_type, str(guid))
        self._atlas_relationships(result, ref, item)
        for column in atlas_columns(item, referred):
            column_guid = column.get("guid")
            if column_guid in seen:
                continue
            seen.add(column_guid)
            column_attributes = column.get("attributes") or {}
            result.objects.append(
                ExtractedObject(
                    object_type="column",
                    source_id=str(column_guid),
                    name=_atlas_attr(column_attributes, "name"),
                    qualified_name=_atlas_attr(column_attributes, "qualifiedName"),
                    source_type=column.get("typeName"),
                    payload=column,
                    parent=ref,
                )
            )
            result.relationships.append(
                ExtractedRelationship(ref, "has_column", ("column", str(column_guid)))
            )
            self._atlas_relationships(result, ("column", str(column_guid)), column)

    def _atlas_relationships(self, result, ref, item) -> None:
        for classification in item.get("classifications") or []:
            if isinstance(classification, dict) and classification.get("typeName"):
                self._used_classifications.add(classification["typeName"])
                result.relationships.append(
                    ExtractedRelationship(
                        ref,
                        "classified_as",
                        ("classification", classification["typeName"]),
                    )
                )
        meanings = item.get("meanings") or (
            item.get("relationshipAttributes") or {}
        ).get("meanings")
        for meaning in meanings or []:
            term_guid = isinstance(meaning, dict) and (
                meaning.get("termGuid") or meaning.get("guid")
            )
            if term_guid:
                result.relationships.append(
                    ExtractedRelationship(
                        ref, "has_term", ("glossary_term", str(term_guid))
                    )
                )
        for label in item.get("labels") or []:
            if isinstance(label, str) and label:
                result.relationships.append(
                    ExtractedRelationship(ref, "tagged", ("asset_tag", label))
                )
        collection_id = item.get("collectionId")
        if collection_id:
            result.relationships.append(
                ExtractedRelationship(
                    ref, "in_collection", ("collection", str(collection_id))
                )
            )
        for role, contacts in (item.get("contacts") or {}).items():
            for contact in contacts or []:
                if isinstance(contact, dict) and contact.get("id"):
                    result.relationships.append(
                        ExtractedRelationship(
                            ref,
                            "contact",
                            ("principal", str(contact["id"])),
                            to_experience="entra",
                            properties={"role": role},
                        )
                    )

    def extract_datamap_glossary(self) -> ExtractionResult:
        """Classic glossaries and their paginated terms."""

        result = ExtractionResult("data_map_glossary", DATA_MAP, EXTRACTED)
        page = paginate_limit_offset(
            self.client,
            self._dm("/atlas/v2/glossary"),
            DATAMAP_API_VERSION,
            page_size=self.page_size,
            extra_params={"ignoreTermsAndCategories": "true"},
        )
        glossaries, problems = validated_items(page.items, ("guid",), "glossary")
        result.pages = page.pages
        truncated = page.truncated
        for glossary in glossaries:
            glossary_ref = ("glossary", str(glossary["guid"]))
            result.objects.append(
                ExtractedObject(
                    "glossary", str(glossary["guid"]), glossary.get("name"), glossary
                )
            )
            try:
                terms_page = paginate_limit_offset(
                    self.client,
                    self._dm(f"/atlas/v2/glossary/{glossary['guid']}/terms"),
                    DATAMAP_API_VERSION,
                    page_size=self.page_size,
                )
            except (ApiError, ContractError) as exc:
                problems.append(f"terms of glossary '{glossary.get('name')}': {exc}")
                continue
            result.pages += terms_page.pages
            truncated = truncated or terms_page.truncated
            try:
                categories_page = paginate_limit_offset(
                    self.client,
                    self._dm(f"/atlas/v2/glossary/{glossary['guid']}/categories"),
                    DATAMAP_API_VERSION,
                    page_size=self.page_size,
                )
            except (ApiError, ContractError) as exc:
                problems.append(
                    f"categories of glossary '{glossary.get('name')}': {exc}"
                )
            else:
                result.pages += categories_page.pages
                truncated = truncated or categories_page.truncated
                categories, category_problems = validated_items(
                    categories_page.items, ("guid",), "glossary category"
                )
                problems += category_problems
                for category in categories:
                    parent_id = (category.get("parentCategory") or {}).get(
                        "categoryGuid"
                    )
                    result.objects.append(
                        ExtractedObject(
                            "glossary_category",
                            str(category["guid"]),
                            category.get("name"),
                            category,
                            qualified_name=category.get("qualifiedName"),
                            parent=(
                                ("glossary_category", str(parent_id))
                                if parent_id
                                else glossary_ref
                            ),
                        )
                    )
            terms, term_problems = validated_items(
                terms_page.items, ("guid", "termGuid"), "glossary term"
            )
            problems += term_problems
            for term in terms:
                term_id = str(term.get("guid") or term.get("termGuid"))
                result.objects.append(
                    ExtractedObject(
                        "glossary_term",
                        term_id,
                        term.get("name") or term.get("displayText"),
                        term,
                        qualified_name=term.get("qualifiedName"),
                        parent=glossary_ref,
                    )
                )
        result.status = (
            PARTIAL
            if problems or truncated
            else (EXTRACTED if result.objects else EXTRACTED_EMPTY)
        )
        result.detail = "; ".join(problems) or None
        return result

    def extract_datamap_typedefs(self) -> ExtractionResult:
        """Classification definitions and managed-attribute (business metadata) templates."""

        payload = self.client.get(
            self._dm("/atlas/v2/types/typedefs"),
            family="purview_datamap",
            params={"api-version": DATAMAP_API_VERSION},
        )
        if not isinstance(payload, dict):
            raise ContractError("typedefs must answer a JSON object")
        result = ExtractionResult(
            "data_map_type_definitions", DATA_MAP, EXTRACTED, pages=1
        )
        # Built-in classifications ship with Purview and are not customer metadata:
        # only those the inventoried assets use are kept, unless the asset scope
        # was not fully read (then every definition is kept, so nothing is lost).
        assets_read = self.statuses.get("data_map_assets") in (
            EXTRACTED,
            EXTRACTED_EMPTY,
        )
        skipped = 0
        for key, object_type in (
            ("classificationDefs", "classification"),
            ("businessMetadataDefs", "custom_attribute_template"),
        ):
            items = collection_of(payload, key, "typedefs") if key in payload else []
            for item in items:
                if not item.get("name"):
                    continue
                if (
                    object_type == "classification"
                    and assets_read
                    and is_builtin_classification(item)
                    and item["name"] not in self._used_classifications
                ):
                    skipped += 1
                    continue
                result.objects.append(
                    ExtractedObject(object_type, item["name"], item["name"], item)
                )
        result.status = EXTRACTED if result.objects else EXTRACTED_EMPTY
        if skipped:
            result.detail = (
                f"{skipped} built-in classification definition(s) that no inventoried "
                "asset uses are part of Purview, not customer metadata, and are not counted."
            )
        return result

    def extract_collections(self) -> ExtractionResult:
        """Collections (account data plane, ``$skipToken`` pagination)."""

        page = paginate_skip_token(
            self.client, f"{self.account_base}/account/collections", ACCOUNT_API_VERSION
        )
        items, problems = validated_items(page.items, ("name",), "collection")
        result = ExtractionResult(
            "data_map_collections", DATA_MAP, EXTRACTED, pages=page.pages
        )
        for item in items:
            parent = (item.get("parentCollection") or {}).get("referenceName")
            result.objects.append(
                ExtractedObject(
                    "collection",
                    item["name"],
                    item.get("friendlyName") or item["name"],
                    item,
                    parent=("collection", parent) if parent else None,
                )
            )
        result.status = _status_for(items, problems, page)
        result.detail = "; ".join(problems) or None
        return result

    def extract_metadata_policies(self) -> ExtractionResult:
        """Read direct Data Map collection role memberships, never source access policies.

        https://learn.microsoft.com/rest/api/purview/metadatapolicydataplane/metadata-policy/list-all
        """

        # This documented listing uses "values" and nextLink, not account collections'
        # $skipToken contract. Keep denied/partial reads visible as their own scope.
        from sempy_labs.migration._purview_to_fabric._http import next_link_of

        url = f"{self.account_base}/policyStore/metadataPolicies?api-version=2021-07-01-preview"
        origin, seen, pages, items = url, set(), 0, []
        while url and url not in seen and pages < 1000:
            seen.add(url)
            payload = self.client.get(url, family="metadata_policies")
            items.extend(collection_of(payload, "values", "metadata policies"))
            pages += 1
            url = next_link_of(payload, origin, "metadata policies")
        items, problems = validated_items(items, ("id",), "metadata_policy")
        result = ExtractionResult("metadata_policies", DATA_MAP, EXTRACTED, pages=pages)
        result.objects = [
            ExtractedObject("metadata_policy", str(item["id"]), item.get("name"), item)
            for item in items
        ]
        result.status = (
            PARTIAL if url or problems else EXTRACTED if items else EXTRACTED_EMPTY
        )
        result.detail = "; ".join(problems) or (
            "Listing is incomplete." if url else None
        )
        return result

    # -- Unified Catalog --------------------------------------------------------
    def _uc_list(
        self,
        entity: str,
        path: str,
        object_type: str,
        family: str = "uc_list",
        extra_params: Optional[Dict[str, Any]] = None,
    ) -> ExtractionResult:
        page = paginate_skip_top(
            self.client,
            self._uc(path),
            UNIFIED_API_VERSION,
            page_size=100,
            extra_params=extra_params,
            family=family,
            on_page=self._pages(f"Listing {entity.replace('_', ' ')}"),
        )
        items, problems = validated_items(page.items, ("id",), object_type)
        result = ExtractionResult(entity, UNIFIED_CATALOG, EXTRACTED, pages=page.pages)
        for item in items:
            ref = (object_type, str(item["id"]))
            parent_id = item.get("parentId")
            result.objects.append(
                ExtractedObject(
                    object_type,
                    str(item["id"]),
                    # Objectives (OKRs) have no name; their statement is "definition".
                    item.get("name") or item.get("definition"),
                    item,
                    parent=(object_type, str(parent_id)) if parent_id else None,
                )
            )
            domain = item.get("domain") or item.get("domainId")
            if domain and object_type != "governance_domain":
                result.relationships.append(
                    ExtractedRelationship(
                        ref, "in_domain", ("governance_domain", str(domain))
                    )
                )
            if parent_id:
                result.relationships.append(
                    ExtractedRelationship(
                        ref, "child_of", (object_type, str(parent_id))
                    )
                )
            for role, contacts in (item.get("contacts") or {}).items():
                for contact in contacts or []:
                    if isinstance(contact, dict) and contact.get("id"):
                        result.relationships.append(
                            ExtractedRelationship(
                                ref,
                                "contact",
                                ("principal", str(contact["id"])),
                                to_experience="entra",
                                properties={"role": role},
                            )
                        )
        result.status = _status_for(items, problems, page)
        result.detail = "; ".join(problems) or None
        return result

    def extract_domains(self) -> ExtractionResult:
        return self._uc_list(
            "governance_domains", "/businessdomains", "governance_domain"
        )

    def extract_terms(self) -> ExtractionResult:
        return self._uc_list("glossary_terms", "/terms", "term")

    def extract_cdes(self) -> ExtractionResult:
        return self._uc_list(
            "critical_data_elements", "/criticalDataElements", "critical_data_element"
        )

    def extract_data_products(self) -> ExtractionResult:
        return self._uc_list("data_products", "/dataProducts", "data_product")

    def extract_objectives(self) -> ExtractionResult:
        return self._uc_list("objectives", "/objectives", "objective")

    def extract_data_assets(self) -> ExtractionResult:
        """Data Assets: the Unified Catalog technical inventory."""

        self._uc_data_asset_ids = None
        result = self._uc_list(
            "data_assets",
            "/dataAssets",
            "data_asset",
            family="uc_data_assets",
            extra_params={"includeExtendedProperties": True},
        )
        self._uc_data_asset_ids = [obj.source_id for obj in result.objects]
        for obj in result.objects:
            source = obj.payload.get("source") or {}
            obj.source_type = source.get("assetType") or obj.payload.get("type")
            obj.qualified_name = source.get("fqn")
            if source.get("assetId"):
                result.relationships.append(
                    ExtractedRelationship(
                        ("data_asset", obj.source_id),
                        "same_as",
                        ("asset", str(source["assetId"])),
                        to_experience=DATA_MAP,
                    )
                )
        return result

    def extract_data_asset_relationships(self) -> ExtractionResult:
        """Data Asset -> term / data product / CDE links (one call per asset and kind)."""

        entity = "data_asset_relationships"
        if not self.read_relationships:
            return ExtractionResult(
                entity,
                UNIFIED_CATALOG,
                SKIPPED,
                detail="Relationship reads are turned off.",
            )
        all_ids = self._uc_data_asset_ids
        dependency = self.statuses.get("data_assets")
        if all_ids is None or dependency not in (EXTRACTED, EXTRACTED_EMPTY, PARTIAL):
            # The asset list was not read in this inventory, so the relationships
            # are unknown: incomplete, never empty.
            return ExtractionResult(
                entity,
                UNIFIED_CATALOG,
                DENIED if dependency == DENIED else EXTRACTION_FAILED,
                error_class="DEPENDENCY",
                detail="Not read because the data assets scope was "
                f"{dependency or 'not read'}.",
            )
        asset_ids = all_ids[: self.max_relationship_assets]
        capped = len(all_ids) > len(asset_ids)
        kinds = dict(DATA_ASSET_RELATIONSHIP_KINDS)
        jobs = [(asset_id, kind) for asset_id in asset_ids for kind in kinds]

        def read_one(job):
            asset_id, kind = job
            url = self._uc(f"/dataAssets/{asset_id}/relationships")
            payload = self.client.get(
                url,
                family="uc_list",
                params={"api-version": UNIFIED_API_VERSION, "entityType": kind},
            )
            items = collection_of(payload, "value", "relationships", bare_list_ok=True)
            rest = []
            if isinstance(payload, dict) and payload.get("nextLink"):
                rest = paginate_next_link(
                    self.client, payload["nextLink"], "uc_list", origin=url
                ).items
            return items + rest

        result = ExtractionResult(entity, UNIFIED_CATALOG, EXTRACTED, pages=len(jobs))
        failures: List[Exception] = []
        refused: Dict[str, int] = {}
        missing = 0
        read = 0
        for (asset_id, kind), ok, value in parallel_map(
            read_one, jobs, self.read_workers
        ):
            read += 1
            if read % 50 == 0 or read == len(jobs):
                self._report(
                    "Reading data asset relationships", read, len(jobs), "reads"
                )
            if not ok:
                if isinstance(value, ApiError) and value.status == 404:
                    # Gone since the list was read, or not found: unverified, never
                    # "no relationships" (it is read again by the next inventory).
                    missing += 1
                    continue
                # A 400 (for example an entity type the service does not accept) is a
                # failed read, never "no relationships"; a refused kind is named.
                if isinstance(value, (ApiError, ContractError)):
                    failures.append(value)
                    if getattr(value, "status", None) == 400 and "InvalidEntity" in str(
                        getattr(value, "detail", "")
                    ):
                        refused[kind] = refused.get(kind, 0) + 1
                    continue
                raise value
            for related in value:
                related_id = related.get("entityId") or related.get("id")
                if related_id:
                    result.relationships.append(
                        ExtractedRelationship(
                            ("data_asset", asset_id),
                            "related_" + kinds[kind],
                            (kinds[kind], str(related_id)),
                            properties={
                                "relationship_type": related.get("relationshipType")
                                or kind
                            },
                        )
                    )
        problems = []
        if dependency == PARTIAL:
            problems.append("the data assets scope itself was only partly read")
        if capped:
            problems.append(
                f"relationships read for the first {len(asset_ids)} of "
                f"{len(all_ids)} data assets"
            )
        if missing:
            problems.append(
                f"{missing} relationship read(s) found no data asset (unverified; read "
                "again by the next inventory)"
            )
        if failures:
            problems.append(
                f"{len(failures)} of {len(jobs)} relationship read(s) failed"
                + (
                    " (the service refused the relationship kind "
                    + ", ".join(sorted(refused))
                    + ")"
                    if refused
                    else ""
                )
            )
            result.error_class = getattr(failures[0], "error_class", "CONTRACT")
            if all(getattr(f, "status", None) in (401, 403) for f in failures) and not (
                result.relationships
            ):
                result.status = DENIED
                result.detail = "; ".join(problems)
                return result
        if problems:
            result.status = PARTIAL
        else:
            result.status = EXTRACTED if result.relationships else EXTRACTED_EMPTY
        result.detail = "; ".join(problems) or None
        return result

    def extract_policies(self) -> ExtractionResult:
        """Governance policies (read to preserve them; never translated)."""

        page = paginate_values_skip_token(
            self.client, self._uc("/policies"), UNIFIED_API_VERSION
        )
        items, problems = validated_items(page.items, ("id",), "policy")
        result = ExtractionResult(
            "policies", UNIFIED_CATALOG, EXTRACTED, pages=page.pages
        )
        for item in items:
            result.objects.append(
                ExtractedObject("policy", str(item["id"]), item.get("name"), item)
            )
        result.status = _status_for(items, problems, page)
        result.detail = "; ".join(problems) or None
        return result

    def not_extracted(self) -> List[ExtractionResult]:
        """Known features with an extraction limitation (AC-05.2)."""

        return [
            ExtractionResult(entity, experience, NOT_EXTRACTED, detail=detail)
            for entity, (experience, detail) in NOT_EXTRACTED_FEATURES.items()
        ]


def relationship_key(ref: Tuple[str, str], experience: str) -> str:
    return object_key(experience, ref[0], ref[1])
