"""Asset matching (spec FR-07, FR-08).

A Purview asset is matched to a Fabric item only through a stable identity: a
Fabric or Power BI workspace and item ID found in its qualified name, or an
actor's recorded decision. Every match is re-verified against Fabric; a
destination that no longer exists becomes *unresolved* and is never silently
rematched by name (AC-07.3). Name lookups only ever produce candidates that
need an explicit choice (AC-08.1).
"""

import re
from typing import Any, Dict, List, Optional, Tuple

from sempy_labs.migration._purview_to_fabric._coverage import source_for_type
from sempy_labs.migration._purview_to_fabric._fabric import (
    FabricAdapter,
    FabricOperationError,
)

MATCHED = "matched"
CANDIDATE = "candidate"
AMBIGUOUS = "ambiguous"
UNRESOLVED = "unresolved"
UNVERIFIED = "unverified"
UNMATCHED = "unmatched"
NOT_MATCHED_BY_CHOICE = "no_match"
NOT_APPLICABLE = "not_applicable"
MATCH_STATUSES = (
    MATCHED,
    CANDIDATE,
    AMBIGUOUS,
    UNRESOLVED,
    UNVERIFIED,
    UNMATCHED,
    NOT_MATCHED_BY_CHOICE,
    NOT_APPLICABLE,
)

_GUID = r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
_PORTAL = re.compile(
    rf"/groups/(?P<ws>{_GUID})/(?P<kind>[A-Za-z]+)/(?P<item>{_GUID})(?P<rest>/[^?#]*)?"
)
_ONELAKE = re.compile(
    rf"(?:abfss://(?P<ws1>{_GUID})@onelake\.(?:dfs|blob)\.fabric\.microsoft\.com/(?P<item1>{_GUID})"
    rf"|https://onelake\.(?:dfs|blob)\.fabric\.microsoft\.com/(?P<ws2>{_GUID})/(?P<item2>{_GUID}))"
    r"(?P<rest>/[^?#]*)?",
    re.IGNORECASE,
)
# Sources whose assets are Fabric-tenant items that can be reused (spec source table).
MATCHABLE_SOURCES = ("Fabric", "Power BI")


def fabric_identity(qualified_name: Optional[str]) -> Optional[Dict[str, Any]]:
    """Workspace and item IDs embedded in a qualified name, or None.

    ``item_level`` is False when the name points inside the item (a table,
    file or folder): such an asset is not equivalent to the whole item.
    """

    text = str(qualified_name or "")
    match = _PORTAL.search(text)
    if match:
        rest = (match.group("rest") or "").strip("/")
        return {
            "workspace_id": match.group("ws").lower(),
            "item_id": match.group("item").lower(),
            "item_level": not re.search(
                r"(^|/)(tables|files)(/|$)", rest, re.IGNORECASE
            ),
            "path": rest or None,
        }
    match = _ONELAKE.search(text)
    if match:
        rest = (match.group("rest") or "").strip("/")
        return {
            "workspace_id": (match.group("ws1") or match.group("ws2")).lower(),
            "item_id": (match.group("item1") or match.group("item2")).lower(),
            "item_level": rest == "",
            "path": rest or None,
        }
    return None


def _verify(fabric: FabricAdapter, workspace_id: str, item_id: str):
    try:
        return fabric.get_item(workspace_id, item_id), None
    except FabricOperationError as exc:
        return None, exc


def match_assets(
    assets: List[Dict[str, Any]],
    fabric: FabricAdapter,
    decisions: Dict[str, Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Match canonical assets to Fabric items.

    Parameters
    ----------
    assets : list
        Canonical asset records (one per physical asset).
    fabric : FabricAdapter
        Read access to Fabric.
    decisions : dict
        Latest ``match`` decision per asset key: ``{"value": {"workspace_id",
        "item_id"}}`` or ``{"value": None}`` for an explicit "no match".
    """

    def identity_of(asset):
        identity = fabric_identity(asset.get("qualified_name"))
        if identity is None:
            for twin in asset.get("_twins", []):
                identity = identity or fabric_identity(twin.get("qualified_name"))
        return identity

    # Each item is verified with one read; the reads are independent, so a few run at
    # once (one after another they were most of a plan's matching in Fabric).
    wanted = set()
    for asset in assets:
        chosen = (decisions.get(asset["object_key"]) or {}).get("value")
        identity = chosen if chosen else identity_of(asset)
        if identity:
            wanted.add((identity["workspace_id"], identity["item_id"]))
    verified: Dict[Tuple[str, str], Any] = {}
    if len(wanted) > 1:
        import concurrent.futures

        pairs = sorted(wanted)
        with concurrent.futures.ThreadPoolExecutor(4) as pool:
            found = list(pool.map(lambda w: _verify(fabric, w[0], w[1]), pairs))
        verified = dict(zip(pairs, found))

    def verify(workspace_id, item_id):
        found = verified.get((workspace_id, item_id))
        return found if found is not None else _verify(fabric, workspace_id, item_id)

    results = []
    for asset in assets:
        key = asset["object_key"]
        source = source_for_type(asset.get("source_type"), asset.get("qualified_name"))
        identity = identity_of(asset)
        result = {
            "source_key": key,
            "name": asset.get("name"),
            "qualified_name": asset.get("qualified_name"),
            "source": source,
            "status": UNMATCHED,
            "item": None,
            "item_level": False,
            "candidates": [],
            "basis": None,
            "detail": None,
        }
        decision = decisions.get(key)
        if decision is not None:
            chosen = decision.get("value")
            if not chosen:
                result.update(
                    status=NOT_MATCHED_BY_CHOICE,
                    basis="decision",
                    detail="An actor chose not to match this asset.",
                )
                results.append(result)
                continue
            identity = {
                "workspace_id": chosen["workspace_id"],
                "item_id": chosen["item_id"],
                "item_level": bool(chosen.get("item_level", True)),
                "path": None,
            }
            result["basis"] = "decision"
        elif identity is not None:
            result["basis"] = "stable identity"
        elif source not in MATCHABLE_SOURCES:
            result.update(
                status=NOT_APPLICABLE,
                detail="No stable Fabric identity; landing paths (mirrors, shortcuts) "
                "are planned in a later release.",
            )
            results.append(result)
            continue

        if identity is not None:
            item, error = verify(identity["workspace_id"], identity["item_id"])
            if error is not None:
                result.update(
                    status=UNVERIFIED,
                    detail=f"The destination could not be verified ({error.kind})"
                    + (
                        f": {error.detail}"
                        if error.kind in ("denied", "unsupported") and error.detail
                        else "."
                    ),
                )
            elif item is None:
                result.update(
                    status=UNRESOLVED,
                    detail="The recorded destination no longer exists (deleted or moved); "
                    "it is not rematched by name.",
                )
            else:
                item = dict(item)
                item.setdefault("workspaceId", identity["workspace_id"])
                result.update(
                    status=MATCHED, item=item, item_level=identity["item_level"]
                )
            results.append(result)
            continue

        try:
            candidates = fabric.find_items_by_name(asset.get("name"))
        except FabricOperationError as exc:
            result.update(
                status=UNVERIFIED,
                detail=f"Fabric items could not be listed ({exc.kind}).",
            )
            results.append(result)
            continue
        result["candidates"] = [
            {
                "workspace_id": c.get("workspaceId"),
                "item_id": c.get("id"),
                "name": c.get("displayName"),
                "type": c.get("type"),
            }
            for c in candidates
        ]
        if len(candidates) == 1:
            result.update(
                status=CANDIDATE, detail="Same name only; confirm the match explicitly."
            )
        elif candidates:
            result.update(
                status=AMBIGUOUS,
                detail=f"{len(candidates)} items share this name; choose one explicitly.",
            )
        else:
            result["detail"] = "No Fabric item with a stable identity or the same name."
        results.append(result)
    return results
