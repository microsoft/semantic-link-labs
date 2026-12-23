"""Scope by curation (FR-89).

An asset that nobody owns, curates or uses is recommended for deferral, so effort goes
to curated work first. Six signals are checked on the asset, its Unified Catalog twin
and its columns: a description, an owner, a label (a sensitivity label or a Purview
label), a glossary term, a classification, and a usage signal. The usage signal is
membership of a data product: the inventory does not read lineage or query activity, so
those are not signals here, and the card says so.

All six must be absent. A signal that could not be verified (its scope was not read
completely) is not absent, and the asset is not recommended (AC-89.2). Nothing is
deferred without the person's decision (AC-89.3).
"""

from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple

SIGNALS: Tuple[Tuple[str, str], ...] = (
    ("desc", "Description"),
    ("owner", "Owner"),
    ("label", "Label"),
    ("term", "Glossary term"),
    ("cls", "Classification"),
    ("usage", "Usage (part of a data product)"),
)
SIGNAL_TEXT = {
    "desc": "no description",
    "owner": "no owner or expert",
    "label": "no sensitivity label or Purview label",
    "term": "no glossary term",
    "cls": "no classification",
    "usage": "not part of any data product",
}
# Curation codes of the curation index that count as each signal.
_CODES = {
    "desc": ("desc",),
    "owner": ("owner",),
    "label": ("label", "tag"),
    "term": ("term", "cde"),
    "cls": ("cls",),
    "usage": ("product",),
}
# Scopes whose incomplete read leaves a signal of Unified Catalog assets unverified.
_SCOPES = {
    "data_asset_relationships": ("term", "usage"),
    "data_assets": ("term", "usage"),
    "data_products": ("usage",),
}
_COMPLETE = ("extracted", "extracted_empty")
# The work a curation Defer covers: what lands data in Fabric.
LANDING_KINDS = ("create_shortcut", "create_mirror")
REASON = (
    "Uncurated: no description, owner, label, glossary term, classification or data "
    "product (recommended by scope by curation)."
)


def unverified_signals(extractions: Iterable[Dict[str, Any]]) -> Set[str]:
    """The signals that cannot be verified for Unified Catalog assets, because a scope
    they come from was not read completely."""

    status = {e.get("entity"): e.get("status") for e in extractions}
    found: Set[str] = set()
    for scope, signals in _SCOPES.items():
        if scope in status and status[scope] not in _COMPLETE:
            found.update(signals)
    return found


def asset_signals(
    index: Any, key: str, unverified: Set[str]
) -> Dict[str, Optional[bool]]:
    """``{signal: True (present) | False (absent) | None (cannot be verified)}``."""

    curation = index.curation(key)
    in_catalog = key.startswith("unified_catalog:") or bool(index.twins.get(key))
    result: Dict[str, Optional[bool]] = {}
    for signal, codes in _CODES.items():
        if any(curation.get(code) for code in codes):
            result[signal] = True
        elif in_catalog and signal in unverified:
            result[signal] = None
        else:
            result[signal] = False
    return result


def classify(
    rows: List[Dict[str, Any]],
    index: Any,
    unverified: Set[str],
    sources: Optional[Callable[[Dict[str, Any]], Iterable[str]]] = None,
) -> Dict[str, List[Dict[str, Any]]]:
    """Landing operations by verdict: ``uncurated`` (every source lacks all six),
    ``unverified`` (none present, at least one unverifiable), ``curated``."""

    verdicts: Dict[str, List[Dict[str, Any]]] = {
        "uncurated": [],
        "unverified": [],
        "curated": [],
    }
    memo: Dict[str, Dict[str, Optional[bool]]] = {}
    for row in rows:
        if row.get("kind") not in LANDING_KINDS:
            continue
        if row.get("outcome") == "applied" or row.get("status") in ("noop", "done"):
            continue
        found = sources(row) if sources is not None else row.get("source_keys")
        keys = [k for k in found or [] if k in index.by_key]
        if not keys:
            continue
        values = []
        for key in keys:
            if key not in memo:
                memo[key] = asset_signals(index, key, unverified)
            values.extend(memo[key].values())
        if any(v is True for v in values):
            verdicts["curated"].append(row)
        elif any(v is None for v in values):
            verdicts["unverified"].append(row)
        else:
            verdicts["uncurated"].append(row)
    return verdicts


def is_curation_deferral(row: Dict[str, Any]) -> bool:
    """Whether the operation's review status is a deferral recorded by this rule."""

    review = row.get("review") or {}
    return review.get("status") == "deferred" and str(
        review.get("reason") or ""
    ).startswith("Uncurated:")
