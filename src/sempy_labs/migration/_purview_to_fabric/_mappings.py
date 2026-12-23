"""Mappings: how Purview concepts and sources become Fabric representations.

The planner's projections are read from this table. The defaults equal what the tool
did before policies existed, so an empty mapping changes nothing:

* ``concepts``: glossary terms, critical data elements (CDEs), classifications and data
  products are *deferred* (kept in the migration record, AC-84.6); native Data Map tags
  become Fabric tags (FR-49/50); global sensitivity labels stay labels; descriptions are
  applied only where the Fabric item has none.
* ``tag_names``: the tag name a concept mapped *to tag* gets (``{term}``,
  ``CDE: {term}``, ``{classification}``, or per classification prefix).
* ``landing``: per source family, ``default`` (the coverage contract), ``defer`` or
  ``guided``. A mapping can only narrow what the engine supports: it never makes a
  family mirror or shortcut that the coverage contract does not support.

Mapping a concept to tag creates ordinary tag operations, so every tag invariant applies
(name rules, 40 characters, 10 per item, the tenant limit, domain scope); when more than
10 tags would apply to one item they are ranked (classification, then CDE, then data
product, then terms by usage) and the rest are deferred (R68, R69).
"""

import html
import re
from typing import Any, Dict, Optional

CONCEPT_TARGETS = {
    "glossary_term": ("defer", "tag", "ignore"),
    "cde": ("defer", "tag", "ignore"),
    "classification": ("defer", "tag", "ignore"),
    "data_product": ("defer", "tag", "ignore"),
    "owners": ("defer", "description", "ignore"),
    "native_tag": ("tag", "ignore"),
    "global_label": ("label", "ignore"),
    "description": ("description", "ignore"),
}
ACCESS_ROLES = {
    "collection_admin": "Data Map · Collection admin",
    "data_source_admin": "Data Map · Data source admin",
    "data_curator": "Data Map · Data curator",
    "data_reader": "Data Map · Data reader",
    "governance_domain_owner": "Unified Catalog · Governance domain owner",
    "data_steward": "Unified Catalog · Data steward",
    "data_product_owner": "Unified Catalog · Data product owner",
    "governance_domain_reader": "Unified Catalog · Governance domain reader",
    "catalog_reader": "Unified Catalog · Catalog reader",
}
DOMAIN_ACCESS_ROLES = ("skip", "Admins", "Contributors")
WORKSPACE_ACCESS_ROLES = ("skip", "Admin", "Member", "Contributor", "Viewer")
ACCESS_MODES = ("suggest", "ask", "skip")
ACCESS_DEFAULTS = {
    role: {
        "domain": (
            "Admins"
            if role == "governance_domain_owner"
            else "Contributors" if role == "data_steward" else "skip"
        ),
        "workspace": "skip",
        "mode": (
            "suggest" if role in ("governance_domain_owner", "data_steward") else "skip"
        ),
    }
    for role in ACCESS_ROLES
}
DEFAULTS: Dict[str, Any] = {
    "access_roles": ACCESS_DEFAULTS,
    "concepts": {
        "glossary_term": {"to": "defer", "until": "capability:fabric_glossary"},
        "cde": {"to": "defer", "until": "capability:fabric_cde"},
        "classification": {"to": "defer", "until": "capability:fabric_classifications"},
        "data_product": {"to": "defer", "until": "capability:fabric_data_products"},
        "owners": {"to": "defer", "until": "capability:fabric_owners"},
        "native_tag": {"to": "tag"},
        "global_label": {"to": "label"},
        "description": {"to": "description", "overwrite": "when_empty"},
    },
    "tag_names": {
        "glossary_term": "{term}",
        "cde": "CDE: {term}",
        "classification": "{classification}",
        "data_product": "DP: {term}",
    },
    "landing": {"*": "default"},
}
LANDING_TARGETS = ("default", "defer", "guided")
# R69: when more than 10 tags apply to one item, these come first.
TAG_RANK = ("classification", "cde", "data_product", "glossary_term", "native_tag")
TAG_PLACEHOLDERS = ("term", "classification", "classification_short", "glossary")


def _err(reasons):
    from sempy_labs.migration._purview_to_fabric._policy import PolicyError

    return PolicyError(reasons)


def merge(base: Dict[str, Any], override: Any) -> Dict[str, Any]:
    """``override`` on top of ``base`` (each on top of the defaults), validated."""

    if not isinstance(override, dict):
        raise _err(["'mappings' is a mapping (concepts, tag_names, landing)."])
    reasons = []
    unknown = set(override) - set(DEFAULTS)
    if unknown:
        reasons.append(f"Unknown mapping sections: {', '.join(sorted(unknown))}.")
    result = {
        "access_roles": {
            k: dict(v)
            for k, v in dict(
                ACCESS_DEFAULTS, **(base.get("access_roles") or {})
            ).items()
        },
        "concepts": dict(DEFAULTS["concepts"], **(base.get("concepts") or {})),
        "tag_names": dict(DEFAULTS["tag_names"], **(base.get("tag_names") or {})),
        "landing": dict(DEFAULTS["landing"], **(base.get("landing") or {})),
    }
    access = override.get("access_roles") or {}
    if not isinstance(access, dict):
        raise _err(["access_roles must map readable governance roles to access rules."])
    for role, spec in access.items():
        if role not in ACCESS_ROLES or not isinstance(spec, dict):
            reasons.append(f"Unknown or invalid governance access role '{role}'.")
            continue
        merged = dict(result["access_roles"][role], **spec)
        if (
            set(spec) - {"domain", "workspace", "mode"}
            or merged.get("domain") not in DOMAIN_ACCESS_ROLES
            or merged.get("workspace") not in WORKSPACE_ACCESS_ROLES
            or merged.get("mode") not in ACCESS_MODES
        ):
            reasons.append(
                f"Invalid access mapping for '{role}': choose domain/workspace roles "
                "and Suggest, Ask me or Skip. Access is never Automatic."
            )
            continue
        result["access_roles"][role] = merged
    for concept, target in (override.get("concepts") or {}).items():
        if concept not in CONCEPT_TARGETS:
            reasons.append(f"Unknown concept '{concept}' in mappings.")
            continue
        if isinstance(target, str):
            target = {"to": target}
        if (
            not isinstance(target, dict)
            or target.get("to") not in CONCEPT_TARGETS[concept]
        ):
            reasons.append(
                f"'{concept}' maps to one of {', '.join(CONCEPT_TARGETS[concept])}."
            )
            continue
        result["concepts"][concept] = dict(target)
    for concept, pattern in (override.get("tag_names") or {}).items():
        if isinstance(pattern, dict):
            if not all(
                isinstance(k, str) and isinstance(v, str) for k, v in pattern.items()
            ):
                reasons.append(f"'tag_names.{concept}' maps prefixes to names.")
                continue
        elif not isinstance(pattern, str) or not pattern.strip():
            reasons.append(f"'tag_names.{concept}' is a name pattern.")
            continue
        for name in re.findall(r"\{([a-z_]+)\}", str(pattern)):
            if name not in TAG_PLACEHOLDERS:
                reasons.append(
                    f"Unknown placeholder {{{name}}} in tag_names.{concept}."
                )
        result["tag_names"][concept] = pattern
    for family, target in (override.get("landing") or {}).items():
        if target not in LANDING_TARGETS:
            reasons.append(f"landing.{family} is one of {', '.join(LANDING_TARGETS)}.")
            continue
        result["landing"][str(family)] = target
    if reasons:
        raise _err(reasons)
    return result


def concept_target(mappings: Optional[Dict[str, Any]], concept: str) -> Dict[str, Any]:
    found = ((mappings or {}).get("concepts") or {}).get(concept)
    return dict(found or DEFAULTS["concepts"].get(concept) or {"to": "defer"})


def landing_target(mappings: Optional[Dict[str, Any]], family: str) -> str:
    landing = (mappings or {}).get("landing") or {}
    return landing.get(family) or landing.get("*") or "default"


def tag_name(
    mappings: Optional[Dict[str, Any]], concept: str, values: Dict[str, Any]
) -> Optional[str]:
    """The tag name of a concept mapped to tag, or None when the pattern has no value."""

    pattern = ((mappings or {}).get("tag_names") or {}).get(concept) or DEFAULTS[
        "tag_names"
    ].get(concept, "{term}")
    if isinstance(pattern, dict):
        source = str(values.get("classification") or values.get("term") or "")
        chosen = None
        for prefix, name in sorted(pattern.items(), key=lambda kv: -len(kv[0])):
            if prefix == "*" or source.upper().startswith(prefix.rstrip("*").upper()):
                chosen = name
                break
        if chosen is None:
            return None
        pattern = chosen
    missing = []

    def sub(match):
        value = values.get(match.group(1))
        if value in (None, ""):
            missing.append(match.group(1))
            return ""
        return str(value)

    text = re.sub(r"\{([a-z_]+)\}", sub, str(pattern)).strip()
    return None if missing or not text else text


# -- description cleaning (R29) ------------------------------------------------------------
_TAGS = re.compile(r"<[^>]+>")
_MD = re.compile(r"(\*\*|__|`|^#+\s*|^\s*[-*]\s+|\[([^\]]*)\]\([^)]*\))", re.M)


def clean_text(text: str) -> str:
    """Strip HTML and Markdown markup and collapse whitespace; nothing else changes."""

    value = html.unescape(_TAGS.sub(" ", str(text or "")))
    value = _MD.sub(lambda m: m.group(2) or "", value)
    return re.sub(r"\s+", " ", value).strip()


def transform_value(op: Dict[str, Any], spec: Dict[str, Any]) -> Optional[str]:
    """A cleaned description value for a description operation, or None when cleaning
    changes nothing. ``spec``: ``{"transform": "clean", "truncate": true}``."""

    if op.get("kind") not in ("set_item_description", "set_domain_description"):
        return None
    after = op.get("after")
    current = after.get("description") if isinstance(after, dict) else after
    if not isinstance(current, str) or not current.strip():
        return None
    owners = op.get("owners") or {}
    line = owners.get("line") if owners.get("status") == "description" else None
    base = (
        current[: -len(line)].rstrip() if line and current.endswith(line) else current
    )
    cleaned = clean_text(base) if spec.get("transform") == "clean" else base
    if spec.get("truncate") and not line:
        from sempy_labs.migration._purview_to_fabric._planning import (
            DESCRIPTION_LIMIT,
        )

        note = " \u2026 (see Purview)"
        if len(cleaned) > DESCRIPTION_LIMIT:
            cleaned = cleaned[: DESCRIPTION_LIMIT - len(note)].rstrip() + note
    if line:
        cleaned = (cleaned + "\n\n" if cleaned else "") + line
    return cleaned if cleaned != current else None
