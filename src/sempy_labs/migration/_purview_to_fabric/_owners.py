"""Names-only projection of Purview owners and experts; never a permission grant."""

import re
from itertools import product
from typing import Any, Dict, List, Tuple

from sempy_labs.migration._purview_to_fabric._fabric import DESCRIPTION_LIMIT

_ROLES = {"owner", "owners", "expert", "experts", "domain owner"}
_GUID = re.compile(r"[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}", re.I)


def contacts(objects: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Return unique contacts, retaining each identity's Owner and Expert roles."""

    found = {}
    for obj in objects:
        payload = obj.get("payload") or {}
        roles = list((payload.get("contacts") or {}).items())
        for role in ("owners", "experts"):
            if payload.get(role):
                roles.append((role, payload[role]))
        for role, people in roles:
            if str(role).casefold() not in _ROLES:
                continue
            for person in people if isinstance(people, list) else []:
                if isinstance(person, str):
                    person = {"id": person}
                if isinstance(person, dict):
                    key = person.get("id") or person.get("email") or person.get("mail")
                    if key:
                        contact = found.setdefault(str(key), dict(person, roles=[]))
                        normalized = (
                            "experts"
                            if str(role).casefold() in ("expert", "experts")
                            else "owners"
                        )
                        if normalized not in contact["roles"]:
                            contact["roles"].append(normalized)
                        for field, value in person.items():
                            if value and not contact.get(field):
                                contact[field] = value
    return [found[k] for k in sorted(found)]


def _name(person: Dict[str, Any], identity: str, fields: Tuple[str, ...]) -> str:
    for field in fields:
        value = " ".join(str(person.get(field) or "").split())
        if value and (value != identity or "@" in value) and not _GUID.search(value):
            return value
    return ""


def describe(
    planner: Any,
    objects: List[Dict[str, Any]],
    description: str,
    current: str = "",
    previous: Any = None,
) -> Tuple[str, Dict[str, Any]]:
    """Append safe names within Fabric's limit, or explain why owners stay Later.

    The source description is never shortened. A previously applied, identical
    projection is recognized during replanning, not appended a second time.
    """

    from sempy_labs.migration._purview_to_fabric._mappings import concept_target

    people = contacts(objects)
    if not people:
        return description, {}
    target = concept_target(planner.mappings, "owners").get("to")
    result = {
        "status": "kept",
        "source_keys": sorted(o["object_key"] for o in objects),
        "reason": "Policy Concepts > Owners and experts: Keep for later (Wait for Fabric).",
    }
    if target == "ignore":
        result.update(
            status="excluded", reason="Policy Concepts > Owners and experts: Skip."
        )
        return description, result
    if target != "description":
        return description, result
    rule = "Policy Concepts > Owners and experts: Add to the description."
    if current and current != previous:
        result["reason"] = (
            rule + " Existing Fabric description is kept; owners stay Later."
        )
        return description, result
    identities = [
        str(p.get("id") or p.get("email") or p.get("mail") or "") for p in people
    ]
    missing = sorted(set(identities))
    resolved = {}
    if missing:
        rows, _ = planner._read(
            "owner_names|" + "|".join(sorted(missing)),
            lambda: planner.fabric.resolve_people(missing),
        )
        resolved = {str(p.get("id")): p for p in rows or []}
    names = {"owners": [], "experts": []}
    for identity, person in zip(identities, people):
        graph = resolved.get(identity) or {}
        display = ("displayName", "name")
        address = ("userPrincipalName", "email", "mail")
        name = (
            _name(graph, identity, display)
            or _name(person, identity, display)
            or _name(graph, identity, address)
            or _name(person, identity, address)
            or _name({"email": identity}, identity, ("email",))
        )
        if not name:
            result["reason"] = (
                rule
                + " Names could not be resolved; owners stay Later (object IDs are never written)."
            )
            return description, result
        for role in person["roles"]:
            if name not in names[role]:
                names[role].append(name)
    options = []
    for role, role_names in names.items():
        if not role_names:
            continue
        prefixes = []
        for count in range(1, min(len(role_names), DESCRIPTION_LIMIT) + 1):
            section = role.title() + ": " + ", ".join(role_names[:count])
            if count < len(role_names):
                section += f" +{len(role_names) - count} more"
            if len(section) <= DESCRIPTION_LIMIT:
                prefixes.append((count, section))
        options.append(prefixes)
    best = None
    for sections in product(*options):
        line = " · ".join(section for _, section in sections)
        after = (
            description
            if description.endswith(line)
            else (description + "\n\n" if description else "") + line
        )
        if len(after) <= DESCRIPTION_LIMIT:
            counts = tuple(count for count, _ in sections)
            score = (sum(counts),) + counts
            if best is None or score > best[0]:
                best = (score, after, line)
    if best is not None:
        _, after, line = best
        if current and after != current:
            result["reason"] = (
                rule
                + " Existing Fabric description is kept; changed owners stay Later."
            )
            return description, result
        result.update(
            status="description",
            line=line,
            reason=rule + " Names become visible to anyone who can see the item.",
        )
        return after, result
    result["reason"] = (
        rule
        + f" Names do not fit Fabric's {DESCRIPTION_LIMIT}-character description limit; owners stay Later."
    )
    return description, result
