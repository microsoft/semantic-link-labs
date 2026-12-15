"""Domain settings recommendations (FR-88).

For each Fabric domain the plan creates or reuses, three settings are recommended as
decisions: its administrators and its certifiers (from the Purview domain's owners and
stewards, preferring existing Entra groups ``gov-<domain>-admins``, ``-certifiers`` and
``-stewards``), and its default sensitivity label (the label most of the domain's
labelled assets carry).

Nothing is granted from Purview owners or stewards on its own: each setting is a
planned operation that is needs-decision until a person approves the exact principals
or label it names, and it runs only after approval (AC-88.3, AC-88.4). The tool creates
no group or identity. Certifiers have no Fabric API, so an approved certifier setting
is guided work for the Fabric admin portal. The default label depends on a preview
API; when it cannot be read, only that setting is unavailable (AC-88.2).
"""

import re
from collections import Counter
from typing import Any, Dict, List, Optional, Tuple

from sempy_labs.migration._purview_to_fabric._contract import principal_name
from sempy_labs.migration._purview_to_fabric._planning import (
    BLOCKED,
    DEFERRED,
    DONE,
    EXCLUDED,
    GUIDED,
    NEEDS_DECISION,
    PHASE_DEFINITIONS,
    READY,
    _block,
    _op,
)

ROLE_KINDS = ("assign_domain_role", "set_domain_certifiers", "set_domain_default_label")
_OWNER_ROLES = ("owner", "owners", "domain owner")
_STEWARD_ROLES = ("steward", "stewards", "expert", "experts", "data steward")
GRANT = "grant:"
DEFER = "defer"
LABEL_EFFECT = (
    "Fabric applies a domain's default sensitivity label to new items created in its "
    "workspaces that have no label; existing items keep their labels, and a higher "
    "priority or manually applied label is never replaced (AC-25.5)."
)


def group_slug(name: str) -> str:
    """``Sales Ops`` -> ``sales-ops``: the domain part of ``gov-<domain>-admins``."""

    return re.sub(r"[^a-z0-9]+", "-", str(name or "").casefold()).strip("-") or "domain"


def group_names(name: str) -> Dict[str, str]:
    slug = group_slug(name)
    return {role: f"gov-{slug}-{role}" for role in ("admins", "certifiers", "stewards")}


def _people(payload: Dict[str, Any], roles: Tuple[str, ...]) -> List[Dict[str, Any]]:
    contacts = payload.get("contacts") or {}
    found = []
    if isinstance(contacts, dict):
        for role, entries in contacts.items():
            if str(role).casefold() not in roles:
                continue
            for entry in entries or []:
                if isinstance(entry, dict) and entry.get("id"):
                    found.append(
                        {
                            "id": str(entry["id"]),
                            "type": "User",
                            "name": entry.get("description")
                            or entry.get("info")
                            or entry.get("name")
                            or str(entry["id"]),
                        }
                    )
    unique = {p["id"]: p for p in found}
    return [unique[k] for k in sorted(unique)]


def _value(principals: List[Dict[str, Any]]) -> str:
    return GRANT + ",".join(sorted(p["id"] for p in principals))


def _who(principals: List[Dict[str, Any]]) -> str:
    names = []
    for p in principals[:4]:
        name = principal_name(p)
        # "Unnamed user …1a2b" already says what it is.
        names.append(
            name
            if name.startswith("Unnamed ")
            else f"{name} ({'group' if p['type'] == 'Group' else 'person'})"
        )
    more = len(principals) - len(names)
    return ", ".join(names) + (f" and {more} more" if more > 0 else "")


def entra_names(planner: Any, ids: List[str]) -> Dict[str, Dict[str, Any]]:
    """Entra names of ``ids`` for display (``{id casefolded: {"name"...} or
    {"problem"}}``), read in one batch and kept on the planner."""

    cache = planner.__dict__.setdefault("_entra_names", {})
    todo = [
        str(i) for i in dict.fromkeys(ids or []) if i and str(i).casefold() not in cache
    ]
    if todo:
        try:
            found = planner.fabric.resolve_directory_names(todo) or {}
        except Exception:
            found = {}
        lowered = {str(k).casefold(): v for k, v in found.items()}
        for i in todo:
            cache[i.casefold()] = lowered.get(i.casefold()) or {
                "problem": "Microsoft Graph did not name it"
            }
    return {str(i).casefold(): cache[str(i).casefold()] for i in ids or [] if i}


def shown_principals(
    planner: Any,
    principals: List[Dict[str, Any]],
    known: Optional[Dict[str, str]] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, str]]:
    """Display copies of ``principals`` named from Entra (what an operation records,
    and its answer and approval are bound to, is unchanged), and why each one still
    shown as "Unnamed" has no name."""

    names = entra_names(planner, [str(p["id"]) for p in principals])
    shown, unnamed = [], {}
    for p in principals:
        entry = names.get(str(p["id"]).casefold()) or {}
        name = str(entry.get("name") or principal_name(p, known))
        shown.append(dict(p, name=name))
        if name.startswith("Unnamed "):
            unnamed[p["id"]] = str(
                entry.get("problem") or "Microsoft Graph did not name it"
            )
    return shown, unnamed


def recommend_principals(
    role: str,
    payload: Dict[str, Any],
    groups: Optional[Dict[str, Dict[str, Any]]],
    names: Dict[str, str],
) -> Optional[Dict[str, Any]]:
    """``{"principals", "confidence", "reason"}`` for ``admins`` or ``certifiers``, or
    None when Purview names nobody and no group exists."""

    preferred = ("admins",) if role == "admins" else ("certifiers", "stewards")
    for key in preferred:
        group = (groups or {}).get(names[key].casefold())
        if group:
            return {
                "principals": [
                    {"id": group["id"], "type": "Group", "name": group["name"]}
                ],
                "confidence": "high",
                "reason": f"An Entra group named '{group['name']}' exists.",
            }
    owners = _people(payload, _OWNER_ROLES)
    stewards = _people(payload, _STEWARD_ROLES)
    people = owners if role == "admins" else (stewards or owners)
    if not people:
        return None
    source = "owners" if role == "admins" or not stewards else "stewards and experts"
    lookup = (
        "Entra groups could not be listed"
        if groups is None
        else f"no group named '{names[preferred[0]]}' exists"
    )
    return {
        "principals": people,
        "confidence": "medium" if role == "admins" or stewards else "low",
        "reason": f"The Purview domain's {source} ({lookup}; a group such as "
        f"'{names[preferred[0]]}' is preferred, and this tool creates none).",
    }


def _domain_target(domain_op: Dict[str, Any]) -> Any:
    dest = domain_op.get("destination") or {}
    return dest.get("domain_id") or {"op": domain_op["op_id"]}


class DomainSettingsPlanner:
    """Plans the settings of every domain the plan creates or reuses."""

    def __init__(self, planner: Any):
        self.p = planner

    def build(self, domain_ops: Dict[str, Dict[str, Any]]) -> None:
        by_id = {
            o["source_id"]: o
            for o in self.p.objects
            if o["object_type"] == "governance_domain"
        }
        labels_by_domain = self._domain_labels()
        # Every owner and steward named in one Microsoft Graph batch (display only).
        entra_names(
            self.p,
            [
                p["id"]
                for source_id in domain_ops
                for p in _people(
                    (by_id.get(source_id) or {}).get("payload") or {},
                    _OWNER_ROLES + _STEWARD_ROLES,
                )
            ],
        )
        for source_id, domain_op in sorted(domain_ops.items()):
            if domain_op["kind"] not in ("create_domain", "reuse_domain") or domain_op[
                "status"
            ] in (DEFERRED, EXCLUDED):
                continue
            obj = by_id.get(source_id)
            if obj is None:
                continue
            payload = obj.get("payload") or {}
            name = (domain_op.get("destination") or {}).get("name") or obj.get("name")
            names = group_names(name)
            groups = self._groups(list(names.values()))
            for role in ("admins", "certifiers"):
                rec = recommend_principals(role, payload, groups, names)
                if rec is not None:
                    self._plan_role(domain_op, obj, name, role, rec)
                else:
                    self._plan_unrecommended(domain_op, obj, name, role, groups, names)
            self._plan_label(domain_op, obj, name, labels_by_domain.get(source_id))

    # -- reads --------------------------------------------------------------------------
    def _groups(self, names: List[str]) -> Optional[Dict[str, Dict[str, Any]]]:
        def read():
            try:
                found = self.p.fabric.find_groups(names)
            except NotImplementedError:
                return None
            if found is None:
                return None
            grouped = {}
            for group in found:
                grouped.setdefault(str(group["name"]).casefold(), {})[
                    group["id"]
                ] = group
            # Display names are not unique in Entra. Never select one of several
            # same-named groups arbitrarily for an access recommendation.
            return {
                name: next(iter(groups.values()))
                for name, groups in grouped.items()
                if len(groups) == 1
            }

        groups, error = self.p._read("groups|" + "|".join(sorted(names)), read)
        return None if error is not None else groups

    def _domain_labels(self) -> Dict[str, Counter]:
        """``{governance domain id: Counter(label id)}`` over the domain's assets (the
        assets of its data products)."""

        product_domain: Dict[str, List[str]] = {}
        for rel in self.p.relationships:
            if rel["relation"] == "in_domain" and ":data_product:" in rel["from_key"]:
                product_domain.setdefault(rel["from_key"], []).append(
                    rel["to_key"].rsplit(":", 1)[-1]
                )
        asset_domains: Dict[str, set] = {}
        for rel in self.p.relationships:
            if rel["relation"] == "related_data_product":
                for domain in product_domain.get(rel["to_key"], []):
                    asset_domains.setdefault(rel["from_key"], set()).add(domain)
        result: Dict[str, Counter] = {}
        by_key = {o["object_key"]: o for o in self.p.objects}
        twins: Dict[str, List[str]] = {}
        for rel in self.p.relationships:
            if rel["relation"] == "same_as":
                twins.setdefault(rel["from_key"], []).append(rel["to_key"])
        for key, domains in asset_domains.items():
            label = None
            for k in [key] + twins.get(key, []):
                label = label or _label_of(by_key.get(k) or {})
            for domain in domains:
                counter = result.setdefault(domain, Counter())
                counter[label or ""] += 1
        return result

    # -- roles --------------------------------------------------------------------------
    def _plan_role(self, domain_op, obj, name, role, rec) -> None:
        certifiers = role == "certifiers"
        op_id = f"domain_{role}|{obj['object_key']}"
        value = _value(rec["principals"])
        op = _op(
            op_id,
            "set_domain_certifiers" if certifiers else "assign_domain_role",
            PHASE_DEFINITIONS,
            f"{'Certifiers' if certifiers else 'Administrators'} of domain '{name}'",
            source_keys=[obj["object_key"]],
            source_hashes=[obj["payload_hash"]],
            source_label=obj.get("name"),
            destination={
                "domain": _domain_target(domain_op),
                "role": "Certifiers" if certifiers else "Admins",
                "principals": [
                    {"id": p["id"], "type": p["type"]} for p in rec["principals"]
                ],
            },
            destination_label=name,
            after={"principals": rec["principals"]},
            requires=(
                "Fabric administrator or domain administrator (in the Fabric portal)"
                if certifiers
                else "Fabric administrator"
            ),
            depends_on=[domain_op["op_id"]],
        )
        op["recommendation"] = {
            "value": value,
            "label": f"Grant to {_who(rec['principals'])}",
            "confidence": rec["confidence"],
            "reason": rec["reason"],
        }
        op["choices"] = [
            {"value": value, "label": f"Grant to {_who(rec['principals'])}"},
            {"value": DEFER, "label": "Grant nothing now"},
        ]
        op["choice_aspect"] = "grant"
        shown, unnamed = shown_principals(self.p, rec["principals"])
        op["principal_labels"] = {p["id"]: p["name"] for p in shown}
        if unnamed:
            op["principal_problems"] = unnamed
        op["recommendation"]["label"] = f"Grant to {_who(shown)}"
        op["choices"][0]["label"] = f"Grant to {_who(shown)}"
        choice = self.p.decisions.get(op_id, "grant")
        op["choice"] = choice
        op["warnings"].append(
            "No role is granted from Purview owners or stewards on their own: only "
            "the person's approval of exactly these principals grants it."
        )
        self.p._apply_edits(op)
        self.p.ops.append(op)
        applied = self.p._applied_after(op_id)
        if applied is not None and applied == op["after"]:
            op["status"] = DONE
            return
        if choice == DEFER:
            _block(op, DEFERRED, "Deferred by decision: nothing is granted.")
        elif choice != value:
            _block(
                op,
                NEEDS_DECISION,
                (
                    "The recommended principals changed since they were approved; "
                    "approve them again or grant nothing."
                    if choice
                    else f"Approve the recommended {'certifiers' if certifiers else 'administrators'} "
                    "or grant nothing."
                ),
            )
        elif certifiers:
            op["status"] = GUIDED
            op["note"] = (
                f"Fabric has no API for domain certifiers: in the Fabric admin portal, "
                f"open Domains > '{name}' > Domain settings > Certification and add "
                f"{_who(shown)}."
            )

    def _plan_unrecommended(self, domain_op, obj, name, role, groups, names) -> None:
        """Nothing to recommend: the setting is kept, with why, so it is never silently
        missing (AC-88.2). Nothing is granted."""

        certifiers = role == "certifiers"
        wanted = names["admins" if role == "admins" else "certifiers"]
        if groups is None:
            problem = getattr(self.p.fabric, "groups_problem", None) or (
                "Entra groups cannot be listed with this identity"
            )
            why = f"Entra groups could not be looked up ({problem})"
        else:
            why = f"no Entra group named '{wanted}' exists"
        reason = (
            f"Domain settings: nothing to recommend for the "
            f"{'certifiers' if certifiers else 'administrators'} of '{name}': {why}, "
            "and the Purview domain names no "
            + ("stewards, experts or owners" if certifiers else "owners")
            + f". Create the group '{wanted}' (this tool creates none) and refresh "
            "the plan."
        )
        op = _op(
            f"domain_{role}|{obj['object_key']}",
            "set_domain_certifiers" if certifiers else "assign_domain_role",
            PHASE_DEFINITIONS,
            f"{'Certifiers' if certifiers else 'Administrators'} of domain '{name}'",
            source_keys=[obj["object_key"]],
            source_hashes=[obj["payload_hash"]],
            source_label=obj.get("name"),
            destination={
                "domain": _domain_target(domain_op),
                "role": "Certifiers" if certifiers else "Admins",
                "principals": [],
            },
            destination_label=name,
            after={"principals": []},
            depends_on=[domain_op["op_id"]],
        )
        op["note"] = reason
        self.p._apply_edits(op)
        self.p.ops.append(op)
        _block(op, DEFERRED, reason)

    # -- default label -------------------------------------------------------------------
    def _plan_label_unrecommended(self, domain_op, obj, name, counter) -> None:
        """No label to recommend: the setting is kept, with why (AC-88.2)."""

        assets = sum((counter or Counter()).values())
        why = (
            f"none of the {assets:,} assets linked to this domain carries a "
            "sensitivity label in Purview"
            if assets
            else "no asset is linked to this domain in Purview (assets are linked to "
            "a governance domain through its data products)"
        )
        reason = (
            f"Domain settings: nothing to recommend for the default sensitivity label "
            f"of '{name}': {why}. Choose a label in the Fabric admin portal if one "
            "should apply to new items of this domain."
        )
        op = _op(
            f"domain_label|{obj['object_key']}",
            "set_domain_default_label",
            PHASE_DEFINITIONS,
            f"Default sensitivity label of domain '{name}'",
            source_keys=[obj["object_key"]],
            source_hashes=[obj["payload_hash"]],
            source_label=obj.get("name"),
            destination={"domain": _domain_target(domain_op)},
            destination_label=name,
            after={"label_id": None, "label_name": None},
            depends_on=[domain_op["op_id"]],
        )
        op["note"] = reason
        op["disclosures"] = [LABEL_EFFECT]
        self.p._apply_edits(op)
        self.p.ops.append(op)
        _block(op, DEFERRED, reason)

    def _plan_label(self, domain_op, obj, name, counter: Optional[Counter]) -> None:
        labelled = Counter({k: v for k, v in (counter or Counter()).items() if k})
        if not labelled:
            self._plan_label_unrecommended(domain_op, obj, name, counter)
            return
        top, n = labelled.most_common(1)[0]
        total = sum(labelled.values())
        share = n / total
        confidence = (
            "high" if share >= 0.8 and n >= 3 else "medium" if share > 0.5 else "low"
        )
        labels, labels_error = self.p._read("labels", self.p.fabric.list_labels)
        fabric_label = next(
            (lab for lab in labels or [] if str(lab.get("id")).lower() == top.lower()),
            None,
        )
        label_name = (fabric_label or {}).get("name") or top
        op_id = f"domain_label|{obj['object_key']}"
        target = _domain_target(domain_op)
        op = _op(
            op_id,
            "set_domain_default_label",
            PHASE_DEFINITIONS,
            f"Default sensitivity label of domain '{name}'",
            source_keys=[obj["object_key"]],
            source_hashes=[obj["payload_hash"]],
            source_label=obj.get("name"),
            destination={"domain": target},
            destination_label=name,
            after={"label_id": top, "label_name": label_name},
            requires="Fabric administrator (preview API)",
            depends_on=[domain_op["op_id"]],
        )
        op["recommendation"] = {
            "value": top,
            "label": f"Default label: {label_name}",
            "confidence": confidence,
            "reason": f"{n:,} of {total:,} labelled assets in this domain carry "
            f"'{label_name}'.",
        }
        op["choices"] = [
            {"value": top, "label": f"Set the default label to {label_name}"},
            {"value": DEFER, "label": "No default label now"},
        ]
        op["choice_aspect"] = "default_label"
        choice = self.p.decisions.get(op_id, "default_label")
        op["choice"] = choice
        op["disclosures"] = [LABEL_EFFECT]
        self.p._apply_edits(op)
        self.p.ops.append(op)
        if self.p._applied_after(op_id) == op["after"]:
            op["status"] = DONE
            return
        if isinstance(target, str):
            current, error = self.p._read(
                f"domain_label|{target}",
                lambda: self.p.fabric.get_domain_default_label(target),
            )
            if error is not None:
                _block(
                    op,
                    BLOCKED,
                    "The domain default label API (preview) is unavailable "
                    f"({getattr(error, 'kind', 'unverifiable')}): this setting is not "
                    "available now, nothing else is blocked, and its effects are not "
                    "claimed safe.",
                )
                return
            op["before"] = {"label_id": current}
            if (current or "").lower() == top.lower():
                op["status"] = DONE
                op["note"] = "The domain already has this default label."
                return
            if current:
                op["warnings"].append(
                    "The domain already has another default label; approving this "
                    "replaces it."
                )
        if labels_error is not None:
            _block(
                op,
                BLOCKED,
                "Fabric's sensitivity labels cannot be read, so the label cannot be "
                "checked (FR-27).",
            )
        elif fabric_label is None:
            _block(
                op,
                BLOCKED,
                f"The label '{label_name}' is not published to Fabric for this "
                "identity (FR-28); choose no default label.",
            )
        if choice == DEFER:
            _block(op, DEFERRED, "Deferred by decision: no default label is set.")
        elif choice != top and op["status"] == READY:
            _block(
                op,
                NEEDS_DECISION,
                "Approve the recommended default label or set none.",
            )


def _label_of(obj: Dict[str, Any]) -> Optional[str]:
    payload = obj.get("payload") or {}
    for container in (payload, payload.get("attributes") or {}):
        for name in ("sensitivityLabel", "sensitivityLabelId", "labelId"):
            value = container.get(name)
            if isinstance(value, dict):
                value = value.get("id")
            if isinstance(value, str) and value.strip():
                return value.strip()
    return None
