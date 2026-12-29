"""Explicit Purview governance roles mapped to additive, approved Fabric grants.

Only direct, unconditional role membership from documented Purview policy reads
is used. Asset Owner/Expert contacts and inherited/conditional permissions are
never interpreted as authority to grant access.
"""

from typing import Any, Dict, List, Optional, Set, Tuple

from sempy_labs.migration._purview_to_fabric._contract import (
    payload_hash,
    principal_name,
)
from sempy_labs.migration._purview_to_fabric._domain_settings import (
    _OWNER_ROLES,
    _STEWARD_ROLES,
    DomainSettingsPlanner,
    _domain_target,
    _people,
    _who,
    entra_names,
    group_names,
)
from sempy_labs.migration._purview_to_fabric._mappings import ACCESS_ROLES
from sempy_labs.migration._purview_to_fabric._fabric import FabricAdapter
from sempy_labs.migration._purview_to_fabric._planning import (
    BLOCKED,
    DEFERRED,
    DONE,
    NEEDS_DECISION,
    PHASE_DEFINITIONS,
    Planner,
    _block,
    _op,
)

WORKSPACE_WARNING = "Workspace roles give access to the data, not just its metadata."
ROLE_IDS = {
    "purviewmetadatarole_builtin_collection-administrator": "collection_admin",
    "purviewmetadatarole_builtin_data-source-administrator": "data_source_admin",
    "purviewmetadatarole_builtin_data-curator": "data_curator",
    "purviewmetadatarole_builtin_purview-reader": "data_reader",
    "purviewdatagovernancerole_builtin_business-domain-owner": "governance_domain_owner",
    "purviewdatagovernancerole_builtin_business-domain-reader": "governance_domain_reader",
    "purviewdatagovernancerole_builtin_data-steward": "data_steward",
    "purviewdatagovernancerole_builtin_data-product-owner": "data_product_owner",
    "purviewdatagovernancerole_builtin_global-catalog-reader": "catalog_reader",
}


def memberships(payload: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Direct members of exact built-in roles in a documented policy payload.

    DNF clauses with extra conditions, inheritance references or exclusions are
    deliberately not widened to unconditional grants.
    """

    props = payload.get("properties") or {}
    if not isinstance(props, dict):
        return []
    entity = props.get("entity") or props.get("collection") or {}
    if not isinstance(entity, dict):
        return []
    scope = entity.get("referenceName")
    kind = str(entity.get("type") or "").casefold()
    scope_type = {
        "collectionreference": "collection",
        "businessdomainreference": "governance_domain",
        "dataproductreference": "data_product",
        "dgdataqualityscopereference": "governance_scope",
    }.get(kind)
    if not scope or scope_type is None:
        return []
    result = []
    for rule in props.get("attributeRules") or []:
        if not isinstance(rule, dict):
            continue
        role_id = str(rule.get("id") or "").split(":", 1)[0]
        role = ROLE_IDS.get(role_id)
        if not role:
            continue
        people: Dict[str, Dict[str, Any]] = {}
        for clause in rule.get("dnfCondition") or []:
            if (
                not isinstance(clause, list)
                or len(clause) != 2
                or not all(isinstance(c, dict) for c in clause)
            ):
                continue
            roles = [
                c
                for c in clause
                if c.get("attributeName") == "derived.purview.role"
                and c.get("attributeValueIncludes") == role_id
                and set(c) <= {"attributeName", "attributeValueIncludes", "fromRule"}
                and c.get("fromRule", role_id) == role_id
            ]
            members = [
                c
                for c in clause
                if c.get("attributeName")
                in ("principal.microsoft.id", "principal.microsoft.groups")
                and set(c) <= {"attributeName", "attributeValueIncludedIn"}
            ]
            if len(roles) != 1 or len(members) != 1:
                continue
            identities = members[0].get("attributeValueIncludedIn")
            if not isinstance(identities, list):
                continue
            for principal_id in identities:
                if isinstance(principal_id, str) and principal_id:
                    people[principal_id] = {
                        "id": principal_id,
                        "type": (
                            "Group"
                            if members[0]["attributeName"].endswith("groups")
                            else "User"
                        ),
                        "name": principal_id,
                    }
        if people:
            result.append(
                {
                    "role": role,
                    "scope": str(scope),
                    "scope_type": scope_type,
                    "principals": [people[k] for k in sorted(people)],
                }
            )
    return result


def role_keys(values: List[str]) -> Set[str]:
    return {
        f"{str(v).split('|', 1)[0].casefold().rstrip('s')}|"
        f"{str(v).split('|', 1)[1].casefold()}"
        for v in values
        if "|" in str(v)
    }


def workspace_grant_permission(fabric: FabricAdapter, workspace_id: str) -> str:
    """Require the caller's exact Admin role, not the broad 'write' capability."""

    from sempy_labs.migration._purview_to_fabric._contract import (
        AUTHORIZED,
        DENIED_PERMISSION,
        UNKNOWN,
    )

    try:
        oid = str((fabric.actor() or {}).get("object_id") or "").casefold()
        rows = fabric.list_workspace_principals(workspace_id)
        own = next(
            (r for r in rows if str(r.get("object_id") or "").casefold() == oid), None
        )
        if own is not None:
            return AUTHORIZED if own.get("role") == "Admin" else DENIED_PERMISSION
    except Exception as exc:
        from . import _timings
        from ._redaction import redact_text, sanitize_url

        message, _ = redact_text(str(exc))
        _timings.message(
            "Workspace Admin verification could not be completed: "
            + sanitize_url(message)
        )
    return UNKNOWN


class AccessPlanner:
    """Translate readable governance policy memberships to approved operations."""

    def __init__(self, planner: Planner) -> None:
        self.p = planner
        self._names: Optional[Dict[str, str]] = None
        self._dir: Optional[Dict[str, Dict[str, Any]]] = None

    def _directory(self) -> Dict[str, Dict[str, Any]]:
        """Entra names of every principal in the governance policies, read once in
        one batch (display only: what an operation records is never changed)."""

        if self._dir is None:
            ids: List[str] = []
            for obj in self.p.objects:
                if obj["object_type"] in ("policy", "metadata_policy"):
                    for membership in memberships(obj.get("payload") or {}):
                        ids += [str(p["id"]) for p in membership["principals"]]
            self._dir = entra_names(self.p, ids)
        return self._dir

    def _known_names(self) -> Dict[str, str]:
        """Names for principals Graph cannot name (no Graph token in a notebook):
        the signed-in identity, and the contacts Purview names on its domains."""

        if self._names is None:
            names: Dict[str, str] = {}
            for pid, entry in self._directory().items():
                if entry.get("name"):
                    names[pid] = str(entry["name"])
            for obj in self.p.objects:
                if obj["object_type"] == "governance_domain":
                    for person in _people(
                        obj.get("payload") or {}, _OWNER_ROLES + _STEWARD_ROLES
                    ):
                        names.setdefault(person["id"].casefold(), person["name"])
            try:
                actor = self.p.fabric.actor() or {}
            except Exception:
                actor = {}
            if actor.get("object_id") and actor.get("name"):
                names.setdefault(str(actor["object_id"]).casefold(), str(actor["name"]))
            self._names = names
        return self._names

    def _shown(self, people: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Display copies of ``people``: what the operation records (and its answer
        and approval are bound to) is unchanged."""

        known = self._known_names()
        return [
            dict(
                p, name=(known.get(str(p["id"]).casefold()) or principal_name(p, known))
            )
            for p in people
        ]

    def _unnamed(self, shown: List[Dict[str, Any]]) -> Dict[str, str]:
        """Why each principal shown without a name has none (Graph's reason)."""

        directory = self._directory()
        return {
            p["id"]: str(
                (directory.get(str(p["id"]).casefold()) or {}).get("problem")
                or "Microsoft Graph did not name it"
            )
            for p in shown
            if str(p["name"]).startswith("Unnamed ")
        }

    def build(self, domain_ops: Dict[str, Dict[str, Any]]) -> None:
        settings = self.p.mappings.get("access_roles") or {}
        for obj in self.p.objects:
            if obj["object_type"] not in ("policy", "metadata_policy"):
                continue
            for membership in memberships(obj.get("payload") or {}):
                spec = settings.get(membership["role"]) or {}
                if spec.get("mode") == "skip":
                    continue
                domain_ids, workspaces = self._targets(membership, domain_ops)
                if not domain_ids and not workspaces:
                    self.p._defer(
                        "governance_access",
                        "Governance access has no mapped Fabric domain or workspace; "
                        "its direct source role membership stays preserved, no access is granted.",
                    )
                for domain_id in sorted(domain_ids):
                    domain = domain_ops.get(domain_id)
                    if domain and spec.get("domain") not in (None, "skip"):
                        self._plan(
                            obj,
                            membership,
                            spec,
                            "domain",
                            _domain_target(domain),
                            domain["destination_label"]
                            or domain["destination"].get("name"),
                            [domain["op_id"]],
                        )
                if spec.get("workspace") not in (None, "skip"):
                    for workspace, details in sorted(workspaces.items()):
                        self._plan(
                            obj,
                            membership,
                            spec,
                            "workspace",
                            details.get("target", workspace),
                            details["name"],
                            details["depends_on"],
                        )

    def _targets(
        self, member: Dict[str, Any], domains: Dict[str, Dict[str, Any]]
    ) -> Tuple[Set[str], Dict[str, Dict[str, Any]]]:
        scope, kind = member["scope"], member["scope_type"]
        if kind == "governance_scope":
            kind = next(
                (
                    o["object_type"]
                    for o in self.p.objects
                    if o["source_id"] == scope
                    and o["object_type"] in ("governance_domain", "data_product")
                ),
                kind,
            )
        keys = set()
        domain_ids = {scope} if kind == "governance_domain" else set()
        if kind == "data_product":
            keys = {
                o["object_key"]
                for o in self.p.objects
                if o["object_type"] == kind and o["source_id"] == scope
            }
            domain_ids.update(
                r["to_key"].rsplit(":", 1)[-1]
                for r in self.p.relationships
                if r["from_key"] in keys and r["relation"] == "in_domain"
            )
        for asset in self.p.assets.values():
            views = [asset] + list(asset.get("_twins") or [])
            asset_keys = [v["object_key"] for v in views]
            relevant = (
                scope in [v.get("payload", {}).get("collectionId") for v in views]
                if kind == "collection"
                else (
                    bool(
                        keys.intersection(
                            self.p._related(asset_keys, "related_data_product")
                        )
                    )
                    if kind == "data_product"
                    else any(
                        k.rsplit(":", 1)[-1] == scope
                        for k in self.p._asset_domains(asset["object_key"])
                    )
                )
            )
            if relevant:
                keys.update(asset_keys)
        workspaces = {}
        for match in self.p.matches:
            if match.get("status") != "matched" or match.get("source_key") not in keys:
                continue
            target = match.get("item") or {}
            workspace = target.get("workspaceId")
            if workspace:
                workspaces[workspace] = {
                    "name": self.p._workspace_label(workspace),
                    "depends_on": [],
                }
        for op in list(self.p.ops):
            if op["status"] in (DEFERRED, "excluded") or not op.get("included", True):
                continue
            if not keys.intersection(op.get("source_keys") or []):
                continue
            dest = op.get("destination") or {}
            workspace = dest.get("workspace_id")
            if workspace and op["kind"] in (
                "create_shortcut",
                "reuse_shortcut",
                "create_mirror",
                "reuse_mirror",
            ):
                key = (
                    workspace if isinstance(workspace, str) else payload_hash(workspace)
                )
                workspaces[key] = {
                    "name": (
                        self.p._workspace_label(workspace)
                        if isinstance(workspace, str)
                        else op.get("destination_label") or "new workspace"
                    ),
                    "target": workspace,
                    "depends_on": (
                        [workspace["op"]] if isinstance(workspace, dict) else []
                    ),
                }
        # Explicit planned workspace/domain associations are the authoritative mapping.
        for op in self.p.ops:
            if op["kind"] != "assign_workspace_domain":
                continue
            dest = op["destination"]
            matching_domains = [
                did
                for did, dom in domains.items()
                if _domain_target(dom) == dest.get("domain")
            ]
            if domain_ids.intersection(matching_domains):
                ws = dest.get("workspace_id")
                if isinstance(ws, str):
                    workspaces[ws] = {
                        "name": op.get("destination_label") or ws,
                        "depends_on": list(op.get("depends_on") or []),
                    }
            if kind == "collection" and dest.get("workspace_id") in workspaces:
                domain_ids.update(matching_domains)
        return domain_ids, workspaces

    def _principals(
        self, member: Dict[str, Any], name: str, role: str
    ) -> List[Dict[str, Any]]:
        people = list(member["principals"])
        suffix = "admins" if role in ("Admins", "Admin") else "stewards"
        # Use the governance scope name, never a workspace's incidental label.
        scope = next(
            (
                o
                for o in self.p.objects
                if o["source_id"] == member["scope"]
                and o["object_type"] == member["scope_type"]
            ),
            {},
        )
        names = group_names(scope.get("name") or name)
        groups = DomainSettingsPlanner(self.p)._groups([names[suffix]])
        group = (groups or {}).get(names[suffix].casefold())
        if group:
            people = [{"id": group["id"], "name": group["name"], "type": "Group"}]
        else:
            resolved, _ = self.p._read(
                "access_people|" + "|".join(p["id"] for p in people),
                lambda: self.p.fabric.resolve_access_principals(
                    [p["id"] for p in people]
                ),
            )
            by_id = {
                p["id"]: dict(
                    p,
                    name=p.get("name")
                    or p.get("displayName")
                    or p.get("userPrincipalName")
                    or p.get("mail")
                    or p["id"],
                )
                for p in resolved or []
            }
            people = [
                dict(
                    p,
                    **{
                        k: v
                        for k, v in by_id.get(p["id"], {}).items()
                        if k in ("name", "type")
                    },
                )
                for p in people
            ]
        for person in people:
            if person["type"] == "Group":
                members, error = self.p._read(
                    "group_members|" + person["id"],
                    lambda: self.p.fabric.list_group_members(person["id"]),
                )
                person["members"] = members if error is None else None
        return people

    def _plan(
        self,
        obj: Dict[str, Any],
        member: Dict[str, Any],
        spec: Dict[str, str],
        target_type: str,
        target: Any,
        name: str,
        dependencies: List[str],
    ) -> None:
        role = spec[target_type]
        people = self._principals(member, name, role)
        # One write per operation: a partial failure can never lose the ownership
        # receipt for an earlier successful grant.
        for person in people:
            self._grant(
                obj, member, spec, target_type, target, name, dependencies, [person]
            )

    def _grant(
        self,
        obj: Dict[str, Any],
        member: Dict[str, Any],
        spec: Dict[str, str],
        target_type: str,
        target: Any,
        name: str,
        dependencies: List[str],
        people: List[Dict[str, Any]],
    ) -> None:
        role = spec[target_type]
        op_id = f"governance_access|{obj['object_key']}|{member['role']}|{target_type}|{payload_hash([target, people[0]['id']])[:16]}"
        # Bind the answer to target, role, identities and visible membership; a changed
        # mapping or group invalidates the question's answer as well as Run approval.
        value = "grant:" + payload_hash(
            {"target": target, "role": role, "principals": people}
        )
        op = _op(
            op_id,
            (
                "assign_workspace_role"
                if target_type == "workspace"
                else "assign_domain_role"
            ),
            PHASE_DEFINITIONS,
            f"Who should get access to {name}?",
            source_keys=[obj["object_key"]],
            source_hashes=[obj["payload_hash"]],
            source_label=ACCESS_ROLES[member["role"]],
            destination={
                ("workspace_id" if target_type == "workspace" else "domain"): target,
                "role": role,
                "principals": [{"id": p["id"], "type": p["type"]} for p in people],
            },
            destination_label=name,
            after={"principals": people, "role": role},
            depends_on=dependencies,
            fabric_role=role,
            requires=(
                "Workspace Admin"
                if target_type == "workspace"
                else "Fabric administrator"
            ),
            choice_aspect="grant",
            access_mapping={"role": member["role"], "mode": spec["mode"]},
        )
        shown = self._shown(people)
        op["principal_labels"] = {p["id"]: p["name"] for p in shown}
        unnamed = self._unnamed(shown)
        if unnamed:
            op["principal_problems"] = unnamed
        text = f"{role}: {_who(shown)}"
        op["recommendation"] = {
            "value": value,
            "label": text,
            "confidence": "medium",
            "reason": "Direct Purview governance role membership; a matching Entra group is preferred. Review membership and approve these exact principals.",
        }
        op["choices"] = [
            {"value": value, "label": text},
            {"value": "defer", "label": "Skip · grant nothing"},
        ]
        if target_type == "workspace":
            op["warnings"].append(WORKSPACE_WARNING)
        op["warnings"].append(
            "Additive only: existing roles are never removed, replaced or downgraded. Asset Owner/Expert contacts are not access roles."
        )
        for p in shown:
            if p["type"] == "Group":
                shown = p.get("members")
                op["warnings"].append(
                    f"{p['name']} membership: "
                    + (
                        ", ".join(str(m.get("name") or m.get("id")) for m in shown)
                        if shown
                        else (
                            "empty"
                            if shown == []
                            else "unavailable; review in Entra before approving"
                        )
                    )
                )
        choice = self.p.decisions.get(op_id, "grant")
        if spec["mode"] == "ask" and self.p.decisions.is_policy(op_id, "grant"):
            choice = None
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
        elif choice != value:
            _block(
                op,
                NEEDS_DECISION,
                "Review the principals, membership and role; approve them or skip. Access is never Automatic.",
            )
        # Policy rules may suggest answers, but never silently approve grants (FR-88).
        if op["status"] != DONE and isinstance(target, str):
            if target_type == "workspace":
                permission, error = self.p._read(
                    "access_admin|" + target,
                    lambda: workspace_grant_permission(self.p.fabric, target),
                )
                op["actor_permission"] = permission
                if error is not None or permission != "authorized":
                    _block(
                        op,
                        BLOCKED,
                        "Workspace Admin permission must be verified before an access grant.",
                    )
                rows, error = self.p._read(
                    "access_roles|" + target,
                    lambda: self.p.fabric.list_workspace_principals(target),
                )
                existing = {
                    str(r["object_id"]).casefold(): r.get("role") for r in rows or []
                }
                if error is not None:
                    _block(
                        op,
                        BLOCKED,
                        "Existing workspace roles cannot be read; nothing is changed.",
                    )
                elif any(
                    p["id"].casefold() in existing
                    and existing[p["id"].casefold()] != role
                    for p in people
                ):
                    _block(
                        op,
                        BLOCKED,
                        "A principal already has another workspace role; it is kept. Skip this mapping or adjust the policy.",
                    )
                op["before"] = {"roles": rows}
            else:
                roles, error = self.p._read(
                    "access_domain_roles|" + target,
                    lambda: self.p.fabric.list_domain_role_assignments(target),
                )
                if error is not None:
                    _block(
                        op,
                        BLOCKED,
                        "Existing domain roles cannot be read; nothing is changed.",
                    )
                op["before"] = {"roles": roles}
