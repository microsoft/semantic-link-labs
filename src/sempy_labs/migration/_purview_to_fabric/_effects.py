"""Whether an operation's effect is present in Fabric.

Shared by verification of completed work (AC-15.2), reconciliation of
uncertain writes (FR-17), drift detection on reassessment (AC-31.3) and undo
safety checks (FR-32..FR-34, FR-50). Everything here only reads.
"""

from typing import Any, Dict, Optional

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._fabric import (
    FabricAdapter,
    FabricOperationError,
    Unverifiable,
)


def observe_effect(
    fabric: FabricAdapter, kind: str, dest: Dict[str, Any], after: Any
) -> Optional[Dict[str, Any]]:
    """``{"id": ...}`` when the effect is present, ``{}`` when it is absent, or
    None when it cannot be established (including more than one candidate).

    ``dest`` must already be resolved (no ``{"op": ...}`` references).
    """

    try:
        if kind in ("assign_domain_role", "remove_domain_role"):
            from sempy_labs.migration._purview_to_fabric._access import role_keys

            present = role_keys(fabric.list_domain_role_assignments(dest["domain"]))
            wanted = {
                f"{dest['role'].casefold().rstrip('s')}|{p['id'].casefold()}"
                for p in dest["principals"]
            }
            ok = (
                wanted <= present
                if kind == "assign_domain_role"
                else not wanted.intersection(present)
            )
            return {"id": dest["domain"]} if ok else {}
        if kind in ("assign_workspace_role", "remove_workspace_role"):
            rows = fabric.list_workspace_principals(dest["workspace_id"])
            if kind == "remove_workspace_role":
                ok = not any(
                    r.get("assignment_id") == dest["assignment"].get("assignment_id")
                    for r in rows
                )
            else:
                ok = all(
                    any(
                        str(r.get("object_id")).casefold() == p["id"].casefold()
                        and r.get("role") == dest["role"]
                        for r in rows
                    )
                    for p in dest["principals"]
                )
            return {"id": dest["workspace_id"]} if ok else {}
        if kind in ("create_domain", "reuse_domain"):
            target = dest.get("domain_id")
            if target:
                found = [d for d in fabric.list_domains() if d["id"] == target]
            else:
                found = [
                    d
                    for d in fabric.list_domains()
                    if contract.name_key(d.get("displayName"))
                    == contract.name_key(dest["name"])
                    and (d.get("parentDomainId") or None)
                    == (dest.get("parent") or None)
                ]
            if len(found) > 1:
                return None
            return {"id": found[0]["id"]} if found else {}
        if kind == "create_workspace":
            found = [
                w
                for w in fabric.list_workspaces()
                if str(w.get("name")).casefold() == str(dest["name"]).casefold()
            ]
            if len(found) > 1:
                return None
            return {"id": found[0]["id"]} if found else {}
        if kind == "create_lakehouse":
            found = [
                i
                for i in fabric.list_workspace_items(dest["workspace_id"])
                if str(i.get("type")).lower() == "lakehouse"
                and str(i.get("displayName")).casefold() == str(dest["name"]).casefold()
            ]
            if len(found) > 1:
                return None
            return {"id": found[0]["id"]} if found else {}
        if kind in ("create_tag", "reuse_tag"):
            target = dest.get("tag_id")
            if target:
                found = [t for t in fabric.list_tags() if t["id"] == target]
            else:
                found = [
                    t
                    for t in fabric.list_tags()
                    if str(t.get("displayName")).casefold() == dest["name"].casefold()
                ]
            if len(found) > 1:
                return None
            return {"id": found[0]["id"]} if found else {}
        if kind in ("set_domain_description", "restore_domain_description"):
            domains = [d for d in fabric.list_domains() if d["id"] == dest["domain"]]
            ok = bool(domains) and (domains[0].get("description") or "") == (
                after or ""
            )
            return {"id": dest["domain"]} if ok else {}
        if kind == "assign_workspace_domain":
            current = fabric.get_workspace_domain(dest["workspace_id"])
            return (
                {"id": dest["workspace_id"]}
                if current and str(current).casefold() == str(dest["domain"]).casefold()
                else {}
            )
        if kind == "restore_workspace_domain":
            current = fabric.get_workspace_domain(dest["workspace_id"])
            ok = (current or None) == ((after or {}).get("domain_id") or None)
            return {"id": dest["workspace_id"]} if ok else {}
        if kind in ("set_item_description", "restore_item_description"):
            item = fabric.get_item(dest["workspace_id"], dest["item_id"])
            ok = item is not None and (item.get("description") or "") == (after or "")
            return {"id": dest["item_id"]} if ok else {}
        if kind in ("apply_item_tags", "remove_item_tags"):
            item = fabric.get_item(dest["workspace_id"], dest["item_id"])
            if item is None or "tags" not in item:
                return None
            present = {t.get("id") for t in item.get("tags") or []}
            if kind == "apply_item_tags":
                ok = set(dest["tags"]) <= present
            else:
                ok = not (set(dest["tags"]) & present)
            return {"id": dest["item_id"]} if ok else {}
        if kind == "set_item_label":
            current = fabric.get_item_label(dest["workspace_id"], dest["item_id"])
            ok = current and current.lower() == after["label_id"]
            return {"id": dest["item_id"]} if ok else {}
        if kind == "delete_domain":
            present = any(d["id"] == dest["domain_id"] for d in fabric.list_domains())
            return {} if present else {"id": dest["domain_id"]}
        if kind == "delete_tag":
            present = any(t["id"] == dest["tag_id"] for t in fabric.list_tags())
            return {} if present else {"id": dest["tag_id"]}
        if kind in _LANDING_KINDS:
            return _observe_landing(fabric, kind, dest, after)
    except (FabricOperationError, Unverifiable):
        return None
    return None


_LANDING_KINDS = (
    "create_mirror",
    "reuse_mirror",
    "update_mirror_tables",
    "start_mirror",
    "stop_mirror",
    "delete_mirror",
    "create_shortcut",
    "reuse_shortcut",
    "delete_shortcut",
)


def _observe_landing(fabric, kind, dest, after) -> Optional[Dict[str, Any]]:
    from sempy_labs.migration._purview_to_fabric._landing import (
        RUNNING_STATES,
        mounted_names,
        same_target,
    )

    if kind in ("create_mirror", "reuse_mirror"):
        if dest.get("item_id"):
            item = fabric.get_item(dest["workspace_id"], dest["item_id"])
            return {"id": dest["item_id"]} if item is not None else {}
        found = [
            m
            for m in fabric.list_mirrored_databases(dest["workspace_id"])
            if str(m.get("displayName")) == dest["name"]
        ]
        if len(found) > 1:
            return None
        return {"id": found[0]["id"]} if found else {}
    if kind == "update_mirror_tables":
        current = fabric.get_mirror_definition(dest["workspace_id"], dest["item_id"])
        ok = mounted_names(current) == mounted_names(dest["definition"])
        return {"id": dest["item_id"]} if ok else {}
    if kind in ("start_mirror", "stop_mirror"):
        item_id = dest.get("item") or dest.get("item_id")
        status = fabric.get_mirroring_status(dest["workspace_id"], item_id).get(
            "status"
        )
        running = status in RUNNING_STATES
        ok = running if kind == "start_mirror" else status == "Stopped"
        return {"id": item_id} if ok else {}
    if kind == "delete_mirror":
        item = fabric.get_item(dest["workspace_id"], dest["item_id"])
        return {"id": dest["item_id"]} if item is None else {}
    existing = fabric.get_shortcut(
        dest["workspace_id"], dest["lakehouse_id"], dest["path"], dest["name"]
    )
    shortcut_id = f"{dest['path']}/{dest['name']}"
    if kind == "delete_shortcut":
        return {"id": shortcut_id} if existing is None else {}
    ok = existing is not None and same_target(
        existing.get("target"), dest.get("target")
    )
    return {"id": shortcut_id} if ok else {}


def dispatch_record(task: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """What the latest attempt of a task dispatched (kind, resolved destination, after)."""

    return next(
        (
            o["dispatched"]
            for o in reversed((task or {}).get("outcomes") or [])
            if o.get("dispatched")
        ),
        None,
    )


def applied_target(task: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """An operation-like view of the change an applied task made, or None if unknown."""

    dispatched = dispatch_record(task)
    if dispatched is None or task.get("status") not in (
        contract.APPLIED,
        contract.REVERSED,
    ):
        return None
    if "after" not in dispatched:
        # Recorded before written values were kept: what was written is unknown.
        return None
    result = task.get("result") or {}
    destination = dict(dispatched.get("destination") or {})
    kind = dispatched["kind"]
    if kind in ("create_domain", "reuse_domain") and result.get("id"):
        destination["domain_id"] = result["id"]
    if kind in ("create_tag", "reuse_tag") and result.get("id"):
        destination["tag_id"] = result["id"]
    if kind in ("create_mirror", "reuse_mirror") and result.get("id"):
        destination["item_id"] = result["id"]
    if kind == "create_workspace" and result.get("id"):
        destination["workspace_id"] = result["id"]
    if kind == "create_lakehouse" and result.get("id"):
        destination["item_id"] = result["id"]
    return {
        "kind": kind,
        "destination": destination,
        "after": dispatched.get("after"),
        "prior": task.get("prior"),
        "result": result,
    }


def effect_present(fabric: FabricAdapter, task: Dict[str, Any]) -> Optional[bool]:
    """Whether an applied task's change is still in place (None: unknown)."""

    target = applied_target(task)
    if target is None or (target["result"] or {}).get("noop"):
        return None
    observed = observe_effect(
        fabric, target["kind"], target["destination"], target["after"]
    )
    return None if observed is None else bool(observed)
