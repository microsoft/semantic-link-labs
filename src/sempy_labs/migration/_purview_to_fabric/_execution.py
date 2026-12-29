"""Approved execution (spec FR-13..FR-18, FR-27 batching, FR-37).

Rules enforced here:

* Only operations approved by the current actor, whose fingerprint still
  matches the approval, are executed (FR-11, FR-12).
* Operations run in dependency order and wait for verified destination
  identities (AC-15.1); an applied operation is verified, never redone (AC-15.2).
* Every write is preceded by a durable *uncertain* record and followed by its
  outcome; if the state cannot be saved, no further write is dispatched (FR-37).
* An uncertain operation is reconciled against the destination before any
  retry (FR-17); without proof it stays uncertain.
* A lease in the state store prevents two sessions from running the same
  operation (FR-14).
* Throttling, permission denials and failures leave the operation pending or
  failed with its cause; completed work is never repeated (FR-16, AC-03.3).
"""

import logging
import time
from typing import Any, Callable, Dict, List, Optional

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._effects import (
    effect_kept,
    observe_effect,
    replaced_by_own_change,
)
from sempy_labs.migration._purview_to_fabric._fabric import (
    LABEL_BATCH_LIMIT,
    FabricAdapter,
    FabricOperationError,
    Unverifiable,
)
from sempy_labs.migration._purview_to_fabric._planning import (
    NOOP,
    READY,
    Decisions,
    approval_key,
    latest_applied,
    organization_fingerprint,
    ready_to_approve,
    split_generation,
    topological,
)
from sempy_labs.migration._purview_to_fabric._state import (
    LeaseUnavailableError,
    exception_text,
    StateStore,
)

LABEL_REQUESTS_PER_HOUR = 25
_LANDING_DISPATCH = (
    "create_mirror",
    "reuse_mirror",
    "update_mirror_tables",
    "start_mirror",
    "create_shortcut",
    "reuse_shortcut",
)


_log = logging.getLogger(__name__)


class PersistenceError(Exception):
    """The migration state could not be saved; mutations stop (FR-37)."""

    def __init__(self, message: str, last_operation: Optional[str]):
        super().__init__(message)
        self.last_operation = last_operation


# A mirror created through the API is "Initializing" for a while; Fabric refuses to
# start it until then (OperationNotAllowedInCurrentStatus).
MIRROR_START_WAIT_SECONDS = 120.0
MIRROR_START_POLL_SECONDS = 5.0
_MIRROR_NOT_STARTABLE_YET = ("Initializing",)
_MIRROR_ALREADY_STARTED = ("Starting", "Running", "Paused")


class ExecutionControl:
    """Pause/cancel flags checked between operations (FR-18)."""

    def __init__(self):
        self.pause_requested = False


def _reconciled_result(
    target: Dict[str, Any], observed: Dict[str, Any]
) -> Dict[str, Any]:
    """The result a successful dispatch would have recorded, rebuilt from what was
    dispatched, so undo can reverse a reconciled write exactly like any other."""

    result = dict(observed)
    if target.get("kind") == "apply_item_tags" and "dispatched_before" in target:
        before = set(((target.get("dispatched_before") or {}).get("tag_ids")) or [])
        result["applied_tags"] = [
            t
            for t in (target.get("destination") or {}).get("tags") or []
            if t not in before
        ]
    return result


class Executor:
    def __init__(
        self,
        state: contract.MigrationState,
        store: StateStore,
        fabric: FabricAdapter,
        session_id: str,
        actor: Optional[str],
        control: ExecutionControl,
        label_calls: List[float],
        max_wait_seconds: float = 30,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.time,
        plan_revision: Optional[int] = None,
        approval_ids: Optional[Dict[str, str]] = None,
        approved_organizations: Optional[Dict[str, Optional[str]]] = None,
        progress: Optional[Callable[[str], None]] = None,
    ):
        self.state = state
        self.progress = progress
        self.store = store
        self.fabric = fabric
        self.session_id = session_id
        self.actor = actor
        self.control = control
        self.label_calls = label_calls
        self.max_wait_seconds = max_wait_seconds
        self.sleep = sleep
        self.clock = clock
        self.plan_revision = plan_revision
        self.approval_ids = dict(approval_ids or {})
        # Assignment, wave and priority each approval covered, apart from content.
        self.approved_organizations = dict(approved_organizations or {})
        self.migration_id = state.migration["migration_id"]
        self.ops: Dict[str, Dict[str, Any]] = {}

    # -- task records (AC-13.1, AC-42.3) -------------------------------------------
    def task(self, op_id: str) -> Optional[Dict[str, Any]]:
        return self.state.get("tasks", op_id)

    def record(
        self, op: Dict[str, Any], status: str, detail: Optional[str], **extra: Any
    ) -> Dict[str, Any]:
        current = self.task(op["op_id"])
        if current is None:
            current = contract.make_task(
                self.migration_id,
                op["kind"],
                {"source_keys": op["source_keys"], "destination": op["destination"]},
                dependencies=op["depends_on"],
                task_id=op["op_id"],
            )
            # Provenance (AC-13.2): a superseding generation or an undo links to
            # the operation it replaces or reverses.
            for link in ("supersedes", "reverses"):
                if op.get(link):
                    current[link] = op[link]
        outcome = {
            "at": contract.utc_now(),
            "status": status,
            "detail": detail,
            "actor": self.actor,
            "session": self.session_id,
            "fingerprint": op.get("fingerprint"),
            "core_fingerprint": op.get("core_fingerprint"),
        }
        outcome.update(extra)
        record = dict(current)
        record["status"] = status
        record["operation"] = op["kind"]
        record["title"] = op["title"]
        # AC-42.3: the task links its assignment, wave, plan revision and approval.
        record["assignment"] = op.get("assignment")
        record["wave"] = op.get("wave")
        if self.plan_revision is not None:
            record["plan_revision"] = self.plan_revision
        if self.approval_ids.get(op["op_id"]):
            record["approval"] = self.approval_ids[op["op_id"]]
        record["outcomes"] = list(current.get("outcomes") or []) + [outcome]
        record["history"] = list(current.get("history") or []) + [
            {"at": outcome["at"], "status": status, "actor": self.actor}
        ]
        if "result" in extra:
            record["result"] = extra["result"]
        if "prior" in extra:
            record["prior"] = extra["prior"]
        return self.state.put("tasks", record)

    def save(self, last_operation: Optional[str]) -> None:
        try:
            self.store.save(self.state)
        except Exception as exc:
            raise PersistenceError(
                f"The migration state could not be saved ({type(exc).__name__}); no further "
                "changes are dispatched until it can be.",
                last_operation,
            ) from exc

    def resolve(self, value: Any) -> Any:
        """Replace ``{"op": id}`` references by the identity the operation produced.

        When the referenced generation has not finished, the identity of the
        latest applied generation of the same operation is used.
        """

        if isinstance(value, dict) and set(value) == {"op"}:
            task = self.task(value["op"])
            identity = ((task or {}).get("result") or {}).get("id")
            if identity is None:
                base, _ = split_generation(value["op"])
                chain = sorted(
                    (
                        t
                        for t in self.state.records("tasks")
                        if split_generation(t["task_id"])[0] == base
                    ),
                    key=lambda t: split_generation(t["task_id"])[1],
                )
                identity = ((latest_applied(chain) or {}).get("result") or {}).get("id")
            return identity
        if isinstance(value, dict):
            return {k: self.resolve(v) for k, v in value.items()}
        if isinstance(value, list):
            return [self.resolve(v) for v in value]
        return value

    # -- verification / reconciliation (AC-15.2, FR-17) ---------------------------------
    def observe(self, op: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """The destination's matching state: ``{"id": ...}`` when the operation's effect
        is present, ``{}`` when it is absent, or None when it cannot be established
        (including more than one candidate)."""

        return observe_effect(
            self.fabric, op["kind"], self.resolve(op["destination"]), op.get("after")
        )

    # -- dispatch -------------------------------------------------------------------------
    def dispatch(self, op: Dict[str, Any]) -> Dict[str, Any]:
        kind = op["kind"]
        dest = self.resolve(op["destination"])
        if kind == "create_domain":
            # A same-named domain already in Fabric (made after planning, or one the
            # plan's read missed) is adopted, never created again, and is reported as
            # reused: undo keeps it, as for a reused domain (demo dry run).
            found = self.observe(op)
            if found:
                return dict(found, existing=True)
            if found is None:
                raise _Conflict(
                    "Fabric domains cannot be read, or several are named "
                    f"'{dest['name']}'; nothing was created. Refresh the plan."
                )
            if any(
                contract.name_key(d.get("displayName"))
                == contract.name_key(dest["name"])
                for d in self.fabric.list_domains()
            ):
                raise _Conflict(
                    f"A domain named '{dest['name']}' already exists elsewhere in "
                    "Fabric (under another parent); nothing was created. Refresh the "
                    "plan to reuse or rename it."
                )
            created = self.fabric.create_domain(
                dest["name"], (op["after"] or {}).get("description"), dest.get("parent")
            )
            result = {"id": created.get("id")}
            # The roles the new domain started with (for example its creator), so an
            # undo can tell which were added later (FR-34).
            try:
                result["roles_at_create"] = self.fabric.list_domain_role_assignments(
                    created.get("id")
                )
            except Exception:
                pass
            return result
        if kind == "create_workspace":
            found = self.observe(op)
            if found:
                return dict(found, existing=True)
            created = self.fabric.create_workspace(dest["name"], dest["capacity_id"])
            return {"id": created.get("id")}
        if kind == "create_lakehouse":
            found = self.observe(op)
            if found:
                return dict(found, existing=True)
            created = self.fabric.create_lakehouse(dest["workspace_id"], dest["name"])
            return {"id": created.get("id")}
        if kind in ("reuse_domain", "reuse_tag"):
            found = self.observe(op)
            if not found:
                raise FabricOperationError(
                    "not_found", "The reused destination no longer exists."
                )
            return found
        if kind == "set_domain_description":
            self.fabric.update_domain_description(dest["domain"], op["after"])
            return {"id": dest["domain"]}
        if kind == "assign_domain_role":
            from sempy_labs.migration._purview_to_fabric._access import role_keys

            present = role_keys(
                self.fabric.list_domain_role_assignments(dest["domain"])
            )
            added = [
                p
                for p in dest["principals"]
                if f"{dest['role'].casefold().rstrip('s')}|{p['id'].casefold()}"
                not in present
            ]
            if not added:
                return {"id": dest["domain"], "noop": True, "owned_principals": []}
            self.fabric.assign_domain_role(dest["domain"], dest["role"], added)
            return {
                "id": dest["domain"],
                "principals": added,
                "owned_principals": added,
                "requested": list(dest["principals"]),
            }
        if kind == "assign_workspace_role":
            from sempy_labs.migration._purview_to_fabric._access import (
                workspace_grant_permission,
            )

            if (
                workspace_grant_permission(self.fabric, dest["workspace_id"])
                != "authorized"
            ):
                raise _Conflict(
                    "Workspace Admin permission cannot be verified; no access is granted."
                )
            if len(dest["principals"]) != 1:
                raise _Conflict(
                    "Each workspace access operation must name exactly one principal."
                )
            principal = dest["principals"][0]
            rows = self.fabric.list_workspace_principals(dest["workspace_id"])
            existing = next(
                (
                    r
                    for r in rows
                    if str(r.get("object_id")).casefold() == principal["id"].casefold()
                ),
                None,
            )
            if existing is not None:
                if existing.get("role") != dest["role"]:
                    raise _Conflict(
                        "This principal already has another workspace role; it is kept."
                    )
                return {
                    "id": dest["workspace_id"],
                    "noop": True,
                    "owned_assignments": [],
                }
            receipt = self.fabric.add_workspace_role(
                dest["workspace_id"], dest["role"], principal
            )
            return {
                "id": dest["workspace_id"],
                "owned_assignments": [
                    {
                        "assignment_id": receipt["id"],
                        "object_id": principal["id"],
                        "role": dest["role"],
                    }
                ],
            }
        if kind == "set_domain_default_label":
            before = (op.get("before") or {}).get("label_id")
            current = before
            if op.get("before") is not None:
                try:
                    current = self.fabric.get_domain_default_label(dest["domain"])
                except Unverifiable as exc:
                    raise FabricOperationError(
                        "failed",
                        f"The domain's default label cannot be re-read ({exc}); "
                        "nothing was changed.",
                    ) from exc
            if (current or None) != (before or None):
                raise _Conflict(
                    "The domain's default label was changed in Fabric after approval; "
                    "it is kept."
                )
            self.fabric.set_domain_default_label(
                dest["domain"], (op["after"] or {}).get("label_id")
            )
            return {"id": dest["domain"]}
        if kind == "assign_workspace_domain":
            # Final check right before the write: a domain set since planning is kept.
            before = (op.get("before") or {}).get("domain_id")
            current = self.fabric.get_workspace_domain(dest["workspace_id"])
            if op.get("before") is not None and (current or None) != (before or None):
                raise _Conflict(
                    "The workspace's domain was changed in Fabric after approval; it is kept."
                )
            self.fabric.assign_workspace_domain(dest["domain"], dest["workspace_id"])
            return {"id": dest["workspace_id"]}
        if kind == "set_item_description":
            # Final check right before the write: a value edited since planning is kept.
            item = self.fabric.get_item(dest["workspace_id"], dest["item_id"])
            if item is None:
                raise FabricOperationError("not_found", "The item no longer exists.")
            if (item.get("description") or "") != (op["before"] or ""):
                raise _Conflict(
                    "The description was changed in Fabric after approval; it is kept."
                )
            self.fabric.set_item_description(
                dest["workspace_id"], dest["item_id"], op["after"]
            )
            return {"id": dest["item_id"]}
        if kind == "create_tag":
            scope = dest.get("scope") or {}
            created = self.fabric.create_tag(dest["name"], scope.get("domainId"))
            return {"id": created.get("id")}
        if kind == "apply_item_tags":
            item = self.fabric.get_item(dest["workspace_id"], dest["item_id"])
            current = [t.get("id") for t in (item or {}).get("tags") or []]
            if sorted(current) != sorted((op["before"] or {}).get("tag_ids") or []):
                raise _Conflict("The item's tags changed after approval; review again.")
            additions = [t for t in dest["tags"] if t and t not in current]
            if None in dest["tags"]:
                raise FabricOperationError(
                    "failed", "A tag identity is not established."
                )
            if additions:
                self.fabric.apply_tags(
                    dest["workspace_id"], dest["item_id"], dest["item_type"], additions
                )
            return {"id": dest["item_id"], "applied_tags": additions}
        if kind in _LANDING_DISPATCH:
            return self._dispatch_landing(op, dest)
        if kind.startswith(("delete_", "restore_", "remove_", "stop_")):
            return self._dispatch_undo(op, dest)
        raise FabricOperationError("failed", f"Unknown operation kind '{kind}'.")

    def _dispatch_landing(
        self, op: Dict[str, Any], dest: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Create or record a landing (FR-22, FR-23); connections are rechecked, never replaced."""

        from sempy_labs.migration._purview_to_fabric._landing import (
            mounted_names,
            same_target,
        )

        kind = op["kind"]
        if kind in ("reuse_mirror", "reuse_shortcut"):
            found = self.observe(op)
            if not found:
                raise FabricOperationError(
                    "not_found", "The existing representation no longer matches."
                )
            return found
        if kind == "create_mirror":
            properties = dest["definition"]["properties"]
            # AC-21.1: the connection is used only if this identity may use it.
            self.fabric.get_connection(
                properties["source"]["typeProperties"]["connection"]
            )
            created = self.fabric.create_mirrored_database(
                dest["workspace_id"], dest["name"], dest["definition"]
            )
            return {
                "id": created.get("id"),
                "tables": mounted_names(dest["definition"]),
            }
        if kind == "update_mirror_tables":
            self.fabric.update_mirror_definition(
                dest["workspace_id"], dest["item_id"], dest["definition"]
            )
            return {"id": dest["item_id"], "tables": mounted_names(dest["definition"])}
        if kind == "start_mirror":
            if (
                not dest.get("item")
                or self.fabric.get_item(dest["workspace_id"], dest["item"]) is None
            ):
                raise _Conflict(
                    "The mirrored database is still being provisioned; its identity is not "
                    "verified yet. Run Execute again later."
                )
            status = self._mirror_startable(dest["workspace_id"], dest["item"])
            if status in _MIRROR_ALREADY_STARTED:
                return {"id": dest["item"], "noop": True}
            try:
                self.fabric.start_mirroring(dest["workspace_id"], dest["item"])
            except FabricOperationError as exc:
                if "OperationNotAllowedInCurrentStatus" not in str(
                    getattr(exc, "detail", "") or exc
                ):
                    raise
                raise _Conflict(_STILL_INITIALIZING) from exc
            return {"id": dest["item"]}
        # create_shortcut
        target = dest["target"]
        self.fabric.get_connection(next(iter(target.values()))["connectionId"])
        shortcut_id = f"{dest['path']}/{dest['name']}"
        try:
            existing = self.fabric.get_shortcut(
                dest["workspace_id"], dest["lakehouse_id"], dest["path"], dest["name"]
            )
            checked = True
        except FabricOperationError as exc:
            if exc.kind in ("throttled", "denied", "auth"):
                raise
            # The check failed; create it without overwriting anything ('Abort').
            existing, checked = None, False
        if existing and same_target(existing.get("target"), target):
            return {"id": shortcut_id, "existing": True}
        if existing and not dest.get("overwrite"):
            raise _Conflict(
                "A shortcut with this name now exists with a different target; it is kept."
            )
        try:
            self.fabric.create_shortcut(
                dest["workspace_id"],
                dest["lakehouse_id"],
                dest["path"],
                dest["name"],
                target,
                overwrite=bool(dest.get("overwrite")) and checked,
            )
        except FabricOperationError as exc:
            if exc.kind != "conflict":
                raise
            raise _Conflict(
                "A shortcut with this name already exists"
                + ("" if checked else " (it could not be read before)")
                + "; it is kept, not overwritten."
            )
        return {"id": shortcut_id}

    def _mirror_startable(self, workspace_id: str, item_id: str) -> Optional[str]:
        """Wait (bounded) while the new mirror is still initializing; its status."""

        deadline = self.clock() + MIRROR_START_WAIT_SECONDS
        while True:
            status = (
                self.fabric.get_mirroring_status(workspace_id, item_id) or {}
            ).get("status")
            left = deadline - self.clock()
            if status not in _MIRROR_NOT_STARTABLE_YET:
                return status
            if left <= 0:
                raise _Conflict(_STILL_INITIALIZING)
            if self.progress is not None:
                self.progress(
                    "waiting for the new mirrored database to finish initializing "
                    f"(up to {left:.0f} s more)"
                )
            self.sleep(min(MIRROR_START_POLL_SECONDS, left))

    def _dispatch_undo(
        self, op: Dict[str, Any], dest: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Reverse one tool-owned change after re-checking it is still safe (FR-33, FR-34).

        Each reversal first confirms the destination still holds exactly what
        the undo plan reviewed; anything changed since is kept (AC-34.1).
        """

        kind, before, after = op["kind"], op.get("before") or {}, op.get("after")
        if kind == "remove_workspace_role":
            from sempy_labs.migration._purview_to_fabric._access import (
                workspace_grant_permission,
            )

            if (
                workspace_grant_permission(self.fabric, dest["workspace_id"])
                != "authorized"
            ):
                raise _Conflict(
                    "Workspace Admin permission cannot be verified; access is kept."
                )
            rows = self.fabric.list_workspace_principals(dest["workspace_id"])
            owned = dest["assignment"]
            current = next(
                (r for r in rows if r.get("assignment_id") == owned["assignment_id"]),
                None,
            )
            if current is None:
                return {"id": dest["workspace_id"], "noop": True}
            if (current.get("object_id"), current.get("role")) != (
                owned["object_id"],
                owned["role"],
            ):
                raise _Conflict(
                    "The workspace assignment changed after this grant; it is kept."
                )
            self.fabric.remove_workspace_role(
                dest["workspace_id"], owned["assignment_id"]
            )
            return {"id": dest["workspace_id"]}
        if kind == "remove_domain_role":
            # Only the principals this migration added are removed.
            self.fabric.unassign_domain_role(
                dest["domain"], dest["role"], dest["principals"]
            )
            return {"id": dest["domain"]}
        if kind == "restore_domain_default_label":
            current = self.fabric.get_domain_default_label(dest["domain"])
            if (current or None) != ((before or {}).get("label_id") or None):
                raise _Conflict(
                    "The domain's default label was changed after the migration set "
                    "it; it is kept."
                )
            self.fabric.set_domain_default_label(
                dest["domain"], (after or {}).get("label_id")
            )
            return {"id": dest["domain"]}
        if kind == "delete_domain":
            domain_id = dest["domain_id"]
            current = [d for d in self.fabric.list_domains() if d["id"] == domain_id]
            if not current:
                return {"id": domain_id, "noop": True}
            if (current[0].get("displayName"), current[0].get("description") or "") != (
                before.get("name"),
                before.get("description") or "",
            ):
                raise _Conflict(
                    "The domain was changed after the undo was planned; it is kept."
                )
            if any(
                d.get("parentDomainId") == domain_id for d in self.fabric.list_domains()
            ):
                raise _Conflict("The domain has subdomains; it is kept.")
            if self.fabric.list_domain_workspaces(domain_id):
                raise _Conflict("Workspaces are assigned to the domain; it is kept.")
            if any(
                (t.get("scope") or {}).get("domainId") == domain_id
                for t in self.fabric.list_tags()
            ):
                raise _Conflict("Domain tags still exist in the domain; it is kept.")
            self.fabric.delete_domain(domain_id)
            return {"id": domain_id}
        if kind == "restore_domain_description":
            current = [
                d for d in self.fabric.list_domains() if d["id"] == dest["domain"]
            ]
            if not current or (current[0].get("description") or "") != (before or ""):
                raise _Conflict(
                    "The description was changed after the undo was planned; it is kept."
                )
            self.fabric.update_domain_description(dest["domain"], after or "")
            return {"id": dest["domain"]}
        if kind == "restore_workspace_domain":
            workspace_id = dest["workspace_id"]
            current = self.fabric.get_workspace_domain(workspace_id)
            if (current or None) != (before.get("domain_id") or None):
                raise _Conflict(
                    "The workspace's domain was changed after the undo was planned; it is kept."
                )
            prior = (after or {}).get("domain_id")
            if prior:
                self.fabric.assign_workspace_domain(prior, workspace_id)
            else:
                self.fabric.unassign_workspace_domain(current, workspace_id)
            return {"id": workspace_id}
        if kind == "restore_item_description":
            item = self.fabric.get_item(dest["workspace_id"], dest["item_id"])
            if item is None or (item.get("description") or "") != (before or ""):
                raise _Conflict(
                    "The description was changed after the undo was planned; it is kept."
                )
            self.fabric.set_item_description(
                dest["workspace_id"], dest["item_id"], after or ""
            )
            return {"id": dest["item_id"]}
        if kind == "remove_item_tags":
            item = self.fabric.get_item(dest["workspace_id"], dest["item_id"])
            present = {t.get("id") for t in (item or {}).get("tags") or []}
            if not set(dest["tags"]) <= present:
                raise _Conflict(
                    "The item's tags were changed after the undo was planned; they are kept."
                )
            self.fabric.unapply_tags(
                dest["workspace_id"], dest["item_id"], dest["item_type"], dest["tags"]
            )
            return {"id": dest["item_id"], "removed_tags": list(dest["tags"])}
        if kind == "delete_tag":
            uses = (
                self.fabric.list_tag_assignments([dest["tag_id"]]).get(dest["tag_id"])
                or []
            )
            if uses:
                raise _Conflict(
                    f"The tag is applied to {len(uses)} item(s); it is kept."
                )
            self.fabric.delete_tag(dest["tag_id"])
            return {"id": dest["tag_id"]}
        if kind == "delete_shortcut":
            from sempy_labs.migration._purview_to_fabric._landing import same_target

            existing = self.fabric.get_shortcut(
                dest["workspace_id"], dest["lakehouse_id"], dest["path"], dest["name"]
            )
            shortcut_id = f"{dest['path']}/{dest['name']}"
            if existing is None:
                return {"id": shortcut_id, "noop": True}
            if not same_target(existing.get("target"), dest["target"]):
                raise _Conflict("The shortcut now points elsewhere; it is kept.")
            # Only the shortcut object is removed; its target is never traversed (NFR-06).
            self.fabric.delete_shortcut(
                dest["workspace_id"], dest["lakehouse_id"], dest["path"], dest["name"]
            )
            return {"id": shortcut_id}
        if kind == "stop_mirror":
            status = self.fabric.get_mirroring_status(
                dest["workspace_id"], dest["item_id"]
            )
            if status.get("status") in ("Stopped", "Stopping"):
                # Already stopped, or a stop is in flight: no second request.
                return {"id": dest["item_id"], "noop": True}
            self.fabric.stop_mirroring(dest["workspace_id"], dest["item_id"])
            return {"id": dest["item_id"]}
        if kind == "delete_mirror":
            from sempy_labs.migration._purview_to_fabric._landing import (
                DELETABLE_STATES,
            )

            if self.fabric.get_item(dest["workspace_id"], dest["item_id"]) is None:
                return {"id": dest["item_id"], "noop": True}
            status = self.fabric.get_mirroring_status(
                dest["workspace_id"], dest["item_id"]
            )
            if status.get("status") not in DELETABLE_STATES:
                raise _Conflict(
                    f"Replication is {str(status.get('status')).lower()}; the mirror is deleted "
                    "only once replication has stopped. Run the undo again later."
                )
            self.fabric.delete_mirrored_database(dest["workspace_id"], dest["item_id"])
            if self.fabric.get_item(dest["workspace_id"], dest["item_id"]) is not None:
                raise FabricOperationError(
                    "uncertain", "The mirror still exists after deletion was requested."
                )
            return {"id": dest["item_id"]}
        raise FabricOperationError("failed", f"Unknown operation kind '{kind}'.")

    def _dispatched(self, op: Dict[str, Any]) -> Dict[str, Any]:
        """What is about to be written, kept for reconciliation, drift checks and undo."""

        return {
            "kind": op["kind"],
            "destination": self.resolve(op["destination"]),
            "after": op.get("after"),
            # The state approved as "before": what reconciliation needs to know what
            # this write added (an uncertain write may have succeeded).
            "dispatched_before": op.get("before"),
            "source_hashes": op.get("source_hashes"),
            "owners": op.get("owners"),
        }

    def _mark_reversed(self, op: Dict[str, Any]) -> None:
        """Mark the original operation reversed once its undo applied (AC-13.2)."""

        original_id = op.get("reverses")
        original = self.task(original_id) if original_id else None
        if original is None or original.get("status") == contract.REVERSED:
            return
        at = contract.utc_now()
        self.state.update(
            "tasks",
            original_id,
            status=contract.REVERSED,
            reversed_by=op["op_id"],
            outcomes=list(original.get("outcomes") or [])
            + [
                {
                    "at": at,
                    "status": contract.REVERSED,
                    "detail": "Reversed by undo.",
                    "actor": self.actor,
                    "session": self.session_id,
                }
            ],
            history=list(original.get("history") or [])
            + [{"at": at, "status": contract.REVERSED, "actor": self.actor}],
        )

    # -- run ----------------------------------------------------------------------------------
    def run(
        self,
        ops: List[Dict[str, Any]],
        approved: Dict[str, str],
        max_ops: Optional[int] = None,
    ) -> Dict[str, Any]:
        from sempy_labs.migration._purview_to_fabric._fabric import (
            AUTH_EVENTS,
            describe_auth_event,
        )

        started = time.time()
        summary = self._run(ops, approved, max_ops)
        # Every refused sign-in of this run (refreshed or not): which service refused
        # it, the HTTP status, the code and the next token's lifetime.
        summary["auth_events"] = [
            f"{e['outcome']} (try {e['attempt']}): {describe_auth_event(e)}"
            for e in list(AUTH_EVENTS)
            if e.get("at", 0) >= started
        ]
        return summary

    def _run(
        self,
        ops: List[Dict[str, Any]],
        approved: Dict[str, str],
        max_ops: Optional[int] = None,
    ) -> Dict[str, Any]:
        self.ops = {op["op_id"]: op for op in ops}
        self.decisions = Decisions(self.state)
        summary: Dict[str, Any] = {
            "applied": [],
            "verified": [],
            "drifted": [],
            "unverifiable": [],
            "pending": [],
            "blocked": [],
            "uncertain": [],
            "failed": [],
            "not_approved": [],
            "other_session": [],
            "stopped": None,
            "remaining": False,
            "retry_after": None,
            "last_operation": None,
        }
        writes = 0
        label_queue: List[Dict[str, Any]] = []
        for op in topological(ops):
            superseded = self.task(op.get("supersedes") or "")
            if superseded and superseded.get("status") == contract.APPLIED:
                # The earlier applied change is still verified and reported (AC-31.3).
                present = effect_kept(
                    self.fabric, superseded, self.state.records("tasks")
                )
                summary[
                    {True: "verified", False: "drifted", None: "unverifiable"}[present]
                ].append(superseded["task_id"])
            if not op["included"] and op["op_id"] not in approved:
                continue
            op_id = op["op_id"]
            task = self.task(op_id)
            if task and task.get("status") == contract.APPLIED:
                observed = self.observe(op)
                if observed:
                    summary["verified"].append(op_id)
                elif observed is None:
                    summary["unverifiable"].append(op_id)
                elif replaced_by_own_change(
                    self.fabric, task, self.state.records("tasks")
                ):
                    # Fabric shows this migration's own later change, not an edit.
                    summary["verified"].append(op_id)
                else:
                    # Changed in Fabric after the migration: reported, never rewritten.
                    summary["drifted"].append(op_id)
                continue
            if op_id not in approved:
                if task and task.get("status") == contract.UNCERTAIN:
                    self._reconcile_unapproved(op, summary)
                elif ready_to_approve(op, self.decisions):
                    summary["not_approved"].append(op_id)
                continue
            if self.control.pause_requested:
                summary["stopped"] = "paused"
                summary["remaining"] = True
                break
            if max_ops is not None and writes >= max_ops:
                summary["remaining"] = True
                break
            try:
                lease = self.store.claim(
                    self.migration_id, op_id, self.session_id, self.actor
                )
            except LeaseUnavailableError as exc:
                # Nothing was sent to Fabric: the operation stays pending, as it was,
                # and runs when Execute is run again. The rest would fail the same way.
                technical = getattr(exc, "technical", None)
                if technical:
                    _log.warning("Execution lease of %s: %s", op_id, technical)
                self.record(
                    op,
                    contract.PENDING,
                    f"{exc_text(exc)} Nothing was changed in Fabric; run Execute again. "
                    "If it repeats, check that you can write to the migration state's "
                    "lakehouse.",
                    **({"technical": technical[:2000]} if technical else {}),
                )
                summary["pending"].append(op_id)
                summary["stopped"] = "state_lock"
                summary["remaining"] = True
                break
            if lease.get("owner") != self.session_id:
                summary["other_session"].append(
                    {"op_id": op_id, "actor": lease.get("actor")}
                )
                continue
            queued = False
            try:
                outcome = self._run_claimed(op, approved, summary, label_queue)
                queued = outcome == "queued"
                if outcome == "wrote":
                    writes += 1
            finally:
                if not queued:
                    self.store.release(self.migration_id, op_id, self.session_id)
            if summary["stopped"] in ("throttled", "auth"):
                break
        if label_queue and summary["stopped"] is None:
            self._run_labels(label_queue, summary)
        else:
            for op in label_queue:
                self.store.release(self.migration_id, op["op_id"], self.session_id)
        return summary

    def _refresh_task(self, op_id: str) -> Optional[Dict[str, Any]]:
        """Re-read a task from the store under its lease; adopt a newer revision."""

        stored = self.store.latest_record(self.migration_id, "tasks", op_id)
        if stored is not None:
            self.state.merge_from({"tasks": [stored]})
        return self.task(op_id)

    def _reconcile_unapproved(self, op, summary) -> None:
        """Reconcile an uncertain task under its lease without approving a retry."""

        op_id = op["op_id"]
        try:
            lease = self.store.claim(
                self.migration_id, op_id, self.session_id, self.actor
            )
        except LeaseUnavailableError:
            summary["uncertain"].append(op_id)
            return
        if lease.get("owner") != self.session_id:
            summary["other_session"].append(
                {"op_id": op_id, "actor": lease.get("actor")}
            )
            return
        try:
            task = self._refresh_task(op_id)
            if task and task.get("status") == contract.UNCERTAIN:
                if not self._reconcile(op, task, summary):
                    # Not there: a retry is a new write and needs approval.
                    summary["not_approved"].append(op_id)
        finally:
            self.store.release(self.migration_id, op_id, self.session_id)

    def _reconcile(self, op, task, summary) -> bool:
        """Settle an uncertain earlier attempt by reading Fabric (FR-17).

        Reconciling writes nothing to Fabric, so it needs no approval; only a retry
        does. Returns ``True`` when the task is settled for this run.
        """

        op_id = op["op_id"]
        # A possibly created resource also changes how the plan reads now, so
        # what was actually dispatched is what gets observed.
        dispatched = next(
            (
                o["dispatched"]
                for o in reversed(task.get("outcomes") or [])
                if o.get("dispatched")
            ),
            None,
        )
        target = dict(op, **dispatched) if dispatched else op
        observed = self.observe(target)
        if observed is None:
            self.record(
                op,
                contract.UNCERTAIN,
                "The earlier attempt's outcome still cannot be verified; it needs authorized review. Nothing was retried.",
            )
            summary["uncertain"].append(op_id)
            return True
        if observed:
            self.record(
                op,
                contract.APPLIED,
                "Reconciled: the earlier attempt had succeeded.",
                result=_reconciled_result(target, observed),
            )
            summary["applied"].append(op_id)
            self._mark_reversed(op)
            self.save(op_id)
            return True
        return False

    def _what_changed(self, op: Dict[str, Any], approved_fingerprint: str) -> str:
        """In words, what differs from the approved row of ``op`` (read back from the
        approved plan revision): which part of the change, or its organization. Falls
        back to the generic wording when the approved row cannot be read."""

        generic = "source, destination or plan"
        try:
            from sempy_labs.migration._purview_to_fabric import (
                _plan_storage as plan_storage,
            )
            from sempy_labs.migration._purview_to_fabric._planning import (
                FINGERPRINT_FIELDS,
            )

            plan_id = next(
                a.get("plan_id")
                for a in reversed(self.state.records("approvals"))
                if not a.get("revoked")
                and (a.get("operations") or {}).get(op["op_id"]) == approved_fingerprint
            )
            headers = {p["plan_id"]: p for p in self.state.records("plans")}
            chain = [
                h["plan_id"] for h in plan_storage.chain_of(headers[plan_id], headers)
            ]
            rows = {
                r["plan_id"]: r
                for r in self.store.load_plan_operations(
                    self.state.migration["migration_id"], chain, [op["op_id"]]
                )
            }
            row = next(rows[p] for p in reversed(chain) if p in rows)["operation"]
        except Exception:  # noqa: BLE001 - only the wording is less specific
            return generic
        changed = [
            k
            for k in FINGERPRINT_FIELDS
            if contract.canonical_json(row.get(k)) != contract.canonical_json(op.get(k))
        ]
        _log.warning(
            "Changed since approval: %s differs for %s",
            ",".join(changed) or "nothing comparable",
            op["op_id"],
        )
        words = {
            "source_hashes": "source",
            "depends_on": "prerequisites",
            "kind": "kind of change",
        }
        return ", ".join(words.get(k, k) for k in changed) or generic

    def _run_claimed(self, op, approved, summary, label_queue) -> str:
        """Handle one approved operation while holding its lease."""

        op_id = op["op_id"]
        task = self._refresh_task(op_id)
        if task and task.get("status") == contract.APPLIED:
            # Another session completed it after this session last read the state.
            summary["verified"].append(op_id)
            return "done"
        if task and task.get("status") == contract.UNCERTAIN:
            if self._reconcile(op, task, summary):
                return "done"
        if op["status"] == NOOP:
            self.record(
                op,
                contract.APPLIED,
                "Already in the approved state; nothing to change.",
                result={"id": None, "noop": True},
            )
            summary["verified"].append(op_id)
            return "done"
        approved_key = approval_key(op)
        if approved[op_id] != approved_key and _reuse_of_approved_create(
            op, approved[op_id]
        ):
            # Planned as a create (whoever planned it could not see it), found already
            # in place now: the approved end state, so it is recorded, not written.
            pass
        elif approved[op_id] != approved_key:
            # A change that is now blocked says why (e.g. a connection this identity
            # cannot use), not only that it no longer matches its approval.
            blockers = (
                op.get("blockers") if not ready_to_approve(op, self.decisions) else None
            )
            self.record(
                op,
                contract.BLOCKED,
                ("; ".join(blockers).rstrip(".") + ". " if blockers else "")
                + "Changed since approval ("
                + self._what_changed(op, approved[op_id])
                + "); review and approve again.",
            )
            summary["blocked"].append(op_id)
            return "done"
        # What still blocks a change is why it does not run, before any change to
        # its assignment, wave or priority.
        if not ready_to_approve(op, self.decisions):
            reason = "; ".join(op["blockers"]) or (
                "Kept for later or skipped; reopen this change before running it."
                if op["status"] == READY
                else op["status"]
            )
            self.record(op, contract.BLOCKED, reason)
            summary["blocked"].append(op_id)
            return "done"
        if op_id in self.approved_organizations and self.approved_organizations[
            op_id
        ] != organization_fingerprint(op):
            # Reassigned, moved to another wave or re-prioritized after approval
            # (AC-44.3, AC-52.5, AC-53.5); what the change does is the same.
            self.record(
                op,
                contract.BLOCKED,
                "Its assignment, wave or priority changed since approval; review and "
                "approve again.",
            )
            summary["blocked"].append(op_id)
            return "done"
        waiting = [
            d
            for d in op["depends_on"]
            if (self.task(d) or {}).get("status") != contract.APPLIED
            # An undo prerequisite with nothing left to reverse never runs.
            and not (
                op.get("phase") == "undo"
                and (self.ops.get(d) or {}).get("status") == NOOP
            )
        ]
        if waiting:
            dep = self.task(waiting[0]) or {}
            self.record(
                op,
                contract.BLOCKED,
                f"Waiting for '{(self.ops.get(waiting[0]) or {}).get('title', waiting[0])}' "
                f"({dep.get('status', 'not run')}); its identity is not verified yet.",
            )
            summary["blocked"].append(op_id)
            return "done"
        summary["last_operation"] = op_id
        if op["kind"] == "set_item_label":
            label_queue.append(op)
            return "queued"
        self.record(
            op,
            contract.UNCERTAIN,
            "Dispatching.",
            prior=op.get("before"),
            dispatched=self._dispatched(op),
        )
        self.save(op_id)
        try:
            result = self._with_throttle(lambda: self.dispatch(op))
            self.record(
                op, contract.APPLIED, _applied_detail(result, op), result=result
            )
            summary["applied"].append(op_id)
            self._mark_reversed(op)
        except _Conflict as exc:
            self.record(op, contract.BLOCKED, str(exc))
            summary["blocked"].append(op_id)
        except FabricOperationError as exc:
            self._record_failure(op, exc, summary)
        self.save(op_id)
        return "wrote"

    def _with_throttle(self, fn):
        try:
            return fn()
        except FabricOperationError as exc:
            if (
                exc.kind != "throttled"
                or (exc.retry_after or 0) > self.max_wait_seconds
            ):
                raise
            self.sleep(exc.retry_after or 0)
            return fn()

    def _record_failure(self, op, exc: FabricOperationError, summary) -> None:
        op_id = op["op_id"]
        if exc.kind == "denied":
            cause = (
                " " + exc.detail.split(" (ItemHasProtectedLabel)")[0] + "."
                if "protected sensitivity label" in (exc.detail or "")
                else ""
            )
            self.record(
                op,
                contract.PENDING,
                f"Permission denied ({exc.status}); it stays pending for someone with '{op.get('requires')}'. No other identity is used.{cause}",
            )
            summary["pending"].append(op_id)
        elif exc.kind == "auth":
            # The sign-in failed before anything reached Fabric: it stays pending and
            # a later run picks it up; the rest of this run would fail the same way.
            technical = getattr(exc, "technical", None)
            self.record(
                op,
                contract.PENDING,
                exc.detail,
                **({"technical": technical} if technical else {}),
            )
            summary["pending"].append(op_id)
            summary["stopped"] = "auth"
            summary["auth_diagnosis"] = getattr(exc, "diagnosis", None)
            summary["remaining"] = True
        elif exc.kind == "throttled":
            self.record(
                op,
                contract.PENDING,
                f"Throttled by Fabric; resume after {exc.retry_after:.0f} s. Not marked complete.",
                retry_after=exc.retry_after,
            )
            summary["pending"].append(op_id)
            summary["stopped"] = "throttled"
            summary["remaining"] = True
            summary["retry_after"] = exc.retry_after
        elif exc.kind == "uncertain":
            self.record(
                op,
                contract.UNCERTAIN,
                f"No confirmed response ({exc.detail}); the destination is checked before any retry.",
            )
            summary["uncertain"].append(op_id)
        else:
            self.record(op, contract.FAILED, f"{exc.kind}: {exc.detail}")
            summary["failed"].append(op_id)

    def _run_labels(self, ops: List[Dict[str, Any]], summary) -> None:
        """Assign labels in batches of at most 2,000 items and 25 requests per hour (AC-27.6)."""

        by_label: Dict[str, List[Dict[str, Any]]] = {}
        for op in ops:
            by_label.setdefault(op["after"]["label_id"], []).append(op)
        try:
            for label_id, label_ops in sorted(by_label.items()):
                for start in range(0, len(label_ops), LABEL_BATCH_LIMIT):
                    batch = label_ops[start:][:LABEL_BATCH_LIMIT]
                    now = self.clock()
                    recorded = sorted(
                        float((e.get("properties") or {}).get("epoch") or 0)
                        for e in self.state.records("events", kind="label_request")
                        if now - float((e.get("properties") or {}).get("epoch") or 0)
                        < 3600
                    )
                    self.label_calls[:] = [
                        t for t in self.label_calls if now - t < 3600
                    ]
                    # Recorded events include other sessions' requests; this session's
                    # own requests appear in both lists, so take the larger view.
                    recent = max(recorded, sorted(self.label_calls), key=len)
                    if len(recent) >= LABEL_REQUESTS_PER_HOUR:
                        wait = 3600 - (now - recent[0])
                        for op in batch:
                            self.record(
                                op,
                                contract.PENDING,
                                f"Label requests are limited to {LABEL_REQUESTS_PER_HOUR} per hour; resume after {wait:.0f} s.",
                            )
                            summary["pending"].append(op["op_id"])
                        summary.update(
                            stopped="throttled", remaining=True, retry_after=wait
                        )
                        self.save(batch[0]["op_id"])
                        continue
                    for op in batch:
                        self.record(
                            op,
                            contract.UNCERTAIN,
                            "Dispatching.",
                            prior=op.get("before"),
                            dispatched=self._dispatched(op),
                        )
                    # Persisted, so the hourly limit also holds across sessions (AC-27.6).
                    self.state.put(
                        "events",
                        contract.make_event(
                            self.migration_id,
                            "label_request",
                            self.actor,
                            {"epoch": now, "items": len(batch)},
                        ),
                    )
                    self.save(batch[0]["op_id"])
                    self.label_calls.append(now)
                    items = [
                        {
                            "id": op["destination"]["item_id"],
                            "type": op["destination"]["item_type"],
                        }
                        for op in batch
                    ]
                    try:
                        statuses = self.fabric.set_label(label_id, items)
                    except FabricOperationError as exc:
                        for op in batch:
                            self._record_failure(op, exc, summary)
                        self.save(batch[0]["op_id"])
                        continue
                    for op in batch:
                        status = statuses.get(op["destination"]["item_id"])
                        if status == "Succeeded":
                            self.record(
                                op,
                                contract.APPLIED,
                                "Label assigned.",
                                result={"id": op["destination"]["item_id"]},
                            )
                            summary["applied"].append(op["op_id"])
                        elif status is None:
                            self.record(
                                op,
                                contract.UNCERTAIN,
                                "The service response did not report this item; it is checked before any retry.",
                            )
                            summary["uncertain"].append(op["op_id"])
                        else:
                            self.record(
                                op,
                                contract.FAILED,
                                f"The service reported '{status}' for this item.",
                            )
                            summary["failed"].append(op["op_id"])
                    self.save(batch[0]["op_id"])
        finally:
            for op in ops:
                self.store.release(self.migration_id, op["op_id"], self.session_id)


def _reuse_of_approved_create(op: Dict[str, Any], approved: str) -> bool:
    """Whether ``op`` reuses what already exists where the approved change would have
    created exactly that (same target, same organization): never the other way round,
    so an approval to reuse never becomes a write."""

    from sempy_labs.migration._purview_to_fabric._planning import approval_fingerprint

    kind = str(op.get("kind") or "")
    if not kind.startswith("reuse_") or not op.get("core_fingerprint"):
        return False
    return approval_fingerprint(op, "create_" + kind[6:]) == approved


def exc_text(exc: BaseException) -> str:
    text = exception_text(exc).strip()
    return text if text.endswith(".") else text + "."


def _applied_detail(result: Any, op: Optional[Dict[str, Any]] = None) -> str:
    """What a role grant did: only principals that lacked the role are granted, and undo
    removes only those (AC-97.4). A create that found its target already there says
    it reused it."""

    if isinstance(result, dict):
        if result.get("existing") and op is not None:
            what = {
                "create_domain": "domain",
                "create_workspace": "workspace",
                "create_lakehouse": "lakehouse",
            }.get(op.get("kind"))
            if what:
                name = (op.get("destination") or {}).get("name") or ""
                return (
                    f"Reused existing {what} '{name}': it was already in Fabric, so "
                    "nothing was created, and undo keeps it."
                )
        owned = result.get("owned_principals", result.get("owned_assignments"))
        if owned is not None and not owned:
            return "Already had it; nothing granted."
        total = len(result.get("requested") or [])
        if owned and total > len(owned):
            return (
                f"Granted to {len(owned)}; {total - len(owned)} already had it "
                "and keep it after undo."
            )
    return "Applied."


_STILL_INITIALIZING = (
    "The mirrored database is still initializing in Fabric, so replication was not "
    "started yet. Run Execute again in a few minutes."
)


class _Conflict(Exception):
    """The destination changed since approval; the write is not attempted (AC-12.1, AC-14.3)."""
