"""Undo planning (spec FR-32, FR-34, FR-50).

An undo plan proposes one reverse operation per selected completed change and
classifies each as reversible (``ready``), ``blocked``, ``manual`` cleanup or
``noop`` (nothing to reverse). Only tool-owned changes whose current value
still equals what the migration wrote are reversible; pre-existing resources
that were reused are never deleted, labels are never weakened automatically,
and anything that cannot be verified as safe stays unchanged (FR-34).
Planning only reads Fabric.
"""

from typing import Any, Dict, List, Set

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._effects import applied_target
from sempy_labs.migration._purview_to_fabric._fabric import (
    FabricAdapter,
    FabricOperationError,
    Unverifiable,
)
from sempy_labs.migration._purview_to_fabric._planning import (
    BLOCKED,
    NEEDS_DECISION,
    NOOP,
    READY,
    Decisions,
    _block,
    _op,
    fingerprint,
    split_generation,
    topological,
)

PHASE_UNDO = "undo"
# Reversal is left to a person; the tool never performs it (AC-34.3).
MANUAL = "manual"

NOT_REVERSED = [
    "Purview is only ever read by this tool, so nothing is reversed there.",
    "Capacity consumed, data egress, and any source preparation done outside this tool are not reversed.",
    "Sensitivity labels are never removed or downgraded by undo; review them manually.",
    "Owners, contacts, glossary terms and other preserved metadata were never written to Fabric.",
    "Undo never deletes data at a shortcut's target or in a source database.",
]


def undo_op_id(task_id: str) -> str:
    return f"undo|{task_id}"


class UndoPlanner:
    """Builds the reverse-operation plan for selected completed tasks."""

    def __init__(
        self,
        state: contract.MigrationState,
        fabric: FabricAdapter,
        selection: List[str],
    ):
        self.fabric = fabric
        self.decisions = Decisions(state)
        self.tasks = {t["task_id"]: t for t in state.records("tasks")}
        self.selection = [t for t in dict.fromkeys(selection) if t in self.tasks]
        self.selected: Set[str] = set(self.selection)
        self.unknown = [t for t in selection if t not in self.tasks]
        self._reads: Dict[str, Any] = {}
        # What every applied (or reversed) task changed, for dependency checks.
        self.targets = {
            task_id: target
            for task_id, task in self.tasks.items()
            if task.get("status") in (contract.APPLIED, contract.REVERSED)
            for target in [applied_target(task)]
            if target is not None
        }

    def _read(self, key: str, fn):
        if key not in self._reads:
            try:
                self._reads[key] = (fn(), None)
            except (FabricOperationError, Unverifiable) as exc:
                self._reads[key] = (None, exc)
        return self._reads[key]

    def _domains(self):
        return self._read("domains", self.fabric.list_domains)

    def _tool_tasks(self, kind: str, predicate) -> List[str]:
        return sorted(
            task_id
            for task_id, target in self.targets.items()
            if target["kind"] == kind and predicate(target)
        )

    def _attest(self, op: Dict[str, Any], what: str) -> None:
        record = self.decisions.record(op["op_id"], "attest")
        op["warnings"].append(f"Unverified: {what}.")
        if record is not None and self.decisions.get(op["op_id"], "attest"):
            op["attestation"] = {
                "actor": (record.get("provenance") or {}).get("actor"),
                "at": (record.get("provenance") or {}).get("decided_at"),
            }
        else:
            _block(
                op,
                BLOCKED,
                f"{what[0].upper()}{what[1:]} cannot be verified; an authorized reviewer must "
                "check it and record the review before this reversal can be approved.",
            )

    # -- build ---------------------------------------------------------------------------------
    def build(self) -> Dict[str, Any]:
        ops = [self._plan(task_id) for task_id in self.selection]
        selected_ops = {op["op_id"] for op in ops}
        for op in ops:
            op["depends_on"] = sorted(d for d in op["depends_on"] if d in selected_ops)
            op["fingerprint"] = fingerprint(op)
        ordered = topological(ops)
        return {
            "operations": ordered,
            "selection": list(self.selection),
            "unknown": self.unknown,
            "not_reversed": list(NOT_REVERSED),
            "fingerprint": contract.payload_hash(
                [op["fingerprint"] for op in ordered if op["status"] == READY]
            ),
        }

    def _plan(self, task_id: str) -> Dict[str, Any]:
        task = self.tasks[task_id]
        target = applied_target(task)
        kind = (target or {}).get("kind") or task.get("operation")
        op = _op(
            undo_op_id(task_id),
            "undo",
            PHASE_UNDO,
            f"Undo: {task.get('title') or kind}",
            source_keys=list((task.get("scope") or {}).get("source_keys") or []),
            reverses=task_id,
            disposition="Undo",
            note=None,
        )
        undo_task = self.tasks.get(op["op_id"]) or {}
        if task_id.startswith("undo|"):
            op["status"] = MANUAL
            op["blockers"].append(
                "An undo cannot itself be undone; plan the original change again instead."
            )
            return op
        reversed_already = (
            task.get("status") == contract.REVERSED
            or undo_task.get("status") == contract.APPLIED
        )
        if task.get("status") == contract.UNCERTAIN:
            _block(
                op,
                BLOCKED,
                "Its outcome is uncertain; run Execute so it is reconciled before planning its undo.",
            )
            return op
        if task.get("status") not in (contract.APPLIED, contract.REVERSED):
            op["status"] = NOOP
            op["note"] = (
                f"Nothing was applied ({task.get('status')}); nothing to reverse."
            )
            return op
        if target is None:
            op["status"] = NOOP if reversed_already else MANUAL
            if not reversed_already:
                op["blockers"].append(
                    "What this change wrote was not recorded; review and reverse it manually if needed."
                )
            return op
        if (target["result"] or {}).get("noop"):
            op["status"] = NOOP
            op["note"] = "The migration found it already in place and changed nothing."
            return op
        planner = getattr(self, f"_undo_{kind}", None)
        if planner is None:
            op["status"] = MANUAL
            op["blockers"].append(
                MANUAL_CLEANUP.get(kind)
                or f"No automatic reversal exists for '{kind}'."
            )
            return op
        planner(op, target)
        if reversed_already and op["status"] != MANUAL:
            # Repeating an undo that already succeeded changes nothing (AC-33.4).
            op.update(status=NOOP, blockers=[], warnings=[], depends_on=[])
            op["note"] = "Already reversed; nothing more is changed."
        return op

    # -- definitions ----------------------------------------------------------------------------
    def _keep(self, op: Dict[str, Any], what: str) -> None:
        op["kind"] = "keep"
        op["status"] = NOOP
        op["note"] = (
            f"The {what} existed before the migration and was only reused; undo never deletes it."
        )

    def _undo_reuse_domain(self, op, target) -> None:
        self._keep(op, "domain")
        op["destination_label"] = target["destination"].get("name")

    def _undo_reuse_tag(self, op, target) -> None:
        self._keep(op, "tag")
        op["destination_label"] = target["destination"].get("name")

    def _undo_create_domain(self, op, target) -> None:
        if (target.get("result") or {}).get("existing"):
            # The domain was already in Fabric when the change ran; it was adopted,
            # not created, so undo never deletes it.
            self._keep(op, "domain")
            op["destination_label"] = target["destination"].get("name")
            return
        domain_id = target["destination"]["domain_id"]
        created_name = target["destination"].get("name")
        op.update(
            kind="delete_domain",
            destination={"domain_id": domain_id},
            destination_label=f"Domain '{created_name}' ({domain_id})",
            requires="Fabric administrator",
        )
        domains, error = self._domains()
        if error is not None:
            _block(
                op,
                BLOCKED,
                "Fabric domains cannot be read, so its dependencies are unknown; it is not deleted.",
            )
            return
        current = next((d for d in domains if d["id"] == domain_id), None)
        if current is None:
            op["status"] = NOOP
            op["note"] = "The domain no longer exists; nothing to delete."
            return
        op["before"] = {
            "name": current.get("displayName"),
            "description": current.get("description") or "",
        }
        created_description = (target["after"] or {}).get("description") or ""
        if (op["before"]["name"], op["before"]["description"]) != (
            created_name,
            created_description,
        ):
            _block(
                op,
                BLOCKED,
                "The domain was renamed or its description changed after the migration created "
                "it; it is kept (manual cleanup).",
            )
        # Dependants the migration itself created in this domain. They come from
        # history, so the dependencies stay stable while the undo progresses.
        related = {
            "create_domain": lambda t: t["destination"].get("parent") == domain_id,
            "assign_workspace_domain": lambda t: t["destination"].get("domain")
            == domain_id,
            "create_tag": lambda t: (t["destination"].get("scope") or {}).get(
                "domainId"
            )
            == domain_id,
            # Domain settings granted by the migration are removed first.
            "assign_domain_role": lambda t: t["destination"].get("domain") == domain_id,
        }
        deps = {
            undo_op_id(task_id)
            for kind, predicate in related.items()
            for task_id in self._tool_tasks(kind, predicate)
            if task_id in self.selected
        }

        def covered(kind, predicate, result_id) -> bool:
            return any(
                (self.targets[task_id]["result"] or {}).get("id") == result_id
                and task_id in self.selected
                for task_id in self._tool_tasks(kind, predicate)
            )

        for child in [d for d in domains if d.get("parentDomainId") == domain_id]:
            if not covered(
                "create_domain",
                lambda t: t["destination"].get("parent") == domain_id,
                child["id"],
            ):
                _block(
                    op,
                    BLOCKED,
                    f"Subdomain '{child.get('displayName')}' is not part of this undo; deleting "
                    "the domain is blocked.",
                )
        workspaces, ws_error = self._read(
            f"domain_ws|{domain_id}",
            lambda: self.fabric.list_domain_workspaces(domain_id),
        )
        if ws_error is not None:
            _block(
                op,
                BLOCKED,
                "The domain's workspaces cannot be read, so its dependencies are unknown; it is not deleted.",
            )
        for workspace_id in workspaces or []:
            if not covered(
                "assign_workspace_domain",
                lambda t: t["destination"].get("domain") == domain_id,
                workspace_id,
            ):
                _block(
                    op,
                    BLOCKED,
                    f"Workspace {workspace_id} is assigned to the domain and its assignment is not "
                    "part of this undo; deleting the domain is blocked.",
                )
        tags, tags_error = self._read("tags", self.fabric.list_tags)
        if tags_error is not None:
            _block(
                op,
                BLOCKED,
                "Fabric tags cannot be read, so domain tags are unknown; it is not deleted.",
            )
        for tag in tags or []:
            if (tag.get("scope") or {}).get("domainId") != domain_id:
                continue
            if not covered(
                "create_tag",
                lambda t: (t["destination"].get("scope") or {}).get("domainId")
                == domain_id,
                tag["id"],
            ):
                _block(
                    op,
                    BLOCKED,
                    f"Domain tag '{tag.get('displayName')}' belongs to the domain and is not part "
                    "of this undo; deleting the domain is blocked.",
                )
        op["depends_on"] = sorted(deps)
        label, label_error = self._read(
            f"default_label|{domain_id}",
            lambda: self.fabric.get_domain_default_label(domain_id),
        )
        if label_error is None and label:
            _block(
                op,
                BLOCKED,
                "A default sensitivity label was set on the domain after it was created; it is kept.",
            )
        unverified = []
        roles, roles_error = self._read(
            f"domain_roles|{domain_id}",
            lambda: self.fabric.list_domain_role_assignments(domain_id),
        )
        result = target.get("result") or {}
        if roles_error is not None or "roles_at_create" not in result:
            if roles_error is not None or roles:
                # Unreadable, or created by an earlier release that did not record
                # the roles the domain started with.
                unverified.append("domain roles")
        else:
            removed = {
                _role_key(self.targets[t]["destination"].get("role"), p.get("id"))
                for t in self._tool_tasks(
                    "assign_domain_role",
                    lambda t: t["destination"].get("domain") == domain_id,
                )
                if t in self.selected
                for p in (self.targets[t].get("result") or {}).get("owned_principals")
                or []
            }

            def keys(values):
                return {_role_key(*str(v).split("|", 1)) for v in values or []}

            added = sorted(keys(roles) - keys(result["roles_at_create"]) - removed)
            if added:
                _block(
                    op,
                    BLOCKED,
                    f"{len(added)} domain role assignment(s) were added after the "
                    "migration created the domain and are not part of this undo; it is "
                    "kept (manual cleanup).",
                )
        if label_error is not None:
            unverified.append("default sensitivity label")
        if self._tool_tasks(
            "set_domain_certifiers",
            lambda t: t["destination"].get("domain") == domain_id,
        ):
            unverified.append("certifiers set in the Fabric admin portal")
        if unverified:
            self._attest(
                op,
                "settings added to the domain after it was created ("
                + ", ".join(unverified)
                + ")",
            )
        op["irreversible"].append(
            "Deleting a domain cannot be undone; a recreated domain gets a new identity."
        )

    def _undo_set_domain_description(self, op, target) -> None:
        domain_id = target["destination"].get("domain")
        prior = target["prior"] if isinstance(target["prior"], str) else ""
        op.update(
            kind="restore_domain_description",
            destination={"domain": domain_id},
            destination_label=f"Domain {domain_id}",
            requires="Fabric administrator or domain administrator",
        )
        domains, error = self._domains()
        if error is not None:
            _block(op, BLOCKED, "Fabric domains cannot be read; nothing is restored.")
            return
        current = next((d for d in domains if d["id"] == domain_id), None)
        if current is None:
            op["status"] = NOOP
            op["note"] = "The domain no longer exists; nothing to restore."
            return
        self._restore_value(
            op, current.get("description") or "", target["after"] or "", prior
        )

    def _undo_assign_domain_role(self, op, target) -> None:
        dest = target["destination"]
        owned = (target.get("result") or {}).get("owned_principals")
        op.update(
            kind="remove_domain_role",
            destination={
                "domain": dest.get("domain"),
                "role": dest.get("role"),
                "principals": owned or [],
            },
            destination_label=f"Domain {dest.get('domain')}",
            requires="Fabric administrator",
        )
        if owned is None:
            _block(
                op,
                BLOCKED,
                "No receipt proves which principals this tool added; existing access is kept. Review manually.",
            )
        elif not owned:
            op["status"] = NOOP
            op["note"] = "The tool added no principals; existing access is kept."
        else:
            op["warnings"].append(
                "Removes only newly added principals recorded in this tool's grant receipt; pre-existing access is kept."
            )

    def _undo_assign_workspace_role(self, op, target) -> None:
        dest = target["destination"]
        owned = (target.get("result") or {}).get("owned_assignments")
        op.update(
            kind="remove_workspace_role",
            destination={
                "workspace_id": dest.get("workspace_id"),
                "assignment": owned[0] if owned and len(owned) == 1 else {},
            },
            destination_label=dest.get("workspace_id"),
            requires="Workspace Admin",
        )
        if owned is None or len(owned) > 1:
            _block(
                op,
                BLOCKED,
                "No unambiguous grant receipt exists; existing access is kept. Review manually.",
            )
            return
        if not owned:
            op["status"] = NOOP
            op["note"] = "This tool added no workspace assignment."
            return
        rows, error = self._read(
            "workspace_roles|" + dest["workspace_id"],
            lambda: self.fabric.list_workspace_principals(dest["workspace_id"]),
        )
        if error is not None:
            _block(
                op, BLOCKED, "Existing workspace roles cannot be read; access is kept."
            )
            return
        current = next(
            (r for r in rows if r.get("assignment_id") == owned[0]["assignment_id"]),
            None,
        )
        if current is None:
            op["status"] = NOOP
        elif (current.get("object_id"), current.get("role")) != (
            owned[0]["object_id"],
            owned[0]["role"],
        ):
            _block(
                op,
                BLOCKED,
                "This assignment now has a different principal or role; it is kept.",
            )

    def _undo_set_domain_default_label(self, op, target) -> None:
        dest = target["destination"]
        prior = (target.get("prior") or {}).get("label_id")
        op.update(
            kind="restore_domain_default_label",
            destination={"domain": dest.get("domain")},
            destination_label=f"Domain {dest.get('domain')}",
            before={"label_id": (target.get("after") or {}).get("label_id")},
            after={"label_id": prior},
            requires="Fabric administrator",
        )

    def _restore_value(self, op, current: str, written: str, prior: str) -> None:
        op["before"], op["after"] = current, prior
        if current == prior:
            op["status"] = NOOP
            op["note"] = "The earlier value is already in place."
        elif current != written:
            _block(
                op,
                BLOCKED,
                "It was changed after the migration wrote it; that later change is kept (manual cleanup).",
            )

    # -- associations ---------------------------------------------------------------------------
    def _undo_set_item_description(self, op, target) -> None:
        dest = target["destination"]
        prior = target["prior"] if isinstance(target["prior"], str) else ""
        op.update(
            kind="restore_item_description",
            destination={
                "workspace_id": dest["workspace_id"],
                "item_id": dest["item_id"],
            },
            requires="Contributor (write) permission on the item",
        )
        item, error = self._read(
            f"item|{dest['item_id']}",
            lambda: self.fabric.get_item(dest["workspace_id"], dest["item_id"]),
        )
        if error is not None:
            _block(op, BLOCKED, "The item cannot be read; nothing is restored.")
            return
        if item is None:
            op["status"] = NOOP
            op["note"] = "The item no longer exists; nothing to restore."
            return
        op["destination_label"] = f"{item.get('type')} '{item.get('displayName')}'"
        self._restore_value(
            op, item.get("description") or "", target["after"] or "", prior
        )

    def _undo_assign_workspace_domain(self, op, target) -> None:
        workspace_id = target["destination"]["workspace_id"]
        applied = target["destination"].get("domain")
        name = self.fabric.workspace_name(workspace_id)
        op.update(
            kind="restore_workspace_domain",
            destination={"workspace_id": workspace_id},
            destination_label=(
                f"Workspace '{name}'" if name else f"Workspace {workspace_id}"
            ),
            requires="Fabric administrator or administrator of both domains",
        )
        if not isinstance(target["prior"], dict):
            op["status"] = MANUAL
            op["blockers"].append(
                "The workspace's earlier domain was not recorded; restore it manually if needed."
            )
            return
        prior = target["prior"].get("domain_id")
        current, error = self._read(
            f"ws_domain|{workspace_id}",
            lambda: self.fabric.get_workspace_domain(workspace_id),
        )
        if error is not None:
            _block(
                op,
                BLOCKED,
                "The workspace's current domain cannot be read; it is kept.",
            )
            return
        op["before"], op["after"] = {"domain_id": current}, {"domain_id": prior}
        if (current or None) == (prior or None):
            op["status"] = NOOP
            op["note"] = "The workspace is already in its earlier domain."
            return
        if current != applied:
            _block(
                op,
                BLOCKED,
                "The workspace was moved after the migration assigned it; that later change is kept.",
            )
            return
        domains, domains_error = self._domains()
        parents = {d["id"]: d.get("parentDomainId") for d in domains or []}
        if prior and domains_error is None and prior not in parents:
            _block(op, BLOCKED, "Its earlier domain no longer exists; it is kept.")
            return
        # AC-34.5: moving back must not silently change default labels or strand domain tags.
        items, items_error = self._read(
            f"ws_items|{workspace_id}",
            lambda: self.fabric.list_workspace_items(workspace_id),
        )
        tags, tags_error = self._read("tags", self.fabric.list_tags)
        if (
            items_error is not None
            or tags_error is not None
            or domains_error is not None
        ):
            _block(
                op,
                BLOCKED,
                "The domain tags on the workspace's items cannot be checked; the assignment is kept "
                "(manual review).",
            )
        else:

            def lineage(domain_id):
                found: Set[str] = set()
                while domain_id and domain_id not in found:
                    found.add(domain_id)
                    domain_id = parents.get(domain_id)
                return found

            available = lineage(prior)
            scopes = {t["id"]: (t.get("scope") or {}) for t in tags}
            # Tags the selected undo removes first do not count; that removal runs first.
            removed: Dict[str, Set[str]] = {}
            for task_id in self._tool_tasks(
                "apply_item_tags",
                lambda t: t["destination"].get("workspace_id") == workspace_id,
            ):
                if task_id in self.selected:
                    target_item = self.targets[task_id]
                    removed.setdefault(
                        target_item["destination"].get("item_id"), set()
                    ).update((target_item["result"] or {}).get("applied_tags") or [])
                    op["depends_on"].append(undo_op_id(task_id))
            stranded = sorted(
                {
                    str(tag.get("displayName") or tag.get("id"))
                    for item in items
                    for tag in item.get("tags") or []
                    if (scopes.get(tag.get("id")) or {}).get("type") == "Domain"
                    and scopes[tag["id"]].get("domainId") not in available
                    and tag.get("id") not in removed.get(item.get("id"), set())
                }
            )
            if stranded:
                _block(
                    op,
                    BLOCKED,
                    "Domain tags on its items could not be reapplied after moving back ("
                    + ", ".join(stranded)
                    + "); the assignment is kept (manual review).",
                )
        labels = []
        for domain_id in (applied, prior):
            if not domain_id:
                labels.append((None, None))
                continue
            labels.append(
                self._read(
                    f"default_label|{domain_id}",
                    lambda d=domain_id: self.fabric.get_domain_default_label(d),
                )
            )
        if any(err is not None for _, err in labels):
            self._attest(op, "the effect on default sensitivity labels")
        elif labels[0][0] != labels[1][0]:
            _block(
                op,
                BLOCKED,
                "Moving back changes the default sensitivity label that applies to its items; "
                "the assignment is kept (manual review).",
            )

    def _undo_create_tag(self, op, target) -> None:
        tag_id = target["destination"]["tag_id"]
        created_name = target["destination"].get("name")
        op.update(
            kind="delete_tag",
            destination={"tag_id": tag_id},
            destination_label=f"Tag '{created_name}' ({tag_id})",
            requires="Fabric administrator (tenant tags) or domain administrator (domain tags)",
        )
        tags, error = self._read("tags", self.fabric.list_tags)
        if error is not None:
            _block(op, BLOCKED, "Fabric tags cannot be read; the tag is kept.")
            return
        current = next((t for t in tags if t["id"] == tag_id), None)
        if current is None:
            op["status"] = NOOP
            op["note"] = "The tag no longer exists; nothing to delete."
            return
        op["before"] = {"name": current.get("displayName")}
        if current.get("displayName") != created_name:
            _block(
                op,
                BLOCKED,
                "The tag was renamed after the migration created it; it is kept (manual cleanup).",
            )
        uses, uses_error = self._read(
            f"tag_uses|{tag_id}", lambda: self.fabric.list_tag_assignments([tag_id])
        )
        if uses_error is not None:
            _block(
                op,
                BLOCKED,
                f"Whether the tag is used elsewhere cannot be established ({uses_error}), so it "
                "is kept. Check its use in Fabric and delete it manually if it is unused (AC-50.3).",
            )
            return
        removers = {
            self.targets[task_id]["destination"].get("item_id"): task_id
            for task_id in self._tool_tasks(
                "apply_item_tags",
                lambda t: tag_id in ((t["result"] or {}).get("applied_tags") or []),
            )
            if task_id in self.selected
        }
        for use in (uses or {}).get(tag_id) or []:
            if use["item_id"] not in removers:
                _block(
                    op,
                    BLOCKED,
                    f"The tag is also applied to '{use.get('name') or use['item_id']}' outside the "
                    "selected operations; the tag definition is kept.",
                )
        op["depends_on"] = sorted(undo_op_id(t) for t in removers.values())

    def _undo_apply_item_tags(self, op, target) -> None:
        dest = target["destination"]
        result = target["result"] or {}
        added = sorted(result.get("applied_tags") or [])
        op.update(
            kind="remove_item_tags",
            destination={
                "workspace_id": dest["workspace_id"],
                "item_id": dest["item_id"],
                "item_type": dest.get("item_type"),
                "tags": added,
            },
            requires="Contributor (write) permission on the item",
        )
        if "applied_tags" not in result and not result.get("noop"):
            # Which tags this migration added is not recorded: nothing is removed.
            _block(
                op,
                BLOCKED,
                "Which tags the migration added here is not recorded, so none are removed. "
                "Review the item's tags in Fabric and remove the migration's tags manually.",
            )
            return
        if not added:
            op["status"] = NOOP
            op["note"] = (
                "The migration added no tags here; existing tags are never removed."
            )
            return
        item, error = self._read(
            f"item|{dest['item_id']}",
            lambda: self.fabric.get_item(dest["workspace_id"], dest["item_id"]),
        )
        if error is not None or (item is not None and "tags" not in item):
            _block(op, BLOCKED, "The item's tags cannot be read; they are kept.")
            return
        if item is None:
            op["status"] = NOOP
            op["note"] = "The item no longer exists; nothing to remove."
            return
        op["destination_label"] = f"{item.get('type')} '{item.get('displayName')}'"
        current = sorted(t.get("id") for t in item.get("tags") or [])
        present = set(added) & set(current)
        op["before"] = {"tag_ids": current}
        op["after"] = {"tag_ids": sorted(set(current) - set(added))}
        if not present:
            op["status"] = NOOP
            op["note"] = "The tags the migration added are no longer on the item."
        elif present != set(added):
            _block(
                op,
                BLOCKED,
                "The item's tags were changed after the migration; its assignments are kept (manual review).",
            )

    def _undo_set_item_label(self, op, target) -> None:
        prior = (
            (target["prior"] or {}).get("label_id")
            if isinstance(target["prior"], dict)
            else None
        )
        op.update(kind="manual_label", status=MANUAL)
        op["destination"] = {
            k: target["destination"].get(k) for k in ("workspace_id", "item_id")
        }
        item, _ = self._read(
            f"item|{op['destination']['item_id']}",
            lambda: self.fabric.get_item(
                op["destination"]["workspace_id"], op["destination"]["item_id"]
            ),
        )
        if item:
            op["destination_label"] = f"{item.get('type')} '{item.get('displayName')}'"
        op["blockers"].append(
            "Sensitivity labels are never removed or downgraded automatically. "
            + (
                f"The earlier label was {prior}; "
                if prior
                else "The item had no label before; "
            )
            + "review it and change it manually if appropriate."
        )

    # -- data landing (AC-33.2, AC-33.3, NFR-06) ---------------------------------------------------
    def _undo_reuse_mirror(self, op, target) -> None:
        self._keep(op, "mirrored database")

    def _undo_reuse_shortcut(self, op, target) -> None:
        self._keep(op, "shortcut")

    def _undo_update_mirror_tables(self, op, target) -> None:
        op.update(kind="manual_mirror_tables", status=MANUAL)
        op["blockers"].append(
            "Restore the mirror's earlier table selection manually if needed; tables are "
            "never added to or removed from replication automatically by undo."
        )

    def _mirror_status(self, workspace_id, item_id):
        return self._read(
            f"mirror_status|{item_id}",
            lambda: self.fabric.get_mirroring_status(workspace_id, item_id),
        )

    def _undo_start_mirror(self, op, target) -> None:
        from sempy_labs.migration._purview_to_fabric._landing import RUNNING_STATES

        workspace_id = target["destination"]["workspace_id"]
        item_id = target["destination"].get("item")
        op.update(
            kind="stop_mirror",
            destination={"workspace_id": workspace_id, "item_id": item_id},
            destination_label=f"Mirrored database {item_id}",
            requires="Contributor on the mirror's workspace",
            after={"replication": "stopped"},
        )
        status, error = self._mirror_status(workspace_id, item_id)
        if error is not None:
            _block(
                op, BLOCKED, "Replication status cannot be read; nothing is stopped."
            )
            return
        op["before"] = {"replication": (status or {}).get("status")}
        if (status or {}).get("status") not in RUNNING_STATES:
            op["status"] = NOOP
            op["note"] = "Replication is not running; nothing to stop."
            return
        op["irreversible"].append(
            "Stopping replication leaves the mirrored copy in place but it no longer updates."
        )

    def _undo_create_mirror(self, op, target) -> None:
        from sempy_labs.migration._purview_to_fabric._landing import RUNNING_STATES

        workspace_id = target["destination"]["workspace_id"]
        item_id = target["destination"]["item_id"]
        op.update(
            kind="delete_mirror",
            destination={"workspace_id": workspace_id, "item_id": item_id},
            destination_label=f"Mirrored database '{target['destination'].get('name')}'",
            requires="Contributor on the mirror's workspace",
        )
        item, error = self._read(
            f"item|{item_id}", lambda: self.fabric.get_item(workspace_id, item_id)
        )
        if error is not None:
            _block(op, BLOCKED, "The mirror cannot be read; it is not deleted.")
            return
        if item is None:
            op["status"] = NOOP
            op["note"] = "The mirror no longer exists; nothing to delete."
            return
        op["before"] = {"item": item.get("displayName")}
        # Replication must be stopped first, by a selected undo or beforehand (AC-33.3).
        starters = self._tool_tasks(
            "start_mirror", lambda t: t["destination"].get("item") == item_id
        )
        op["depends_on"] = sorted(undo_op_id(t) for t in starters if t in self.selected)
        status, status_error = self._mirror_status(workspace_id, item_id)
        if status_error is not None:
            _block(
                op, BLOCKED, "Replication status cannot be read; the mirror is kept."
            )
        elif (status or {}).get("status") in RUNNING_STATES and not op["depends_on"]:
            _block(
                op,
                BLOCKED,
                "Replication is running; select its 'Start replication' change for undo too, "
                "or stop it first.",
            )
        op["choices"] = [
            {"value": "keep", "label": "Keep the replicated data"},
            {
                "value": "delete",
                "label": "Delete the mirror and its replicated data copy",
            },
        ]
        consent = self.decisions.get(op["op_id"], "delete_data")
        op["choice"], op["choice_aspect"] = consent or "keep", "delete_data"
        if consent != "delete":
            _block(
                op,
                NEEDS_DECISION,
                "Deleting the mirror deletes its replicated data copy in OneLake; confirm that "
                "data-copy deletion explicitly.",
            )
        self._attest(
            op, "whether other items, reports or people use the mirrored database"
        )
        op["irreversible"].append(
            "Deletes the replicated copy and anything the migration set on the item. The "
            "source database and its preparation (change capture, users, gateway) are not touched."
        )

    def _undo_create_shortcut(self, op, target) -> None:
        from sempy_labs.migration._purview_to_fabric._landing import same_target

        dest = dict(target["destination"])
        op.update(
            kind="delete_shortcut",
            destination={
                k: dest.get(k)
                for k in ("workspace_id", "lakehouse_id", "path", "name", "target")
            },
            destination_label=f"{dest.get('path')}/{dest.get('name')} in lakehouse {dest.get('lakehouse_id')}",
            requires="Contributor on the lakehouse",
            note="Removes only the shortcut object; files and tables at its target are never touched.",
        )
        # The lakehouse by its name, not its ID (training findings).
        lakehouse, _ = self._read(
            f"item|{dest.get('lakehouse_id')}",
            lambda: self.fabric.get_item(dest["workspace_id"], dest["lakehouse_id"]),
        )
        if isinstance(lakehouse, dict) and lakehouse.get("displayName"):
            op["destination_label"] = (
                f"{dest.get('path')}/{dest.get('name')} in lakehouse "
                f"'{lakehouse['displayName']}'"
            )
        if dest.get("overwrite"):
            op["status"] = MANUAL
            op["blockers"].append(
                "This shortcut replaced an existing one; restore the earlier target manually."
            )
            return
        if (target.get("result") or {}).get("existing"):
            # The shortcut was already there when the migration ran; it is never removed (NFR-06).
            op.update(kind="keep", status=NOOP)
            op["note"] = "The shortcut existed before the migration; it is kept."
            return
        existing, error = self._read(
            f"shortcut|{dest['path']}/{dest['name']}",
            lambda: self.fabric.get_shortcut(
                dest["workspace_id"], dest["lakehouse_id"], dest["path"], dest["name"]
            ),
        )
        if error is not None:
            _block(op, BLOCKED, "The shortcut cannot be read; it is kept.")
            return
        if existing is None:
            op["status"] = NOOP
            op["note"] = "The shortcut no longer exists; nothing to remove."
            return
        op["before"] = {"shortcut": f"{dest['path']}/{dest['name']}"}
        if not same_target(existing.get("target"), dest.get("target")):
            _block(
                op,
                BLOCKED,
                "The shortcut was changed to point elsewhere after the migration; it is kept.",
            )
            return
        self._attest(op, "whether anything reads data through this shortcut")


# Containers this migration created are never deleted by it: what else lands in them is
# unknown. Results and the Undo plan show these steps as manual cleanup.
MANUAL_CLEANUP = {
    "create_workspace": "Manual cleanup: this tool never deletes a workspace. If it is no "
    "longer needed, check that nothing else uses it, then in Fabric open the workspace "
    "settings and select Remove this workspace.",
    "create_lakehouse": "Manual cleanup: this tool never deletes a lakehouse. If it is no "
    "longer needed, check that no shortcut, mirror or report uses it, then in Fabric "
    "select the lakehouse's ... menu in its workspace and choose Delete.",
}


def undo_candidates(state: contract.MigrationState) -> List[Dict[str, Any]]:
    """Completed (or already reversed) operations that can be selected for undo."""

    latest: Dict[str, Dict[str, Any]] = {}
    for task in state.records("tasks"):
        if task["task_id"].startswith("undo|"):
            continue
        base, generation = split_generation(task["task_id"])
        if (
            base not in latest
            or generation > split_generation(latest[base]["task_id"])[1]
        ):
            latest[base] = task
    return sorted(
        (
            t
            for t in latest.values()
            if t.get("status") in (contract.APPLIED, contract.REVERSED)
            and not (t.get("result") or {}).get("noop")
        ),
        key=lambda t: t["task_id"],
    )


def _role_key(role: Any, principal: Any) -> str:
    """A domain role assignment comparable across APIs: bulk assign names the role
    ``Admins``, List Role Assignments ``Admin``."""

    return f"{str(role or '').casefold().rstrip('s')}|{str(principal or '').casefold()}"
