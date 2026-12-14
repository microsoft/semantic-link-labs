"""Incremental re-planning after decisions that are provably local.

A full plan reads the inventory, matches assets, reads the destination and plans
every operation; on a large estate that takes minutes. Most decisions recorded while
triaging (assignee, wave, priority, review status, include or exclude) change only a
few fields that planning derives at its very end. This module re-derives exactly
those fields from the last full plan:

* organization (assignment, wave, priority and the approval fingerprint that covers
  them) is recomputed for every operation from the current decisions;
* ``included`` is updated for operations whose include decision changed, and the
  dependency propagation and the steps after it (permissions, source availability,
  changes in Fabric) are replayed for every operation from the state they had before
  propagation.

Anything else (a changed decision another planning step reads, a new inventory,
another task outcome, a conflict appearing or resolving, an operation whose
``included`` other planning reads, an old destination read) is not local, and the
caller plans in full. The result equals a full re-plan over the same destination
reads; ``tests/purview_to_fabric/test_incremental.py`` checks that for every kind of
change.
"""

from sempy_labs.migration._purview_to_fabric._timings import timed as _timed
import pickle
import time
from typing import Any, Dict, List, Optional, Set, Tuple

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._planning import (
    DONE,
    NOOP,
    Decisions,
    fingerprint,
    plan_fingerprint,
    propagate_dependencies,
    set_fingerprint,
)

# Decision aspects no planning step reads (a conflict on them is still checked).
NO_PLAN_EFFECT = frozenset(
    {
        "review",
        "rule",
        "view",
        "visit",
        "preflight",
        "auth",
        "evidence",
        "defer",
        "policy",
        "policy_exception",
        # Receipts of connections created from the notebook (Undo reads them).
        "connection_receipt",
    }
)
# The policy and the person's exceptions to it: planning does not read them, but the
# plan's policy outcomes (and so what a held plan shows) do.
POLICY_ASPECTS = frozenset({"policy", "policy_exception"})
# Aspects planning reads only to organize operations (fields and fingerprint).
ORGANIZATION = frozenset({"assign", "wave", "priority", "bind"})
INCLUDE = "include"
# Decisions on one shortcut that only that shortcut's planning reads.
SHORTCUT_ASPECTS = frozenset(
    {
        "connection",
        "representation",
        "value",
        "storage_path",
        "workspace",
        "lakehouse",
        "overwrite",
    }
)
# Decisions on one mirror that only that mirror's planning reads.
MIRROR_ASPECTS = frozenset(
    {"connection", "value", "workspace", "tables", "scope", "reuse"}
)
MAX_LOCAL_REBUILD = 10000
# The destination is re-read by a full plan; an incremental plan reuses the reads of
# the last full plan for at most this long.
MAX_AGE_SECONDS = 30 * 60


class NotLocal(Exception):
    """The change needs a full re-plan."""


def tasks_key(state: contract.MigrationState) -> str:
    return contract.payload_hash(
        sorted(
            [t["task_id"], t.get("revision"), t.get("status")]
            for t in state.records("tasks")
        )
    )


def task_index(state: contract.MigrationState) -> Dict[str, Tuple[Any, Any]]:
    """``{task_id: (revision, status)}``: which task records an outcome changed."""

    return {
        t["task_id"]: (t.get("revision"), t.get("status"))
        for t in state.records("tasks")
    }


def destination_key(state: contract.MigrationState) -> str:
    return contract.payload_hash((state.migration or {}).get("destination"))


def _decision_index(decisions: Decisions) -> Dict[Tuple[str, str], str]:
    return {key: record["decision_id"] for key, record in decisions._latest.items()}


def _conflict_index(decisions: Decisions) -> Dict[Tuple[str, str], List[str]]:
    return {
        key: sorted(r["decision_id"] for r in group)
        for key, group in decisions.conflicts.items()
    }


class PlanCache:
    """What an incremental plan starts from: the last full (or patched) plan."""

    def __init__(
        self,
        planner: Any,
        operations: List[Dict[str, Any]],
        deferred: List[Dict[str, Any]],
        matches: List[Dict[str, Any]],
        aliases: Dict[str, str],
        presence: Dict[str, Optional[bool]],
        state: contract.MigrationState,
        snapshot_id: str,
    ):
        self.planner = planner
        self.blob = pickle.dumps(operations, protocol=pickle.HIGHEST_PROTOCOL)
        self.deferred = deferred
        self.matches = matches
        self.aliases = dict(aliases)
        self.presence = dict(presence)
        self.snapshot_id = snapshot_id
        self.tasks_key = tasks_key(state)
        self.task_index = task_index(state)
        self.destination_key = destination_key(state)
        self.decisions = _decision_index(planner.decisions)
        self.conflicts = _conflict_index(planner.decisions)
        self.built_at = time.monotonic()

    def operations(self) -> List[Dict[str, Any]]:
        """A private copy of the cached operations."""

        return pickle.loads(self.blob)

    def valid_for(self, state: contract.MigrationState) -> bool:
        snapshot = state.latest_snapshot()
        return (
            snapshot is not None
            and snapshot["snapshot_id"] == self.snapshot_id
            and time.monotonic() - self.built_at <= MAX_AGE_SECONDS
            and tasks_key(state) == self.tasks_key
            and destination_key(state) == self.destination_key
        )


def changed_keys(cache: PlanCache, decisions: Decisions) -> Set[Tuple[str, str]]:
    now = _decision_index(decisions)
    return {
        key
        for key in set(now) | set(cache.decisions)
        if now.get(key) != cache.decisions.get(key)
    }


@_timed("plan.incremental")
def patch(
    cache: PlanCache,
    state: contract.MigrationState,
    post_steps: Any,
) -> Tuple[List[Dict[str, Any]], str]:
    """The plan's operations after the decisions recorded since ``cache``.

    ``post_steps(operations, presence)`` runs the planning steps after dependency
    propagation (permissions, source availability, changes in Fabric with the cached
    ``presence``). Raises :class:`NotLocal` when a full re-plan is needed.
    """

    if not cache.valid_for(state):
        raise NotLocal("the inventory, tasks, destination or reads changed")
    planner = cache.planner
    if any(op.get("access_mapping") for op in planner.ops):
        # Access depends on cross-scope role membership and resolved landing
        # workspaces; never retain an old grant through a local-only re-plan.
        raise NotLocal(
            "governance access requires a fresh permission and membership plan"
        )
    decisions = Decisions(state, cache.aliases)
    if _conflict_index(decisions) != cache.conflicts:
        raise NotLocal("a conflict appeared or was resolved")
    changed = changed_keys(cache, decisions)
    if any(aspect == "policy" for _, aspect in changed):
        # The mapping table changes what is planned (FR-93); rules alone do not.
        from sempy_labs.migration._purview_to_fabric._planning import Planner

        probe = Planner.__new__(Planner)
        probe.decisions = decisions
        if probe.mappings != planner.mappings:
            raise NotLocal("the policy's mapping table changed")
    previous = planner.decisions
    includes = set()
    rebuild: Set[str] = set()
    groups: Set[str] = set()
    definitions: Set[str] = set()
    for subject, aspect in changed:
        if aspect in NO_PLAN_EFFECT or aspect in ORGANIZATION:
            continue
        # Locality is judged with the decisions the cached plan was built from.
        if aspect == INCLUDE and planner.include_is_local(subject):
            includes.add(subject)
            continue
        if _landing_subject(subject, aspect):
            rebuild.add(subject)
            continue
        if aspect == "destination_map" and subject.startswith("destmap:"):
            groups.add(subject[len("destmap:") :])  # noqa: E203
            continue
        if aspect != INCLUDE and subject in (
            getattr(planner, "definition_ids", None) or ()
        ):
            # Read only by planning before landing: planned again without landing.
            definitions.add(subject)
            continue
        raise NotLocal(f"a '{aspect}' decision changes planning")
    planner.decisions = decisions
    saved_ops, saved_pre = planner.ops, dict(planner.pre_propagation)
    saved_defaults = dict(planner.include_defaults)
    saved_defs = _definition_state(planner)
    try:
        operations = cache.operations()
        rebuilt: Set[str] = set()
        if definitions:
            operations, rebuilt = _rebuild_definitions(cache, planner, operations)
        rebuilt |= _rebuild_landing(cache, state, planner, operations, rebuild, groups)
        for op in operations:
            status, blockers, warnings, included = planner.pre_propagation[op["op_id"]]
            if op["op_id"] in includes:
                included = planner.edited_included(op["op_id"])
                planner.pre_propagation[op["op_id"]] = (
                    status,
                    blockers,
                    warnings,
                    included,
                )
            op["status"] = status
            op["blockers"] = list(blockers)
            op["warnings"] = list(warnings)
            op["included"] = included
            op.pop("drifted", None)
            planner.organize_fields(op)
        propagate_dependencies(operations)
        for op in operations:
            if op["op_id"] in rebuilt:
                op["core_fingerprint"] = fingerprint(op)
            set_fingerprint(op)
        post_steps(operations, cache.presence)
    except NotLocal:
        planner.decisions = previous
        planner.pre_propagation = saved_pre
        planner.include_defaults = saved_defaults
        _restore_definition_state(planner, saved_defs)
        raise
    finally:
        planner.ops = saved_ops
    cache.blob = pickle.dumps(operations, protocol=pickle.HIGHEST_PROTOCOL)
    cache.decisions = _decision_index(decisions)
    return operations, plan_fingerprint(operations)


# Applied work whose own planning is repeated after a run (patch_applied): a value on
# an existing item that no other operation depends on, and that only the planning of
# that operation reads (the item's description in its match, its label read).
APPLIED_LOCAL = {
    "item_description|": "set_item_description",
    "item_label|": "set_item_label",
}
# Decision aspects a run may record without changing what planning reads (organization
# is re-derived for every operation as patch() does).
_RUN_ASPECTS = (NO_PLAN_EFFECT - POLICY_ASPECTS) | ORGANIZATION


@_timed("plan.after_run_incremental")
def patch_applied(
    cache: PlanCache,
    state: contract.MigrationState,
    post_steps: Any,
) -> Tuple[List[Dict[str, Any]], str]:
    """The plan's operations after a run applied work, from the plan it ran.

    Local only when every task outcome recorded since ``cache`` is an applied first
    generation of an :data:`APPLIED_LOCAL` operation that no other operation depends
    on or refers to. Each is planned again exactly as a full plan plans it, from a
    fresh read of its item (the run invalidated it), and must now be in place
    (``noop``): what was written is what Fabric shows. Nothing else a full plan
    builds reads those values or tasks (planning reads only an operation's own
    generations), so the other operations are re-derived from their state before
    dependency propagation as :func:`patch` does. Anything else raises
    :class:`NotLocal`. Like :func:`patch`, the result equals a full plan over the
    same reads of everything else.
    """

    import copy

    from sempy_labs.migration._purview_to_fabric._matching import MATCHED

    snapshot = state.latest_snapshot()
    if (
        snapshot is None
        or snapshot["snapshot_id"] != cache.snapshot_id
        or time.monotonic() - cache.built_at > MAX_AGE_SECONDS
        or destination_key(state) != cache.destination_key
    ):
        raise NotLocal("the inventory, destination or reads changed")
    now = task_index(state)
    if set(cache.task_index) - set(now):
        raise NotLocal("a task record was removed")
    changed = sorted(t for t in now if now[t] != cache.task_index.get(t))
    if not changed:
        return patch(cache, state, post_steps)
    if len(changed) > MAX_LOCAL_REBUILD:
        raise NotLocal("too many operations changed")
    planner = cache.planner
    decisions = Decisions(state, cache.aliases)
    if _conflict_index(decisions) != cache.conflicts:
        raise NotLocal("a conflict appeared or was resolved")
    for _, aspect in changed_keys(cache, decisions):
        if aspect not in _RUN_ASPECTS:
            raise NotLocal(f"a '{aspect}' decision changes planning")
    operations = cache.operations()
    index = {op["op_id"]: i for i, op in enumerate(operations)}
    referenced: Set[str] = set()
    for op in operations:
        referenced.update(op.get("depends_on") or [])
        _refs(op.get("destination"), referenced)
    tasks = {t["task_id"]: t for t in state.records("tasks")}
    for task_id in changed:
        prefix = next((p for p in APPLIED_LOCAL if task_id.startswith(p)), None)
        op = operations[index[task_id]] if task_id in index else None
        if (
            prefix is None
            or op is None
            or op.get("kind") != APPLIED_LOCAL[prefix]
            or tasks[task_id].get("status") != contract.APPLIED
            or op.get("supersedes")
            or op.get("base_op", task_id) != task_id
        ):
            raise NotLocal(
                f"{task_id} ({tasks[task_id].get('status')}) needs a full plan"
            )
        if task_id in referenced:
            raise NotLocal(f"other operations depend on {task_id}")

    saved = (
        planner.decisions,
        dict(planner.pre_propagation),
        copy.deepcopy(planner.deferred),
        dict(planner._reads),
        planner.tasks,
        planner.chains,
        planner.ops,
    )
    saved_items: List[Tuple[Dict[str, Any], Any]] = []
    planner.decisions = decisions
    planner.load_tasks(state)
    try:
        rebuilt: Set[str] = set()
        for task_id in changed:
            op = operations[index[task_id]]
            dest = op.get("destination") or {}
            item_key = (dest.get("workspace_id"), dest.get("item_id"))
            members = [
                m
                for m in cache.matches
                if m["status"] == MATCHED
                and m.get("item")
                and (m["item"].get("workspaceId"), m["item"].get("id")) == item_key
            ]
            if not members or len(planner.chains.get(task_id) or []) != 1:
                raise NotLocal(f"{task_id} is not planned from one matched item")
            if op["kind"] == "set_item_description":
                fresh = _read_item(planner.fabric, *item_key)
                for match in members:
                    item = dict(fresh)
                    item.setdefault("workspaceId", match["item"]["workspaceId"])
                    if _without_description(item) != _without_description(
                        match["item"]
                    ):
                        raise NotLocal(f"the item of {task_id} changed otherwise")
                    saved_items.append((match, match["item"]))
                    match["item"] = item
                planner.ops = []
                planner._plan_descriptions(members)
            else:
                planner._reads.pop(f"label|{item_key[0]}/{item_key[1]}", None)
                planner.ops = []
                planner._plan_labels(members)
            new = planner.ops
            if [o["op_id"] for o in new] != [task_id]:
                raise NotLocal(f"planning {task_id} again changed other operations")
            if new[0]["status"] != NOOP:
                raise NotLocal(f"{task_id} is not in place in Fabric")
            planner.deferred = copy.deepcopy(saved[2])
            planner.apply_landing_mapping(new)
            planner._supersede()
            planner._apply_organization()
            if planner.ops is not new or new[0]["op_id"] != task_id:
                raise NotLocal(f"{task_id} is planned as a new generation")
            planner.pre_propagation[task_id] = (
                new[0]["status"],
                list(new[0]["blockers"]),
                list(new[0]["warnings"]),
                new[0]["included"],
            )
            operations[index[task_id]] = new[0]
            rebuilt.add(task_id)
        for op in operations:
            status, blockers, warnings, included = planner.pre_propagation[op["op_id"]]
            op["status"] = status
            op["blockers"] = list(blockers)
            op["warnings"] = list(warnings)
            op["included"] = included
            op.pop("drifted", None)
            planner.organize_fields(op)
        propagate_dependencies(operations)
        for op in operations:
            if op["op_id"] in rebuilt:
                op["core_fingerprint"] = fingerprint(op)
            set_fingerprint(op)
        post_steps(operations, cache.presence)
    except NotLocal:
        (
            planner.decisions,
            planner.pre_propagation,
            planner.deferred,
            planner._reads,
            planner.tasks,
            planner.chains,
            _,
        ) = saved
        for match, item in saved_items:
            match["item"] = item
        raise
    finally:
        planner.ops = saved[6]
    cache.blob = pickle.dumps(operations, protocol=pickle.HIGHEST_PROTOCOL)
    cache.decisions = _decision_index(decisions)
    cache.task_index = now
    cache.tasks_key = tasks_key(state)
    return operations, plan_fingerprint(operations)


def _read_item(fabric: Any, workspace_id: str, item_id: str) -> Dict[str, Any]:
    from sempy_labs.migration._purview_to_fabric._fabric import (
        FabricOperationError,
        Unverifiable,
    )

    try:
        item = fabric.get_item(workspace_id, item_id)
    except (FabricOperationError, Unverifiable) as exc:
        raise NotLocal(f"the item could not be read again ({exc})") from exc
    if item is None:
        raise NotLocal("the item no longer exists")
    return item


def _without_description(item: Dict[str, Any]) -> Dict[str, Any]:
    return {k: v for k, v in item.items() if k != "description"}


_DEFINITION_STATE = ("definition_ids", "included_read", "deferred", "_tags")


def _definition_state(planner: Any) -> Dict[str, Any]:
    return {k: planner.__dict__.get(k) for k in _DEFINITION_STATE}


def _restore_definition_state(planner: Any, saved: Dict[str, Any]) -> None:
    for key, value in saved.items():
        if value is None:
            planner.__dict__.pop(key, None)
        else:
            planner.__dict__[key] = value


def _refs(value: Any, found: Set[str]) -> None:
    if isinstance(value, dict):
        if isinstance(value.get("op"), str):
            found.add(value["op"])
        for v in value.values():
            _refs(v, found)
    elif isinstance(value, list):
        for v in value:
            _refs(v, found)


def _rebuild_definitions(
    cache: PlanCache, planner: Any, operations: List[Dict[str, Any]]
) -> Tuple[List[Dict[str, Any]], Set[str]]:
    """Plan again everything before landing (domains and their settings, workspace
    domains, descriptions, tags and labels) and keep the landing operations as they
    are: no landing planning reads those decisions. Returns the operations, in the
    order a full plan has them, and the IDs planned again.

    Not local when work was applied (superseding generations), when the landing
    operations refer to a definition that is no longer planned or plan one that is
    now, or when the tenant's tag limit is close (it depends on planning order).
    """

    from sempy_labs.migration._purview_to_fabric._planning import (
        TENANT_TAG_LIMIT,
    )

    if planner.chains or any(op.get("supersedes") for op in operations):
        raise NotLocal("applied work is planned as new generations")
    old_defs = set(planner.definition_ids)
    landing = [op for op in operations if op["op_id"] not in old_defs]
    landing_ids = {op["op_id"] for op in landing}
    tags = planner.__dict__.get("_tags") or {}
    landing_tags = {
        key: op
        for key, op in (tags.get("ops") or {}).items()
        if op["op_id"] in landing_ids
    }
    planner.ops = []
    planner.deferred = {}
    planner.included_read = {i for i in planner.included_read if i in landing_ids}
    planner.__dict__.pop("_tags", None)
    planner.build_definitions()
    defs = planner.ops
    new_ids = {op["op_id"] for op in defs}
    if new_ids & landing_ids:
        raise NotLocal("a definition landing planned is now planned before it")
    needed: Set[str] = set()
    for op in landing:
        needed.update(op.get("depends_on") or [])
        _refs(op.get("destination"), needed)
    if needed - new_ids - landing_ids:
        raise NotLocal("landing refers to a definition no longer planned")
    st = planner._tag_state()
    creates = st["creates"] + sum(
        1 for op in landing_tags.values() if op.get("kind") == "create_tag"
    )
    if len(st["catalog"] or []) + creates > TENANT_TAG_LIMIT - 100:
        raise NotLocal("the tenant's tag limit is close")
    st["ops"].update(landing_tags)
    st["creates"] = creates
    planner._plan_deferred()
    planner.apply_landing_mapping(defs)
    planner.ops = defs
    planner._supersede()
    planner._apply_organization()
    if planner.ops is not defs or any(op.get("supersedes") for op in defs):
        raise NotLocal("applied work is planned as new generations")
    for op_id in old_defs - new_ids:
        planner.pre_propagation.pop(op_id, None)
        planner.include_defaults.pop(op_id, None)
    for op in defs:
        planner.pre_propagation[op["op_id"]] = (
            op["status"],
            list(op["blockers"]),
            list(op["warnings"]),
            op["included"],
        )
    cache.deferred = sorted(planner.deferred.values(), key=lambda d: d["capability"])
    return defs + landing, new_ids


def _landing_subject(subject: str, aspect: str) -> bool:
    """Whether a decision is read only by the planning of one shortcut or mirror."""

    if subject.startswith("shortcut|"):
        return aspect in SHORTCUT_ASPECTS or aspect.startswith("prereq:")
    if subject.startswith("mirror|"):
        return aspect in MIRROR_ASPECTS or aspect.startswith("prereq:")
    if subject.startswith("mirror_description|"):
        return aspect == "value"
    return False


SHORTCUT_KINDS = ("create_shortcut", "reuse_shortcut")
MIRROR_KINDS = ("create_mirror", "reuse_mirror", "update_mirror_tables", "start_mirror")
# The mirrored database's own description, label and tags, planned with the mirror.
CURATION_KINDS = ("set_item_description", "set_item_label", "apply_item_tags")
MIRROR_PREFIXES = (
    "mirror|",
    "mirror_start|",
    "mirror_description|",
    "mirror_label|",
    "mirror_tags|",
)
# Creates a destination-map entry plans for its group (_landing.LandingPlanner._planned).
PLANNED_KINDS = ("create_workspace", "create_lakehouse", "assign_workspace_domain")


def _landing_unit(planner: Any, op_id: str) -> Tuple[str, Any, List[str]]:
    """``(kind, what it is planned from, the operation IDs it plans)`` of the shortcut
    or mirror that ``op_id`` belongs to."""

    units = getattr(planner, "landing_units", None) or {}
    if op_id.startswith("shortcut|"):
        found = (units.get("shortcuts") or {}).get(op_id)
        if found is None:
            raise NotLocal(f"{op_id} is not a planned shortcut")
        return "shortcut", found, [op_id]
    if op_id.startswith(MIRROR_PREFIXES):
        key = op_id.split("|", 1)[1]
        unit = (units.get("mirrors") or {}).get(key)
        if unit is None:
            raise NotLocal(f"{op_id} is not a planned mirror")
        return "mirror", unit, [f"{prefix}{key}" for prefix in MIRROR_PREFIXES]
    raise NotLocal(f"{op_id} is not a shortcut or a mirror")


def _present(unit_ids: List[str], index: Dict[str, int]) -> Tuple[str, ...]:
    """A mirror always has its create and start; the description, label and tags of
    its database only when the source has them."""

    return tuple(i for n, i in enumerate(unit_ids) if n < 2 or i in index)


def _rebuild_landing(
    cache: PlanCache,
    state: contract.MigrationState,
    planner: Any,
    operations: List[Dict[str, Any]],
    ids: Set[str],
    groups: Set[str],
) -> Set[str]:
    """Plan again the shortcuts and mirrors a landing decision (connection,
    representation, name, path, workspace, lakehouse, tables, a destination-map entry)
    changed, and the creates their group plans (a new workspace, its domain, a new
    lakehouse). ``operations`` is updated in place to what a full plan builds.

    Each unit is planned from its own source and decisions plus its group's map entry.
    A group's planned creates are shared by its units and placed right after the first
    unit that needs them, so when the group has any, all its units are planned again,
    in plan order, and the creates they need now replace the earlier ones. Anything
    else (a reused or applied operation, a superseded one, a planned create that was
    already applied) is not local.
    """

    from sempy_labs.migration._purview_to_fabric._landing import LandingPlanner

    ids = set(ids)
    for op in operations:
        if (
            groups
            and op.get("kind") in SHORTCUT_KINDS + MIRROR_KINDS
            and (
                op.get("destination_group") in groups
                or op.get("destination_account") in groups
            )
        ):
            ids.add(op["op_id"])
    if not ids:
        return set()
    index = {op["op_id"]: i for i, op in enumerate(operations)}
    units: Dict[Tuple[str, ...], Tuple[str, Any]] = {}
    for op_id in ids:
        kind, source, unit_ids = _landing_unit(planner, op_id)
        units[_present(unit_ids, index)] = (kind, source)

    def unit_groups(selected):
        found = set()
        for unit_ids in selected:
            op = operations[index[unit_ids[0]]] if unit_ids[0] in index else {}
            found.update(
                g
                for g in (op.get("destination_group"), op.get("destination_account"))
                if g
            )
        return found

    def planned_of(gids):
        return [
            o
            for o in operations
            if o.get("kind") in PLANNED_KINDS and o.get("destination_group") in gids
        ]

    parents = {
        operations[index[u[0]]].get("destination_group") for u in units if u[0] in index
    } - {None}
    family = parents | {
        o.get("destination_account")
        for o in operations
        if o.get("destination_group") in parents and o.get("destination_account")
    }
    old_planned = planned_of(family)
    if old_planned:
        # Every unit that may use the group's planned creates is planned again.
        for op in operations:
            if op.get("destination_group") in parents and op.get("kind") in (
                SHORTCUT_KINDS + MIRROR_KINDS
            ):
                kind, source, unit_ids = _landing_unit(planner, op["op_id"])
                units[_present(unit_ids, index)] = (kind, source)
    if sum(len(u) for u in units) > MAX_LOCAL_REBUILD:
        raise NotLocal("too many operations changed")
    for unit_ids in units:
        kind, _ = units[unit_ids]
        allowed = (
            SHORTCUT_KINDS if kind == "shortcut" else MIRROR_KINDS + CURATION_KINDS
        )
        olds = [operations[index[i]] for i in unit_ids if i in index]
        if len(olds) != len(unit_ids):
            raise NotLocal(
                f"{unit_ids[0]} is not planned as {len(unit_ids)} operation(s)"
            )
        for old in olds:
            if (
                old.get("kind") not in allowed
                or old.get("status") in (DONE, NOOP)
                or planner.chains.get(old["op_id"])
                or old.get("supersedes")
            ):
                raise NotLocal(
                    f"{old['op_id']} cannot be re-planned alone "
                    f"({old.get('kind')}/{old.get('status')})"
                )
    for old in old_planned:
        if (
            old.get("status") in (DONE, NOOP)
            or planner.chains.get(old["op_id"])
            or old.get("supersedes")
        ):
            raise NotLocal(f"the planned create {old['op_id']} was already applied")
    allowed_groups = family | unit_groups(units) | set(groups)
    replaced = {i for unit_ids in units for i in unit_ids}
    removed = replaced | {o["op_id"] for o in old_planned}
    landing = LandingPlanner(
        planner,
        cache.matches,
        ((state.migration or {}).get("destination") or {}).get("workspace_id"),
    )
    # Planned in plan order after every other operation; a unit's operations are taken
    # back out, the creates it planned stay so the next unit of the group finds them.
    planner.ops = [o for o in operations if o["op_id"] not in removed]
    kept = {o["op_id"] for o in planner.ops}
    batches: Dict[str, List[Dict[str, Any]]] = {}
    for unit_ids in sorted(units, key=lambda u: index[u[0]]):
        kind, source = units[unit_ids]
        before = len(planner.ops)
        if kind == "shortcut":
            landing._plan_shortcut(*source)
        else:
            landing._plan_mirror(source)
        new = planner.ops[before:]
        del planner.ops[before:]
        planner.apply_landing_mapping(new)
        if [o["op_id"] for o in new if o["op_id"] in unit_ids] != list(unit_ids):
            raise NotLocal("planning it changed other operations")
        for op in new:
            if op["op_id"] in unit_ids:
                continue
            if (
                op.get("kind") not in PLANNED_KINDS
                or op.get("destination_group") not in allowed_groups
                or op["op_id"] in kept
                or planner.chains.get(op["op_id"])
            ):
                raise NotLocal(f"planning it changed {op['op_id']}")
            planner.ops.append(op)
        batches[unit_ids[0]] = new
    rebuilt: Set[str] = set()
    result: List[Dict[str, Any]] = []
    for op in operations:
        if op["op_id"] in batches:
            result.extend(batches[op["op_id"]])
        elif op["op_id"] not in removed:
            result.append(op)
    added = {o["op_id"] for batch in batches.values() for o in batch}
    for op_id in removed - added:
        planner.pre_propagation.pop(op_id, None)
        planner.include_defaults.pop(op_id, None)
    for op in result:
        if op["op_id"] in added:
            op.setdefault("base_op", op["op_id"])
            planner.pre_propagation[op["op_id"]] = (
                op["status"],
                list(op["blockers"]),
                list(op["warnings"]),
                op["included"],
            )
            rebuilt.add(op["op_id"])
    operations[:] = result
    return rebuilt
