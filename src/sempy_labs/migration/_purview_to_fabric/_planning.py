"""Migration planning (spec FR-09..FR-12, FR-19/20, FR-25..FR-29, FR-49).

The planner turns the latest inventory snapshot, the asset matches, the
destination's current state and the actors' recorded decisions into
individually reviewable operations. Each operation states its source,
destination, before/after values, the permission it needs, its disposition,
its dependencies and anything that blocks it. Nothing here writes to Fabric.

An operation's *fingerprint* covers everything an approval depends on (kind,
source values, destination, before/after, dependencies and attestations), so a
change to any of them invalidates the approval of that operation only (FR-12).
"""

from sempy_labs.migration._purview_to_fabric._timings import timed as _timed
import re
from typing import Any, Dict, List, Optional, Tuple

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._effects import (
    dispatch_record,
    effect_kept,
)
from sempy_labs.migration._purview_to_fabric._fabric import (
    DESCRIPTION_LIMIT,
    DOMAIN_NAME_LIMIT,
    TAG_NAME_LIMIT,
    TAGS_PER_ITEM,
    TENANT_TAG_LIMIT,
    FabricAdapter,
    FabricOperationError,
    Unverifiable,
)
from sempy_labs.migration._purview_to_fabric._matching import MATCHED
from sempy_labs.migration._purview_to_fabric._queues import (  # noqa: F401
    open_decisions,
)

# Plan-time statuses of an operation.
READY = "ready"
NEEDS_DECISION = "needs_decision"
BLOCKED = "blocked"
DEFERRED = "deferred"
EXCLUDED = "excluded"
NOOP = "noop"
# The operation already ran; its recorded outcome identifies the destination.
DONE = "applied"
# Completed by a person outside the tool; never executed (FR-21, AC-22.4).
GUIDED = "guided"
PLAN_STATUSES = (READY, NEEDS_DECISION, BLOCKED, DEFERRED, EXCLUDED, NOOP, DONE, GUIDED)

PHASE_DEFINITIONS = "definitions"
PHASE_ASSOCIATIONS = "associations"

# Item types whose label propagates to automatically generated related items.
_PROPAGATING_TYPES = {
    "lakehouse",
    "warehouse",
    "semanticmodel",
    "mirroreddatabase",
    "sqldatabase",
}
_TAG_NAME = re.compile(r"^(?! )(?=.*[A-Za-z0-9]).+$")
_GUID = re.compile(r"^[0-9a-fA-F]{8}-([0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}$")


def ready_to_approve(
    op: Dict[str, Any], decisions: Optional["Decisions"] = None
) -> bool:
    """Keep Later and Skipped out of approval even when the underlying work is ready."""

    review = (
        decisions.get(op.get("base_op") or op["op_id"], "review")
        if decisions is not None
        else op.get("review") or op.get("review_hidden")
    )
    hidden = isinstance(review, dict) and review.get("status") in (
        "deferred",
        "excluded",
    )
    return (
        op.get("status") == READY
        and bool(op.get("included"))
        and not hidden
        and not missing_inputs(op)
    )


# What a landing cannot run without, and what to ask when it is missing.
REQUIRED_INPUTS = {
    "connection": "Choose the Fabric connection to use, or create one. Source credentials "
    "are never reused.",
    "workspace": "Choose the target workspace and lakehouse.",
    "lakehouse": "Choose the target workspace and lakehouse.",
    "storage_path": "Provide the customer-approved backing storage path; metastore "
    "semantics are not imported and no path is inferred.",
}


def missing_inputs(op: Dict[str, Any]) -> List[str]:
    """Required inputs of ``op`` without a value (a destination this plan creates is
    not missing): such a change is never ready, whatever else planned it."""

    return [
        str(i["aspect"])
        for i in op.get("inputs") or []
        if i.get("aspect") in REQUIRED_INPUTS
        and i.get("value") in (None, "")
        and not i.get("planned")
    ]


class Decisions:
    """The latest recorded decision per (subject, aspect).

    ``aliases`` maps a base operation ID to the superseding generation the actor
    sees. Decisions recorded on that generation apply to it; reviews and
    consents (attestation, overwrite, include) are never inherited from an
    earlier generation, because the new one is different work (AC-31.4).
    """

    PER_GENERATION = ("attest", "overwrite", "include")

    def __init__(
        self,
        state: contract.MigrationState,
        aliases: Optional[Dict[str, str]] = None,
        policy: bool = True,
    ):
        self._latest: Dict[Tuple[str, str], Dict[str, Any]] = {}
        self._history: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
        self.aliases = dict(aliases or {})
        records = sorted(
            state.records("decisions"),
            key=lambda d: (d.get("provenance") or {}).get("decided_at") or "",
        )
        for record in records:
            # A per-person subject saved with its tenant in clear is the same person
            # as the keyed one looked up now (AC-42.10).
            key = (
                contract.key_identity_subject(record["source_key"]),
                record["choice"],
            )
            self._latest[key] = record
            self._history.setdefault(key, []).append(record)
        # "Reset to policy": the person's decision hands the aspect back (AC-92.9).
        for key in [k for k, r in self._latest.items() if _is_policy_reset(r)]:
            del self._latest[key]
        # The policy's derived decisions, under the person's own (AC-92.4).
        self.policy = getattr(state, "policy_overlay", None) if policy else None
        for key, record in (self.policy or {}).items():
            if key not in self._latest:
                self._latest[key] = record
        self.conflicts = self._find_conflicts()

    def is_policy(self, subject: str, aspect: str) -> bool:
        """Whether the effective decision on ``(subject, aspect)`` comes from a rule."""

        return bool((self.record(subject, aspect) or {}).get("virtual"))

    def _find_conflicts(self) -> Dict[Tuple[str, str], List[Dict[str, Any]]]:
        """Different changes made from the same earlier state (AC-48.2).

        Each decision records the decision it was based on. Two decisions on
        the same subject and aspect that share that basis, differ in value and
        have not been superseded by a later decision built on either of them are
        a conflict: neither is silently preferred.
        """

        conflicts = {}
        for key, records in self._history.items():
            built_upon = {r.get("based_on") for r in records if r.get("based_on")}
            siblings: Dict[str, List[Dict[str, Any]]] = {}
            for record in records:
                if "based_on" in record:
                    siblings.setdefault(record["based_on"] or "", []).append(record)
            for group in siblings.values():
                values = {
                    contract.canonical_json((r.get("destination") or {}).get("value"))
                    for r in group
                }
                if (
                    len(group) > 1
                    and len(values) > 1
                    and not any(r["decision_id"] in built_upon for r in group)
                ):
                    conflicts[key] = group
        return conflicts

    def history(self, subject: str, aspect: str) -> List[Dict[str, Any]]:
        key = (contract.key_identity_subject(subject), aspect)
        return list(self._history.get(key, []))

    def conflict(self, subject: str, aspect: str) -> Optional[List[Dict[str, Any]]]:
        key = self._key(subject, aspect)
        return self.conflicts.get(key) if key else None

    def _key(self, subject: str, aspect: str) -> Optional[Tuple[str, str]]:
        subject = contract.key_identity_subject(subject)
        alias = self.aliases.get(subject)
        if alias is not None:
            if (alias, aspect) in self._latest:
                return (alias, aspect)
            if aspect in self.PER_GENERATION:
                return None
        elif (subject, aspect) in self._latest or aspect in self.PER_GENERATION:
            return (subject, aspect)
        # A later generation keeps what was decided on an earlier one (its connection,
        # destination, assignment), the latest first, down to the base operation.
        found = _GENERATION.match(alias if alias is not None else str(subject))
        if found:
            base = found.group(2)
            for n in range(int(found.group(1)) - 1, 1, -1):
                if (generation_id(base, n), aspect) in self._latest:
                    return (generation_id(base, n), aspect)
            return (base, aspect)
        return (subject, aspect)

    def get(self, subject: str, aspect: str, default: Any = None) -> Any:
        record = self.record(subject, aspect)
        if record is None:
            return default
        value = (record.get("destination") or {}).get("value")
        # Older inspector pickers saved the whole search option instead of its ID.
        if (
            aspect in ("workspace", "lakehouse", "connection")
            and isinstance(value, dict)
            and set(value) == {"value", "label"}
            and isinstance(value["value"], str)
        ):
            return value["value"]
        return value

    def has(self, subject: str, aspect: str) -> bool:
        return self.record(subject, aspect) is not None

    def record(self, subject: str, aspect: str) -> Optional[Dict[str, Any]]:
        key = self._key(subject, aspect)
        return self._latest.get(key) if key else None

    def subjects(self, aspect: str) -> Dict[str, Any]:
        return {s: self.get(s, aspect) for (s, a) in self._latest if a == aspect}


def _is_policy_reset(record: Dict[str, Any]) -> bool:
    return (record.get("destination") or {}).get("value") == {"use_policy": True}


def _op(op_id: str, kind: str, phase: str, title: str, **fields: Any) -> Dict[str, Any]:
    op = {
        "op_id": op_id,
        "kind": kind,
        "phase": phase,
        "title": title,
        "source_keys": [],
        "source_label": None,
        "destination": {},
        "destination_label": None,
        "before": None,
        "after": None,
        "requires": None,
        "disposition": contract.EXECUTE,
        "depends_on": [],
        "status": READY,
        "blockers": [],
        "warnings": [],
        "irreversible": [],
        "choices": [],
        "choice": None,
        "choice_aspect": None,
        "editable": False,
        "included": True,
        "attestation": None,
    }
    op.update(fields)
    return op


def _block(op: Dict[str, Any], status: str, reason: str) -> None:
    order = {READY: 0, NOOP: 0, DEFERRED: 1, NEEDS_DECISION: 2, BLOCKED: 3}
    if order.get(status, 0) >= order.get(op["status"], 0):
        op["status"] = status
    op["blockers"].append(reason)


def _has_certifiers(payload: Dict[str, Any]) -> bool:
    """Whether a governance domain names its own stewards or experts (certifiers)."""

    contacts = payload.get("contacts") or {}
    return isinstance(contacts, dict) and any(
        str(role).casefold() in ("steward", "stewards", "expert", "experts") and entries
        for role, entries in contacts.items()
    )


def _tag_key(name: str) -> str:
    return re.sub(r"[\s_\-]+", "", str(name).casefold())


def set_fingerprint(op: Dict[str, Any]) -> None:
    """The approval fingerprint: what the change does (its content) only; and, apart
    from it, the revision fingerprint with its organization."""

    op["fingerprint"] = approval_fingerprint(op)
    op.pop("revision_fingerprint", None)
    organized = contract.organized_fingerprint(op)
    if organized:
        op["revision_fingerprint"] = organized


def approval_fingerprint(op: Dict[str, Any], kind: Optional[str] = None) -> str:
    """The approval fingerprint of ``op`` (as :func:`set_fingerprint`), or of the same
    change as ``kind`` (an approved create still covers finding it already there).

    Only the change's content (source, destination, values): never who plans or
    views it, their permissions, or its assignment, wave or priority, which an
    approval covers separately (:func:`organization_fingerprint`)."""

    if kind:
        return fingerprint(dict(op, kind=kind))
    return op.get("core_fingerprint") or fingerprint(op)


def approval_key(op: Dict[str, Any]) -> str:
    """What an approval of ``op`` records and is checked against: its content
    fingerprint. Saved revisions whose ``fingerprint`` also hashed organization
    still match by their content (``core_fingerprint``)."""

    # Recomputed from the content with this build's normalization, so a revision
    # saved by another session or build matches a fresh plan of the same change.
    # A widget row (a subset of the operation) carries the key computed for it.
    if op.get("approval_key"):
        return op["approval_key"]
    if op.get("core_fingerprint") and "destination" in op and "kind" in op:
        return fingerprint(op)
    return op.get("core_fingerprint") or op["fingerprint"]


def organization_fingerprint(op: Dict[str, Any]) -> Optional[str]:
    """The assignment, wave and priority an approval also covers, apart from the
    change's content: changing them needs a fresh approval (AC-44.3, AC-52.5,
    AC-53.5) but never changes the change's fingerprint. None when none is set."""

    organization = contract.key_tenant_ids(organization_of(op))
    return contract.payload_hash(organization) if organization else None


def plan_fingerprint(ops: List[Dict[str, Any]]) -> str:
    return contract.payload_hash(
        [contract.revision_fingerprint(op) for op in ops if op["included"]]
    )


FINGERPRINT_FIELDS = (
    "op_id",
    "kind",
    "source_hashes",
    "destination",
    "before",
    "after",
    "depends_on",
    "attestation",
    "items",
)


def fingerprint(op: Dict[str, Any]) -> str:
    content = {k: op.get(k) for k in FINGERPRINT_FIELDS}
    # A set of source versions: the order the inventory was read in (it differs
    # between stores and sessions) never changes what the change does.
    if isinstance(content.get("source_hashes"), list):
        content["source_hashes"] = sorted(content["source_hashes"])
    return contract.payload_hash(content)


_GENERATION = re.compile(r"^gen(\d+)\|(.+)$")


def generation_aliases(ops: List[Dict[str, Any]]) -> Dict[str, str]:
    """Each base operation planned under a later generation, by base ID: a proposed
    superseding one, or the generation already recorded as its latest work (whose
    own decisions must keep applying to it)."""

    return {
        op["base_op"]: op["op_id"]
        for op in ops
        if op.get("base_op") and op["op_id"] != op["base_op"]
    }


PRIORITY_LEVELS = ("critical", "high", "medium", "low")


def assignee_subject(name: str) -> str:
    """Decision subject that binds a name-only assignee to an Entra identity."""

    return f"assignee|{name.strip().casefold()}"


def organization_of(op: Dict[str, Any]) -> Dict[str, Any]:
    """The organizational facts an approval also covers (empty when none are set)."""

    return contract.organization_of(op)


def generation_id(base: str, generation: int) -> str:
    """Task ID of a superseding generation (base operation IDs never start with 'gen')."""

    return base if generation <= 1 else f"gen{generation}|{base}"


def split_generation(task_id: str) -> Tuple[str, int]:
    match = _GENERATION.match(task_id)
    return (match.group(2), int(match.group(1))) if match else (task_id, 1)


def latest_applied(chain: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """The newest applied task of a generation chain (oldest first), or None.

    Unfinished later generations are skipped; a later reversal ends the search.
    """

    for task in reversed(chain):
        status = task.get("status")
        if status == contract.APPLIED:
            return task
        if status == contract.REVERSED:
            return None
    return None


def _rewrite_refs(value: Any, mapping: Dict[str, str]) -> Any:
    if isinstance(value, dict) and set(value) == {"op"}:
        return {"op": mapping.get(value["op"], value["op"])}
    if isinstance(value, dict):
        return {k: _rewrite_refs(v, mapping) for k, v in value.items()}
    if isinstance(value, list):
        return [_rewrite_refs(v, mapping) for v in value]
    return value


# ---------------------------------------------------------------------------
# Source views
# ---------------------------------------------------------------------------
def canonical_assets(
    objects: List[Dict[str, Any]], relationships
) -> List[Dict[str, Any]]:
    """One record per physical asset; Unified Catalog twins attached as ``_twins``."""

    by_key = {o["object_key"]: o for o in objects}
    twins: Dict[str, List[Dict[str, Any]]] = {}
    merged = set()
    for rel in relationships:
        if (
            rel["relation"] == "same_as"
            and rel["to_key"] in by_key
            and rel["from_key"] in by_key
        ):
            twins.setdefault(rel["to_key"], []).append(by_key[rel["from_key"]])
            merged.add(rel["from_key"])
    result = []
    for obj in objects:
        if (
            obj["object_type"] in ("asset", "data_asset")
            and obj["object_key"] not in merged
        ):
            record = dict(obj)
            record["_twins"] = twins.get(obj["object_key"], [])
            result.append(record)
    return result


def _description_of(obj: Dict[str, Any]) -> Optional[str]:
    payload = obj.get("payload") or {}
    attributes = payload.get("attributes") or {}
    for value in (
        attributes.get("userDescription"),
        attributes.get("description"),
        payload.get("description"),
    ):
        if isinstance(value, str) and value.strip():
            return value
    return None


def source_label_of(obj: Dict[str, Any]) -> Tuple[Optional[str], Optional[str]]:
    """``(global label ID, local label value)`` recorded on a source asset.

    A label is global only when it carries a GUID; anything else (for example
    an SQL-local classification label) is local and never interpreted as an
    Information Protection label (AC-28.1).
    """

    payload = obj.get("payload") or {}
    for container in (payload, payload.get("attributes") or {}):
        for key in ("sensitivityLabelId", "sensitivityLabel", "labelId"):
            value = container.get(key)
            if isinstance(value, dict):
                value = value.get("id") or value.get("labelId") or value.get("name")
            if isinstance(value, str) and value.strip():
                return (value, None) if _GUID.match(value) else (None, value)
    return None, None


class Planner:
    """Builds the plan from state, matches and destination reads."""

    def __init__(
        self,
        state: contract.MigrationState,
        snapshot_id: str,
        fabric: FabricAdapter,
        matches: List[Dict[str, Any]],
        aliases: Optional[Dict[str, str]] = None,
    ):
        self.state = state
        self.snapshot_id = snapshot_id
        self.fabric = fabric
        self.matches = matches
        self.decisions = Decisions(state, aliases)
        self.objects = state.records("source_objects", snapshot_id=snapshot_id)
        self.by_key = {o["object_key"]: o for o in self.objects}
        self.relationships = state.records("relationships", snapshot_id=snapshot_id)
        self._relation_index: Optional[Dict[Tuple[str, str], List[Tuple[int, str]]]] = (
            None
        )
        self.assets = {
            a["object_key"]: a
            for a in canonical_assets(self.objects, self.relationships)
        }
        self.ops: List[Dict[str, Any]] = []
        self._collection_names: Optional[Dict[str, str]] = None
        self.deferred: Dict[str, Dict[str, Any]] = {}
        # For incremental re-planning (_incremental.py): each operation's 'included'
        # before its include decision applied, the operations whose 'included' other
        # planning reads, and every operation's state before dependency propagation.
        self.include_defaults: Dict[str, bool] = {}
        self.included_read: set = set()
        self.pre_propagation: Dict[str, Tuple[str, List[str], List[str], bool]] = {}
        self.definition_ids: set = set()
        self._reads: Dict[str, Any] = {}
        self.load_tasks(state)

    def _effect_kept(self, task: Dict[str, Any]) -> Optional[bool]:
        """Whether an applied change is as this migration left it (see effect_kept)."""

        return effect_kept(self.fabric, task, self.state.records("tasks"))

    def load_tasks(self, state: contract.MigrationState) -> None:
        """Read the task records and each operation's generations from ``state``."""

        self.tasks = {t["task_id"]: t for t in state.records("tasks")}
        # Generations of each operation: the original, then superseding ones.
        self.chains: Dict[str, List[Tuple[int, Dict[str, Any]]]] = {}
        for task in self.tasks.values():
            base, generation = split_generation(task["task_id"])
            self.chains.setdefault(base, []).append((generation, task))
        for chain in self.chains.values():
            chain.sort(key=lambda entry: entry[0])

    def collection_name(self, collection_id: Optional[str]) -> Optional[str]:
        """The Purview collection's display name (its id when it was not read)."""

        if not collection_id:
            return None
        if self._collection_names is None:
            self._collection_names = {
                str(o.get("source_id")): (o.get("payload") or {}).get("friendlyName")
                or o.get("name")
                for o in self.objects
                if o.get("object_type") == "collection"
            }
        return self._collection_names.get(collection_id) or collection_id

    def _latest_task(self, base: str) -> Optional[Dict[str, Any]]:
        chain = self.chains.get(base)
        return chain[-1][1] if chain else None

    def _latest_applied_task(self, base: str) -> Optional[Dict[str, Any]]:
        """The generation whose effect is in place: later unfinished generations
        (pending, blocked, failed) do not hide it; a later reversal does."""

        return latest_applied([task for _, task in self.chains.get(base, [])])

    def _applied_id(self, op_id: str) -> Optional[str]:
        """The destination identity an already applied operation produced."""

        task = self._latest_applied_task(op_id) or {}
        return (task.get("result") or {}).get("id")

    def _applied_after(self, op_id: str) -> Optional[Any]:
        """The value the latest applied generation of an operation wrote, if any."""

        task = self._latest_applied_task(op_id)
        if task is None:
            return None
        return (dispatch_record(task) or {}).get("after")

    def _workspace_label(self, workspace_id: str) -> str:
        name, _ = self._read(
            f"ws_name|{workspace_id}", lambda: self.fabric.workspace_name(workspace_id)
        )
        return f"'{name}'" if name else str(workspace_id)

    # -- helpers ------------------------------------------------------------
    def _read(self, key: str, fn):
        if key not in self._reads:
            try:
                self._reads[key] = (fn(), None)
            except (FabricOperationError, Unverifiable) as exc:
                self._reads[key] = (None, exc)
        return self._reads[key]

    def _defer(self, capability: str, reason: str, count: int = 1) -> None:
        entry = self.deferred.setdefault(
            capability, {"capability": capability, "count": 0, "reason": reason}
        )
        entry["count"] += count

    def _apply_edits(self, op: Dict[str, Any]) -> None:
        self.include_defaults.setdefault(op["op_id"], op["included"])
        include = self.decisions.get(op["op_id"], "include")
        if include is False:
            op["included"] = False
        elif include is True:
            op["included"] = True
        attest = self.decisions.record(op["op_id"], "attest")
        if attest is not None and self.decisions.get(op["op_id"], "attest"):
            op["attestation"] = {
                "actor": (attest.get("provenance") or {}).get("actor"),
                "at": (attest.get("provenance") or {}).get("decided_at"),
            }

    def _asset_views(self, asset_key: str) -> List[Dict[str, Any]]:
        asset = self.assets.get(asset_key) or self.by_key.get(asset_key)
        return [asset] + list(asset.get("_twins", [])) if asset else []

    def _related(self, keys: List[str], relation: str) -> List[str]:
        if self._relation_index is None:
            # Indexed once per plan; scanning every relationship per asset is quadratic.
            index: Dict[Tuple[str, str], List[Tuple[int, str]]] = {}
            for position, r in enumerate(self.relationships):
                index.setdefault((r["from_key"], r["relation"]), []).append(
                    (position, r["to_key"])
                )
            self._relation_index = index
        found = [
            entry
            for key in set(keys)
            for entry in self._relation_index.get((key, relation), [])
        ]
        return [to_key for _, to_key in sorted(found)]

    # -- build ------------------------------------------------------------------
    @_timed("plan.build_definitions")
    def build_definitions(self) -> None:
        """The planning steps before landing: domains and their settings, workspace
        domains, descriptions, tags and labels of matched items."""

        domain_ops = self._plan_domains()
        from sempy_labs.migration._purview_to_fabric._domain_settings import (
            DomainSettingsPlanner,
        )

        DomainSettingsPlanner(self).build(domain_ops)
        item_matches = [m for m in self.matches if m["status"] == MATCHED]
        workspace_ops = self._plan_workspace_domains(item_matches, domain_ops)
        self._access_domains = domain_ops
        self._plan_descriptions(item_matches)
        self._plan_tags(item_matches, workspace_ops)
        self._plan_labels(item_matches)
        # What incremental planning may plan again without landing (_incremental.py).
        self.definition_ids = {op["op_id"] for op in self.ops}

    @_timed("plan.build")
    def build(self) -> Dict[str, Any]:
        self.__dict__.pop("_tags", None)
        self.build_definitions()
        from sempy_labs.migration._purview_to_fabric._landing import LandingPlanner

        LandingPlanner(
            self,
            self.matches,
            ((self.state.migration or {}).get("destination") or {}).get("workspace_id"),
        ).build()
        from sempy_labs.migration._purview_to_fabric._access import AccessPlanner

        AccessPlanner(self).build(self._access_domains)
        self._plan_deferred()
        self.apply_landing_mapping(self.ops)
        self._supersede()
        self._apply_organization()
        self.pre_propagation = {
            op["op_id"]: (
                op["status"],
                list(op["blockers"]),
                list(op["warnings"]),
                op["included"],
            )
            for op in self.ops
        }
        self._propagate_dependencies()
        for op in self.ops:
            op["core_fingerprint"] = fingerprint(op)
            set_fingerprint(op)
        return {
            "operations": self.ops,
            "deferred": sorted(self.deferred.values(), key=lambda d: d["capability"]),
            "fingerprint": plan_fingerprint(self.ops),
        }

    # -- the policy's mapping table (FR-93) --------------------------------------------------
    @property
    def mappings(self) -> Dict[str, Any]:
        """The effective mapping table: the adopted policy's, else the defaults (which
        reproduce the behaviour before policies existed, AC-93.1)."""

        cached = self.__dict__.get("_mappings")
        if cached is None:
            from sempy_labs.migration._purview_to_fabric import _mappings
            from sempy_labs.migration._purview_to_fabric import _policy as policy

            value = self.decisions.get(policy.SUBJECT, policy.ASPECT)
            cached = _mappings.merge({}, {})
            if isinstance(value, dict) and (
                value.get("profile") or value.get("user_rules") or value.get("mappings")
            ):
                try:
                    cached = policy.Policy(value).mappings
                except Exception:  # noqa: BLE001 - an invalid policy maps nothing new
                    pass
            self._mappings = cached
        return cached

    def apply_landing_mapping(self, ops: List[Dict[str, Any]]) -> None:
        """A source family the policy maps to defer or guided (AC-93.1): its landing
        is kept out of the plan, or done by hand. It only narrows what is supported."""

        from sempy_labs.migration._purview_to_fabric import _mappings
        from sempy_labs.migration._purview_to_fabric._policy import slug_key

        mappings = self.mappings
        if set((mappings.get("landing") or {}).values()) <= {"default"}:
            return
        for op in ops:
            source = op.get("landing_source")
            if not source or op["status"] in (DONE, NOOP):
                continue
            target = _mappings.landing_target(mappings, slug_key(source))
            if target == "defer":
                op["status"] = DEFERRED
                # The mapping is why: it comes before what the landing would still need.
                op["blockers"].insert(
                    0,
                    f"Deferred by the policy's landing mapping for {source}: kept in "
                    "Purview, not landed now.",
                )
            elif target == "guided":
                op["status"] = GUIDED
                op["blockers"].insert(
                    0,
                    f"Landed by hand, by the policy's landing mapping for {source}; "
                    "acknowledge it once done.",
                )

    def include_is_local(self, op_id: str) -> bool:
        """Whether an include decision on ``op_id`` changes only that operation's
        'included' (and, through dependencies, statuses): no later planning step
        overrode it and no other planning reads it."""

        pre = self.pre_propagation.get(op_id)
        if pre is None or op_id in self.included_read:
            return False
        if op_id not in self.include_defaults:
            return False
        return pre[3] == self.edited_included(op_id)

    def edited_included(self, op_id: str) -> bool:
        """'included' as _apply_edits sets it from the current include decision."""

        include = self.decisions.get(op_id, "include")
        if include is False:
            return False
        if include is True:
            return True
        return self.include_defaults[op_id]

    # -- domains (FR-19, FR-20) ----------------------------------------------------
    def _plan_domains(self) -> Dict[str, Dict[str, Any]]:
        sources = [o for o in self.objects if o["object_type"] == "governance_domain"]
        by_id = {o["source_id"]: o for o in sources}

        def depth(obj, seen=()):
            parent = (obj.get("payload") or {}).get("parentId")
            if not parent or parent not in by_id or parent in seen:
                return 1
            return 1 + depth(by_id[parent], seen + (obj["source_id"],))

        fabric_domains, error = self._read("domains", self.fabric.list_domains)
        existing: Dict[str, List[Dict[str, Any]]] = {}
        for domain in fabric_domains or []:
            existing.setdefault(
                contract.name_key(domain.get("displayName")), []
            ).append(domain)
        ops: Dict[str, Dict[str, Any]] = {}
        seen_names: Dict[Tuple[str, str], str] = {}
        from sempy_labs.migration._purview_to_fabric._template import Template

        template = Template.of(self.decisions)
        for obj in sorted(sources, key=lambda o: (depth(o), o.get("name") or "")):
            payload = obj.get("payload") or {}
            op_id = f"domain|{obj['object_key']}"
            name = self.decisions.get(op_id, "value") or obj.get("name") or ""
            description = payload.get("description") or None
            if self.decisions.get(op_id, "description") is not None:
                description = self.decisions.get(op_id, "description") or None
            level = depth(obj)
            parent_obj = by_id.get(payload.get("parentId"))
            op = _op(
                op_id,
                "create_domain",
                PHASE_DEFINITIONS,
                f"Domain '{name}'",
                source_keys=[obj["object_key"]],
                source_hashes=[obj["payload_hash"]],
                source_label=obj.get("name"),
                destination={"name": name, "parent": None},
                destination_label=name,
                after={"name": name, "description": description},
                requires="Fabric administrator",
                editable=True,
                warnings=[
                    "Owners and contacts stay preserved in the migration state; domain "
                    "roles are granted only by an approved domain settings decision "
                    "(FR-88)."
                ],
            )
            self._with_owners(op, [obj])
            self._apply_edits(op)
            # What the target architecture reads, so its preview can re-apply edited
            # rules without a new plan (AC-86.4).
            op["source_level"] = level
            op["source_certifiers"] = _has_certifiers(payload)
            op["source_status"] = payload.get("status")
            ops[obj["source_id"]] = op
            self.ops.append(op)
            if self._template_leaves_out(op, obj, template):
                continue
            if error is not None:
                _block(
                    op,
                    BLOCKED,
                    f"Fabric domains could not be read ({getattr(error, 'kind', 'unverifiable')}).",
                )
                continue
            applied = self._applied_id(op_id)
            if applied:
                op["status"] = DONE
                op["destination"] = {"domain_id": applied, "name": name}
                continue
            matches = existing.get(contract.name_key(name), [])
            choice = self.decisions.get(op_id, "reuse")
            chosen = next((m for m in matches if m["id"] == choice), None)
            if matches:
                op["choices"] = [
                    {
                        "value": m["id"],
                        "label": f"Reuse existing domain '{m.get('displayName')}' ({m['id']})",
                    }
                    for m in matches
                ] + [{"value": "defer", "label": "Keep preserved (defer)"}]
                op["choice"] = choice
                op["choice_aspect"] = "reuse"
            if chosen is not None:
                op.pop("owners", None)
                op.update(
                    kind="reuse_domain",
                    requires=None,
                    destination={
                        "domain_id": chosen["id"],
                        "name": chosen.get("displayName"),
                    },
                    before={
                        "name": chosen.get("displayName"),
                        "description": chosen.get("description"),
                    },
                )
                op["after"] = dict(op["before"])
                warning = self._reuse_hierarchy_warning(
                    chosen, parent_obj, ops, fabric_domains or []
                )
                if warning:
                    op["warnings"].append(warning)
                self._plan_domain_description(op, obj, chosen, description)
                continue
            if matches and choice == "defer":
                _block(op, DEFERRED, "Deferred by decision.")
                continue
            if matches:
                _block(
                    op,
                    NEEDS_DECISION,
                    f"A Fabric domain named '{name}' already exists; choose to reuse it, "
                    "rename this domain or defer.",
                )
                # Rename: a new name creates a new domain instead.
                op.setdefault("inputs", []).append(
                    {
                        "aspect": "value",
                        "label": "Rename: a new name for a new Fabric domain",
                        "value": "",
                        "kind": "text",
                    }
                )
            hierarchy = self.decisions.get(op_id, "hierarchy")
            # An existing Fabric domain with this exact name is reused rather than
            # reshaped by the template's hierarchy rules (AC-86.2).
            if level > 2 and not matches:
                rule, why = template.domain_rule(level, _has_certifiers(payload))
                op["choices"] = [
                    {
                        "value": "tag",
                        "label": f"Represent it as the Fabric tag '{name}'",
                    },
                    {
                        "value": "promote",
                        "label": "Promote it to a top-level domain",
                    },
                    {
                        "value": "flatten",
                        "label": "Create under the top-level ancestor",
                    },
                    {"value": "defer", "label": "Keep preserved (defer)"},
                ]
                op["choice"] = hierarchy
                op["choice_aspect"] = "hierarchy"
                recommended = {"folder": "defer"}.get(rule, rule)
                op["recommendation"] = {
                    "value": recommended,
                    "label": next(
                        c["label"] for c in op["choices"] if c["value"] == recommended
                    ),
                    "confidence": "high",
                    "reason": why
                    + (
                        "; a folder is made by hand in the domain's workspace"
                        if rule == "folder"
                        else ""
                    ),
                }
                if hierarchy == "defer":
                    _block(op, DEFERRED, "Deferred by decision.")
                elif hierarchy == "tag":
                    # AC-86.2: an accepted level-3 tag; the tag follows FR-49.
                    _block(op, DEFERRED, f"Represented as the Fabric tag '{name}'.")
                    self._tag_definition(name)
                elif hierarchy not in ("flatten", "promote"):
                    _block(
                        op,
                        NEEDS_DECISION,
                        f"Purview hierarchy depth {level} exceeds Fabric's domain + subdomain; "
                        "choose a tag, promotion, flattening or deferral.",
                    )
                ancestor = obj
                while (ancestor.get("payload") or {}).get("parentId") in by_id:
                    ancestor = by_id[(ancestor.get("payload") or {}).get("parentId")]
                parent_obj = None if hierarchy == "promote" else ancestor
            elif level == 2:
                # AC-86.2: the template decides whether level 2 is a subdomain or a
                # top-level domain.
                rule, why = template.domain_rule(level, _has_certifiers(payload))
                op["template_reason"] = why
                if rule == "domain":
                    parent_obj = None
            if parent_obj is not None and parent_obj is not obj:
                parent_op = ops.get(parent_obj["source_id"])
                if parent_op is not None:
                    op["depends_on"] = [parent_op["op_id"]]
                    op["destination"]["parent"] = {"op": parent_op["op_id"]}
            if len(name) > DOMAIN_NAME_LIMIT:
                _block(
                    op,
                    BLOCKED,
                    f"The name has {len(name)} characters; Fabric allows {DOMAIN_NAME_LIMIT}. "
                    "Edit the name or defer; it is never truncated.",
                )
            if not name.strip():
                _block(op, BLOCKED, "The domain name is empty.")
            description = op["after"].get("description")
            if description and len(description) > DESCRIPTION_LIMIT:
                _block(
                    op,
                    BLOCKED,
                    f"The description has {len(description)} characters; Fabric allows "
                    f"{DESCRIPTION_LIMIT}. Supply a shorter value or defer the description.",
                )
            scope_key = (str(op["destination"]["parent"]), name.casefold())
            if scope_key in seen_names:
                _block(
                    op,
                    NEEDS_DECISION,
                    f"Another source domain is also named '{name}'; rename one.",
                )
            seen_names[scope_key] = op_id
        return ops

    def _template_leaves_out(self, op, obj, template) -> bool:
        """A draft or test domain: recommended to be left out (AC-86.2), applied only
        by the person's decision. True when it is left out."""

        why = template.left_out(obj)
        if not why:
            return False
        choice = self.decisions.get(op["op_id"], "template_rule")
        op["choices"] = [
            {"value": "leave_out", "label": "Leave it out (draft or test domain)"},
            {"value": "migrate", "label": "Migrate it"},
        ]
        op["choice"], op["choice_aspect"] = choice, "template_rule"
        op["recommendation"] = {
            "value": "leave_out",
            "label": "Leave it out (draft or test domain)",
            "confidence": "high",
            "reason": f"Template: draft and test domains are not migrated ({why}).",
        }
        if choice == "migrate":
            return False
        if choice == "leave_out":
            _block(op, DEFERRED, f"Left out by the target architecture: {why}.")
        else:
            _block(
                op,
                NEEDS_DECISION,
                f"The target architecture leaves draft and test domains out ({why}); "
                "leave it out or migrate it.",
            )
        return True

    @staticmethod
    def _reuse_hierarchy_warning(chosen, parent_obj, ops, fabric_domains):
        """Explain when a reused domain's Fabric parent differs from the Purview shape (AC-20.3)."""

        names = {d.get("id"): d.get("displayName") for d in fabric_domains}
        actual = chosen.get("parentDomainId") or None
        parent_op = ops.get(parent_obj["source_id"]) if parent_obj else None
        if parent_obj is None:
            expected, expected_label = None, "no parent"
        elif parent_op is not None and parent_op["kind"] == "reuse_domain":
            expected = parent_op["destination"].get("domain_id")
            expected_label = f"'{names.get(expected, expected)}'"
        else:
            expected, expected_label = (
                "new",
                f"the new domain '{parent_obj.get('name')}'",
            )
        if actual == expected:
            return None
        where = f"under '{names.get(actual, actual)}'" if actual else "at the top level"
        return (
            f"The reused Fabric domain sits {where}, while Purview places it under "
            f"{expected_label}. Reuse keeps the Fabric hierarchy unchanged."
        )

    def _plan_domain_description(self, domain_op, obj, existing, description) -> None:
        """Reusing a domain changes nothing unless a description update is approved (AC-19.2)."""

        op_id = f"domain_description|{obj['object_key']}"
        op = _op(
            op_id,
            "set_domain_description",
            PHASE_DEFINITIONS,
            f"Description of domain '{existing.get('displayName')}'",
            source_keys=[obj["object_key"]],
            source_hashes=[obj["payload_hash"]],
            source_label=obj.get("name"),
            destination={"domain": {"op": domain_op["op_id"]}},
            destination_label=existing.get("displayName"),
            before=existing.get("description"),
            after=description,
            requires="Fabric administrator or domain administrator",
            depends_on=[domain_op["op_id"]],
            included=False,
        )
        self._with_owners(op, [obj])
        description = op["after"]
        if not description or (existing.get("description") or "") == description:
            return
        self._apply_edits(op)
        if len(description) > DESCRIPTION_LIMIT:
            _block(
                op, BLOCKED, f"The description exceeds {DESCRIPTION_LIMIT} characters."
            )
        self.ops.append(op)

    # -- workspace -> domain (FR-25) ------------------------------------------------------
    def _asset_domains(self, asset_key: str) -> List[str]:
        # Unified Catalog data assets carry no domain of their own: an asset belongs
        # to the governance domains of the data products that include it.
        keys = [v["object_key"] for v in self._asset_views(asset_key)]
        products = self._related(keys, "related_data_product")
        return sorted(set(self._related(keys + products, "in_domain")))

    def _plan_workspace_domains(self, matches, domain_ops) -> Dict[str, Dict[str, Any]]:
        domain_op_by_key = {op["source_keys"][0]: op for op in domain_ops.values()}
        by_workspace: Dict[str, List[Dict[str, Any]]] = {}
        for match in matches:
            by_workspace.setdefault(match["item"]["workspaceId"], []).append(match)
        ops: Dict[str, Dict[str, Any]] = {}
        for workspace_id, members in sorted(by_workspace.items()):
            domains = sorted(
                {d for m in members for d in self._asset_domains(m["source_key"])}
            )
            if not domains:
                continue
            op_id = f"workspace_domain|{workspace_id}"
            choice = self.decisions.get(op_id, "domain")
            target = (
                domains[0]
                if len(domains) == 1
                else (choice if choice in domains else None)
            )
            workspace_label = self._workspace_label(workspace_id)
            op = _op(
                op_id,
                "assign_workspace_domain",
                PHASE_ASSOCIATIONS,
                f"Assign workspace {workspace_label} to a domain",
                source_keys=sorted(m["source_key"] for m in members),
                source_label=", ".join(sorted({str(m["name"]) for m in members})),
                source_hashes=sorted(
                    self.by_key[m["source_key"]]["payload_hash"]
                    for m in members
                    if m["source_key"] in self.by_key
                ),
                destination={"workspace_id": workspace_id, "domain": None},
                destination_label=f"Workspace {workspace_label}",
                requires="Fabric administrator or administrator of the target domain",
            )
            self._apply_edits(op)
            ops[workspace_id] = op
            self.ops.append(op)
            if len(domains) > 1:
                op["choices"] = [
                    {"value": d, "label": (self.by_key.get(d) or {}).get("name") or d}
                    for d in domains
                ]
                op["choice"] = choice
                op["choice_aspect"] = "domain"
                if target is None:
                    _block(
                        op,
                        NEEDS_DECISION,
                        f"Items in this workspace belong to {len(domains)} different source domains; "
                        "no domain is chosen automatically.",
                    )
                    continue
            domain_op = domain_op_by_key.get(target)
            if domain_op is None:
                _block(op, BLOCKED, "The source domain is not part of the inventory.")
                continue
            op["depends_on"] = [domain_op["op_id"]]
            op["destination"]["domain"] = {"op": domain_op["op_id"]}
            op["destination_label"] = (
                f"Workspace {workspace_label} → domain '{domain_op['destination_label']}'"
            )
            op["after"] = {"domain": domain_op["destination_label"]}
            before, error = self._read(
                f"ws_domain|{workspace_id}",
                lambda: self.fabric.get_workspace_domain(workspace_id),
            )
            op["before"] = {"domain_id": before} if error is None else None
            uncertain = []
            if error is not None:
                uncertain.append("the workspace's current domain")
            elif before and before == domain_op["destination"].get("domain_id"):
                op["status"] = NOOP
                continue
            op["irreversible"].append(
                "The prior assignment is recorded for undo; moving a workspace can change "
                "which domain tags and default label apply."
            )
            items, items_error = self._read(
                f"ws_items|{workspace_id}",
                lambda: self.fabric.list_workspace_items(workspace_id),
            )
            migrated = {m["item"]["id"] for m in members}
            if items_error is not None:
                uncertain.append("the workspace's other items")
            else:
                # Everything that moves is part of what is approved (AC-25.3, FR-12).
                op["items"] = sorted(str(i.get("id")) for i in items)
                # A lakehouse's (or mirrored database's) SQL analytics endpoint is a
                # separate item with the same name; it is part of its parent, not an
                # unrelated item (seen live).
                parents = {
                    str(i.get("displayName")) for i in items if i.get("id") in migrated
                }
                others = [
                    i
                    for i in items
                    if i.get("id") not in migrated
                    and not (
                        i.get("type") == "SQLEndpoint"
                        and str(i.get("displayName")) in parents
                    )
                ]
                if others:
                    names = ", ".join(
                        f"{i.get('displayName')} ({i.get('type')})" for i in others[:10]
                    )
                    more = f" and {len(others) - 10} more" if len(others) > 10 else ""
                    op["warnings"].append(
                        f"The whole workspace moves: {len(others)} item(s) outside the migrated "
                        f"subset move too ({names}{more})."
                    )
                scoped = self._domain_scoped_tags(items or [])
                if scoped is None:
                    uncertain.append("domain-scoped tags on its items")
                elif scoped:
                    op["warnings"].append(
                        f"{len(scoped)} domain-scoped tag assignment(s) stay applied but may not "
                        "be available for reapplication in the new domain."
                    )
            if domain_op["kind"] == "reuse_domain":
                label, label_error = self._read(
                    f"default_label|{domain_op['destination']['domain_id']}",
                    lambda: self.fabric.get_domain_default_label(
                        domain_op["destination"]["domain_id"]
                    ),
                )
                if label_error is not None:
                    uncertain.append("the target domain's default sensitivity label")
                elif label:
                    op["warnings"].append(
                        f"The target domain's default label {label} applies to new items and to "
                        "existing items when they are next updated and saved; the move itself "
                        "does not relabel every item."
                    )
            if uncertain:
                op["warnings"].append(
                    "Unverified effects: " + ", ".join(uncertain) + "."
                )
                if op["attestation"] is None:
                    _block(
                        op,
                        BLOCKED,
                        "Effects of this move cannot be verified; an authorized reviewer must "
                        "verify them and record the review before it can be approved.",
                    )
        return ops

    def _domain_scoped_tags(self, items: List[Dict[str, Any]]) -> Optional[List[str]]:
        catalog, error = self._read("tags", self.fabric.list_tags)
        if error is not None:
            return None
        scope = {t["id"]: (t.get("scope") or {}) for t in catalog or []}
        result = []
        for item in items:
            if "tags" not in item:
                return None
            for tag in item.get("tags") or []:
                if (scope.get(tag.get("id")) or {}).get("type") == "Domain":
                    result.append(tag.get("id"))
        return result

    # -- item descriptions (FR-26) ----------------------------------------------------------
    def _plan_descriptions(self, matches) -> None:
        by_item: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
        for match in matches:
            if not match["item_level"]:
                if any(
                    _description_of(v) for v in self._asset_views(match["source_key"])
                ):
                    self._defer(
                        "Table and column descriptions",
                        "No supported item-level destination; preserved, never appended to item text.",
                    )
                continue
            by_item.setdefault(
                (match["item"]["workspaceId"], match["item"]["id"]), []
            ).append(match)
        for (workspace_id, item_id), members in sorted(by_item.items()):
            values = sorted(
                {
                    d
                    for m in members
                    for d in [self._first_description(m["source_key"])]
                    if d
                }
            )
            owner_objects = [
                view for m in members for view in self._asset_views(m["source_key"])
            ]
            if not values:
                from sempy_labs.migration._purview_to_fabric._owners import contacts
                from sempy_labs.migration._purview_to_fabric._mappings import (
                    concept_target,
                )

                if concept_target(self.mappings, "owners").get("to") not in (
                    "description",
                    "ignore",
                ) or not contacts(owner_objects):
                    continue
            item = members[0]["item"]
            op_id = f"item_description|{workspace_id}/{item_id}"
            override = self.decisions.get(op_id, "value")
            current = item.get("description") or ""
            after = override if override is not None else (values[0] if values else "")
            op = _op(
                op_id,
                "set_item_description",
                PHASE_ASSOCIATIONS,
                f"Description of '{item.get('displayName')}'",
                source_keys=sorted(m["source_key"] for m in members),
                source_hashes=sorted(
                    self.by_key[m["source_key"]]["payload_hash"] for m in members
                ),
                source_label=", ".join(sorted({str(m["name"]) for m in members})),
                destination={"workspace_id": workspace_id, "item_id": item_id},
                destination_label=f"{item.get('type')} '{item.get('displayName')}'",
                before=current,
                after=after,
                requires="Contributor (write) permission on the item",
                editable=True,
            )
            self._with_owners(op, owner_objects)
            after = op["after"]
            self._apply_edits(op)
            self.ops.append(op)
            if len(values) > 1 and override is None:
                _block(
                    op,
                    BLOCKED,
                    f"{len(members)} source assets map to this item with different descriptions; "
                    "none is applied to the item automatically. Enter the value to use.",
                )
                continue
            if current == after:
                op["status"] = NOOP
                continue
            tool_value = self._applied_after(op_id)
            if tool_value is not None and current != tool_value:
                op["warnings"].append(
                    "The description was changed in Fabric after the migration wrote it; "
                    "that later change is kept unless you choose to replace it."
                )
            # A value the migration itself wrote is tool-owned and can be updated.
            if current and current != tool_value:
                overwrite = self.decisions.get(op_id, "overwrite")
                op["choices"] = [
                    {"value": "keep", "label": "Keep the existing Fabric description"},
                    {
                        "value": "overwrite",
                        "label": "Replace it with the Purview description",
                    },
                ]
                op["choice"] = "overwrite" if overwrite else "keep"
                op["choice_aspect"] = "overwrite"
                if not overwrite:
                    op["status"] = EXCLUDED
                    op["included"] = False
                    op["blockers"].append(
                        "The existing Fabric description is kept unless you choose to replace it."
                    )
            if len(after) > DESCRIPTION_LIMIT:
                _block(
                    op,
                    BLOCKED,
                    f"The description has {len(after)} characters; Fabric allows {DESCRIPTION_LIMIT}. "
                    "Edit it or exclude it; it is never truncated.",
                )

    def _first_description(self, asset_key: str) -> Optional[str]:
        for view in self._asset_views(asset_key):
            value = _description_of(view)
            if value:
                return value
        return None

    def _with_owners(self, op: Dict[str, Any], objects: List[Dict[str, Any]]) -> None:
        """Project the Owners and experts setting into an empty description only."""

        from sempy_labs.migration._purview_to_fabric._owners import describe
        from sempy_labs.migration._purview_to_fabric._mappings import concept_target

        after = op.get("after")
        before = op.get("before")
        previous = self._applied_after(op["op_id"])
        current = (
            before.get("description") if isinstance(before, dict) else before
        ) or ""
        previous_text = (
            previous.get("description") if isinstance(previous, dict) else previous
        )
        dispatched = dispatch_record(self._latest_applied_task(op["op_id"])) or {}
        remembered = dispatched.get("owners") or {}
        hashes = sorted(
            set(op.get("source_hashes") or []) | {o["payload_hash"] for o in objects}
        )
        if (
            current
            and current == previous_text
            and remembered.get("status") == "description"
            and sorted(dispatched.get("source_hashes") or []) == hashes
            and concept_target(self.mappings, "owners").get("to") == "description"
            and self.decisions.get(op["op_id"], "value") is None
        ):
            # A later kernel may have no Graph sign-in. Account for the exact
            # names this tool already wrote, rather than resolving them again.
            text, owners = current, dict(remembered)
        else:
            text, owners = describe(
                self,
                objects,
                (after.get("description") if isinstance(after, dict) else after) or "",
                current,
                previous_text,
            )
        if not owners:
            return
        op["owners"] = owners
        if owners["status"] == "description":
            op["source_hashes"] = hashes
        if isinstance(after, dict):
            after["description"] = text or None
        else:
            op["after"] = text
        op["warnings"].append(owners["reason"])
        if not text and op["kind"] in (
            "set_item_description",
            "set_domain_description",
        ):
            op.update(status=EXCLUDED, included=False)

    # -- tags (FR-29, FR-49) -----------------------------------------------------------------
    # Purview concepts a policy can map to Fabric tags (FR-93), with the relations
    # that attach them to an asset (never through its columns, AC-93.2).
    _CONCEPT_RELATIONS = (
        ("classification", ("classified_as",)),
        ("cde", ("related_critical_data_element",)),
        ("data_product", ("related_data_product",)),
        ("glossary_term", ("has_term",)),
    )

    def _mapped_tags(self, keys: List[str]) -> List[Tuple[str, str]]:
        """``[(concept, tag name)]`` for the concepts the policy maps to tags."""

        from sempy_labs.migration._purview_to_fabric import _mappings

        mappings = self.mappings
        found: List[Tuple[str, str]] = []
        for concept, relations in self._CONCEPT_RELATIONS:
            if _mappings.concept_target(mappings, concept).get("to") != "tag":
                continue
            for relation in relations:
                for to_key in self._related(keys, relation):
                    obj = self.by_key.get(to_key) or {}
                    raw = str(obj.get("name") or to_key.rsplit(":", 1)[-1])
                    short = raw.split(".")[-1].replace("_", " ").strip().title()
                    name = _mappings.tag_name(
                        mappings,
                        concept,
                        {
                            "term": raw,
                            "classification": raw,
                            "classification_short": short,
                        },
                    )
                    if name:
                        found.append((concept, name))
        return found

    def _plan_tags(self, matches, workspace_ops) -> None:
        from sempy_labs.migration._purview_to_fabric import _mappings

        wanted: Dict[Tuple[str, str], Dict[str, Any]] = {}
        names: Dict[str, str] = {}
        native = (
            _mappings.concept_target(self.mappings, "native_tag").get("to") == "tag"
        )
        usage: Dict[str, int] = {}
        for match in matches:
            keys = [v["object_key"] for v in self._asset_views(match["source_key"])]
            tags = (
                [k.split(":", 2)[2] for k in self._related(keys, "tagged")]
                if native
                else []
            )
            mapped = self._mapped_tags(keys)
            if not tags and not mapped:
                continue
            if not match["item_level"]:
                self._defer(
                    "Table and column tag assignments",
                    "Fabric tags apply to items, not tables or columns; preserved.",
                    len(tags) + len(mapped),
                )
                continue
            entry = wanted.setdefault(
                (match["item"]["workspaceId"], match["item"]["id"]),
                {"item": match["item"], "tags": set(), "sources": set(), "mapped": {}},
            )
            entry["tags"].update(tags)
            entry["sources"].add(match["source_key"])
            for concept, name in mapped:
                entry["mapped"].setdefault(name.casefold(), (concept, name))
                if concept == "glossary_term":
                    usage[name.casefold()] = usage.get(name.casefold(), 0) + 1
            for tag in tags:
                names.setdefault(tag.casefold(), tag)
        for entry in wanted.values():
            self._rank_mapped_tags(entry, usage)
            for tag in entry["tags"]:
                names.setdefault(tag.casefold(), tag)
        if not wanted:
            return
        tag_ops = self._tag_state()["ops"]
        for folded, name in sorted(names.items()):
            self._tag_definition(name)
        for (workspace_id, item_id), entry in sorted(wanted.items()):
            item = entry["item"]
            op_id = f"item_tags|{workspace_id}/{item_id}"
            current = [t.get("id") for t in item.get("tags") or []]
            tags = sorted(entry["tags"], key=str.casefold)
            deps = [tag_ops[t.casefold()]["op_id"] for t in tags]
            op = _op(
                op_id,
                "apply_item_tags",
                PHASE_ASSOCIATIONS,
                f"Tags on '{item.get('displayName')}'",
                source_keys=sorted(entry["sources"]),
                source_hashes=sorted(
                    self.by_key[k]["payload_hash"] for k in entry["sources"]
                ),
                source_label=", ".join(tags),
                destination={
                    "workspace_id": workspace_id,
                    "item_id": item_id,
                    "item_type": item.get("type"),
                    "tags": [{"op": d} for d in deps],
                },
                destination_label=f"{item.get('type')} '{item.get('displayName')}'",
                before={"tag_ids": current, "known": "tags" in item},
                after={"tags": tags},
                requires="Contributor (write) permission on the item",
                depends_on=deps,
            )
            self._apply_edits(op)
            self.ops.append(op)
            if entry.get("deferred_tags"):
                op["warnings"].append(
                    f"{len(entry['deferred_tags'])} mapped tag(s) are deferred by the "
                    f"10-per-item limit: {', '.join(entry['deferred_tags'][:5])}"
                    + ("\u2026" if len(entry["deferred_tags"]) > 5 else "")
                )
            if "tags" not in item:
                _block(
                    op,
                    BLOCKED,
                    "The item's current tags cannot be read, so the 10-tag limit cannot be checked.",
                )
                continue
            resolved = [
                tag_ops[t.casefold()]["destination"].get("tag_id") for t in tags
            ]
            additions = [t for t in resolved if t is None or t not in current]
            if not additions:
                op["status"] = NOOP
                continue
            if len(current) + len(additions) > TAGS_PER_ITEM:
                _block(
                    op,
                    BLOCKED,
                    f"The item has {len(current)} tag(s); adding {len(additions)} would exceed "
                    f"{TAGS_PER_ITEM}. Existing tags are never removed.",
                )
            domain_tags = [
                t
                for t in tags
                if (tag_ops[t.casefold()]["destination"].get("scope") or {}).get("type")
                == "Domain"
            ]
            if not domain_tags:
                continue
            # Domain tags must be available in the domain the workspace will be in
            # when the tags are applied: after a planned move, the target domain.
            move = workspace_ops.get(workspace_id)
            if move is not None:
                self.included_read.add(move["op_id"])
            if (
                move is not None
                and move["included"]
                and move["status"] not in (NOOP, DEFERRED)
                and (move["destination"].get("domain") or {}).get("op")
            ):
                op["depends_on"] = sorted(set(op["depends_on"]) | {move["op_id"]})
                target_op = self._op_by_id(move["destination"]["domain"]["op"])
                available = self._planned_domain_lineage(target_op)
                where = "the domain this workspace is being moved to"
            else:
                workspace_domain, ws_error = self._read(
                    f"ws_domain|{workspace_id}",
                    lambda: self.fabric.get_workspace_domain(workspace_id),
                )
                available = (
                    None
                    if ws_error is not None
                    else self._domain_lineage(workspace_domain)
                )
                where = "this item's workspace domain"
            for tag in domain_tags:
                scope = tag_ops[tag.casefold()]["destination"].get("scope") or {}
                if available is None:
                    _block(
                        op,
                        BLOCKED,
                        f"The workspace's domain cannot be read, so domain tag '{tag}' cannot be checked.",
                    )
                elif scope.get("domainId") not in available:
                    _block(
                        op,
                        BLOCKED,
                        f"Domain tag '{tag}' is not available in {where} (or its parent domain).",
                    )

    _TAG_RANK = ("classification", "cde", "data_product", "glossary_term")

    def _rank_mapped_tags(self, entry: Dict[str, Any], usage: Dict[str, int]) -> None:
        """Mapped tags fill what the 10-per-item limit leaves after the item's own tags
        and its native tags: classifications first, then CDEs, data products, then terms
        by how many assets use them; the rest are deferred (AC-93.3, R69)."""

        mapped = entry.pop("mapped", {})
        if not mapped:
            return
        item = entry["item"]
        current = {
            str(t.get("displayName") or t.get("name") or "").casefold()
            for t in item.get("tags") or []
        }
        own = {t.casefold() for t in entry["tags"]}
        room = TAGS_PER_ITEM - len(current | own)
        ranked = sorted(
            (
                (self._TAG_RANK.index(concept), -usage.get(folded, 0), folded, name)
                for folded, (concept, name) in mapped.items()
                if folded not in own
            )
        )
        new = [r for r in ranked if r[2] not in current]
        kept = {r[2] for r in new[: max(0, room)]} | {
            r[2] for r in ranked if r[2] in current
        }
        rest = [r[3] for r in new[max(0, room) :]]  # noqa: E203
        entry["tags"].update(r[3] for r in ranked if r[2] in kept)
        if rest:
            self._defer(
                "Mapped tags over the 10-per-item limit",
                "Ranked classifications, critical data elements, data products, then "
                "terms by usage; the rest are kept in the migration record.",
                len(rest),
            )
            entry["deferred_tags"] = rest

    def _tag_state(self) -> Dict[str, Any]:
        """The Fabric tag catalog, read once per plan, and the tag definitions planned
        so far (shared by item tags and a new mirrored database's tags)."""

        st = self.__dict__.get("_tags")
        if st is None:
            catalog, error = self._read("tags", self.fabric.list_tags)
            existing: Dict[str, List[Dict[str, Any]]] = {}
            for tag in catalog or []:
                existing.setdefault(
                    str(tag.get("displayName") or "").casefold(), []
                ).append(tag)
            st = self._tags = {
                "catalog": catalog,
                "error": error,
                "existing": existing,
                "creates": 0,
                "ops": {},
            }
        return st

    def _tag_definition(
        self, name: str, before: Optional[str] = None
    ) -> Dict[str, Any]:
        """The create or reuse operation of one Fabric tag, planned once (AC-49.1, AC-49.4).

        ``before``: plan it right before this operation rather than last, so it stays
        outside a unit that is re-planned as one block (a new mirror's operations)."""

        st = self._tag_state()
        folded = name.casefold()
        if folded in st["ops"]:
            return st["ops"][folded]
        catalog, error, existing = st["catalog"], st["error"], st["existing"]

        op_id = f"tag|{folded}"
        op = _op(
            op_id,
            "create_tag",
            PHASE_DEFINITIONS,
            f"Tag '{name}'",
            source_keys=[f"data_map:asset_tag:{name}"],
            source_label=name,
            destination={"name": name, "scope": {"type": "Tenant"}},
            destination_label=f"Tenant tag '{name}'",
            after={"name": name, "scope": "Tenant"},
            requires="Fabric administrator (tenant tags) or domain administrator (domain tags)",
        )
        self._apply_edits(op)
        st["ops"][folded] = op
        at = next(
            (i for i, o in enumerate(self.ops) if before and o["op_id"] == before), None
        )
        if at is None:
            self.ops.append(op)
        else:
            self.ops.insert(at, op)
        if error is not None:
            _block(
                op,
                BLOCKED,
                f"Fabric tags could not be read ({getattr(error, 'kind', 'unverifiable')}).",
            )
            return op
        applied = self._applied_id(op_id)
        if applied:
            op["status"] = DONE
            recorded = dispatch_record(self._latest_applied_task(op_id)) or {}
            if recorded.get("kind") == "reuse_tag":
                op.update(kind="reuse_tag", requires=None)
            # A reused tag keeps its own scope; read it back by identity.
            known = next((t for t in catalog or [] if t.get("id") == applied), None)
            op["destination"] = {
                "tag_id": applied,
                "name": name,
                "scope": (known or {}).get("scope") or {"type": "Tenant"},
            }
            return op
        if len(name) > TAG_NAME_LIMIT or not _TAG_NAME.match(name):
            _block(
                op,
                BLOCKED,
                f"'{name}' is not a valid Fabric tag name (up to {TAG_NAME_LIMIT} characters, "
                "letters or digits required, no leading space); it is never truncated.",
            )
            return op
        matches_ = existing.get(folded, [])
        choice = self.decisions.get(op_id, "reuse")
        # Purview tag names cannot contain spaces ("Supply_Chain"), so a Fabric tag
        # that differs only in separators ("Supply Chain") is offered for explicit
        # reuse instead of silently creating a near-duplicate (AC-49.1).
        similar = (
            []
            if matches_
            else [
                t
                for key, tags in existing.items()
                if _tag_key(key) == _tag_key(folded)
                for t in tags
            ]
        )
        if similar:
            op["choices"] = [
                {
                    "value": t["id"],
                    "label": f"Reuse {self._scope_label(t)} tag '{t.get('displayName')}' ({t['id']})",
                }
                for t in similar
            ] + [{"value": "create", "label": f"Create a new tag '{name}'"}]
            op["choice"], op["choice_aspect"] = choice, "reuse"
            if choice is None:
                names_ = ", ".join(f"'{t.get('displayName')}'" for t in similar)
                _block(
                    op,
                    NEEDS_DECISION,
                    f"Fabric already has {names_}, which differs from '{name}' only in "
                    "spaces, hyphens or underscores; choose to reuse it or create a new tag.",
                )
                return op
            matches_ = [t for t in similar if t["id"] == choice]
        if len(matches_) == 1 and choice is None:
            choice = matches_[0]["id"]
        chosen = next((t for t in matches_ if t["id"] == choice), None)
        if matches_ and not similar:
            op["choices"] = [
                {
                    "value": t["id"],
                    "label": f"Reuse {self._scope_label(t)} tag '{t.get('displayName')}' ({t['id']})",
                }
                for t in matches_
            ]
            op["choice"] = choice
            op["choice_aspect"] = "reuse"
        if chosen is not None:
            op.update(
                kind="reuse_tag",
                requires=None,
                destination={"tag_id": chosen["id"], "scope": chosen.get("scope")},
                destination_label=f"{self._scope_label(chosen).capitalize()} tag '{chosen.get('displayName')}' ({chosen['id']})",
                before={"tag_id": chosen["id"]},
                after={"tag_id": chosen["id"]},
            )
        elif matches_:
            _block(
                op,
                NEEDS_DECISION,
                f"{len(matches_)} Fabric tags named '{name}' exist in different scopes; choose one.",
            )
        else:
            st["creates"] += 1
            if len(catalog or []) + st["creates"] > TENANT_TAG_LIMIT:
                _block(
                    op,
                    BLOCKED,
                    f"Creating it would exceed the tenant limit of {TENANT_TAG_LIMIT} tags.",
                )
        return op

    def _op_by_id(self, op_id: str) -> Optional[Dict[str, Any]]:
        return next((o for o in self.ops if o["op_id"] == op_id), None)

    def _domain_lineage(self, domain_id: Optional[str]) -> set:
        """A domain and its ancestors: domain tags of each are available in it."""

        domains, _ = self._read("domains", self.fabric.list_domains)
        parents = {d.get("id"): d.get("parentDomainId") for d in domains or []}
        lineage: set = set()
        while domain_id and domain_id not in lineage:
            lineage.add(domain_id)
            domain_id = parents.get(domain_id)
        return lineage

    def _planned_domain_lineage(self, domain_op: Optional[Dict[str, Any]]) -> set:
        """Lineage of the domain a domain operation creates or reuses.

        A domain the tool has yet to create has no tags of its own; only its
        existing ancestors' tags are available in it.
        """

        if domain_op is None:
            return set()
        destination = domain_op["destination"]
        if destination.get("domain_id"):
            return self._domain_lineage(destination["domain_id"])
        parent = destination.get("parent")
        if isinstance(parent, dict) and parent.get("op"):
            return self._planned_domain_lineage(self._op_by_id(parent["op"]))
        return self._domain_lineage(parent) if parent else set()

    @staticmethod
    def _scope_label(tag: Dict[str, Any]) -> str:
        scope = tag.get("scope") or {}
        if scope.get("type") == "Domain":
            return f"domain ({scope.get('domainId')})"
        return "tenant"

    # -- sensitivity labels (FR-27, FR-28) ---------------------------------------------------
    def _plan_labels(self, matches) -> None:
        by_item: Dict[Tuple[str, str], List[Tuple[Dict[str, Any], str]]] = {}
        for match in matches:
            views = self._asset_views(match["source_key"])
            for view in views:
                label, local = source_label_of(view)
                if local:
                    self._defer(
                        "Local (non-global) sensitivity classifications",
                        "Not an Information Protection label; preserved, never assigned.",
                    )
                if label and match["item_level"]:
                    by_item.setdefault(
                        (match["item"]["workspaceId"], match["item"]["id"]), []
                    ).append((match, label))
                elif label:
                    self._defer(
                        "Table and column sensitivity labels",
                        "No exact item-equivalent assignment; never rolled up to the item.",
                    )
            columns = [
                k for k in self._related([v["object_key"] for v in views], "has_column")
            ]
            if any(
                source_label_of(self.by_key[c])[0] for c in columns if c in self.by_key
            ):
                self._defer(
                    "Table and column sensitivity labels",
                    "No exact item-equivalent assignment; never rolled up to the item.",
                )
        if not by_item:
            return
        labels, labels_error = self._read("labels", self.fabric.list_labels)
        priority = {str(lab["id"]).lower(): lab.get("priority") for lab in labels or []}
        for (workspace_id, item_id), entries in sorted(by_item.items()):
            match = entries[0][0]
            item = match["item"]
            targets = sorted({label.lower() for _, label in entries})
            op_id = f"item_label|{workspace_id}/{item_id}"
            op = _op(
                op_id,
                "set_item_label",
                PHASE_ASSOCIATIONS,
                f"Sensitivity label on '{item.get('displayName')}'",
                source_keys=sorted({m["source_key"] for m, _ in entries}),
                source_hashes=sorted(
                    {self.by_key[m["source_key"]]["payload_hash"] for m, _ in entries}
                ),
                source_label=", ".join(targets),
                destination={
                    "workspace_id": workspace_id,
                    "item_id": item_id,
                    "item_type": item.get("type"),
                },
                destination_label=f"{item.get('type')} '{item.get('displayName')}'",
                after={"label_id": targets[0]},
                requires="Fabric administrator with usage rights for the label (user identity)",
            )
            self._apply_edits(op)
            self.ops.append(op)
            if str(item.get("type") or "").lower() in _PROPAGATING_TYPES:
                op["irreversible"].append(
                    "The label also applies to automatically generated related items (for example "
                    "the SQL analytics endpoint or default semantic model); removing it later does "
                    "not necessarily remove it from them."
                )
            if len(targets) > 1:
                _block(
                    op,
                    BLOCKED,
                    "Source assets mapped to this item carry different labels.",
                )
                continue
            if self.fabric.is_service_principal():
                _block(
                    op,
                    BLOCKED,
                    "Label assignment requires a user identity; it is not attempted as a service principal.",
                )
            current, current_error = self._read(
                f"label|{workspace_id}/{item_id}",
                lambda: self.fabric.get_item_label(workspace_id, item_id),
            )
            op["before"] = {"label_id": current} if current_error is None else None
            if labels_error is None and targets[0] not in priority:
                _block(
                    op, BLOCKED, "The label is not a sensitivity label of this tenant."
                )
                continue
            if current_error is None and current and current.lower() == targets[0]:
                op["status"] = NOOP
                continue
            unverified = []
            if labels_error is not None:
                unverified.append(
                    "the label exists in this tenant and your label policy"
                )
            if current_error is not None:
                unverified.append("the item's current label")
            elif current:
                old, new = priority.get(current.lower()), priority.get(targets[0])
                if old is None or new is None or new <= old:
                    _block(
                        op,
                        BLOCKED,
                        "The item already has a different label whose relative protection is "
                        "unknown or higher; it is never replaced or downgraded automatically.",
                    )
            if unverified:
                op["warnings"].append("Unverified: " + "; ".join(unverified) + ".")
                if op["attestation"] is None:
                    _block(
                        op,
                        BLOCKED,
                        "An authorized reviewer must verify "
                        + " and ".join(unverified)
                        + " and record the review before this label can be approved.",
                    )

    # -- deferred metadata (FR-29) ----------------------------------------------------------------
    def _plan_deferred(self) -> None:
        from sempy_labs.migration._purview_to_fabric import _mappings

        mapped = {
            concept
            for concept, _ in self._CONCEPT_RELATIONS
            if _mappings.concept_target(self.mappings, concept).get("to") == "tag"
        }
        as_tags = (
            "Mapped to Fabric tags by the policy where it is on an item (FR-93); its "
            "definition, owners and status stay in the migration record."
        )
        counts: Dict[str, int] = {}
        for obj in self.objects:
            counts[obj["object_type"]] = counts.get(obj["object_type"], 0) + 1
        for object_type, label, reason in (
            (
                "glossary_term",
                "Glossary terms (Data Map)",
                "No native glossary in this release. Later by default; optional tag mapping by policy.",
            ),
            (
                "term",
                "Glossary terms (Unified Catalog)",
                "No native glossary in this release. Later by default; optional tag mapping by policy.",
            ),
            (
                "critical_data_element",
                "Critical data elements",
                "Preserved; never turned into terms. Later by default; optional tag mapping by policy.",
            ),
            (
                "classification",
                "Classification definitions",
                "Preserved; never turned into labels. Later by default; optional tag mapping by policy.",
            ),
            (
                "collection",
                "Collections",
                "Preserved; no grants or domain substitution.",
            ),
            (
                "policy",
                "Governance policies",
                "Preserved; no grants or policy translation.",
            ),
            ("objective", "OKRs", "Preserved; no Fabric destination."),
            ("custom_attribute_template", "Custom attribute templates", "Preserved."),
            (
                "glossary_category",
                "Glossary categories (Data Map)",
                "No native glossary in this release; never turned into tags.",
            ),
            (
                "lineage_process",
                "Lineage processes",
                "Preserved with inputs and outputs; lineage is not migrated.",
            ),
            (
                "data_product",
                "Data products",
                "Preserved; no lakehouse, share or domain substitute.",
            ),
        ):
            concept = {
                "glossary_term": "glossary_term",
                "term": "glossary_term",
                "critical_data_element": "cde",
                "classification": "classification",
                "data_product": "data_product",
            }.get(object_type)
            if concept in mapped:
                reason = as_tags
            if counts.get(object_type):
                self._defer(label, reason, counts[object_type])
        relation_counts: Dict[str, int] = {}
        for rel in self.relationships:
            relation_counts[rel["relation"]] = (
                relation_counts.get(rel["relation"], 0) + 1
            )
        for relation, label, reason in (
            (
                "has_term",
                "Term assignments",
                "Preserved. Later by default; optional tag mapping by policy.",
            ),
            (
                "related_term",
                "Term assignments",
                "Preserved. Later by default; optional tag mapping by policy.",
            ),
            (
                "classified_as",
                "Classification assignments",
                "Preserved; no label stand-in. Later by default; optional tag mapping by policy.",
            ),
            (
                "contact",
                "Owners and contacts",
                "Preserved; never turned into permissions.",
            ),
        ):
            concept = {
                "has_term": "glossary_term",
                "related_term": "glossary_term",
                "classified_as": "classification",
            }.get(relation)
            if concept in mapped:
                reason = as_tags
            if relation_counts.get(relation):
                self._defer(label, reason, relation_counts[relation])
        endorsed = [
            o
            for o in self.objects
            if o["object_type"] == "data_product"
            and (o.get("payload") or {}).get("endorsed")
        ]
        if endorsed:
            self._defer(
                "Data-product endorsement",
                "Review endorsement of the matched items in Fabric yourself; members are never "
                "promoted or certified automatically.",
                len(endorsed),
            )

    # -- superseding generations (AC-13.2, AC-31.4) -----------------------------------------
    def _rename(self, mapping: Dict[str, str]) -> None:
        for op in self.ops:
            op["op_id"] = mapping.get(op["op_id"], op["op_id"])
            op["depends_on"] = [mapping.get(d, d) for d in op["depends_on"]]
            op["destination"] = _rewrite_refs(op["destination"], mapping)

    def _supersede(self) -> None:
        """Keep each operation on its latest generation; propose a new one for changes.

        Once an operation has been applied (or reversed), a different proposal for
        the same source and destination is a new, unapproved *superseding*
        operation with its own history; the earlier record stays as it was.
        """

        current = {}
        for op in self.ops:
            op.setdefault("base_op", op["op_id"])
            latest = self._latest_task(op["op_id"])
            if latest is not None and latest["task_id"] != op["op_id"]:
                current[op["op_id"]] = latest["task_id"]
        self._rename(current)
        for op in topological(self.ops):
            latest = self._latest_task(op["base_op"])
            if latest is None or op["status"] in (NOOP, DONE):
                continue
            status = latest.get("status")
            if status == contract.APPLIED:
                applied_fp = next(
                    (
                        o.get("core_fingerprint") or o.get("fingerprint")
                        for o in reversed(latest.get("outcomes") or [])
                        if o.get("status") == contract.APPLIED
                    ),
                    None,
                )
                if applied_fp == fingerprint(op):
                    continue
            elif status != contract.REVERSED:
                continue
            generation = self.chains[op["base_op"]][-1][0] + 1
            new_id = generation_id(op["base_op"], generation)
            op["supersedes"] = latest["task_id"]
            if status == contract.REVERSED:
                op["warnings"].append(
                    "The earlier change was reversed; applying it again is new work that needs approval."
                )
            else:
                op["warnings"].append(
                    "Replaces an earlier applied change, whose record is kept; it needs its own approval."
                )
                if self._effect_kept(latest) is False:
                    op["warnings"].append(
                        "The earlier change was altered in Fabric after the migration; approving "
                        "this would replace that later change."
                    )
            self._rename({op["op_id"]: new_id})
            if (
                status == contract.APPLIED
                and op["status"] == READY
                and self._effect_kept(latest) is False
            ):
                # Someone changed it in Fabric after the migration: never overwrite that
                # change without an explicit decision (FR-31, AC-12.x).
                overwrite = self.decisions.get(new_id, "overwrite")
                op["choices"] = [
                    {"value": "keep", "label": "Keep the change made in Fabric"},
                    {
                        "value": "overwrite",
                        "label": "Apply the migration's value again",
                    },
                ]
                op["choice"] = "overwrite" if overwrite else "keep"
                op["choice_aspect"] = "overwrite"
                if not overwrite:
                    op["status"] = EXCLUDED
                    op["included"] = False
                    op["blockers"].append(
                        "This was changed in Fabric after the migration applied it; that change is "
                        "kept unless you choose to apply the migration's value again."
                    )

    # -- assignment, waves and priorities (FR-44, FR-52, FR-53) -------------------------------
    def _org_record(self, subject: str, aspect: str) -> Optional[Dict[str, Any]]:
        record = self.decisions.record(subject, aspect)
        if record is None or (record.get("destination") or {}).get("value") in (
            None,
            "",
            {},
        ):
            return None
        return record

    def _assignee_binding(self, assignment: Any) -> Optional[Dict[str, Any]]:
        if isinstance(assignment, dict):
            principal = assignment.get("principal")
            if isinstance(principal, dict) and principal.get("object_id"):
                return None
            name = assignment.get("actor")
        else:
            name = assignment
        if not isinstance(name, str) or not name.strip():
            return None
        record = self.decisions.record(assignee_subject(name), "bind")
        value = ((record or {}).get("destination") or {}).get("value")
        return value if isinstance(value, dict) and value.get("object_id") else None

    def _apply_organization(self) -> None:
        """Attach the recorded assignment, wave and customer priority to each operation.

        None of these grants access or approval (AC-44.4): they organize the work.
        Missing priority or usage information stays unknown, never inferred (AC-52.3).
        """

        for op in self.ops:
            self.organize_fields(op)
            self._organize_conflicts(op)

    def organize_fields(self, op: Dict[str, Any]) -> None:
        """Assignment, assignee binding, wave and priority of one operation."""

        rank = {level: i for i, level in enumerate(PRIORITY_LEVELS)}
        base = op.get("base_op", op["op_id"])
        assign = self._org_record(base, "assign")
        op["assignment"] = (assign["destination"]["value"] if assign else None) or None
        # A name-only assignee is matched by the identity it was bound to once
        # that person connected; the binding is not part of the assignment, so
        # it never voids an approval.
        binding = self._assignee_binding(op["assignment"])
        op.pop("assignee_binding", None)
        if binding:
            op["assignee_binding"] = binding
        op["assignment_history"] = [
            {
                "value": (r.get("destination") or {}).get("value"),
                "by": (r.get("provenance") or {}).get("actor"),
                "at": (r.get("provenance") or {}).get("decided_at"),
            }
            for r in self.decisions.history(base, "assign")
        ]
        wave = self._org_record(base, "wave")
        op["wave"] = wave["destination"]["value"] if wave else None
        candidates = []
        for subject, basis in [(base, "operation")] + [
            (key, "asset") for key in op.get("source_keys") or []
        ]:
            record = self._org_record(subject, "priority")
            if record is None:
                continue
            value = record["destination"]["value"]
            level = value.get("level") if isinstance(value, dict) else value
            if level not in rank:
                continue
            candidates.append(
                dict(
                    value if isinstance(value, dict) else {"level": level},
                    level=level,
                    basis=(
                        basis
                        if basis == "operation"
                        else f"asset '{(self.by_key.get(subject) or {}).get('name') or subject}'"
                    ),
                    by=(record.get("provenance") or {}).get("actor"),
                    at=(record.get("provenance") or {}).get("decided_at"),
                )
            )
        # An operation's own priority wins; otherwise its most critical source asset.
        explicit = [c for c in candidates if c["basis"] == "operation"]
        op["priority"] = (
            explicit or sorted(candidates, key=lambda c: rank[c["level"]]) or [None]
        )[0]

    def _organize_conflicts(self, op: Dict[str, Any]) -> None:
        base = op.get("base_op", op["op_id"])
        # Includes asset-keyed decisions (match, asset priority) the op depends on.
        subjects = {base, op["op_id"], *(op.get("source_keys") or [])}
        conflicts = [
            (aspect, group)
            for (subject, aspect), group in self.decisions.conflicts.items()
            if subject in subjects
        ]
        for aspect, group in conflicts:
            who = ", ".join(
                sorted({str((r.get("provenance") or {}).get("actor")) for r in group})
            )
            message = (
                f"Conflicting changes to '{aspect}' were made from the same earlier state "
                f"(by {who}); neither is applied silently. Record the intended value again."
            )
            if op["status"] in (DONE, NOOP):
                # Completed work stays complete; the conflict only needs a new record.
                op["warnings"].append(message)
            else:
                _block(op, NEEDS_DECISION, message)

    # -- dependencies (AC-10.1, AC-16.3) ------------------------------------------------------
    def _propagate_dependencies(self) -> None:
        propagate_dependencies(self.ops)


def propagate_dependencies(ops: List[Dict[str, Any]]) -> None:
    """Work waiting for excluded, deferred, blocked or undecided work is not ready."""

    for op in ops:
        # Ready only with every required input (an undone change planned again once
        # came back ready without its connection).
        if op["status"] == READY:
            for reason in dict.fromkeys(REQUIRED_INPUTS[a] for a in missing_inputs(op)):
                if reason not in op["blockers"]:
                    _block(op, NEEDS_DECISION, reason)
                else:
                    op["status"] = NEEDS_DECISION
    by_id = {op["op_id"]: op for op in ops}
    changed = True
    while changed:
        changed = False
        for op in ops:
            if op["status"] in (DEFERRED, EXCLUDED, NOOP, DONE) or not op["included"]:
                continue
            # Work with its own open decision or blocker is held with a deferred
            # prerequisite too: it asks nothing until the prerequisite is back (a
            # deferred mirror's start was still listed as a manual task).
            waits = op["status"] in (BLOCKED, NEEDS_DECISION)
            for dep_id in op["depends_on"]:
                dep = by_id.get(dep_id)
                if dep is None or dep["status"] == DONE:
                    continue
                if not dep["included"] or dep["status"] in (EXCLUDED, DEFERRED):
                    op["status"] = DEFERRED
                    op["blockers"].insert(
                        0,
                        f"Deferred: its prerequisite '{dep['title']}' is excluded or deferred.",
                    )
                    changed = True
                    break
                if waits:
                    continue
                if dep["status"] in (BLOCKED, NEEDS_DECISION):
                    _block(
                        op,
                        BLOCKED,
                        f"Waiting for its prerequisite '{dep['title']}' ({dep['status']}).",
                    )
                    changed = True
                    break
    for op in ops:
        if not op["included"] and op["status"] == READY:
            op["status"] = EXCLUDED


def topological(ops: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Operations ordered so every prerequisite comes first (stable otherwise)."""

    by_id = {op["op_id"]: op for op in ops}
    ordered, seen = [], set()

    def visit(op, stack=()):
        if op["op_id"] in seen or op["op_id"] in stack:
            return
        for dep in op["depends_on"]:
            if dep in by_id:
                visit(by_id[dep], stack + (op["op_id"],))
        seen.add(op["op_id"])
        ordered.append(op)

    for op in ops:
        visit(op)
    return ordered
