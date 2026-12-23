"""Plan revisions stored in pieces (state contract version 2).

A plan record holds a revision's identity and summary. Its operations are rows of
the ``plan_operations`` collection, one per operation, and a revision writes only
the operations that differ from the revision it was derived from (its parent):

* a **base** revision writes every operation, with its position;
* a **delta** revision writes the operations whose content changed and records,
  in ``storage``, which operations left the plan and where new ones were inserted;
* ``storage["parent"]`` and ``storage["base"]`` link a revision to the revisions
  it is made of (its chain, base first), so it is read back from exactly those
  rows, in pieces if needed.

A new base is written when there is no parent this session knows, the inventory
changed, the chain grew long, or the rows written since the base would outgrow a
base (compaction). Every row carries the hash of its operation, and a revision read
back is checked against its operation count, row hashes and plan signature, so a
plan is never silently assembled from incomplete or altered rows.
"""

from typing import Any, Dict, Iterable, List, Optional, Tuple

from sempy_labs.migration._purview_to_fabric import _contract as contract

# Revisions in a chain before a new base is written.
MAX_CHAIN = 100
# Insertions and removals a delta records; beyond this a base is written.
MAX_REORDER = 500


class PlanStorageError(contract.StateCompatibilityError):
    """A plan revision cannot be read back exactly from its stored rows."""


# What a session derives about an operation from the adopted policy (FR-92): its
# outcome and rule, and whether a review status hides it. Recomputed by every plan from
# the recorded policy, so it is not part of a stored row: changing the policy (or
# adopting a profile) then rewrites only the operations it actually changes.
DERIVED_FIELDS = ("policy", "review_hidden")


def stored_form(op: Dict[str, Any]) -> Dict[str, Any]:
    """An operation as its row stores it (without the derived fields)."""

    if not any(k in op for k in DERIVED_FIELDS):
        return op
    return {k: v for k, v in op.items() if k not in DERIVED_FIELDS}


def op_hash(op: Dict[str, Any]) -> str:
    return contract.payload_hash(stored_form(op))


def storage(plan: Dict[str, Any]) -> Dict[str, Any]:
    return plan.get("storage") or {}


def is_stored(plan: Optional[Dict[str, Any]]) -> bool:
    """Whether the operations of ``plan`` can be read back."""

    return bool(plan) and (
        "operations" in plan
        or storage(plan).get("format") == contract.PLAN_STORAGE_FORMAT
    )


class PlanIndex:
    """What a delta is computed from: the operation order and hashes of one revision."""

    def __init__(
        self,
        plan: Dict[str, Any],
        chain: List[str],
        order: List[str],
        hashes: Dict[str, str],
    ):
        self.plan_id = plan["plan_id"]
        self.snapshot_id = plan.get("snapshot_id")
        self.chain = list(chain)
        self.since_base = int(storage(plan).get("since_base") or 0)
        self.order = order
        self.hashes = hashes


def _reorder(
    old: List[str], new: List[str]
) -> Optional[Tuple[List[str], List[List[Optional[str]]]]]:
    """``(removed, added)`` turning ``old`` into ``new``, or None when the operations
    both keep moved (a base is written then). ``added`` is ``[op_id, after]`` in
    ``new`` order, ``after`` being the preceding operation (None: first)."""

    if old == new:
        return [], []
    old_set, new_set = set(old), set(new)
    if [x for x in new if x in old_set] != [x for x in old if x in new_set]:
        return None
    removed = [x for x in old if x not in new_set]
    added = [
        [x, new[i - 1] if i else None] for i, x in enumerate(new) if x not in old_set
    ]
    if len(removed) + len(added) > MAX_REORDER:
        return None
    return removed, added


def _apply_reorder(
    order: List[str], removed: Iterable[str], added: Iterable[List[Optional[str]]]
) -> List[str]:
    gone = set(removed)
    result = [x for x in order if x not in gone]
    for op_id, after in added:
        result.insert(0 if after is None else result.index(after) + 1, op_id)
    return result


def write_revision(
    state: contract.MigrationState,
    plan: Dict[str, Any],
    operations: List[Dict[str, Any]],
    parent: Optional[PlanIndex],
) -> Tuple[Dict[str, Any], PlanIndex]:
    """Put a plan record and the rows of its operations; returns both saved forms.

    ``parent`` is the revision the operations were derived from (None: write a base).
    """

    order = [op["op_id"] for op in operations]
    if len(set(order)) != len(order):
        raise ValueError("A plan cannot hold the same operation twice.")
    hashes = {op["op_id"]: op_hash(op) for op in operations}
    reorder = None
    changed: List[int] = []
    base = (
        parent is None
        or parent.snapshot_id != plan.get("snapshot_id")
        or len(parent.chain) >= MAX_CHAIN
    )
    if not base:
        reorder = _reorder(parent.order, order)
        changed = [
            i
            for i, op_id in enumerate(order)
            if parent.hashes.get(op_id) != hashes[op_id]
        ]
        base = reorder is None or parent.since_base + len(changed) > len(operations)
    if base:
        written = list(range(len(operations)))
        chain = [plan["plan_id"]]
        plan["storage"] = {
            "format": contract.PLAN_STORAGE_FORMAT,
            "base": plan["plan_id"],
            "depth": 1,
            "written": len(written),
            "since_base": 0,
        }
    else:
        written = changed
        removed, added = reorder
        chain = parent.chain + [plan["plan_id"]]
        plan["storage"] = {
            "format": contract.PLAN_STORAGE_FORMAT,
            "base": parent.chain[0],
            "parent": parent.plan_id,
            "depth": len(chain),
            "written": len(written),
            "since_base": parent.since_base + len(written),
        }
        if removed:
            plan["storage"]["removed"] = removed
        if added:
            plan["storage"]["added"] = added
    plan["operation_count"] = len(operations)
    for i in written:
        state.put(
            "plan_operations",
            contract.make_plan_operation(
                plan, stored_form(operations[i]), i, hashes[operations[i]["op_id"]]
            ),
        )
    saved = state.put("plans", plan)
    return saved, PlanIndex(saved, chain, order, hashes)


def chain_of(
    plan: Dict[str, Any], headers: Dict[str, Dict[str, Any]]
) -> List[Dict[str, Any]]:
    """The plan records a revision is made of, base first."""

    result = [plan]
    parent = storage(plan).get("parent")
    while parent:
        header = headers.get(parent)
        if header is None or len(result) > MAX_CHAIN * 4:
            raise PlanStorageError(
                f"Plan revision {plan.get('revision')} is derived from a revision "
                f"({parent}) that is missing from the saved state."
            )
        result.append(header)
        parent = storage(header).get("parent")
    result.reverse()
    if storage(result[0]).get("base") != result[0]["plan_id"]:
        raise PlanStorageError(
            f"Plan revision {plan.get('revision')} has no complete base revision."
        )
    return result


def _order(chain: List[Dict[str, Any]], base_rows: List[Dict[str, Any]]) -> List[str]:
    order = [r["op_id"] for r in sorted(base_rows, key=lambda r: int(r["position"]))]
    for header in chain[1:]:
        info = storage(header)
        if info.get("removed") or info.get("added"):
            order = _apply_reorder(
                order, info.get("removed") or [], info.get("added") or []
            )
    return order


def _by_plan(rows: Iterable[Dict[str, Any]]) -> Dict[str, Dict[str, Dict[str, Any]]]:
    grouped: Dict[str, Dict[str, Dict[str, Any]]] = {}
    for row in rows:
        grouped.setdefault(row["plan_id"], {})[row["op_id"]] = row
    return grouped


def index_of(
    plan: Dict[str, Any], chain: List[Dict[str, Any]], rows: Iterable[Dict[str, Any]]
) -> Optional[PlanIndex]:
    """The order and operation hashes of ``plan`` from index rows of its chain
    (``plan_id``, ``op_id``, ``position``, ``op_hash``; no operations needed), or None
    when they do not make up the plan.

    A delta written against it stays exact: an operation whose saved hash differs
    from the new one is written again, and a saved row whose content does not match
    its hash is refused when the plan is read.
    """

    grouped = _by_plan(rows)
    base_rows = list((grouped.get(chain[0]["plan_id"]) or {}).values())
    try:
        order = _order(chain, base_rows)
    except ValueError:
        return None
    hashes: Dict[str, str] = {}
    for header in chain:
        for op_id, row in (grouped.get(header["plan_id"]) or {}).items():
            hashes[op_id] = row["op_hash"]
    if len(order) != plan.get("operation_count") or any(o not in hashes for o in order):
        return None
    return PlanIndex(plan, [h["plan_id"] for h in chain], order, hashes)


def assemble(
    plan: Dict[str, Any], chain: List[Dict[str, Any]], rows: Iterable[Dict[str, Any]]
) -> List[Dict[str, Any]]:
    """The operations of ``plan`` from the rows of its chain, checked.

    Raises
    ------
    PlanStorageError
        When rows are missing, altered, or do not make up the saved plan.
    """

    grouped = _by_plan(rows)
    base_rows = list((grouped.get(chain[0]["plan_id"]) or {}).values())
    order = _order(chain, base_rows)
    latest: Dict[str, Dict[str, Any]] = {}
    for header in chain:
        latest.update(grouped.get(header["plan_id"]) or {})
    problem = None
    operations = []
    for op_id in order:
        row = latest.get(op_id)
        if row is None:
            problem = f"operation {op_id} has no saved row"
            break
        if op_hash(row["operation"]) != row["op_hash"]:
            problem = f"the saved row of operation {op_id} was altered"
            break
        operations.append(row["operation"])
    expected = plan.get("operation_count")
    if problem is None and expected is not None and len(operations) != expected:
        problem = f"{len(operations)} of {expected} operations were found"
    if (
        problem is None
        and plan.get("signature")
        and plan.get("kind", "migration") == "migration"
        and contract.plan_signature(operations) != plan["signature"]
    ):
        problem = "the operations do not match the saved plan signature"
    if problem is not None:
        raise PlanStorageError(
            f"Plan revision {plan.get('revision')} cannot be read back exactly: "
            f"{problem}. Build the plan again; nothing was changed."
        )
    return operations


def pick(
    plan: Dict[str, Any],
    chain: List[Dict[str, Any]],
    rows: Iterable[Dict[str, Any]],
    op_ids: Iterable[str],
) -> Dict[str, Dict[str, Any]]:
    """``{op_id: operation}`` of some operations of ``plan``, from the rows of its chain
    for those operations only; operations not in the plan are left out."""

    wanted = set(op_ids)
    grouped = _by_plan(rows)
    latest: Dict[str, Tuple[int, Dict[str, Any]]] = {}
    removed: Dict[str, int] = {}
    for position, header in enumerate(chain):
        for op_id, row in (grouped.get(header["plan_id"]) or {}).items():
            if op_id in wanted:
                latest[op_id] = (position, row)
        for op_id in storage(header).get("removed") or []:
            removed[op_id] = position
    result = {}
    for op_id, (position, row) in latest.items():
        if removed.get(op_id, -1) > position:
            continue  # a later revision removed it
        if op_hash(row["operation"]) != row["op_hash"]:
            raise PlanStorageError(
                f"The saved row of operation {op_id} in plan revision "
                f"{plan.get('revision')} was altered."
            )
        result[op_id] = row["operation"]
    return result
