"""Run test-kit cases (``expected[area][case]``) against the live tenant.

A case is data; this module interprets it, so new fixtures need no harness code.
Case contract (every key optional unless stated):

``persona``
    Persona name from ``facts.personas`` (default ``facts.operator``).
``state``
    Name of a shared migration state; cases with the same name share one state store
    in run order (evolution rounds, handoffs). Default: a fresh state per case.
``mutate_round``
    Run the kit's mutation command for this round first (``facts.mutate_command``,
    default ``python -m pv2fab_testkit.mutate {round}``).
``inventory``
    Force (``true``) or skip (``false``) an inventory. By default a case inventories
    only when it needs a current read: its persona's first case in a state, a
    mutation round, or a ``changes`` / ``max_inventory_seconds`` expectation. A new
    state of the operator starts from the operator's inventory of the current round,
    so the whole account is read once per round instead of once per case.
``decisions``
    ``[{"op": <op selector>, "aspect": str, "value": any}]`` recorded before approval.
``critical``
    Qualified names (or names) the customer designates as critical (AC-06.4, FR-52);
    partner consideration and readiness refer to them.
``attest_prereqs``
    Default true: guided landing prerequisites are recorded as done by the operator.
``execute``
    ``true`` or ``{"kinds": [...], "op": <op selector>}``: approve the matching ready
    operations inside ``facts.write_scope`` and run them; a rerun must write nothing.
``undo``
    Default true. After execution, plan, approve and run the undo of everything the
    tool did in this state (earlier ``undo: false`` cases of the same state included);
    the reviews the tool asks for are recorded by the harness unless
    ``attest_reviews`` is false. A repeated undo must write nothing, and the in-scope
    Fabric snapshot must equal the one taken before the state's first execution.
``expect``
    Assertions, see :func:`check`.

An op selector is ``{"kind": str, "source": <qualified name or name>, "op_id_prefix": str}``.
"""

import os
import re
import shlex
import shutil
import subprocess
import sys
import time
from typing import Any, Dict, List, Optional

from tests.purview_to_fabric.live import harness

READY = "ready"
# Operations on a workspace or the tenant that list every asset they cover as a source.
_SHARED_OP_KINDS = (
    "assign_workspace_domain",
    "create_domain",
    "reuse_domain",
    "create_tag",
    "reuse_tag",
)


class CaseFailure(AssertionError):
    pass


class _State:
    def __init__(self, folder: str):
        self.folder = folder
        self.before: Optional[Dict[str, Any]] = (
            None  # snapshot before the first execution
        )
        self.pending = False  # executed work not yet undone
        self.inventoried: set = set()  # personas that have read the source here
        self.workspaces: set = set()  # workspaces whose state ``before`` holds
        self.keys: set = set()  # live locks this state's work holds


class LiveRun:
    """Everything shared by the cases of one live run."""

    def __init__(self, config: "harness.LiveConfig"):
        self.config = config
        self.scope = harness.WriteScope(config.facts["write_scope"])
        self.states: Dict[str, _State] = {}
        self.round = 0  # increments with every mutation round
        self.baselines: Dict[int, str] = (
            {}
        )  # round -> folder with the operator's inventory
        self.initial: Optional[Dict[str, Any]] = None
        self.caches: Dict[str, Any] = {}
        self.locks = harness.LockSet()
        # A frozen inventory to start from (PV2FAB_LIVE_BASELINE), shared by parallel lanes.
        seeded = os.environ.get("PV2FAB_LIVE_BASELINE")
        if seeded:
            self.baselines[0] = seeded

    def cache(self, persona: str):
        """The Fabric read cache shared by a persona's sessions (reads depend on identity)."""

        from sempy_labs.migration._purview_to_fabric._fabric import FabricReadCache

        return self.caches.setdefault(persona, FabricReadCache(ttl_seconds=3600))

    def forget_reads(self, keep: Optional[str] = None) -> None:
        """Changes made outside a persona's own sessions invalidate its reads."""

        for persona, cache in self.caches.items():
            if persona != keep:
                cache.invalidate()

    def start(self) -> None:
        with harness.as_persona(self.config, self.config.facts["operator"]):
            self.initial = harness.snapshot(self.config, workspaces=[])
        self.scope.protect(
            [d["displayName"] for d in self.initial["domains"]],
            [t.get("name") or t.get("displayName") for t in self.initial["tags"]],
        )

    def state(self, name: Optional[str]) -> _State:
        if not name:
            return _State(harness.new_state_dir())
        if name not in self.states:
            self.states[name] = _State(harness.new_state_dir())
        return self.states[name]

    def finish(self) -> List[Dict[str, Any]]:
        """Undo every state whose last case left executed work in place."""

        results = []
        for name, state in self.states.items():
            if not state.pending:
                continue
            failures: List[str] = []
            persona = self.config.facts["operator"]
            with (
                harness.write_guard(self.config, self.scope),
                harness.as_persona(self.config, persona),
            ):
                session = harness.make_session(
                    self.config, persona, state.folder, self.cache(persona)
                )
                if session.connect()["blocked"]:
                    failures.append("cleanup could not connect")
                else:
                    self.locks.acquire(state.keys)
                    undo_state(self, session, state, True, failures, {})
            results.append(
                {
                    "area": "cleanup",
                    "case": name,
                    "persona": persona,
                    "failures": failures,
                    "measurements": {},
                }
            )
        self.locks.release()
        return results


def _expect(condition: bool, message: str, failures: List[str]) -> None:
    if not condition:
        failures.append(message)


class _Objects:
    """Lookup of the latest snapshot's source objects by qualified name, name or key."""

    def __init__(self, session):
        snapshot = session.state.latest_snapshot()
        objects = (
            session.state.records("source_objects", snapshot_id=snapshot["snapshot_id"])
            if snapshot
            else []
        )
        self.index: Dict[str, Dict[str, Any]] = {}
        for o in objects:
            for ref in (o.get("object_key"), o.get("name"), o.get("qualified_name")):
                if ref is not None:
                    self.index.setdefault(str(ref), o)

    def get(self, ref: str) -> Optional[Dict[str, Any]]:
        return self.index.get(str(ref))


def select_ops(
    plan, objects: "_Objects", selector: Dict[str, Any]
) -> List[Dict[str, Any]]:
    key = None
    if selector.get("source"):
        obj = objects.get(selector["source"])
        key = obj["object_key"] if obj else "<missing source>"
    return [
        op
        for op in plan["operations"]
        if (not selector.get("kind") or op["kind"] == selector["kind"])
        and (
            not selector.get("op_id_prefix")
            or op["op_id"].startswith(selector["op_id_prefix"])
        )
        and (key is None or key in (op.get("source_keys") or []))
    ]


def in_scope(op: Dict[str, Any], scope: "harness.WriteScope") -> bool:
    dest = op.get("destination") or {}
    after = op.get("after") if isinstance(op.get("after"), dict) else {}
    if op["kind"] in ("reuse_domain", "reuse_tag"):
        return True
    if op["kind"] == "create_domain":
        return scope.may_create_domain(after.get("name"))
    if op["kind"] == "create_tag":
        return scope.may_create_tag(after.get("name"))
    if op["kind"] == "set_item_label" and after.get("label_id") not in scope.labels:
        return False
    workspace = dest.get("workspace_id")
    return bool(workspace) and workspace in scope.workspaces | scope.landing


def mutate(config: "harness.LiveConfig", round_name: Any) -> None:
    template = (
        config.facts.get("mutate_command")
        or f"{shlex.quote(sys.executable)} -m pv2fab_testkit.mutate {{round}}"
    )
    command = template.format(round=round_name, manifest=config.path or "")
    completed = subprocess.run(
        command, shell=True, capture_output=True, text=True, timeout=7200
    )
    if completed.returncode:
        raise RuntimeError(
            f"Mutation round {round_name} failed: {(completed.stderr or completed.stdout)[-1500:]}"
        )


def _needs_inventory(run: LiveRun, spec, state: _State, persona: str) -> bool:
    if "inventory" in spec:
        return bool(spec["inventory"])
    if not run.config.persona_has_purview(persona):
        return False
    expect = spec.get("expect") or {}
    return (
        spec.get("mutate_round") is not None
        or "changes" in expect
        or "max_inventory_seconds" in expect
        or persona not in state.inventoried
    )


def _seed_from_baseline(run: LiveRun, state: _State, persona: str) -> bool:
    """Start a new operator state from this round's inventory instead of reading again."""

    folder = run.baselines.get(run.round)
    if persona != run.config.facts["operator"] or state.inventoried or folder is None:
        return False
    shutil.rmtree(state.folder, ignore_errors=True)
    shutil.copytree(folder, state.folder, ignore=shutil.ignore_patterns("*.leases"))
    state.inventoried.add(persona)
    return True


def run_case(
    run: LiveRun, area: str, case: str, spec: Dict[str, Any]
) -> Dict[str, Any]:
    """Run one case; return its measurements and failures (an empty list means it passed)."""

    config = run.config
    persona = spec.get("persona") or config.facts["operator"]
    state = run.state(spec.get("state"))
    result: Dict[str, Any] = {
        "area": area,
        "case": case,
        "persona": persona,
        "failures": [],
        "measurements": {},
    }
    failures, measure = result["failures"], result["measurements"]
    expect = spec.get("expect") or {}
    if spec.get("mutate_round") is not None:
        mutate(config, spec["mutate_round"])
        run.round += 1
        run.forget_reads()
        measure["round"] = run.round
    mark = len(run.scope.log)
    refused = len(run.scope.refused)
    try:
        _run_case_body(run, area, case, spec, state, persona, result, expect)
    finally:
        # A refused request is a tool write outside scope, or a read the guard misjudged.
        failures.extend(
            f"refused by the write guard: {r}" for r in run.scope.refused[refused:]
        )
        if run.scope.writes(mark):
            run.forget_reads(keep=persona)
    result["writes"] = len(run.scope.writes(mark))
    return result


def _run_case_body(run, area, case, spec, state, persona, result, expect) -> None:
    config = run.config
    failures, measure = result["failures"], result["measurements"]
    with harness.write_guard(config, run.scope), harness.as_persona(config, persona):
        inventory = _needs_inventory(run, spec, state, persona)
        if inventory and not (
            spec.get("mutate_round") is not None
            or "changes" in expect
            or "max_inventory_seconds" in expect
        ):
            inventory = not _seed_from_baseline(run, state, persona)
        session = harness.make_session(
            config, persona, state.folder, run.cache(persona)
        )
        connection = session.connect()
        measure["connect_blocked"] = connection["blocked"]
        if connection["blocked"]:
            check_connect(expect, connection, failures)
            return
        if inventory:
            started = time.perf_counter()
            snapshot = session.inventory()
            measure["inventory_seconds"] = round(time.perf_counter() - started, 1)
            measure["changes"] = snapshot.get("changes_since_previous")
            state.inventoried.add(persona)
            if (
                persona == config.facts["operator"]
                and not session.state.records("tasks")
                and not session.state.records("decisions")
            ):
                # A frozen copy: later cases in this state must not leak into others.
                baseline = harness.new_state_dir()
                shutil.rmtree(baseline)
                shutil.copytree(
                    state.folder, baseline, ignore=shutil.ignore_patterns("*.leases")
                )
                run.baselines[run.round] = baseline
        snapshot = session.state.latest_snapshot()
        if snapshot is not None:
            measure["objects"] = sum((snapshot.get("counts") or {}).values())
        objects = _Objects(session)
        for decision in spec.get("decisions") or []:
            for op in select_ops(session.plan(), objects, decision["op"]):
                session.decide(
                    op["op_id"],
                    decision["aspect"],
                    decision["value"],
                    reason=f"live case {case}",
                )
        critical = [
            (objects.get(ref) or {}).get("object_key")
            for ref in spec.get("critical") or []
        ]
        if critical:
            # Customer-designated critical assets (AC-06.4, FR-52).
            session.set_priority([k for k in critical if k], "critical")
        plan = session.plan() if snapshot is not None else None
        check(session, snapshot, plan, objects, expect, failures, measure)
        if spec.get("execute"):
            execute_and_undo(
                run, session, state, spec, plan, objects, failures, measure
            )


def check_connect(
    expect: Dict[str, Any], connection: Dict[str, Any], failures: List[str]
) -> None:
    _expect(
        expect.get("connect_blocked", False),
        f"connect was blocked: {connection['message']}",
        failures,
    )
    if expect.get("connect_message_contains"):
        _expect(
            expect["connect_message_contains"] in (connection["message"] or ""),
            "connect message",
            failures,
        )


def check(
    session,
    snapshot,
    plan,
    objects,
    expect: Dict[str, Any],
    failures: List[str],
    measure: Dict[str, Any],
) -> None:
    """Assertions of ``expect`` (every key optional)."""

    if "connect_blocked" in expect:
        _expect(
            not expect["connect_blocked"],
            "connect was expected to be blocked",
            failures,
        )
    if snapshot is None:
        if any(
            k
            for k in expect
            if k
            not in ("connect_blocked", "connect_message_contains", "approve_refused")
        ):
            failures.append("no inventory is available in this state for this persona")
        return
    coverage = session.coverage()
    measure["by_disposition"] = coverage["by_disposition"]
    measure["coverage_complete"] = coverage["visibility"]["complete"]
    _expect(
        coverage["total_objects"] == sum(coverage["by_disposition"].values()),
        "dispositions do not add up to the total",
        failures,
    )
    if "coverage_complete" in expect:
        _expect(
            coverage["visibility"]["complete"] == expect["coverage_complete"],
            f"coverage complete is {coverage['visibility']['complete']} (incomplete scopes: "
            f"{[s.get('entity') for s in coverage['visibility'].get('incomplete_scopes') or []]})",
            failures,
        )
    extractions = {
        e["entity"]: e["status"]
        for e in session.state.records(
            "extractions", snapshot_id=snapshot["snapshot_id"]
        )
    }
    for entity, status in (expect.get("scopes") or {}).items():
        _expect(
            extractions.get(entity) == status,
            f"scope {entity}: {extractions.get(entity)} != {status}",
            failures,
        )
    if "min_objects" in expect:
        _expect(
            measure["objects"] >= expect["min_objects"],
            f"objects {measure['objects']} < {expect['min_objects']}",
            failures,
        )
    by_source_type: Dict[str, int] = {}
    if expect.get("objects_by_type_min"):
        for o in session.state.records(
            "source_objects", snapshot_id=snapshot["snapshot_id"]
        ):
            by_source_type[str(o.get("source_type"))] = (
                by_source_type.get(str(o.get("source_type")), 0) + 1
            )
    for object_type, minimum in (expect.get("objects_by_type_min") or {}).items():
        # Kit types are Purview type names; object types ("asset") also count.
        count = by_source_type.get(object_type) or (snapshot.get("counts") or {}).get(
            object_type, 0
        )
        _expect(count >= minimum, f"{object_type}: {count} < {minimum}", failures)
    for disposition, minimum in (expect.get("dispositions_min") or {}).items():
        count = coverage["by_disposition"].get(disposition, 0)
        _expect(count >= minimum, f"{disposition}: {count} < {minimum}", failures)
    if "max_inventory_seconds" in expect:
        _expect(
            measure.get("inventory_seconds", 0) <= expect["max_inventory_seconds"],
            f"inventory took {measure.get('inventory_seconds')} s",
            failures,
        )
    for key, value in (expect.get("changes") or {}).items():
        actual = (measure.get("changes") or {}).get(
            key[: -len("_min")] if key.endswith("_min") else key
        )
        ok = actual is not None and (
            actual >= value if key.endswith("_min") else actual == value
        )
        _expect(ok, f"changes.{key}: {actual} vs {value}", failures)
    if expect.get("partner_consideration") is not None:
        _expect(
            bool(coverage.get("partner_consideration"))
            == expect["partner_consideration"],
            "partner consideration",
            failures,
        )
    if "readiness_gaps_min" in expect:
        gaps = len(session.retirement_readiness()["gaps"])
        _expect(
            gaps >= expect["readiness_gaps_min"],
            f"readiness gaps {gaps} < {expect['readiness_gaps_min']}",
            failures,
        )
    outcomes = {a["object_key"]: a for a in coverage["assets"]}
    for item in expect.get("objects") or []:
        ref = item.get("qualified_name") or item.get("name")
        obj = objects.get(ref)
        if obj is None:
            failures.append(f"source object not inventoried: {ref}")
            continue
        if "disposition" in item:
            actual = (outcomes.get(obj["object_key"]) or {}).get("disposition")
            if actual is None and obj["object_type"] != "asset":
                # Lineage processes and other non-asset objects are counted by their
                # source row but not listed per asset.
                from sempy_labs.migration._purview_to_fabric._coverage import (
                    outcome_for,
                )

                actual = outcome_for(obj).get("disposition")
            _expect(
                actual == item["disposition"],
                f"{ref}: disposition {actual} != {item['disposition']}",
                failures,
            )
        if "op_kind" in item:
            ops = select_ops(plan, objects, {"kind": item["op_kind"], "source": ref})
            _expect(bool(ops), f"{ref}: no {item['op_kind']} operation", failures)
            if ops and item.get("op_status_in"):
                _expect(
                    ops[0]["status"] in item["op_status_in"],
                    f"{ref}: {ops[0]['status']} not in {item['op_status_in']}",
                    failures,
                )
        if item.get("absent_op_kinds"):
            present = sorted(
                {
                    op["kind"]
                    for op in plan["operations"]
                    if obj["object_key"] in (op.get("source_keys") or [])
                    and op["kind"] in item["absent_op_kinds"]
                    and op["status"] not in ("noop", "excluded")
                }
            )
            _expect(not present, f"{ref}: unexpected {present}", failures)
        if item.get("no_ops"):
            # "noop" (already in sync) and "excluded" (Fabric value kept) never write;
            # workspace- and tenant-level ops (domains) list every asset they cover.
            ops = [
                op
                for op in plan["operations"]
                if obj["object_key"] in (op.get("source_keys") or [])
                and op["status"] not in ("noop", "excluded")
                and op["kind"] not in _SHARED_OP_KINDS
            ]
            _expect(
                not ops,
                f"{ref}: unexpected operations {[o['kind'] for o in ops]}",
                failures,
            )
    if "approve_refused" in expect:
        try:
            session.approve()
            refused = False
        except Exception:
            refused = True
        _expect(
            refused == expect["approve_refused"],
            f"approval refused is {refused}",
            failures,
        )


def execute_and_undo(
    run: LiveRun,
    session,
    state: _State,
    spec,
    plan,
    objects,
    failures: List[str],
    measure: Dict[str, Any],
) -> None:
    scope = run.scope
    selector = spec["execute"] if isinstance(spec["execute"], dict) else {}
    # Take this state's locks first, then plan: work another lane finished meanwhile
    # (a tool tag it created and deleted) is then settled.
    measure["lock_wait_seconds"] = _acquire(
        run, state, _chain_keys(run, plan, objects, spec)
    )
    plan = session.plan()
    candidates = select_ops(plan, objects, _tolerant(selector.get("op") or {}))
    if _landing_defaults(run, session, candidates, spec):
        plan = session.plan()
        candidates = select_ops(plan, objects, _tolerant(selector.get("op") or {}))
    kinds = set(selector.get("kinds") or [])
    if "create_tag" in kinds:
        # A tool tag left by an earlier case (its deletion kept because its use could
        # not be proven) is reused rather than created again.
        kinds.add("reuse_tag")
    wanted = [
        op["op_id"]
        for op in candidates
        if op["status"] == READY
        and in_scope(op, scope)
        and (not kinds or op["kind"] in kinds)
    ]
    # Approving an operation includes its ready prerequisites (a tag before its use).
    by_id = {op["op_id"]: op for op in plan["operations"]}
    queue = list(wanted)
    while queue:
        for dep in by_id.get(queue.pop(), {}).get("depends_on") or []:
            needed = by_id.get(dep)
            if (
                needed is not None
                and dep not in wanted
                and needed["status"] == READY
                and in_scope(needed, scope)
            ):
                wanted.append(dep)
                queue.append(dep)
    measure["approved"] = len(wanted)
    if not wanted:
        failures.append(
            "nothing in scope was ready to execute: "
            + "; ".join(
                f"{op['op_id']}={op['status']} {(op.get('blockers') or [''])[0][:120]}"
                for op in candidates[:5]
            )
        )
        if not state.pending:
            run.locks.release(state.keys)
            state.keys = set()
        return
    keys = _chain_keys(run, plan, objects, spec) | {
        k for o in wanted for k in _op_keys(by_id[o], _tool_tags(run))
    }
    measure["lock_wait_seconds"] += _acquire(run, state, keys)
    _extend_before(
        run,
        state,
        {by_id[o].get("destination", {}).get("workspace_id") for o in wanted},
    )
    session.approve(wanted)
    mark = len(scope.log)
    state.pending = True
    _until_done(session.execute)
    measure["writes"] = len(scope.writes(mark))
    outside = _written_workspaces(scope.writes(mark)) - state.workspaces
    _expect(
        not outside,
        f"writes to workspaces whose restore is not checked: {sorted(outside)}",
        failures,
    )
    unlocked = _written_items(scope.writes(mark)) - {
        k.split(":", 1)[1] for k in state.keys if k.startswith("item:")
    }
    _expect(
        "landing" in state.keys or not unlocked,
        f"writes to items this case did not lock: {sorted(unlocked)[:5]}",
        failures,
    )
    statuses = {
        op_id: (session.state.get("tasks", op_id) or {}).get("status")
        for op_id in wanted
    }
    measure["task_statuses"] = sorted({str(s) for s in statuses.values()})
    minimum = (spec.get("expect_after_execute") or {}).get("applied_min", 1)
    _expect(
        sum(1 for s in statuses.values() if s == "applied") >= minimum,
        f"applied < {minimum}: {statuses}",
        failures,
    )
    mark = len(scope.log)
    session.execute()
    _expect(
        not scope.writes(mark),
        f"a rerun wrote again: {scope.writes(mark)[:3]}",
        failures,
    )
    if spec.get("undo", True) is False:
        return
    undo_state(run, session, state, spec.get("attest_reviews", True), failures, measure)


_LANDING_KINDS = (
    "create_mirror",
    "reuse_mirror",
    "start_mirror",
    "update_mirror_tables",
    "create_shortcut",
    "reuse_shortcut",
)
_DOMAIN_KINDS = ("create_domain", "assign_workspace_domain", "set_domain_description")


def _op_keys(op: Dict[str, Any], tool_tags=frozenset()) -> set:
    """Live lock keys of what an operation (or its undo) changes.

    Reusing a tool tag locks it too: another lane may delete the tag it created.
    """

    dest = op.get("destination") or {}
    keys = set()
    folded = op["op_id"].split("|", 1)[-1].lower()
    if op["kind"] in _LANDING_KINDS:
        keys.add("landing")
    elif op["kind"] in _DOMAIN_KINDS:
        keys.add("domains")
    elif op["kind"] == "create_tag" or (
        op["kind"] == "reuse_tag" and folded in tool_tags
    ):
        keys.add(f"tag:{folded}")
    elif dest.get("item_id"):
        keys.add(f"item:{str(dest['item_id']).lower()}")
    return keys


def _tolerant(selector: Dict[str, Any]) -> Dict[str, Any]:
    """A tool tag that already exists is reused: select it whether created or reused."""

    if selector.get("kind") == "create_tag":
        return {k: v for k, v in selector.items() if k != "kind"}
    return selector


def _tool_tags(run: LiveRun) -> frozenset:
    return frozenset(str(n).lower() for n in run.scope.tag_names)


def _chain_keys(run: LiveRun, plan, objects, spec) -> set:
    """Keys of everything the cases sharing this state may change, taken up front so a
    chain never waits for a lock while holding part of its set."""

    name = spec.get("state")
    specs = [
        c["spec"]
        for c in run.config.cases()
        if name is not None and c["spec"].get("state") == name
    ] or [spec]
    by_id = {op["op_id"]: op for op in plan["operations"]}
    keys: set = set()
    for each in specs:
        selector = each.get("execute")
        if not selector:
            continue
        selector = selector if isinstance(selector, dict) else {}
        kinds = set(selector.get("kinds") or [])
        queue = [
            op
            for op in select_ops(plan, objects, _tolerant(selector.get("op") or {}))
            if not kinds or op["kind"] in kinds or op["kind"] == "reuse_tag"
        ]
        seen = set()
        while queue:
            op = queue.pop()
            if op["op_id"] in seen:
                continue
            seen.add(op["op_id"])
            keys |= _op_keys(op, _tool_tags(run))
            queue += [by_id[d] for d in op.get("depends_on") or [] if d in by_id]
    return keys


def _acquire(run: LiveRun, state: _State, keys: set) -> float:
    started = time.time()
    run.locks.acquire(keys)
    state.keys |= keys
    return round(time.time() - started)


def _written_items(writes) -> set:
    return {
        m.group(1).lower()
        for w in writes
        for m in [re.search(r"/items/([0-9a-fA-F-]{36})", w["url"])]
        if m
    }


def _extend_before(run: LiveRun, state: _State, workspaces) -> None:
    """Record the state of these workspaces (and tenant domains/tags) before any write."""

    new = {w for w in workspaces if w} - state.workspaces
    if state.before is not None and not new:
        return
    taken = harness.snapshot(run.config, workspaces=new)
    if state.before is None:
        state.before = taken
    else:
        state.before["workspaces"].update(taken["workspaces"])
    state.workspaces |= new


def _written_workspaces(writes) -> set:
    return {
        m.group(1).lower()
        for w in writes
        for m in [re.search(r"/v1/workspaces/([0-9a-fA-F-]{36})/", w["url"])]
        if m
    }


def _landing_defaults(run: LiveRun, session, ops, spec) -> bool:
    """Decisions a landing needs that the kit's write scope already answers.

    New mirrors and shortcuts go to the single landing workspace, and the guided
    prerequisites the kit prepared are recorded as done (``attest_prereqs``, default
    true). Connections are never guessed: they come from the case's ``decisions``.
    """

    landing = sorted(run.scope.landing)
    decided = []
    for op in ops:
        if op["kind"] not in ("create_mirror", "create_shortcut"):
            continue
        for item in op.get("inputs") or []:
            if (
                item["aspect"] == "workspace"
                and len(landing) == 1
                and item["value"] != landing[0]
            ):
                decided.append((op["op_id"], "workspace", landing[0]))
        if spec.get("attest_prereqs", True):
            decided += [
                (op["op_id"], f"prereq:{c['key']}", True)
                for c in op.get("checklist") or []
                if not c["done"]
            ]
    if decided:
        session.decide_many(decided, reason="live run: prepared by the test kit")
    return bool(decided)


def undo_state(
    run: LiveRun,
    session,
    state: _State,
    attest: bool,
    failures: List[str],
    measure: Dict[str, Any],
) -> None:
    """Undo everything the tool did in this state and prove the tenant is as before."""

    scope = run.scope
    candidates = [t["task_id"] for t in session.undo_candidates()]
    plan = session.plan_undo(candidates)
    # Some reversals finish in steps (a mirror is stopped before it can be deleted).
    for attempt in range(12):
        if attest and _undo_consents(session, plan):
            plan = session.plan_undo(candidates)
        if attempt == 0:
            measure["undo_statuses"] = sorted(
                {op["status"] for op in plan["operations"]}
            )
        if not any(op["status"] == READY for op in plan["operations"]):
            break
        if attempt:
            time.sleep(15)
        session.approve_undo()
        _until_done(session.execute_undo)
        plan = session.plan_undo(candidates)
    kept = [
        f"{op['op_id']}={op['status']} {(op.get('blockers') or [''])[0][:150]}"
        for op in plan["operations"]
        if op["status"] in ("blocked", "manual", "needs_decision")
    ]
    after = harness.snapshot(run.config, workspaces=state.workspaces)
    kept_tags = _kept_tool_tags(run, plan)
    if kept_tags:
        # Expected: an unproven tag use keeps the tag; the kit's teardown removes it.
        measure["kept_tool_tags"] = sorted(kept_tags)
        for taken in (state.before, after):
            if taken is not None:
                taken["tags"] = [
                    t
                    for t in taken["tags"]
                    if (t.get("name") or t.get("displayName")) not in kept_tags
                ]
    diff = (
        harness.differences(*_compared(run, state, state.before, after))
        if state.before is not None
        else []
    )
    measure["restore_differences"] = len(diff)
    _expect(
        not diff,
        "not restored: "
        + "; ".join(diff[:5])
        + (f" | kept by undo: {kept[:3]}" if kept else ""),
        failures,
    )
    mark = len(scope.log)
    session.plan_undo(candidates)
    if any(op["status"] == READY for op in session.plan_undo(candidates)["operations"]):
        session.approve_undo()
        session.execute_undo()
    _expect(
        not scope.writes(mark),
        f"a repeated undo wrote again: {scope.writes(mark)[:3]}",
        failures,
    )
    # Released even when the restore failed, so other lanes do not stall; ``finish``
    # takes them again to retry this state's undo.
    run.locks.release(state.keys)
    if not diff:
        state.before, state.pending = None, False
        state.workspaces = set()
        state.keys = set()


def _compared(run: LiveRun, state: _State, before, after):
    """Both snapshots limited to what this state locked (all of them when it locked nothing)."""

    if not state.keys:
        return before, after
    landing = run.scope.landing
    return (
        harness.restrict(before, state.keys, landing),
        harness.restrict(after, state.keys, landing),
    )


def _kept_tool_tags(run: LiveRun, plan) -> set:
    """Kit-listed tool tags whose deletion undo blocked because their use is unknown."""

    listed = set(
        (run.config.facts.get("fabric.write_scope_contribution") or {}).get(
            "create_tag_names"
        )
        or []
    )
    return {
        (op.get("before") or {}).get("name")
        for op in plan["operations"]
        if op["kind"] == "delete_tag"
        and op["status"] == "blocked"
        and any("cannot be established" in b for b in op["blockers"])
    } & listed


def _undo_consents(session, plan) -> bool:
    """Record the operator's reviews and consent to delete mirrors this run created."""

    decided = [
        (op["op_id"], "attest", True)
        for op in plan["operations"]
        if any("record the review" in b for b in op["blockers"])
    ] + [
        # Mirrors this run created hold only test data: their copy may be deleted.
        (op["op_id"], "delete_data", "delete")
        for op in plan["operations"]
        if op.get("choice_aspect") == "delete_data" and op.get("choice") != "delete"
    ]
    if decided:
        session.decide_many(decided, reason="live run: reviewed by the operator")
    return bool(decided)


def _until_done(step, rounds: int = 60) -> None:
    for _ in range(rounds):
        if not (step() or {}).get("remaining"):
            return
        time.sleep(10)
