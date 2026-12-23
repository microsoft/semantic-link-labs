"""Plan revisions stored in pieces (contract version 2) read back exactly."""

import json
import os
import shutil

import pytest

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric import _plan_storage as plan_storage
from sempy_labs.migration._purview_to_fabric._planning import plan_fingerprint
from sempy_labs.migration._purview_to_fabric._proposals import (
    PlanContext,
    apply_direct,
)
from sempy_labs.migration._purview_to_fabric._state import (
    JsonFileStateStore,
    LakehouseStateStore,
    MemoryStateStore,
)
from sempy_labs.migration._purview_to_fabric import _state
from tests.purview_to_fabric import fakes


class _LocalLakehouse(LakehouseStateStore):
    """The lakehouse store over local Delta tables, written with deltalake."""

    def __init__(self, folder):
        self.description = "local test lakehouse"
        self.onelake_token = lambda: "token"
        self._schema = ""
        self._lease_table_ready = False
        self.folder = folder

    def _table_path(self, table):
        return os.path.join(self.folder, table)

    def _storage_options(self):
        return None


def _stores(kind, tmp_path):
    """``(store, reopen)``: a store and a function returning a fresh store over the
    same saved state (what another notebook session opens)."""

    if kind == "memory":
        store = MemoryStateStore()
        return store, lambda: store
    if kind == "json":
        return JsonFileStateStore(str(tmp_path)), lambda: JsonFileStateStore(
            str(tmp_path)
        )
    pytest.importorskip("deltalake")
    return _LocalLakehouse(str(tmp_path)), lambda: _LocalLakehouse(str(tmp_path))


def _session(store):
    session, _ = fakes.make_session(
        store=store, fabric=fakes.FakeFabric(), fabric_assets=True
    )
    session.connect()
    session.inventory()
    return session


def _reads_back(reopen, session, plan):
    """The saved revision, read by another session, is exactly the plan built: every
    operation and field, in order, its fingerprints, the plan fingerprint and the
    signature (AC-11)."""

    reader, _ = fakes.make_session(
        store=reopen(),
        fabric=session.fabric,
        token=session.token_provider,
        migration_id=session.state.migration["migration_id"],
    )
    reader.purview_account = session.purview_account
    reader.connect()
    latest = reader.latest_plan()
    assert latest["plan_id"] == plan["plan_id"]
    assert "operations" not in latest
    saved = reader.saved_operations()
    assert contract.canonical_json(saved) == contract.canonical_json(plan["operations"])
    assert latest["fingerprint"] == plan["fingerprint"] == plan_fingerprint(saved)
    assert latest["signature"] == contract.plan_signature(saved)
    some = [op["op_id"] for op in plan["operations"][::3]]
    picked = reader.saved_operations(some + ["no-such-op"])
    assert sorted(picked) == sorted(some)
    by_id = {op["op_id"]: op for op in plan["operations"]}
    for op_id, op in picked.items():
        assert contract.canonical_json(op) == contract.canonical_json(by_id[op_id])
    return latest


def _first(plan, **fields):
    return next(
        op["op_id"]
        for op in plan["operations"]
        if all(op.get(k) == v for k, v in fields.items())
    )


@pytest.mark.parametrize("kind", ["memory", "json", "lakehouse"])
def test_every_kind_of_change_reads_back_exactly(kind, tmp_path):
    store, reopen = _stores(kind, tmp_path)
    session = _session(store)
    plan = session.plan()
    first = _reads_back(reopen, session, plan)
    assert plan_storage.storage(first)["base"] == first["plan_id"]  # a base
    ready = _first(plan, status="ready")
    mirror = _first(plan, kind="create_mirror")
    needs = _first(plan, status="needs_decision")

    def direct(changes):
        return apply_direct(
            session, changes, ctx=PlanContext(session, session._replan())
        )["plan"]

    changes = [
        lambda: session.assign([ready], actor="ren@contoso.com"),
        lambda: session.set_wave([ready], "Wave 1"),
        lambda: session.set_priority([ready], "high", rationale="Board report"),
        lambda: direct([{"intent": "note", "op_id": needs, "value": "Hi"}]),
        lambda: direct(
            [{"intent": "review", "op_id": needs, "value": {"status": "acknowledged"}}]
        ),
        lambda: direct(
            [{"intent": "review", "op_id": mirror, "value": {"status": "deferred"}}]
        ),
        lambda: direct([{"intent": "review", "op_id": mirror, "value": None}]),
        lambda: direct(
            [
                {
                    "intent": "review",
                    "op_id": mirror,
                    "value": {"status": "excluded", "reason": "Out of scope"},
                }
            ]
        ),
        lambda: session.decide(mirror, "include", True),
        lambda: session.decide(ready, "include", False),
        lambda: session.decide(ready, "include", True),
    ]
    written = []
    for change in changes:
        plan = change()
        latest = _reads_back(reopen, session, plan)
        written.append(plan_storage.storage(latest)["written"])
    # Revisions after a local change write only the operations that changed.
    assert min(written) < len(plan["operations"]) / 4
    # A full plan of the same state saves no new revision (identical signature).
    assert session.plan()["plan_id"] == plan["plan_id"]


def test_a_delta_writes_only_changed_operations_and_compaction_writes_a_base(
    monkeypatch,
):
    monkeypatch.setattr(plan_storage, "MAX_CHAIN", 3)
    session = _session(MemoryStateStore())
    plan = session.plan()
    ready = _first(plan, status="ready")
    chains = []
    for i in range(4):
        plan = session.assign([ready], actor=f"p{i}@contoso.com")
        info = plan_storage.storage(session.latest_plan())
        chains.append(info["depth"])
        if info["depth"] > 1:
            assert info["written"] == 1 and info["parent"]
    assert chains == [2, 3, 1, 2]
    # Rows of revisions no current plan is made of are kept in the store only.
    held = {r["plan_id"] for r in session.state.records("plan_operations")}
    assert held == set(session._plan_indexes["migration"].chain)
    stored = session.store.documents[session.state.migration["migration_id"]]
    assert len({r["plan_id"] for r in stored["plan_operations"]}) == 5


def test_added_removed_and_moved_operations_read_back_in_order():
    state = contract.MigrationState()
    ops = [
        {"op_id": f"o{i}", "fingerprint": f"f{i}", "status": "ready"} for i in range(6)
    ]

    def write(operations, parent):
        plan = contract.make_plan("m", "s", 1, operations, "x", None)
        plan["kind"] = "test"
        saved, index = plan_storage.write_revision(state, plan, operations, parent)
        headers = {p["plan_id"]: p for p in state.records("plans")}
        chain = plan_storage.chain_of(saved, headers)
        rows = state.records("plan_operations")
        assert plan_storage.assemble(saved, chain, rows) == operations
        return saved, index

    saved, index = write(ops, None)
    changed = [dict(ops[0], status="blocked"), ops[2], {"op_id": "n1"}]
    changed += [ops[3], {"op_id": "n2"}, ops[5]]
    saved, index = write(changed, index)
    info = plan_storage.storage(saved)
    assert info["removed"] == ["o1", "o4"]
    assert info["added"] == [["n1", "o2"], ["n2", "o3"]]
    assert info["written"] == 3  # o0 changed, n1 and n2 added
    # Moving an operation relative to the others writes a base.
    moved = [changed[1], changed[0]] + changed[2:]
    saved, index = write(moved, index)
    assert plan_storage.storage(saved)["base"] == saved["plan_id"]


def test_reading_some_operations_reads_only_their_rows():
    store = MemoryStateStore()
    session = _session(store)
    plan = session.plan()
    ready = _first(plan, status="ready")
    plan = session.assign([ready], actor="ren@contoso.com")
    reader, _ = fakes.make_session(
        store=store, migration_id=session.state.migration["migration_id"]
    )
    reader.connect()
    asked = []
    real = store.load_plan_operations

    def spy(migration_id, plan_ids, op_ids=None):
        asked.append((list(plan_ids), op_ids))
        return real(migration_id, plan_ids, op_ids)

    store.load_plan_operations = spy
    picked = reader.saved_operations([ready])
    assert list(picked) == [ready]
    chain = [h["plan_id"] for h in reader._chain(reader.latest_plan())]
    assert asked == [(chain, [ready])]


def test_altered_or_missing_rows_are_refused():
    store = MemoryStateStore()
    session = _session(store)
    plan = session.plan()
    mid = session.state.migration["migration_id"]
    rows = store.documents[mid]["plan_operations"]
    rows[0]["operation"]["after"] = {"name": "Tampered"}

    def reader():
        r, _ = fakes.make_session(store=store, migration_id=mid)
        r.connect()
        return r

    with pytest.raises(plan_storage.PlanStorageError, match="altered"):
        reader().saved_operations()
    with pytest.raises(plan_storage.PlanStorageError, match="altered"):
        reader().saved_operations([rows[0]["op_id"]])
    rows = store.documents[mid]["plan_operations"]  # saves replace the list
    del rows[0]
    with pytest.raises(plan_storage.PlanStorageError, match="operations were found"):
        reader().saved_operations()
    # Planning again writes a new, readable base (it cannot extend broken rows).
    rebuilt = reader().plan()
    assert rebuilt["revision"] == plan["revision"]  # same plan: nothing new saved
    fresh = reader()
    fresh._require_connected().put(
        "decisions",
        contract.make_decision(
            mid, None, _first(plan, status="ready"), "wave", {"value": "W"}, "x"
        ),
    )
    replanned = fresh.plan()
    assert contract.canonical_json(reader().saved_operations()) == (
        contract.canonical_json(replanned["operations"])
    )
    assert plan_storage.storage(reader().latest_plan())["base"] == (
        replanned["plan_id"]
    )


def _as_version_1(document):
    """A version 1 document: each plan record holds all its operations."""

    old = json.loads(json.dumps(document, default=str))
    rows = old.pop("plan_operations", [])
    for plan in old["plans"]:
        headers = {h["plan_id"]: h for h in old["plans"]}
        chain = [h["plan_id"] for h in plan_storage.chain_of(plan, headers)]
        latest = {}
        for plan_id in chain:
            latest.update({r["op_id"]: r for r in rows if r["plan_id"] == plan_id})
        base = sorted(
            (r for r in rows if r["plan_id"] == chain[0]), key=lambda r: r["position"]
        )
        plan["operations"] = [latest[r["op_id"]]["operation"] for r in base]
        for key in ("storage", "operation_count"):
            plan.pop(key)
        plan["contract_version"] = 1
    old["contract_version"] = 1
    return old


def test_version_1_json_state_is_converted_and_the_original_kept(tmp_path):
    session = _session(MemoryStateStore())
    plan = session.plan()
    old = _as_version_1(session.state.to_document())
    mid = session.state.migration["migration_id"]
    sidecars = {n: old.pop(n) for n in ("source_objects", "relationships", "plans")}
    (tmp_path / f"{mid}.json").write_text(json.dumps(old), encoding="utf-8")
    for name, records in sidecars.items():
        (tmp_path / f"{mid}.{name}.json").write_text(
            json.dumps(records), encoding="utf-8"
        )

    reader, _ = fakes.make_session(
        store=JsonFileStateStore(str(tmp_path)), migration_id=mid
    )
    reader.connect()
    assert reader.state.upgraded_from == 1
    assert contract.canonical_json(reader.saved_operations()) == (
        contract.canonical_json(plan["operations"])
    )
    reader._try_save("The upgraded state")
    backup = json.loads((tmp_path / f"{mid}.v1.plans.json").read_text("utf-8"))
    assert len(backup[0]["operations"]) == len(plan["operations"])
    saved = json.loads((tmp_path / f"{mid}.plans.json").read_text("utf-8"))
    assert all("operations" not in p for p in saved)
    assert json.loads((tmp_path / f"{mid}.json").read_text("utf-8"))[
        "contract_version"
    ] == (contract.CONTRACT_VERSION)
    _reads_back(lambda: JsonFileStateStore(str(tmp_path)), session, plan)


def test_version_1_lakehouse_rows_are_read_and_upgraded_in_place(tmp_path):
    pytest.importorskip("deltalake")
    session = _session(MemoryStateStore())
    plan = session.plan()
    old = _as_version_1(session.state.to_document())
    store = _LocalLakehouse(str(tmp_path))
    legacy = contract.MigrationState()
    for name in contract.COLLECTIONS:
        for record in old.get(name, []):
            legacy.collections[name][record["record_id"]] = record
            legacy._dirty[name].add(record["record_id"])
    store.save(legacy)
    from deltalake import DeltaTable

    plans_table = os.path.join(str(tmp_path), "purview_migration_plans")
    assert {
        r["contract_version"]
        for r in DeltaTable(plans_table).to_pyarrow_table().to_pylist()
    } == {1}

    mid = session.state.migration["migration_id"]
    reader, _ = fakes.make_session(
        store=_LocalLakehouse(str(tmp_path)), migration_id=mid
    )
    reader.connect()
    assert contract.canonical_json(reader.saved_operations()) == (
        contract.canonical_json(plan["operations"])
    )
    reader._try_save("The upgraded state")
    # Appended, never rewritten: the version 1 rows stay in the table's history.
    rows = DeltaTable(plans_table).to_pyarrow_table().to_pylist()
    assert sorted(r["contract_version"] for r in rows) == [1, 2]
    again, _ = fakes.make_session(
        store=_LocalLakehouse(str(tmp_path)), migration_id=mid
    )
    again.connect()
    assert "operations" not in again.latest_plan()
    assert again.saved_operations() == reader.saved_operations()


def test_two_sessions_revising_at_once_write_distinct_revisions():
    store = MemoryStateStore()
    adi = _session(store)
    plan = adi.plan()
    ready = _first(plan, status="ready")
    ren, _ = fakes.make_session(
        store=store,
        fabric=fakes.FakeFabric(),
        migration_id=adi.state.migration["migration_id"],
    )
    ren.connect()
    a = adi.assign([ready], actor="adi@contoso.com")
    b = ren.set_wave([ready], "Wave 9")  # planned before seeing Adi's revision
    assert a["plan_id"] != b["plan_id"]
    assert b["revision"] == a["revision"] + 1
    reader, _ = fakes.make_session(
        store=store, migration_id=adi.state.migration["migration_id"]
    )
    reader.connect()
    ids = {p["plan_id"] for p in reader.state.records("plans")}
    assert {a["plan_id"], b["plan_id"]} <= ids
    assert reader.latest_plan()["plan_id"] == b["plan_id"]
    assert contract.canonical_json(reader.saved_operations()) == (
        contract.canonical_json(b["operations"])
    )


def test_agents_read_the_saved_plan_without_planning():
    from sempy_labs.migration._purview_to_fabric._agent import PurviewToFabricSession

    store = MemoryStateStore()
    session = _session(store)
    plan = session.plan()
    reader, _ = fakes.make_session(
        store=store, migration_id=session.state.migration["migration_id"]
    )
    agent = PurviewToFabricSession(reader, agent="Test Agent")
    agent.connect()

    def no_planning(*args, **kwargs):
        raise AssertionError("reading must not plan")

    reader.plan = no_planning
    page = agent.query("operations", limit=1000)
    assert sorted(r["op_id"] for r in page["rows"]) == sorted(
        op["op_id"] for op in plan["operations"]
    )
    op_id = plan["operations"][0]["op_id"]
    assert agent.explain(op_id)["operation"]["op_id"] == op_id
    pieces = agent.operations([op_id, "missing-op"])
    assert pieces["revision"] == plan["revision"] and pieces["missing"] == [
        "missing-op"
    ]
    assert (
        pieces["operations"][op_id]["fingerprint"]
        == plan["operations"][0]["fingerprint"]
    )
    # A decision recorded after the saved plan: the saved plan is not current.
    reader.state.put(
        "decisions",
        contract.make_decision(
            reader.state.migration["migration_id"],
            None,
            op_id,
            "wave",
            {"value": "W"},
            "x",
        ),
    )
    assert reader.saved_plan() is None


@pytest.mark.skipif(
    not os.environ.get("PV2FAB_REAL_STATE"),
    reason="set PV2FAB_REAL_STATE to the folder of a saved large state",
)
def test_a_real_large_state_converts_and_reads_back_exactly(tmp_path):
    """Opt-in: PV2FAB_REAL_STATE is a JSON state folder written by contract version 1."""

    source = os.environ["PV2FAB_REAL_STATE"]
    for name in os.listdir(source):
        if os.path.isfile(os.path.join(source, name)):
            shutil.copy(os.path.join(source, name), tmp_path)
    mid = next(
        n[: -len(".json")]
        for n in os.listdir(tmp_path)
        if n.endswith(".json") and "." not in n[: -len(".json")]
    )
    legacy = json.loads((tmp_path / f"{mid}.plans.json").read_text("utf-8"))
    latest = max(
        (p for p in legacy if p.get("kind", "migration") == "migration"),
        key=lambda p: p["revision"],
    )
    migration = json.loads((tmp_path / f"{mid}.json").read_text("utf-8"))["migration"][
        0
    ]
    fabric = fakes.FakeFabric()
    fabric._tenant = migration["tenant_id"]
    session, _ = fakes.make_session(
        store=JsonFileStateStore(str(tmp_path)),
        fabric=fabric,
        token=fakes.FakeTokenProvider(tenant=migration["tenant_id"]),
        migration_id=mid,
    )
    session.purview_account = migration["source"]["purview_account"]
    session.connect()
    assert contract.canonical_json(session.saved_operations()) == (
        contract.canonical_json(latest["operations"])
    )
    plan = session.plan()
    ready = (
        _first(plan, status="ready")
        if any(op["status"] == "ready" for op in plan["operations"])
        else plan["operations"][0]["op_id"]
    )
    plan = session.assign([ready], actor="ren@contoso.com")
    _reads_back(lambda: JsonFileStateStore(str(tmp_path)), session, plan)
    assert plan_storage.storage(session.latest_plan())["written"] < 10


def test_sessions_that_opened_version_1_state_keep_each_others_records(tmp_path):
    session = _session(MemoryStateStore())
    session.plan()
    old = _as_version_1(session.state.to_document())
    mid = session.state.migration["migration_id"]
    sidecars = {n: old.pop(n) for n in ("source_objects", "relationships", "plans")}
    (tmp_path / f"{mid}.json").write_text(json.dumps(old), encoding="utf-8")
    for name, records in sidecars.items():
        (tmp_path / f"{mid}.{name}.json").write_text(
            json.dumps(records), encoding="utf-8"
        )
    a, b = (
        JsonFileStateStore(str(tmp_path)).load(mid),
        JsonFileStateStore(str(tmp_path)).load(mid),
    )
    note = contract.make_comment(mid, "migration", "From A", "a", None, None)
    a.put("comments", note)
    JsonFileStateStore(str(tmp_path)).save(a)  # takes the version 1 backup
    b.put(
        "comments", contract.make_comment(mid, "migration", "From B", "b", None, None)
    )
    JsonFileStateStore(str(tmp_path)).save(b)  # the backup exists already
    saved = JsonFileStateStore(str(tmp_path)).load(mid)
    assert sorted(c["text"] for c in saved.records("comments")) == ["From A", "From B"]


def test_a_session_without_a_plan_numbers_its_revision_after_saved_ones():
    store = MemoryStateStore()
    adi = _session(store)
    ren, _ = fakes.make_session(
        store=store,
        fabric=fakes.FakeFabric(),
        migration_id=adi.state.migration["migration_id"],
    )
    ren.connect()  # before any plan exists
    plan = adi.plan()
    theirs = adi.assign([_first(plan, status="ready")], actor="adi@contoso.com")
    mine = ren.set_wave([_first(plan, status="ready")], "Wave 2")
    assert mine["revision"] > theirs["revision"]
    assert ren.latest_plan()["plan_id"] == mine["plan_id"]


def test_a_saved_plan_missing_a_decision_is_not_read_as_current():
    store = MemoryStateStore()
    session = _session(store)
    plan = session.plan()
    mid = session.state.migration["migration_id"]
    reader, _ = fakes.make_session(store=store, migration_id=mid)
    reader.connect()
    assert reader.saved_plan()["plan_id"] == plan["plan_id"]
    # Visit markers and saved views are decisions planning never reads.
    visit = contract.make_decision(mid, None, "migration", "visit", {"value": 1}, "x")
    reader.state.put("decisions", visit)
    assert reader.saved_plan() is not None
    # A decision saved while the plan was being built, before it was saved.
    late = contract.make_decision(
        mid, None, _first(plan, status="ready"), "wave", {"value": "W"}, "x"
    )
    late["provenance"]["decided_at"] = "2000-01-01T00:00:00.000+00:00"
    reader.state.put("decisions", late)
    assert reader.saved_plan() is None


def _cached_store(tmp_path, monkeypatch):
    import threading

    from sempy_labs.migration._purview_to_fabric import _state

    pytest.importorskip("deltalake")
    monkeypatch.setattr(_state, "_disk_cache_folder", lambda: str(tmp_path / "kept"))
    # Kept once the tool is idle: here at once.
    monkeypatch.setattr(_state, "MAINTENANCE_IDLE_SECONDS", 0.0)
    stores = []

    def settle():
        for store in stores:
            store._maintain_when_idle()
        for thread in threading.enumerate():
            if thread.name == "pv2fab-cache":
                thread.join()

    def make():
        store = _LocalLakehouse(str(tmp_path / "lh"))
        stores.append(store)
        return store

    return make, settle


def test_a_restarted_kernel_opens_the_inventory_and_plan_without_reading_them(
    tmp_path, monkeypatch
):
    """The inventory tables and each plan revision's rows are kept on local disk: the
    next kernel of the session reads neither (Fabric round 14: opening took 41 s of
    reads); a table another session changed is read again."""

    make, settle = _cached_store(tmp_path, monkeypatch)
    store = make()
    session = _session(store)
    plan = session.plan()
    migration_id = session.state.migration["migration_id"]
    reopened = make()
    first = reopened.load(migration_id)  # reads and keeps the inventory
    settle()
    reads = []
    restarted = _LocalLakehouse(str(tmp_path / "lh"))
    original = restarted._read_rows
    restarted._read_rows = lambda c, m, **k: reads.append(c) or original(c, m, **k)
    original_table = restarted._read_table
    restarted._read_table = lambda c, *a, **k: reads.append(c) or original_table(
        c, *a, **k
    )
    from sempy_labs.migration._purview_to_fabric import _timings

    with _timings.recording("open") as rec:
        state = restarted.load(migration_id)
    assert not {"source_objects", "relationships"} & set(reads), [
        k for k in rec.details if k.startswith("cache.")
    ]
    for name in ("source_objects", "relationships"):
        assert contract.canonical_json(
            sorted(state.records(name), key=lambda r: r["record_id"])
        ) == contract.canonical_json(
            sorted(first.records(name), key=lambda r: r["record_id"])
        )
    rows = restarted.load_plan_operations(migration_id, [plan["plan_id"]])
    index = restarted.load_plan_operation_index(migration_id, [plan["plan_id"]])
    assert "plan_operations" not in reads
    assert len(rows) == len(index) == len(plan["operations"])
    assert {r["op_hash"] for r in index} == {
        plan_storage.op_hash(op) for op in plan["operations"]
    }
    # Another session changes the inventory table: it is read again.
    first.put(
        "source_objects",
        dict(first.records("source_objects")[0], record_id="added", object_key="k"),
    )
    store.save(first)
    reads.clear()
    again = restarted.load(migration_id)
    assert "source_objects" in reads
    assert again.get("source_objects", "added") is not None


def test_opening_does_not_wait_for_history_comments_and_suggestions(tmp_path):
    """Fabric round 16: every table read is a Spark job and they queue, so the history,
    comments, review requests and suggestions are read in the background. Connecting
    and the preflight complete while those reads are held back; their saved records
    are merged with this session's new events on first use."""

    import threading

    pytest.importorskip("deltalake")
    folder = str(tmp_path)
    session = _session(_LocalLakehouse(folder))
    session.plan()
    saved_events = {e["record_id"] for e in session.state.records("events")}
    gate = threading.Event()
    store = _LocalLakehouse(folder)
    store.disk_cache = False
    original = store._read_rows

    def held(collection, migration_id, **kwargs):
        if collection in _state.DEFERRED_ON_OPEN:
            assert gate.wait(30)
        return original(collection, migration_id, **kwargs)

    store._read_rows = held
    reopened, _ = fakes.make_session(
        store=store,
        fabric=session.fabric,
        token=session.token_provider,
        migration_id=session.state.migration["migration_id"],
    )
    reopened.purview_account = session.purview_account
    reopened.connect()
    reopened.preflight()
    state = reopened.state
    assert set(state.pending_collections()) == set(_state.DEFERRED_ON_OPEN)
    assert not gate.is_set()
    gate.set()
    events = {e["record_id"] for e in state.records("events")}
    assert saved_events < events  # the saved ones and this session's
    assert (
        not state.pending_collections() or "events" not in state.pending_collections()
    )
