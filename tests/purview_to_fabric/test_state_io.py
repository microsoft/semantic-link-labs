"""Few, cheap state reads and writes per decision (Delta commits cost seconds in Fabric)."""

import concurrent.futures
import os
import sys
import threading
import time
import types
from types import SimpleNamespace

import pytest

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._engine import MigrationBlockedError
from sempy_labs.migration._purview_to_fabric._proposals import (
    PlanContext,
    accept_changes,
    apply_direct,
    propose,
)
from sempy_labs.migration._purview_to_fabric._state import (
    LakehouseStateStore,
    MemoryStateStore,
    _spark_row_batches,
)
from tests.purview_to_fabric import fakes
from tests.purview_to_fabric.test_plan_storage import _LocalLakehouse, _first


def test_spark_state_payload_just_over_request_limit():
    rows = [{"record_json": "\u00e9" * 32769} for _ in range(8)]
    assert sum(len(row["record_json"].encode()) for row in rows) > 524288
    batches = list(_spark_row_batches(rows))
    assert len(batches) > 1
    assert [row for batch in batches for row in batch] == rows
    assert all(
        sum(len(row["record_json"].encode()) for row in batch) < 524288
        for batch in batches
    )


@pytest.mark.parametrize("schema", ["", "dbo"])
def test_state_paths_use_the_runtime_onelake_endpoint(monkeypatch, schema):
    monkeypatch.setattr(
        "sempy_labs._helper_functions._get_fabric_context_setting",
        lambda key: "https://onelake.dfs.daily.fabric.microsoft.com/",
    )
    store = LakehouseStateStore.__new__(LakehouseStateStore)
    store._schema = schema
    store.workspace_id = "workspace"
    store.lakehouse_id = "lakehouse"
    suffix = f"{schema}/" if schema else ""
    assert store._path("migration") == (
        "abfss://workspace@onelake.dfs.daily.fabric.microsoft.com/"
        f"lakehouse/Tables/{suffix}purview_migration_migration"
    )


@pytest.mark.parametrize(
    "stage,host",
    [
        ("daily", "daily-onelake.dfs.fabric.microsoft.com"),
        ("msit", "msit-onelake.dfs.fabric.microsoft.com"),
    ],
)
def test_direct_state_paths_follow_the_fabric_environment(monkeypatch, stage, host):
    context = pytest.importorskip("fabric.analytics.environment.context")
    from fabric.analytics.environment.base.context import InternalContext

    def no_runtime(key):
        raise ImportError("not in a Fabric notebook")

    monkeypatch.setattr(
        "sempy_labs._helper_functions._get_fabric_context_setting", no_runtime
    )
    store = LakehouseStateStore.__new__(LakehouseStateStore)
    store._schema = ""
    store.workspace_id = "workspace"
    store.lakehouse_id = "lakehouse"
    store.onelake_token = lambda: "unused"
    with context.SetFabricDefaultContext(
        internal_context=InternalContext(rollout_stage=stage)
    ):
        path = store._path("migration")
        api_host = context.FabricContext().pbi_shared_host
    assert path == (
        f"abfss://workspace@{host}/lakehouse/Tables/purview_migration_migration"
    )
    assert stage in api_host and "onelake" not in api_host


def test_prepare_tables_only_creates_missing_tables_and_reports_progress(monkeypatch):
    store = LakehouseStateStore.__new__(LakehouseStateStore)
    store.onelake_token = lambda: "unused"
    monkeypatch.setattr(store, "_path", lambda collection: collection)
    monkeypatch.setattr(store, "_exists", lambda collection: collection == "migration")
    tables, steps = [], []
    monkeypatch.setattr(
        store, "_append", lambda collection, rows: tables.append(collection)
    )
    store.prepare_tables(lambda done, total: steps.append((done, total)))
    assert sorted(tables) == sorted(c for c in contract.COLLECTIONS if c != "migration")
    total = len(contract.COLLECTIONS)
    assert steps == [(i, total) for i in range(total + 1)]


def test_prepare_tables_creates_tables_in_parallel_and_reports_on_caller(monkeypatch):
    store = LakehouseStateStore.__new__(LakehouseStateStore)
    store.onelake_token = lambda: "unused"
    monkeypatch.setattr(store, "_path", lambda collection: collection)
    monkeypatch.setattr(store, "_exists", lambda collection: False)
    together = threading.Barrier(2, timeout=10)
    created = []

    def append(collection, rows):
        if collection in contract.COLLECTIONS[:2]:
            together.wait()  # only returns when two tables are created at once
        created.append(collection)

    monkeypatch.setattr(store, "_append", append)
    caller = threading.get_ident()
    reported_on = set()
    store.prepare_tables(lambda done, total: reported_on.add(threading.get_ident()))
    assert sorted(created) == sorted(contract.COLLECTIONS)
    assert reported_on == {caller}


def test_prepare_tables_reports_every_table_and_then_raises_a_failure(monkeypatch):
    store = LakehouseStateStore.__new__(LakehouseStateStore)
    store.onelake_token = lambda: "unused"
    monkeypatch.setattr(store, "_path", lambda collection: collection)
    monkeypatch.setattr(store, "_exists", lambda collection: False)

    def append(collection, rows):
        if collection == "plans":
            raise PermissionError("no write access")

    monkeypatch.setattr(store, "_append", append)
    steps = []
    with pytest.raises(PermissionError):
        store.prepare_tables(lambda done, total: steps.append(done))
    assert steps[-1] == len(contract.COLLECTIONS)


def _session(store):
    session, _ = fakes.make_session(
        store=store, fabric=fakes.FakeFabric(), fabric_assets=True
    )
    session.connect()
    session.inventory()
    return session


def test_a_decision_and_its_revised_plan_are_saved_once():
    store = MemoryStateStore()
    session = _session(store)
    plan = session.plan()
    ready = _first(plan, status="ready")
    proposal = propose(
        session,
        [{"intent": "wave", "op_id": ready, "value": "W1"}],
        rationale="First.",
    )
    before = store.saves
    result = accept_changes(
        session, [(proposal["proposal_id"], "c1")], ctx=PlanContext(session, plan)
    )
    # The decision, the revised plan and the closed suggestion: one save.
    assert result["accepted"] == 1 and store.saves == before + 1
    before = store.saves
    session.assign([ready], actor="ren@contoso.com")
    assert store.saves == before + 1
    before = store.saves
    apply_direct(
        session,
        [{"intent": "review", "op_id": ready, "value": {"status": "deferred"}}],
        ctx=PlanContext(session, session._replan()),
    )
    assert store.saves == before + 1
    saved = store.documents[session.state.migration["migration_id"]]
    assert any(e["kind"] == "changes_recorded" for e in saved["events"])
    assert session.latest_plan()["plan_id"] in {p["plan_id"] for p in saved["plans"]}


def test_a_decision_that_cannot_be_saved_still_blocks_mutations():
    store = MemoryStateStore()
    session = _session(store)
    session.plan()
    store.fail_saves = True
    with pytest.raises(MigrationBlockedError, match="could not be saved"):
        session.decide(_first(session.plan(), status="ready"), "wave", "W")
    store.fail_saves = False
    with pytest.raises(MigrationBlockedError):
        session.decide(_first(session.plan(), status="ready"), "wave", "W")


def test_unchanged_tables_are_not_read_again_and_writes_by_others_are(tmp_path):
    pytest.importorskip("deltalake")
    store = _LocalLakehouse(str(tmp_path))
    session = _session(store)
    plan = session.plan()
    mid = session.state.migration["migration_id"]
    reads = []
    real = store._read_rows_uncached

    def spy(path, migration_id):
        reads.append(path.rsplit("purview_migration_", 1)[-1])
        return real(path, migration_id)

    store._read_rows_uncached = spy
    names = ["decisions", "approvals", "tasks", "comments"]
    store.load_collections(mid, names)
    reads.clear()
    store.load_collections(mid, names)
    assert reads == []
    # This session's own decision is added to the cache, not read back.
    session.assign([_first(plan, status="ready")], actor="ren@contoso.com")
    reads.clear()
    decisions = store.load_collections(mid, ["decisions"])["decisions"]
    assert reads == [] and any(d["choice"] == "assign" for d in decisions)
    # A decision another session saved is read.
    other = _LocalLakehouse(str(tmp_path))
    state = contract.MigrationState()
    state.put("migration", session.state.migration)
    state.put(
        "decisions",
        contract.make_decision(mid, None, "x", "wave", {"value": "W9"}, "someone"),
    )
    state._dirty["migration"].clear()
    other.save(state)
    decisions = store.load_collections(mid, ["decisions"])["decisions"]
    assert reads == ["decisions"]
    assert any((d.get("destination") or {}).get("value") == "W9" for d in decisions)
    # Plan records: read once, then kept current by this session's own revisions.
    store.load_collections(mid, ["plans"])
    revised = session.set_wave([_first(plan, status="ready")], "Wave 3")
    calls = []
    store._read_table = lambda *a, **k: calls.append(a) or []
    plans = store.load_collections(mid, ["plans"])["plans"]
    assert calls == [] and revised["plan_id"] in {p["plan_id"] for p in plans}


def test_plan_records_are_committed_after_their_operations(tmp_path):
    pytest.importorskip("deltalake")
    store = _LocalLakehouse(str(tmp_path))
    session = _session(store)
    plan = session.plan()
    events = []
    lock = threading.Lock()
    real = store._append

    def append(collection, rows):
        with lock:
            events.append(("start", collection))
        if collection == "plan_operations":
            time.sleep(0.2)
        real(collection, rows)
        with lock:
            events.append(("end", collection))

    store._append = append
    session.assign([_first(plan, status="ready")], actor="ren@contoso.com")
    collections = {c for _, c in events}
    assert {"decisions", "plan_operations", "plans", "events"} <= collections
    assert events.index(("start", "plans")) > events.index(("end", "plan_operations"))
    # The other tables were committed together, not one after another.
    first_end = min(i for i, e in enumerate(events) if e[0] == "end")
    assert sum(1 for e in events[:first_end] if e[0] == "start") >= 3


@pytest.mark.parametrize("denied", [False, True])
def test_list_migrations_checks_table_existence_before_starting_spark(
    monkeypatch, denied
):
    import sempy_labs._helper_functions as helpers

    probes = []

    def exists(path):
        probes.append(path)
        if denied:
            raise PermissionError("missing lakehouse access")
        return False

    utils = types.ModuleType("notebookutils")
    utils.fs = SimpleNamespace(exists=exists)
    monkeypatch.setitem(sys.modules, "notebookutils", utils)
    monkeypatch.setattr(helpers, "_pure_python_notebook", lambda: False)
    monkeypatch.setattr(
        helpers,
        "_create_spark_session",
        lambda: pytest.fail("The existence check should not start Spark"),
    )
    store = object.__new__(LakehouseStateStore)
    monkeypatch.setattr(store, "_table_path", lambda name: f"Tables/dbo/{name}")

    if denied:
        with pytest.raises(PermissionError, match="missing lakehouse access"):
            store.list_migrations()
    else:
        assert store.list_migrations() == []
    assert probes == ["Tables/dbo/purview_migration_migration"]


def test_spark_table_versions_fall_back_to_listing_the_delta_log(monkeypatch):
    import sempy_labs._helper_functions as helpers
    from sempy_labs.migration._purview_to_fabric._state import LakehouseStateStore

    class NoDeltaLog:
        def __getattr__(self, name):
            raise RuntimeError("no Delta log class")

    spark = SimpleNamespace(_jvm=NoDeltaLog(), _jsparkSession=None)
    monkeypatch.setattr(helpers, "_pure_python_notebook", lambda: False)
    monkeypatch.setattr(helpers, "_create_spark_session", lambda: spark)
    names = [
        "00000000000000000009.json",
        "00000000000000000010.checkpoint.parquet",
        "00000000000000000010.json",
        "00000000000000000010.crc",
        "_last_checkpoint",
        "00000000000000000011.json",
    ]
    utils = types.ModuleType("notebookutils")
    utils.fs = SimpleNamespace(
        exists=lambda p: True, ls=lambda p: [SimpleNamespace(name=n) for n in names]
    )
    monkeypatch.setitem(sys.modules, "notebookutils", utils)
    store = object.__new__(LakehouseStateStore)
    assert store._version("abfss://ws@onelake/lh/Tables/t") == 11
    utils.fs.ls = lambda p: (_ for _ in ()).throw(FileNotFoundError(p))
    assert store._version("abfss://ws@onelake/lh/Tables/missing") is None


def test_state_tables_leave_checkpoints_to_the_background(tmp_path):
    pytest.importorskip("deltalake")
    from deltalake import DeltaTable

    store = _LocalLakehouse(str(tmp_path))
    _session(store).plan()
    for name in ("migration", "plans", "plan_operations", "events"):
        table = DeltaTable(store._path(name))
        assert table.metadata().configuration["delta.checkpointInterval"] == "1000"


class _Option:
    def __init__(self, value=None):
        self.value = value

    def isDefined(self):
        return self.value is not None

    def get(self):
        return self.value


class _FakeJvmSpark:
    """Spark whose JVM Delta log reports given table versions and properties."""

    def __init__(self, tables, checkpoints=None):
        self.tables = tables  # path -> (version, {property: value})
        self.checkpoints = checkpoints or {}  # path -> last checkpoint version
        self.checkpointed = []
        self.sizes = {}
        self.statements = []
        outer = self

        class Snapshot:
            def __init__(self, path):
                self.path = path

            def version(self):
                return outer.tables.get(self.path, (-1, {}))[0]

            def sizeInBytes(self):
                return outer.sizes.get(self.path, 1000)

            def logSegment(self):
                version = outer.checkpoints.get(self.path, -1)
                return SimpleNamespace(
                    checkpointProvider=lambda: SimpleNamespace(version=lambda: version)
                )

            def metadata(self):
                config = outer.tables.get(self.path, (-1, {}))[1]
                return SimpleNamespace(
                    configuration=lambda: SimpleNamespace(
                        get=lambda k: _Option(config.get(k))
                    )
                )

        class Log:
            def __init__(self, path):
                self.path = path

            def update(self, *args):
                if len(args) != 3:
                    raise RuntimeError("Method update([]) does not exist")
                return Snapshot(self.path)

            def checkpoint(self):
                outer.checkpointed.append(self.path)

        delta = SimpleNamespace(DeltaLog=SimpleNamespace(forTable=lambda s, p: Log(p)))
        self._jvm = SimpleNamespace(
            org=SimpleNamespace(
                apache=SimpleNamespace(
                    spark=SimpleNamespace(sql=SimpleNamespace(delta=delta))
                )
            ),
            scala=SimpleNamespace(Option=SimpleNamespace(empty=lambda: None)),
        )
        self._jsparkSession = None
        self.settings = {}
        self.conf = SimpleNamespace(
            get=lambda k, d=None: self.settings.get(k, d),
            set=lambda k, v: self.settings.__setitem__(k, v),
            unset=lambda k: self.settings.pop(k, None),
        )

    def sql(self, text):
        self.statements.append(text)


def test_spark_tables_get_the_checkpoint_interval_once():
    from sempy_labs.migration._purview_to_fabric._state import LakehouseStateStore

    spark = _FakeJvmSpark(
        {
            "old": (40, {}),
            "tuned": (40, {"delta.checkpointInterval": "1000"}),
            "short": (40, {"delta.checkpointInterval": "100"}),
        }
    )
    store = object.__new__(LakehouseStateStore)
    assert store._prepare_spark_table(spark, "new") is True  # created with it
    assert store._prepare_spark_table(spark, "tuned") is False
    assert store._prepare_spark_table(spark, "old") is False
    assert store._prepare_spark_table(spark, "old") is False
    assert store._prepare_spark_table(spark, "short") is False
    assert spark.statements == [
        f"ALTER TABLE delta.`{name}` SET TBLPROPERTIES ('delta.checkpointInterval' = '1000')"
        for name in ("old", "short")
    ]


def test_tables_far_past_their_checkpoint_are_maintained_in_the_background(
    monkeypatch,
):
    from sempy_labs.migration._purview_to_fabric import _state
    from sempy_labs.migration._purview_to_fabric._state import LakehouseStateStore

    monkeypatch.setattr(_state, "MAINTENANCE_IDLE_SECONDS", 0)
    compacted = []

    class FakeDeltaTable:
        def __init__(self, path):
            self.path = path

        @classmethod
        def forPath(cls, spark, path):
            return cls(path)

        def optimize(self):
            return SimpleNamespace(
                executeCompaction=lambda: compacted.append(self.path)
            )

        def history(self, n):
            row = SimpleNamespace(
                asDict=lambda: {"version": 46, "operation": "OPTIMIZE"}
            )
            return SimpleNamespace(
                select=lambda *c: SimpleNamespace(collect=lambda: [row])
            )

    delta = types.ModuleType("delta")
    delta.tables = types.ModuleType("delta.tables")
    delta.tables.DeltaTable = FakeDeltaTable
    monkeypatch.setitem(sys.modules, "delta", delta)
    monkeypatch.setitem(sys.modules, "delta.tables", delta.tables)

    spark = _FakeJvmSpark(
        {"busy": (45, {}), "fresh": (20, {}), "objects": (60, {}), "held": (60, {})},
        checkpoints={"busy": 10, "fresh": 0, "objects": 0, "held": 0},
    )
    spark.sizes["objects"] = 500 * 1024 * 1024
    fast = "spark.microsoft.delta.optimize.fast.enabled"
    spark.settings[fast] = "true"
    seen = []
    FakeDeltaTable.optimize = lambda self: SimpleNamespace(
        executeCompaction=lambda: (
            compacted.append(self.path),
            seen.append(spark.settings.get(fast)),
        )
    )
    store = object.__new__(LakehouseStateStore)
    store._after_spark_append(spark, "decisions", "fresh", [])
    store._after_spark_append(spark, "decisions", "busy", [])
    store._after_spark_append(spark, "decisions", "busy", [])  # at most every 5 min
    store._after_spark_append(spark, "source_objects", "objects", [])
    with store.hold_maintenance():
        store._after_spark_append(spark, "events", "held", [])
        store._maintenance.shutdown(wait=True)
        assert "held" not in spark.checkpointed  # deferred while the tool works
        store._maintenance = concurrent.futures.ThreadPoolExecutor(1)
    store._maintenance.shutdown(wait=True)
    assert sorted(spark.checkpointed) == ["busy", "held", "objects"]
    # Fabric's fast optimize is off while compacting and restored after; large
    # tables (an inventory's objects) are only checkpointed.
    assert sorted(compacted) == ["busy", "held"] and seen == ["false", "false"]
    assert spark.settings[fast] == "true"
    assert store._benign_versions["busy"] == {46}


def test_a_new_sessions_first_decision_reads_only_the_plan_index(tmp_path):
    pytest.importorskip("deltalake")
    from sempy_labs.migration._purview_to_fabric import _plan_storage as plan_storage
    from tests.purview_to_fabric.test_plan_storage import _reads_back

    store = _LocalLakehouse(str(tmp_path))
    first = _session(store)
    plan = first.plan()
    later, _ = fakes.make_session(
        store=_LocalLakehouse(str(tmp_path)),
        fabric=first.fabric,
        token=first.token_provider,
        migration_id=first.state.migration["migration_id"],
    )
    later.connect()
    index_reads = []
    real_index = later.store.load_plan_operation_index
    later.store.load_plan_operation_index = lambda *a: index_reads.append(a) or (
        real_index(*a)
    )
    later.plan()  # the same plan: nothing new saved; its index is read ahead
    later._index_ahead[1].result()
    assert len(index_reads) == 1
    full_reads = []
    real = later.store.load_plan_operations
    later.store.load_plan_operations = lambda *a, **k: full_reads.append(a) or real(
        *a, **k
    )
    revised = later.assign([_first(plan, status="ready")], actor="ren@contoso.com")
    assert full_reads == [] and len(index_reads) == 1
    info = plan_storage.storage(later.latest_plan())
    assert info["depth"] == 2 and info["written"] == 1
    _reads_back(lambda: _LocalLakehouse(str(tmp_path)), later, revised)


class _Inline:
    """Runs table maintenance at once, on the thread that triggered it."""

    def submit(self, fn):
        fn()

    def shutdown(self, wait=True):
        pass


def test_deltalake_tables_are_checkpointed_in_the_background(tmp_path, monkeypatch):
    pytest.importorskip("deltalake")
    from deltalake import DeltaTable

    from sempy_labs.migration._purview_to_fabric import _state

    monkeypatch.setattr(_state, "CHECKPOINT_IN_BACKGROUND_AFTER", 3)
    store = _LocalLakehouse(str(tmp_path))
    # Deterministic: maintenance runs inline when it comes due, and failures surface.
    store._maintenance_executor = _Inline
    failures = []
    store._maintenance_failed = lambda path, exc: failures.append((path, repr(exc)))
    session = _session(store)
    plan = session.plan()
    for actor in ("a@x.com", "b@x.com", "c@x.com"):
        session.assign([_first(plan, status="ready")], actor=actor)
    assert failures == []
    log = os.path.join(store._path("decisions"), "_delta_log")
    assert any(n.endswith(".checkpoint.parquet") for n in os.listdir(log))
    assert len(DeltaTable(store._path("decisions")).to_pyarrow_table()) >= 3


def test_cached_reads_stay_valid_across_compaction(tmp_path):
    pytest.importorskip("deltalake")
    store = _LocalLakehouse(str(tmp_path))
    session = _session(store)
    plan = session.plan()
    mid = session.state.migration["migration_id"]
    session.assign([_first(plan, status="ready")], actor="a@x.com")
    store.load_collections(mid, ["decisions"])
    store._maintain_in_background(None, store._path("decisions"))
    store._maintenance.shutdown(wait=True)
    store._maintenance = concurrent.futures.ThreadPoolExecutor(1)
    reads = []
    real = store._read_rows_uncached
    store._read_rows_uncached = lambda *a: reads.append(a) or real(*a)
    session.assign([_first(plan, status="ready")], actor="b@x.com")
    decisions = store.load_collections(mid, ["decisions"])["decisions"]
    assert reads == []
    actors = {
        (d.get("destination") or {}).get("value", {}).get("actor") for d in decisions
    }
    assert {"a@x.com", "b@x.com"} <= actors


def test_deferred_maintenance_waits_until_the_tool_is_idle(monkeypatch):
    """A person deciding clicks again within seconds; maintenance started meanwhile
    slowed the next decision's writes (seen in Fabric)."""

    from sempy_labs.migration._purview_to_fabric import _state
    from sempy_labs.migration._purview_to_fabric._state import LakehouseStateStore

    now = [100.0]
    timers = []

    class Timer:
        def __init__(self, delay, fire):
            self.delay, self.fire, self.daemon = delay, fire, False
            timers.append(self)

        def start(self):
            pass

    monkeypatch.setattr(_state, "MAINTENANCE_IDLE_SECONDS", 30)
    monkeypatch.setattr(_state, "time", SimpleNamespace(monotonic=lambda: now[0]))
    monkeypatch.setattr(_state.threading, "Timer", Timer)
    store = object.__new__(LakehouseStateStore)
    started = []
    store._maintain_in_background = lambda spark, path: started.append(path)
    store._cache()
    with store.hold_maintenance():
        store._deferred = {"events": None}
    assert started == [] and [t.delay for t in timers] == [30]
    now[0] += 20
    with store.hold_maintenance():  # the next click, 20 s later: not idle yet
        pass
    now[0] += 10
    timers[0].fire()  # 10 s after that click: waits 20 s more
    assert started == [] and [t.delay for t in timers] == [30, 20]
    now[0] += 20
    timers[1].fire()
    assert started == ["events"] and store._deferred == {}


def test_each_delta_table_is_opened_once_per_store(tmp_path, monkeypatch):
    """Opening reads the whole log, seconds per table over the internet (seen on a
    workstation: 36 opens, 96 s of a 3-minute connect); later uses read only the
    new log entries."""

    deltalake = pytest.importorskip("deltalake")
    store = _LocalLakehouse(str(tmp_path))
    session = _session(store)
    session.assign([_first(session.plan(), status="ready")], actor="b@x.com")
    mid = session.state.migration["migration_id"]
    opened = []
    reading = [False]
    real = deltalake.DeltaTable

    class Counting(real):
        def __init__(self, path, *args, **kwargs):
            if reading[0]:
                opened.append(os.path.basename(str(path)))
            super().__init__(path, *args, **kwargs)

    def read(fn, *args):
        reading[0] = True
        try:
            return fn(*args)
        finally:
            reading[0] = False

    monkeypatch.setattr(deltalake, "DeltaTable", Counting)
    reader = _LocalLakehouse(str(tmp_path))
    # The collections read in the background are waited for here too.
    read(lambda m: reader.load(m).resolve_all(), mid)
    first = len(opened)
    assert first == len(set(opened))
    read(reader.load_collections, mid, ["decisions", "plans"])
    session.assign([_first(session.plan(), status="ready")], actor="a@x.com")
    decisions = read(reader.load_collections, mid, ["decisions"])["decisions"]
    assert len(opened) == first, opened[first:]
    assert any(
        (d.get("destination") or {}).get("value", {}).get("actor") == "a@x.com"
        for d in decisions
    )


@pytest.mark.parametrize(
    "owner,mode",
    [(7, 0o40700), (8, 0o40755), (8, 0o120777)],
    ids=["another_owner", "group_readable", "symlink"],
)
def test_disk_cache_is_off_unless_its_folder_is_private(
    monkeypatch, tmp_path, owner, mode
):
    from sempy_labs.migration._purview_to_fabric import _state

    folder = str(tmp_path / "kept")
    real = os.lstat
    monkeypatch.setattr(_state, "_disk_cache_folder", lambda: folder)
    monkeypatch.setattr(os, "getuid", lambda: 8, raising=False)
    monkeypatch.setattr(
        os,
        "lstat",
        lambda p, *a, **k: (
            SimpleNamespace(st_uid=owner, st_mode=mode)
            if os.path.normcase(str(p)) == os.path.normcase(folder)
            else real(p, *a, **k)
        ),
    )
    cache = _state._DiskCache("table", "migration")
    cache.put_value_now("rows", [{"record_id": "r1"}])
    assert not [n for n in os.listdir(folder) if n.endswith(".pickle")]
    assert cache.get("rows", explain=True) == (None, "untrusted_folder")


def test_disk_cache_uses_a_private_folder_per_user(monkeypatch, tmp_path):
    from sempy_labs.migration._purview_to_fabric import _state

    monkeypatch.setattr(os, "getuid", lambda: 4242, raising=False)
    assert _state._disk_cache_folder().endswith("sll-purview-to-fabric-4242")

    folder = str(tmp_path / "kept")
    real = os.lstat
    monkeypatch.setattr(_state, "_disk_cache_folder", lambda: folder)
    monkeypatch.setattr(
        os,
        "lstat",
        lambda p, *a, **k: (
            SimpleNamespace(st_uid=4242, st_mode=0o40700)
            if os.path.normcase(str(p)) == os.path.normcase(folder)
            else real(p, *a, **k)
        ),
    )
    cache = _state._DiskCache("table", "migration")
    cache.put_value_now("rows", [{"record_id": "r1"}])
    assert cache.get("rows") == [{"record_id": "r1"}]
