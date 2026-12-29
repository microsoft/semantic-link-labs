"""Versioned migration-state contract and stores (FR-42, FR-43, AC-37.3)."""

import json

import pytest

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._state import (
    JsonFileStateStore,
    MemoryStateStore,
)

UNICODE = "Ünïcødé ✓ 数据 <script>alert(1)</script>"


def _state():
    state = contract.MigrationState()
    migration = state.put(
        "migration",
        contract.make_migration(
            "tenant-1", "contoso", "ws-1", "Migration", "adi@contoso.com"
        ),
    )
    snapshot = state.put(
        "snapshots", contract.make_snapshot(migration["migration_id"], "adi", {})
    )
    payload = {"name": UNICODE, "futureProperty": {"nested": [1, {"x": None}]}}
    state.put(
        "source_objects",
        contract.make_source_object(
            snapshot["snapshot_id"], "data_map", "glossary_term", "t1", UNICODE, payload
        ),
    )
    return state, migration["migration_id"], snapshot["snapshot_id"]


@pytest.mark.parametrize("store_kind", ["memory", "json"])
def test_state_round_trips_identities_values_and_unknown_properties(
    store_kind, tmp_path
):
    store = (
        MemoryStateStore()
        if store_kind == "memory"
        else JsonFileStateStore(str(tmp_path))
    )
    state, migration_id, snapshot_id = _state()
    # A property written by a newer compatible version on an existing record.
    record = dict(state.records("source_objects")[0])
    record["added_by_newer_version"] = {"keep": True}
    state.put("source_objects", record)
    store.save(state)

    reopened = store.load(migration_id)
    obj = reopened.records("source_objects")[0]
    assert obj["object_key"] == "data_map:glossary_term:t1"
    assert obj["name"] == UNICODE
    assert obj["payload"]["futureProperty"] == {"nested": [1, {"x": None}]}
    assert obj["added_by_newer_version"] == {"keep": True}
    assert obj["payload_hash"] == contract.payload_hash(obj["payload"])
    assert reopened.get("snapshots", snapshot_id)["snapshot_id"] == snapshot_id

    # Saved and reopened by this version: still intact.
    store.save(reopened)
    again = store.load(migration_id).records("source_objects")[0]
    assert again["added_by_newer_version"] == {"keep": True}


def _signature(path):
    stat = path.stat()
    return (stat.st_mtime_ns, stat.st_size)


def test_json_store_rewrites_the_inventory_only_when_it_changes(tmp_path):
    store = JsonFileStateStore(str(tmp_path))
    state, migration_id, snapshot_id = _state()
    store.save(state)
    inventory = tmp_path / f"{migration_id}.source_objects.json"
    main = tmp_path / f"{migration_id}.json"
    assert "source_objects" not in json.loads(main.read_text(encoding="utf-8"))
    before = _signature(inventory)

    state.update("snapshots", snapshot_id, status=contract.SNAPSHOT_COMPLETE)
    store.save(state)
    assert _signature(inventory) == before

    record = dict(state.records("source_objects")[0], name="renamed")
    state.put("source_objects", record)
    store.save(state)
    assert _signature(inventory) != before
    reopened = store.load(migration_id)
    assert reopened.records("source_objects")[0]["name"] == "renamed"
    assert (
        reopened.get("snapshots", snapshot_id)["status"] == contract.SNAPSHOT_COMPLETE
    )
    assert [m["migration_id"] for m in store.list_migrations()] == [migration_id]


def test_a_single_file_state_still_loads_and_is_split_when_saved(tmp_path):
    state, migration_id, _ = _state()
    main = tmp_path / f"{migration_id}.json"
    main.write_text(json.dumps(state.to_document()), encoding="utf-8")
    store = JsonFileStateStore(str(tmp_path))
    reopened = store.load(migration_id)
    assert reopened.records("source_objects")[0]["name"] == UNICODE
    store.save(reopened)
    assert "source_objects" not in json.loads(main.read_text(encoding="utf-8"))
    again = JsonFileStateStore(str(tmp_path)).load(migration_id)
    assert again.records("source_objects")[0]["name"] == UNICODE


def test_another_sessions_inventory_change_is_kept_and_adopted(tmp_path):
    state, migration_id, snapshot_id = _state()
    JsonFileStateStore(str(tmp_path)).save(state)
    mine_store, theirs_store = (
        JsonFileStateStore(str(tmp_path)),
        JsonFileStateStore(str(tmp_path)),
    )
    mine, theirs = mine_store.load(migration_id), theirs_store.load(migration_id)
    record = dict(theirs.records("source_objects")[0], name="theirs")
    theirs.put("source_objects", record)
    theirs_store.save(theirs)

    mine.update("snapshots", snapshot_id, status=contract.SNAPSHOT_COMPLETE)
    mine_store.save(mine)
    assert mine.records("source_objects")[0]["name"] == "theirs"
    reopened = JsonFileStateStore(str(tmp_path)).load(migration_id)
    assert reopened.records("source_objects")[0]["name"] == "theirs"
    assert (
        reopened.get("snapshots", snapshot_id)["status"] == contract.SNAPSHOT_COMPLETE
    )


def test_earlier_revisions_survive_a_whole_document_save(tmp_path):
    store = JsonFileStateStore(str(tmp_path))
    state, migration_id, snapshot_id = _state()
    store.save(state)
    state.update("snapshots", snapshot_id, status=contract.SNAPSHOT_COMPLETE)
    store.save(state)

    reopened = store.load(migration_id)
    assert (
        reopened.get("snapshots", snapshot_id)["status"] == contract.SNAPSHOT_COMPLETE
    )
    [earlier] = reopened.superseded["snapshots"]
    assert (
        earlier["status"] == contract.SNAPSHOT_IN_PROGRESS and earlier["revision"] == 1
    )


def test_changed_records_get_a_new_revision_and_unchanged_ones_do_not():
    state, _, snapshot_id = _state()
    state.mark_saved()
    snapshot = state.get("snapshots", snapshot_id)
    state.put("snapshots", dict(snapshot))
    assert state.pending_records() == {}
    updated = state.update("snapshots", snapshot_id, status=contract.SNAPSHOT_COMPLETE)
    assert updated["revision"] == 2
    assert list(state.pending_records()) == ["snapshots"]


def test_suggestion_and_decision_stay_distinguishable():
    state, migration_id, _ = _state()
    suggestion = state.put(
        "suggestions",
        contract.make_suggestion(
            migration_id,
            "unified_catalog:governance_domain:d1",
            "create_domain",
            {"display_name": "Sales"},
            alternatives=[{"reuse": "fabric-domain-1"}],
            basis="same name",
        ),
    )
    decision = state.put(
        "decisions",
        contract.make_decision(
            migration_id,
            suggestion["suggestion_id"],
            suggestion["source_key"],
            "reuse",
            {"fabric_domain_id": "fabric-domain-1"},
            "adi@contoso.com",
            reason="already exists",
        ),
    )
    document = json.loads(state.to_json())
    reopened = contract.MigrationState(document)
    s = reopened.get("suggestions", suggestion["record_id"])
    d = reopened.get("decisions", decision["record_id"])
    assert s["proposed"] == {"display_name": "Sales"} and s["alternatives"]
    assert d["suggestion_id"] == s["suggestion_id"]
    assert d["choice"] == "reuse" and d["destination"] == {
        "fabric_domain_id": "fabric-domain-1"
    }
    assert d["provenance"]["actor"] == "adi@contoso.com"


def test_task_record_links_scope_dependencies_plan_and_history():
    state, migration_id, _ = _state()
    first = state.put(
        "tasks", contract.make_task(migration_id, "create_domain", {"domain": "d1"})
    )
    task = state.put(
        "tasks",
        contract.make_task(
            migration_id,
            "assign_workspace",
            {"workspace": "ws"},
            plan_revision="plan-3",
            dependencies=[first["task_id"]],
            assignment="ren@contoso.com",
            wave="wave-1",
        ),
    )
    for key in (
        "task_id",
        "scope",
        "operation",
        "dependencies",
        "assignment",
        "wave",
        "plan_revision",
        "approval",
        "status",
        "outcomes",
        "history",
    ):
        assert key in task
    assert task["dependencies"] == [first["task_id"]]
    assert task["status"] == contract.PLANNED


def test_newer_contract_version_is_refused_without_changes(tmp_path):
    state, migration_id, _ = _state()
    document = state.to_document()
    document["contract_version"] = contract.CONTRACT_VERSION + 1
    path = tmp_path / f"{migration_id}.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    before = path.read_text(encoding="utf-8")
    with pytest.raises(contract.StateCompatibilityError, match="newer"):
        JsonFileStateStore(str(tmp_path)).load(migration_id)
    assert path.read_text(encoding="utf-8") == before


@pytest.mark.parametrize(
    "document",
    [
        [],
        {"contract": "something-else", "contract_version": 1},
        {"contract": contract.CONTRACT_NAME},
        {
            "contract": contract.CONTRACT_NAME,
            "contract_version": 1,
            "tasks": [{"no": "id"}],
        },
    ],
)
def test_invalid_or_corrupted_state_is_refused(document):
    with pytest.raises(contract.StateCompatibilityError):
        contract.MigrationState(document)


def test_corrupted_json_file_is_reported_and_left_unchanged(tmp_path):
    path = tmp_path / "m1.json"
    path.write_text("{not json", encoding="utf-8")
    with pytest.raises(contract.StateCompatibilityError, match="unchanged"):
        JsonFileStateStore(str(tmp_path)).load("m1")
    assert path.read_text(encoding="utf-8") == "{not json"


def test_upgrade_keeps_the_original_recoverable_and_records_its_version(
    tmp_path, monkeypatch
):
    state, migration_id, _ = _state()
    old = state.to_document()
    old["contract_version"] = 0
    monkeypatch.setitem(
        contract._UPGRADES, 0, lambda doc: dict(doc, upgraded_note="v0->v1")
    )
    store = JsonFileStateStore(str(tmp_path))
    (tmp_path / f"{migration_id}.json").write_text(json.dumps(old), encoding="utf-8")

    reopened = store.load(migration_id)
    assert reopened.upgraded_from == 0
    assert reopened.extra["upgraded_note"] == "v0->v1"
    assert (
        reopened.records("source_objects")[0]["object_key"]
        == "data_map:glossary_term:t1"
    )
    store.save(reopened)
    backup = json.loads(
        (tmp_path / f"{migration_id}.v0.json").read_text(encoding="utf-8")
    )
    assert backup["contract_version"] == 0
    saved = json.loads((tmp_path / f"{migration_id}.json").read_text(encoding="utf-8"))
    assert saved["contract_version"] == contract.CONTRACT_VERSION
    assert saved["upgraded_from"] == 0


def test_filtered_reads_follow_every_change():
    """Filtered reads are cached per collection change: a put, an adopted record and a
    discard are all seen."""

    state, _, sid = _state()
    objects = state.records("source_objects", snapshot_id=sid)
    again = state.records("source_objects", snapshot_id=sid)
    assert again == objects and again is not objects
    again.clear()  # a caller's list is its own
    assert len(state.records("source_objects", snapshot_id=sid)) == len(objects)
    added = dict(objects[0], record_id="obj-new", object_key="k-new")
    state.put("source_objects", added)
    assert len(state.records("source_objects", snapshot_id=sid)) == len(objects) + 1
    state.mark_saved()
    other = dict(added, record_id="obj-other", object_key="k-other")
    state.merge_from({"source_objects": [other]})
    assert len(state.records("source_objects", snapshot_id=sid)) == len(objects) + 2
    state.discard("source_objects", lambda r: r["record_id"] != "obj-other")
    assert len(state.records("source_objects", snapshot_id=sid)) == len(objects) + 1
