"""Scrubbing tenant IDs kept in clear by earlier releases from the saved history
(AC-42.10): an explicit admin step, a dry run by default."""

import json

import pytest

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._agent import PurviewToFabricSession
from sempy_labs.migration._purview_to_fabric._engine import MigrationBlockedError
from tests.purview_to_fabric import fakes
from sempy_labs.migration._purview_to_fabric._state import MemoryStateStore
from tests.purview_to_fabric import test_plan_storage
from tests.purview_to_fabric.test_plan_storage import _stores


class _LeasedLocalLakehouse(test_plan_storage._LocalLakehouse):
    """The local Delta store with the leases of a Fabric notebook (in memory)."""

    _memory = MemoryStateStore()
    claim, release, leases = (
        lambda self, *a, **k: self._memory.claim(*a, **k),
        lambda self, *a, **k: self._memory.release(*a, **k),
        lambda self, *a, **k: self._memory.leases(*a, **k),
    )


@pytest.fixture(autouse=True)
def _leased_lakehouse(monkeypatch):
    monkeypatch.setattr(test_plan_storage, "_LocalLakehouse", _LeasedLocalLakehouse)


def _rows_with_clear_tenant(store, migration_id):
    """``{collection: rows}`` holding the clear tenant ID, outside source data."""

    return store.rewrite_history(
        migration_id,
        lambda name, record: (
            record if fakes.TENANT in json.dumps(record, default=str) else None
        ),
    )


def _older_release_state(store, monkeypatch):
    """A migration saved as earlier releases did, with tenant IDs in clear in the
    migration record, a picked assignee and the plan; then opened by this release,
    which re-keys the latest revisions (the earlier rows keep the clear values)."""

    with monkeypatch.context() as old:
        old.setattr(contract, "identity_key", lambda value: value)
        session, _ = fakes.make_session(
            store=store, fabric=fakes.FakeFabric(), fabric_assets=True
        )
        session.connect()
        session.inventory()
        op_id = session.plan()["operations"][0]["op_id"]
        person = next(
            p for p in session.people()["people"] if p["object_id"] == "oid-ren"
        )
        session.assign([op_id], principal=person)
        # The remembered Purview sign-in: the tenant inside the subject.
        session.decide_many(
            [(f"auth|{fakes.TENANT}|oid-adi", "auth", {"auth_mode": "default"})],
            replan=False,
        )
        session.plan()
    migration_id = session.state.migration["migration_id"]
    assert {"migration", "decisions", "plan_operations"} <= set(
        _rows_with_clear_tenant(store, migration_id)
    )
    return session, migration_id


def _reopen(reopen, session, migration_id):
    again, _ = fakes.make_session(
        store=reopen(),
        fabric=session.fabric,
        token=session.token_provider,
        migration_id=migration_id,
    )
    assert not again.connect()["blocked"]
    return again


@pytest.mark.parametrize("kind", ["memory", "json", "lakehouse"])
def test_a_dry_run_counts_and_apply_rewrites_only_non_source_rows(
    kind, tmp_path, monkeypatch
):
    store, reopen = _stores(kind, tmp_path)
    session, migration_id = _older_release_state(store, monkeypatch)
    again = _reopen(reopen, session, migration_id)
    source_before = again.store.load(migration_id).records("source_objects")

    dry = again.scrub_tenant_ids()
    assert not dry["applied"] and dry["total"] > 0 and "Dry run" in dry["message"]
    assert _rows_with_clear_tenant(reopen(), migration_id)  # nothing changed

    done = again.scrub_tenant_ids(apply=True)
    assert done["applied"] and done["rows"] == dry["rows"]
    assert "VACUUM" in done["message"] and "never vacuums" in done["message"]
    assert _rows_with_clear_tenant(reopen(), migration_id) == {}
    assert again.scrub_tenant_ids()["total"] == 0

    # Plans still read back exactly, and nothing else about the state changed.
    reader = _reopen(reopen, session, migration_id)
    saved = reader.saved_operations()
    assignment = next(op for op in saved if op.get("assignment"))["assignment"]
    assert assignment["principal"]["tenant_id"] == contract.identity_key(fakes.TENANT)
    assert assignment["principal"]["object_id"] == "oid-ren"
    assert reader.store.load(migration_id).records("source_objects") == source_before
    reader.plan()


def test_apply_needs_the_exclusive_lease_and_a_person(monkeypatch, tmp_path):
    store, reopen = _stores("memory", tmp_path)
    session, migration_id = _older_release_state(store, monkeypatch)
    again = _reopen(reopen, session, migration_id)
    store.claim(migration_id, "some-op", "another-session", "Ren")
    with pytest.raises(MigrationBlockedError, match="Ren"):
        again.scrub_tenant_ids(apply=True)
    assert _rows_with_clear_tenant(store, migration_id)
    store.release(migration_id, "some-op", "another-session")

    agent = PurviewToFabricSession(again, agent="Test Agent", model="m")
    assert agent.scrub_tenant_ids()["total"] > 0
    with pytest.raises(PermissionError):
        agent.scrub_tenant_ids(apply=True)
