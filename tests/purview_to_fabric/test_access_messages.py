"""Messages that say what to do when the state, the connection or Purview is unavailable."""

import os

import pytest

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric._agent import PurviewToFabricSession
from sempy_labs.migration._purview_to_fabric._engine import MigrationBlockedError
from sempy_labs.migration._purview_to_fabric._state import (
    MemoryStateStore,
    UnsupportedTableError,
    _query_delta,
    classify_read_error,
)
from tests.purview_to_fabric import fakes
from tests.purview_to_fabric.test_delegation import _adi, _ren
from tests.purview_to_fabric.test_plan_storage import _LocalLakehouse, _first


class DeltaProtocolError(Exception):
    """Stands in for deltalake's error (the classifier goes by its name)."""


@pytest.mark.parametrize(
    "error,kind",
    [
        (
            DeltaProtocolError(
                "The table has set these reader features: {'deletionVectors'} but "
                "these are not yet supported by the deltalake reader."
            ),
            "feature",
        ),
        (UnsupportedTableError("deletion vectors"), "feature"),
        (PermissionError("denied"), "access"),
        (OSError("HTTP 403 AuthorizationPermissionMismatch"), "access"),
        (ImportError("No module named 'deltalake'"), "package"),
        (TimeoutError("read timed out"), "other"),
    ],
)
def test_state_read_errors_are_told_apart(error, kind):
    assert classify_read_error(error) == kind


class _OldReaderStore(MemoryStateStore):
    def list_migrations(self):
        raise DeltaProtocolError(
            "The table has set these reader features: {'deletionVectors'} but these "
            "are not yet supported by the deltalake reader."
        )


def test_an_unsupported_table_feature_is_not_reported_as_missing_access():
    session, _ = fakes.make_session(store=_OldReaderStore())
    message = session.connect()["message"]
    assert "deletion vectors" in message and "deltalake>=1.6" in message
    assert "Your access was not the problem" in message
    assert "with your access" not in message


def test_fabric_written_state_with_deletion_vectors_is_read(tmp_path):
    """Fabric Spark creates every table with the deletion-vectors reader feature,
    which deltalake's pyarrow reader refuses; the state is read with its query engine.
    """

    deltalake = pytest.importorskip("deltalake")
    session, _ = fakes.make_session(
        store=_LocalLakehouse(str(tmp_path)),
        fabric=fakes.FakeFabric(),
        fabric_assets=True,
    )
    session.connect()
    session.inventory()
    plan = session.plan()
    for name in os.listdir(tmp_path):
        table = deltalake.DeltaTable(str(tmp_path / name))
        table.alter.add_feature(
            deltalake.TableFeatures.DeletionVectors,
            allow_protocol_versions_increase=True,
        )
    reader, _ = fakes.make_session(
        store=_LocalLakehouse(str(tmp_path)),
        fabric=session.fabric,
        migration_id=session.state.migration["migration_id"],
    )
    assert not reader.connect()["blocked"]
    assert len(reader.state.records("source_objects")) == len(
        session.state.records("source_objects")
    )
    assert contract.canonical_json(reader.saved_operations()) == (
        contract.canonical_json(plan["operations"])
    )
    some = [op["op_id"] for op in plan["operations"][:3]]
    assert sorted(reader.saved_operations(some)) == sorted(some)
    # Recording a decision on such tables still works (appends are supported).
    reader.assign([_first(plan, status="ready")], actor="ren@contoso.com")
    assert reader.latest_plan()["revision"] == plan["revision"] + 1


def test_query_filters_quote_values(tmp_path):
    deltalake = pytest.importorskip("deltalake")
    import pyarrow as pa

    path = str(tmp_path / "t")
    deltalake.write_deltalake(
        path, pa.table({"op_id": ["tag|O'Brien", "x"], "n": [1, 2]}), mode="append"
    )
    table = deltalake.DeltaTable(path)
    rows = _query_delta(table, [("op_id", "in", ["tag|O'Brien"])], ["n"])
    assert rows.to_dict(orient="records") == [{"n": 1}]
    assert _query_delta(table, [("op_id", "in", [])], ["n"]).empty
    injected = _query_delta(table, [("op_id", "=", "x' OR '1'='1")], None)
    assert injected.empty


def test_an_unconnected_agent_session_says_how_to_connect():
    session, _ = fakes.make_session(fabric=fakes.FakeFabric(), fabric_assets=True)
    agent = PurviewToFabricSession(session, agent="Test Agent")
    with pytest.raises(
        MigrationBlockedError, match=r"Call connect\(\) on this session"
    ):
        agent.plan()
    agent.connect()
    agent.inventory()
    assert agent.plan()["revision"] == 1


def test_without_purview_the_tool_points_to_a_service_principal_or_device_code():
    _, store, fabric, _ = _adi()
    ren, _ = _ren(store, fabric, purview=False)
    detail = ren.connection["source_access"]["detail"]
    assert "'Service principal'" in detail and "'Microsoft sign-in'" in detail
    with pytest.raises(
        MigrationBlockedError, match="'Service principal' or 'Microsoft sign-in'"
    ):
        ren.inventory()
    agent = PurviewToFabricSession(ren, agent="Test Agent")
    with pytest.raises(MigrationBlockedError, match="purview_auth='device_code'"):
        agent.inventory()


def test_suggestions_from_another_session_are_noticed_without_planning():
    from tests.purview_to_fabric.test_agent import _connect, _shared

    agent, controller, widget, store, _ = _shared()
    _connect(controller)
    assert widget.suggestions["open_total"] == 0
    controller.handle({"action": "poll_reviews"})  # nothing new
    assert "notice" not in widget.suggestions
    session = controller.session

    def no_planning(*args, **kwargs):
        raise AssertionError("noticing suggestions must not plan")

    session.plan = session._replan = no_planning
    agent.plan()
    ready = agent.query("operations", filters={"status": "ready"})["rows"][0]
    agent.propose(
        [{"intent": "wave", "op_id": ready["op_id"], "value": "Wave 1"}],
        rationale="Board report first.",
    )
    agent.request_review("Please look at the wave.")
    controller.handle({"action": "poll_reviews"})
    notice = widget.suggestions["notice"]
    assert widget.suggestions["open_total"] == 1
    assert notice["suggestions"] == 1 and notice["requests"] == 1
    assert notice["from"] == ["Test Agent"]
    assert widget.decide["queues"]["suggestions"] == 1
    assert widget.busy is False
    # Unchanged tables: a version check only, no records read.
    reads = []
    real = store.load_collections
    store.load_collections = lambda *a, **k: reads.append(a) or real(*a, **k)
    controller.handle({"action": "poll_reviews"})
    assert reads == []


def test_suggestions_read_in_by_an_own_action_are_still_noticed():
    """Seen on the tenant: a comment (or a decision) between another session's proposal
    and the next check read the proposals in, so the check found nothing new."""

    from tests.purview_to_fabric.test_agent import _connect, _shared

    agent, controller, widget, store, _ = _shared()
    agent.plan()
    ready = agent.query("operations", filters={"status": "ready"})["rows"]
    agent.propose(
        [{"intent": "wave", "op_id": ready[0]["op_id"], "value": "W1"}], "First."
    )
    _connect(controller)
    # What was there when the migration opened is not new.
    assert "notice" not in widget.suggestions
    controller.handle({"action": "poll_reviews"})
    assert "notice" not in widget.suggestions

    agent.propose(
        [{"intent": "wave", "op_id": ready[1]["op_id"], "value": "W2"}], "Then."
    )
    controller.handle({"action": "comment", "subject": "migration", "text": "Hi."})
    first = widget.suggestions["notice"]
    assert first["suggestions"] == 1 and first["from"] == ["Test Agent"]
    controller.handle({"action": "poll_reviews"})
    assert widget.suggestions["notice"] == first  # kept, not counted twice

    agent.request_review("Please look.")
    controller.handle(
        {
            "action": "decide",
            "subject": ready[2]["op_id"],
            "aspect": "note",
            "value": "x",
        }
    )
    controller.handle({"action": "poll_reviews"})
    second = widget.suggestions["notice"]
    assert second["id"] != first["id"]
    assert second["requests"] == 1 and second["suggestions"] == 0


def test_handled_rest_failures_print_no_traceback_outside_fabric(capfd, monkeypatch):
    import logging

    # A workstation: no logging handler anywhere (pytest adds one to the root logger).
    monkeypatch.setattr(logging.getLogger(), "handlers", [])

    from sempy._utils._log import log

    from sempy_labs.migration._purview_to_fabric._fabric import (
        FabricOperationError,
        SemanticLinkFabricAdapter,
    )

    @log
    def get_missing_item():
        raise RuntimeError(
            "404 EntityNotFound: The requested resource could not be found"
        )

    logger = logging.getLogger("SemPy")
    assert not logger.handlers  # outside Fabric: only Python's stderr fallback
    with pytest.raises(FabricOperationError):
        SemanticLinkFabricAdapter._call(get_missing_item)
    session, _ = fakes.make_session(fabric=fakes.FakeFabric(), fabric_assets=True)
    agent = PurviewToFabricSession(session, agent="Test Agent")
    session.fabric.tenant_id = get_missing_item
    with pytest.raises(RuntimeError):
        agent.connect()
    captured = capfd.readouterr()
    assert "Traceback" not in captured.err + captured.out
    # Outside the tool, Semantic Link's own logging is unchanged.
    with pytest.raises(RuntimeError):
        get_missing_item()
    assert "Traceback" in capfd.readouterr().err
