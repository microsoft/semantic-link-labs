"""Read-only assessment report (FR-91, TS-67)."""

import csv
import io
import json

from sempy_labs.migration._purview_to_fabric import _assessment as assessment
from sempy_labs.migration._purview_to_fabric._agent import PurviewToFabricSession
from tests.purview_to_fabric import fakes
from tests.purview_to_fabric.happy_path import controller


def _inventoried(**options):
    fabric = fakes.FakeFabric()
    session, http = fakes.make_session(fabric=fabric, fabric_assets=True, **options)
    session.connect()
    session.inventory()
    return session, fabric, http


def test_the_assessment_writes_nothing_and_names_its_snapshot():
    session, fabric, http = _inventoried()
    calls = len(http.calls)
    report = session.assessment()
    assert fabric.writes == []
    assert len(http.calls) == calls  # the saved inventory; Purview is not read again
    snapshot = session._require_connected().latest_snapshot()
    assert report["snapshot_id"] == snapshot["snapshot_id"]
    assert report["reads_complete"] is True
    assert not any(r["lower_bound"] for r in report["reconciliation"])
    effort = report["effort"]
    assert effort["operations"] == sum(effort["operations_by_kind"].values())
    assert {
        "decisions_needed",
        "guided_work",
        "planned_creates",
        "prerequisites",
    } <= set(effort)
    assert not {"hours", "days", "cost", "schedule"} & set(effort)
    totals = report["coverage"]["totals"]
    assert totals["total"] == totals["go"] + totals["later"] + totals["kept"]
    assert report["saved_objects"]


def test_the_latest_completed_snapshot_is_described():
    session, _, _ = _inventoried()
    first = session.assessment()["snapshot_id"]
    session.inventory()
    second = session.assessment()["snapshot_id"]
    assert second != first
    assert second == session._require_connected().latest_snapshot()["snapshot_id"]


def test_incomplete_scopes_are_lower_bounds_with_a_next_action():
    session, fabric, _ = _inventoried(deny_data_assets=True)
    report = session.assessment()
    assert report["reads_complete"] is False
    lower = [r for r in report["reconciliation"] if r["lower_bound"]]
    assert {r["entity"] for r in lower} >= {"data_assets"}
    assert all(r["next_action"] for r in lower)
    assert fabric.writes == []


def test_exports_hold_no_secrets_and_make_no_tenant_wide_claim():
    session, _, _ = _inventoried(deny_data_assets=True)
    html = session.assessment_export("html")
    data = json.loads(session.assessment_export("json"))
    text = session.assessment_export("csv")
    assert data["snapshot_id"] and data["kind"]
    head = next(csv.reader(io.StringIO(text)))
    assert head == ["section", "item", "metric", "value"]
    assert "\r" not in text
    for out in (html, json.dumps(data), text):
        assert "Bearer" not in out and "access_token" not in out
        assert fakes.FakeTokenProvider().token not in out
    assert assessment.PERMISSIONS_WARNING in html
    assert data["statement"] == assessment.NO_TENANT_CLAIM
    assert data["changes"] == assessment.NO_WRITES


def test_an_agent_can_read_the_assessment():
    session, _, _ = _inventoried()
    agent = PurviewToFabricSession(session, agent="Test Agent", model="model-1")
    rows = agent.query("assessment")["rows"]
    assert rows and all("section" in r for r in rows)


def test_one_click_in_the_widget_downloads_the_report():
    ctl, widget, fabric = controller()
    ctl.handle({"action": "assessment", "format": "html"})
    assert widget.assessment["snapshot_id"]
    assert widget.export["name"].endswith(".html")
    assert "read-only" in widget.status["message"]
