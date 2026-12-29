"""Verify (UX v3): coverage per source, past reports, sign-off statuses and filters."""

from sempy_labs.migration._purview_to_fabric._widget import (
    closeout_by_source,
    task_filter,
)
from tests.purview_to_fabric import happy_path
from tests.purview_to_fabric.test_closeout import controller


def test_coverage_groups_every_field_by_source_type_largest_first():
    rows = [
        {"source_type": "azure_sql_table", "outcome": "migrated"},
        {"source_type": "adls_gen2_path", "outcome": "kept"},
        {"source_type": "adls_gen2_path", "outcome": "excluded"},
        {"source_kind": "unified_catalog", "outcome": "kept"},
    ]
    groups = closeout_by_source(rows)
    assert [g["key"] for g in groups][0] == "adls_gen2_path"
    assert groups[0]["counts"] == {"kept": 1, "excluded": 1}
    assert sum(g["total"] for g in groups) == len(rows)
    assert any(g["concept"] for g in groups)


def test_the_closeout_publishes_coverage_and_past_reports_with_their_verdict():
    ctl, widget, _ = controller()
    ctl.handle({"action": "closeout"})
    card = widget.closeout
    assert sum(g["total"] for g in card["by_source"]) == card["total"]
    assert [r["verdict"] for r in card["reports"]] == ["accept"]
    ctl.handle({"action": "closeout_accept", "fingerprint": card["fingerprint"]})
    # Accepting keeps the coverage and marks the report complete.
    assert widget.closeout["by_source"] == card["by_source"]
    assert widget.closeout["reports"][0]["verdict"] == "complete"
    ctl.handle({"action": "closeout"})
    assert len(widget.closeout["reports"]) == 2


def test_sign_off_accepts_not_applicable_and_it_settles_the_check():
    c, w, _ = happy_path.controller()
    c.handle({"action": "readiness"})
    key = w.readiness["continuity"][0]["key"]
    c.handle(
        {
            "action": "continuity",
            "check": key,
            "status": "not_applicable",
            "evidence": "No labels in this tenant",
            "source": "Security team",
        }
    )
    checks = {x["key"]: x for x in w.readiness["continuity"]}
    assert checks[key]["status"] == "not_applicable"


def test_outstanding_work_lists_only_open_changes():
    rows = [
        {"outcome": "applied", "status": "ready"},
        {"status": "noop"},
        {"status": "excluded"},
        {"status": "ready", "title": "Create domain"},
    ]
    assert task_filter(rows, {"open": "1"}) == [rows[3]]
    assert len(task_filter(rows, {})) == 4


def test_a_coverage_count_opens_explore_on_that_source_type():
    from tests.purview_to_fabric.test_explore import _open

    ctl, widget, _ = happy_path.controller()
    _open(ctl, mode="objects")
    every = widget.objects["rows_total"]
    _open(ctl, mode="objects", stype="azure_sql_table")
    sql = widget.objects
    assert 0 < sql["rows_total"] < every
    assert {r["type"] for r in sql["rows"]} == {"azure_sql_table"}
