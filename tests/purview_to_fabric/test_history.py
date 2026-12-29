"""History (UX v3): the Activity log is filtered and paged in the notebook."""

import datetime as dt
import time

from sempy_labs.migration._purview_to_fabric import _contract as contract
from sempy_labs.migration._purview_to_fabric import _history_query as hq
from tests.purview_to_fabric import happy_path


def _event(kind, at, actor="adi@contoso.com", **props):
    return {
        "record_id": f"{kind}-{at}",
        "kind": kind,
        "at": at,
        "actor": actor,
        "properties": props,
    }


class _State:
    def __init__(self, events=(), tasks=(), decisions=()):
        self._r = {
            "events": list(events),
            "tasks": list(tasks),
            "decisions": list(decisions),
        }

    def records(self, name):
        return self._r[name]


def _task(task_id, at, status="applied", actor="adi@contoso.com", reverses=None):
    return {
        "task_id": task_id,
        "title": f"Create {task_id}",
        "status": status,
        "reverses": reverses,
        "outcomes": [{"status": status, "at": at, "actor": actor, "detail": "Done."}],
    }


NOW = dt.datetime(2026, 12, 14, 12, 0, 0)


def test_changes_belong_to_the_run_their_actor_finished_next():
    state = _State(
        events=[
            _event("execution", "2026-12-14T10:05:00Z", applied=2, failed=["x"]),
            _event("execution", "2026-12-14T11:05:00Z", applied=1),
            _event("policy_saved", "2026-12-13T09:00:00Z"),
        ],
        tasks=[
            _task("a", "2026-12-14T10:01:00Z"),
            _task("b", "2026-12-14T10:02:00Z", status="failed"),
            _task("c", "2026-12-14T11:01:00Z"),
        ],
    )
    rows = hq.activity_events(state, undoable=["a"])
    first, second = [r for r in rows if r["kind"] == "execution"][::-1]
    assert (
        first["tally"] == {"applied": 1, "failed": 1} and first["outcome"] == "failed"
    )
    assert second["children"] == 1
    page, facets = hq.query_activity(rows, {}, now=NOW)
    # Collapsed: runs and other events only, until a run is opened.
    assert [r["kind"] for r in page] == ["execution", "execution", "policy_saved"]
    page, _ = hq.query_activity(rows, {"expand": first["id"]}, now=NOW)
    assert [r["id"] for r in page if r.get("child")] == ["b:0", "a:0"]
    assert facets["counts"] == {"runs": 2, "applied": 3, "policy": 1}
    assert next(r for r in rows if r["id"] == "a:0")["undoable"]


def test_filters_type_who_when_and_outcome_with_counts_that_ignore_their_own_filter():
    state = _State(
        events=[
            _event("policy_saved", "2026-12-14T09:00:00Z"),
            _event(
                "decision_delegated", "2026-12-10T09:00:00Z", actor="ren@contoso.com"
            ),
            _event(
                "inventory_completed", "2026-11-01T09:00:00Z", counts={"assets": 39}
            ),
        ],
        tasks=[_task("a", "2026-12-14T08:00:00Z", status="failed")],
    )
    rows = hq.activity_events(state)
    page, facets = hq.query_activity(rows, {"types": "requests,reads"}, now=NOW)
    assert {r["type"] for r in page} == {"requests", "reads"}
    assert facets["counts"]["policy"] == 1  # the type chips still count every type
    page, _ = hq.query_activity(rows, {"when": "7d"}, now=NOW)
    assert "reads" not in {r["type"] for r in page}
    page, _ = hq.query_activity(rows, {"when": "today"}, now=NOW)
    assert {r["kind"] for r in page} == {"policy_saved", "change"}
    page, facets = hq.query_activity(
        rows, {"when": "custom", "since": "2026-12-01", "until": "2026-12-10"}, now=NOW
    )
    assert [r["kind"] for r in page] == ["decision_delegated"]
    page, facets = hq.query_activity(rows, {"who": "ren@contoso.com"}, now=NOW)
    assert len(page) == 1 and dict(facets["who"])["adi@contoso.com"] == 3
    page, facets = hq.query_activity(rows, {"outcome": "failed"}, now=NOW)
    # Filtering by outcome lists changes on their own, outside their run.
    assert [r["id"] for r in page] == ["a:0"] and facets["flat"]
    page, _ = hq.query_activity(rows, {"query": "inventory"}, now=NOW)
    assert not page
    page, _ = hq.query_activity(rows, {"query": "39 object"}, now=NOW)
    assert [r["kind"] for r in page] == ["inventory_completed"]
    text = hq.to_csv(hq.matching(rows, {"types": "policy"}, now=NOW))
    assert text.splitlines()[0] == "When,Type,What,Detail,Who,Outcome"
    assert "Policy saves,Policy saved" in text and len(text.splitlines()) == 2


def test_the_widget_pages_activity_and_never_sends_the_whole_log():
    c, w, _ = happy_path.controller()
    state = c.session.state
    mid = state.migration["migration_id"]
    for i in range(12_000):
        state.put(
            "events",
            contract.make_event(
                mid, "plan_revised", "adi@contoso.com", {"operations": i}
            ),
        )
    started = time.perf_counter()
    c.handle({"action": "view", "view": "history"})
    c._publish_history()
    page = w.view_activity
    assert page["all_total"] > 12_000 and len(page["rows"]) == 50
    assert page["counts"]["decisions"] >= 12_000
    c.handle({"action": "view", "view": "activity", "types": "reads"})
    reads = w.view_activity
    assert reads["total"] == reads["counts"]["reads"] < 50
    c.handle({"action": "view", "view": "activity", "types": "decisions", "offset": 0})
    c.handle({"action": "view", "view": "activity", "offset": 50})
    assert w.view_activity["offset"] == 50 and len(w.view_activity["rows"]) == 50
    assert time.perf_counter() - started < 10
    assert "timeline" not in w.history
    c.handle({"action": "history_export"})
    assert w.export["name"] == "purview-to-fabric-history.csv"


def test_applied_changes_take_the_same_filters():
    rows = [
        {
            "title": "Create a",
            "actor": "adi",
            "at": "2026-12-14T10:00:00Z",
            "status": "applied",
        },
        {
            "title": "Create b",
            "actor": "ren",
            "at": "2026-11-01T10:00:00Z",
            "status": "reversed",
        },
        {
            "title": "Create c",
            "actor": "adi",
            "at": "2026-12-14T10:00:00Z",
            "status": "failed",
        },
    ]
    assert [r["title"] for r in hq.filter_changes(rows, {"who": "ren"}, now=NOW)] == [
        "Create b"
    ]
    assert [
        r["title"] for r in hq.filter_changes(rows, {"outcome": "undone"}, now=NOW)
    ] == ["Create b"]
    assert len(hq.filter_changes(rows, {"when": "today"}, now=NOW)) == 2
    assert [
        r["title"] for r in hq.filter_changes(rows, {"outcome": "failed"}, now=NOW)
    ] == ["Create c"]


def test_the_agent_api_reads_a_filtered_page_of_history():
    from tests.purview_to_fabric.test_agent import _shared

    agent, *_ = _shared()
    every = agent.history(limit=5)
    assert every["total"] >= len(every["rows"]) and len(every["rows"]) <= 5
    reads = agent.history(types=["reads"])
    assert reads["rows"] and all(r["type"] == "reads" for r in reads["rows"])
    assert reads["counts"] == every["counts"]
