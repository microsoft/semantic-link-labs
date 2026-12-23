import json
import re
import sys
from types import SimpleNamespace

import pandas as pd
import pytest

import sempy_labs._helper_functions as helpers
import sempy_labs.admin._activities as activities
import sempy_labs.lakehouse._schemas as schemas


@pytest.fixture
def api(monkeypatch):
    """Fakes the API with two pages of one event each per window and records the requests."""
    requests = []

    def pages(request):
        day = re.search(r"startDateTime='(\d{4}-\d{2}-\d{2})", request).group(1)
        for page in range(2):
            requests.append(request if page == 0 else "next-page")
            event = {"Id": str(len(requests)), "CreationTime": f"{day}T08:00:00"}
            body = {"activityEventEntities": [event]}
            if page == 0:
                event.update(RecordType=20, IsSuccess=True, Models=[{"name": "Sales"}])
                body["continuationToken"] = "token"
            yield body

    monkeypatch.setattr(
        activities, "_base_api", lambda request, **kwargs: pages(request)
    )
    return requests


@pytest.fixture
def exports(monkeypatch):
    saved = []
    monkeypatch.setattr(activities, "is_schema_enabled", lambda **kwargs: True)
    monkeypatch.setattr(
        activities, "save_as_delta_table", lambda **kwargs: saved.append(kwargs)
    )
    return saved


def _windows(requests):
    return [r.split("?")[1] for r in requests if r != "next-page"]


def test_single_day_request_is_unchanged_and_unlimited(api, monkeypatch):
    monkeypatch.setattr(activities, "_MAX_API_CALLS", 1)
    monkeypatch.setattr(activities, "_MAX_ROWS", 1)

    df = activities.list_activity_events(
        "2026-12-01T07:55:00",
        "2026-12-01T08:55:00",
        activity_filter="viewreport",
        user_id_filter="a@b.com",
    )

    assert _windows(api) == [
        "startDateTime='2026-12-01T07:55:00'&endDateTime='2026-12-01T08:55:00'"
        "&$filter=Activity eq 'viewreport' and UserId eq 'a@b.com'"
    ]
    assert df["Id"].tolist() == ["1", "2"]


def test_single_day_request_converts_offsets_to_utc(api):
    activities.list_activity_events("2026-12-01T01:00:00+03:00", "2026-11-30T23:00:00")

    assert _windows(api) == [
        "startDateTime='2026-11-30T22:00:00.000Z'&endDateTime='2026-11-30T23:00:00'"
    ]


def test_multiple_days_are_split_by_utc_day(api):
    result = activities.list_activity_events(
        "2026-12-01T22:00:00-04:00", "2026-12-04T10:00:00", return_dataframe=False
    )

    assert _windows(api) == [
        "startDateTime='2026-12-02T02:00:00.000Z'&endDateTime='2026-12-02T23:59:59.999Z'",
        "startDateTime='2026-12-03T00:00:00.000Z'&endDateTime='2026-12-03T23:59:59.999Z'",
        "startDateTime='2026-12-04T00:00:00.000Z'&endDateTime='2026-12-04T10:00:00.000Z'",
    ]
    assert len(result["activityEventEntities"]) == 6


def test_day_limit_excludes_the_day_starting_at_the_end_time(api):
    activities.list_activity_events("2026-11-01", "2026-11-29")
    assert len(_windows(api)) == 28

    api.clear()
    with pytest.raises(ValueError, match="29 UTC days"):
        activities.list_activity_events("2026-11-01", "2026-11-30")
    with pytest.raises(ValueError, match="start_time"):
        activities.list_activity_events("2026-11-02", "2026-11-01")
    assert api == []


@pytest.mark.parametrize(
    "limit, value, calls", [("_MAX_API_CALLS", 3, 3), ("_MAX_ROWS", 3, 4)]
)
def test_reaching_a_limit_keeps_complete_days_only(
    api, exports, monkeypatch, capsys, limit, value, calls
):
    monkeypatch.setattr(activities, limit, value)

    df = activities.list_activity_events("2026-12-01", "2026-12-04", export="table")

    assert len(api) == calls
    assert df["Id"].tolist() == ["1", "2"]
    assert len(exports[0]["dataframe"]) == 2
    # The incomplete day must not be replaced.
    assert exports[0]["replace_where"] == (
        "(Creation_Time >= TIMESTAMP '2026-12-01T00:00:00.000Z' "
        "AND Creation_Time < TIMESTAMP '2026-12-01T23:59:59.999Z')"
    )
    assert "start_time='2026-12-02T00:00:00.000Z'" in capsys.readouterr().out


def test_reaching_a_limit_within_the_first_day_raises(api, exports, monkeypatch):
    monkeypatch.setattr(activities, "_MAX_ROWS", 1)

    with pytest.raises(ValueError, match="shorter time range"):
        activities.list_activity_events(
            "2026-12-01T00:00:00", "2026-12-01T23:59:59", export="table"
        )
    assert exports == []


@pytest.mark.parametrize(
    "export_table, expected",
    [
        ("events", "events"),
        ("audit.events", "audit/events"),
        ("audit/events", "audit/events"),
    ],
)
def test_export_table_name_and_values(api, exports, export_table, expected):
    result = activities.list_activity_events(
        "2026-12-01T00:00:00",
        "2026-12-01T23:59:59",
        return_dataframe=False,
        export="table",
        export_table=export_table,
        export_lakehouse="LH",
        export_workspace="WS",
    )

    saved = exports[0]
    df = saved["dataframe"]
    assert len(result["activityEventEntities"]) == 2
    assert (saved["delta_table_name"], saved["write_mode"]) == (expected, "overwrite")
    assert (saved["lakehouse"], saved["workspace"]) == ("LH", "WS")
    assert [c.replace(" ", "_") for c in df.columns] == list(saved["schema"])
    assert df["Record Type"].tolist() == ["20", None]
    assert df["Is Success"].tolist() == [True, None]
    assert df["RunId"].nunique() == 1
    assert [json.loads(e) for e in df["Event Json"]] == result["activityEventEntities"]


@pytest.mark.parametrize("export_table", ["a.b.c", "audit.", "", "my events"])
def test_invalid_export_table_fails_before_calling_the_api(api, exports, export_table):
    with pytest.raises(ValueError, match="export_table"):
        activities.list_activity_events(
            "2026-12-01", "2026-12-03", export="table", export_table=export_table
        )
    assert api == []


def test_export_keeps_one_row_per_id_and_matches_events_outside_the_range_by_id(
    exports, monkeypatch
):
    events = [
        {"Id": "a", "CreationTime": "2026-12-01T08:00:00", "UserId": "old"},
        {"Id": "a", "CreationTime": "2026-12-01T08:00:00", "UserId": "new"},
        {"Id": "b", "CreationTime": "2026-12-01T09:00:00"},
        {"Id": "c"},
    ]
    monkeypatch.setattr(
        activities,
        "_base_api",
        lambda **kwargs: iter([{"activityEventEntities": events}]),
    )

    df = activities.list_activity_events(
        "2026-12-01T08:00:00", "2026-12-01T09:00:00", export="table"
    )

    assert len(df) == 4
    saved = exports[0]["dataframe"]
    assert saved["Id"].tolist() == ["a", "b", "c"]
    assert saved["User Id"].tolist() == ["new", None, None]
    assert exports[0]["replace_where"].endswith(" OR Id IN ('b', 'c')")


@pytest.mark.parametrize("name", ["activity_filter", "user_id_filter"])
def test_export_rejects_filters(api, exports, name):
    with pytest.raises(ValueError, match="cannot be combined"):
        activities.list_activity_events(
            "2026-12-01", "2026-12-03", export="table", **{name: "x"}
        )
    assert api == []


def test_export_to_a_schema_requires_a_lakehouse_with_schemas(
    api, exports, monkeypatch
):
    monkeypatch.setattr(activities, "is_schema_enabled", lambda **kwargs: False)

    with pytest.raises(ValueError, match="schemas enabled"):
        activities.list_activity_events(
            "2026-12-01", "2026-12-03", export="table", export_table="audit.events"
        )
    assert api == []


def test_pages_are_requested_lazily_with_the_same_client():
    requested = []

    def response(body):
        return SimpleNamespace(json=lambda: body)

    client = SimpleNamespace(
        get=lambda uri: requested.append(uri) or response({"page": 2})
    )
    first = response({"page": 1, "continuationToken": "t", "continuationUri": "next"})

    pages = helpers._iterate_pages(client, first)

    assert next(pages)["page"] == 1
    assert requested == []
    assert [p["page"] for p in pages] == [2]
    assert requested == ["next"]


def test_save_as_delta_table_replaces_only_the_matching_rows(monkeypatch):
    written = {}
    monkeypatch.setitem(
        sys.modules,
        "deltalake",
        SimpleNamespace(write_deltalake=lambda **kwargs: written.update(kwargs)),
    )
    monkeypatch.setattr(helpers, "_pure_python_notebook", lambda: True)
    monkeypatch.setattr(
        helpers, "resolve_workspace_name_and_id", lambda workspace: ("WS", "ws-id")
    )
    monkeypatch.setattr(
        helpers, "resolve_lakehouse_name_and_id", lambda **kwargs: ("LH", "lh-id")
    )
    monkeypatch.setattr(helpers, "create_abfss_path", lambda **kwargs: "path")
    monkeypatch.setattr(schemas, "is_schema_enabled", lambda **kwargs: False)
    df = pd.DataFrame({"Id": ["a"]})

    helpers.save_as_delta_table(df, "t", "overwrite", replace_where="Id = 'a'")
    assert (written["mode"], written["predicate"]) == ("overwrite", "Id = 'a'")

    with pytest.raises(ValueError, match="replace_where"):
        helpers.save_as_delta_table(df, "t", "append", replace_where="Id = 'a'")
