from types import SimpleNamespace

import pytest

import sempy_labs.admin._activities as activities
import sempy_labs.semantic_model._vertipaq_analyzer as vertipaq


@pytest.fixture
def api(monkeypatch):
    """Fakes the API with two pages of one event each per window and records the requests."""
    requests = []

    def fake_base_api(request, client):
        requests.append(request)
        event = {"Id": str(len(requests)), "CreationTime": "2026-12-01T08:00:00"}
        body = {"activityEventEntities": [event]}
        if request != "next-page":
            event["RecordType"] = 20
            event["IsSuccess"] = True
            body.update(continuationToken="token", continuationUri="next-page")
        return SimpleNamespace(json=lambda: body)

    monkeypatch.setattr(activities, "_base_api", fake_base_api)
    return requests


@pytest.fixture
def exports(monkeypatch):
    saved = []
    monkeypatch.setattr(vertipaq, "get_run_id", lambda **kwargs: 7)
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
    assert (saved["delta_table_name"], saved["write_mode"]) == (expected, "append")
    assert (saved["lakehouse"], saved["workspace"]) == ("LH", "WS")
    assert [c.replace(" ", "_") for c in df.columns] == list(saved["schema"])
    assert df["Record Type"].tolist() == ["20", None]
    assert df["Is Success"].tolist() == [True, None]
    assert df["RunId"].tolist() == [7, 7]


@pytest.mark.parametrize("export_table", ["a.b.c", "audit.", "", "my events"])
def test_invalid_export_table_fails_before_calling_the_api(api, exports, export_table):
    with pytest.raises(ValueError, match="export_table"):
        activities.list_activity_events(
            "2026-12-01", "2026-12-03", export="table", export_table=export_table
        )
    assert api == []
