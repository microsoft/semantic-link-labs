from types import SimpleNamespace

import pandas as pd
import pytest

import sempy_labs.sql_endpoint._items as items


@pytest.fixture
def api(monkeypatch):
    calls = []
    responses = {}

    def fake_base_api(request, **kwargs):
        calls.append({"request": request, **kwargs})
        body = responses[request.rsplit("/", 1)[-1]]
        if kwargs.get("lro_return_json"):
            return body
        return SimpleNamespace(json=lambda: body)

    monkeypatch.setattr(items, "_base_api", fake_base_api)
    monkeypatch.setattr(items, "resolve_workspace_id", lambda _w: "ws-id")
    monkeypatch.setattr(
        items, "resolve_workspace_name_and_id", lambda _w: ("Workspace", "ws-id")
    )
    monkeypatch.setattr(items, "resolve_item_id", lambda **_kw: "ep-id")
    monkeypatch.setattr(
        items, "resolve_item_name_and_id", lambda **_kw: ("Endpoint", "ep-id")
    )
    return SimpleNamespace(calls=calls, responses=responses)


def test_migration_status_repeats_item_fields_per_failed_table(api):
    api.responses["metadataSyncMigrationStatus"] = {
        "syncArchitectureVersion": "V2",
        "itemMigrationDirection": "MigratingToV2",
        "tableFailures": [
            {
                "schema": "dbo",
                "tableName": "OrderDetails",
                "error": {"errorCode": "DeltaTableNotFound", "message": "missing"},
            },
            {"schema": "sales", "tableName": "Orders", "error": {"errorCode": "X"}},
        ],
        "lastMigrationAttempt": {
            "sourceSyncArchitectureVersion": "V1",
            "targetSyncArchitectureVersion": "V2",
            "itemMigrationStatus": "PartiallySucceeded",
            "completedDateTime": "2026-06-09T14:31:25Z",
        },
    }

    df = items.get_sql_endpoint_metadata_sync_migration_status("Endpoint")

    assert api.calls[0]["request"] == (
        "/v1/workspaces/ws-id/sqlEndpoints/ep-id/metadataSyncMigrationStatus"
    )
    assert list(df["Table Name"]) == ["OrderDetails", "Orders"]
    assert list(df["Last Migration Status"]) == ["PartiallySucceeded"] * 2
    assert list(df["Error Code"]) == ["DeltaTableNotFound", "X"]
    assert df["Error Message"].iloc[1] is None
    assert df["Last Migration Completed Time"].iloc[0] == pd.Timestamp(
        "2026-06-09T14:31:25Z"
    )


def test_migration_status_without_attempts_returns_single_item_row(api):
    api.responses["metadataSyncMigrationStatus"] = {"syncArchitectureVersion": "V1"}

    df = items.get_sql_endpoint_metadata_sync_migration_status("Endpoint")

    assert len(df) == 1
    assert df["Sync Architecture Version"].iloc[0] == "V1"
    assert df[["Migration Direction", "Table Name"]].isna().all(axis=None)
    assert pd.isna(df["Last Migration Completed Time"].iloc[0])


def test_preflight_posts_lro_and_reports_blockers(api, capsys):
    api.responses["preflightMetadataSyncUpgrade"] = {
        "evaluatedTableCount": 1250,
        "eligibleTableCount": 1248,
        "blockers": [
            {"schema": "dbo", "tableName": "LegacyAudit", "correctiveAction": "Fix"},
            {"schema": "sales", "tableName": "Archived", "correctiveAction": "Redo"},
        ],
    }

    df = items.preflight_sql_endpoint_metadata_sync_upgrade("Endpoint")

    call = api.calls[0]
    assert call["method"] == "post" and call["lro_return_json"]
    assert call["status_codes"] == [200, 202]
    assert list(df["Table Name"]) == ["LegacyAudit", "Archived"]
    assert list(df["Eligible Table Count"]) == [1248, 1248]
    assert "found 2 blocking issue(s). 1248 of 1250" in capsys.readouterr().out


def test_upgrade_returns_table_statuses(api, capsys):
    api.responses["upgradeMetadataSync"] = {
        "syncArchitectureVersion": "V2",
        "itemMigrationStatus": "PartiallySucceeded",
        "tableStatuses": [
            {
                "schema": "dbo",
                "tableName": "Orders",
                "syncArchitectureVersion": "V2",
                "lastSuccessfulSyncDateTime": "2026-06-09T14:31:25Z",
            },
            {
                "schema": "dbo",
                "tableName": "OrderDetails",
                "syncArchitectureVersion": "V1",
                "lastSuccessfulSyncDateTime": "2026-06-08T10:15:02.123Z",
                "error": {"errorCode": "DeltaTableNotFound", "message": "missing"},
            },
        ],
    }

    df = items.upgrade_sql_endpoint_metadata_sync("Endpoint")

    assert api.calls[0]["method"] == "post"
    assert list(df["Table Sync Architecture Version"]) == ["V2", "V1"]
    assert list(df["Error Code"].fillna("")) == ["", "DeltaTableNotFound"]
    assert df["Last Successful Sync Time"].notna().all()
    assert "completed with status 'PartiallySucceeded'" in capsys.readouterr().out
