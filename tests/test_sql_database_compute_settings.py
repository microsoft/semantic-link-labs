from types import SimpleNamespace

import pytest

import sempy_labs.sql_database._compute_settings as cs

WS_ID = "11111111-1111-1111-1111-111111111111"
DB_ID = "22222222-2222-2222-2222-222222222222"


@pytest.fixture
def calls(monkeypatch):
    recorded = []

    def fake_base_api(**kwargs):
        recorded.append(kwargs)
        return SimpleNamespace(
            json=lambda: {"maxVCores": 4, "supportedMaxVCores": [2, 4, 32]}
        )

    monkeypatch.setattr(cs, "_base_api", fake_base_api)
    monkeypatch.setattr(cs, "resolve_workspace_id", lambda _w: WS_ID)
    monkeypatch.setattr(
        cs, "resolve_workspace_name_and_id", lambda _w: ("Workspace", WS_ID)
    )
    monkeypatch.setattr(cs, "resolve_item_id", lambda **_k: DB_ID)
    monkeypatch.setattr(cs, "resolve_item_name_and_id", lambda **_k: ("DB", DB_ID))
    return recorded


def test_get_compute_settings(calls):
    df = cs.get_sql_database_compute_settings("DB")

    assert calls[0]["request"] == (
        f"/v1/workspaces/{WS_ID}/sqlDatabases/{DB_ID}/settings/compute"
    )
    assert df.shape == (1, 2)
    assert df["Max VCores"].iloc[0] == 4
    assert df["Supported Max VCores"].iloc[0] == [2, 4, 32]
    assert cs.get_sql_database_compute_settings("DB", return_dataframe=False) == {
        "maxVCores": 4,
        "supportedMaxVCores": [2, 4, 32],
    }


def test_resize_compute(calls):
    cs.resize_sql_database_compute("DB", max_vcores=32)

    call = calls[0]
    assert call["request"] == (
        f"/v1/workspaces/{WS_ID}/sqlDatabases/{DB_ID}/settings/compute/resize"
    )
    assert call["method"] == "post"
    assert call["payload"] == {"maxVCores": 32}
    assert call["lro_return_status_code"] is True


@pytest.mark.parametrize("value", [0, -2, 4.0, "4", True])
def test_resize_compute_rejects_invalid_max_vcores(calls, value):
    with pytest.raises(ValueError):
        cs.resize_sql_database_compute("DB", max_vcores=value)
    assert calls == []
