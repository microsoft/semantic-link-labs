from types import SimpleNamespace

import pandas as pd
import pytest

import sempy_labs.share._assets as assets

WS_ID = "a1b6e0b1-8037-4d0c-896e-a46fb27ff229"
SHARE_URL = f"/v1/workspaces/{WS_ID}/shares/share-id"
ITEM_ID = "d1e2f3a4-5b6c-7d8e-9f0a-1b2c3d4e5f60"
REF = {"referenceType": "ById", "workspaceId": WS_ID, "itemId": ITEM_ID}
ASSET = {
    "item": REF,
    "itemType": "Lakehouse",
    "displayName": "Sales LH",
    "shareAs": "MirroredOneLake",
    "addedDateTime": "2026-08-01T14:30:00Z",
}


@pytest.fixture
def api(monkeypatch):
    state = SimpleNamespace(calls=[], result=None)
    monkeypatch.setattr(
        assets, "_resolve_share", lambda *_args: ("WS", WS_ID, "Sales Share", SHARE_URL)
    )

    def fake_base_api(**kwargs):
        state.calls.append(kwargs)
        return state.result

    monkeypatch.setattr(assets, "_base_api", fake_base_api)
    return state


def test_list_share_assets(api):
    api.result = [
        {
            "value": [
                ASSET,
                {**ASSET, "addedDateTime": "2026-07-14T09:05:44.123Z"},
            ]
        }
    ]

    df = assets.list_share_assets("Sales Share")

    assert api.calls[0]["request"] == f"{SHARE_URL}/assets?beta=True"
    assert df[["Item Name", "Item Type", "Item Id", "Share As"]].values.tolist()[0] == [
        "Sales LH",
        "Lakehouse",
        ITEM_ID,
        "MirroredOneLake",
    ]
    # Mixed-precision timestamps must all parse (none coerced to NaT).
    assert df["Added Date Time"].tolist() == [
        pd.Timestamp("2026-08-01T14:30:00Z"),
        pd.Timestamp("2026-07-14T09:05:44.123Z"),
    ]


def test_add_single_asset_by_id(api):
    api.result = {"value": [ASSET]}

    df = assets.add_share_assets(
        "Sales Share", {"item": ITEM_ID, "shareAs": "MirroredOneLake"}
    )

    assert api.calls[0]["request"] == f"{SHARE_URL}/assets/bulkAdd?beta=True"
    assert api.calls[0]["payload"] == {
        "assets": [{"item": REF, "shareAs": "MirroredOneLake"}]
    }
    assert len(df) == 1


def test_remove_sends_item_references_only(api, monkeypatch):
    monkeypatch.setattr(
        assets._build_share_assets.__globals__["fabric"],
        "list_items",
        lambda workspace: pd.DataFrame([{"Display Name": "Sales LH", "Id": ITEM_ID}]),
    )

    assets.remove_share_assets(
        "Sales Share", ["Sales LH", {"item": ITEM_ID, "shareAs": "MirroredOneLake"}]
    )

    assert api.calls[0]["request"] == f"{SHARE_URL}/assets/bulkRemove?beta=True"
    assert api.calls[0]["payload"] == {"items": [REF, REF]}


def test_add_rejects_invalid_share_as(api):
    with pytest.raises(ValueError, match="Invalid shareAs"):
        assets.add_share_assets("Sales Share", {"item": ITEM_ID, "shareAs": "Copy"})
    assert api.calls == []
