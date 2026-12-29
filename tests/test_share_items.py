import base64
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pandas as pd
import pytest

import sempy_labs.share._items as items

WS_ID = "a1b6e0b1-8037-4d0c-896e-a46fb27ff229"
SHARE_ID = "cfafbeb1-8037-4d0c-896e-a46fb27ff229"
ITEM_ID = "d1e2f3a4-5b6c-7d8e-9f0a-1b2c3d4e5f60"
TENANT_ID = "9f8e7d6c-5b4a-3210-fedc-ba9876543210"
SHARE_JSON = {"assets": [], "recipients": []}


@pytest.fixture
def api(monkeypatch):
    state = SimpleNamespace(calls=[], result={})
    monkeypatch.setattr(
        items, "resolve_workspace_name_and_id", lambda _ws: ("WS", WS_ID)
    )
    monkeypatch.setattr(items, "resolve_workspace_id", lambda _ws: WS_ID)
    monkeypatch.setattr(
        items, "resolve_item_name_and_id", lambda **_kwargs: ("Sales Share", SHARE_ID)
    )
    monkeypatch.setattr(items, "resolve_item_id", lambda **_kwargs: SHARE_ID)

    def fake_base_api(**kwargs):
        state.calls.append(kwargs)
        if kwargs.get("lro_return_json"):
            return state.result
        return SimpleNamespace(json=lambda: state.result)

    monkeypatch.setattr(items, "_base_api", fake_base_api)
    return state


def test_initialize_share_builds_payload(api, monkeypatch):
    monkeypatch.setattr(
        items.fabric,
        "list_items",
        lambda workspace: pd.DataFrame(
            [{"Display Name": "Sales Lakehouse", "Id": ITEM_ID}]
        ),
    )
    api.result = {
        "id": SHARE_ID,
        "properties": {"invitationUrl": "https://invite", "shareStatus": "Active"},
    }

    df = items.initialize_share(
        "Sales Share",
        assets=[{"item": "Sales Lakehouse", "shareAs": "MirroredOneLake"}],
        recipients=[
            {"userPrincipalName": "dana@fabrikam.com", "tenantId": TENANT_ID},
            {"principalId": ITEM_ID, "tenantId": TENANT_ID},
        ],
        expiration_date_time=datetime(2026, 12, 31, 23, 59, 59),
    )

    call = api.calls[0]
    assert (
        call["request"]
        == f"/v1/workspaces/{WS_ID}/shares/{SHARE_ID}/initializeShare?beta=True"
    )
    assert call["payload"] == {
        "assets": [
            {
                "item": {
                    "referenceType": "ById",
                    "workspaceId": WS_ID,
                    "itemId": ITEM_ID,
                },
                "shareAs": "MirroredOneLake",
            }
        ],
        "recipients": [
            {
                "userPrincipalName": "dana@fabrikam.com",
                "tenantId": TENANT_ID,
                "type": "User",
            },
            {"principalId": ITEM_ID, "tenantId": TENANT_ID, "type": "ServicePrincipal"},
        ],
        "sharePolicies": [
            {
                "type": "ShareExpiration",
                "properties": {"expirationDateTime": "2026-12-31T23:59:59Z"},
            }
        ],
    }
    assert df["Invitation Url"].iloc[0] == "https://invite"


def test_expiration_converts_to_utc():
    plus_two = timezone(timedelta(hours=2))

    assert (
        items._format_expiration(datetime(2027, 1, 1, 1, 0, tzinfo=plus_two))
        == "2026-12-31T23:00:00Z"
    )


def test_ambiguous_asset_name_requires_type(monkeypatch):
    monkeypatch.setattr(
        items.fabric,
        "list_items",
        lambda workspace: pd.DataFrame(
            [{"Display Name": "Sales", "Id": "1"}, {"Display Name": "Sales", "Id": "2"}]
        ),
    )

    with pytest.raises(ValueError, match="matches 2 items"):
        items._build_share_assets(["Sales"], WS_ID)


@pytest.mark.parametrize(
    "recipient, match",
    [
        ({"userPrincipalName": "a@b.com"}, "tenantId"),
        (
            {"userPrincipalName": "a@b.com", "email": "a@b.com", "tenantId": TENANT_ID},
            "not both",
        ),
        ({"type": "ServicePrincipal", "tenantId": TENANT_ID}, "principalId"),
    ],
)
def test_invalid_recipient_raises(recipient, match):
    with pytest.raises(ValueError, match=match):
        items._build_share_recipients([recipient])


def test_definition_round_trip(api):
    payload = base64.b64encode(json.dumps(SHARE_JSON).encode()).decode()
    api.result = {
        "definition": {
            "parts": [
                {"path": "share.json", "payload": payload},
                {"path": ".platform", "payload": "e30="},
            ]
        }
    }

    definition = items.get_share_definition("Sales Share")
    items.update_share_definition("Sales Share", definition, update_metadata=True)

    assert definition == SHARE_JSON
    update = api.calls[1]
    assert (
        update["request"]
        == f"/v1/workspaces/{WS_ID}/shares/{SHARE_ID}/updateDefinition?updateMetadata=True"
    )
    part = update["payload"]["definition"]["parts"][0]
    assert part["path"] == "share.json"
    assert json.loads(base64.b64decode(part["payload"])) == SHARE_JSON


def test_definition_parts_payloads_are_encoded():
    encoded = items._encode_share_definition(
        {
            "definition": {
                "parts": [
                    {"path": "share.json", "payload": SHARE_JSON},
                    {"path": ".platform", "payload": "e30="},
                ]
            }
        }
    )

    assert [p["path"] for p in encoded["parts"]] == ["share.json", ".platform"]
    assert json.loads(base64.b64decode(encoded["parts"][0]["payload"])) == SHARE_JSON
    assert encoded["parts"][1]["payload"] == "e30="


def test_preview_share_rows_per_item(api):
    api.result = {
        "shareId": SHARE_ID,
        "items": [
            {
                "item": {"itemId": ITEM_ID, "workspaceId": WS_ID},
                "itemType": "Lakehouse",
                "displayName": "Sales LH",
                "shareAs": "MirroredOneLake",
            }
        ],
        "producerTenantDetails": {"tenantId": TENANT_ID, "displayName": "Contoso"},
        "sharePolicies": [
            {
                "type": "ShareExpiration",
                "properties": {"expirationDateTime": "2026-12-31T23:59:59Z"},
            }
        ],
        "sharedDateTime": "2026-08-01T14:30:00Z",
    }

    df = items.preview_share(TENANT_ID, WS_ID, SHARE_ID)

    assert (
        api.calls[0]["request"]
        == f"/v1/tenants/{TENANT_ID}/workspaces/{WS_ID}/shares/{SHARE_ID}/preview?beta=True"
    )
    assert df[["Item Name", "Item Type", "Producer Tenant Name"]].values.tolist() == [
        ["Sales LH", "Lakehouse", "Contoso"]
    ]
    assert df["Expiration Date Time"].iloc[0] == pd.Timestamp("2026-12-31T23:59:59Z")


def test_preview_share_requires_ids():
    with pytest.raises(ValueError, match="producer_workspace_id"):
        items.preview_share(TENANT_ID, "Sales", SHARE_ID)
