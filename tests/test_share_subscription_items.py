from types import SimpleNamespace

import pandas as pd
import pytest

import sempy_labs.share_subscription._items as items

WS_ID = "a1b6e0b1-8037-4d0c-896e-a46fb27ff229"
SUB_URL = f"/v1/workspaces/{WS_ID}/shareSubscriptions/sub-id"
INVITE = (
    "https://app.fabric.microsoft.com/share/invite/9f2c8b7a-1d3e-4f5a-8b9c-0d1e2f3a4b5c"
)


@pytest.fixture
def api(monkeypatch):
    state = SimpleNamespace(calls=[], result=None)
    monkeypatch.setattr(
        items, "resolve_workspace_name_and_id", lambda _ws: ("WS", WS_ID)
    )
    monkeypatch.setattr(
        items,
        "_resolve_share_subscription",
        lambda *_args: ("WS", "Weather Feed", SUB_URL),
    )

    def fake_base_api(**kwargs):
        state.calls.append(kwargs)
        return state.result

    monkeypatch.setattr(items, "_base_api", fake_base_api)
    return state


def test_create_sends_invitation_and_folder(api, monkeypatch):
    monkeypatch.setattr(
        items, "create_folder_if_not_exists", lambda folder, workspace: "folder-id"
    )

    items.create_share_subscription(
        "Weather Feed", f" {INVITE} ", description="Fabrikam weather", folder="Shared"
    )

    call = api.calls[0]
    assert call["request"] == f"/v1/workspaces/{WS_ID}/shareSubscriptions"
    assert call["payload"] == {
        "displayName": "Weather Feed",
        "creationPayload": {"invitationUrl": INVITE},
        "description": "Fabrikam weather",
        "folderId": "folder-id",
    }
    assert call["status_codes"] == [201, 202]


def test_create_requires_invitation_url(api):
    with pytest.raises(ValueError, match="invitation_url"):
        items.create_share_subscription("Weather Feed", " ")
    assert api.calls == []


def test_update_only_sends_given_fields(api):
    items.update_share_subscription("Weather Feed", description="Prod")

    assert api.calls[0]["method"] == "patch"
    assert api.calls[0]["payload"] == {"description": "Prod"}


def test_update_requires_a_change():
    with pytest.raises(ValueError, match="name"):
        items.update_share_subscription("Weather Feed")


def test_synchronize_is_lro(api):
    items.synchronize_share_subscription("Weather Feed")

    assert api.calls[0]["request"] == f"{SUB_URL}/synchronize?beta=True"
    assert api.calls[0]["lro_return_status_code"] is True


def test_list_policies_handles_flat_and_nested_expiration(api):
    api.result = [
        {
            "value": [
                {
                    "id": "p1",
                    "type": "Expiration",
                    "expirationDateTime": "2027-01-15T00:00:00Z",
                },
                {
                    "id": "p2",
                    "type": "ShareExpiration",
                    "properties": {"expirationDateTime": "2027-02-01T00:00:00.5Z"},
                },
            ]
        }
    ]

    df = items.list_share_subscription_policies("Weather Feed")

    assert api.calls[0]["request"] == f"{SUB_URL}/sharePolicies?beta=True"
    assert df["Expiration Date Time"].tolist() == [
        pd.Timestamp("2027-01-15T00:00:00Z"),
        pd.Timestamp("2027-02-01T00:00:00.5Z"),
    ]


def test_list_assets_empty_before_sync(api):
    api.result = [{"value": []}]

    df = items.list_share_subscription_assets("Weather Feed")

    assert api.calls[0]["request"] == f"{SUB_URL}/assets?beta=True"
    assert df.empty and "Item Name" in df.columns


def test_subscription_row_includes_producer():
    row = items._share_subscription_to_row(
        {
            "id": "sub-id",
            "displayName": "Weather Feed",
            "properties": {
                "status": "Active",
                "shareVersion": "0008",
                "producerTenantDetails": {
                    "tenantId": "t",
                    "displayName": "Fabrikam Inc.",
                    "verifiedDomainName": "fabrikam.com",
                },
            },
        }
    )

    assert (
        row["Status"],
        row["Producer Tenant Name"],
        row["Producer Verified Domain Name"],
    ) == (
        "Active",
        "Fabrikam Inc.",
        "fabrikam.com",
    )
