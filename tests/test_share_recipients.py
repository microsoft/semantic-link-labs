from types import SimpleNamespace

import pandas as pd
import pytest

import sempy_labs.share._recipients as recipients

SHARE_URL = "/v1/workspaces/ws-id/shares/share-id"
TENANT_ID = "9f8e7d6c-5b4a-3210-fedc-ba9876543210"
SP_ID = "11112222-3333-4444-5555-666677778888"


@pytest.fixture
def api(monkeypatch):
    state = SimpleNamespace(calls=[], result=None)
    monkeypatch.setattr(
        recipients,
        "_resolve_share",
        lambda *_args: ("WS", "ws-id", "Sales Share", SHARE_URL),
    )

    def fake_base_api(**kwargs):
        state.calls.append(kwargs)
        return state.result

    monkeypatch.setattr(recipients, "_base_api", fake_base_api)
    return state


def test_list_share_recipients(api):
    api.result = [
        {
            "value": [
                {
                    "recipient": {
                        "type": "User",
                        "email": "a@contoso.com",
                        "tenantId": TENANT_ID,
                    },
                    "invitationAcceptanceStatus": "Pending",
                    "addedDateTime": "2026-08-01T14:31:00Z",
                },
                {
                    "recipient": {
                        "type": "ServicePrincipal",
                        "principalId": SP_ID,
                        "tenantId": TENANT_ID,
                    },
                    "invitationAcceptanceStatus": "Active",
                    "addedDateTime": "2026-08-01T14:31:00Z",
                    "invitationAcceptedDateTime": "2026-08-02T09:15:00Z",
                },
            ]
        }
    ]

    df = recipients.list_share_recipients("Sales Share")

    assert api.calls[0]["request"] == f"{SHARE_URL}/recipients?beta=True"
    assert df["Recipient Type"].tolist() == ["User", "ServicePrincipal"]
    assert df["Principal Id"].iloc[1] == SP_ID
    assert pd.isna(df["Invitation Accepted Date Time"].iloc[0])
    assert df["Invitation Accepted Date Time"].iloc[1] == pd.Timestamp(
        "2026-08-02T09:15:00Z"
    )


def test_add_single_recipient_infers_type(api):
    api.result = {"value": []}

    recipients.add_share_recipients(
        "Sales Share", {"principalId": SP_ID, "tenantId": TENANT_ID}
    )

    assert api.calls[0]["request"] == f"{SHARE_URL}/recipients/bulkAdd?beta=True"
    assert api.calls[0]["payload"] == {
        "recipients": [
            {"principalId": SP_ID, "tenantId": TENANT_ID, "type": "ServicePrincipal"}
        ]
    }


def test_remove_share_recipients(api):
    recipients.remove_share_recipients(
        "Sales Share",
        [{"userPrincipalName": "dana@fabrikam.com", "tenantId": TENANT_ID}],
    )

    assert api.calls[0]["request"] == f"{SHARE_URL}/recipients/bulkRemove?beta=True"
    assert api.calls[0]["payload"]["recipients"][0]["type"] == "User"


def test_invalid_recipient_is_rejected_before_request(api):
    with pytest.raises(ValueError, match="tenantId"):
        recipients.add_share_recipients("Sales Share", {"email": "a@contoso.com"})
    assert api.calls == []
